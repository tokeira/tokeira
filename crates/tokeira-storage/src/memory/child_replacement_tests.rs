//! A guarded pair has one publication boundary and retains exact delivery proof.

use super::*;
use crate::{
    PairCommitResult,
    child_replacement_test_support::{assert_applied, close_source, seed},
};

#[tokio::test]
async fn child_pair_is_atomic_at_every_preparation_failure_and_duplicate_after_source_close() {
    for failure in 0..=6 {
        let store = InMemoryStore::default();
        let (source, old, closing, successor, guard) =
            crate::pin_case(|| seed(&store)).await.unwrap();
        let child = successor.next_state.run_key;
        let before = store.snapshot().await.unwrap();
        store.inner.lock().await.pair_failure = Some(failure);
        assert!(
            store
                .commit_outbound_transition_pair(
                    old.run_key,
                    closing.clone(),
                    child,
                    successor.clone(),
                    guard,
                    WriteFence::Unfenced,
                    WriteFence::Unfenced
                )
                .await
                .is_err()
        );
        assert_eq!(store.snapshot().await.unwrap(), before, "cut {failure}");
        assert!(matches!(
            store
                .commit_outbound_transition_pair(
                    old.run_key,
                    closing.clone(),
                    child,
                    successor.clone(),
                    guard,
                    WriteFence::Unfenced,
                    WriteFence::Unfenced
                )
                .await
                .unwrap(),
            PairCommitResult::Applied { .. }
        ));
        assert_applied(&store, &old, child).await.unwrap();
        close_source(&store, &source).await.unwrap();
        let before = store.snapshot().await.unwrap();
        assert_eq!(
            store
                .commit_outbound_transition_pair(
                    old.run_key,
                    closing,
                    child,
                    successor,
                    guard,
                    WriteFence::Unfenced,
                    WriteFence::Unfenced
                )
                .await
                .unwrap(),
            PairCommitResult::Duplicate
        );
        assert_eq!(store.snapshot().await.unwrap(), before);
    }
}

#[tokio::test]
async fn child_pair_refuses_stale_source_pointer_sequence_and_both_fences_without_writes() {
    for refusal in 0..6 {
        let store = InMemoryStore::default();
        let (source, old, mut closing, successor, guard) =
            crate::pin_case(|| seed(&store)).await.unwrap();
        let child = successor.next_state.run_key;
        if refusal == 0 {
            close_source(&store, &source).await.unwrap();
        }
        if refusal == 1 {
            store
                .inner
                .lock()
                .await
                .current_execution
                .insert((old.namespace_id, old.workflow_id.0.clone()), RunKey::new());
        }
        if refusal == 2 {
            closing.expected_seq = TransitionSeq::ZERO;
        }
        if refusal == 5 {
            store
                .inner
                .lock()
                .await
                .runs
                .insert(child, Box::new(successor.next_state.clone()));
        }
        let stale = WriteFence::Lease(crate::ExecutionHomeFence {
            home: ShardId(0),
            owner: "stale".into(),
            epoch: ShardEpoch(1),
        });
        let before = store.snapshot().await.unwrap();
        let result = store
            .commit_outbound_transition_pair(
                old.run_key,
                closing,
                child,
                successor,
                guard,
                if refusal == 3 {
                    stale.clone()
                } else {
                    WriteFence::Unfenced
                },
                if refusal == 4 {
                    stale
                } else {
                    WriteFence::Unfenced
                },
            )
            .await;
        assert!(
            !matches!(
                result,
                Ok(PairCommitResult::Applied { .. } | PairCommitResult::Duplicate)
            ),
            "refusal {refusal}"
        );
        assert_eq!(store.snapshot().await.unwrap(), before, "refusal {refusal}");
    }
}
