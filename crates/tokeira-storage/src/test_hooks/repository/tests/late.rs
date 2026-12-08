//! Held writes retain the original OCC condition even after their caller exits.

use super::*;
use crate::test_hooks::HeldAttempt;

#[derive(Debug, Default)]
struct Holding {
    recorder: Recorder,
    held: Mutex<Option<HeldAttempt>>,
}

#[async_trait]
impl StoreHook for Holding {
    async fn before(&self, call: &StoreCall) -> StoreDecision {
        self.recorder.before(call).await
    }
    fn after(&self, call: &StoreCall, completion: &StoreCompletion) {
        self.recorder.after(call, completion);
    }
    fn synchronous(&self, call: &StoreCall, completion: &StoreCompletion) {
        self.recorder.synchronous(call, completion);
    }
    fn hold(&self, _: &StoreCall, attempt: HeldAttempt) -> bool {
        assert!(self.held.lock().unwrap().replace(attempt).is_none());
        true
    }
}

#[tokio::test]
async fn late_transition_checks_original_sequence_and_owns_backend_after_caller_exits() {
    for bundle in [false, true] {
        for superseded in [false, true] {
            let store = InMemoryStore::default();
            let hook = Arc::new(Holding::default());
            let repo = HookedRepository::new(store.clone(), hook.clone());
            let transition = start();
            let run = transition.next_state.run_key;
            hook.recorder.fault(StoreFault::LateLanding);
            let result = in_task(TaskKey::root("original"), async {
                if bundle {
                    repo.commit_transition_for_bundle(
                        run,
                        ShardId(0),
                        transition.clone(),
                        WriteFence::Unfenced,
                    )
                    .await
                } else {
                    repo.commit_transition(run, transition.clone(), WriteFence::Unfenced)
                        .await
                }
            })
            .await;
            assert_io(&result.unwrap_err(), StoreFault::TimeoutBeforeApply);
            assert!(hook.recorder.last().applied_runs.is_empty());
            assert!(matches!(
                store.load_run(run).await.unwrap(),
                LoadedRun::Absent
            ));
            drop(repo);
            if superseded {
                assert!(matches!(
                    store
                        .commit_transition(run, transition, WriteFence::Unfenced)
                        .await
                        .unwrap(),
                    CommitResult::Applied { .. }
                ));
            }
            let before = store.snapshot().await.unwrap();
            let held = hook.held.lock().unwrap().take().unwrap();
            let receipt = held.run().await;
            assert_eq!(receipt.fault, Some(StoreFault::LateLanding));
            if superseded {
                assert_eq!(receipt.outcome, StoreOutcome::Conflict);
                assert!(receipt.applied_runs.is_empty());
                assert_eq!(store.snapshot().await.unwrap(), before);
            } else {
                assert_eq!(receipt.outcome, StoreOutcome::Applied);
                assert_eq!(receipt.applied_runs.len(), 1);
                assert_ne!(store.snapshot().await.unwrap(), before);
            }
        }
    }
}

#[tokio::test]
async fn dropping_unselected_attempt_never_lands_and_default_hooks_refuse_retention() {
    let store = InMemoryStore::default();
    let hook = Arc::new(Holding::default());
    let repo = HookedRepository::new(store.clone(), hook.clone());
    let transition = start();
    let run = transition.next_state.run_key;
    let before = store.snapshot().await.unwrap();
    hook.recorder.fault(StoreFault::LateLanding);
    assert!(
        in_task(
            TaskKey::root("timeout"),
            repo.commit_transition(run, transition.clone(), WriteFence::Unfenced)
        )
        .await
        .is_err()
    );
    drop(hook.held.lock().unwrap().take().unwrap());
    assert_eq!(store.snapshot().await.unwrap(), before);

    let recorder = Arc::new(Recorder::default());
    recorder.fault(StoreFault::LateLanding);
    let repo = HookedRepository::new(store.clone(), recorder);
    let error = in_task(
        TaskKey::root("unsupported"),
        repo.commit_transition(run, transition, WriteFence::Unfenced),
    )
    .await
    .unwrap_err();
    assert!(error.is::<StoreHookError>());
    assert_eq!(store.snapshot().await.unwrap(), before);
}

#[tokio::test]
async fn late_fault_is_refused_on_reads_and_nonoptimistic_writes() {
    let store = InMemoryStore::default();
    let hook = Arc::new(Holding::default());
    let repo = HookedRepository::new(store.clone(), hook.clone());
    let transition = start();
    let run = transition.next_state.run_key;
    let before = store.snapshot().await.unwrap();
    for read in [false, true] {
        hook.recorder.fault(StoreFault::LateLanding);
        let error = in_task(TaskKey::root("refused"), async {
            if read {
                repo.load_run(run).await.map(|_| ())
            } else {
                repo.purge_run(run).await
            }
        })
        .await
        .unwrap_err();
        assert!(error.is::<StoreHookError>());
        assert!(hook.held.lock().unwrap().is_none());
        assert_eq!(store.snapshot().await.unwrap(), before);
    }
}

#[tokio::test]
async fn retained_attempt_keeps_the_declared_participants_after_timeout() {
    let store = InMemoryStore::default();
    let hook = Arc::new(Holding::default());
    let repo = HookedRepository::new(store, hook.clone());
    let transition = start();
    let run = transition.next_state.run_key;
    hook.recorder.fault(StoreFault::LateLanding);
    let _ = in_task(
        TaskKey::root("caller"),
        repo.commit_transition(run, transition, WriteFence::Unfenced),
    )
    .await;
    assert_eq!(hook.recorder.last().declared_runs, vec![run]);
    assert!(hook.recorder.last().applied_runs.is_empty());
    let held = hook.held.lock().unwrap().take().unwrap();
    let landed = held.run().await;
    assert_eq!(landed.declared_runs, vec![run]);
    assert!(landed.participants_known);
    assert_eq!(landed.applied_runs[0].run, run);
}
