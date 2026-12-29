//! What the lane keeps of a run after a commit that wasn't answered with success.

use super::*;

/// Whether one more command of the run was committed.
async fn commit(repo: &MockRepo, cache: &mut LaneCache, run_key: RunKey) -> bool {
    handle_message_with_successor(
        &MockKernel::new(SmallVec::new()),
        repo,
        &test_shard_owner(),
        &UpdateRegistry::new(),
        run_key,
        sample_command("commit"),
        None,
        None,
        None,
        None,
        None,
        &mut None,
        0,
        cache,
        &mut None,
        &SystemClock,
    )
    .await
    .is_ok()
}

// The image goes only when the answer leaves open what the store holds. A refusal that
// certainly wrote nothing keeps it, so the termination that follows a growth limit goes
// through although the run can't be read just then.
#[tokio::test]
async fn only_an_open_answer_drops_the_image_of_the_run() {
    for (refusal, keeps) in [
        (CommitBehavior::OverLimit, true),
        (CommitBehavior::NoConnection, true),
        (CommitBehavior::StoreClosed, true),
        (CommitBehavior::Error, false),
    ] {
        let run_key = RunKey::new();
        let repo = MockRepo::new(LoadedRun::Existing(sample_state(run_key)), vec![refusal]);
        let mut cache = LaneCache::new(&LaneConfig::default());
        assert!(!commit(&repo, &mut cache, run_key).await);

        repo.state.lock().await.fail_loads = true;
        let next = commit(&repo, &mut cache, run_key).await;
        assert_eq!(next, keeps, "{refusal:?}");
        let loads = repo.state.lock().await.load_calls;
        assert_eq!(loads, if keeps { 1 } else { 2 }, "{refusal:?}");
    }
}
