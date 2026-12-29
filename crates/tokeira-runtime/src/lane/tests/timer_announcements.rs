//! Which answers to a commit announce its timers. The scanner hears of a stored timer
//! from nobody else until its next full pass.

use super::*;
use tokeira_kernel::TimerState;

const RUN_DUE: OffsetDateTime = OffsetDateTime::UNIX_EPOCH;
const SUCCESSOR_DUE: OffsetDateTime = RUN_DUE.saturating_sub(Duration::minutes(1));

/// Gives a run a timer with every command, and the run that follows it an earlier one.
struct TimedKernel<K>(K);

impl<K: Kernel> Kernel for TimedKernel<K> {
    fn apply(&self, loaded: LoadedRun, command: Command) -> Result<Transition, Reject> {
        let fire_at = if matches!(command, Command::Start(_)) {
            SUCCESSOR_DUE
        } else {
            RUN_DUE
        };
        let mut transition = self.0.apply(loaded, command)?;
        transition.timer_ops = smallvec![TimerOp::Upsert(TimerState {
            timer_id: "due".into(),
            started_event_id: 1,
            fire_at,
        })];
        Ok(transition)
    }
}

/// The due time that one attempt to commit announces, if any.
async fn announced(
    kernel: impl Kernel + Send + Sync + 'static,
    pair: Option<PairBehavior>,
    commit: CommitBehavior,
) -> Option<OffsetDateTime> {
    let run_key = RunKey::new();
    let repo = MockRepo::new(LoadedRun::Existing(sample_state(run_key)), vec![commit]);
    repo.state.lock().await.pair_behaviors.extend(pair);
    let plan = SuccessorPlan::ContinueAsNew {
        links: Vec::new(),
        recorded_expiration: None,
        zero_execution_timeout: false,
    };
    let owner = test_shard_owner();
    // Taking a shard asks for a look at once. That one isn't a commit's.
    owner.read().unwrap().timer_wake.take_changed();
    // The answer to the caller is for other tests.
    let _ = handle_message_with_successor(
        &TimedKernel(kernel),
        &repo,
        &owner,
        &UpdateRegistry::new(),
        run_key,
        sample_command("commit"),
        pair.is_some().then_some(&plan),
        None,
        None,
        None,
        None,
        &mut None,
        0,
        &mut LaneCache::new(&LaneConfig::default()),
        &mut None,
        &SystemClock,
    )
    .await;
    let announced = owner.read().unwrap().timer_wake.take_changed();
    announced.get(&ShardId(0)).copied()
}

// A commit announces its timers unless it certainly wrote nothing.
#[tokio::test]
async fn a_commit_announces_its_timers_unless_it_certainly_lost() {
    for (commit, due) in [
        (CommitBehavior::Applied, Some(RUN_DUE)),
        (CommitBehavior::Duplicate, Some(RUN_DUE)),
        (CommitBehavior::Error, Some(RUN_DUE)),
        (CommitBehavior::Conflict, None),
        (CommitBehavior::CurrentConflict, None),
        (CommitBehavior::FenceLost, None),
    ] {
        let kernel = MockKernel::new(SmallVec::new());
        assert_eq!(announced(kernel, None, commit).await, due, "{commit:?}");
    }
}

// A close announces the timers of the run that follows it too, if one commit wrote both.
#[tokio::test]
async fn a_pair_announces_the_timers_of_both_runs_unless_it_certainly_lost() {
    let refused = PairBehavior::SizeRefused;
    for (pair, commit, due) in [
        (
            PairBehavior::Applied,
            CommitBehavior::Applied,
            Some(SUCCESSOR_DUE),
        ),
        (
            PairBehavior::Duplicate,
            CommitBehavior::Applied,
            Some(SUCCESSOR_DUE),
        ),
        (
            PairBehavior::Error,
            CommitBehavior::Applied,
            Some(SUCCESSOR_DUE),
        ),
        (PairBehavior::Conflict, CommitBehavior::Applied, None),
        (PairBehavior::FenceLost, CommitBehavior::Applied, None),
        // The close is committed alone, and the next run has no timer yet.
        (refused, CommitBehavior::Applied, Some(RUN_DUE)),
        (refused, CommitBehavior::Error, Some(RUN_DUE)),
        (refused, CommitBehavior::Conflict, None),
    ] {
        let kernel = ContinueAsNewKernel::continued_as_new();
        assert_eq!(
            announced(kernel, Some(pair), commit).await,
            due,
            "{pair:?}, then {commit:?}"
        );
    }
}
