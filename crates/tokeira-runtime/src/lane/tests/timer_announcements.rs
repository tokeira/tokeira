//! Which answers to a commit announce its timers. The scanner hears of a stored timer
//! from nobody else until its next look for safety.

use super::*;
use tokeira_kernel::TimerState;

const EARLY: OffsetDateTime = OffsetDateTime::UNIX_EPOCH;
const LATE: OffsetDateTime = EARLY.saturating_add(Duration::minutes(1));

/// When the timers fire that a command gives its run, and a start the run that follows.
#[derive(Clone, Copy, Debug)]
struct Dues {
    run: Option<OffsetDateTime>,
    successor: Option<OffsetDateTime>,
}

struct TimedKernel<K>(K, Dues);

impl<K: Kernel> Kernel for TimedKernel<K> {
    fn apply(&self, loaded: LoadedRun, command: Command) -> Result<Transition, Reject> {
        let due = if matches!(command, Command::Start(_)) {
            self.1.successor
        } else {
            self.1.run
        };
        let mut transition = self.0.apply(loaded, command)?;
        transition.timer_ops = due
            .map(|fire_at| {
                TimerOp::Upsert(TimerState {
                    timer_id: "due".into(),
                    started_event_id: 1,
                    fire_at,
                })
            })
            .into_iter()
            .collect();
        Ok(transition)
    }
}

/// The due time that one attempt to commit announces, if any.
async fn announced(
    kernel: impl Kernel + Send + Sync + 'static,
    dues: Dues,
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
    // The answer to the caller is for other tests, and it may never come.
    let _ = tokio::time::timeout(
        std::time::Duration::from_secs(1),
        handle_message_with_successor(
            &TimedKernel(kernel, dues),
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
        ),
    )
    .await;
    let announced = owner.read().unwrap().timer_wake.take_changed();
    announced.get(&ShardId(0)).copied()
}

// A commit announces its timers unless it certainly wrote nothing.
#[tokio::test]
async fn a_commit_announces_its_timers_unless_it_certainly_lost() {
    let dues = Dues {
        run: Some(EARLY),
        successor: None,
    };
    for (commit, due) in [
        (CommitBehavior::Applied, Some(EARLY)),
        (CommitBehavior::Duplicate, Some(EARLY)),
        (CommitBehavior::Error, Some(EARLY)),
        (CommitBehavior::Conflict, None),
        (CommitBehavior::CurrentConflict, None),
        (CommitBehavior::FenceLost, None),
        (CommitBehavior::OverLimit, None),
        (CommitBehavior::NoConnection, None),
        (CommitBehavior::StoreClosed, None),
    ] {
        let kernel = MockKernel::new(SmallVec::new());
        assert_eq!(
            announced(kernel, dues, None, commit).await,
            due,
            "{commit:?}"
        );
    }
}

/// What a pair's outcome leaves in the store.
#[derive(Clone, Copy)]
enum Stored {
    Both,
    TheRun,
    Nothing,
}

// A close announces the earliest timer of the two runs, whichever has it, if one commit
// wrote both. The next run can have another lane, where its timer can fire before the
// commit is answered.
#[tokio::test(start_paused = true)]
async fn a_pair_announces_the_timers_of_both_runs_unless_it_certainly_lost() {
    let refused = PairBehavior::SizeRefused;
    let applied = CommitBehavior::Applied;
    for (pair, commit, stored) in [
        (PairBehavior::Applied, applied, Stored::Both),
        (PairBehavior::Duplicate, applied, Stored::Both),
        (PairBehavior::Error, applied, Stored::Both),
        (PairBehavior::Unanswered, applied, Stored::Both),
        (PairBehavior::Conflict, applied, Stored::Nothing),
        (PairBehavior::FenceLost, applied, Stored::Nothing),
        // The close is committed alone, and the next run has no timer yet.
        (refused, applied, Stored::TheRun),
        (refused, CommitBehavior::Error, Stored::TheRun),
        (refused, CommitBehavior::Conflict, Stored::Nothing),
    ] {
        for (run, successor) in [
            (Some(LATE), Some(EARLY)),
            (Some(EARLY), Some(LATE)),
            (Some(EARLY), None),
            (None, Some(EARLY)),
        ] {
            let due = match stored {
                Stored::Both => Some(EARLY),
                Stored::TheRun => run,
                Stored::Nothing => None,
            };
            let kernel = ContinueAsNewKernel::continued_as_new();
            let dues = Dues { run, successor };
            assert_eq!(
                announced(kernel, dues, Some(pair), commit).await,
                due,
                "{pair:?}, then {commit:?}, with {dues:?}"
            );
        }
    }
}
