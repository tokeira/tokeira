//! Finds the timeouts of commits that the store applied without an answer.
//!
//! A commit's timeouts are tracked once the store has answered it. If the connection breaks
//! before that, the store may have started a workflow task whose timeout nobody knows. No other
//! loop finds it, because they look only at what is tracked, and a run that waits for a worker
//! sends no command. It would wait until the next owner of its shard sweeps. v1.32.0 writes each
//! timeout as a task together with the change
//! (service/history/workflow/task_generator.go:517-545 @ v1.32.0).
//!
//! So whoever commits notes the run here and goes on. One loop reads each noted run, and tracks
//! what the stored state waits for as the sweep does. DSQL can apply a commit after its connection
//! has gone, for as long as a transaction may run. So a run whose state lacks the commit is read
//! again, at growing distances, until that time is over. What such a state waits for is tracked
//! as well: an earlier commit can be in it that had no answer either.
//!
//! An entry ends with the state that has the commit, with the end of that time, with the shard's
//! acquisition or with a state that can't be decoded. Only a store that doesn't answer keeps it
//! longer. Without entries the loop waits for the next one and has no clock.

use std::{
    collections::HashMap,
    future::Future,
    num::NonZeroUsize,
    sync::{Arc, Mutex, MutexGuard, RwLock},
    time::Duration,
};

use anyhow::{Result, anyhow};
use tokeira_clock::look_times::LookTimes;
use tokeira_kernel::{LoadedRun, WorkflowState};
use tokeira_storage::{
    answer::{DSQL_MAX_TRANSACTION, answer_within},
    codec::skip_unreadable_run,
};
use tokeira_types::{RunKey, TransitionSeq};
use tokio::{
    sync::Notify,
    time::{Instant, sleep_until, timeout_at},
};
use tokio_util::sync::CancellationToken;

use crate::{
    bounded::run_bounded,
    recovery::ANSWER_LIMIT,
    shard::{ShardAcquisition, ShardOwner},
};

/// Runs read at once. After an outage thousands can be due together, just when the store has
/// all the other work to catch up with. With reads of 10 ms these take 10,000 runs in 13 seconds.
const READS_AT_ONCE: NonZeroUsize = NonZeroUsize::new(8).expect("the loop reads");

/// The runs whose last commit has no answer. Clones share one list.
#[derive(Clone, Debug, Default)]
pub(crate) struct LostAnswers {
    runs: Arc<Mutex<HashMap<RunKey, LostAnswer>>>,
    noted: Arc<Notify>,
    /// Tells a test that the loop has looked.
    #[cfg(test)]
    pub(crate) looked: Arc<Notify>,
}

#[derive(Clone, Debug)]
struct LostAnswer {
    /// The commit's acquisition of the shard. The sweep of a later one tracks the run anyway.
    acquisition: ShardAcquisition,
    /// The commit is in every state from this one on, or it never will be.
    written: TransitionSeq,
    since: Instant,
    looks: LookTimes<Instant>,
}

/// A clock without a distance: a run is due at once, then after 1 second, 2, 4 and so on.
fn looks_from(now: Instant) -> LookTimes<Instant> {
    LookTimes::new(Duration::ZERO, Duration::ZERO, now)
}

impl LostAnswers {
    fn lock(&self) -> MutexGuard<'_, HashMap<RunKey, LostAnswer>> {
        self.runs.lock().expect("lost answers lock poisoned")
    }

    /// A commit has no answer that would bring each of `runs` to the state with this number.
    ///
    /// A run has one entry, since a look tracks all that its state waits for. The next commit
    /// without an answer replaces it, and gets the whole time to be applied. The one before loses
    /// nothing by that, even if the store has it and never gets the next: each look tracks the
    /// state that it reads, whatever its number.
    pub(crate) fn note(
        &self,
        runs: impl IntoIterator<Item = (RunKey, TransitionSeq)>,
        acquisition: &ShardAcquisition,
    ) {
        let since = Instant::now();
        self.lock().extend(runs.into_iter().map(|(run, written)| {
            let answer = LostAnswer {
                acquisition: acquisition.clone(),
                written,
                since,
                looks: looks_from(since),
            };
            (run, answer)
        }));
        self.noted.notify_one();
    }

    /// Whether the store may still apply a commit to `run` that nobody here will hear of.
    ///
    /// A lane keeps no state that it read meanwhile. On an older one it would refuse the
    /// timeout found here as unknown, and a refused timeout isn't tried again. v1.32.0 reads the
    /// state again for a timer task that is ahead of it
    /// (service/history/ndc_task_util.go:131-198 @ v1.32.0).
    pub(crate) fn unsettled(&self, run: RunKey) -> bool {
        self.lock().contains_key(&run)
    }

    /// Look at the noted runs until `shutdown`. `track` tracks what a state waits for, unless
    /// the acquisition is over by then.
    pub(crate) async fn run<Reading>(
        self,
        owner: Arc<RwLock<ShardOwner>>,
        read: impl Fn(RunKey) -> Reading,
        track: impl Fn(&WorkflowState, &ShardAcquisition),
        shutdown: CancellationToken,
    ) where
        Reading: Future<Output = Result<LoadedRun>>,
    {
        // The whole loop slows down while the store fails, at most to one try a minute. Each
        // run by itself would try as often, and thousands of them would never let the store
        // come back. There is no last try: to give up is to lose the timeout.
        let mut pace = looks_from(Instant::now());
        let rounds = async {
            loop {
                sleep_until(pace.next()).await;
                let noted = self.noted.notified();
                let next = self.lock().values().map(|lost| lost.looks.next()).min();
                match next {
                    None => noted.await,
                    Some(next) if next > Instant::now() => {
                        let _ = timeout_at(next, noted).await;
                    }
                    Some(_) => {
                        pace.begin(Instant::now());
                        let answered = self.look(&owner, &read, &track).await;
                        #[cfg(test)]
                        self.looked.notify_one();
                        let now = Instant::now();
                        match answered {
                            Ok(()) => pace.busy(now),
                            Err(error) => {
                                pace.nothing(now, None);
                                tracing::warn!(?error, "can't read the runs of unanswered commits");
                            }
                        }
                    }
                }
            }
        };
        shutdown.run_until_cancelled(rounds).await;
    }

    /// Look once at every run that is due, the one that is due longest first. A read that fails
    /// ends the round.
    async fn look<Reading>(
        &self,
        owner: &Arc<RwLock<ShardOwner>>,
        read: &impl Fn(RunKey) -> Reading,
        track: &impl Fn(&WorkflowState, &ShardAcquisition),
    ) -> Result<()>
    where
        Reading: Future<Output = Result<LoadedRun>>,
    {
        let now = Instant::now();
        let mut due = Vec::new();
        for (run, lost) in self.lock().iter() {
            if lost.looks.next() <= now {
                due.push((*run, lost.clone()));
            }
        }
        due.sort_by_key(|(run, lost)| (lost.looks.next(), *run));
        let looks = run_bounded(due, READS_AT_ONCE, |(run, lost)| async move {
            let over = self.settles(run, &lost, owner, read, track).await;
            let mut runs = self.lock();
            // The next commit of the run can have lost its answer too during the read.
            if let Some(entry) = runs.get_mut(&run)
                && (entry.since, entry.written) == (lost.since, lost.written)
            {
                if matches!(over, Ok(true)) {
                    runs.remove(&run);
                } else {
                    entry.looks.nothing(Instant::now(), None);
                }
            }
            over
        });
        looks.await.into_iter().try_for_each(|over| over.map(drop))
    }

    /// Track what the stored state of `run` waits for, and say whether the run needs no further
    /// look. A state without the noted commit is tracked too, for the sake of the commits before
    /// it.
    async fn settles<Reading>(
        &self,
        run: RunKey,
        lost: &LostAnswer,
        owner: &Arc<RwLock<ShardOwner>>,
        read: &impl Fn(RunKey) -> Reading,
        track: &impl Fn(&WorkflowState, &ShardAcquisition),
    ) -> Result<bool>
    where
        Reading: Future<Output = Result<LoadedRun>>,
    {
        if crate::serving_gate::validate(owner, &lost.acquisition).is_err() {
            return Ok(true);
        }
        let too_late = lost.since.elapsed() >= DSQL_MAX_TRANSACTION.unsigned_abs();
        let state = answer_within(ANSWER_LIMIT, read(run))
            .await
            .unwrap_or_else(|| Err(anyhow!("no answer within {ANSWER_LIMIT:?}")));
        match state {
            Ok(LoadedRun::Existing(state)) => {
                track(&state, &lost.acquisition);
                Ok(state.transition_seq >= lost.written || too_late)
            }
            Ok(LoadedRun::Absent) => Ok(too_late),
            Err(error) if skip_unreadable_run(run, "track an unanswered commit", &error) => {
                Ok(true)
            }
            Err(error) => Err(error),
        }
    }
}
