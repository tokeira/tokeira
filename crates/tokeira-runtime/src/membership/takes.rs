//! The shards this node is taking and giving up.
//!
//! A take can last as long as a shard's recovery, and a membership stream can
//! end at any moment, so neither may wait for the other. [`Takes`] owns every
//! take and every release under way, each in a task of its own, and belongs to
//! the client's `run`, not to a stream: a take goes on while the client dials
//! the controller again, and its outcome is kept until a stream has carried it.
//!
//! Invariants:
//! - A shard has at most one task, a take or a release, so the two never
//!   contend for one lease.
//! - Every offer gets an outcome, a refused one included.
//! - A take is told to end; it is never dropped. Its lease statement may commit
//!   after a drop, and the node would then hold a shard that it doesn't know.
//!   Dropping [`Takes`] aborts its tasks, so only the hard stop does that.
//! - Once a drain has begun, no take begins, and everything the node owns is
//!   given up.

use std::{
    collections::{BTreeMap, BTreeSet, HashMap, VecDeque},
    sync::{Arc, RwLock},
};

use anyhow::{Result, anyhow};
use tokeira_types::ShardId;
use tokio::task::{Id, JoinError, JoinSet};
use tokio_util::sync::CancellationToken;

use super::{MembershipShardLifecycle, TakeEnd};
use crate::{RuntimeDrain, SHARDS_RECOVERED_AT_ONCE, ShardOwner};

/// The most of an error's text that an outcome carries, in bytes. A heartbeat
/// may hold an outcome for each of the node's shards, and a cause with its
/// context fits in this many.
const MOST_ERROR_BYTES: usize = 1_024;

/// How a take ended, as a heartbeat reports it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct Outcome {
    pub(super) shard: ShardId,
    pub(super) result: TakeResult,
}

/// [`TakeEnd`] with its error as the text that a heartbeat carries.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) enum TakeResult {
    Serves,
    Failed(String),
    Refused,
}

/// How this node's latest take ended that wasn't refused.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(super) enum LastTake {
    /// No take has ended yet.
    #[default]
    None,
    Served,
    Failed,
}

/// What a finished task did.
enum Work {
    Take(TakeEnd),
    Release(Result<()>),
}

/// What a running task is doing, for a task that ends without saying so.
#[derive(Clone, Copy)]
enum Doing {
    Take,
    Release,
}

/// A task of [`Takes`] that has ended.
pub(super) struct Ended(Result<(Id, Work), JoinError>);

/// The takes and releases of one node. See the module documentation.
pub(super) struct Takes {
    lifecycle: Arc<dyn MembershipShardLifecycle>,
    shard_owner: Arc<RwLock<ShardOwner>>,
    drain: Arc<RuntimeDrain>,
    tasks: JoinSet<Work>,
    /// What each task was started for. Only looked up, never walked.
    doing: HashMap<Id, (ShardId, Doing)>,
    /// The takes that have begun, with the signal that ends each.
    running: BTreeMap<ShardId, CancellationToken>,
    /// Offers that wait for a running take to end or for their shard's release,
    /// in the order they came.
    waiting: VecDeque<ShardId>,
    /// Shards whose release is under way.
    releasing: BTreeSet<ShardId>,
    /// Shards to give up, in the order asked.
    releases: VecDeque<ShardId>,
    /// Shards that a draining node has tried to give up since the last heartbeat
    /// was due. One that it still owns, because the release failed, is tried
    /// again at the next heartbeat, not at once: a store that refuses would be
    /// asked without a pause.
    tried: BTreeSet<ShardId>,
    outcomes: Vec<Outcome>,
    last_take: LastTake,
    stopping: bool,
    news: bool,
}

impl Takes {
    pub(super) fn new(
        lifecycle: Arc<dyn MembershipShardLifecycle>,
        shard_owner: Arc<RwLock<ShardOwner>>,
        drain: Arc<RuntimeDrain>,
    ) -> Self {
        Self {
            lifecycle,
            shard_owner,
            drain,
            tasks: JoinSet::new(),
            doing: HashMap::new(),
            running: BTreeMap::new(),
            waiting: VecDeque::new(),
            releasing: BTreeSet::new(),
            releases: VecDeque::new(),
            tried: BTreeSet::new(),
            outcomes: Vec::new(),
            last_take: LastTake::None,
            stopping: false,
            news: false,
        }
    }

    /// Take the offered shards, in ascending order, as many at once as
    /// [`SHARDS_RECOVERED_AT_ONCE`] allows.
    ///
    /// An offer of a shard that is being taken already, or waits to be, adds
    /// nothing: placement is level-triggered, and the one outcome answers both.
    /// That holds during a drain too. A refusal sent while the shard's take has
    /// yet to end would contradict the same heartbeat's list of takes.
    pub(super) fn offer(&mut self, mut shards: Vec<ShardId>) {
        shards.sort_unstable();
        shards.dedup();
        for shard in shards {
            if self.running.contains_key(&shard) || self.waiting.contains(&shard) {
                continue;
            }
            if self.drain.is_draining() {
                self.record(shard, TakeResult::Refused);
            } else {
                self.waiting.push_back(shard);
            }
        }
        self.start_work();
    }

    /// Give up shards, one after another in the order asked. A shard whose take
    /// hasn't ended loses the take first.
    ///
    /// A release that fails is not asked for again here. The shard goes on
    /// answering, and the controller, which compares its plan with the leases,
    /// asks again.
    pub(super) fn relinquish(&mut self, shards: Vec<ShardId>) {
        for shard in shards {
            if let Some(at) = self.waiting.iter().position(|waiting| *waiting == shard) {
                self.waiting.remove(at);
                self.record(shard, TakeResult::Refused);
            }
            let owned = self
                .shard_owner
                .read()
                .expect("shard_owner lock poisoned")
                .epoch_of(shard)
                .is_some();
            // The release is queued even though the take gives its own lease
            // back: the take may have brought the shard into service just
            // before it is told to end.
            let taken = match self.running.get(&shard) {
                Some(end) => {
                    end.cancel();
                    true
                }
                None => false,
            };
            if (owned || taken)
                && !self.releasing.contains(&shard)
                && !self.releases.contains(&shard)
            {
                self.releases.push_back(shard);
            }
        }
        self.start_work();
    }

    /// Refuse every offer from now on, end the takes, and give up every shard.
    ///
    /// Asking again changes nothing: a controller repeats the directive, and
    /// beginning the drain again would take back "safe to terminate".
    ///
    /// Ownership moves before the work in flight has finished. That is safe
    /// because history is authority: a transition still executing for a shard
    /// that was given up is fenced at commit by its epoch, and the next owner's
    /// recovery rebuilds what wasn't committed.
    pub(super) fn begin_drain(&mut self) {
        if !self.drain.is_draining() {
            self.drain.begin();
            self.news = true;
        }
        for end in self.running.values() {
            end.cancel();
        }
        for shard in std::mem::take(&mut self.waiting) {
            self.record(shard, TakeResult::Refused);
        }
        self.start_work();
    }

    /// Drain because this process is about to end.
    pub(super) fn begin_stop(&mut self) {
        self.stopping = true;
        self.begin_drain();
    }

    /// Whether [`begin_stop`](Self::begin_stop) was called.
    pub(super) fn stopping(&self) -> bool {
        self.stopping
    }

    /// Whether the node is stopping and has given up everything, so that its
    /// process can end without leaving a lease behind.
    pub(super) fn finished(&self) -> bool {
        self.stopping && self.unfinished() == 0 && self.owned().is_empty()
    }

    /// The heartbeat interval has passed: ask again for the releases of a
    /// draining node that have failed since the last time.
    pub(super) fn heartbeat_due(&mut self) {
        self.news = true;
        self.tried.clear();
        self.start_work();
    }

    /// Whether there is something new to report since the last call.
    pub(super) fn take_news(&mut self) -> bool {
        std::mem::take(&mut self.news)
    }

    /// Whether a take or a release is under way, so that
    /// [`next_end`](Self::next_end) has something to wait for.
    pub(super) fn working(&self) -> bool {
        !self.tasks.is_empty()
    }

    /// Wait for a take or a release to end. Dropping the future loses nothing.
    pub(super) async fn next_end(&mut self) -> Ended {
        Ended(
            self.tasks
                .join_next_with_id()
                .await
                .expect("only called while a task is under way"),
        )
    }

    /// Record how a task ended, and every other that has ended by now, so that
    /// one heartbeat reports them all. Then start what waited for them.
    pub(super) fn settle(&mut self, ended: Ended) {
        let mut next = Some(ended.0);
        while let Some(ended) = next {
            self.settle_one(ended);
            next = self.tasks.try_join_next_with_id();
        }
        self.start_work();
        if self.drain.is_draining() && self.unfinished() == 0 {
            self.news = true;
        }
    }

    fn settle_one(&mut self, ended: Result<(Id, Work), JoinError>) {
        let (id, work) = match ended {
            Ok((id, work)) => (id, Ok(work)),
            Err(error) => (error.id(), Err(error)),
        };
        let (shard, doing) = self
            .doing
            .remove(&id)
            .expect("every task is recorded when it is started");
        // A task that panicked has cleared its shard's local state as it
        // unwound. Its lease, if it had one, lapses by itself.
        let work = work.unwrap_or_else(|error| match doing {
            Doing::Take => Work::Take(TakeEnd::Failed(anyhow!("the take broke off: {error}"))),
            Doing::Release => Work::Release(Err(anyhow!("the release broke off: {error}"))),
        });
        match work {
            Work::Take(end) => {
                self.running.remove(&shard);
                let result = match end {
                    TakeEnd::Serves => {
                        self.last_take = LastTake::Served;
                        TakeResult::Serves
                    }
                    TakeEnd::Failed(error) => {
                        tracing::warn!(
                            shard = shard.0,
                            error = format!("{error:#}"),
                            "taking a shard failed"
                        );
                        self.last_take = LastTake::Failed;
                        TakeResult::Failed(error_text(&error))
                    }
                    TakeEnd::Refused => {
                        tracing::debug!(shard = shard.0, "a take was refused");
                        TakeResult::Refused
                    }
                };
                self.record(shard, result);
            }
            Work::Release(result) => {
                self.releasing.remove(&shard);
                if let Err(error) = result {
                    tracing::warn!(
                        shard = shard.0,
                        error = format!("{error:#}"),
                        "giving up a shard failed"
                    );
                }
                self.tried.insert(shard);
            }
        }
    }

    /// Shards that still owe an outcome, in ascending order.
    pub(super) fn taking(&self) -> Vec<ShardId> {
        self.running
            .keys()
            .chain(&self.waiting)
            .copied()
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect()
    }

    /// How many takes and releases haven't ended, those that wait included.
    /// While this isn't zero the node may own, or be about to own, a shard that
    /// its ownership map doesn't show.
    pub(super) fn unfinished(&self) -> usize {
        self.running.len() + self.waiting.len() + self.releasing.len() + self.releases.len()
    }

    /// The outcomes that no stream has carried yet, oldest first.
    pub(super) fn outcomes(&self) -> &[Outcome] {
        &self.outcomes
    }

    /// Forget the first `count` outcomes, which a stream has carried.
    pub(super) fn carried(&mut self, count: usize) {
        self.outcomes.drain(..count);
    }

    /// How the latest take ended that wasn't refused.
    pub(super) fn last_take(&self) -> LastTake {
        self.last_take
    }

    fn record(&mut self, shard: ShardId, result: TakeResult) {
        self.outcomes.push(Outcome { shard, result });
        self.news = true;
    }

    fn owned(&self) -> Vec<ShardId> {
        let mut owned = self
            .shard_owner
            .read()
            .expect("shard_owner lock poisoned")
            .owned_shards()
            .collect::<Vec<_>>();
        owned.sort_unstable();
        owned
    }

    /// Start whatever has room and nothing to wait for.
    fn start_work(&mut self) {
        // Outside a drain, shards are given up one after another, so the
        // controller's order decides which moves first. A drain gives up
        // everything, and the process may end soon after. One release that
        // hangs must not keep the others until their leases lapse, so as many
        // go at once as takes do.
        let releases_at_once = if self.drain.is_draining() {
            for shard in self.owned() {
                if !self.running.contains_key(&shard)
                    && !self.releasing.contains(&shard)
                    && !self.releases.contains(&shard)
                    && !self.tried.contains(&shard)
                {
                    self.releases.push_back(shard);
                }
            }
            SHARDS_RECOVERED_AT_ONCE.get()
        } else {
            self.tried.clear();
            1
        };
        while self.releasing.len() < releases_at_once {
            let ready = self
                .releases
                .iter()
                .position(|shard| !self.running.contains_key(shard));
            let Some(shard) = ready.and_then(|at| self.releases.remove(at)) else {
                break;
            };
            self.releasing.insert(shard);
            let lifecycle = Arc::clone(&self.lifecycle);
            self.start(shard, Doing::Release, async move {
                Work::Release(lifecycle.relinquish_shard(shard).await)
            });
        }
        while self.running.len() < SHARDS_RECOVERED_AT_ONCE.get() {
            let ready = self.waiting.iter().position(|shard| {
                !self.releasing.contains(shard) && !self.releases.contains(shard)
            });
            let Some(shard) = ready.and_then(|at| self.waiting.remove(at)) else {
                break;
            };
            let end = CancellationToken::new();
            self.running.insert(shard, end.clone());
            let lifecycle = Arc::clone(&self.lifecycle);
            self.start(shard, Doing::Take, async move {
                Work::Take(lifecycle.take_shard(shard, end).await)
            });
        }
    }

    fn start(
        &mut self,
        shard: ShardId,
        doing: Doing,
        work: impl Future<Output = Work> + Send + 'static,
    ) {
        let id = self.tasks.spawn(work).id();
        self.doing.insert(id, (shard, doing));
    }
}

/// An error with its causes, cut to [`MOST_ERROR_BYTES`].
fn error_text(error: &anyhow::Error) -> String {
    let mut text = format!("{error:#}");
    text.truncate(text.floor_char_boundary(MOST_ERROR_BYTES));
    text
}
