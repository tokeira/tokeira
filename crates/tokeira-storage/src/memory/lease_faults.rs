//! What can go wrong with one lease or control call of the in-memory store.
//!
//! The engine talks to DSQL over a connection, so a call can lose a race for a
//! row, never answer, or answer into a broken connection after it has
//! committed. The in-memory store does none of that by itself. This module lets
//! a test plan it: each handle on the store has a table of [`PlannedFault`]s,
//! and every method of [`LeaseRepository`](crate::LeaseRepository) and
//! [`ControlRepository`](crate::ControlRepository) asks the table first, before
//! it takes the store's lock. So does the one read of
//! [`RunRepository`](crate::RunRepository) with which a node begins to recover a
//! shard: the node has the lease by then, and nobody is served until it is done.
//!
//! In a build for tests a commit can fail as well: a node that never hears of its
//! commit can hand nothing on, and only its background loops find what the commit
//! has written. No other build has that fault, and its commits don't look for one.
//!
//! Clones of a handle share its table. [`InMemoryStore::with_own_lease_faults`]
//! gives a handle a table of its own, so a harness can fail the calls of one
//! node, or of the controller, and nobody else's.
//!
//! A planned fault hits once. A plan that is copied to several handles still
//! hits once in all: whichever makes the call first meets it. A harness that
//! can't know which node will be offered a shard plans the fault for each of
//! them. For a shard that nobody can recover, or a store that is slow for a
//! while, a plan can also hit every matching call until it is lifted
//! ([`PlannedFault::until_lifted`]).

use std::{
    collections::BTreeMap,
    fmt,
    future::Future,
    sync::{Arc, Mutex, MutexGuard, PoisonError},
    time::Duration,
};

use anyhow::{Result, anyhow};
use tokeira_types::ShardId;
#[cfg(any(test, feature = "test-support"))]
use tokeira_types::WorkflowId;
use tokio::sync::watch;

use super::InMemoryStore;

/// A call that a fault can be planned for: every one that takes, keeps, gives
/// back or reads a lease, every one that controllers share their state through,
/// and the first read of a recovery. In a build for tests also the commit of a
/// transition.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum LeaseCall {
    /// `prepare_to_take`: the release records its migrations.
    PrepareToTake,
    /// `try_acquire_bundle`: a node takes a shard.
    Take,
    /// `renew_bundle`: the owner extends its lease.
    Renew,
    /// `relinquish_bundle`: the owner gives its shard back.
    Release,
    /// `list_bundle_leases`: the controller reads who owns what.
    ListLeases,
    /// `upgrade_rows`: the leases and the state of an upgrade in one read.
    ReadUpgrade,
    /// `record_upgrade_finished`: a controller writes down that an upgrade is
    /// over.
    FinishUpgrade,
    /// `record_sighting`: a controller writes down what a node reported.
    RecordSighting,
    /// `clear_take_failures`: a shard is served again.
    ClearFailures,
    /// `forget_old_sightings`: nodes that went long ago are removed.
    ForgetSightings,
    /// `current_generation`: a controller reads the generation of the routes.
    ReadGeneration,
    /// `advance_generation`: a controller moves it on.
    AdvanceGeneration,
    /// `list_recovery_candidates_for_shard`: a node that took a shard reads what
    /// it has to recover before it serves it.
    ReadRecovery,
    /// `commit_transition`: a run takes its next step. It names its workflow and
    /// no shard.
    #[cfg(any(test, feature = "test-support"))]
    Commit,
}

/// The call as what its caller was doing, for a sentence such as "node-a's take
/// of shard 2 is applied".
impl fmt::Display for LeaseCall {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::PrepareToTake => "recording of the migrations",
            Self::Take => "take",
            Self::Renew => "renewal",
            Self::Release => "release",
            Self::ListLeases => "listing of the leases",
            Self::ReadUpgrade => "reading of the upgrade",
            Self::FinishUpgrade => "record of the upgrade's end",
            Self::RecordSighting => "record of a node's report",
            Self::ClearFailures => "clearing of the failed takes",
            Self::ForgetSightings => "removal of old reports",
            Self::ReadGeneration => "reading of the generation",
            Self::AdvanceGeneration => "advance of the generation",
            Self::ReadRecovery => "recovery",
            #[cfg(any(test, feature = "test-support"))]
            Self::Commit => "commit",
        })
    }
}

impl LeaseCall {
    /// Every call there is.
    pub const ALL: &[Self] = &[
        Self::PrepareToTake,
        Self::Take,
        Self::Renew,
        Self::Release,
        Self::ListLeases,
        Self::ReadUpgrade,
        Self::FinishUpgrade,
        Self::RecordSighting,
        Self::ClearFailures,
        Self::ForgetSightings,
        Self::ReadGeneration,
        Self::AdvanceGeneration,
        Self::ReadRecovery,
        #[cfg(any(test, feature = "test-support"))]
        Self::Commit,
    ];

    /// What the DSQL store says when this call has lost every try of its own
    /// against another transaction (SQLSTATE 40001). `None` where it has no such
    /// error: the store keeps a conflict in the removal of old reports to
    /// itself, because a later pass does the work again, and the conflict of a
    /// commit is an answer
    /// ([`CommitResult::Conflict`](crate::CommitResult::Conflict)).
    fn conflict(self) -> Option<&'static str> {
        Some(match self {
            Self::PrepareToTake => "failed to record this release's migrations",
            Self::Take => "DSQL serialization conflict during lease acquire",
            Self::Renew => "DSQL serialization conflict during lease renewal",
            Self::Release => "failed to relinquish shard lease",
            Self::ListLeases => "failed to list shard leases",
            Self::ReadUpgrade => "failed to read the leases and the upgrade",
            Self::FinishUpgrade => "failed to record the end of the upgrade",
            Self::RecordSighting => "failed to record a node's report",
            Self::ClearFailures => "failed to clear the failed takes of a shard",
            Self::ForgetSightings => return None,
            #[cfg(any(test, feature = "test-support"))]
            Self::Commit => return None,
            Self::ReadGeneration => "failed to read routing generation",
            Self::AdvanceGeneration => "failed to advance routing generation",
            Self::ReadRecovery => "failed to read the runs to recover",
        })
    }
}

/// How a call fails.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum CallFault {
    /// Another transaction committed first, also on each of the store's own
    /// tries. Nothing is applied, and the caller gets the error.
    Conflict,
    /// No answer comes, however long the caller waits. The call ends only when
    /// the caller drops it: because it has a deadline, was told to stop, or is
    /// gone.
    Hang {
        /// Whether the call had taken effect. The caller can't tell.
        applied: bool,
    },
    /// The call takes effect, and the connection breaks before the answer. The
    /// caller gets an error that isn't a conflict.
    LostAnswer,
    /// The call reaches the store only after this long, and is answered then,
    /// from what the store holds by that time. That is no failure, but another
    /// caller may have come first.
    Late(Duration),
    /// The call takes effect, and its answer is held back.
    #[cfg(any(test, feature = "test-support"))]
    HeldBack {
        /// How long after it was sent the call takes effect.
        applied: Duration,
        /// How long after it was sent the answer comes, or the connection breaks.
        answered: Duration,
        /// Whether the connection breaks then.
        lost: bool,
    },
}

/// The fault as the rest of a sentence that begins with a call.
impl fmt::Display for CallFault {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Conflict => "conflicts with another transaction",
            Self::Hang { applied: false } => "is not applied and never answers",
            Self::Hang { applied: true } => "is applied and never answers",
            Self::LostAnswer => "is applied, its answer is lost",
            Self::Late(by) => return write!(f, "reaches the store {by:?} late"),
            #[cfg(any(test, feature = "test-support"))]
            Self::HeldBack {
                applied,
                answered,
                lost,
            } => {
                let ends = if *lost { "is lost" } else { "comes" };
                return write!(
                    f,
                    "is applied after {applied:?}, its answer {ends} after {answered:?}"
                );
            }
        })
    }
}

/// What a call names, or what it has to name to meet a fault.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(super) struct Target {
    shard: Option<ShardId>,
    /// The workflow whose run a commit is for.
    #[cfg(any(test, feature = "test-support"))]
    workflow: Option<WorkflowId>,
}

impl Target {
    /// Whether a fault for this target is for a call that names `named`.
    fn takes(&self, named: &Self) -> bool {
        #[cfg(any(test, feature = "test-support"))]
        if self.workflow.is_some() && self.workflow != named.workflow {
            return false;
        }
        self.shard.is_none() || self.shard == named.shard
    }
}

impl From<Option<ShardId>> for Target {
    fn from(shard: Option<ShardId>) -> Self {
        Self {
            shard,
            #[cfg(any(test, feature = "test-support"))]
            workflow: None,
        }
    }
}

#[cfg(any(test, feature = "test-support"))]
impl From<&WorkflowId> for Target {
    fn from(workflow: &WorkflowId) -> Self {
        Self {
            shard: None,
            workflow: Some(workflow.clone()),
        }
    }
}

/// The target as the end of a call's name in a sentence.
impl fmt::Display for Target {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if let Some(shard) = self.shard {
            write!(f, " of shard {}", shard.0)?;
        }
        #[cfg(any(test, feature = "test-support"))]
        if let Some(workflow) = &self.workflow {
            write!(f, " of workflow {}", workflow.0)?;
        }
        Ok(())
    }
}

/// One fault that is to hit one call, or every one until it is lifted.
///
/// Cloning it doesn't plan a second fault: the clones share their count and
/// hit once between them, on whichever handle that is, and are lifted together.
#[derive(Clone, Debug)]
pub struct PlannedFault {
    call: LeaseCall,
    fault: CallFault,
    /// Only a call that names this.
    target: Target,
    /// Whether it hits every matching call until it is lifted.
    lasts: bool,
    progress: Arc<Mutex<Progress>>,
}

#[derive(Debug, Default)]
struct Progress {
    /// Matching calls still let through.
    spared: usize,
    has_hit: bool,
    /// No later call meets the fault.
    over: bool,
}

impl PlannedFault {
    /// `fault` for the next call of this kind, whatever its shard.
    ///
    /// # Panics
    ///
    /// For a conflict of `forget_old_sightings` or of a commit: the DSQL store
    /// returns no error for one.
    pub fn next(call: LeaseCall, fault: CallFault) -> Self {
        assert!(
            fault != CallFault::Conflict || call.conflict().is_some(),
            "no caller gets an error for a conflict of {call:?}"
        );
        Self {
            call,
            fault,
            target: Target::default(),
            lasts: false,
            progress: Arc::default(),
        }
    }

    /// Only for a call that names `shard`.
    pub fn for_shard(mut self, shard: ShardId) -> Self {
        self.target.shard = Some(shard);
        self
    }

    /// Only for a commit for a run of `workflow`. No other call names one.
    #[cfg(any(test, feature = "test-support"))]
    pub fn for_workflow(mut self, workflow: WorkflowId) -> Self {
        self.target.workflow = Some(workflow);
        self
    }

    /// Let `calls` matching calls through first.
    pub fn after(self, calls: usize) -> Self {
        lock(&self.progress).spared = calls;
        self
    }

    /// Hit every matching call from then on, until [`PlannedFault::lift`].
    ///
    /// A call that also meets a fault of the other kind, which hits once, meets
    /// only that one. Of two that last, it meets the one that was planned last.
    pub fn until_lifted(mut self) -> Self {
        self.lasts = true;
        self
    }

    /// Hit no later call. A call that met the fault before still ends as the
    /// fault says: one that never answers doesn't answer now.
    pub fn lift(&self) {
        lock(&self.progress).over = true;
    }

    /// Whether it has hit. A test whose fault hasn't has tested nothing.
    pub fn has_hit(&self) -> bool {
        lock(&self.progress).has_hit
    }

    /// Whether `news` can be this fault's hit. Two faults of one kind can't be
    /// told apart once both have hit.
    pub fn was_hit_by(&self, news: &LeaseFaultNews) -> bool {
        self.has_hit()
            && !news.given_up
            && (self.call, self.fault) == (news.call, news.fault)
            && self.target.takes(&news.target())
    }

    /// Whether this call meets the fault. Counts the call if it doesn't.
    fn meets(&self, call: LeaseCall, named: &Target) -> bool {
        if self.call != call || !self.target.takes(named) {
            return false;
        }
        let mut progress = lock(&self.progress);
        if progress.over {
            return false;
        }
        if progress.spared > 0 {
            progress.spared -= 1;
            return false;
        }
        progress.has_hit = true;
        progress.over = !self.lasts;
        true
    }
}

/// The plan as a sentence, with the calls that it still lets through.
impl fmt::Display for PlannedFault {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match (self.lasts, &*lock(&self.progress)) {
            (true, _) => write!(f, "every {}", self.call)?,
            (false, Progress { over: true, .. }) => write!(f, "a {}", self.call)?,
            (false, Progress { spared: 0, .. }) => write!(f, "the next {}", self.call)?,
            (false, Progress { spared, .. }) => {
                write!(f, "a {} after {spared} others", self.call)?;
            }
        }
        write!(f, "{} {}", self.target, self.fault)
    }
}

/// What has come of a planned fault.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LeaseFaultNews {
    /// The call that met the fault.
    pub call: LeaseCall,
    /// The shard it named, if it named one.
    pub shard: Option<ShardId>,
    /// The workflow whose run a commit was for.
    #[cfg(any(test, feature = "test-support"))]
    pub workflow: Option<WorkflowId>,
    /// The fault that it met.
    pub fault: CallFault,
    /// `false` when the call meets the fault. `true` when the caller of a call
    /// that never answers has given it up. One that never does hangs with its
    /// call, and that is what a test of such a fault looks for.
    pub given_up: bool,
}

impl LeaseFaultNews {
    fn target(&self) -> Target {
        Target {
            shard: self.shard,
            #[cfg(any(test, feature = "test-support"))]
            workflow: self.workflow.clone(),
        }
    }
}

/// The news as the rest of a sentence that begins with whose call it was:
/// "node-a's take of shard 2 is applied, its answer is lost".
impl fmt::Display for LeaseFaultNews {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}{}", self.call, self.target())?;
        if self.given_up {
            f.write_str(" is given up by its caller")
        } else {
            write!(f, " {}", self.fault)
        }
    }
}

/// First line of every method of the two traits: end the call here if a fault is
/// planned for it. `$again` is the same call once more, for a fault that lets
/// it take effect.
macro_rules! faulty {
    ($store:expr, $call:ident, $shard:expr, $again:expr) => {
        if let Some(fault) = $store.lease_faults.meet(LeaseCall::$call, $shard) {
            return fault.befall($again).await;
        }
    };
}
pub(super) use faulty;

/// The faults planned for one handle on the store, and what has come of them.
#[derive(Debug)]
pub(super) struct LeaseFaults {
    planned: Mutex<Vec<PlannedFault>>,
    /// What has happened since the harness last asked, oldest first.
    news: Mutex<Vec<LeaseFaultNews>>,
    calls: Mutex<BTreeMap<LeaseCall, usize>>,
    /// Whether every renewal waits, not only one.
    pub(super) renewals_stalled: watch::Sender<bool>,
}

impl Default for LeaseFaults {
    fn default() -> Self {
        Self {
            planned: Mutex::default(),
            news: Mutex::default(),
            calls: Mutex::default(),
            renewals_stalled: watch::Sender::new(false),
        }
    }
}

tokio::task_local! {
    /// Set while a call that met a fault runs its method again to take effect.
    /// That is still the same call, so it neither meets a fault nor counts.
    static TAKING_EFFECT: ();
}

impl LeaseFaults {
    /// The fault that this call meets, if one is planned for it.
    pub(super) fn meet(
        self: &Arc<Self>,
        call: LeaseCall,
        named: impl Into<Target>,
    ) -> Option<MetFault> {
        if TAKING_EFFECT.try_with(|()| ()).is_ok() {
            return None;
        }
        let target = named.into();
        *lock(&self.calls).entry(call).or_default() += 1;
        // One fault at most. The plans behind it neither meet nor count a call
        // that has failed already.
        let fault = {
            let mut planned = lock(&self.planned);
            let fault = planned
                .iter()
                .filter(|plan| !plan.lasts)
                .chain(planned.iter().rev().filter(|plan| plan.lasts))
                .find(|plan| plan.meets(call, &target))?
                .fault;
            planned.retain(|plan| !lock(&plan.progress).over);
            fault
        };
        let met = MetFault {
            faults: Arc::clone(self),
            call,
            target,
            fault,
        };
        met.tell(false);
        Some(met)
    }
}

/// A fault on its way to the call that met it.
#[must_use = "the call has met the fault and must fail as it says"]
pub(super) struct MetFault {
    faults: Arc<LeaseFaults>,
    call: LeaseCall,
    target: Target,
    fault: CallFault,
}

impl MetFault {
    /// End the call as the fault says. `effect` is the call itself; it runs
    /// only if the fault lets it take effect.
    pub(super) async fn befall<T>(self, effect: impl Future<Output = Result<T>>) -> Result<T> {
        match self.fault {
            CallFault::Conflict => Err(anyhow!(
                "error returned from database: change conflicts with another transaction, please \
                 retry: (OC000)"
            )
            .context(self.call.conflict().unwrap_or_default())),
            CallFault::Hang { applied } => {
                // Before the effect, so that a caller that gives up while the
                // effect waits for the store's lock is seen as well.
                let _given_up = TellWhenDropped(self);
                if applied {
                    // An effect that is refused changes nothing, and the caller
                    // learns of neither.
                    let _ = TAKING_EFFECT.scope((), effect).await;
                }
                std::future::pending().await
            }
            CallFault::Late(by) => {
                tokio::time::sleep(by).await;
                TAKING_EFFECT.scope((), effect).await
            }
            CallFault::LostAnswer => {
                TAKING_EFFECT.scope((), effect).await?;
                Err(connection_reset())
            }
            #[cfg(any(test, feature = "test-support"))]
            CallFault::HeldBack {
                applied,
                answered,
                lost,
            } => {
                let sent = tokio::time::Instant::now();
                tokio::time::sleep_until(sent + applied).await;
                let answer = TAKING_EFFECT.scope((), effect).await;
                tokio::time::sleep_until(sent + answered).await;
                if lost {
                    answer?;
                    return Err(connection_reset());
                }
                answer
            }
        }
    }

    fn tell(&self, given_up: bool) {
        lock(&self.faults.news).push(LeaseFaultNews {
            call: self.call,
            shard: self.target.shard,
            #[cfg(any(test, feature = "test-support"))]
            workflow: self.target.workflow.clone(),
            fault: self.fault,
            given_up,
        });
    }
}

struct TellWhenDropped(MetFault);

impl Drop for TellWhenDropped {
    fn drop(&mut self) {
        self.0.tell(true);
    }
}

/// What a caller gets whose connection broke before the answer.
fn connection_reset() -> anyhow::Error {
    let kind = std::io::ErrorKind::ConnectionReset;
    let message = "error communicating with database: connection reset by peer";
    std::io::Error::new(kind, message).into()
}

/// Every critical section is a few lines that leave nothing half done.
fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

impl InMemoryStore {
    /// Fail one of the calls made through this handle and its clones, as
    /// `fault` says.
    pub fn plan_lease_fault(&self, fault: PlannedFault) {
        lock(&self.lease_faults.planned).push(fault);
    }

    /// What has come of the planned faults since this was last asked, oldest
    /// first.
    pub fn take_lease_fault_news(&self) -> Vec<LeaseFaultNews> {
        std::mem::take(&mut *lock(&self.lease_faults.news))
    }

    /// How many calls of this kind were made through this handle and its
    /// clones, those that met a fault included.
    pub fn lease_calls(&self, call: LeaseCall) -> usize {
        lock(&self.lease_faults.calls)
            .get(&call)
            .copied()
            .unwrap_or_default()
    }
}

#[cfg(test)]
mod tests {
    use tokeira_types::{GenerationCounter, IncarnationId, RunKey, ShardEpoch};
    use uuid::Uuid;

    use super::{super::tests::start_transition, *};
    use crate::{
        ControlRepository, FailedTake, LeaseRepository, RunRepository, WriteFence,
        contract_tests::upgrade::report,
    };

    const SHARD: ShardId = ShardId(1);
    /// The run that a commit starts.
    const RUN: RunKey = RunKey(Uuid::from_u128(9));

    /// A node that holds shard 1 at epoch 1 and was once reported to have
    /// failed to take it, on a store that no migration is recorded on unless
    /// the call needs it.
    async fn store(call: LeaseCall) -> (InMemoryStore, IncarnationId) {
        let node = IncarnationId(Uuid::from_u128(7));
        let store = InMemoryStore::with_shard_count(4);
        store
            .try_acquire_bundle(SHARD, node.to_string(), "node:1".into())
            .await
            .unwrap();
        let failure = FailedTake {
            shard: SHARD,
            error: "no".into(),
        };
        store
            .record_sighting(&report(node, 1), &[failure])
            .await
            .unwrap();
        if !matches!(call, LeaseCall::Take | LeaseCall::Release) {
            store.make_previous_store().await;
        }
        (store, node)
    }

    async fn make(store: &InMemoryStore, node: IncarnationId, call: LeaseCall) -> Result<()> {
        let (owner, endpoint) = (node.to_string(), "node:2".to_owned());
        match call {
            LeaseCall::PrepareToTake => store.prepare_to_take().await,
            LeaseCall::Take => store
                .try_acquire_bundle(ShardId(2), owner, endpoint)
                .await
                .map(drop),
            LeaseCall::Renew => store
                .renew_bundle(SHARD, owner, ShardEpoch(1), endpoint, None)
                .await
                .map(drop),
            LeaseCall::Release => store
                .relinquish_bundle(SHARD, owner, ShardEpoch(1))
                .await
                .map(drop),
            LeaseCall::ListLeases => store.list_bundle_leases().await.map(drop),
            LeaseCall::ReadUpgrade => store.upgrade_rows().await.map(drop),
            LeaseCall::FinishUpgrade => store.record_upgrade_finished().await.map(drop),
            LeaseCall::RecordSighting => {
                store.record_sighting(&report(node, 2), &[]).await.map(drop)
            }
            LeaseCall::ClearFailures => store.clear_take_failures(SHARD, node).await,
            LeaseCall::ForgetSightings => store.forget_old_sightings().await,
            LeaseCall::ReadGeneration => store.current_generation().await.map(drop),
            LeaseCall::AdvanceGeneration => store
                .advance_generation(GenerationCounter::ZERO)
                .await
                .map(drop),
            LeaseCall::ReadRecovery => store
                .list_recovery_candidates_for_shard(SHARD, None, 10)
                .await
                .map(drop),
            LeaseCall::Commit => store
                .commit_transition(RUN, start_transition(RUN), WriteFence::Unfenced)
                .await
                .map(drop),
        }
    }

    /// Everything that one of the calls can change, without the times.
    async fn state(store: &InMemoryStore) -> String {
        let rows = store.upgrade_rows().await.unwrap();
        let leases: BTreeMap<_, _> = rows
            .leases
            .iter()
            .map(|lease| {
                let held = (!lease.is_free()).then_some(&lease.node_endpoint);
                (lease.bundle_id, (held, lease.epoch, lease.data_version))
            })
            .collect();
        format!(
            "{leases:?} {:?} {} {} {} {:?} {}",
            rows.sightings
                .iter()
                .map(|row| (row.node_id, row.stream))
                .collect::<Vec<_>>(),
            rows.failures.len(),
            rows.recorded,
            rows.finished,
            store.current_generation().await.unwrap(),
            store.load_run_identity(RUN).await.unwrap().is_some()
        )
    }

    // A fault planned for one node's handle fails that node's next call as
    // planned, lets it take effect or not as planned, and touches nobody else.
    #[tokio::test(start_paused = true)]
    async fn every_call_fails_as_planned_and_once() {
        let held_back = |lost| CallFault::HeldBack {
            applied: Duration::from_secs(1),
            answered: Duration::from_secs(3),
            lost,
        };
        for &call in LeaseCall::ALL {
            let (untouched, _) = store(call).await;
            let before = state(&untouched).await;
            let (done, node) = store(call).await;
            make(&done, node, call).await.unwrap();
            let after = state(&done).await;

            for fault in [
                CallFault::Conflict,
                CallFault::Hang { applied: false },
                CallFault::Hang { applied: true },
                CallFault::LostAnswer,
                CallFault::Late(Duration::from_secs(3)),
                held_back(false),
                held_back(true),
            ] {
                if fault == CallFault::Conflict && call.conflict().is_none() {
                    continue;
                }
                let (shared, node) = store(call).await;
                let handle = shared.clone().with_own_lease_faults();
                let planned = PlannedFault::next(call, fault);
                handle.plan_lease_fault(planned.clone());

                let began = tokio::time::Instant::now();
                let caller = handle.clone();
                let mut answer = Box::pin(tokio::time::timeout(
                    Duration::from_secs(3_600),
                    make(&caller, node, call),
                ));
                if let CallFault::HeldBack { applied, .. } = fault {
                    // It is there long before the caller hears of it.
                    for (after, expected) in
                        [(applied / 2, &before), (applied + applied / 2, &after)]
                    {
                        let early = tokio::time::timeout_at(began + after, answer.as_mut()).await;
                        assert!(early.is_err(), "{call:?} {fault:?}");
                        assert_eq!(&state(&shared).await, expected, "{call:?} {fault:?}");
                    }
                }
                let answer = answer.await;
                assert!(planned.has_hit(), "{call:?} {fault:?}");
                let applied = match fault {
                    CallFault::Conflict => {
                        let error = format!("{:#}", answer.unwrap().unwrap_err());
                        assert!(error.contains("OC000"), "{call:?}: {error}");
                        false
                    }
                    CallFault::Hang { applied } => {
                        assert!(answer.is_err(), "{call:?} {fault:?} answered");
                        applied
                    }
                    CallFault::LostAnswer => {
                        let error = format!("{:#}", answer.unwrap().unwrap_err());
                        assert!(error.contains("connection reset"), "{call:?}: {error}");
                        true
                    }
                    CallFault::Late(by) => {
                        answer.unwrap().unwrap();
                        assert_eq!(began.elapsed(), by, "{call:?}");
                        true
                    }
                    CallFault::HeldBack { answered, lost, .. } => {
                        assert_eq!(answer.unwrap().is_err(), lost, "{call:?}");
                        assert_eq!(began.elapsed(), answered, "{call:?}");
                        true
                    }
                };
                let expected = if applied { &after } else { &before };
                assert_eq!(&state(&shared).await, expected, "{call:?} {fault:?}");

                let given_up = handle
                    .take_lease_fault_news()
                    .into_iter()
                    .map(|news| {
                        assert_eq!((news.call, news.fault), (call, fault));
                        news.given_up
                    })
                    .collect::<Vec<_>>();
                let hangs = matches!(fault, CallFault::Hang { .. });
                assert_eq!(
                    given_up,
                    if hangs {
                        vec![false, true]
                    } else {
                        vec![false]
                    }
                );
                assert_eq!(handle.lease_calls(call), 1, "{call:?} {fault:?}");
                assert!(shared.take_lease_fault_news().is_empty());
                make(&handle, node, call).await.unwrap();
            }
        }
    }

    // A plan given to two nodes hits the first matching call that either makes,
    // after the calls that it lets through.
    #[tokio::test(start_paused = true)]
    async fn a_plan_that_two_handles_share_hits_once() {
        let store = InMemoryStore::with_shard_count(4);
        let nodes = [(); 2].map(|()| store.clone().with_own_lease_faults());
        let planned = PlannedFault::next(LeaseCall::Take, CallFault::LostAnswer)
            .for_shard(SHARD)
            .after(1);
        for node in &nodes {
            node.plan_lease_fault(planned.clone());
        }
        let take = |node: usize, shard: u32| {
            nodes[node].try_acquire_bundle(ShardId(shard), "a".into(), "a:1".into())
        };
        take(0, 2).await.unwrap();
        take(0, 1).await.unwrap();
        assert!(!planned.has_hit());
        take(1, 3).await.unwrap();
        take(1, 1).await.unwrap_err();
        assert!(planned.has_hit());
        take(0, 1).await.unwrap();
        take(1, 1).await.unwrap();
        assert!(nodes[0].take_lease_fault_news().is_empty());
        let news = nodes[1].take_lease_fault_news();
        let news: Vec<_> = news.iter().map(ToString::to_string).collect();
        assert_eq!(news, ["take of shard 1 is applied, its answer is lost"]);
        assert_eq!(nodes[1].lease_calls(LeaseCall::Take), 3);
    }

    // A plan for one workflow lets the commits of every other one through.
    #[tokio::test(start_paused = true)]
    async fn a_plan_for_a_workflow_hits_its_commit_alone() {
        let store = InMemoryStore::with_shard_count(4);
        let start = |name: &str| {
            let run = RunKey::new();
            let mut start = start_transition(run);
            start.next_state.workflow_id = WorkflowId(name.into());
            store.commit_transition(run, start, WriteFence::Unfenced)
        };
        let planned = PlannedFault::next(LeaseCall::Commit, CallFault::LostAnswer)
            .for_workflow(WorkflowId("mine".into()));
        store.plan_lease_fault(planned.clone());

        start("another").await.unwrap();
        assert!(!planned.has_hit());
        start("mine").await.unwrap_err();
        let news = store.take_lease_fault_news();
        assert!(planned.was_hit_by(&news[0]));
        let news: Vec<_> = news.iter().map(ToString::to_string).collect();
        assert_eq!(
            news,
            ["commit of workflow mine is applied, its answer is lost"]
        );
    }

    // A lasting plan hits each matching call on every handle that has it, behind
    // one that hits once, and none after it is lifted.
    #[tokio::test(start_paused = true)]
    async fn a_lasting_plan_hits_until_it_is_lifted() {
        let store = InMemoryStore::with_shard_count(4);
        let nodes = [(); 2].map(|()| store.clone().with_own_lease_faults());
        let late = Duration::from_secs(2);
        let slow = PlannedFault::next(LeaseCall::Take, CallFault::Late(late)).until_lifted();
        let failing = PlannedFault::next(LeaseCall::Take, CallFault::Conflict)
            .for_shard(SHARD)
            .until_lifted();
        let once = PlannedFault::next(LeaseCall::Take, CallFault::LostAnswer).for_shard(SHARD);
        for node in &nodes {
            for plan in [&slow, &failing, &once] {
                node.plan_lease_fault(plan.clone());
            }
        }
        let take = |node: usize, shard: u32| {
            nodes[node].try_acquire_bundle(ShardId(shard), "a".into(), "a:1".into())
        };
        let refusal = |error: anyhow::Error| format!("{error:#}");

        let lost = refusal(take(0, 1).await.unwrap_err());
        assert!(lost.contains("connection reset"), "{lost}");
        for node in [0, 1, 0] {
            let conflict = refusal(take(node, 1).await.unwrap_err());
            assert!(conflict.contains("OC000"), "{conflict}");
        }
        let began = tokio::time::Instant::now();
        take(1, 2).await.unwrap();
        assert_eq!(began.elapsed(), late);

        failing.lift();
        take(1, 1).await.unwrap();
        assert_eq!(began.elapsed(), 2 * late);
        slow.lift();
        take(0, 1).await.unwrap();
        assert_eq!(began.elapsed(), 2 * late);
        assert!([slow, failing, once].iter().all(PlannedFault::has_hit));
    }
}
