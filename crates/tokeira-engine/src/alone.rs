//! The start of a process that runs alone, and the takes of its shards.
//!
//! Without a placement controller one process serves every shard. Its start has
//! two parts with a line between them. Up to the recording of this release's
//! migrations anything may fail, and an earlier release can still start on the
//! store instead. After the recording it can't, so nothing that fails there may
//! end the process. The process therefore listens as soon as the migrations are
//! recorded, and takes its shards beside its server ([`take_every_shard`]). Each
//! shard answers as soon as it is recovered. Until then a call for it gets an
//! answer that clients retry. One shard that can't be recovered costs the
//! others nothing, and is tried again as long as the process runs.
//!
//! Once every shard answers, the same task ends the upgrade ([`OwnShards`]). A
//! fleet leaves that to its controllers. A server that stops gives back the
//! shards that it took last ([`OwnShardsStop`]).
//!
//! [`AloneStart`] is what the rest of the process knows about this: what the
//! start waits for, and how far each shard has got. `/readyz` puts it into words
//! ([`crate::upgrade_readiness`]), and work that needs every shard waits for it.
//! A node of a fleet and a store in memory have such a handle too and never
//! write to it.
//!
//! A successor's address answers earlier, through a stand-in that refuses every
//! call as one to try again ([`crate::stand_in`]).
//!
//! An embedded engine takes its shards in the same way. Its host waits for the
//! start with a time limit, and [`embedded`] says what may still fail when.

pub(crate) mod embedded;

use std::{
    collections::{BTreeMap, BTreeSet},
    fmt,
    net::SocketAddr,
    sync::{Arc, Mutex, MutexGuard, OnceLock},
    time::Duration,
};

use anyhow::{Context, Result, anyhow, ensure};
use async_trait::async_trait;
use time::OffsetDateTime;
use tokeira_runtime::{
    RuntimeShutdownHandle, SHARDS_RECOVERED_AT_ONCE, SweepResult, TokeiraRuntime,
};
use tokeira_storage::{
    BundleLease, ControlRepository, LeaseRepository, RunRepository, SharedForms, SharedFormsHandle,
    dsql::ControlLeaseAcquireOutcome,
};
use tokeira_types::{ShardEpoch, ShardId};
use tokio::{sync::watch, task::JoinSet, time::Instant};
use tokio_util::sync::CancellationToken;
use tracing::{debug, info, warn};

use crate::{
    node_claim::{RELEASE_DRAIN_TIMEOUT, new_owner_id},
    stand_in::StandIn,
};

/// How long after its failure a shard is taken again. Fleets wait as long: there
/// the controller offers a shard again after its `RETRY_AFTER`.
pub(crate) const SHARD_RETRY_INTERVAL: Duration = Duration::from_secs(5);

/// How long after its failure a try to record the end of the upgrade is
/// repeated, and how long each may take. What waits for that end are a few
/// calls that change shared data, and their clients try again for longer.
const FINISH_RETRY_INTERVAL: Duration = Duration::from_secs(5);

/// How long a stop waits for the takes under way before it reads which leases
/// they have left. A take begins with its lease, and has it well within this
/// time from a store that answers. What can take longer is the recovery, and
/// that needn't be over.
const TAKES_END_TIMEOUT: Duration = Duration::from_secs(1);

/// How many different causes of one shard's failures get a warning each. An
/// error can name something new in every try, and a shard may fail for days.
const CAUSES_TOLD: usize = 8;

/// The most of an error that is kept for each shard.
const MOST_ERROR_BYTES: usize = 1024;

/// How far a process that runs alone has got with one shard.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum ShardTake {
    /// Its first take hasn't ended.
    Waiting,
    /// It answers.
    Recovered,
    /// Its last take failed, and another one follows.
    Failed {
        /// Why the last take failed.
        error: String,
        /// When the first of the takes failed that have failed in a row.
        since: Instant,
    },
}

/// How far a process that runs alone has got with each of its shards, by the
/// number of the shard.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct ShardTakes(Vec<ShardTake>);

impl ShardTakes {
    pub(crate) fn all_waiting(shards: u32) -> Self {
        Self((0..shards).map(|_| ShardTake::Waiting).collect())
    }

    /// Whether the first take of every shard has ended, however it did. It stays
    /// so from then on.
    pub(crate) fn each_tried(&self) -> bool {
        !self.0.contains(&ShardTake::Waiting)
    }

    /// How many shards answer.
    pub(crate) fn answering(&self) -> usize {
        self.0
            .iter()
            .filter(|take| **take == ShardTake::Recovered)
            .count()
    }

    /// How many shards the store has.
    pub(crate) fn len(&self) -> usize {
        self.0.len()
    }

    /// The shards whose last take failed, in order, with the error and the time
    /// since when they have failed.
    pub(crate) fn failed(&self) -> impl Iterator<Item = (ShardId, &str, Instant)> {
        (0..).zip(&self.0).filter_map(|(shard, take)| match take {
            ShardTake::Failed { error, since } => Some((ShardId(shard), error.as_str(), *since)),
            ShardTake::Waiting | ShardTake::Recovered => None,
        })
    }

    /// The shards that don't answer, in order.
    pub(crate) fn silent(&self) -> Vec<ShardId> {
        let takes = (0..).map(ShardId).zip(&self.0);
        takes
            .filter(|(_, take)| **take != ShardTake::Recovered)
            .map(|(shard, _)| shard)
            .collect()
    }

    pub(crate) fn set(&mut self, ShardId(shard): ShardId, take: ShardTake) {
        self.0[shard as usize] = take;
    }
}

/// What the start of a process that runs alone is doing.
#[derive(Clone, Debug, PartialEq)]
pub(crate) enum Stage {
    /// It works and waits for nobody.
    Working,
    /// Another process holds a claim that this one needs.
    WaitsForHolder {
        /// The name of the claim.
        claim: &'static str,
        /// The process that holds it.
        owner: String,
    },
    /// The process that held the claim is gone without releasing it, and its
    /// last transaction may still commit.
    WaitsOut {
        /// The name of the claim.
        claim: &'static str,
        /// When none of them can any more.
        until: OffsetDateTime,
    },
    /// Like [`Self::WaitsOut`], but the hold was this process's own. A successor
    /// can lose its claim, or give it up without an answer to the release, and
    /// has to wait for its own last transactions then.
    WaitsOutOwn {
        /// The name of the claim.
        claim: &'static str,
        /// When none of them can commit any more.
        until: OffsetDateTime,
    },
    /// The store fails, and a successor asks it again until it answers. The
    /// successor has no claim then, and can be the only process that is left.
    StoreAway {
        /// The last failure, with its causes.
        error: String,
    },
    /// The migrations are recorded, and the process takes calls.
    Taking(ShardTakes),
}

impl Stage {
    /// Whether the first take of a shard is still to come or under way.
    pub(crate) fn shards_wait(&self) -> bool {
        matches!(self, Self::Taking(takes) if !takes.each_tried())
    }

    /// How many shards of a process that runs alone answer. Zero for others.
    pub(crate) fn answering(&self) -> usize {
        match self {
            Self::Taking(takes) => takes.answering(),
            Self::Working
            | Self::WaitsForHolder { .. }
            | Self::WaitsOut { .. }
            | Self::WaitsOutOwn { .. }
            | Self::StoreAway { .. } => 0,
        }
    }
}

/// The parts of the start. From the claim on, their lengths make up the time in
/// which nothing answers. Each lasts until the next one begins.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum Part {
    /// Everything before the claim: connecting, and preparing the schema.
    Prepare,
    /// Taking the cluster's claim, with the wait for its holder.
    Claim,
    /// The wait for the last transactions of a holder that has gone.
    Quiescence,
    /// Everything between the claim and the recording.
    Build,
    /// Recording the migrations, with the wait for an embedded engine's claim.
    Record,
    /// The takes.
    Take,
}

/// What the last hold tells a process that may need to serve again.
#[derive(Clone, Copy, Debug)]
pub(crate) struct TakeBack {
    /// Start of the wait, including the time spent finishing the drain.
    pub(crate) released: Instant,
    /// The actual port on which callers found the server before it stopped.
    pub(crate) addr: SocketAddr,
    /// The stand-in reports progress against the same shard count.
    pub(crate) shards: u32,
}

/// The start of a process that runs alone: what it does now, how long its parts
/// took, and the token that tells the process to stop.
///
/// Clones share all of it. For a process that has company, nobody writes to it.
#[derive(Clone, Debug)]
pub(crate) struct AloneStart {
    /// See [`Self::owner`].
    owner: Arc<str>,
    /// The listener must remember a take even if its successor has
    /// already given the store back by the time it looks.
    pub(crate) handover: tokeira_storage::dsql::HandoverFences,
    /// Only an embedded successor waits with a cluster identity. Its host
    /// decides whether to try another build after a failure.
    pub(crate) embedded_successor: Option<Arc<tokeira_storage::dsql::ControlLeaseClusterIdentity>>,
    /// The release used both to choose whom to ask and to identify our hold.
    pub(crate) release: &'static str,
    /// A returning process must regain this address before it tries to
    /// take the claim, even if the configured address used port zero.
    pub(crate) returning: Option<TakeBack>,
    stage: watch::Sender<Stage>,
    begun: Arc<Mutex<BTreeMap<Part, Instant>>>,
    /// See [`Self::noticed_after`].
    noticed: Arc<Mutex<Option<Duration>>>,
    /// The claim that this process took last, until it has released it or has
    /// seen that another process holds it. A take that finds an expired hold
    /// isn't told whose it was, and by then no look can tell.
    own_hold: Arc<Mutex<Option<&'static str>>>,
    /// See [`Self::unanswered`].
    unanswered: Arc<Mutex<Option<ControlLeaseAcquireOutcome>>>,
    /// See [`Self::listen`]. It is gone with the last handle on the start.
    stand_in: Arc<OnceLock<Arc<StandIn>>>,
    listening: Listening,
    /// The tasks of the last build. See [`Self::end_build`].
    building: Arc<Mutex<Option<[RuntimeShutdownHandle; 2]>>>,
    stop: CancellationToken,
}

/// Whether a stand-in listens for the process, or has done so. If so, this is
/// how many shards its store has.
///
/// It is apart from the stand-in, for those who tell about the start and must
/// not keep the address open.
pub(crate) type Listening = Arc<OnceLock<u32>>;

impl Default for AloneStart {
    /// The start of a process that is never told to stop.
    fn default() -> Self {
        Self::new(CancellationToken::new())
    }
}

impl AloneStart {
    /// `stop` is cancelled when the process is told to stop. No take begins
    /// after that.
    pub(crate) fn new(stop: CancellationToken) -> Self {
        Self::for_owner(
            stop,
            new_owner_id().into(),
            tokeira_build_info::TOKEIRA_VERSION,
            None,
        )
    }

    /// A host can have two engines in one process. Give each takeover its
    /// own owner, stable across the looks, attempts and any repeated build.
    pub(crate) fn embedded_successor(
        stop: CancellationToken,
        cluster: tokeira_storage::dsql::ControlLeaseClusterIdentity,
    ) -> Self {
        let owner = format!("engine-{}", tokeira_types::IncarnationId::new());
        let mut start = Self::for_owner(
            stop,
            owner.into(),
            tokeira_build_info::TOKEIRA_VERSION,
            None,
        );
        start.embedded_successor = Some(Arc::new(cluster));
        start
    }

    fn for_owner(
        stop: CancellationToken,
        owner: Arc<str>,
        release: &'static str,
        returning: Option<TakeBack>,
    ) -> Self {
        Self {
            owner,
            handover: Default::default(),
            embedded_successor: None,
            release,
            returning,
            stage: watch::Sender::new(Stage::Working),
            begun: Arc::new(Mutex::new(BTreeMap::from([(
                Part::Prepare,
                Instant::now(),
            )]))),
            noticed: Arc::default(),
            own_hold: Arc::default(),
            unanswered: Arc::default(),
            stand_in: Arc::default(),
            listening: Listening::default(),
            building: Arc::default(),
            stop,
        }
    }

    /// An embedded engine's preparation is over before this handle exists, and
    /// took `length`. Without this the log would say that it took no time.
    pub(crate) fn prepared_in(self, length: Duration) -> Self {
        let mut begun = self
            .begun
            .lock()
            .expect("the lock on the start's times is poisoned");
        if let Some(began) = begun.get_mut(&Part::Prepare)
            && let Some(earlier) = began.checked_sub(length)
        {
            *began = earlier;
        }
        drop(begun);
        self
    }

    /// A separate recovery and stand-in for the next hold.
    pub(crate) fn after_handover(&self, released: Instant, addr: SocketAddr, shards: u32) -> Self {
        // A slow successor asks only the owner it first saw. It must
        // recognise us again even though the new hold has a higher fence.
        let mut next = Self::for_owner(
            self.stop.clone(),
            self.owner.clone(),
            self.release,
            Some(TakeBack {
                released,
                addr,
                shards,
            }),
        );
        next.handover = self.handover.clone();
        next
    }

    /// The name by which a listener takes the cluster's claim, one for the
    /// process. A successor can take the claim more than once, and knows a hold
    /// of its own by it.
    pub(crate) fn owner(&self) -> &str {
        &self.owner
    }

    /// An attempt to take the claim is over. `unanswered` is what the claim's
    /// repository says since then about the attempts that got no answer
    /// ([`tokeira_storage::dsql::ConnectionControlLeaseRepository::unanswered_claim`]).
    pub(crate) fn attempted(&self, unanswered: Option<ControlLeaseAcquireOutcome>) {
        *self
            .unanswered
            .lock()
            .expect("the lock on the unanswered attempts is poisoned") = unanswered;
    }

    /// Whether the claim may be this start's although no attempt got it, and if
    /// so, what the last such attempt found.
    pub(crate) fn unanswered(&self) -> Option<ControlLeaseAcquireOutcome> {
        *self
            .unanswered
            .lock()
            .expect("the lock on the unanswered attempts is poisoned")
    }

    /// Cancelled when the process is told to stop.
    pub(crate) fn stop(&self) -> &CancellationToken {
        &self.stop
    }

    /// Have a stand-in answer at `addr` until the server does, for a successor
    /// whose store has so many `shards`. The process counts as ready from then
    /// on, whatever its start waits for
    /// ([`crate::upgrade_readiness::answer_alone`]).
    ///
    /// A start does this once, before it looks for the claim. If it has to give
    /// the claim back and wait again, the stand-in goes on.
    pub(crate) async fn listen(&self, addr: SocketAddr, shards: u32) -> Result<()> {
        let stand_in = Arc::new(StandIn::listen(addr).await?);
        let addr = stand_in.addr();
        ensure!(self.stand_in.set(stand_in).is_ok(), "it listens already");
        info!(
            %addr,
            "listening; until this process has the cluster it refuses every call as one to try \
             again"
        );
        self.listening.get_or_init(|| shards);
        // What the start does stays the same. What it says about that doesn't.
        self.stage.send_modify(|_| {});
        Ok(())
    }

    /// What answers for the server, if the process is a successor. It may have
    /// left already.
    pub(crate) fn stand_in(&self) -> Option<&Arc<StandIn>> {
        self.stand_in.get()
    }

    pub(crate) fn listening(&self) -> &Listening {
        &self.listening
    }

    fn set(&self, stage: Stage) {
        self.stage.send_if_modified(|now| {
            let changes = *now != stage;
            *now = stage;
            changes
        });
    }

    /// `part` begins, and waits for nobody yet.
    ///
    /// A successor can go back to its wait for the claim. The build that it gave
    /// up then belongs to that wait, so that the parts still add up.
    pub(crate) fn enter(&self, part: Part) {
        let mut begun = self
            .begun
            .lock()
            .expect("the lock on the start's times is poisoned");
        begun.retain(|other, _| *other <= part);
        begun.entry(part).or_insert_with(Instant::now);
        drop(begun);
        // This part begins with a question to the store. Until it is answered,
        // nothing says that a store which has failed is back.
        let asks = part == Part::Claim;
        if asks && matches!(*self.stage.borrow(), Stage::StoreAway { .. }) {
            return;
        }
        self.works();
    }

    /// A successor saw the last holder of the claim `ago` before the attempt
    /// that took it. The holder released it in between.
    pub(crate) fn noticed_after(&self, ago: Duration) {
        *self
            .noticed
            .lock()
            .expect("the lock on the start's times is poisoned") = Some(ago);
    }

    /// The most that a successor added to the time in which nothing answers by
    /// looking only now and then, if it waited for a holder at all.
    pub(crate) fn noticed_ms(&self) -> Option<u64> {
        let noticed = self
            .noticed
            .lock()
            .expect("the lock on the start's times is poisoned");
        noticed.map(whole_millis)
    }

    /// The wait that was told last is over.
    pub(crate) fn works(&self) {
        self.set(Stage::Working);
    }

    /// `owner` holds `claim`, and the start waits for it.
    pub(crate) fn waits_for(&self, claim: &'static str, owner: &str) {
        // An embedded engine has a claim of its own, and leaves this one's.
        self.own_hold().take_if(|own| *own == claim);
        let owner = owner.to_owned();
        self.set(Stage::WaitsForHolder { claim, owner });
    }

    /// The holder of `claim` is gone, and the start waits until `until`.
    pub(crate) fn waits_out(&self, claim: &'static str, until: OffsetDateTime) {
        self.set(Stage::WaitsOut { claim, until });
    }

    /// The last hold of `claim` was this process's own, and ended without a
    /// release. The start waits until `until`.
    pub(crate) fn waits_out_own(&self, claim: &'static str, until: OffsetDateTime) {
        *self.own_hold() = Some(claim);
        self.set(Stage::WaitsOutOwn { claim, until });
    }

    /// The store failed with `error`, and the start asks it again.
    pub(crate) fn store_away(&self, error: String) {
        self.set(Stage::StoreAway { error });
    }

    /// The process has released its claim, and the store has confirmed that.
    pub(crate) fn released(&self) {
        *self.own_hold() = None;
    }

    fn own_hold(&self) -> MutexGuard<'_, Option<&'static str>> {
        self.own_hold
            .lock()
            .expect("the lock on the process's own hold is poisoned")
    }

    /// The process has `claim` now. If its last holder ended without a release,
    /// the start waits until `quiescent_at` for that one's last transactions.
    pub(crate) fn took(&self, claim: &'static str, quiescent_at: Option<OffsetDateTime>) {
        let after_itself = self.own_hold().replace(claim) == Some(claim);
        self.enter(Part::Quiescence);
        match quiescent_at {
            None => {}
            Some(until) if after_itself => self.waits_out_own(claim, until),
            Some(until) => self.waits_out(claim, until),
        }
    }

    /// The build that begins runs its tasks in `tasks`.
    pub(crate) fn builds(&self, tasks: [RuntimeShutdownHandle; 2]) {
        *self.building() = Some(tasks);
    }

    /// End every task of the last build that works by itself, and wait for it,
    /// for a process that will build again on the same connections. An error
    /// means that one is still running, and the process must not do that.
    ///
    /// It goes by the handles and not by the build, which may have been dropped:
    /// that tells the tasks to end, and doesn't wait for them.
    ///
    /// This doesn't wait for the dispatchers of the runtime's lanes, which end
    /// only once the last handle on the runtime has gone. Until then each waits
    /// for a command. A failed build never served, and a stack that handed
    /// over closed its listener and drained its calls before reaching here.
    pub(crate) async fn end_build(&self) -> Result<()> {
        let Some(building) = self.building().take() else {
            return Ok(());
        };
        for tasks in &building {
            tasks.begin_shutdown();
        }
        let deadline = std::time::Instant::now() + RELEASE_DRAIN_TIMEOUT;
        for tasks in &building {
            tasks.wait(deadline).await.with_context(|| {
                format!(
                    "the tasks of a build that was given up didn't end within \
                     {RELEASE_DRAIN_TIMEOUT:?}"
                )
            })?;
        }
        Ok(())
    }

    /// How many tasks [`Self::end_build`] would wait for now.
    #[cfg(test)]
    pub(crate) fn tasks_to_join(&self) -> usize {
        let building = self.building();
        let tasks = building.iter().flatten();
        tasks.map(RuntimeShutdownHandle::remaining_tasks).sum()
    }

    fn building(&self) -> MutexGuard<'_, Option<[RuntimeShutdownHandle; 2]>> {
        self.building
            .lock()
            .expect("the lock on the build's tasks is poisoned")
    }

    /// The migrations are recorded, and the takes of all `shards` are to come.
    pub(crate) fn recorded(&self, shards: u32) {
        self.enter(Part::Take);
        self.publish(ShardTakes::all_waiting(shards));
    }

    pub(crate) fn publish(&self, takes: ShardTakes) {
        self.set(Stage::Taking(takes));
    }

    /// Follow the start. The channel closes when the last handle is gone.
    pub(crate) fn watch(&self) -> watch::Receiver<Stage> {
        self.stage.subscribe()
    }

    /// Whether this process runs alone and has recorded the migrations.
    pub(crate) fn takes_shards(&self) -> bool {
        matches!(*self.stage.borrow(), Stage::Taking(_))
    }

    /// Wait until the first take of every shard has ended. A process that takes
    /// none doesn't wait.
    pub(crate) async fn every_shard_tried(&self) {
        // This handle keeps the channel open, so the wait can't fail.
        let _ = self.watch().wait_for(|stage| !stage.shards_wait()).await;
    }

    /// How long `part` took, if it happened and is over.
    fn length(&self, part: Part) -> Option<u64> {
        let begun = self
            .begun
            .lock()
            .expect("the lock on the start's times is poisoned");
        let from = *begun.get(&part)?;
        let (_, until) = begun.range(part..).nth(1)?;
        Some(millis(from, *until))
    }

    /// How long after the recording `at` was.
    fn after_recording(&self, at: Instant) -> Option<u64> {
        let begun = self
            .begun
            .lock()
            .expect("the lock on the start's times is poisoned");
        Some(millis(*begun.get(&Part::Take)?, at))
    }
}

fn millis(from: Instant, until: Instant) -> u64 {
    whole_millis(until.saturating_duration_since(from))
}

fn whole_millis(length: Duration) -> u64 {
    u64::try_from(length.as_millis()).unwrap_or(u64::MAX)
}

/// Wait for the end of the process, whichever way it begins: `stop` is its
/// signal, and `background` ends when it gives up by itself.
async fn ended(stop: &CancellationToken, background: &CancellationToken) {
    tokio::select! {
        () = stop.cancelled() => {}
        () = background.cancelled() => {}
    }
}

/// What a process that runs alone does once it has recorded the migrations: it
/// takes every shard, and then ends the upgrade.
///
/// A listener and an embedded engine both run it as one of their background
/// tasks. While the process serves, nothing waits for its end, which can be far
/// away if a shard fails.
pub(crate) struct OwnShards<R: RunRepository + 'static> {
    pub(crate) runtime: Arc<TokeiraRuntime<R>>,
    /// How many shards the store has.
    pub(crate) shards: u32,
    pub(crate) start: AloneStart,
    /// Cancelled when the first take of every shard has ended.
    pub(crate) each_tried: CancellationToken,
    /// Cancelled when the process gives up, for example without its claim, or
    /// when its server stops.
    pub(crate) background: CancellationToken,
    pub(crate) control: Arc<dyn ControlRepository>,
    /// What the process's writers of shared data go by.
    pub(crate) shared_forms: SharedFormsHandle,
}

impl<R> OwnShards<R>
where
    R: LeaseRepository + RunRepository + 'static,
{
    /// Take the shards, and record the end of the upgrade once each of them
    /// answers. The caller holds the claim and has recorded the migrations.
    pub(crate) async fn serve(self) {
        let (stop, background) = (self.start.stop.clone(), self.background.clone());
        let all = take_every_shard(
            self.runtime,
            self.shards,
            self.start,
            self.each_tried,
            self.background,
        );
        if all.await {
            finish_upgrade(&*self.control, &self.shared_forms, &stop, &background).await;
        }
    }
}

/// The leases of a process that runs alone, whatever its store.
#[async_trait]
trait OwnLeases: Send + Sync {
    /// See [`TokeiraRuntime::unexpired_self_assigned_leases`].
    async fn unexpired(&self) -> Result<Vec<(ShardId, ShardEpoch)>>;

    /// See [`TokeiraRuntime::release_self_assigned_leases`].
    async fn release(&self, leases: Vec<(ShardId, ShardEpoch)>) -> Result<()>;
}

#[async_trait]
impl<R> OwnLeases for TokeiraRuntime<R>
where
    R: LeaseRepository + RunRepository + 'static,
{
    async fn unexpired(&self) -> Result<Vec<(ShardId, ShardEpoch)>> {
        self.unexpired_self_assigned_leases().await
    }

    async fn release(&self, leases: Vec<(ShardId, ShardEpoch)>) -> Result<()> {
        self.release_self_assigned_leases(leases).await
    }
}

/// How a server that runs alone gives its shards back when it stops.
///
/// Its leases last for 30 seconds and are never renewed. A server that is
/// stopped sooner after its last take, for example because of a wrong setting,
/// would keep the next one from its shards until they expire. One that has run
/// for longer has nothing to give back, and a single read says so.
///
/// Both halves need the claim on the store. It keeps the next process from a
/// shard while this one still works there. A process that has lost it leaves its
/// leases alone, because the next one may have the shards by then.
pub(crate) struct OwnShardsStop {
    /// The task that takes the shards, which can end before the other work.
    takes: RuntimeShutdownHandle,
    leases: Arc<dyn OwnLeases>,
}

impl fmt::Debug for OwnShardsStop {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("OwnShardsStop")
            .field("takes", &self.takes)
            .finish_non_exhaustive()
    }
}

impl OwnShardsStop {
    /// The stop of the server whose shards `takes` takes for `runtime`.
    pub(crate) fn new<R>(takes: RuntimeShutdownHandle, runtime: Arc<TokeiraRuntime<R>>) -> Self
    where
        R: LeaseRepository + RunRepository + 'static,
    {
        Self {
            takes,
            leases: runtime,
        }
    }

    /// Take no further shard.
    pub(crate) fn begin(&self) {
        self.takes.begin_shutdown();
    }

    /// What has to be given back, after [`Self::begin`]. Nothing if the store
    /// doesn't say so by `limit`.
    pub(crate) async fn held(&self, limit: Instant) -> Vec<(ShardId, ShardEpoch)> {
        let held = async {
            // From a store that answers, a take that goes on for longer has its
            // lease already. One that gets its lease only after the read below
            // leaves that shard to the next process when the lease has expired.
            let takes_end = std::time::Instant::now() + TAKES_END_TIMEOUT;
            let _ = self.takes.wait(takes_end).await;
            self.leases.unexpired().await
        };
        in_time(limit, held).await.unwrap_or_default()
    }

    /// Give back what [`Self::held`] found, once the server's work is over.
    ///
    /// `limit` can cut off a release that the store still works on. It names this
    /// process and the epoch of the lease, so it does no harm if it commits after
    /// the claim has gone: it can't free a lease that the next process has got.
    pub(crate) async fn give_back(&self, leases: Vec<(ShardId, ShardEpoch)>, limit: Instant) {
        if leases.is_empty() {
            return;
        }
        let shards = leases.len();
        if in_time(limit, self.leases.release(leases)).await.is_some() {
            info!(
                shards,
                "gave back the shards that this server had taken last"
            );
        }
    }
}

/// What a stop learns from the store by `limit`. A stop goes on without it, and
/// this says what that costs.
async fn in_time<T>(limit: Instant, answer: impl Future<Output = Result<T>>) -> Option<T> {
    let answered = async {
        // The timeout would begin the call even then, and drop it at once.
        ensure!(Instant::now() < limit, "the stop had no time left for it");
        let answered = tokio::time::timeout_at(limit, answer).await;
        answered.unwrap_or_else(|_| Err(anyhow!("the stop's time for it was over")))
    };
    match answered.await {
        Ok(answer) => Some(answer),
        Err(error) => {
            warn!(
                error = error_text(&error),
                "this server couldn't give its shards back; one that it took in its last 30 \
                 seconds answers nothing at the next server until its lease has expired"
            );
            None
        }
    }
}

/// Record that the upgrade is finished, again and again until it succeeds or the
/// process ends, and let this process's writers use every form of shared data.
///
/// The caller holds the cluster's claim and has recovered every shard. That is
/// the whole rule for a process that runs alone: no older process is left, and
/// none can start on the store. The rule by which a controller decides counts
/// this process's own claim among what has to end first, so it would never be
/// met here.
///
/// It asks the store first, and writes nothing if the upgrade to this release's
/// data version or to a later one is finished. Otherwise every start would write.
/// The forms of shared data don't answer that. They are current once the last
/// version that brought a new form is finished, and a version without one has to
/// record its end all the same: the next release refuses a store where it is missing.
///
/// The end of the process drops a try that is under way. It may still commit
/// after the claim is released, and what it says is true then as well: nothing
/// takes a finish back. Nor does a lost answer matter, because the next try
/// finds the finish recorded.
///
/// An operator starts the next upgrade when the log says that this one is finished.
/// So a process that has seen the finish missing logs it, whoever recorded it.
async fn finish_upgrade(
    control: &dyn ControlRepository,
    shared_forms: &SharedFormsHandle,
    stop: &CancellationToken,
    background: &CancellationToken,
) {
    let mut missing = false;
    let mut told = BTreeSet::new();
    loop {
        let recording = tokio::time::timeout(FINISH_RETRY_INTERVAL, async {
            if !control.upgrade_finished().await? {
                missing = true;
                control.record_upgrade_finished().await?;
            }
            Ok(())
        });
        let recorded = tokio::select! {
            biased;
            () = ended(stop, background) => return,
            recorded = recording => recorded,
        };
        let error = match recorded {
            Ok(Ok(())) => {
                if shared_forms.finish() {
                    info!("the upgrade is finished; shared data now has its new form");
                } else if missing {
                    info!("the upgrade is finished");
                }
                return;
            }
            Ok(Err(error)) => error_text(&error),
            Err(_) => format!("the store didn't answer within {FINISH_RETRY_INTERVAL:?}"),
        };
        if tell_once(&mut told, &error) {
            let until_then = match shared_forms.get() {
                SharedForms::Previous => {
                    "the few changes that the release before can't read are refused"
                }
                SharedForms::Current => "a later release refuses this store",
            };
            warn!(
                error,
                again_in = ?FINISH_RETRY_INTERVAL,
                "every shard answers, but the end of the upgrade can't be recorded; until then \
                 {until_then}"
            );
        }
        tokio::select! {
            biased;
            () = ended(stop, background) => return,
            () = tokio::time::sleep(FINISH_RETRY_INTERVAL) => {}
        }
    }
}

/// Take and recover every shard, [`SHARDS_RECOVERED_AT_ONCE`] at a time, and
/// each one that fails again [`SHARD_RETRY_INTERVAL`] later. Returns `true` when
/// all are recovered, and `false` when the process ends first.
///
/// The caller holds the cluster's claim and has recorded the migrations
/// ([`AloneStart::recorded`]). `each_tried` is cancelled when the first take of
/// every shard has ended. Until then the shards that are new come before those
/// that have failed.
///
/// Once the process ends, no take begins. Those under way are waited for and not
/// dropped: a dropped statement gives its place in the claim's gate back although
/// the store may still run it, and the claim could then be released too early.
/// The closed gate ends them soon.
///
/// One statement can outlive the release of the claim all the same: one that a
/// take has given up because the store was silent for too long. It can't make
/// two owners, because the store checks the lease's owner and epoch again when
/// it commits. At worst it is a take that commits after the next process has
/// read the leases. That process can retry once the lease expires.
///
/// The repairs in a take are given up like that too, and a process that runs
/// alone writes them without a fence. A repair changes only the rows that offer
/// a run's work, never the run's state. One that commits late can at worst offer
/// work that is done, and that state refuses it when it is to start. One repair
/// offers no work: it marks a run that a reset has begun to write, and that nobody
/// goes on writing, for deletion (`run_bulk_write`). Late, that does no harm
/// either. The next reset writes under a run key of its own, and the repair leaves
/// out a run whose preparation goes on.
pub(crate) async fn take_every_shard<R>(
    runtime: Arc<TokeiraRuntime<R>>,
    shards: u32,
    start: AloneStart,
    each_tried: CancellationToken,
    background: CancellationToken,
) -> bool
where
    R: LeaseRepository + RunRepository + 'static,
{
    let stop = start.stop.clone();
    let Some(mut leases) = first_read(&runtime, &stop, &background).await else {
        return false;
    };
    let now = Instant::now();
    let mut due: BTreeSet<(Instant, ShardId)> =
        (0..shards).map(|shard| (now, ShardId(shard))).collect();
    let mut round = Round::new(start, shards, each_tried);
    let mut running = JoinSet::new();
    loop {
        let over = stop.is_cancelled() || background.is_cancelled();
        while !over
            && running.len() < SHARDS_RECOVERED_AT_ONCE.get()
            && let Some(&(at, shard)) = due.first()
            && at <= Instant::now()
        {
            due.pop_first();
            let runtime = Arc::clone(&runtime);
            // The first read serves the first take of each shard. A failed take
            // can have left the lease at another epoch and with another owner,
            // so the next one reads it again.
            let read = round.is_new(shard).then(|| leases.remove(&shard));
            running.spawn(async move { (shard, take(&runtime, shard, read).await) });
        }
        if running.is_empty() && (over || due.is_empty()) {
            // A process that ends doesn't end the upgrade as well.
            return !over;
        }
        let next = due.first().map(|(at, _)| *at);
        let has_room = running.len() < SHARDS_RECOVERED_AT_ONCE.get();
        tokio::select! {
            biased;
            () = ended(&stop, &background), if !over => {}
            Some(taken) = running.join_next() => {
                let (shard, taken) = match taken {
                    Ok(taken) => taken,
                    Err(error) if error.is_panic() => {
                        std::panic::resume_unwind(error.into_panic())
                    }
                    // The runtime that runs these tasks is closing.
                    Err(_) => return false,
                };
                // How a take ends that the end of the process has cut short says
                // nothing about its shard.
                if !over && let Some(again) = round.settle(shard, taken) {
                    due.insert((again, shard));
                }
            }
            () = tokio::time::sleep_until(next.unwrap_or(now)), if !over && has_room && next.is_some() => {}
        }
    }
}

/// The leases that the last process left, by shard. `None` when the process ends
/// first.
///
/// One read serves the first take of every shard. Until it is answered none of
/// them begins, since the first statement of each needs what it says.
async fn first_read<R>(
    runtime: &TokeiraRuntime<R>,
    stop: &CancellationToken,
    background: &CancellationToken,
) -> Option<BTreeMap<ShardId, BundleLease>>
where
    R: LeaseRepository + RunRepository + 'static,
{
    let mut told = BTreeSet::new();
    loop {
        let read = tokio::select! {
            biased;
            () = ended(stop, background) => return None,
            read = runtime.read_leases() => read,
        };
        let error = match read {
            Ok(leases) => {
                let by_shard = leases.into_iter().map(|lease| (lease.bundle_id, lease));
                return Some(by_shard.collect());
            }
            Err(error) => error_text(&error),
        };
        if tell_once(&mut told, &error) {
            warn!(
                error,
                again_in = ?SHARD_RETRY_INTERVAL,
                "the shard leases can't be read, so no shard is taken yet"
            );
        }
        tokio::select! {
            biased;
            () = ended(stop, background) => return None,
            () = tokio::time::sleep(SHARD_RETRY_INTERVAL) => {}
        }
    }
}

/// Take one shard. `read` is what the first read said of its lease, or `None`
/// if the lease has to be read again.
async fn take<R>(
    runtime: &TokeiraRuntime<R>,
    shard: ShardId,
    read: Option<Option<BundleLease>>,
) -> Result<SweepResult>
where
    R: LeaseRepository + RunRepository + 'static,
{
    let lease = match read {
        Some(lease) => lease,
        None => runtime
            .read_leases()
            .await
            .context("failed to read its lease")?
            .into_iter()
            .find(|lease| lease.bundle_id == shard),
    };
    // An expiring lease can belong to a fleet node. A renewal keeps
    // the epoch, so even a release conditional on the owner and epoch
    // we read could evict a live node. The take itself tests the expiry,
    // in the statement that takes the lease. It compares it with the time
    // that this process sends, so a clock that is behind makes the wait
    // longer. We can still clean up our own failed take, and a private
    // store without expiry needs an explicit release to make progress.
    let retire = lease.as_ref().filter(|lease| {
        lease.owner_node_id.as_deref() == Some(runtime.owner_identity())
            || runtime.repo().bundle_lease_duration().is_none()
            || lease.data_version > tokeira_types::data_version::own_data_version()
    });
    runtime.take_self_assigned_shard(shard, retire).await
}

/// Whether `error` is new to `told` and still gets a warning.
pub(crate) fn tell_once(told: &mut BTreeSet<String>, error: &str) -> bool {
    told.len() < CAUSES_TOLD && told.insert(error.to_owned())
}

/// An error with its causes, cut to [`MOST_ERROR_BYTES`].
pub(crate) fn error_text(error: &anyhow::Error) -> String {
    let mut text = format!("{error:#}");
    text.truncate(text.floor_char_boundary(MOST_ERROR_BYTES));
    text
}

/// How far the takes have got, and what has been said about it.
struct Round {
    start: AloneStart,
    takes: ShardTakes,
    /// Cancelled when the first take of every shard has ended.
    each_tried: CancellationToken,
    /// The causes that a warning has named, by shard, until it is recovered.
    told: BTreeMap<ShardId, BTreeSet<String>>,
    /// What the recoveries have rebuilt, up to that moment.
    rebuilt: SweepResult,
    first_recovered: Option<Instant>,
    last_recovered: Option<Instant>,
}

impl Round {
    fn new(start: AloneStart, shards: u32, each_tried: CancellationToken) -> Self {
        Self {
            start,
            takes: ShardTakes::all_waiting(shards),
            each_tried,
            told: BTreeMap::new(),
            rebuilt: SweepResult::default(),
            first_recovered: None,
            last_recovered: None,
        }
    }

    fn is_new(&self, ShardId(shard): ShardId) -> bool {
        self.takes.0[shard as usize] == ShardTake::Waiting
    }

    /// Note how a take of `shard` ended and tell everyone. Returns when to take
    /// it again, if it failed.
    fn settle(&mut self, shard: ShardId, taken: Result<SweepResult>) -> Option<Instant> {
        let now = Instant::now();
        let again = match taken {
            Ok(rebuilt) => {
                self.rebuilt.absorb(rebuilt);
                self.first_recovered.get_or_insert(now);
                self.last_recovered = Some(now);
                if self.told.remove(&shard).is_some() {
                    info!(shard = shard.0, "the shard is recovered now and answers");
                }
                self.takes.set(shard, ShardTake::Recovered);
                None
            }
            Err(error) => {
                let error = error_text(&error);
                if tell_once(self.told.entry(shard).or_default(), &error) {
                    warn!(
                        shard = shard.0,
                        error,
                        again_in = ?SHARD_RETRY_INTERVAL,
                        "taking a shard failed; it answers nothing until a later try succeeds"
                    );
                } else {
                    debug!(shard = shard.0, error, "taking a shard failed again");
                }
                let since = match &self.takes.0[shard.0 as usize] {
                    ShardTake::Failed { since, .. } => *since,
                    ShardTake::Waiting | ShardTake::Recovered => now,
                };
                self.takes.set(shard, ShardTake::Failed { error, since });
                Some(now + SHARD_RETRY_INTERVAL)
            }
        };
        let ends_first_round = self.takes.each_tried() && !self.each_tried.is_cancelled();
        if ends_first_round {
            self.log_gap();
        }
        self.start.publish(self.takes.clone());
        if ends_first_round {
            self.each_tried.cancel();
        }
        again
    }

    /// How long no shard answered, and where that time went. The parts up to the
    /// recording add up to the time since the process began. For an embedded
    /// engine they begin with its preparation, and leave out what its host did
    /// between that and the takeover.
    ///
    /// The old process serves for most of a successor's `claim_wait_ms`, so that
    /// is no part of the time without an answer. What the successor adds to that
    /// time before its build is `noticed_ms`.
    fn log_gap(&self) {
        let start = &self.start;
        let recovered_ms = |at: Option<Instant>| at.and_then(|at| start.after_recording(at));
        info!(
            prepare_ms = start.length(Part::Prepare),
            claim_wait_ms = start.length(Part::Claim),
            noticed_ms = start.noticed_ms(),
            quiescence_ms = start.length(Part::Quiescence),
            build_ms = start.length(Part::Build),
            record_ms = start.length(Part::Record),
            first_shard_ms = recovered_ms(self.first_recovered),
            last_shard_ms = recovered_ms(self.last_recovered),
            shards_answering = self.takes.answering(),
            shard_count = self.takes.len(),
            workflow_tasks_republished = self.rebuilt.workflow_tasks_republished,
            activity_tasks_republished = self.rebuilt.activity_tasks_republished,
            due_timers_injected = self.rebuilt.due_timers_injected,
            activity_tracking_entries_reconstructed =
                self.rebuilt.activity_tracking_entries_reconstructed,
            "each shard has been tried once"
        );
    }
}

#[cfg(test)]
pub(crate) mod tests;
