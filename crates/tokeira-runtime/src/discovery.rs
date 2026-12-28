//! Demand-driven, read-only discovery of durable workflow-task intent.
//!
//! Queue homes scan across all execution homes. A pass keeps its continuation
//! across one-page scheduler slices, including pages with no admissible rows.
//! Demand and offers are volatile; only the authoritative start can consume work.
//!
//! The polls set the pace. A pass goes on while a poll waits that has no offer, or while
//! new tasks are all that the polls are offered, and the next one starts at once when
//! that is so again. It starts at the head, so the most urgent task goes first. A range
//! that has been read to its end, or that has nothing for the polls, is looked at once a
//! second.

#[cfg(any(test, feature = "test-support"))]
use tokeira_storage::test_hooks::{HintGate, Rediscovery, ResourceKey};

use std::{
    collections::{BTreeMap, HashMap},
    fmt::Debug,
    num::{NonZeroU32, NonZeroUsize},
    sync::{Arc, Mutex, RwLock},
};

use anyhow::Result;
use async_trait::async_trait;
use tokeira_kernel::LoadedRun;
use tokeira_storage::{
    DispatchableWorkflowTask, RunRepository, WorkflowDiscoveryRange, WorkflowDispatchPosition,
    WorkflowDispatchRouting, WorkflowDispatchRow,
    codec::{ReportedRuns, is_unreadable_run},
    derive_workflow_dispatch,
};
use tokeira_types::{QueueKey, QueuePartition, ShardEpoch, ShardId};
use tokio::{
    sync::{Notify, Semaphore},
    time::{Duration, Instant},
};
use tokio_util::sync::CancellationToken;

use crate::{
    bounded::run_bounded,
    broker::InMemoryBroker,
    deployment_registry::DeploymentRegistry,
    errors::NotShardOwner,
    poller_scaling::TaskSource,
    workflow_delivery::{fallback_target, workflow_task_source},
    workflow_offers::{OfferAdmission, Placement, WorkflowOffers},
};

#[cfg(test)]
pub(crate) mod test_gate;

pub(crate) const DISCOVERY_PERIOD: Duration = Duration::from_secs(1);
pub(crate) const PAGE_SIZE: u32 = 64;
pub(crate) const SLICE_PAGES: usize = 1;
pub(crate) const PASS_ADMISSIONS: usize = 64;
pub(crate) const CONCURRENT_QUERIES: usize = 8;
/// How many of those may be for ranges that drain. A page of theirs takes as long as its
/// 64 runs take to load, and they ask for the next one at once. The other half is for
/// all the rest, so that however many queues drain, the pass that finds a quiet queue's
/// task after its push was lost has a place as soon as its second is over.
pub(crate) const DRAIN_QUERIES: usize = CONCURRENT_QUERIES / 2;
/// How many runs may be loaded side by side to find their task's queue, by one page
/// and by the whole node.
///
/// With the pages of the other seven slices that is at most fifteen reads at once,
/// and no more than fifteen can stand before a client's in the line of the class
/// `read`. Discovery holds no connection of its own.
pub(crate) const LOOKUPS: NonZeroUsize = NonZeroUsize::new(8).expect("nonzero lookups");
pub(crate) const IDLE_GRACE: Duration = Duration::from_secs(30);
pub(crate) const IDLE_CAPACITY: usize = 4_096;

/// A local queue-home assignment; cancellation retires its disposable work.
#[derive(Clone, Debug)]
pub(crate) struct QueueHome {
    pub(crate) id: ShardId,
    pub(crate) generation: u64,
    pub(crate) cancel: CancellationToken,
    pub(crate) deadline: Arc<Mutex<Option<Instant>>>,
}

impl QueueHome {
    /// Check the live cancellation/deadline shared with the lease renewer.
    /// The provider separately verifies that this generation is still serving.
    pub(crate) fn valid(&self) -> bool {
        !self.cancel.is_cancelled()
            && self
                .deadline
                .lock()
                .expect("acquisition deadline lock poisoned")
                .is_none_or(|deadline| Instant::now() < deadline)
    }

    /// Wait independently of discovery, allowing renewals to extend the deadline.
    /// Active acquisitions have their first deadline installed before publication.
    pub(crate) async fn retired(&self) -> &'static str {
        loop {
            let deadline = *self
                .deadline
                .lock()
                .expect("acquisition deadline lock poisoned");
            tokio::select! {
                _ = self.cancel.cancelled() => return "cancelled",
                _ = async {
                    match deadline {
                        Some(at) => tokio::time::sleep_until(at).await,
                        None => std::future::pending().await,
                    }
                } => {
                    // Renewal only extends an active acquisition's deadline. Re-read at
                    // the old deadline so a successful renewal cannot retire live work.
                    if !self.valid() { return "deadline"; }
                }
            }
        }
    }
}

/// Supplies the queue partition's home, independently of execution placement.
pub(crate) trait QueueHomeProvider: Debug + Send + Sync {
    fn local_home(&self, queue: &QueueKey) -> Option<QueueHome>;
}

/// Queue homes use the same acquired bundles as execution placement. The
/// acquisition token retires registrations and offers before a replacement can
/// serve, even when the durable epoch did not change.
#[derive(Debug)]
pub(crate) struct PlacementQueueHomes {
    pub(crate) owner: Arc<RwLock<crate::shard::ShardOwner>>,
    pub(crate) counts: RwLock<(u32, u32)>,
}

impl PlacementQueueHomes {
    /// The local acquisition of `partition`'s home bundle, while it is active. The
    /// task queues of the partition and its projector share this home.
    pub(crate) fn partition_home(&self, partition: QueuePartition) -> Option<QueueHome> {
        let (_, bundles) = *self.counts.read().expect("queue placement lock poisoned");
        let home = tokeira_types::bundle_for_partition(partition, bundles);
        let owner = self.owner.read().expect("shard owner lock poisoned");
        let acquisition = owner
            .acquisition(home)
            .filter(|a| owner.acquisition_active(a))?;
        Some(QueueHome {
            id: home,
            generation: acquisition.generation,
            cancel: acquisition.cancel,
            deadline: acquisition.deadline,
        })
    }

    fn partition_of(&self, queue: &QueueKey) -> QueuePartition {
        let (partitions, _) = *self.counts.read().expect("queue placement lock poisoned");
        tokeira_types::workflow_queue_partition(queue.namespace_id, &queue.task_queue.0, partitions)
    }

    /// What a call is told that needs `queue`'s home here while this node doesn't
    /// serve it. The edge asks its caller to come back, as for any shard on the move.
    pub(crate) fn not_home(&self, queue: &QueueKey) -> NotShardOwner {
        let (_, bundles) = *self.counts.read().expect("queue placement lock poisoned");
        let home = tokeira_types::bundle_for_partition(self.partition_of(queue), bundles);
        let owner = self.owner.read().expect("shard owner lock poisoned");
        NotShardOwner::local(home, owner.epoch_of(home).unwrap_or(ShardEpoch::ZERO))
    }
}

impl QueueHomeProvider for PlacementQueueHomes {
    fn local_home(&self, queue: &QueueKey) -> Option<QueueHome> {
        self.partition_home(self.partition_of(queue))
    }
}

/// The reusable page boundary has no workflow-specific admission semantics.
#[async_trait]
pub(crate) trait DiscoverySource: Send + Sync {
    type Range: Sync;
    type Position: Clone + Send + Sync;
    type Candidate: Send;

    async fn page(
        &self,
        range: &Self::Range,
        after: Option<Self::Position>,
        limit: NonZeroU32,
    ) -> Result<DiscoveryPage<Self::Position, Self::Candidate>>;
}

#[derive(Debug)]
pub(crate) struct DiscoveryPage<P, C> {
    pub(crate) candidates: Vec<C>,
    pub(crate) last_examined: Option<P>,
    pub(crate) exhausted: bool,
}

pub(crate) struct WorkflowSource<R> {
    pub(crate) repo: Arc<R>,
    pub(crate) registry: Arc<RwLock<Option<DeploymentRegistry>>>,
}

#[async_trait]
impl<R: RunRepository + 'static> DiscoverySource for WorkflowSource<R> {
    type Range = WorkflowDiscoveryRange;
    type Position = WorkflowDispatchPosition;
    type Candidate = WorkflowDispatchRow;

    async fn page(
        &self,
        range: &Self::Range,
        after: Option<Self::Position>,
        limit: NonZeroU32,
    ) -> Result<DiscoveryPage<Self::Position, Self::Candidate>> {
        let page = self
            .repo
            .list_workflow_dispatch_page(range, after, limit)
            .await?;
        Ok(DiscoveryPage {
            candidates: page.candidates,
            last_examined: page.last_examined,
            exhausted: page.exhausted,
        })
    }
}

/// Why a durable row stands for no task. An operator reads the two apart: the first
/// is ordinary, and the second may need a newer release or a repair.
#[derive(Debug)]
pub(crate) enum PassedOver {
    /// The run has moved on since the row was written.
    Stale,
    /// The run is damaged, or stored in a form that this release doesn't read, as the
    /// error says.
    Unreadable(anyhow::Error),
}

impl PassedOver {
    fn reason(&self) -> &'static str {
        match self {
            Self::Stale => "stale",
            Self::Unreadable(_) => "unreadable",
        }
    }
}

impl<R: RunRepository + 'static> WorkflowSource<R> {
    /// What places the tasks of `range` now. Read it before the runs: a lookup that
    /// finds newer routing then leaves an offer that is only looked up once more.
    ///
    /// `None` if the routing can't be read. Each row is then looked up as if it had
    /// never been offered, and its lookup reads the routing again.
    async fn placement(&self, range: &WorkflowDiscoveryRange) -> Option<Placement> {
        let registry = match range.routing {
            // The row itself names the version.
            WorkflowDispatchRouting::Exact { .. } => None,
            WorkflowDispatchRouting::Live => self
                .registry
                .read()
                .expect("deployment registry lock poisoned")
                .clone(),
        };
        let Some(registry) = registry else {
            return Some(Arc::new(None));
        };
        let routing = registry
            .workflow_task_routing_config(range.namespace_id, &range.queue_name.0)
            .await
            .ok()?;
        Some(Arc::new(Some(routing)))
    }

    /// The task that `row` stands for, on the queue it is routed to now, and
    /// whose statistics it belongs to there.
    pub(crate) async fn resolve(
        &self,
        row: &WorkflowDispatchRow,
    ) -> Result<Result<(DispatchableWorkflowTask, TaskSource), PassedOver>> {
        let mut queue = QueueKey {
            namespace_id: row.namespace_id,
            task_queue: row.queue_name.clone(),
            task_kind: tokeira_types::TaskKind::Workflow,
            deployment: None,
            build_id: None,
        };
        let source = match &row.routing {
            WorkflowDispatchRouting::Exact {
                deployment,
                build_id,
            } => {
                queue.deployment = Some(deployment.clone());
                queue.build_id = build_id.clone();
                TaskSource::Own
            }
            WorkflowDispatchRouting::Live => {
                // The caller bounds how many runs the node decodes at once. Never retain
                // a page of them, and never turn a registry-selected target into intent.
                let loaded = tokeira_storage::read_probe::scope(
                    "normal-discovery",
                    self.repo.load_run(row.incarnation.run_key),
                )
                .await;
                let state = match loaded {
                    Ok(LoadedRun::Existing(state)) => state,
                    Ok(LoadedRun::Absent) => return Ok(Err(PassedOver::Stale)),
                    // Every retry of a page would stop here again and hide the
                    // runs behind this one, so the pass goes on. The row stays
                    // for an owner that can read the run. What the operator is told of
                    // it is the caller's to decide, who knows how often it asks.
                    Err(error) if is_unreadable_run(row.incarnation.run_key, &error) => {
                        return Ok(Err(PassedOver::Unreadable(error)));
                    }
                    Err(error) => return Err(error),
                };
                if derive_workflow_dispatch(&state, row.execution_home).as_ref() != Some(row) {
                    return Ok(Err(PassedOver::Stale));
                }
                let registry = self
                    .registry
                    .read()
                    .expect("deployment registry lock poisoned")
                    .clone();
                queue = fallback_target(registry.as_ref(), &state, queue).await?;
                workflow_task_source(&state)
            }
        };
        let task = DispatchableWorkflowTask {
            run_key: row.incarnation.run_key,
            logical_seq: row.incarnation.logical_seq,
            queue,
            sticky_preferred: None,
            normal_queue: None,
            sticky_deadline: row.schedule_to_start_deadline,
            priority: row.priority.clone(),
            order: None,
        };
        Ok(Ok((task, source)))
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
struct RangeKey {
    queue: QueueKey,
    live: bool,
    home: ShardId,
    generation: u64,
}

impl RangeKey {
    fn range(&self) -> WorkflowDiscoveryRange {
        WorkflowDiscoveryRange {
            namespace_id: self.queue.namespace_id,
            queue_name: self.queue.task_queue.clone(),
            routing: match &self.queue.deployment {
                Some(deployment) if !self.live => WorkflowDispatchRouting::Exact {
                    deployment: deployment.clone(),
                    build_id: self.queue.build_id.clone(),
                },
                _ => WorkflowDispatchRouting::Live,
            },
        }
    }
}

#[derive(Clone, Debug, Default)]
pub(crate) struct WorkflowPass {
    registration: u64,
    started: Option<Instant>,
    cancel: CancellationToken,
    pub(crate) after: Option<WorkflowDispatchPosition>,
    pub(crate) admissions: usize,
    pub(crate) pages: usize,
    pub(crate) examined: usize,
    /// It has met rows that no poll here can have. Starting again at the head would
    /// load those runs again before it reached a task, so it keeps its place.
    passed_over: bool,
    /// The runs that it loaded last gave the polls nothing.
    fruitless: bool,
    /// Set as it stops, if there may be more rows for the polls that come.
    rest: Option<Rest>,
}

/// A pass has stopped, although its range may have more tasks: every poll had an offer,
/// it had made all the offers that one pass may, or there was no room for another. The
/// range is looked at again as soon as a poll needs it, and no later than the others.
#[derive(Clone, Debug, Default)]
struct Rest {
    /// The queue that had no room.
    full: Option<QueueKey>,
}

impl Rest {
    /// Whether a page of offers has room again. Each start that ends makes room for one.
    /// A pass for each would read all the rows that are offered already, for one more.
    fn has_room(&self, home: ShardId, offers: &WorkflowOffers) -> bool {
        offers.available(home) >= PASS_ADMISSIONS
            && self
                .full
                .as_ref()
                .is_none_or(|queue| offers.room(queue) >= PASS_ADMISSIONS)
    }

    /// The rest after an offer that `queue` could not take. If there is room for a page
    /// in number, the offers of the node have too many bytes. Nothing tells when they
    /// have fewer, so there is no rest, and the second stays.
    async fn for_room(broker: &InMemoryBroker, home: &QueueHome, queue: QueueKey) -> Option<Self> {
        let rest = Self { full: Some(queue) };
        broker
            .with_offers(|offers| !rest.has_room(home.id, offers))
            .await
            .then_some(rest)
    }
}

impl WorkflowPass {
    /// How many tasks to look for, or how the pass stops if it needs none.
    fn tasks_to_find(&mut self, need: Need) -> std::result::Result<usize, SliceOutcome> {
        let (full, outcome) = match need {
            Need::Tasks(tasks) => return Ok(tasks),
            Need::Nothing => (None, SliceOutcome::Idle),
            Need::Room(queue) => (Some(queue), SliceOutcome::Capacity),
        };
        self.rest = Some(Rest { full });
        Err(outcome)
    }
}

/// The open polls of one queue.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct Polls {
    open: usize,
    /// Of those, the ones that wait for a task. The others start one.
    waiting: usize,
}

/// What a range's polls need of it.
#[derive(Debug, PartialEq, Eq)]
enum Need {
    Nothing,
    Tasks(usize),
    /// They wait, and no queue that they poll may have another offer. This is one.
    Room(QueueKey),
}

#[derive(Debug)]
struct Registration {
    id: u64,
    cancel: CancellationToken,
    demands: HashMap<QueueKey, Polls>,
    home: QueueHome,
    last_used: Instant,
    next_pass: Instant,
    turn: u64,
    pass: Option<WorkflowPass>,
    running: bool,
    /// The pass that runs or stands between two pages has followed on another one that
    /// left tasks behind.
    follows: bool,
    rest: Option<Rest>,
    /// How many tasks to offer beyond the polls that wait, so that quick workers find
    /// the next one ready. It starts at none and doubles each time that the polls have
    /// taken what was ready within a second. So it is at most what they take in two,
    /// and an offer lasts five: none that was made ahead expires, to be loaded again.
    ahead: usize,
    failures: FailedStarts,
}

/// The starts that have failed of late, whose polls wait again.
///
/// A task whose start fails can come back as an offer at once. After a page of them the
/// second stays, so tasks that nobody can start are tried no faster than that. Only
/// those within one second count together: of the starts of a long drain a few may fail
/// now and then, and these must not add up to a pause.
#[derive(Clone, Copy, Debug)]
struct FailedStarts {
    /// When the first of them failed.
    since: Instant,
    count: usize,
}

impl FailedStarts {
    fn add(&mut self, now: Instant) {
        if now >= self.since + DISCOVERY_PERIOD {
            *self = Self {
                since: now,
                count: 0,
            };
        }
        self.count += 1;
    }

    fn are_too_many(&self, now: Instant) -> bool {
        self.count >= PASS_ADMISSIONS && now < self.since + DISCOVERY_PERIOD
    }
}

impl Registration {
    /// Polls that wait with no offer ready for them. A poll that has taken one counts
    /// no more, nor does its offer, so neither a start that fails nor a poll that
    /// leaves in the middle of one makes the others look served.
    fn unserved(&self, offers: &WorkflowOffers) -> usize {
        self.demands
            .iter()
            .map(|(queue, polls)| polls.waiting.saturating_sub(offers.ready(queue)))
            .sum()
    }

    /// For each queue that is polled, how many of `offers` lie ready, and how many of
    /// those are tasks from storage. The others are new tasks, pushed as they were
    /// committed.
    fn ready(&self, offers: &WorkflowOffers) -> impl Iterator<Item = (usize, usize)> {
        self.demands
            .keys()
            .map(|queue| (offers.ready(queue), offers.discovered(queue)))
    }

    /// Whether the polls of a queue get new tasks only. While those arrive faster than
    /// they are done, no poll waits without an offer, and the older tasks would never
    /// go. What the pass has offered to another version's polls doesn't help these.
    fn is_overtaken(&self, offers: &WorkflowOffers) -> bool {
        self.ready(offers)
            .any(|(ready, found)| ready > 0 && found == 0)
    }

    fn need(&self, offers: &WorkflowOffers) -> Need {
        let waiting: usize = self.demands.values().map(|polls| polls.waiting).sum();
        let ready: usize = self.ready(offers).map(|(ready, _)| ready).sum();
        // Beside the new tasks of a queue there is always a page of its older ones.
        let beside_new = self
            .ready(offers)
            .filter(|(ready, found)| ready > found)
            .map(|(_, found)| PASS_ADMISSIONS.saturating_sub(found))
            .max()
            .unwrap_or(0);
        // The polls of one version may wait while another's offers lie ready.
        let tasks = self
            .unserved(offers)
            .max((waiting + self.ahead).saturating_sub(ready))
            .max(beside_new);
        let roomiest = self
            .demands
            .keys()
            .map(|queue| (offers.room(queue), queue))
            .max_by_key(|(room, _)| *room);
        match roomiest {
            Some((0, queue)) if tasks > 0 => Need::Room(queue.clone()),
            Some((room, _)) if tasks > 0 => Need::Tasks(tasks.min(room)),
            _ => Need::Nothing,
        }
    }

    /// Whether more is known to wait in it than its polls have had. Such a range keeps to
    /// the places of [`DRAIN_QUERIES`], also when its last page is a second old.
    fn drains(&self) -> bool {
        self.rest.is_some() || (self.follows && (self.running || self.pass.is_some()))
    }

    /// Whether to read a page for it now. A range that is due is looked at whatever its
    /// last pass found, which is how a task is found whose push was lost.
    fn is_wanted(&self, now: Instant, offers: &WorkflowOffers) -> bool {
        let goes_on_early = || {
            !self.failures.are_too_many(now)
                && match &self.rest {
                    Some(rest) => rest.has_room(self.home.id, offers),
                    None => self.pass.is_some(),
                }
        };
        !self.running
            && !self.home.cancel.is_cancelled()
            && (now >= self.next_pass || goes_on_early())
            && (self.unserved(offers) > 0 || self.is_overtaken(offers))
    }
}

/// A queue home that polls have asked for, for as long as this node has it.
#[derive(Debug)]
struct Acquisition {
    home: QueueHome,
    /// The unreadable runs that the operator has been told of. A pass meets each of them
    /// again, at least once a second while a poll waits. The counter has every time.
    reported: Arc<ReportedRuns>,
}

#[derive(Debug, Default)]
struct RegistryState {
    ranges: HashMap<RangeKey, Registration>,
    // Keep the watcher registration through idle-range eviction. Renewed demand
    // in the same acquisition must not wake retirement to clone its maps again.
    acquisitions: BTreeMap<(ShardId, u64), Acquisition>,
    turn: u64,
}

/// The node's places for [`LOOKUPS`].
#[derive(Clone, Debug)]
struct LookupPlaces(Arc<Semaphore>);

impl Default for LookupPlaces {
    fn default() -> Self {
        Self(Arc::new(Semaphore::new(LOOKUPS.get())))
    }
}

#[derive(Clone, Debug, Default)]
pub(crate) struct DiscoveryRegistry {
    #[cfg(any(test, feature = "test-support"))]
    hint_gate: Option<Arc<dyn HintGate>>,
    #[cfg(test)]
    pub(crate) test_gate: Arc<crate::discovery::test_gate::TestPassGate>,
    lookups: LookupPlaces,
    state: Arc<Mutex<RegistryState>>,
    pub(crate) wake: Arc<Notify>,
    pub(crate) retirement_wake: Arc<Notify>,
}

#[derive(Debug)]
pub(crate) struct PollDemandGuard {
    registry: DiscoveryRegistry,
    /// The ranges that the poll counts in, and the registration of each. A range that
    /// was given up meanwhile may be registered anew, for other polls.
    ranges: Vec<(RangeKey, u64)>,
    queue: QueueKey,
    waiting: bool,
}

impl PollDemandGuard {
    /// The poll has a task in hand to start. It needs no other for now, and its ranges
    /// stay in use, for the start may turn out to have come too late.
    pub(crate) fn has_task(&mut self) {
        if std::mem::replace(&mut self.waiting, false) {
            self.each_range(|registration| {
                if let Some(polls) = registration.demands.get_mut(&self.queue) {
                    polls.waiting -= 1;
                }
            });
        }
    }

    /// The poll waits for a task, as it does from the beginning. After
    /// [`Self::has_task`] this says that the start has failed.
    pub(crate) fn waits(&mut self) {
        if !std::mem::replace(&mut self.waiting, true) {
            let now = Instant::now();
            self.each_range(|registration| {
                registration.failures.add(now);
                if let Some(polls) = registration.demands.get_mut(&self.queue) {
                    polls.waiting += 1;
                }
            });
            self.wake();
        }
    }

    fn each_range(&self, change: impl Fn(&mut Registration)) {
        let mut state = self
            .registry
            .state
            .lock()
            .expect("discovery registry lock poisoned");
        for (key, id) in &self.ranges {
            if let Some(registration) = state.ranges.get_mut(key)
                && registration.id == *id
            {
                change(registration);
            }
        }
    }

    fn wake(&self) {
        tokeira_storage::notify_hint!(
            self.registry.hint_gate.as_ref(),
            self.registry.wake,
            notify_one,
            "workflow_discovery_demand",
            ResourceKey::Named {
                domain: "component".into(),
                key: "workflow_discovery".into()
            },
            vec![ResourceKey::Queue(self.queue.clone())],
            Rediscovery::Pass("DiscoveryPass::run_once".into())
        );
    }
}

impl Drop for PollDemandGuard {
    fn drop(&mut self) {
        let now = Instant::now();
        self.each_range(|registration| {
            if let Some(polls) = registration.demands.get_mut(&self.queue) {
                polls.open -= 1;
                polls.waiting -= usize::from(self.waiting);
                if polls.open == 0 {
                    registration.demands.remove(&self.queue);
                }
            }
            registration.last_used = now;
        });
        self.wake();
    }
}

impl DiscoveryRegistry {
    /// Attach before cloning so child producers inherit only this stack's gate.
    #[cfg(feature = "test-support")]
    pub(crate) fn with_hint_gate(mut self, gate: Option<Arc<dyn HintGate>>) -> Self {
        self.hint_gate = gate;
        self
    }

    #[cfg(test)]
    pub(crate) fn registered_ranges(&self) -> usize {
        self.state.lock().unwrap().ranges.len()
    }
    pub(crate) fn register_poll(
        &self,
        queue: QueueKey,
        home: QueueHome,
        now: Instant,
    ) -> PollDemandGuard {
        let mut live_queue = queue.clone();
        live_queue.deployment = None;
        live_queue.build_id = None;
        let mut keys = vec![RangeKey {
            queue: live_queue,
            live: true,
            home: home.id,
            generation: home.generation,
        }];
        // Unversioned state is classified Live, so there is no unversioned Exact
        // row to scan. All worker versions share the one family Live traversal.
        if queue.deployment.is_some() {
            keys.push(RangeKey {
                queue: queue.clone(),
                live: false,
                home: home.id,
                generation: home.generation,
            });
        }
        let mut state = self.state.lock().expect("discovery registry lock poisoned");
        state
            .acquisitions
            .entry((home.id, home.generation))
            .or_insert_with(|| {
                tokeira_storage::notify_hint!(
                    self.hint_gate.as_ref(),
                    self.retirement_wake,
                    notify_one,
                    "workflow_discovery_retirement",
                    ResourceKey::Shard(home.id),
                    vec![ResourceKey::Shard(home.id)],
                    Rediscovery::Pass("DiscoveryPass::run_once".into())
                );
                Acquisition {
                    home: home.clone(),
                    reported: Arc::default(),
                }
            });
        let mut ranges = Vec::with_capacity(keys.len());
        for key in keys {
            let turn = state.turn;
            state.turn += 1;
            let registration = state
                .ranges
                .entry(key.clone())
                .or_insert_with(|| Registration {
                    id: turn,
                    cancel: CancellationToken::new(),
                    demands: HashMap::new(),
                    home: home.clone(),
                    last_used: now,
                    next_pass: now,
                    turn,
                    pass: None,
                    running: false,
                    follows: false,
                    rest: None,
                    ahead: 0,
                    failures: FailedStarts {
                        since: now,
                        count: 0,
                    },
                });
            let polls = registration.demands.entry(queue.clone()).or_default();
            polls.open += 1;
            polls.waiting += 1;
            registration.last_used = now;
            ranges.push((key, registration.id));
        }
        drop(state);
        tokeira_storage::notify_hint!(
            self.hint_gate.as_ref(),
            self.wake,
            notify_one,
            "workflow_discovery_demand",
            ResourceKey::Named {
                domain: "component".into(),
                key: "workflow_discovery".into()
            },
            vec![ResourceKey::Queue(queue.clone())],
            Rediscovery::Pass("DiscoveryPass::run_once".into())
        );
        PollDemandGuard {
            registry: self.clone(),
            ranges,
            queue,
            waiting: true,
        }
    }

    /// Whether a poll here takes tasks of `queue`. `None` once nobody polls the range
    /// any more, or after its queue has moved.
    fn compatible(&self, key: &RangeKey, expected_id: u64, queue: &QueueKey) -> Option<bool> {
        self.state
            .lock()
            .expect("discovery registry lock poisoned")
            .ranges
            .get(key)
            .filter(|registration| {
                registration.id == expected_id
                    && !registration.home.cancel.is_cancelled()
                    && !registration.demands.is_empty()
            })
            .map(|registration| registration.demands.contains_key(queue))
    }

    fn need(&self, key: &RangeKey, expected_id: u64, offers: &WorkflowOffers) -> Need {
        self.state
            .lock()
            .expect("discovery registry lock poisoned")
            .ranges
            .get(key)
            .filter(|registration| registration.id == expected_id)
            .map_or(Need::Nothing, |registration| registration.need(offers))
    }

    /// [`WorkflowSource::resolve`] in one of the node's places, if the run is loaded.
    /// The place is kept until the routing has been read too, so a row holds one read
    /// at a time and the node no more than [`LOOKUPS`] for all of them.
    async fn look_up<R: RunRepository + 'static>(
        &self,
        source: &WorkflowSource<R>,
        key: &RangeKey,
        row: &WorkflowDispatchRow,
    ) -> Result<Result<(DispatchableWorkflowTask, TaskSource), PassedOver>> {
        let _place = match row.routing {
            WorkflowDispatchRouting::Exact { .. } => None,
            WorkflowDispatchRouting::Live => {
                let place = self.lookups.0.acquire().await;
                Some(place.expect("the places are never closed"))
            }
        };
        let found = source.resolve(row).await;
        if let Ok(Err(PassedOver::Unreadable(error))) = &found
            && let Some(reported) = self.reported(key)
        {
            reported.skip(row.incarnation.run_key, "workflow discovery", error);
        }
        found
    }

    /// The runs that the operator has been told of in this acquisition of the home that
    /// `key` belongs to, unless it is over. The next one tells of them again: the node may
    /// be another one, or its log a new one.
    fn reported(&self, key: &RangeKey) -> Option<Arc<ReportedRuns>> {
        let state = self.state.lock().expect("discovery registry lock poisoned");
        let acquisition = state.acquisitions.get(&(key.home, key.generation))?;
        Some(acquisition.reported.clone())
    }

    /// When to look at the ranges again if nothing calls for it before: once the second is
    /// over for one that is polled, and within a second in any case. With a fixed second
    /// a range that comes due just after a look would wait for two. A look goes through
    /// all ranges, so those that come due within a tenth of a second share one.
    fn next_look(&self, now: Instant) -> Instant {
        self.state
            .lock()
            .expect("discovery registry lock poisoned")
            .ranges
            .values()
            .filter(|entry| !entry.demands.is_empty() && entry.next_pass > now)
            .map(|entry| entry.next_pass)
            .fold(now + DISCOVERY_PERIOD, Instant::min)
            .max(now + DISCOVERY_PERIOD / 10)
    }

    /// Choose the range to read a page of next, and count it as running.
    ///
    /// `offers` are looked at under the broker's lock. A poll takes its offer under
    /// that lock too, so the polls and the offers compared here belong together, but
    /// for a poll that has just taken one and has yet to say so. That can start a pass
    /// too soon and never too late: every poll that comes to wait wakes the loop.
    fn select(
        &self,
        now: Instant,
        offers: &WorkflowOffers,
    ) -> Option<(RangeKey, QueueHome, WorkflowPass)> {
        #[cfg(test)]
        if self.test_gate.is_held() {
            return None;
        }
        let mut state = self.state.lock().expect("discovery registry lock poisoned");
        let draining = state
            .ranges
            .values()
            .filter(|entry| entry.running && entry.drains())
            .count();
        let key = state
            .ranges
            .iter()
            .filter(|(_, entry)| entry.is_wanted(now, offers))
            .filter(|(_, entry)| draining < DRAIN_QUERIES || !entry.drains())
            .min_by_key(|(_, entry)| entry.turn)
            .map(|(key, _)| key.clone())?;
        let turn = state.turn;
        state.turn += 1;
        let entry = state
            .ranges
            .get_mut(&key)
            .expect("selected registration exists");
        entry.follows = entry.drains();
        entry.running = true;
        entry.turn = turn;
        let rested = entry.rest.take().is_some();
        if now >= entry.next_pass {
            entry.ahead = 0;
        } else if rested {
            entry.ahead = (entry.ahead * 2).clamp(1, PASS_ADMISSIONS);
        }
        let pass = entry.pass.take().unwrap_or_else(|| WorkflowPass {
            registration: entry.id,
            started: Some(now),
            cancel: entry.cancel.clone(),
            ..WorkflowPass::default()
        });
        Some((key, entry.home.clone(), pass))
    }

    fn complete(
        &self,
        key: &RangeKey,
        outcome: SliceOutcome,
        mut pass: WorkflowPass,
        now: Instant,
    ) {
        match outcome {
            SliceOutcome::Yield => {
                metrics::counter!(crate::metrics::WORKFLOW_DISPATCH_SLICE_YIELDS_TOTAL).increment(1)
            }
            SliceOutcome::Capacity => {
                metrics::counter!(crate::metrics::WORKFLOW_DISPATCH_CAPACITY_BLOCKS_TOTAL)
                    .increment(1)
            }
            SliceOutcome::Cancelled => {
                metrics::counter!(crate::metrics::WORKFLOW_DISPATCH_OWNERSHIP_LOSS_TOTAL)
                    .increment(1)
            }
            _ => {}
        }
        // Between two pages the pass keeps its place, and so it does while the polls are
        // served, if the way there was long. Otherwise the next one starts at the head,
        // where a task that is more urgent may have arrived. The rows that it reads
        // again on the way are offered already and cost no look at their runs.
        let goes_on = match outcome {
            SliceOutcome::Yield => true,
            SliceOutcome::Idle => pass.passed_over,
            _ => false,
        };
        if !goes_on && let Some(started) = pass.started {
            metrics::histogram!(crate::metrics::WORKFLOW_DISPATCH_PASS_DURATION_SECONDS)
                .record(now.duration_since(started).as_secs_f64());
        }
        let mut state = self.state.lock().expect("discovery registry lock poisoned");
        if let Some(entry) = state.ranges.get_mut(key)
            && entry.id == pass.registration
        {
            entry.running = false;
            entry.rest = pass.rest.take();
            entry.pass = goes_on.then_some(pass);
            if outcome != SliceOutcome::Yield {
                entry.next_pass = now + DISCOVERY_PERIOD;
            }
        }
        #[cfg(test)]
        if outcome == SliceOutcome::Complete {
            self.test_gate.completed();
        }
    }

    /// Snapshot demand-only acquisitions too, so even a page that has not started
    /// gets a lifecycle watcher. Duplicate queues share one watcher per generation.
    pub(crate) fn acquisitions(&self) -> Vec<QueueHome> {
        let state = self.state.lock().expect("discovery registry lock poisoned");
        let acquisitions = state.acquisitions.values();
        acquisitions.map(|entry| entry.home.clone()).collect()
    }

    /// Cancel pages and remove demand only for this generation. Late page results
    /// cannot recreate a registration, or complete into a replacement generation.
    pub(crate) fn retire_acquisition(&self, home: &QueueHome) {
        let mut state = self.state.lock().expect("discovery registry lock poisoned");
        state.acquisitions.remove(&(home.id, home.generation));
        state.ranges.retain(|key, entry| {
            let remove = key.home == home.id && key.generation == home.generation;
            if remove {
                entry.cancel.cancel();
            }
            !remove
        });
        tokeira_storage::notify_hint!(
            self.hint_gate.as_ref(),
            self.wake,
            notify_one,
            "workflow_discovery_capacity",
            ResourceKey::Named {
                domain: "component".into(),
                key: "workflow_discovery".into()
            },
            vec![ResourceKey::Shard(home.id)],
            Rediscovery::Pass("DiscoveryPass::run_once".into())
        );
    }

    fn retire(&self, now: Instant) -> Vec<(QueueHome, QueueKey)> {
        let mut state = self.state.lock().expect("discovery registry lock poisoned");
        let mut idle: HashMap<ShardId, Vec<(Instant, u64, RangeKey)>> = HashMap::new();
        for (key, entry) in &state.ranges {
            if entry.demands.is_empty() {
                idle.entry(key.home)
                    .or_default()
                    .push((entry.last_used, entry.turn, key.clone()));
            }
        }
        let mut evict = std::collections::HashSet::new();
        for entries in idle.values_mut() {
            entries.sort_by_key(|(at, turn, _)| (*at, *turn));
            for (_, _, key) in entries
                .iter()
                .take(entries.len().saturating_sub(IDLE_CAPACITY))
            {
                evict.insert(key.clone());
            }
        }
        let mut gone: Vec<_> = state
            .ranges
            .extract_if(|key, entry| {
                entry.home.cancel.is_cancelled()
                    || (entry.demands.is_empty()
                        && (now.duration_since(entry.last_used) >= IDLE_GRACE
                            || evict.contains(key)))
            })
            .collect();
        // Both a cancelled page and a queue whose offers are retired can wake
        // tasks. They do so in one order and not in the map's, so that a simulated
        // node goes on as it did in an earlier run of the same seed.
        gone.sort_by_key(|(_, entry)| entry.id);
        for (_, entry) in &gone {
            // A retired in-flight page must not finish into a registration
            // recreated for the same range by a later poll.
            entry.cancel.cancel();
        }
        let mut retired: Vec<_> = gone
            .into_iter()
            .map(|(key, entry)| (entry.home, key.queue))
            .collect();
        retired.sort_by(|(a, qa), (b, qb)| {
            (a.id, a.generation)
                .cmp(&(b.id, b.generation))
                .then_with(|| crate::broker::compare_queues(qa, qb))
        });
        retired
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum SliceOutcome {
    Yield,
    Complete,
    Capacity,
    Idle,
    Cancelled,
}

/// The finite reason set is diagnostic only: no queue, run, worker, or deployment
/// identity can become a metric label.
fn skipped(reason: &'static str) {
    metrics::counter!(crate::metrics::WORKFLOW_DISPATCH_SKIPS_TOTAL, "reason" => reason)
        .increment(1);
}

async fn run_slice<R: RunRepository + 'static>(
    source: &WorkflowSource<R>,
    registry: &DiscoveryRegistry,
    broker: &InMemoryBroker,
    key: &RangeKey,
    home: &QueueHome,
    pass: &mut WorkflowPass,
) -> Result<SliceOutcome> {
    let registration = pass.registration;
    let need = || broker.with_offers(|offers| registry.need(key, registration, offers));
    let mut reservation = broker
        .reserve_offers(home, PASS_ADMISSIONS - pass.admissions)
        .await;
    if reservation.remaining() == 0 {
        pass.rest = Some(Rest::default());
        return Ok(SliceOutcome::Capacity);
    }
    // The polls may have got their tasks since the range was selected.
    if let Err(outcome) = pass.tasks_to_find(need().await) {
        return Ok(outcome);
    }
    let range = key.range();
    debug_assert_eq!(SLICE_PAGES, 1, "one page per scheduler slice");
    let page = source
        .page(
            &range,
            pass.after,
            NonZeroU32::new(PAGE_SIZE).expect("nonzero page size"),
        )
        .await?;
    metrics::counter!(crate::metrics::WORKFLOW_DISPATCH_READS_TOTAL)
        .increment(page.candidates.len() as u64);
    pass.pages += 1;
    if !page.candidates.is_empty() {
        reservation.placed_by = source.placement(&range).await;
    }
    let mut rows = page.candidates;
    if let Some(placement) = &reservation.placed_by {
        // A task that is offered where it belongs needs no look at its run.
        let examined = rows.len();
        let offered =
            |row: &WorkflowDispatchRow| (row.incarnation.run_key, row.incarnation.logical_seq);
        broker
            .with_offers(|offers| {
                rows.retain(|row| !offers.in_place(home, offered(row), placement));
            })
            .await;
        for _ in rows.len()..examined {
            pass.examined += 1;
            skipped("known");
        }
    }
    let mut rows = rows.into_iter();
    loop {
        if home.cancel.is_cancelled() || pass.cancel.is_cancelled() {
            return Ok(SliceOutcome::Cancelled);
        }
        let at_the_end = rows.as_slice().is_empty();
        if at_the_end {
            pass.after = page.last_examined.or(pass.after);
            if page.exhausted {
                return Ok(SliceOutcome::Complete);
            }
        }
        if pass.admissions == PASS_ADMISSIONS {
            pass.rest = Some(Rest::default());
            return Ok(SliceOutcome::Complete);
        }
        if reservation.remaining() == 0 {
            pass.rest = Some(Rest::default());
            return Ok(SliceOutcome::Capacity);
        }
        let wanted = match pass.tasks_to_find(need().await) {
            Ok(tasks) => tasks,
            Err(outcome) => return Ok(outcome),
        };
        if at_the_end {
            return Ok(SliceOutcome::Yield);
        }
        // What is looked up beyond the need is offered to nobody, and loaded again. And
        // while the runs give the polls nothing, one after the other is enough: a pile
        // for a version without workers would otherwise take the node's places from
        // the queues that drain.
        let most = if pass.fruitless { 1 } else { LOOKUPS.get() };
        let batch: Vec<_> = rows
            .by_ref()
            .take(most.min(wanted).min(reservation.remaining()))
            .collect();
        let found = run_bounded(&batch, LOOKUPS, |row| registry.look_up(source, key, row)).await;
        pass.fruitless = true;
        // In the order of the page, whichever run was loaded first.
        for (row, found) in batch.iter().zip(found) {
            if home.cancel.is_cancelled() || pass.cancel.is_cancelled() {
                return Ok(SliceOutcome::Cancelled);
            }
            let passed_over = match found? {
                Err(passed_over) => Some(passed_over.reason()),
                Ok(_) if !range.matches(row) => Some("incompatible"),
                Ok((task, task_source)) => {
                    match registry.compatible(key, registration, &task.queue) {
                        // The polls left while the runs were loaded. If the pass keeps
                        // its place, that is behind the last row it has dealt with.
                        None => {
                            pass.rest = Some(Rest::default());
                            return Ok(SliceOutcome::Idle);
                        }
                        Some(false) => Some("incompatible"),
                        Some(true) => {
                            let queue = task.queue.clone();
                            let admission = broker
                                .publish_discovered_at_home(
                                    task,
                                    task_source,
                                    row.scheduled_at,
                                    &mut reservation,
                                    Some(row.execution_home),
                                )
                                .await;
                            match admission {
                                OfferAdmission::Admitted => {
                                    pass.admissions += 1;
                                    pass.fruitless = false;
                                    metrics::counter!(
                                        crate::metrics::WORKFLOW_DISPATCH_ADMISSIONS_TOTAL
                                    )
                                    .increment(1);
                                }
                                // A push has offered it, and it has its placement now, so
                                // the next pass needs no look at its run. Or its start was
                                // refused on this queue, and each pass that meets it loads
                                // it again.
                                OfferAdmission::Known => {
                                    let task =
                                        (row.incarnation.run_key, row.incarnation.logical_seq);
                                    pass.passed_over |= broker.refuses_offer(task, &queue).await;
                                    skipped("known");
                                }
                                OfferAdmission::Full => {
                                    pass.rest = Rest::for_room(broker, home, queue).await;
                                    return Ok(SliceOutcome::Capacity);
                                }
                                OfferAdmission::NotHome => return Ok(SliceOutcome::Cancelled),
                                OfferAdmission::Expired => pass.passed_over = true,
                            }
                            None
                        }
                    }
                }
            };
            if let Some(reason) = passed_over {
                pass.passed_over = true;
                skipped(reason);
            }
            pass.examined += 1;
            pass.after = Some(row.position());
        }
    }
}

pub(crate) async fn run_discovery<R: RunRepository + 'static>(
    source: WorkflowSource<R>,
    registry: DiscoveryRegistry,
    broker: InMemoryBroker,
    activity: crate::activity_discovery::ActivityDiscovery<R>,
    cancel: CancellationToken,
) {
    let mut pass = DiscoveryPass::new(source, registry, broker, activity, cancel, None);
    loop {
        // From before the look, so that a range that comes due during it isn't missed.
        let looked = Instant::now();
        pass.run_once().await;
        let next_look = pass.registry.next_look(looked);
        tokio::select! {
            _ = pass.cancel.cancelled() => break,
            _ = pass.registry.wake.notified() => {},
            _ = pass.activity.registry.wake.notified() => {},
            // Each look at the ranges asks the broker for the room there is.
            _ = pass.broker.offer_capacity_changed() => {},
            _ = pass.activity.broker.offer_capacity_changed() => { pass.activity.registry.capacity_returned(Instant::now()); },
            _ = pass.slices.join_next(), if !pass.slices.is_empty() => {},
            _ = tokio::time::sleep_until(next_look) => {},
        }
    }
    pass.slices.abort_all();
    while pass.slices.join_next().await.is_some() {}
}

/// Shared workflow/activity admission retains fairness and in-flight slices.
pub(crate) struct DiscoveryPass<R> {
    source: Arc<WorkflowSource<R>>,
    registry: DiscoveryRegistry,
    broker: InMemoryBroker,
    activity: crate::activity_discovery::ActivityDiscovery<R>,
    cancel: CancellationToken,
    slices: tokio::task::JoinSet<()>,
    prefer_activity: bool,
    shutdown: Option<crate::RuntimeShutdownHandle>,
}

impl<R: RunRepository + 'static> DiscoveryPass<R> {
    /// Start with the production activity preference and no admitted slices.
    pub(crate) fn new(
        source: WorkflowSource<R>,
        registry: DiscoveryRegistry,
        broker: InMemoryBroker,
        activity: crate::activity_discovery::ActivityDiscovery<R>,
        cancel: CancellationToken,
        shutdown: Option<crate::RuntimeShutdownHandle>,
    ) -> Self {
        Self {
            source: Arc::new(source),
            registry,
            broker,
            activity,
            cancel,
            slices: tokio::task::JoinSet::new(),
            prefer_activity: true,
            shutdown,
        }
    }

    /// Retire stale offers and admit bounded slices using the retained alternating preference.
    pub(crate) async fn run_once(&mut self) {
        let Self {
            source,
            registry,
            broker,
            activity,
            cancel,
            slices,
            prefer_activity,
            shutdown,
        } = self;
        let now = Instant::now();
        broker.expire_offers(now).await;
        activity.broker.expire_offers(now).await;
        for (home, queue) in registry.retire(now) {
            broker.retire_offers(&home, &queue).await;
        }
        for (home, queue) in activity.registry.retire(now) {
            activity.broker.retire_offers(&home, &queue).await;
        }
        while slices.len() < CONCURRENT_QUERIES {
            if *prefer_activity && activity.try_spawn(slices, cancel, now, shutdown.as_ref()) {
                *prefer_activity = false;
                continue;
            }
            let selected = broker
                .with_offers(|offers| registry.select(now, offers))
                .await;
            let Some((key, home, mut pass)) = selected else {
                if activity.try_spawn(slices, cancel, now, shutdown.as_ref()) {
                    *prefer_activity = false;
                    continue;
                }
                break;
            };
            *prefer_activity = true;
            let source = source.clone();
            let registry = registry.clone();
            let broker = broker.clone();
            let cancel = cancel.clone();
            let retired = pass.cancel.clone();
            #[cfg(feature = "test-support")]
            let scheduled = shutdown.as_ref().is_some_and(|owner| owner.is_scheduled());
            let task = async move {
                let outcome = crate::scheduled_select::scheduled_select! { scheduled;
                    _ = cancel.cancelled() => SliceOutcome::Cancelled,
                    _ = retired.cancelled() => SliceOutcome::Cancelled,
                    _ = home.cancel.cancelled() => SliceOutcome::Cancelled,
                    result = run_slice(source.as_ref(), &registry, &broker, &key, &home, &mut pass) => match result {
                        Ok(outcome) => outcome,
                        Err(error) => { tracing::warn!(?error, "workflow discovery page failed; next pass starts at head"); SliceOutcome::Complete }
                    }
                };
                registry.complete(&key, outcome, pass, Instant::now());
            };
            if let Some(shutdown) = shutdown {
                shutdown.spawn_in(slices, task);
            } else {
                slices.spawn(task);
            }
        }
    }

    /// Observe ready wake sources without waiting or advancing fixture time.
    #[cfg(feature = "test-support")]
    pub(crate) async fn advance(&mut self) {
        {
            let workflow_capacity = self.broker.offer_capacity_changed();
            let activity_capacity = self.activity.broker.offer_capacity_changed();
            let mut workflow_capacity = std::pin::pin!(workflow_capacity);
            let mut activity_capacity = std::pin::pin!(activity_capacity);
            std::future::poll_fn(|cx| {
                // Only the notice is used up: the look at the ranges asks for the room.
                let _ = std::future::Future::poll(workflow_capacity.as_mut(), cx);
                if std::future::Future::poll(activity_capacity.as_mut(), cx).is_ready() {
                    self.activity.registry.capacity_returned(Instant::now());
                }
                std::task::Poll::Ready(())
            })
            .await;
            // A completed slice frees an admission slot even if the caller did not
            // explicitly join it between passes.
            while self.slices.try_join_next().is_some() {}
        }
        self.run_once().await;
    }

    #[cfg(any(test, feature = "test-support"))]
    /// Drain admitted slices without turning completion into another admission pass.
    pub(crate) async fn join(&mut self) {
        while self.slices.join_next().await.is_some() {}
    }
}

#[cfg(test)]
pub(crate) mod tests;

#[cfg(all(test, feature = "test-support"))]
mod determinism_tests;
