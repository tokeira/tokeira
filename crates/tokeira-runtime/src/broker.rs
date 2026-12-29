//! In-memory delivery brokers for workflow, activity, and query work.
//!
//! These brokers are intentionally transport-local. Pollers should not become
//! durable storage objects, and queue fairness/sticky behavior should be
//! understandable without reading storage code. When work must survive process
//! loss or prolonged absence of pollers, that responsibility moves to the
//! durable backlog and scanner paths elsewhere in the runtime.
//!
//! ## Sticky / live / backlog tier model
//!
//! Workflow tasks and direct query tasks share the same poll wake path because
//! Temporal SDKs only poll `PollWorkflowTaskQueue` for both surfaces
//! (`service/matching/matching_engine.go:1116 @ v1.32.0`). Work enters a
//! *sticky* tier only when that worker has polled recently or is actively
//! parked. Otherwise publication immediately selects the supplied normal-queue
//! fallback. A pending WFT deadline is a timeout fence, not an affinity expiry;
//! durable backlog scanning remains outside this broker.
//!
//! ## Deduplication
//!
//! Normal workflow offers are scoped by home, acquisition generation and
//! `(RunKey, LogicalTaskSeq)`; speculative work retains its local identity. Each activity
//! task by `(RunKey, activity_id, schedule_event_id, attempt, stamp)`. Duplicate publications are
//! silently suppressed so that scanner sweeps and retry paths can safely
//! re-publish without creating phantom work items.
//!
//! ## Per-queue wake pattern
//!
//! Wakeups are scoped to the **queue**, not the whole broker. Each queue has its
//! own `Notify`; a `publish` wakes only pollers parked on that queue. This is a
//! correctness property, not an optimisation: the broker is a *derived* delivery
//! index over the authoritative transition log (see the type docs below), so a
//! poll must reflect readiness of *its own* queue and nothing else. A global
//! wake would let traffic on one queue end an unrelated poll empty, and would
//! wake every idle poller on every publish.
//!
//! Two invariants the poll loops enforce:
//!
//! 1. **A wake is a hint to re-check, not a result.** On every wake a poller
//!    re-derives readiness via `try_take` and keeps waiting until its deadline if
//!    there is still nothing for it, returning empty only at the deadline. A
//!    spurious wake therefore never produces a premature empty poll.
//! 2. **Register before re-check (TOCTOU).** The per-queue `notified` future is
//!    `enable()`d *before* the `try_take` re-check, so a `publish` racing the
//!    check still wakes the poller. `notify_waiters` only signals already-enabled
//!    waiters, so the `enable()` is what makes the race-close sound.

#[cfg(any(test, feature = "test-support"))]
use tokeira_storage::test_hooks::{HintGate, Rediscovery, ResourceKey};

use std::{
    collections::{BTreeMap, BTreeSet, HashMap, HashSet, VecDeque},
    pin::Pin,
    sync::{
        Arc, Mutex as StdMutex, RwLock as StdRwLock,
        atomic::{AtomicUsize, Ordering},
    },
    task::{Context, Poll, ready},
};

use anyhow::Result;
use time::OffsetDateTime;
use tokeira_clock::{Clock, system_clock};
use tokeira_storage::{
    DeliveryOrder, DispatchableActivityTask, DispatchableWorkflowTask, StoredRoutingConfig,
    WorkerDeploymentVersionKey,
};
use tokeira_types::{
    LogicalTaskSeq, NamespaceId, QueueKey, RunKey, ShardId, TaskQueueName, WorkerComputeQueueKey,
    WorkerComputeTaskType, WorkerIdentity,
};
use tokio::{
    sync::{Mutex, Notify, oneshot},
    time::{Duration, Instant},
};

use crate::{
    ConfiguredDeliveryModeProvider, DeliveryMetrics, DeliveryModeProvider, DeliveryOrdering,
    DemandMatchKind, DemandObservation, DemandObservationSink, DisabledWorkerComputeSink,
    DispatchEligibility, DispatchRateLimits, InMemoryTaskQueueConfigStore, QueryTask,
    StartedWorkflowTask, TaskQueueConfigEntry, TaskQueueConfigKey, TaskQueueConfigKind,
    TaskQueueConfigStore, WorkerComputeQueueMetrics,
    activity_offers::{ActivityOfferReservation, ActivityOfferToken, ActivityOffers, incarnation},
    denied_workers::DeniedWorkers,
    deployment_registry::RoutingSnapshot,
    discovery::{QueueHome, QueueHomeProvider},
    effective_priority, metrics as runtime_metrics,
    poller_scaling::{self, MatchBacklog, PollMatch, QueueScaling, ScalingBook, TaskSource},
    runtime::queue_stats::{PolledVersion, Versions},
    task_ordering::DEFAULT_PRIORITY_KEY,
    workflow_offers::{
        OfferAdmission, OfferAdmissionInput, OfferKey, OfferReservation, OfferRevision,
        OfferSource, WorkflowOffers,
    },
};

// Query cancellation runs in Drop. Only the broker may take both locks,
// always broker first. Neither claiming nor withdrawing waits on I/O.
#[derive(Debug, Default)]
struct QueryOffers {
    next: u64,
    queues: HashMap<QueueKey, BTreeMap<u64, QueryTask>>,
    // Index only offers that follow current or ramping traffic.
    routes: HashMap<u64, Arc<RoutingSnapshot>>,
    holds: HashMap<u64, crate::NexusQueueHold>,
}

/// Holds one offer until the worker takes it or the matching attempt ends.
/// Dropping it after a claim leaves the worker's reply channel alone.
#[must_use]
#[derive(Debug)]
pub struct QueryOffer {
    offers: Arc<StdMutex<QueryOffers>>,
    polls: QueryPollQueue,
    queue: QueueKey,
    id: u64,
}

impl QueryOffer {
    pub(crate) fn withdraw(&self) -> Option<QueryTask> {
        self.withdraw_if(|_| true)
    }

    fn withdraw_if(&self, eligible: impl FnOnce(&QueryTask) -> bool) -> Option<QueryTask> {
        let mut offers = self.offers.lock().expect("query offers poisoned");
        let queue = offers.queues.get_mut(&self.queue)?;
        if !eligible(queue.get(&self.id)?) {
            return None;
        }
        let task = queue.remove(&self.id);
        if queue.is_empty() {
            offers.queues.remove(&self.queue);
        }
        offers.routes.remove(&self.id);
        offers.holds.remove(&self.id);
        task
    }
}

impl Drop for QueryOffer {
    fn drop(&mut self) {
        // A caller leaving without another poll must free its own payload
        // (service/matching/matcher_data.go:295-309 @ v1.32.0).
        self.withdraw();
    }
}

// Unmatched queries use poll starts on the selected physical queue. Sticky
// availability also observes completed polls and uses a shorter window
// (service/matching/matcher_data.go:322-328,603-607,
// common/dynamicconfig/constants.go:1456-1460 @ v1.32.0).
const QUERY_POLLER_WINDOW: Duration = Duration::from_secs(20);

#[derive(Clone, Debug, Eq, Hash, PartialEq)]
enum QueryPollQueue {
    Normal(QueueKey),
    Sticky(NamespaceId, TaskQueueName),
}

impl QueryPollQueue {
    fn of(queue: &QueueKey, sticky: bool) -> Self {
        // A sticky partition cannot select a deployment, even if the
        // poll names one (common/tqid/task_queue_id.go:308-315 @ v1.32.0).
        if sticky {
            Self::Sticky(queue.namespace_id, queue.task_queue.clone())
        } else {
            Self::Normal(queue.clone())
        }
    }
}

const STICKY_POLLER_AVAILABILITY_WINDOW: Duration = Duration::from_secs(10);

#[cfg(test)]
mod admission_tests;
mod ready;
#[cfg(test)]
mod scaling_tests;

use ready::ReadyQueues;
pub use ready::{OrderedReady, Ready};

struct AdmissionOutcome(Option<OfferSource>);

impl AdmissionOutcome {
    fn record(&self, result: OfferAdmission) -> OfferAdmission {
        if let Some(source) = self.0 {
            metrics::counter!(runtime_metrics::WORKFLOW_OFFER_ADMISSIONS_TOTAL,
                "source" => source.label(), "outcome" => result.label())
            .increment(1);
        }
        result
    }
}

// Cancellation while awaiting policy releases the whole page; admitted, known
// and expired rows leave remaining slots for the same bounded discovery pass.
struct AdmissionReservation<'a>(Option<&'a mut OfferReservation>, bool);

impl Drop for AdmissionReservation<'_> {
    fn drop(&mut self) {
        if !self.1
            && let Some(reservation) = self.0.as_mut()
        {
            reservation.release();
        }
    }
}

/// Lightweight in-memory workflow-task broker.
///
/// The broker exists so pollers do not become durable objects. The interesting
/// thing here is not the data structure sophistication, but the contract:
/// - worker polls stay memory-only,
/// - sticky preference is honored when possible,
/// - unavailable sticky hints fall back atomically at publication,
/// - duplicate publications are suppressed by logical task identity.
#[derive(Clone)]
pub struct InMemoryBroker {
    #[cfg(any(test, feature = "test-support"))]
    hint_gate: Option<Arc<dyn HintGate>>,
    #[cfg(feature = "test-support")]
    hint_tasks: crate::RuntimeShutdownHandle,
    inner: Arc<Mutex<BrokerState>>,
    /// Tasks that [`TakenTaskStart`] has given up, until [`Self::expire_locked`] has them
    /// wait again.
    given_up: Arc<StdMutex<Vec<TimestampedWorkflowTask>>>,
    policy: Arc<BrokerPolicy>,
    queue_homes: Option<Arc<dyn QueueHomeProvider>>,
    capacity_changed: Arc<Notify>,
    retirement_changed: Arc<Notify>,
    /// Judges query deadlines and backlog age. It must be the clock the
    /// runtime stamps those deadlines and `scheduled_at` with.
    clock: Arc<dyn Clock>,
}

// Manual impl: summarizes without taking the interior lock — a `Debug` that
// must lock the state invites deadlock from inside failure paths.
impl std::fmt::Debug for InMemoryBroker {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("InMemoryBroker").finish_non_exhaustive()
    }
}

/// In-memory activity-task broker.
///
/// Mirrors [`InMemoryBroker`] but for activity tasks.
/// Deduplication includes the complete activity incarnation. Queue-home instances
/// count matched offers until release or expiry; unmanaged fixtures keep only ready tasks.
#[derive(Clone)]
pub struct InMemoryActivityBroker {
    #[cfg(any(test, feature = "test-support"))]
    hint_gate: Option<Arc<dyn HintGate>>,
    #[cfg(feature = "test-support")]
    hint_tasks: crate::RuntimeShutdownHandle,
    identities: Arc<dyn tokeira_types::IdentitySource>,
    inner: Arc<Mutex<ActivityBrokerState>>,
    policy: Arc<BrokerPolicy>,
    queue_homes: Option<Arc<dyn QueueHomeProvider>>,
    capacity_changed: Arc<Notify>,
    retirement_changed: Arc<Notify>,
}

// Manual impl: summarizes without taking the interior lock — a `Debug` that
// must lock the state invites deadlock from inside failure paths.
impl std::fmt::Debug for InMemoryActivityBroker {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("InMemoryActivityBroker")
            .finish_non_exhaustive()
    }
}

/// Live backlog shape used by matching diagnostics and poller scaling.
#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub struct BrokerBacklogStats {
    /// Number of runnable tasks currently held by the disposable broker.
    pub count: usize,
    /// Age of the oldest runnable task, or zero for an empty queue.
    pub oldest_age: Duration,
    /// Admissions per second, including work already handed out.
    pub add_rate: f32,
    /// Handouts per second over the same interval as admissions.
    pub dispatch_rate: f32,
    /// True across all bands when a ready match was recently delayed.
    pub rate_limiting_active: bool,
}

impl BrokerBacklogStats {
    /// Combine independent sources without diluting a busy queue's rates
    /// or hiding a limit on one source (common/taskqueue/stats.go:9-18 @ v1.32.0).
    pub fn merge(&mut self, other: Self) {
        self.count += other.count;
        self.oldest_age = self.oldest_age.max(other.oldest_age);
        self.add_rate += other.add_rate;
        self.dispatch_rate += other.dispatch_rate;
        self.rate_limiting_active |= other.rate_limiting_active;
    }
}

/// Counts and oldest ages use the effective delivery priority. Add and
/// dispatch rates use each task's own priority key, with zero mapped to the
/// default. The rate-limit flag applies to the whole physical queue
/// (service/matching/physical_task_queue_manager.go:687-701,963-988 @ v1.32.0).
pub type PriorityBacklogStats = BTreeMap<i32, BrokerBacklogStats>;

/// What the memory of a task queue's home has on one physical queue. Stored tasks
/// are not in it, because every node can read those itself.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct HeldQueueStats {
    /// Rates, and the counts and ages of the tasks that aren't stored.
    pub bands: PriorityBacklogStats,
    /// The rate-limit flag of every band. It is also here because a queue can be
    /// held back while only its stored tasks have priorities to show.
    pub rate_limited: bool,
}

impl From<PriorityBacklogStats> for HeldQueueStats {
    fn from(bands: PriorityBacklogStats) -> Self {
        Self {
            rate_limited: bands.values().any(|band| band.rate_limiting_active),
            bands,
        }
    }
}

// Delivery ordering can fold priorities, but rates use the task's own
// key, defaulting only zero (service/matching/task.go:329-336 and
// service/matching/physical_task_queue_manager.go:531-533,963-988 @ v1.32.0).
fn rate_priority_key(priority: Option<&tokeira_kernel::Priority>) -> i32 {
    rate_key_or_default(priority.map_or(0, |priority| priority.priority_key))
}

fn rate_key_or_default(key: i32) -> i32 {
    match key {
        0 => DEFAULT_PRIORITY_KEY,
        key => key,
    }
}

/// [`rate_priority_key`] for a workflow task.
fn priority_key_of(task: &DispatchableWorkflowTask) -> i32 {
    rate_priority_key(task.priority.as_ref())
}

/// [`rate_priority_key`] for an activity task.
fn activity_priority_key(task: &DispatchableActivityTask) -> i32 {
    rate_priority_key(task.priority.as_ref())
}

fn add_priority_stat(stats: &mut PriorityBacklogStats, priority_key: i32, age: Duration) {
    stats
        .entry(priority_key)
        .and_modify(|band| {
            band.count += 1;
            band.oldest_age = band.oldest_age.max(age);
        })
        .or_insert(BrokerBacklogStats {
            count: 1,
            oldest_age: age,
            ..Default::default()
        });
}

/// Total the priority bands from a single snapshot, including drained bands
/// whose rate windows still contain events.
pub fn aggregate_priority_stats(stats: &PriorityBacklogStats) -> BrokerBacklogStats {
    let mut total = BrokerBacklogStats::default();
    for band in stats.values() {
        total.merge(*band);
    }
    total
}

/// Absorb another physical source into the corresponding priority bands.
pub fn merge_priority_stats(target: &mut PriorityBacklogStats, source: PriorityBacklogStats) {
    for (priority_key, band) in source {
        target.entry(priority_key).or_default().merge(band);
    }
}

struct ActivityBrokerState {
    acquisitions: BTreeMap<(ShardId, u64), QueueHome>,
    offers: ActivityOffers,
    ready: ReadyQueues<TimestampedActivityTask>,
    enqueued: HashSet<tokeira_storage::ActivityIncarnation>,
    /// Last successful claim per physical queue.
    ///
    /// The grace scanner must distinguish an idle queue from a deep queue that
    /// an active poller is steadily draining. Task age alone cannot make that
    /// distinction: older entries in a healthy backlog naturally outlive the
    /// grace window while earlier entries are processed. Temporal keeps such
    /// spooled work in one reader/ack lifecycle until each task is completed
    /// (`service/matching/backlog_manager.go:165-231 @ v1.32.0`); the
    /// process-local timestamp preserves that progress property across
    /// Tokeira's live-broker/durable-backlog split.
    last_take_at: HashMap<QueueKey, Instant>,
    ordering: DeliveryOrdering,
    waiter_counts: HashMap<QueueKey, Arc<AtomicUsize>>,
    /// Per-queue wake handles (see the module's "Per-queue wake pattern").
    wakes: HashMap<QueueKey, Arc<Notify>>,
    denied_workers: DeniedWorkers,
    /// See [`BrokerState::polls_stopped`].
    polls_stopped: bool,
    rate_origin: Instant,
    rate_limits: DispatchRateLimits,
    /// Each queue's poller-scaling limiter and add/dispatch rates.
    scaling: ScalingBook<QueueKey>,
    waiting_routes: WaitingRoutes<ActivityRouting>,
}

/// Everything in a listing that decides where an activity queue's tasks wait: the
/// queue's own split, and the versions that serve it, which keep the activities
/// of the runs that are pinned to them.
pub(crate) type ActivityRouting = (StoredRoutingConfig, BTreeSet<WorkerDeploymentVersionKey>);

#[cfg(test)]
#[path = "broker/activity_queue_home_retirement_tests.rs"]
mod activity_queue_home_retirement_tests;

/// Poll cancellation cannot await the broker lock. A counted guard releases
/// demand synchronously; zero entries are pruned on the next registration.
struct ActivityWaiter(Arc<AtomicUsize>);

impl Drop for ActivityWaiter {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::Relaxed);
    }
}

impl Default for ActivityBrokerState {
    fn default() -> Self {
        Self {
            acquisitions: BTreeMap::new(),
            offers: ActivityOffers::default(),
            ready: ReadyQueues::default(),
            enqueued: HashSet::new(),
            last_take_at: HashMap::new(),
            ordering: DeliveryOrdering::default(),
            waiter_counts: HashMap::new(),
            wakes: HashMap::new(),
            denied_workers: DeniedWorkers::default(),
            polls_stopped: false,
            rate_origin: Instant::now(),
            rate_limits: DispatchRateLimits::default(),
            scaling: ScalingBook::default(),
            waiting_routes: WaitingRoutes::default(),
        }
    }
}

impl ActivityBrokerState {
    /// Whether `worker` may take nothing from `queue`. A worker without a name
    /// can't be denied by name, but the node's stop denies it like any other.
    fn denies(&self, queue: &QueueKey, worker: &WorkerIdentity) -> bool {
        self.polls_stopped
            || !worker.0.is_empty()
                && self
                    .denied_workers
                    .contains(queue.namespace_id, &queue.task_queue, worker)
    }
}

#[derive(Default)]
struct BrokerState {
    acquisitions: BTreeMap<(tokeira_types::ShardId, u64), QueueHome>,
    offers: WorkflowOffers,
    sticky_ready: ReadyQueues<TimestampedWorkflowTask>,
    general_ready: ReadyQueues<TimestampedWorkflowTask>,
    enqueued: HashSet<(RunKey, LogicalTaskSeq)>,
    /// Last successful claim per physical queue; see
    /// [`ActivityBrokerState::last_take_at`].
    last_take_at: HashMap<QueueKey, Instant>,
    ordering: DeliveryOrdering,
    waiter_counts: HashMap<QueueKey, usize>,
    /// Normal queue → sticky queues whose parked pollers may also consume it.
    normal_alias_wakes: HashMap<QueueKey, HashSet<QueueKey>>,
    /// Parked sticky polls counted as demand on their declared normal queue.
    normal_alias_waiter_counts: HashMap<QueueKey, usize>,
    /// Parked workflow polls per queue, the targets of a start's reservation.
    /// A waiter leaves only through its own poll, which deregisters it as it
    /// takes work or exits and leaves a note if it is dropped ([`ParkedPoll`]),
    /// or through `try_reserve_poller`, whose
    /// `ReservedPoller` then delivers to it, returns it or drops it. A poll
    /// whose waiter is gone waits on its channel for one of those, so removing
    /// a waiter any other way would hang that poll past its deadline.
    workflow_waiters: HashMap<QueueKey, VecDeque<WorkflowWaiter>>,
    departed: DepartedPolls,
    next_workflow_waiter_id: u64,
    query_ready: Arc<StdMutex<QueryOffers>>,
    query_waiter_counts: HashMap<QueueKey, usize>,
    denied_workers: DeniedWorkers,
    /// The node is stopping: every worker is denied on every queue, for good.
    /// Its polls end as those of a worker that shuts down do, by the one way
    /// out that can't lose a task: under the lock, and only while the poll is
    /// still parked.
    polls_stopped: bool,
    poller_observations: HashMap<(QueueKey, WorkerIdentity), Instant>,
    query_poll_starts: HashMap<QueryPollQueue, Instant>,
    /// Per-queue wake handles, created on first use and shared by workflow and
    /// query pollers on that queue (they share the poll path). Grows with
    /// distinct queues seen, like the ready/waiter maps; the broker is
    /// process-local and disposable, so this is bounded by live queues.
    wakes: HashMap<QueueKey, Arc<Notify>>,
    // A sticky tier can share a name with a normal tier. Its rates must
    // stay out of a normal Describe even after both tiers drain.
    sticky_scaling: ScalingBook<(NamespaceId, TaskQueueName)>,
    /// Each queue's poller-scaling limiter and add/dispatch rates.
    scaling: ScalingBook<QueueKey>,
    refused: RefusedOffers,
    waiting_routes: WaitingRoutes<StoredRoutingConfig>,
}

impl BrokerState {
    /// Whether `worker` may take nothing from `queue`: it is shutting down and
    /// said so for this queue, or the node is stopping.
    fn denies(&self, queue: &QueueKey, worker: &WorkerIdentity) -> bool {
        self.polls_stopped
            || self
                .denied_workers
                .contains(queue.namespace_id, &queue.task_queue, worker)
    }

    fn start_query_poll(&mut self, queue: &QueueKey, sticky: bool) {
        let now = Instant::now();
        let key = QueryPollQueue::of(queue, sticky);
        if let Some(start) = self.query_poll_starts.get_mut(&key) {
            *start = now;
            return;
        }
        // Reclaim stale keys when the map would otherwise grow. Checking
        // age on lookup keeps quiet queues correct between collections.
        if self.query_poll_starts.len() == self.query_poll_starts.capacity() {
            self.query_poll_starts
                .retain(|_, start| now.duration_since(*start) <= QUERY_POLLER_WINDOW);
        }
        self.query_poll_starts.insert(key, now);
    }

    fn observe_poller(&mut self, queue: &QueueKey, worker: &WorkerIdentity) {
        let now = Instant::now();
        self.poller_observations.retain(|_, observed_at| {
            now.duration_since(*observed_at) <= STICKY_POLLER_AVAILABILITY_WINDOW
        });
        self.poller_observations
            .insert((queue.clone(), worker.clone()), now);
    }
}

/// What each task queue's waiting tasks were last routed by, under its
/// unversioned key. Grows with distinct queues seen, as `wakes` does.
///
/// The tasks are moved in the background, one run read at a time, so the next
/// change can arrive before the last one has been applied. The latest listing
/// decides for every task. An earlier one starts nothing, and stops where it is.
struct WaitingRoutes<T>(HashMap<QueueKey, WaitingRoute<T>>);

/// One queue's routing. Listings are named by their place among the registry's.
struct WaitingRoute<T> {
    routing: T,
    /// The listing that brought this routing.
    since: u64,
    /// The latest listing that was looked at, which may have changed nothing.
    seen: u64,
    /// When this routing replaced another. `None` for the first one.
    changed: Option<Instant>,
}

/// How long after a change a task can still arrive on the queue that the old
/// routing gave it: the node that offers it may read its listing just before the
/// change, keep it until it expires and then take its whole time to deliver.
const LATE_ARRIVALS: Duration = crate::deployment_registry::ROUTING_CACHE_TTL
    .saturating_add(crate::workflow_delivery::sender::TOTAL);

impl<T> Default for WaitingRoutes<T> {
    fn default() -> Self {
        Self(HashMap::new())
    }
}

impl<T: PartialEq> WaitingRoutes<T> {
    /// Whether the registry's listing `sequence` changes how the tasks that wait
    /// on `queue` are routed. The caller takes on routing them: asking again
    /// gives `false`. A listing that was looked at before costs one comparison.
    fn supersede(&mut self, queue: &QueueKey, sequence: u64, routing: impl FnOnce() -> T) -> bool {
        if let Some(route) = self.0.get_mut(queue) {
            if sequence <= route.seen {
                return false;
            }
            route.seen = sequence;
            let routing = routing();
            if route.routing == routing {
                return false;
            }
            route.routing = routing;
            route.since = sequence;
            route.changed = Some(Instant::now());
        } else {
            let route = WaitingRoute {
                routing: routing(),
                since: sequence,
                seen: sequence,
                changed: None,
            };
            self.0.insert(queue.clone(), route);
        }
        true
    }

    /// Whether no listing after `sequence` has changed `queue`'s routing.
    fn decides(&self, queue: &QueueKey, sequence: u64) -> bool {
        self.0
            .get(queue)
            .is_some_and(|route| route.since <= sequence)
    }

    /// Whether a task that arrives on `queue` now may have been routed there
    /// before the queue's routing changed.
    fn arrives_late(&self, queue: &QueueKey) -> bool {
        self.0
            .get(queue)
            .and_then(|route| route.changed)
            .is_some_and(|changed| changed.elapsed() < LATE_ARRIVALS)
    }

    /// The namespace's queues whose routing was looked at before.
    fn names_in(&self, namespace_id: NamespaceId) -> impl Iterator<Item = &TaskQueueName> {
        self.0
            .keys()
            .filter(move |queue| queue.namespace_id == namespace_id)
            .map(|queue| &queue.task_queue)
    }
}

/// Offers whose start the execution owner refused because the queue's build
/// is not the run's build, by task incarnation and queue.
///
/// Matching drops such a task once and history schedules no copy on that
/// build (service/matching/matching_engine.go:809-819 @ v1.32.0). A refusal
/// commits nothing, so the dispatch row stays as it was and every discovery
/// pass would admit the task to the same queue again, for every poller there
/// to refuse. The refusal cannot change while the incarnation lasts: only a
/// completion or a start moves the build, and either ends the incarnation.
/// A later commit that publishes the task again still admits it. Memory only,
/// holding at most [`Self::CAPACITY`] refusals and forgetting them first in,
/// first out by first refusal: refusing the same offer again does not renew
/// it. Forgetting an entry costs one more refused start.
#[derive(Debug, Default)]
struct RefusedOffers {
    // Keyed by incarnation so the discovery check needs no owned queue key.
    // A task is refused on few queues, so each list stays short.
    queues: HashMap<OfferKey, Vec<QueueKey>>,
    order: VecDeque<(OfferKey, QueueKey)>,
}

impl RefusedOffers {
    const CAPACITY: usize = 1024;

    fn insert(&mut self, key: OfferKey, queue: QueueKey) {
        let queues = self.queues.entry(key).or_default();
        if queues.contains(&queue) {
            return;
        }
        queues.push(queue.clone());
        self.order.push_back((key, queue));
        if self.order.len() > Self::CAPACITY
            && let Some((oldest, oldest_queue)) = self.order.pop_front()
            && let Some(queues) = self.queues.get_mut(&oldest)
        {
            queues.retain(|queue| *queue != oldest_queue);
            if queues.is_empty() {
                self.queues.remove(&oldest);
            }
        }
    }

    fn contains(&self, key: OfferKey, queue: &QueueKey) -> bool {
        self.queues
            .get(&key)
            .is_some_and(|queues| queues.contains(queue))
    }
}

impl BrokerState {
    /// The ready work that a poll on `queue`'s sticky or normal tier reads. Take
    /// it under the take's lock.
    fn sample(&self, queue: &QueueKey, sticky: bool, now: OffsetDateTime) -> MatchBacklog {
        let ready = if sticky {
            &self.sticky_ready
        } else {
            &self.general_ready
        };
        ready.sample(queue, |scheduled_at| workflow_age(scheduled_at, now))
    }

    fn scaling_for(&mut self, sticky: bool, queue: &QueueKey, now: Instant) -> &mut QueueScaling {
        if sticky {
            self.sticky_scaling.queue(&sticky_key(queue), now)
        } else {
            self.scaling.queue(queue, now)
        }
    }

    /// Take off the waiters of the polls that have ended. A reader of the waiters' counts
    /// does this first, under the same lock.
    fn clear_departed(&mut self) {
        let departed = {
            let mut notes = self.departed.lock().expect("departed polls lock poisoned");
            std::mem::take(&mut *notes)
        };
        // Many polls can end together, as when a load balancer goes. Every poll and push
        // of the node waits for this lock, so each list is gone through once only.
        let mut by_queue = HashMap::<_, HashMap<_, _>>::new();
        for (queue, normal_queue, waiter_id) in departed {
            let gone = by_queue.entry(queue).or_default();
            gone.insert(waiter_id, normal_queue);
        }
        for (queue, mut gone) in by_queue {
            let Some(waiters) = self.workflow_waiters.get_mut(&queue) else {
                continue;
            };
            let mut taken_off = Vec::new();
            waiters.retain(|waiter| match gone.remove(&waiter.id) {
                Some(normal_queue) => {
                    taken_off.push(normal_queue);
                    false
                }
                None => true,
            });
            for normal_queue in taken_off {
                InMemoryBroker::uncount_waiter(self, &queue, normal_queue.as_ref());
            }
        }
    }

    /// The polls that wait for a task of `queue`, with those on the sticky queues that
    /// take one from it too.
    fn waiting_polls(&self, queue: &QueueKey) -> usize {
        [&self.waiter_counts, &self.normal_alias_waiter_counts]
            .into_iter()
            .filter_map(|counts| counts.get(queue))
            .sum()
    }

    /// What lies ready on `queue` and goes after a task of `band` for being less urgent,
    /// from the one that would go last.
    fn less_urgent(
        &self,
        queue: &QueueKey,
        band: i16,
    ) -> impl Iterator<Item = &TimestampedWorkflowTask> {
        self.general_ready
            .get(queue)
            .into_iter()
            .flat_map(|ready| ready.iter().rev())
            .take_while(move |entry| entry.priority_key() > band)
    }

    /// Have the offer of `queue` that would go last give its place to a task of `band`
    /// and `bytes`, if it is less urgent. Its own task goes on waiting in storage, and a
    /// pass offers it again. So one that no pass would find keeps its place.
    fn give_way(&mut self, queue: &QueueKey, band: i16, bytes: usize) {
        let last = self
            .less_urgent(queue, band)
            .find(|entry| entry.managed && a_pass_finds(&entry.task))
            .map(|entry| (entry.task.run_key, entry.task.logical_seq, entry.entered_at));
        if let Some((run_key, logical_seq, revision)) = last
            && self
                .offers
                .give_way((run_key, logical_seq), revision, bytes)
            && let Some(ready) = self.general_ready.get_mut(queue)
        {
            ready.remove_where(|entry| {
                (entry.task.run_key, entry.task.logical_seq, entry.entered_at)
                    == (run_key, logical_seq, revision)
            });
            metrics::counter!(runtime_metrics::WORKFLOW_OFFER_SATURATION_TOTAL, "bound" => "count")
                .increment(1);
        }
    }
}

/// Whether discovery finds this task again, so that its offer may wait or be given up.
///
/// The row of a sticky task is in no range that a pass reads, and it stays a sticky row
/// after the offer has fallen back to the normal queue. The offer keeps the sticky
/// deadline there, which tells it from the others.
fn a_pass_finds(task: &DispatchableWorkflowTask) -> bool {
    task.sticky_preferred.is_none() && task.sticky_deadline.is_none()
}

// A sticky partition always uses the default physical queue, including
// when the worker supplies a deployment (common/tqid/task_queue_id.go:314
// and service/matching/task_queue_partition_manager.go:739-760 @ v1.32.0).
fn sticky_key(queue: &QueueKey) -> (NamespaceId, TaskQueueName) {
    (queue.namespace_id, queue.task_queue.clone())
}

/// The queue of the same name that isn't any version's.
fn default_queue(queue: &QueueKey) -> QueueKey {
    QueueKey {
        deployment: None,
        build_id: None,
        ..queue.clone()
    }
}

/// How long a workflow task has waited since it was scheduled.
fn workflow_age(scheduled_at: OffsetDateTime, now: OffsetDateTime) -> Duration {
    (now - scheduled_at).try_into().unwrap_or_default()
}

struct BrokerPolicy {
    config_store: StdRwLock<Arc<dyn TaskQueueConfigStore>>,
    mode_provider: StdRwLock<Arc<dyn DeliveryModeProvider>>,
    observation_sink: StdRwLock<Arc<dyn DemandObservationSink>>,
    queue_metrics: StdRwLock<WorkerComputeQueueMetrics>,
}

impl Default for BrokerPolicy {
    fn default() -> Self {
        Self {
            config_store: StdRwLock::new(Arc::new(InMemoryTaskQueueConfigStore::default())),
            mode_provider: StdRwLock::new(Arc::new(ConfiguredDeliveryModeProvider::default())),
            observation_sink: StdRwLock::new(Arc::new(DisabledWorkerComputeSink)),
            queue_metrics: StdRwLock::new(WorkerComputeQueueMetrics::default()),
        }
    }
}

impl BrokerPolicy {
    async fn delivery_inputs(
        &self,
        queue: &QueueKey,
    ) -> (crate::DeliveryMode, u64, Option<TaskQueueConfigEntry>) {
        let (mode, scope_generation) = {
            let provider = self
                .mode_provider
                .read()
                .expect("delivery mode provider lock poisoned");
            (provider.mode_for(queue), provider.scope_generation())
        };
        let store = self
            .config_store
            .read()
            .expect("task queue config store lock poisoned")
            .clone();
        // Store reads are async so repository-backed implementations can evolve
        // without holding broker locks. Production reads the hydrated cache and
        // therefore cannot fail; repository failures occur during hydrate,
        // refresh, or mutation instead.
        let config = store
            .get(&TaskQueueConfigKey {
                namespace_id: queue.namespace_id,
                task_queue: queue.task_queue.clone(),
                kind: match queue.task_kind {
                    tokeira_types::TaskKind::Workflow => TaskQueueConfigKind::Workflow,
                    tokeira_types::TaskKind::Activity => TaskQueueConfigKind::Activity,
                },
            })
            .await
            .expect("hydrated task-queue cache reads are infallible");
        (mode, scope_generation, config)
    }

    fn set_config_store(&self, store: Arc<dyn TaskQueueConfigStore>) {
        *self
            .config_store
            .write()
            .expect("task queue config store lock poisoned") = store;
    }

    fn set_mode_provider(&self, provider: Arc<dyn DeliveryModeProvider>) {
        *self
            .mode_provider
            .write()
            .expect("delivery mode provider lock poisoned") = provider;
    }

    fn config_store(&self) -> Arc<dyn TaskQueueConfigStore> {
        self.config_store
            .read()
            .expect("task queue config store lock poisoned")
            .clone()
    }

    fn set_observation_sink(&self, sink: Arc<dyn DemandObservationSink>) {
        *self
            .observation_sink
            .write()
            .expect("worker-compute observation sink lock poisoned") = sink;
    }

    fn observation_sink(&self) -> Arc<dyn DemandObservationSink> {
        self.observation_sink
            .read()
            .expect("worker-compute observation sink lock poisoned")
            .clone()
    }

    fn set_queue_metrics(&self, metrics: WorkerComputeQueueMetrics) {
        *self
            .queue_metrics
            .write()
            .expect("worker-compute queue-metrics lock poisoned") = metrics;
    }

    fn queue_metrics(&self) -> WorkerComputeQueueMetrics {
        self.queue_metrics
            .read()
            .expect("worker-compute queue-metrics lock poisoned")
            .clone()
    }
}

fn demand_observation(
    queue: &QueueKey,
    task_type: WorkerComputeTaskType,
    has_waiter: bool,
) -> Option<DemandObservation> {
    Some(DemandObservation {
        namespace_id: queue.namespace_id,
        task_queue: queue.task_queue.clone(),
        task_type,
        deployment_name: queue.deployment.clone()?,
        build_id: queue.build_id.clone()?,
        match_kind: if has_waiter {
            DemandMatchKind::Sync
        } else {
            DemandMatchKind::NoSync
        },
    })
}

fn queue_metrics_key(
    queue: &QueueKey,
    task_type: WorkerComputeTaskType,
) -> Option<WorkerComputeQueueKey> {
    Some(WorkerComputeQueueKey {
        namespace_id: queue.namespace_id,
        task_queue: queue.task_queue.clone(),
        task_type,
        deployment_name: queue.deployment.clone()?,
        build_id: queue.build_id.clone()?,
    })
}

impl Default for InMemoryBroker {
    fn default() -> Self {
        Self {
            #[cfg(any(test, feature = "test-support"))]
            hint_gate: None,
            #[cfg(feature = "test-support")]
            hint_tasks: crate::RuntimeShutdownHandle::new(),
            inner: Arc::new(Mutex::new(BrokerState::default())),
            given_up: Arc::default(),
            policy: Arc::new(BrokerPolicy::default()),
            queue_homes: None,
            capacity_changed: Arc::new(Notify::new()),
            retirement_changed: Arc::new(Notify::new()),
            clock: system_clock(),
        }
    }
}

impl Default for InMemoryActivityBroker {
    fn default() -> Self {
        Self {
            #[cfg(any(test, feature = "test-support"))]
            hint_gate: None,
            #[cfg(feature = "test-support")]
            hint_tasks: crate::RuntimeShutdownHandle::new(),
            identities: Arc::new(tokeira_types::RandomIdentities),
            inner: Arc::new(Mutex::new(ActivityBrokerState::default())),
            policy: Arc::new(BrokerPolicy::default()),
            queue_homes: None,
            capacity_changed: Arc::new(Notify::new()),
            retirement_changed: Arc::new(Notify::new()),
        }
    }
}

fn prefer_sticky_candidate(sticky_priority: Option<i16>, normal_priority: Option<i16>) -> bool {
    sticky_priority.is_some_and(|sticky| normal_priority.is_none_or(|normal| sticky <= normal))
}

/// What a reservation hands its parked poll: the task started for it, when
/// the reservation matched them, the priority key its rates count under
/// and the work that was ready at reservation time.
type HandOff = Result<Option<(StartedWorkflowTask, Instant, i32, MatchBacklog)>>;

#[derive(Debug)]
struct WorkflowWaiter {
    worker_version: Option<tokeira_kernel::WorkerVersionStamp>,
    id: u64,
    worker: WorkerIdentity,
    sticky: bool,
    response_tx: oneshot::Sender<HandOff>,
}

/// The queue, the normal queue of a sticky poll and the waiter id of each poll that has
/// ended since [`BrokerState::clear_departed`] last looked.
type DepartedPolls = Arc<StdMutex<Vec<(QueueKey, Option<QueueKey>, u64)>>>;

/// A poll's end of its [`WorkflowWaiter`].
///
/// If its client goes, the poll is dropped where it stands, and it can't await the
/// broker's lock to take its waiter off. So it leaves a note. Counted on, such waiters
/// would look like polls that nothing is offered to, and new tasks would take the places
/// that are kept for older ones. A poll that has taken work or was reserved leaves its
/// note too. Its waiter has gone by then, and the id finds nothing to take off.
struct ParkedPoll {
    waiter_id: u64,
    queue: QueueKey,
    normal_queue: Option<QueueKey>,
    hand_off: oneshot::Receiver<HandOff>,
    departed: DepartedPolls,
}

impl Drop for ParkedPoll {
    fn drop(&mut self) {
        // Before the note, which may be read at once. A start that hands this poll back
        // later must find it closed, or its waiter would be parked for good.
        self.hand_off.close();
        self.departed
            .lock()
            .expect("departed polls lock poisoned")
            .push((self.queue.clone(), self.normal_queue.take(), self.waiter_id));
    }
}

/// A workflow waiter that has been pulled off the wait queue so a producer can
/// hand it a task directly (synchronous match), bypassing the ready queues.
///
/// Holding a `ReservedPoller` is a claim on that specific parked poll: if the
/// producer cannot ultimately deliver, it must hand the reservation back via
/// [`InMemoryBroker::return_reserved_poller`] so the poller is not stranded.
#[derive(Debug)]
pub struct ReservedPoller {
    queue: QueueKey,
    /// The parked poll's waiter. Its poll stops taking other work while the
    /// reservation holds it, and resumes under the same id and queue kind
    /// if it is handed back.
    waiter: WorkflowWaiter,
    reserved_at: Instant,
    backlog: MatchBacklog,
}

impl ReservedPoller {
    // Reservation hands the poll to a different task, outside the poll's
    // RPC scope. The start caller's identity cannot recover its build.
    pub(crate) fn worker_version(&self) -> Option<&tokeira_kernel::WorkerVersionStamp> {
        self.waiter.worker_version.as_ref()
    }

    pub fn worker_identity(&self) -> &WorkerIdentity {
        &self.waiter.worker
    }

    /// Deliver a started task to the reserved poller. `priority` is the
    /// workflow's, which its task carries. Returns `false` if the poll went
    /// away, its client having cancelled it: a reserved poll doesn't time out.
    /// The task, already started for this poll, then waits for its
    /// workflow-task timeout.
    pub fn deliver(
        self,
        task: StartedWorkflowTask,
        priority: Option<&tokeira_kernel::Priority>,
    ) -> bool {
        self.waiter
            .response_tx
            .send(Ok(Some((
                task,
                self.reserved_at,
                rate_priority_key(priority),
                self.backlog,
            ))))
            .is_ok()
    }
}

/// Outcome of a workflow poll.
///
/// `Queued` means a dispatchable task was taken from a ready queue and the
/// caller must drive it to a started state. `Started` means the task was handed
/// over already-started through the synchronous reservation path
/// ([`ReservedPoller`]), so no further start work is needed.
#[derive(Debug)]
pub enum WorkflowPollResult {
    Queued(DispatchableWorkflowTask, WorkflowOfferStamp),
    Started(StartedWorkflowTask),
    Query(QueryTask),
}

/// Local delivery revision and cancellation carried from dequeue to start.
///
/// Keeping the token with the claimant lets retirement stop a start before its
/// handoff. Once invoked, a start completes under the poll's context. Unretained
/// speculative work carries no token and keeps its existing delivery behavior.
#[derive(Clone, Debug)]
pub struct WorkflowOfferStamp {
    pub(crate) entered_at: Instant,
    pub(crate) cancel: Option<tokio_util::sync::CancellationToken>,
    /// Volatile route; absent only for legacy/speculative publication.
    pub(crate) execution_home: Option<ShardId>,
    source: TaskSource,
    scheduled_at: OffsetDateTime,
}

/// The stamp of a task that isn't put back, so the last two fields are never read.
impl From<Instant> for WorkflowOfferStamp {
    fn from(entered_at: Instant) -> Self {
        Self {
            entered_at,
            cancel: None,
            execution_home: None,
            source: TaskSource::Default,
            scheduled_at: OffsetDateTime::UNIX_EPOCH,
        }
    }
}

/// The start of a task that a poll has taken, until it has an answer.
///
/// If the poll's client goes or its time runs out, the poll is dropped where it stands, and
/// this with it. The task then goes to the next poll at once, as in Temporal v1.32.0, whose
/// start call ends with the poll (service/matching/matching_engine.go:783,848-849,3578-3588
/// and service/matching/pri_task_reader.go:116-130 @ v1.32.0).
///
/// The run may have committed the start all the same. Nothing here can tell, and nothing
/// has to: the run starts a task only once, so it refuses the next start, which ends the
/// offer. Only the task's own timeouts bring a started task back.
pub(crate) struct TakenTaskStart<'a, F> {
    broker: &'a InMemoryBroker,
    task: Option<TimestampedWorkflowTask>,
    /// In a box of its own, so that a drop can end it first.
    start: Option<Pin<Box<F>>>,
}

impl<F: Future> Future for TakenTaskStart<'_, F> {
    type Output = F::Output;

    fn poll(mut self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<F::Output> {
        let start = self.start.as_mut().expect("only a drop takes the start");
        let answer = ready!(start.as_mut().poll(context));
        // The poll is still here, so the answer decides what becomes of the offer.
        self.task = None;
        Poll::Ready(answer)
    }
}

impl<F> Drop for TakenTaskStart<'_, F> {
    fn drop(&mut self) {
        // The start ends before the task is given back. Otherwise the next start could
        // reach the lane while somebody still seems to wait for this one.
        self.start = None;
        let Some(entry) = self.task.take() else {
            return;
        };
        let run_key = entry.task.run_key;
        tracing::debug!(
            run_key = %run_key.0,
            "the poll of a workflow task went away before the start's answer; the task waits again"
        );
        let broker = self.broker;
        broker
            .given_up
            .lock()
            .expect("given up tasks lock poisoned")
            .push(entry);
        // A drop can't wait for the broker's lock. The discovery loop hears of this and
        // puts the task back, if nothing else that looks at the offers does so first.
        tokeira_storage::notify_hint!(
            broker.hint_gate.as_ref(),
            broker.capacity_changed,
            notify_one,
            "workflow_offer_capacity",
            ResourceKey::Named {
                domain: "component".into(),
                key: "workflow_discovery".into()
            },
            vec![ResourceKey::Run(run_key)],
            Rediscovery::Pass("DiscoveryPass::run_once".into()),
        );
    }
}

impl PartialEq for WorkflowPollResult {
    fn eq(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::Queued(left, _), Self::Queued(right, _)) => left == right,
            (Self::Started(left), Self::Started(right)) => left == right,
            (Self::Query(left), Self::Query(right)) => {
                // The waiter channel is transport state, not delivery identity.
                // Equality exists for broker tests that compare poll outcomes;
                // matching correctness is determined by the query metadata.
                left.run_key == right.run_key
                    && left.query_type == right.query_type
                    && left.query_args == right.query_args
                    && left.queue == right.queue
                    && left.sticky_preferred == right.sticky_preferred
                    && left.sticky_queue == right.sticky_queue
            }
            _ => false,
        }
    }
}

impl WorkflowPollResult {
    pub fn into_queued(self) -> Option<(DispatchableWorkflowTask, Instant)> {
        match self {
            Self::Queued(task, stamp) => Some((task, stamp.entered_at)),
            Self::Started(_) | Self::Query(_) => None,
        }
    }

    pub fn queued_task(&self) -> Option<&DispatchableWorkflowTask> {
        match self {
            Self::Queued(task, _) => Some(task),
            Self::Started(_) | Self::Query(_) => None,
        }
    }
}

#[derive(Clone, Debug)]
pub(crate) struct TimestampedWorkflowTask {
    managed: bool,
    execution_home: Option<ShardId>,
    pub(crate) task: DispatchableWorkflowTask,
    pub(crate) entered_at: Instant,
    pub(crate) scheduled_at: OffsetDateTime,
    /// Where the task counts for poller scaling. Moving it to a promoted
    /// version's queue doesn't change this.
    pub(crate) source: TaskSource,
}

impl Ready for TimestampedWorkflowTask {
    type Time = OffsetDateTime;

    fn source(&self) -> TaskSource {
        self.source
    }

    fn priority_key(&self) -> i16 {
        delivery_priority_key(self.task.order)
    }

    fn created(&self) -> OffsetDateTime {
        self.scheduled_at
    }
}

#[derive(Clone, Debug)]
pub(crate) struct TimestampedActivityTask {
    execution_home: Option<ShardId>,
    pub(crate) task: DispatchableActivityTask,
    pub(crate) entered_at: Instant,
    token: Option<ActivityOfferToken>,
    /// See [`TimestampedWorkflowTask::source`].
    source: TaskSource,
    /// When the task became due. An offer leaves the broker after a few
    /// seconds and is found again, and `entered_at` starts over each time.
    created_at: Instant,
}

impl Ready for TimestampedActivityTask {
    type Time = Instant;

    fn source(&self) -> TaskSource {
        self.source
    }

    fn priority_key(&self) -> i16 {
        delivery_priority_key(self.task.order)
    }

    fn created(&self) -> Instant {
        self.created_at
    }
}

impl TimestampedActivityTask {
    fn new(
        task: DispatchableActivityTask,
        execution_home: Option<ShardId>,
        token: Option<ActivityOfferToken>,
        created_at: Instant,
    ) -> Self {
        Self {
            execution_home,
            source: activity_source(&task),
            task,
            entered_at: Instant::now(),
            token,
            created_at,
        }
    }
}

fn delivery_priority_key(order: Option<DeliveryOrder>) -> i16 {
    order.map_or(DEFAULT_PRIORITY_KEY as i16, |order| order.priority_key)
}

/// A task counts on the queue it is on only if that is a version's or a legacy
/// build's.
fn source_on(queue: &QueueKey, source: TaskSource) -> TaskSource {
    if queue.deployment.is_none() && queue.build_id.is_none() {
        TaskSource::Default
    } else {
        source
    }
}

/// The source of an activity task. Routing gives a pinned task or one of a
/// legacy build no dispatch revision, and gives the current or ramping
/// version's work the revision that chose the version. A pinned activity whose
/// version doesn't poll the queue is routed as unpinned
/// (service/matching/task_queue_partition_manager.go:2122-2265 @ v1.32.0).
fn activity_source(task: &DispatchableActivityTask) -> TaskSource {
    source_on(
        &task.queue,
        if task.dispatch_revision == 0 {
            TaskSource::Own
        } else {
            TaskSource::Default
        },
    )
}

/// `dispatch_at` as an instant, at most a minute before `now`.
///
/// An instant can't always represent an earlier time, and scaling asks only
/// whether a task waited longer than 200 ms.
fn created_at(now: Instant, now_wall: OffsetDateTime, dispatch_at: OffsetDateTime) -> Instant {
    let waited: Duration = (now_wall - dispatch_at).try_into().unwrap_or_default();
    now.checked_sub(waited.min(Duration::from_secs(60)))
        .unwrap_or(now)
}

/// Legacy local publications lack a routing hint; zero remains a valid home.
struct ActivityAdmissionHint {
    execution_home: Option<ShardId>,
    dispatch_at: OffsetDateTime,
    expires_at: OffsetDateTime,
    bytes: usize,
}

enum ActivityTakeOutcome {
    Ready(crate::runtime::ActivityTaskOffer),
    WaitUntil(Instant),
    Blocked,
    Empty,
}

impl InMemoryBroker {
    /// Share this broker's attachment with its delivery adapter before spawning.
    #[cfg(any(test, feature = "test-support"))]
    pub(crate) fn hint_gate(&self) -> Option<Arc<dyn HintGate>> {
        self.hint_gate.clone()
    }

    /// Install before cloning so each fixture keeps its own gate and task tree.
    #[cfg(feature = "test-support")]
    pub(crate) fn with_hint_gate(
        mut self,
        gate: Option<Arc<dyn HintGate>>,
        tasks: crate::RuntimeShutdownHandle,
    ) -> Self {
        self.hint_gate = gate;
        self.hint_tasks = tasks;
        self
    }

    /// Admit an already selected destination. `retarget` requires a current local
    /// routing/availability decision; a peer's arrival order is insufficient.
    /// Ownership is always obtained from this broker's provider, never the sender.
    #[cfg(test)]
    pub(crate) async fn admit_workflow_offer(
        &self,
        task: DispatchableWorkflowTask,
        source: OfferSource,
        scheduled_at: Option<OffsetDateTime>,
        reservation: Option<&mut OfferReservation>,
        retarget: bool,
    ) -> OfferAdmission {
        self.admit_workflow_offer_at_home(
            task,
            TaskSource::Default,
            source,
            scheduled_at,
            reservation,
            retarget,
            None,
        )
        .await
    }

    /// Keep the disposable route with the retained revision, including fallback.
    /// `task_source` says which queue's statistics the task belongs to while it
    /// waits.
    // Each argument belongs to admission; see `publish_workflow_offer`.
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn admit_workflow_offer_at_home(
        &self,
        task: DispatchableWorkflowTask,
        task_source: TaskSource,
        source: OfferSource,
        scheduled_at: Option<OffsetDateTime>,
        reservation: Option<&mut OfferReservation>,
        retarget: bool,
        execution_home: Option<ShardId>,
    ) -> OfferAdmission {
        if self.queue_homes.is_none() {
            if let Some(reservation) = reservation {
                reservation.release();
            }
            return AdmissionOutcome(Some(source)).record(OfferAdmission::NotHome);
        }
        self.publish_workflow_offer(
            task,
            task_source,
            None,
            scheduled_at,
            reservation,
            Some(source),
            retarget,
            execution_home,
        )
        .await
    }

    /// Serialize generation-specific cleanup with admission; detached page counters
    /// and late results cannot debit a replacement's capacity.
    pub(crate) async fn retire_acquisition(&self, home: &QueueHome, reason: &'static str) {
        let mut inner = self.inner.lock().await;
        let removed = inner.offers.retire_home(home);
        Self::forget_offers(&mut inner, &removed);
        if inner
            .acquisitions
            .remove(&(home.id, home.generation))
            .is_some()
        {
            metrics::counter!(runtime_metrics::WORKFLOW_OFFER_RETIREMENTS_TOTAL, "reason" => reason).increment(1);
        }
        tokeira_storage::notify_hint!(
            self.hint_gate.as_ref(),
            self.capacity_changed,
            notify_one,
            "workflow_offer_capacity",
            ResourceKey::Named {
                domain: "component".into(),
                key: "workflow_discovery".into()
            },
            vec![ResourceKey::Shard(home.id)],
            Rediscovery::Pass("DiscoveryPass::run_once".into()),
        );
    }

    /// Own and join cancellation/deadline watchers independently of discovery.
    /// The runtime's shutdown tracker owns this loop and therefore its child work.
    /// Registration has no periodic retry: a lost wake can retain acquisition
    /// bookkeeping until another wake or shutdown. The discovery pass still
    /// expires offers and rereads durable dispatch rows without these watchers.
    pub(crate) async fn run_retirement(
        self,
        registry: crate::discovery::DiscoveryRegistry,
        cancel: tokio_util::sync::CancellationToken,
    ) {
        let mut watchers = tokio::task::JoinSet::new();
        let mut watching = HashSet::new();
        loop {
            // Register before inspecting acquisitions, so first admission cannot
            // race the cleanup task into sleeping without its cancellation watcher.
            let changed = self.retirement_changed.notified();
            tokio::pin!(changed);
            changed.as_mut().enable();
            let registry_changed = registry.retirement_wake.notified();
            tokio::pin!(registry_changed);
            registry_changed.as_mut().enable();
            let mut homes = self.inner.lock().await.acquisitions.clone();
            for home in registry.acquisitions() {
                homes.insert((home.id, home.generation), home);
            }
            for (scope, home) in homes {
                if watching.insert(scope) {
                    let watcher = async move {
                        let reason = home.retired().await;
                        (home, reason)
                    };
                    #[cfg(feature = "test-support")]
                    let watcher = self.hint_tasks.scope_child(watcher);
                    watchers.spawn(watcher);
                }
            }
            tokio::select! {
                _ = cancel.cancelled() => break,
                _ = changed => {},
                _ = registry_changed => {},
                result = watchers.join_next(), if !watchers.is_empty() => {
                    if let Some(Ok((home, reason))) = result {
                        registry.retire_acquisition(&home);
                        self.retire_acquisition(&home, reason).await;
                        watching.remove(&(home.id, home.generation));
                    }
                }
            }
        }
        watchers.abort_all();
        while watchers.join_next().await.is_some() {}
        let homes = self
            .inner
            .lock()
            .await
            .acquisitions
            .values()
            .cloned()
            .collect::<Vec<_>>();
        for home in homes {
            registry.retire_acquisition(&home);
            self.retire_acquisition(&home, "shutdown").await;
        }
    }
    pub(crate) fn with_discovery(queue_homes: Arc<dyn QueueHomeProvider>) -> Self {
        Self {
            queue_homes: Some(queue_homes),
            ..Self::default()
        }
    }

    /// Read deadlines through `clock`. Set before the broker is cloned: each
    /// clone keeps the clock it was cloned with.
    pub(crate) fn with_clock(mut self, clock: Arc<dyn Clock>) -> Self {
        self.clock = clock;
        self
    }

    fn forget_offers(inner: &mut BrokerState, keys: &[OfferRevision]) {
        if keys.is_empty() {
            return;
        }
        let keys: HashSet<_> = keys.iter().copied().collect();
        for ready in inner
            .general_ready
            .values_mut()
            .chain(inner.sticky_ready.values_mut())
        {
            ready.retain(|entry| {
                !keys.contains(&(
                    (entry.task.run_key, entry.task.logical_seq),
                    entry.entered_at,
                ))
            });
        }
    }

    /// Bring the offers up to date before they are looked at: those whose time is over
    /// end, and those whose poll went away wait again.
    fn expire_locked(&self, inner: &mut BrokerState, now: Instant) {
        let keys = inner.offers.expire(now);
        Self::forget_offers(inner, &keys);
        let given_up = {
            let mut given_up = self.given_up.lock().expect("given up tasks lock poisoned");
            std::mem::take(&mut *given_up)
        };
        let returned: Vec<_> = given_up
            .into_iter()
            .filter_map(|entry| Self::put_back(inner, entry))
            .collect();
        self.wake_polls_for(inner, &returned);
    }

    /// Have a task wait again where it was, and say which queue and run that is. An offer
    /// that has ended or was replaced meanwhile isn't this one's to give out.
    fn put_back(
        inner: &mut BrokerState,
        entry: TimestampedWorkflowTask,
    ) -> Option<(QueueKey, RunKey)> {
        let key = (entry.task.run_key, entry.task.logical_seq);
        if !inner.offers.put_back(key, entry.entered_at) {
            return None;
        }
        let queue = entry.task.queue.clone();
        let order = entry.task.order.expect("broker assigns workflow order");
        let tier = match entry.task.sticky_preferred {
            Some(_) => &mut inner.sticky_ready,
            None => &mut inner.general_ready,
        };
        tier.entry(queue.clone()).or_default().insert(order, entry);
        Some((queue, key.0))
    }

    /// Wake the polls that may take one of the tasks that have come back. When a worker
    /// goes, those can be many, so the polls of a queue are woken once for them all.
    fn wake_polls_for(&self, inner: &BrokerState, returned: &[(QueueKey, RunKey)]) {
        let queues: HashSet<_> = returned.iter().map(|(queue, _)| queue).collect();
        let mut polled = queues.clone();
        for queue in &queues {
            Self::emit_queue_depths(inner, queue);
            polled.extend(inner.normal_alias_wakes.get(*queue).into_iter().flatten());
        }
        #[cfg(feature = "test-support")]
        let polled = {
            let mut polled: Vec<_> = polled.into_iter().collect();
            // As with a publication, only scheduled fixtures show the order.
            if self.hint_tasks.is_scheduled() {
                polled.sort_by(|a, b| compare_queues(a, b));
            }
            polled
        };
        for queue in polled {
            let Some(wake) = inner.wakes.get(queue) else {
                continue;
            };
            tokeira_storage::notify_hint!(
                self.hint_gate.as_ref(),
                wake,
                notify_waiters,
                if queues.contains(queue) {
                    "workflow_poller"
                } else {
                    "workflow_alias_poller"
                },
                ResourceKey::Queue(queue.clone()),
                Self::work_for_polls_of(inner, queue, returned),
                Rediscovery::Pass("DiscoveryPass::run_once".into()),
            );
        }
    }

    /// What a poll of `polled` may find among the tasks that have come back, told as the
    /// publication of each would tell it: the queue where the task lies, and its run.
    #[cfg(any(test, feature = "test-support"))]
    fn work_for_polls_of(
        inner: &BrokerState,
        polled: &QueueKey,
        returned: &[(QueueKey, RunKey)],
    ) -> Vec<ResourceKey> {
        let mut work = Vec::new();
        for (queue, run_key) in returned {
            let aliases = inner.normal_alias_wakes.get(queue);
            if queue == polled || aliases.is_some_and(|aliases| aliases.contains(polled)) {
                let queue = ResourceKey::Queue(queue.clone());
                if !work.contains(&queue) {
                    work.push(queue);
                }
                work.push(ResourceKey::Run(*run_key));
            }
        }
        work
    }

    /// Start a task that a poll has taken. Nothing may be awaited between the take and
    /// this. Only a retained offer can wait again.
    pub(crate) fn start_taken<F: Future>(
        &self,
        task: DispatchableWorkflowTask,
        stamp: &WorkflowOfferStamp,
        start: impl FnOnce(DispatchableWorkflowTask) -> F,
    ) -> TakenTaskStart<'_, F> {
        TakenTaskStart {
            broker: self,
            task: stamp.cancel.is_some().then(|| TimestampedWorkflowTask {
                managed: true,
                execution_home: stamp.execution_home,
                task: task.clone(),
                entered_at: stamp.entered_at,
                scheduled_at: stamp.scheduled_at,
                source: stamp.source,
            }),
            start: Some(Box::pin(start(task))),
        }
    }

    pub(crate) async fn expire_offers(&self, now: Instant) {
        self.expire_locked(&mut *self.inner.lock().await, now);
    }

    pub(crate) async fn reserve_offers(&self, home: &QueueHome, count: usize) -> OfferReservation {
        let mut inner = self.inner.lock().await;
        self.expire_locked(&mut inner, Instant::now());
        if home.valid() {
            inner
                .acquisitions
                .entry((home.id, home.generation))
                .or_insert_with(|| {
                    tokeira_storage::notify_hint!(
                        self.hint_gate.as_ref(),
                        self.retirement_changed,
                        notify_one,
                        "workflow_offer_retirement",
                        ResourceKey::Shard(home.id),
                        vec![ResourceKey::Shard(home.id)],
                        Rediscovery::Pass("DiscoveryPass::run_once".into()),
                    );
                    home.clone()
                });
        }
        inner.offers.reserve(home, count)
    }

    /// Look at the offers while none is added, taken or given back. Discovery compares
    /// them with the polls that wait, under its own lock inside this one.
    pub(crate) async fn with_offers<T>(&self, look: impl FnOnce(&WorkflowOffers) -> T) -> T {
        look(&self.inner.lock().await.offers)
    }

    #[cfg(test)]
    pub(crate) async fn knows_offer(&self, key: OfferKey) -> bool {
        let mut inner = self.inner.lock().await;
        self.expire_locked(&mut inner, Instant::now());
        inner.enqueued.contains(&key) || inner.offers.contains(key)
    }

    /// Keep discovery from admitting `key` to `queue` again after the owner
    /// refused its start there for an obsolete build. Call before finishing
    /// the offer, whose capacity notice can start a discovery pass.
    pub(crate) async fn refuse_offer(&self, key: OfferKey, queue: QueueKey) {
        self.inner.lock().await.refused.insert(key, queue);
    }

    /// Whether [`Self::refuse_offer`] keeps `key` from `queue`.
    pub(crate) async fn refuses_offer(&self, key: OfferKey, queue: &QueueKey) -> bool {
        self.inner.lock().await.refused.contains(key, queue)
    }

    pub(crate) async fn finish_offer(&self, key: OfferKey, entered_at: Instant) {
        if self.inner.lock().await.offers.finish(key, entered_at) {
            tokeira_storage::notify_hint!(
                self.hint_gate.as_ref(),
                self.capacity_changed,
                notify_one,
                "workflow_offer_capacity",
                ResourceKey::Named {
                    domain: "component".into(),
                    key: "workflow_discovery".into()
                },
                vec![ResourceKey::Run(key.0)],
                Rediscovery::Pass("DiscoveryPass::run_once".into()),
            );
        }
    }

    pub(crate) async fn offer_capacity_changed(&self) {
        self.capacity_changed.notified().await;
    }

    pub(crate) async fn retire_offers(&self, home: &QueueHome, queue: &QueueKey) {
        let mut inner = self.inner.lock().await;
        let removed = if !home.valid() {
            inner.offers.retire_home(home)
        } else {
            inner.offers.retire_ready_queue(home, queue)
        };
        Self::forget_offers(&mut inner, &removed);
        tokeira_storage::notify_hint!(
            self.hint_gate.as_ref(),
            self.capacity_changed,
            notify_one,
            "workflow_offer_capacity",
            ResourceKey::Named {
                domain: "component".into(),
                key: "workflow_discovery".into()
            },
            vec![
                ResourceKey::Shard(home.id),
                ResourceKey::Queue(queue.clone())
            ],
            Rediscovery::Pass("DiscoveryPass::run_once".into()),
        );
    }

    #[cfg(test)]
    pub(crate) async fn publish_discovered(
        &self,
        task: DispatchableWorkflowTask,
        scheduled_at: OffsetDateTime,
        reservation: &mut OfferReservation,
    ) -> OfferAdmission {
        self.publish_discovered_at_home(task, TaskSource::Default, scheduled_at, reservation, None)
            .await
    }

    /// Retain the row-derived route alongside its immutable scheduling time.
    pub(crate) async fn publish_discovered_at_home(
        &self,
        task: DispatchableWorkflowTask,
        task_source: TaskSource,
        scheduled_at: OffsetDateTime,
        reservation: &mut OfferReservation,
        execution_home: Option<ShardId>,
    ) -> OfferAdmission {
        self.admit_workflow_offer_at_home(
            task,
            task_source,
            OfferSource::Discovered,
            Some(scheduled_at),
            Some(reservation),
            true,
            execution_home,
        )
        .await
    }

    pub(crate) async fn publish_speculative_workflow_task(
        &self,
        task: DispatchableWorkflowTask,
        task_source: TaskSource,
        metrics: Option<&DeliveryMetrics>,
    ) {
        self.publish_workflow_offer(task, task_source, metrics, None, None, None, true, None)
            .await;
    }

    /// Share the process-local worker-compute observation sink with broker clones.
    ///
    /// Publications use only the sink's non-blocking method. Replacing or stopping
    /// the controller therefore cannot alter broker ordering or success.
    pub fn set_demand_observation_sink(&self, sink: Arc<dyn DemandObservationSink>) {
        self.policy.set_observation_sink(sink);
    }

    /// Share the process-local periodic queue-metrics recorder with broker clones.
    pub fn set_worker_compute_queue_metrics(&self, metrics: WorkerComputeQueueMetrics) {
        self.policy.set_queue_metrics(metrics);
    }

    /// Share the runtime's live task-queue configuration store with this broker.
    ///
    /// Existing clones observe the replacement because construction-time
    /// wiring updates the shared policy handle, not one broker facade.
    pub fn set_task_queue_config_store(&self, store: Arc<dyn TaskQueueConfigStore>) {
        self.policy.set_config_store(store);
    }

    /// Share the server's typed delivery-mode provider with this broker.
    ///
    /// Existing clones observe the replacement through the shared policy
    /// handle; the provider remains disposable delivery policy rather than
    /// authoritative workflow state.
    pub fn set_delivery_mode_provider(&self, provider: Arc<dyn DeliveryModeProvider>) {
        self.policy.set_mode_provider(provider);
    }

    fn emit_queue_depths(inner: &BrokerState, queue: &QueueKey) {
        let sticky = inner
            .sticky_ready
            .get(queue)
            .map(|entries| entries.len())
            .unwrap_or(0);
        let general = inner
            .general_ready
            .get(queue)
            .map(|entries| entries.len())
            .unwrap_or(0);
        runtime_metrics::set_queue_depth(queue, "sticky", sticky);
        runtime_metrics::set_queue_depth(queue, "general", general);
    }

    /// The scaling decision for a poll on `queue` that got a task, from the
    /// polled version's part of the queue's statistics
    /// (service/matching/physical_task_queue_manager.go:880-942 and
    /// service/matching/task_queue_partition_manager.go:864-886 @ v1.32.0).
    /// `versions` says how the default queue is divided. It runs only for a
    /// poll that needs it, outside the lock, because it walks the
    /// namespace's deployments.
    ///
    /// The counts come from the ready offers that this node holds, not from
    /// the durable backlog. A version that gets a share gets the oldest age
    /// too, so a smaller count changes nothing for it. It can matter for a
    /// remainder: the default queue's while a version ramps, and a legacy
    /// build's.
    pub(crate) async fn poller_scaling_decision(
        &self,
        queue: &QueueKey,
        matched: &PollMatch,
        poll_started: Instant,
        recent_pollers: usize,
        sticky: bool,
        versions: impl FnOnce() -> Versions,
    ) -> Option<i32> {
        if let Some(decision) = poller_scaling::decide_by_wait(matched.waited(poll_started)) {
            return Some(decision);
        }
        let (polled, rates) = {
            let mut inner = self.inner.lock().await;
            let now = Instant::now();
            if sticky {
                let key = sticky_key(queue);
                let rates = inner
                    .sticky_scaling
                    .admit_decision(&key, &key, now, recent_pollers);
                (PolledVersion::Default, rates)
            } else {
                let rates =
                    inner
                        .scaling
                        .admit_decision(&default_queue(queue), queue, now, recent_pollers);
                (PolledVersion::of(queue), rates)
            }
        };
        poller_scaling::decide_by_share(matched, rates?, &versions(), &polled)
    }

    /// The poll on `queue` that began at `began` received `response` from the
    /// start that reserved it. A handed-off task is a sync match: matching
    /// counts it as added and dispatched on the polled queue, and the
    /// reservation's match ends the poll's wait. A task handed to a poll that
    /// has gone is counted by neither.
    async fn handed_off(
        &self,
        queue: &QueueKey,
        began: Instant,
        response: std::result::Result<HandOff, oneshot::error::RecvError>,
    ) -> Result<Option<WorkflowPollResult>> {
        let Ok(handed) = response else {
            return Ok(None);
        };
        let Some((task, matched_at, priority_key, backlog)) = handed? else {
            return Ok(None);
        };
        {
            let mut inner = self.inner.lock().await;
            let now = Instant::now();
            let scaling = inner.scaling.queue(queue, now);
            scaling.added(priority_key, now);
            scaling.dispatched(priority_key, now);
        }
        poller_scaling::record_poll_match(began, matched_at, || backlog);
        Ok(Some(WorkflowPollResult::Started(task)))
    }

    /// Whether `queue` holds runnable workflow work in this broker, in its
    /// sticky or general tier.
    pub async fn has_runnable_backlog(&self, queue: &QueueKey) -> bool {
        let inner = self.inner.lock().await;
        inner
            .sticky_ready
            .get(queue)
            .is_some_and(|ready| !ready.is_empty())
            || inner
                .general_ready
                .get(queue)
                .is_some_and(|ready| !ready.is_empty())
    }

    /// Snapshot non-sticky workflow backlog for `DescribeTaskQueue`.
    /// Sticky work is intentionally excluded by the public field contract
    /// (`proto/upstream/temporal/api/taskqueue/v1/message.proto:101-115`).
    pub async fn backlog_stats(&self, queue: &QueueKey) -> BrokerBacklogStats {
        aggregate_priority_stats(&self.backlog_stats_by_priority(queue).await)
    }

    /// Snapshot volatile workflow backlog by priority, excluding retained durable offers.
    pub async fn backlog_stats_by_priority(&self, queue: &QueueKey) -> PriorityBacklogStats {
        let mut inner = self.inner.lock().await;
        let mut stats = inner.scaling.snapshot(queue, Instant::now());
        let Some(ready) = inner.general_ready.get(queue) else {
            return stats;
        };
        for task in ready.iter().filter(|entry| {
            !inner
                .offers
                .contains((entry.task.run_key, entry.task.logical_seq))
        }) {
            add_priority_stat(
                &mut stats,
                task.task
                    .order
                    .map_or(3, |order| i32::from(order.priority_key)),
                workflow_age(task.scheduled_at, self.clock.now()),
            );
        }
        stats
    }

    /// Snapshot volatile ready backlog for every exact-version workflow queue.
    pub async fn versioned_backlog_counts(&self) -> BTreeMap<WorkerComputeQueueKey, u64> {
        let inner = self.inner.lock().await;
        inner
            .general_ready
            .iter()
            .filter_map(|(queue, ready)| {
                queue_metrics_key(queue, WorkerComputeTaskType::Workflow).map(|key| {
                    (
                        key,
                        u64::try_from(
                            ready
                                .iter()
                                .filter(|entry| {
                                    !inner
                                        .offers
                                        .contains((entry.task.run_key, entry.task.logical_seq))
                                })
                                .count(),
                        )
                        .unwrap_or(u64::MAX),
                    )
                })
            })
            .collect()
    }

    /// Snapshot a directly addressed sticky workflow backlog by priority band.
    ///
    /// Normal queue statistics deliberately exclude sticky work, but Temporal's
    /// internal partition description can address a sticky queue by name. Keeping
    /// this observation separate prevents that conformance/admin read from changing
    /// the public normal-queue scaling statistic.
    pub async fn sticky_backlog_stats_by_priority(&self, queue: &QueueKey) -> PriorityBacklogStats {
        let mut inner = self.inner.lock().await;
        let mut stats = inner
            .sticky_scaling
            .snapshot(&sticky_key(queue), Instant::now());
        let Some(ready) = inner.sticky_ready.get(queue) else {
            return stats;
        };
        for task in ready.iter().filter(|entry| {
            !inner
                .offers
                .contains((entry.task.run_key, entry.task.logical_seq))
        }) {
            add_priority_stat(
                &mut stats,
                task.task
                    .order
                    .map_or(3, |order| i32::from(order.priority_key)),
                workflow_age(task.scheduled_at, self.clock.now()),
            );
        }
        stats
    }

    /// Every normal task that waits on `queue`'s task queue, under any version,
    /// if the registry's listing `sequence` changes the queue's `routing`. The
    /// caller settles each with [`Self::settle_waiting_task`].
    pub(crate) async fn waiting_under_old_routing(
        &self,
        queue: &QueueKey,
        sequence: u64,
        routing: impl FnOnce() -> StoredRoutingConfig,
    ) -> Vec<TimestampedWorkflowTask> {
        let unversioned = default_queue(queue);
        let mut inner = self.inner.lock().await;
        if !inner
            .waiting_routes
            .supersede(&unversioned, sequence, routing)
        {
            return Vec::new();
        }
        inner
            .general_ready
            .of_every_version(queue)
            .cloned()
            .collect()
    }

    /// The task queues of a namespace that a change of its routing concerns here:
    /// those where tasks wait, and those that versioned workers have polled.
    pub(crate) async fn routed_task_queues(
        &self,
        namespace_id: NamespaceId,
    ) -> BTreeSet<TaskQueueName> {
        let inner = self.inner.lock().await;
        inner
            .general_ready
            .names_in(namespace_id)
            .chain(inner.waiting_routes.names_in(namespace_id))
            .cloned()
            .collect()
    }

    /// The normal task `key` as it waits on `queue`, if its sender may have routed
    /// it before the queue's routing changed. The change has already looked at the
    /// tasks that waited then, so the caller settles this one with
    /// [`Self::settle_waiting_task`].
    pub(crate) async fn late_arrival(
        &self,
        queue: &QueueKey,
        key: OfferKey,
    ) -> Option<TimestampedWorkflowTask> {
        let inner = self.inner.lock().await;
        if !inner.waiting_routes.arrives_late(&default_queue(queue)) {
            return None;
        }
        inner
            .general_ready
            .get(queue)?
            .iter()
            .find(|entry| (entry.task.run_key, entry.task.logical_seq) == key)
            .cloned()
    }

    /// Have one waiting task wait on `to`, the version of its task queue that the
    /// listing `sequence` gives it, and wake the polls that wait there. Its place
    /// in the delivery order, its age and its deduplication identity stay: this
    /// corrects a disposable coordinate and publishes nothing. `task_source` says
    /// whose statistics the task belongs to there. A task that a poll has taken
    /// meanwhile is left alone.
    ///
    /// `false` once a later listing decides. Its own caller has listed this task
    /// and all the others, under this lock, so this caller has nothing left to do.
    pub(crate) async fn settle_waiting_task(
        &self,
        waiting: &TimestampedWorkflowTask,
        to: QueueKey,
        task_source: TaskSource,
        sequence: u64,
    ) -> bool {
        let from = &waiting.task.queue;
        let key = (waiting.task.run_key, waiting.task.logical_seq);
        let mut inner = self.inner.lock().await;
        if !inner.waiting_routes.decides(&default_queue(from), sequence) {
            return false;
        }
        if to == *from {
            return true;
        }
        let Some(mut entry) = inner.general_ready.get_mut(from).and_then(|ready| {
            ready.remove_where(|entry| {
                (entry.task.run_key, entry.task.logical_seq) == key
                    && entry.entered_at == waiting.entered_at
            })
        }) else {
            return true;
        };
        // Speculative work has no retained offer to keep in step.
        let moved = !entry.managed || inner.offers.reroute(key, entry.entered_at, &to);
        if moved {
            entry.task.queue = to.clone();
            entry.source = source_on(&to, task_source);
        }
        let order = entry.task.order.expect("broker assigns workflow order");
        inner
            .general_ready
            .entry(entry.task.queue.clone())
            .or_default()
            .insert(order, entry);
        if !moved {
            return true;
        }
        Self::emit_queue_depths(&inner, from);
        Self::emit_queue_depths(&inner, &to);
        let wake = inner.wakes.entry(to.clone()).or_default().clone();
        drop(inner);
        tokeira_storage::notify_hint!(
            self.hint_gate.as_ref(),
            wake,
            notify_waiters,
            "workflow_poller",
            ResourceKey::Queue(to.clone()),
            vec![ResourceKey::Queue(to.clone()), ResourceKey::Run(key.0)],
            Rediscovery::Pass("DiscoveryPass::run_once".into()),
        );
        true
    }

    /// Take a specific run's task out of the general tier by run key, if present.
    ///
    /// Used to pull a task for direct/eager dispatch to a run the caller is
    /// already handling, rather than letting it flow through the normal poll
    /// path. Only the general tier is searched — sticky tasks are owned by their
    /// preferred worker and must not be claimed out from under it here.
    pub async fn try_claim_workflow_task(
        &self,
        queue: &QueueKey,
        run_key: RunKey,
    ) -> Option<(DispatchableWorkflowTask, Instant)> {
        self.try_claim_workflow_task_for_worker(queue, run_key, None)
            .await
    }

    /// Take a specific run's task for direct/eager dispatch, allowing a sticky
    /// claim only when the caller is the sticky owner.
    ///
    /// Eager WFT return is allowed to bypass a normal poll only when it can
    /// prove the returned task belongs to the completing worker. That keeps
    /// sticky cache ownership intact while still letting non-sticky tasks take
    /// the existing direct-claim path.
    pub async fn try_claim_workflow_task_for_worker(
        &self,
        queue: &QueueKey,
        run_key: RunKey,
        worker: Option<&WorkerIdentity>,
    ) -> Option<(DispatchableWorkflowTask, Instant)> {
        self.try_claim_workflow_task_for_worker_with_normal(queue, None, run_key, worker)
            .await
    }

    /// Take a specific run's task from its sticky queue or normal fallback.
    ///
    /// The publisher may move a sticky offer to `normal_queue` when no sticky
    /// long poll is present. Inline WFT return still belongs to the completing
    /// worker, so its direct claimant must see the same alias pair as an
    /// ordinary sticky poll.
    pub async fn try_claim_workflow_task_for_worker_with_normal(
        &self,
        queue: &QueueKey,
        normal_queue: Option<&QueueKey>,
        run_key: RunKey,
        worker: Option<&WorkerIdentity>,
    ) -> Option<(DispatchableWorkflowTask, Instant)> {
        let mut inner = self.inner.lock().await;
        if self.queue_homes.is_some() {
            self.expire_locked(&mut inner, Instant::now());
        }
        let owns_poll = self
            .queue_homes
            .as_ref()
            .is_none_or(|homes| homes.local_home(queue).is_some_and(|home| home.valid()));
        if worker.is_some_and(|worker| inner.denies(queue, worker)) {
            return None;
        }

        let matched = inner.sticky_ready.get_mut(queue).and_then(|sticky| {
            sticky.remove_where(|task| {
                (!task.managed || owns_poll)
                    && task.task.run_key == run_key
                    && worker.is_some()
                    && task.task.sticky_preferred.as_ref() == worker
            })
        });

        let matched = matched.or_else(|| {
            let ready = inner.general_ready.get_mut(normal_queue.unwrap_or(queue))?;
            ready.remove_where(|task| (!task.managed || owns_poll) && task.task.run_key == run_key)
        });

        if let Some(removed) = matched {
            let cancellation = inner.offers.take(
                (removed.task.run_key, removed.task.logical_seq),
                removed.entered_at,
                Instant::now(),
            );
            if removed.managed && cancellation.is_none() {
                return None;
            }
            let metric_key = removed
                .task
                .sticky_preferred
                .is_none()
                .then(|| {
                    demand_observation(&removed.task.queue, WorkerComputeTaskType::Workflow, false)
                })
                .flatten()
                .map(|observation| observation.queue_key());
            inner
                .enqueued
                .remove(&(removed.task.run_key, removed.task.logical_seq));
            let now = Instant::now();
            inner
                .scaling_for(
                    removed.task.sticky_preferred.is_some(),
                    &removed.task.queue,
                    now,
                )
                .dispatched(priority_key_of(&removed.task), now);
            inner.last_take_at.insert(queue.clone(), now);
            if let Some(normal_queue) = normal_queue {
                inner.last_take_at.insert(normal_queue.clone(), now);
            }
            Self::emit_queue_depths(&inner, &removed.task.queue);
            drop(inner);
            if let Some(metric_key) = metric_key {
                self.policy.queue_metrics().record_dispatch(metric_key);
            }
            return Some((removed.task, removed.entered_at));
        }

        Self::emit_queue_depths(&inner, queue);
        None
    }

    #[cfg(test)]
    pub(crate) async fn first_query_id(&self, queue: &QueueKey) -> Option<u64> {
        self.inner
            .lock()
            .await
            .query_ready
            .lock()
            .unwrap()
            .queues
            .get(queue)?
            .keys()
            .next()
            .copied()
    }

    /// Number of offers still claimable in this fixture, across all queues.
    #[cfg(any(test, feature = "test-support"))]
    pub async fn waiting_query_count(&self) -> usize {
        let offers = self.inner.lock().await.query_ready.clone();
        offers
            .lock()
            .expect("query offers poisoned")
            .queues
            .values()
            .map(BTreeMap::len)
            .sum()
    }

    /// Publish a query task without deduplication or backlog participation.
    pub async fn publish_query_task(&self, task: QueryTask) -> QueryOffer {
        self.offer_query(task, None, false, None)
            .await
            .expect("normal fallback is allowed")
    }

    /// A worker that already took the offer has the entire reply budget.
    /// Take both locks in claim order so neither a new poll nor a claim
    /// can slip between the observation and withdrawal.
    pub(crate) async fn withdraw_unpolled_query(&self, offer: &QueryOffer) -> bool {
        let inner = self.inner.lock().await;
        if inner
            .query_poll_starts
            .get(&offer.polls)
            .is_some_and(|start| start.elapsed() <= QUERY_POLLER_WINDOW)
        {
            return false;
        }
        // Matching gives an already waiting worker the task before checking
        // the deadline (service/matching/matcher_data.go:281-293,
        // service/matching/pri_matcher.go:465-477 @ v1.32.0). A wake leaves
        // the waiter registered until the take under this same broker lock.
        // Its poll start can be old even on the first check of a new route.
        offer
            .withdraw_if(|task| !Self::query_worker_waiting(&inner, task))
            .is_some()
    }

    fn query_worker_waiting(inner: &BrokerState, task: &QueryTask) -> bool {
        if let Some(worker) = &task.sticky_preferred {
            let mut queue = task.queue.clone();
            if let Some(name) = &task.sticky_queue {
                queue.task_queue.clone_from(name);
            }
            return !inner.denies(&queue, worker)
                && Self::sticky_worker_waiting(inner, &queue, worker);
        }
        inner
            .workflow_waiters
            .get(&task.queue)
            .is_some_and(|waiters| {
                waiters.iter().any(|waiter| {
                    !waiter.sticky
                        && !waiter.response_tx.is_closed()
                        && !inner.denies(&task.queue, &waiter.worker)
                })
            })
    }

    pub(crate) async fn offer_query(
        &self,
        mut task: QueryTask,
        route: Option<Arc<RoutingSnapshot>>,
        sticky_only: bool,
        hold: Option<&crate::NexusQueueHold>,
    ) -> Option<QueryOffer> {
        let queue = task.queue.clone();
        let sticky_queue = task
            .sticky_queue
            .as_ref()
            .map(|sticky_queue| QueueKey {
                task_queue: sticky_queue.clone(),
                ..queue.clone()
            })
            .or_else(|| task.sticky_preferred.as_ref().map(|_| queue.clone()));
        let mut inner = self.inner.lock().await;
        if let (Some(sticky_queue), Some(worker)) =
            (sticky_queue.as_ref(), task.sticky_preferred.as_ref())
            && !Self::sticky_worker_available(&inner, sticky_queue, worker)
        {
            // Only the caller can find the normal queue's home, which
            // may be another node (service/matching/matching_engine.go:1124-1135 @ v1.32.0).
            if sticky_only {
                return None;
            }
            task.sticky_preferred = None;
            task.sticky_queue = None;
        }
        let wake_sticky = task.sticky_preferred.is_some();
        // Each sticky or normal attempt is an admission on its destination
        // (service/matching/physical_task_queue_manager.go:607-614 @ v1.32.0).
        let target = match (&sticky_queue, wake_sticky) {
            (Some(sticky), true) => sticky,
            _ => &queue,
        };
        let now = Instant::now();
        inner
            .scaling_for(wake_sticky, target, now)
            .added(rate_key_or_default(task.priority_key), now);
        let offers = inner.query_ready.clone();
        let id = {
            let mut ready = offers.lock().expect("query offers poisoned");
            let id = ready.next;
            ready.next += 1;
            if let Some(route) = route {
                ready.routes.insert(id, route);
            }
            if let Some(hold) = hold {
                ready.holds.insert(id, hold.clone());
            }
            ready
                .queues
                .entry(queue.clone())
                .or_default()
                .insert(id, task);
            id
        };
        // The map uses the versioned normal key. A sticky worker may
        // already be asleep on its SDK-generated name.
        let normal_wake = inner.wakes.entry(queue.clone()).or_default().clone();
        let sticky_wake = wake_sticky
            .then_some(())
            .and(sticky_queue.as_ref())
            .cloned()
            .filter(|sticky| sticky != &queue)
            .map(|sticky| inner.wakes.entry(sticky).or_default().clone());
        drop(inner);
        normal_wake.notify_waiters();
        if let Some(wake) = sticky_wake {
            wake.notify_waiters();
        }
        Some(QueryOffer {
            offers,
            polls: QueryPollQueue::of(target, wake_sticky),
            queue,
            id,
        })
    }

    /// Replace only the listing under the claim lock. A poll that found
    /// the old listing invalid may already be asleep, so wake the target
    /// after making the offer claimable again.
    pub(crate) async fn refresh_query(
        &self,
        offer: &QueryOffer,
        listing: Arc<RoutingSnapshot>,
    ) -> bool {
        let inner = self.inner.lock().await;
        let mut ready = offer.offers.lock().expect("query offers poisoned");
        let Some(previous) = ready.routes.get_mut(&offer.id) else {
            return false;
        };
        let wake = previous.invalidated();
        *previous = listing;
        if wake {
            let task = &ready.queues[&offer.queue][&offer.id];
            let mut target = offer.queue.clone();
            if let Some(cache) = &task.sticky_queue {
                target.task_queue = cache.clone();
            }
            drop(ready);
            if let Some(wake) = inner.wakes.get(&target) {
                wake.notify_waiters();
            }
        }
        true
    }

    /// Long-poll for a read-only query task on `queue`.
    ///
    /// Sticky-matched queries are preferred. Queries with a
    /// non-matching sticky worker stay queued for the matching
    /// worker rather than being taken by any poller.
    pub async fn poll_query_task(
        &self,
        queue: &QueueKey,
        worker: &WorkerIdentity,
        wait_for: Duration,
    ) -> Option<QueryTask> {
        self.inner.lock().await.start_query_poll(queue, false);
        if let Some(task) = self.try_take_query(queue, worker).await {
            return Some(task);
        }

        self.increment_query_waiter(queue).await;
        let wake = self.queue_wake(queue).await;
        let deadline = Instant::now() + wait_for;

        let result = loop {
            // Enable before the re-check so a publish racing it still wakes us.
            let notified = wake.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();

            if let Some(task) = self.try_take_query(queue, worker).await {
                break Some(task);
            }
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                break None;
            }
            crate::scheduled_select::scheduled_select! { self.hint_tasks.is_scheduled();
                _ = notified.as_mut() => {}
                _ = tokio::time::sleep(remaining) => {}
            }
        };

        self.decrement_query_waiter(queue).await;
        result
    }

    /// Long-poll for the next workflow activation on `queue`.
    ///
    /// This is the Temporal-compatible poll path: a worker polling
    /// `PollWorkflowTaskQueue` can receive either a history-advancing workflow
    /// task or a legacy direct query task. Workflow tasks still win when both
    /// are ready so state-changing progress is not delayed by read-only work.
    pub async fn poll_workflow_activation(
        &self,
        queue: &QueueKey,
        normal_queue: Option<&QueueKey>,
        worker: &WorkerIdentity,
        wait_for: Duration,
    ) -> Result<Option<WorkflowPollResult>> {
        self.poll_workflow_activation_with_kind(
            queue,
            normal_queue,
            normal_queue.is_some(),
            worker,
            wait_for,
        )
        .await
    }

    /// Preserve the poll's queue kind for scaling even when a sticky
    /// caller omits its normal queue name or takes normal work.
    pub(crate) async fn poll_workflow_activation_with_kind(
        &self,
        queue: &QueueKey,
        normal_queue: Option<&QueueKey>,
        sticky: bool,
        worker: &WorkerIdentity,
        wait_for: Duration,
    ) -> Result<Option<WorkflowPollResult>> {
        self.poll_workflow_activation_until_moved(
            queue,
            normal_queue,
            sticky,
            worker,
            wait_for,
            std::future::pending(),
        )
        .await
    }

    /// [`Self::poll_workflow_activation_with_kind`] for a node that can lose the
    /// queue: `moved` ends the wait early, as `wait_for` does, once another node has
    /// taken the queue over.
    pub(crate) async fn poll_workflow_activation_until_moved(
        &self,
        queue: &QueueKey,
        normal_queue: Option<&QueueKey>,
        sticky: bool,
        worker: &WorkerIdentity,
        wait_for: Duration,
        moved: impl std::future::Future<Output = ()> + Send,
    ) -> Result<Option<WorkflowPollResult>> {
        self.poll_workflow_inner(queue, normal_queue, sticky, worker, wait_for, moved, true)
            .await
    }

    /// Shared workflow-task long-poll loop (see the module's per-queue wake
    /// pattern). Holds until a task for `queue` is available, `wait_for`
    /// elapses or `moved` resolves, except while a start holds the poll's
    /// reservation: a reserved poll waits for its start's task, or for the
    /// reservation to come back, past both (`reserved-poll-handoff`). A wake on this queue is a
    /// hint to re-derive readiness, never a reason to return empty early. `include_query` mirrors the Temporal
    /// contract that `PollWorkflowTaskQueue` also satisfies a ready direct query
    /// (`service/matching/matching_engine.go:1116 @ v1.32.0`); the workflow-only
    /// internal path passes `false`.
    async fn poll_workflow_inner(
        &self,
        queue: &QueueKey,
        normal_queue: Option<&QueueKey>,
        sticky: bool,
        worker: &WorkerIdentity,
        wait_for: Duration,
        moved: impl std::future::Future<Output = ()> + Send,
        include_query: bool,
    ) -> Result<Option<WorkflowPollResult>> {
        tokio::pin!(moved);
        let mut queue_moved = false;
        // This try of the poll began here: its scaling decision times a retry's
        // wait from it (`poller_scaling::record_poll_match`).
        let began = Instant::now();
        {
            let mut inner = self.inner.lock().await;
            if inner.denies(queue, worker) {
                return Ok(None);
            }
            inner.observe_poller(queue, worker);
            inner.start_query_poll(queue, sticky);
        }
        if let Some(task) = self
            .try_take(queue, normal_queue, sticky, worker, None, began)
            .await?
        {
            return Ok(Some(WorkflowPollResult::Queued(task.0, task.1)));
        }
        if include_query
            && let Some(task) = self
                .try_take_query_as(queue, normal_queue, sticky, worker, None, began)
                .await
        {
            let _ = self.record_workflow_poller(queue, worker).await;
            return Ok(Some(WorkflowPollResult::Query(task)));
        }

        // The waiter is the sync-match target of a start's reservation (via
        // `parked.hand_off`). The poll deregisters it as it takes work or exits,
        // under the lock that checks it is still parked; a reservation removes
        // it instead, and the poll then waits on `parked.hand_off`.
        let deadline = Instant::now() + wait_for;
        let mut parked = self
            .insert_workflow_waiter(queue, normal_queue, sticky, worker.clone())
            .await;
        let waiter_id = parked.waiter_id;
        let wake = self.queue_wake(queue).await;

        let result = loop {
            // Enable before the re-check so a publish racing it still wakes us.
            let notified = wake.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();

            // A start reserved this poll (`try_reserve_poller`): it has started the
            // run's first workflow task for this poll's identity and delivers it on
            // `parked.hand_off`, or hands the reservation back. Taking other work, or
            // leaving at the deadline, would strand that task until its timeout, so
            // wait only for the hand-off, as a matched v1.32.0 poller waits for its
            // one task (`service/matching/pri_matcher.go:601-645 @ v1.32.0`).
            if !self.holds_waiter(queue, waiter_id).await {
                crate::scheduled_select::scheduled_select! { self.hint_tasks.is_scheduled();
                    response = &mut parked.hand_off => {
                        break self.handed_off(queue, began, response).await;
                    }
                    // A returned reservation re-parks the waiter and wakes the queue.
                    _ = notified.as_mut() => continue,
                }
            }
            // Every way out below leaves only while the waiter is still parked, in the
            // same critical section, so it can't race a reservation: if a start took
            // the waiter meanwhile, the next turn waits for its hand-off.
            if self.is_denied(queue, worker).await {
                if self
                    .remove_workflow_waiter(queue, normal_queue, waiter_id)
                    .await
                {
                    break Ok(None);
                }
                continue;
            }
            if let Some(task) = self
                .try_take(queue, normal_queue, sticky, worker, Some(waiter_id), began)
                .await?
            {
                break Ok(Some(WorkflowPollResult::Queued(task.0, task.1)));
            }
            if include_query
                && let Some(task) = self
                    .try_take_query_as(queue, normal_queue, sticky, worker, Some(waiter_id), began)
                    .await
            {
                break Ok(Some(WorkflowPollResult::Query(task)));
            }

            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() || queue_moved {
                if self
                    .remove_workflow_waiter(queue, normal_queue, waiter_id)
                    .await
                {
                    break Ok(None);
                }
                continue;
            }
            crate::scheduled_select::scheduled_select! { self.hint_tasks.is_scheduled();
                response = &mut parked.hand_off => {
                    break self.handed_off(queue, began, response).await;
                }
                _ = notified.as_mut() => {}
                // Leave on the next turn, where a start can't reserve the poll meanwhile.
                _ = moved.as_mut() => queue_moved = true,
                _ = tokio::time::sleep(remaining) => {}
            }
        };

        // A take has recorded the poll already. If it waited here, a poll that is dropped
        // meanwhile would take its task along.
        if matches!(result, Ok(Some(WorkflowPollResult::Queued(..)))) {
            return result;
        }
        // Reaching this point is a normal completion or timeout. Client
        // cancellation drops the future before here, so it deliberately does
        // not refresh the admission observation
        // (`ctx.Err() != context.Canceled`,
        // task_queue_partition_manager.go:849-853 @ v1.32.0).
        let _ = self.record_workflow_poller(queue, worker).await;
        result
    }

    /// Publish a task that counts on the default queue.
    #[cfg(test)]
    pub(crate) async fn publish_workflow_task(
        &self,
        task: DispatchableWorkflowTask,
        metrics: Option<&DeliveryMetrics>,
    ) {
        self.publish_workflow_task_at_home(task, TaskSource::Default, metrics, None)
            .await;
    }

    /// Enqueue a workflow task for delivery.
    ///
    /// Duplicate publications (same `run_key` + `logical_seq`) are silently
    /// suppressed. Sticky-preferred tasks are placed in the sticky tier; all
    /// others go to general. `task_source` says whose statistics the task
    /// belongs to on its normal queue.
    ///
    /// The execution-home hint reaches the poll without a run read. The owner
    /// still validates it against authoritative execution identity.
    pub async fn publish_workflow_task_at_home(
        &self,
        mut task: DispatchableWorkflowTask,
        task_source: TaskSource,
        metrics: Option<&DeliveryMetrics>,
        execution_home: Option<ShardId>,
    ) {
        // Legacy in-process callers have no routing envelope. They may observe
        // availability only at the sticky home; runtime publication uses the
        // shared delivery procedure and calls admission with a selected target.
        if task.sticky_preferred.is_some() {
            if self
                .queue_homes
                .as_ref()
                .is_some_and(|homes| homes.local_home(&task.queue).is_none())
            {
                return;
            }
            if !Self::sticky_poller_available(&*self.inner.lock().await, &task)
                && let Some(normal) = task.normal_queue.take()
            {
                task.queue = normal;
                task.sticky_preferred = None;
            }
        }
        self.publish_workflow_offer(
            task,
            task_source,
            metrics,
            None,
            None,
            Some(OfferSource::Local),
            true,
            execution_home,
        )
        .await;
    }

    pub(crate) async fn sticky_available(&self, queue: &QueueKey, worker: &WorkerIdentity) -> bool {
        Self::sticky_worker_available(&*self.inner.lock().await, queue, worker)
    }

    // Each argument belongs to admission; the home stays outside the serialized task.
    #[allow(clippy::too_many_arguments)]
    async fn publish_workflow_offer(
        &self,
        mut task: DispatchableWorkflowTask,
        task_source: TaskSource,
        metrics: Option<&DeliveryMetrics>,
        scheduled_at: Option<OffsetDateTime>,
        reservation: Option<&mut OfferReservation>,
        source: Option<OfferSource>,
        retarget: bool,
        execution_home: Option<ShardId>,
    ) -> OfferAdmission {
        let mut reservation = AdmissionReservation(reservation, false);
        let speculative = source.is_none();
        // A backlog read reuses an admission. Only newly offered work
        // counts (service/matching/pri_task_reader.go:292-303 and
        // service/matching/physical_task_queue_manager.go:718-723 @ v1.32.0).
        let counts_as_added = !matches!(source, Some(OfferSource::Discovered));
        let outcome = AdmissionOutcome(source);
        let captured = self
            .queue_homes
            .as_ref()
            .and_then(|homes| homes.local_home(&task.queue));
        let (mode, scope_generation, config) = self.policy.delivery_inputs(&task.queue).await;
        let mut inner = self.inner.lock().await;
        let now = Instant::now();
        inner.clear_departed();
        if self.queue_homes.is_some() {
            self.expire_locked(&mut inner, now);
        }
        inner.ordering.enter_scope(scope_generation);
        if speculative
            && task.sticky_preferred.is_some()
            && !Self::sticky_poller_available(&inner, &task)
            && let Some(normal_queue) = task.normal_queue.take()
        {
            task.queue = normal_queue;
            task.sticky_preferred = None;
            // Matching retains the sticky timeout as TTL on a normal fallback
            // (service/history/transfer_queue_active_task_executor.go @ v1.32.0).
            if speculative {
                task.sticky_deadline = None;
            }
        }
        runtime_metrics::record_broker_publish(&task.queue);
        let queue = task.queue.clone();
        let dedupe_key = (task.run_key, task.logical_seq);
        let mut revision = now;
        if !speculative && let Some(homes) = &self.queue_homes {
            let Some(home) = homes.local_home(&queue) else {
                return outcome.record(OfferAdmission::NotHome);
            };
            // A same-queue acquisition captured before awaiting policy must still be
            // current under this lock. Fallback resolves its selected home here.
            if !home.valid()
                || captured.as_ref().is_some_and(|old| {
                    old.id == home.id && (old.generation != home.generation || !old.valid())
                })
            {
                return outcome.record(OfferAdmission::NotHome);
            }
            if reservation.0.as_ref().is_some_and(|reserved| {
                reserved.home != home.id || reserved.generation != home.generation
            }) {
                return outcome.record(OfferAdmission::NotHome);
            }
            if reservation
                .0
                .as_ref()
                .is_some_and(|reserved| reserved.remaining() == 0)
            {
                metrics::counter!(runtime_metrics::WORKFLOW_OFFER_SATURATION_TOTAL, "bound" => "count").increment(1);
                return outcome.record(OfferAdmission::Full);
            }
            // Only discovery rereads a row the refusal left unchanged. Like a
            // known offer, the skip keeps the page moving past this row.
            if matches!(source, Some(OfferSource::Discovered))
                && inner.refused.contains(dedupe_key, &queue)
            {
                reservation.1 = true;
                return outcome.record(OfferAdmission::Known);
            }
            // A known task has its place already, and may be here to go to another version.
            let is_new = !matches!(source, Some(OfferSource::Discovered))
                && !inner.offers.contains(dedupe_key);
            let band = task.order.map_or_else(
                || mode.band(&effective_priority(task.priority.as_ref(), config.as_ref())),
                |order| order.priority_key,
            );
            // One that goes before a task which lies ready may have the places that are
            // kept, and below the place of a less urgent one if none is left. Matching
            // has a reader for each priority, so there too the less urgent tasks hold
            // nothing back (service/matching/pri_backlog_manager.go:181-191 @ v1.32.0).
            // It is still refused if the hints would have too many bytes, or if the less
            // urgent ones are all fallen-back sticky tasks, which keep their places.
            let is_urgent = is_new && inner.less_urgent(&queue, band).next().is_some();
            if is_new
                && !is_urgent
                && a_pass_finds(&task)
                && inner
                    .offers
                    .last_page_is_kept(&queue, inner.waiting_polls(&queue))
            {
                metrics::counter!(runtime_metrics::WORKFLOW_OFFER_SATURATION_TOTAL, "bound" => "count").increment(1);
                return outcome.record(OfferAdmission::Full);
            }
            inner
                .acquisitions
                .entry((home.id, home.generation))
                .or_insert_with(|| {
                    tokeira_storage::notify_hint!(
                        self.hint_gate.as_ref(),
                        self.retirement_changed,
                        notify_one,
                        "workflow_offer_retirement",
                        ResourceKey::Shard(home.id),
                        vec![ResourceKey::Shard(home.id)],
                        Rediscovery::Pass("DiscoveryPass::run_once".into()),
                    );
                    home.clone()
                });
            let bytes = crate::workflow_offers::serialized_hint_bytes(
                &task,
                crate::workflow_offers::BYTE_CAPACITY,
            );
            let admission_now = Instant::now();
            // Counting a large local hint can cross an existing offer's expiry.
            // The final Known check must use the time after that bounded work.
            self.expire_locked(&mut inner, admission_now);
            let deadline = task.sticky_deadline.map(|at| {
                let remaining: Duration =
                    (at - self.clock.now()).try_into().unwrap_or(Duration::ZERO);
                admission_now + remaining.min(crate::workflow_offers::READY_RETENTION)
            });
            // Only for a task that is admitted then, or a place would be lost for nothing.
            if is_urgent
                && inner.offers.is_full(&queue, &home)
                && deadline.is_none_or(|at| at > admission_now)
            {
                inner.give_way(&queue, band, bytes);
            }
            let (result, admitted_revision, removed) = inner.offers.admit(OfferAdmissionInput {
                key: dedupe_key,
                queue: queue.clone(),
                home: &home,
                now: admission_now,
                reserved: reservation.0.is_some(),
                bytes,
                deadline,
                retarget,
            });
            Self::forget_offers(&mut inner, &removed);
            if matches!(result, OfferAdmission::Admitted | OfferAdmission::Known)
                && let Some(placement) = reservation
                    .0
                    .as_ref()
                    .and_then(|reserved| reserved.placed_by.clone())
            {
                inner.offers.placed(&home, dedupe_key, &queue, placement);
            }
            if result != OfferAdmission::Admitted {
                // Expiry skips one candidate, not the rest of the page. Releasing
                // its slots here would restart discovery at the same expired row.
                reservation.1 = matches!(result, OfferAdmission::Known | OfferAdmission::Expired);
                return outcome.record(result);
            }
            revision = admitted_revision;
            if let Some(reserved) = reservation.0.as_mut() {
                reserved.consume();
            }
        } else {
            if inner.enqueued.contains(&dedupe_key) || inner.offers.contains(dedupe_key) {
                return outcome.record(OfferAdmission::Known);
            }
            inner.enqueued.insert(dedupe_key);
        }
        let is_sticky = task.sticky_preferred.is_some();
        let scheduled_at = scheduled_at.unwrap_or_else(|| self.clock.now());
        let order = match task.order {
            Some(order) => inner.ordering.preserve(order),
            None => inner.ordering.assign_by_age(
                &task.queue,
                task.priority.as_ref(),
                is_sticky,
                config.as_ref(),
                mode,
                Some(scheduled_at),
            ),
        };
        task.order = Some(order);
        if counts_as_added {
            inner
                .scaling_for(is_sticky, &task.queue, now)
                .added(priority_key_of(&task), now);
        }
        let has_waiter = inner.waiter_counts.get(&task.queue).copied().unwrap_or(0) > 0;
        let observation = task
            .sticky_preferred
            .is_none()
            .then(|| demand_observation(&task.queue, WorkerComputeTaskType::Workflow, has_waiter))
            .flatten();
        if let Some(metrics) = metrics {
            if has_waiter {
                metrics.record_sync_match(&task.queue);
            } else {
                metrics.record_non_sync_match(&task.queue);
            }
        }
        let timestamped = TimestampedWorkflowTask {
            managed: !speculative && self.queue_homes.is_some(),
            execution_home,
            // A sticky queue has only a default queue; see `sticky_key`.
            source: if is_sticky {
                TaskSource::Default
            } else {
                source_on(&task.queue, task_source)
            },
            task,
            entered_at: revision,
            scheduled_at,
        };

        if timestamped.task.sticky_preferred.is_some() {
            inner
                .sticky_ready
                .entry(timestamped.task.queue.clone())
                .or_default()
                .insert(order, timestamped);
        } else {
            inner
                .general_ready
                .entry(timestamped.task.queue.clone())
                .or_default()
                .insert(order, timestamped);
        }
        Self::emit_queue_depths(&inner, &queue);
        let wake = inner.wakes.entry(queue.clone()).or_default().clone();
        let alias_wakes = inner
            .normal_alias_wakes
            .get(&queue)
            .into_iter()
            .flatten()
            .filter_map(|sticky| {
                let wake = inner.wakes.get(sticky).cloned()?;
                // Hints name the alias queue each wake belongs to.
                #[cfg(any(test, feature = "test-support"))]
                let wake = (sticky.clone(), wake);
                Some(wake)
            })
            .collect::<Vec<_>>();
        #[cfg(feature = "test-support")]
        let alias_wakes = if self.hint_tasks.is_scheduled() {
            let mut ordered = alias_wakes;
            // Alias membership is a set. Only scheduled fixtures expose its
            // traversal in a trace; ordinary stacks retain their wake order.
            ordered.sort_by(|(a, _), (b, _)| compare_queues(a, b));
            ordered
        } else {
            alias_wakes
        };
        drop(inner);
        if let Some(observation) = observation {
            self.policy
                .queue_metrics()
                .record_add(observation.queue_key());
            let _ = self.policy.observation_sink().try_observe(observation);
        }
        tokeira_storage::notify_hint!(
            self.hint_gate.as_ref(),
            wake,
            notify_waiters,
            "workflow_poller",
            ResourceKey::Queue(queue.clone()),
            vec![
                ResourceKey::Queue(queue.clone()),
                ResourceKey::Run(dedupe_key.0)
            ],
            if speculative || self.queue_homes.is_none() {
                // A speculative overlay has no dispatch row; the parked poll
                // rechecks it before its deadline, without offer expiry.
                Rediscovery::Recheck("InMemoryBroker::poll_workflow_inner".into())
            } else {
                Rediscovery::Pass("DiscoveryPass::run_once".into())
            },
        );
        for alias_wake in alias_wakes {
            #[cfg(any(test, feature = "test-support"))]
            let (alias_queue, alias_wake) = alias_wake;
            tokeira_storage::notify_hint!(
                self.hint_gate.as_ref(),
                alias_wake,
                notify_waiters,
                "workflow_alias_poller",
                ResourceKey::Queue(alias_queue),
                vec![
                    ResourceKey::Queue(queue.clone()),
                    ResourceKey::Run(dedupe_key.0)
                ],
                if speculative || self.queue_homes.is_none() {
                    // A speculative overlay has no dispatch row; the parked poll
                    // rechecks it before its deadline, without offer expiry.
                    Rediscovery::Recheck("InMemoryBroker::poll_workflow_inner".into())
                } else {
                    Rediscovery::Pass("DiscoveryPass::run_once".into())
                },
            );
        }
        reservation.1 = true;
        outcome.record(OfferAdmission::Admitted)
    }

    fn sticky_poller_available(inner: &BrokerState, task: &DispatchableWorkflowTask) -> bool {
        let Some(worker) = task.sticky_preferred.as_ref() else {
            return false;
        };
        Self::sticky_worker_available(inner, &task.queue, worker)
    }

    fn sticky_worker_available(
        inner: &BrokerState,
        queue: &QueueKey,
        worker: &WorkerIdentity,
    ) -> bool {
        // A worker that may take nothing isn't there, however lately it polled.
        // Held for it, a task would wait for its sticky timeout.
        if inner.denies(queue, worker) {
            return false;
        }
        Self::sticky_worker_waiting(inner, queue, worker)
            || inner.poller_observations.iter().any(
                |((candidate, candidate_worker), observed_at)| {
                    Self::same_sticky_queue(candidate, queue)
                        && candidate_worker == worker
                        && observed_at.elapsed() <= STICKY_POLLER_AVAILABILITY_WINDOW
                },
            )
    }

    // A recent poll completion can justify trying the cache, but only
    // a live waiter can take an offer after its poll start has aged out.
    fn sticky_worker_waiting(
        inner: &BrokerState,
        queue: &QueueKey,
        worker: &WorkerIdentity,
    ) -> bool {
        inner.workflow_waiters.iter().any(|(candidate, waiters)| {
            Self::same_sticky_queue(candidate, queue)
                && waiters
                    .iter()
                    .any(|waiter| waiter.worker == *worker && !waiter.response_tx.is_closed())
        })
    }

    // The deployment on the pending task can differ from the sticky poll's.
    fn same_sticky_queue(candidate: &QueueKey, queue: &QueueKey) -> bool {
        candidate.namespace_id == queue.namespace_id
            && candidate.task_queue == queue.task_queue
            && candidate.task_kind == queue.task_kind
    }

    async fn record_workflow_poller(&self, queue: &QueueKey, worker: &WorkerIdentity) -> bool {
        let mut inner = self.inner.lock().await;
        if inner.denies(queue, worker) {
            return false;
        }
        inner.observe_poller(queue, worker);
        true
    }

    /// Stop future workflow-task deliveries for a worker on one sticky queue.
    ///
    /// The upstream shutdown API identifies a sticky workflow-task queue, not
    /// every activity or non-sticky queue a worker may use, so the deny entry is
    /// scoped to the namespace and task queue observed by workflow-task polls.
    pub async fn deny_worker(
        &self,
        namespace_id: NamespaceId,
        task_queue: TaskQueueName,
        worker: WorkerIdentity,
    ) {
        let mut inner = self.inner.lock().await;
        inner
            .denied_workers
            .insert(namespace_id, task_queue.clone(), worker.clone());
        inner.poller_observations.retain(|(queue, identity), _| {
            queue.namespace_id != namespace_id
                || queue.task_queue != task_queue
                || identity != &worker
        });
        // Deny carries only (namespace, task_queue, worker) — not a poller's full
        // QueueKey — and is a rare shutdown path, so wake every queue's waiters;
        // each re-checks `is_denied` on wake and the denied one returns empty.
        self.wake_every_poll(inner);
    }

    /// End every open workflow poll with an empty answer, and give no later one
    /// a task. For a node that stops; there is no way back.
    ///
    /// A poll that a start has reserved, or that has taken a task, is past this:
    /// it goes on to its answer, so no started task is left without its worker.
    /// The tasks that stay here are copies of stored ones, and the next owner of
    /// their runs offers them again.
    pub async fn stop_polls(&self) {
        let mut inner = self.inner.lock().await;
        inner.polls_stopped = true;
        self.wake_every_poll(inner);
    }

    /// Have every parked poll look again whether it is denied.
    ///
    /// It takes the lock under which the denial was written. A poll enables its
    /// wake before it asks, so it either sees the denial or gets this wake.
    fn wake_every_poll(&self, inner: tokio::sync::MutexGuard<'_, BrokerState>) {
        let mut wakes: Vec<_> = inner.wakes.iter().collect();
        // A node that stops ends its polls in one order, so that a simulated one
        // ends them as it did in an earlier run of the same seed. It does this
        // once. A denied worker comes more often, and sorting would only hold the
        // lock for longer.
        let in_order = inner.polls_stopped;
        // Wake accounting is observable to a scheduled fixture; hash layout
        // must not determine which queue becomes runnable first.
        #[cfg(feature = "test-support")]
        let in_order = in_order || self.hint_tasks.is_scheduled();
        if in_order {
            wakes.sort_by(|(a, _), (b, _)| compare_queues(a, b));
        }
        let wakes: Vec<_> = wakes.into_iter().map(|(_, wake)| wake.clone()).collect();
        drop(inner);
        for wake in wakes {
            wake.notify_waiters();
        }
    }

    /// Long-poll for a workflow task on `queue`.
    ///
    /// Returns immediately if a task is available, otherwise
    /// blocks up to `wait_for`, or past it while a start holds the poll's
    /// reservation. Sticky tasks on this queue are delivered only
    /// to their preferred worker; unavailable affinity was already redirected
    /// atomically when the task was published.
    pub async fn poll_workflow_task(
        &self,
        queue: &QueueKey,
        worker: &WorkerIdentity,
        wait_for: Duration,
    ) -> Result<Option<WorkflowPollResult>> {
        self.poll_workflow_inner(
            queue,
            None,
            false,
            worker,
            wait_for,
            std::future::pending(),
            false,
        )
        .await
    }

    /// Pull one waiting poller off `queue`'s wait list for synchronous delivery.
    ///
    /// Skips waiters whose response channel has already closed (the poll's
    /// client cancelled it) so a producer never reserves a dead poller. The
    /// note that such a poll leaves takes its waiter off. Leaves
    /// sticky waiters parked in their order: a sticky queue can have the name
    /// of a normal one, but takes only its own worker's work
    /// (service/matching/task_queue_partition_manager.go:739-760 @ v1.32.0).
    /// Returns `None` when no live normal waiter is parked.
    pub async fn try_reserve_poller(&self, queue: &QueueKey) -> Option<ReservedPoller> {
        let mut inner = self.inner.lock().await;
        inner.clear_departed();
        let waiters = inner.workflow_waiters.get_mut(queue)?;
        let next = waiters
            .iter()
            .position(|waiter| !waiter.sticky && !waiter.response_tx.is_closed())?;
        let waiter = waiters.remove(next)?;
        Self::decrement_waiter_count(&mut inner, queue);
        Some(ReservedPoller {
            queue: queue.clone(),
            reserved_at: Instant::now(),
            backlog: inner.sample(queue, false, self.clock.now()),
            waiter,
        })
    }

    /// Return a previously reserved poller to the front of its wait list.
    ///
    /// Re-queued at the front (not the back) so a poller whose reservation could
    /// not be fulfilled keeps its place in line rather than being penalised for
    /// the failed synchronous-match attempt. It keeps its waiter id, so its poll
    /// sees it parked again and resumes. A closed channel is dropped.
    pub async fn return_reserved_poller(&self, reserved: ReservedPoller) {
        let mut inner = self.inner.lock().await;
        // Under the lock: the note of a closed poll may have been read already. One that
        // closes from now on leaves its note later, and that finds the waiter here.
        if reserved.waiter.response_tx.is_closed() {
            return;
        }
        inner
            .workflow_waiters
            .entry(reserved.queue.clone())
            .or_default()
            .push_front(reserved.waiter);
        *inner
            .waiter_counts
            .entry(reserved.queue.clone())
            .or_default() += 1;
        let wake = inner.wakes.entry(reserved.queue).or_default().clone();
        drop(inner);
        wake.notify_waiters();
    }

    /// Queues that currently have at least one parked poller.
    ///
    /// The backlog drain loop uses this to stay demand-driven — it only
    /// re-hydrates queues someone is actually waiting on.
    pub async fn queues_with_waiters(&self) -> HashSet<QueueKey> {
        let mut inner = self.inner.lock().await;
        inner.clear_departed();
        inner
            .waiter_counts
            .iter()
            .filter_map(|(queue, count)| (*count > 0).then_some(queue.clone()))
            .collect()
    }

    /// Queues with parked pollers, with the parked-poller count for each.
    ///
    /// The drain loop treats each parked poller as one unit of live demand:
    /// the fairness budget is seeded from COMPLETED polls in the metrics
    /// window, so a poller that is still parked contributes nothing to it —
    /// without this count, a queue whose first poller arrived after its tasks
    /// aged into the backlog would sit at budget 0 forever (the poll can never
    /// complete without a drain, and the budget can never re-seed without a
    /// completed poll).
    pub async fn workflow_waiter_counts(&self) -> HashMap<QueueKey, u32> {
        let mut inner = self.inner.lock().await;
        inner.clear_departed();
        let mut counts = inner
            .waiter_counts
            .iter()
            .filter(|(_, count)| **count > 0)
            .map(|(queue, count)| (queue.clone(), *count))
            .collect::<HashMap<_, _>>();
        for (queue, alias_count) in &inner.normal_alias_waiter_counts {
            *counts.entry(queue.clone()).or_default() += *alias_count;
        }
        counts
            .into_iter()
            .map(|(queue, count)| (queue, u32::try_from(count).unwrap_or(u32::MAX)))
            .collect()
    }

    async fn try_take_query(&self, queue: &QueueKey, worker: &WorkerIdentity) -> Option<QueryTask> {
        Self::take_query_locked(
            &mut *self.inner.lock().await,
            queue,
            worker,
            self.clock.as_ref(),
        )
    }

    /// Like a workflow take, a parked poll may take a query only if it
    /// still owns its waiter under the same lock.
    async fn try_take_query_as(
        &self,
        queue: &QueueKey,
        normal_queue: Option<&QueueKey>,
        sticky: bool,
        worker: &WorkerIdentity,
        waiter_id: Option<u64>,
        began: Instant,
    ) -> Option<QueryTask> {
        let mut inner = self.inner.lock().await;
        if waiter_id.is_some_and(|id| !Self::waiter_registered(&inner, queue, id)) {
            return None;
        }
        let now = self.clock.now();
        let task = Self::take_query_locked(&mut inner, queue, worker, self.clock.as_ref())?;
        // A normal poll can take a query preferred by this worker.
        // Its scaling decision still belongs to the normal queue
        // (service/matching/task_queue_partition_manager.go:848-851 @ v1.32.0).
        poller_scaling::record_poll_match(began, Instant::now(), || {
            inner.sample(queue, sticky, now)
        });
        if let Some(id) = waiter_id {
            Self::deregister_waiter_locked(&mut inner, queue, normal_queue, id);
        }
        Some(task)
    }

    fn take_query_locked(
        inner: &mut BrokerState,
        queue: &QueueKey,
        worker: &WorkerIdentity,
        clock: &dyn Clock,
    ) -> Option<QueryTask> {
        // A sticky timeout sends a new offer to the normal queue even
        // when the original worker returns. The worker may have lost its
        // cache (service/history/api/queryworkflow/api.go:354-407 @ v1.32.0).
        let at = Instant::now();
        let mut offers = inner.query_ready.lock().expect("query offers poisoned");
        let now = clock.now();
        let QueryOffers {
            queues: ready,
            routes,
            holds,
            ..
        } = &mut *offers;
        // A deadline can pass before the waiting future is scheduled. Test
        // liveness under the same lock as removal, including on sticky polls.
        // An invalidation can beat the waiting future to this lock.
        // Only a fresh listing can make that offer claimable again.
        let live = |id: &u64, task: &QueryTask| {
            task.deadline > now
                && !task.response_tx.is_closed()
                && routes.get(id).is_none_or(|route| !route.invalidated())
                && holds.get(id).is_none_or(crate::NexusQueueHold::valid)
        };
        let preferred = |id: &u64, task: &QueryTask| {
            live(id, task) && task.sticky_preferred.as_ref() == Some(worker)
        };
        let local = ready.get(queue).and_then(|tasks| {
            tasks
                .iter()
                .find(|(id, task)| {
                    preferred(id, task)
                        && task
                            .sticky_queue
                            .as_ref()
                            .is_none_or(|sticky| sticky == &queue.task_queue)
                })
                .or_else(|| {
                    tasks
                        .iter()
                        .find(|(id, task)| task.sticky_preferred.is_none() && live(id, task))
                })
                .map(|(id, _)| (queue.clone(), *id))
        });
        let (normal, id) = local.or_else(|| {
            // Several normal queues can share a sticky name. Use the same
            // physical queue order regardless of hash iteration order.
            ready
                .iter()
                .filter(|(normal, _)| {
                    normal.namespace_id == queue.namespace_id
                        && normal.deployment == queue.deployment
                        && normal.build_id == queue.build_id
                })
                .filter_map(|(normal, tasks)| {
                    tasks
                        .iter()
                        .find(|(id, task)| {
                            preferred(id, task)
                                && task.sticky_queue.as_ref() == Some(&queue.task_queue)
                        })
                        .map(|(id, _)| (normal.clone(), *id))
                })
                .min_by(|(a, _), (b, _)| compare_queues(a, b))
        })?;
        let tasks = ready.get_mut(&normal)?;
        let task = tasks.remove(&id)?;
        routes.remove(&id);
        holds.remove(&id);
        if tasks.is_empty() {
            ready.remove(&normal);
        }
        drop(offers);
        inner
            .scaling_for(task.sticky_preferred.is_some(), queue, at)
            .dispatched(rate_key_or_default(task.priority_key), at);
        Some(task)
    }

    /// Remove and return tasks that have sat in either tier longer than
    /// `grace_window`, clearing their dedup keys.
    ///
    /// Retained only to exercise legacy retirement regressions. Runtime delivery
    /// never demotes workflow tasks into the durable backlog.
    #[cfg(test)]
    pub(crate) async fn take_expired(
        &self,
        grace_window: Duration,
    ) -> Vec<TimestampedWorkflowTask> {
        let mut inner = self.inner.lock().await;
        inner.clear_departed();
        if self.queue_homes.is_some() {
            self.expire_locked(&mut inner, Instant::now());
        }
        let protected: HashSet<_> = inner
            .general_ready
            .values()
            .chain(inner.sticky_ready.values())
            .flat_map(OrderedReady::iter)
            .filter(|entry| entry.managed)
            .map(|entry| (entry.task.run_key, entry.task.logical_seq))
            .collect();
        let active_queues: HashSet<_> = inner
            .last_take_at
            .iter()
            .filter_map(|(queue, taken_at)| {
                (taken_at.elapsed() < grace_window).then_some(queue.clone())
            })
            .chain(
                inner
                    .waiter_counts
                    .iter()
                    .filter_map(|(queue, count)| (*count > 0).then_some(queue.clone())),
            )
            .chain(
                inner
                    .normal_alias_waiter_counts
                    .iter()
                    .filter_map(|(queue, count)| (*count > 0).then_some(queue.clone())),
            )
            .collect();
        let mut expired = Vec::new();
        let mut dedupe_keys = Vec::new();
        Self::drain_expired_workflow_queue(
            &mut inner.sticky_ready,
            &protected,
            &active_queues,
            grace_window,
            &mut expired,
            &mut dedupe_keys,
        );
        Self::drain_expired_workflow_queue(
            &mut inner.general_ready,
            &protected,
            &active_queues,
            grace_window,
            &mut expired,
            &mut dedupe_keys,
        );
        for key in dedupe_keys {
            inner.enqueued.remove(&key);
        }
        expired
    }

    /// Take the next ready workflow task for `worker`. A poll holding waiter
    /// `waiter_id` takes one only while that waiter is still parked, and
    /// deregisters it in the same critical section, so a take never races a
    /// start's reservation of the same poll.
    async fn try_take(
        &self,
        queue: &QueueKey,
        normal_queue: Option<&QueueKey>,
        sticky: bool,
        worker: &WorkerIdentity,
        waiter_id: Option<u64>,
        began: Instant,
    ) -> Result<Option<(DispatchableWorkflowTask, WorkflowOfferStamp)>> {
        let mut inner = self.inner.lock().await;
        if waiter_id.is_some_and(|id| !Self::waiter_registered(&inner, queue, id)) {
            return Ok(None);
        }
        if self.queue_homes.is_some() {
            self.expire_locked(&mut inner, Instant::now());
        }
        if inner.denies(queue, worker) {
            return Ok(None);
        }
        let owns_poll = self
            .queue_homes
            .as_ref()
            .is_none_or(|homes| homes.local_home(queue).is_some_and(|home| home.valid()));
        let general_queue = normal_queue.unwrap_or(queue);
        let selected = loop {
            let sticky_priority = inner.sticky_ready.get(queue).and_then(|sticky| {
                sticky
                    .iter()
                    .find(|task| {
                        (!task.managed || owns_poll)
                            && task.task.sticky_preferred.as_ref() == Some(worker)
                    })
                    .and_then(|task| task.task.order)
                    .map(|order| order.priority_key)
            });
            let general_priority = inner
                .general_ready
                .get(general_queue)
                .and_then(|ready| ready.iter().find(|task| !task.managed || owns_poll))
                .and_then(|task| task.task.order)
                .map(|order| order.priority_key);
            let select_sticky = prefer_sticky_candidate(sticky_priority, general_priority);
            let task = if select_sticky {
                inner.sticky_ready.get_mut(queue).and_then(|sticky| {
                    sticky.remove_where(|task| {
                        (!task.managed || owns_poll)
                            && task.task.sticky_preferred.as_ref() == Some(worker)
                    })
                })
            } else {
                inner
                    .general_ready
                    .get_mut(general_queue)
                    .and_then(|ready| ready.remove_where(|task| !task.managed || owns_poll))
            };
            let Some(task) = task else {
                break None;
            };
            let cancel = inner.offers.take(
                (task.task.run_key, task.task.logical_seq),
                task.entered_at,
                Instant::now(),
            );
            if task.managed && cancel.is_none() {
                // Cleanup can lag retirement, and an entry can expire after the
                // initial sweep. Keep selecting under the lock so discarding it
                // cannot park a poll with live work still waiting behind it.
                continue;
            }
            break Some((task, cancel));
        };

        if let Some((task, cancel)) = selected {
            let metric_key = task
                .task
                .sticky_preferred
                .is_none()
                .then(|| {
                    demand_observation(&task.task.queue, WorkerComputeTaskType::Workflow, false)
                })
                .flatten()
                .map(|observation| observation.queue_key());
            if let Some(order) = task.task.order {
                inner.ordering.served(&task.task.queue, order);
            }
            // A sticky poll may serve its normal queue's work; each queue's
            // rates count what left that queue.
            let source_sticky = task.task.sticky_preferred.is_some();
            let source = if source_sticky { queue } else { general_queue };
            let taken_at = Instant::now();
            inner
                .scaling_for(source_sticky, source, taken_at)
                .dispatched(priority_key_of(&task.task), taken_at);
            inner.observe_poller(queue, worker);
            let clock_now = self.clock.now();
            poller_scaling::record_poll_match(began, taken_at, || {
                let mut backlog = inner.sample(queue, sticky, clock_now);
                // Sticky and normal work may share a queue name. Only a task
                // taken from the polled tier belongs to that tier's backlog.
                if source == queue && source_sticky == sticky {
                    backlog.of(task.source).add(
                        task.priority_key(),
                        1,
                        workflow_age(task.scheduled_at, clock_now),
                    );
                }
                backlog
            });
            inner
                .enqueued
                .remove(&(task.task.run_key, task.task.logical_seq));
            let now = Instant::now();
            inner.last_take_at.insert(queue.clone(), now);
            if general_queue != queue {
                inner.last_take_at.insert(general_queue.clone(), now);
            }
            Self::emit_queue_depths(&inner, queue);
            if general_queue != queue {
                Self::emit_queue_depths(&inner, general_queue);
            }
            if let Some(id) = waiter_id {
                Self::deregister_waiter_locked(&mut inner, queue, normal_queue, id);
            }
            drop(inner);
            if let Some(metric_key) = metric_key {
                self.policy.queue_metrics().record_dispatch(metric_key);
            }
            return Ok(Some((
                task.task,
                WorkflowOfferStamp {
                    entered_at: task.entered_at,
                    cancel,
                    execution_home: task.execution_home,
                    source: task.source,
                    scheduled_at: task.scheduled_at,
                },
            )));
        }
        Self::emit_queue_depths(&inner, queue);
        if general_queue != queue {
            Self::emit_queue_depths(&inner, general_queue);
        }
        Ok(None)
    }

    async fn is_denied(&self, queue: &QueueKey, worker: &WorkerIdentity) -> bool {
        self.inner.lock().await.denies(queue, worker)
    }

    /// Whether the worker's shutdown, or the node's, keeps this identity from
    /// the queue.
    pub async fn is_worker_denied(&self, queue: &QueueKey, worker: &WorkerIdentity) -> bool {
        self.is_denied(queue, worker).await
    }

    /// Per-queue wake handle, created on first use (see the module's "Per-queue
    /// wake pattern"). Wakeups are scoped to the queue so a publish elsewhere
    /// never disturbs — or empties — a poll on this one.
    async fn queue_wake(&self, queue: &QueueKey) -> Arc<Notify> {
        self.inner
            .lock()
            .await
            .wakes
            .entry(queue.clone())
            .or_default()
            .clone()
    }

    async fn insert_workflow_waiter(
        &self,
        queue: &QueueKey,
        normal_queue: Option<&QueueKey>,
        sticky: bool,
        worker: WorkerIdentity,
    ) -> ParkedPoll {
        let (response_tx, hand_off) = oneshot::channel();
        let mut inner = self.inner.lock().await;
        inner.clear_departed();
        let id = inner.next_workflow_waiter_id;
        inner.next_workflow_waiter_id = inner.next_workflow_waiter_id.wrapping_add(1);
        inner
            .workflow_waiters
            .entry(queue.clone())
            .or_default()
            .push_back(WorkflowWaiter {
                worker_version: crate::worker_stamp::poll_stamp(queue),
                id,
                worker,
                sticky,
                response_tx,
            });
        *inner.waiter_counts.entry(queue.clone()).or_default() += 1;
        if let Some(normal_queue) = normal_queue {
            inner
                .normal_alias_wakes
                .entry(normal_queue.clone())
                .or_default()
                .insert(queue.clone());
            *inner
                .normal_alias_waiter_counts
                .entry(normal_queue.clone())
                .or_default() += 1;
        }
        // Nothing is awaited from here on: a poll that is counted always has its end.
        ParkedPoll {
            waiter_id: id,
            queue: queue.clone(),
            normal_queue: normal_queue.cloned(),
            hand_off,
            departed: inner.departed.clone(),
        }
    }

    /// Take waiter `waiter_id` off `queue`'s wait list. Returns whether it was
    /// still parked there: `false` means a start has reserved it.
    async fn remove_workflow_waiter(
        &self,
        queue: &QueueKey,
        normal_queue: Option<&QueueKey>,
        waiter_id: u64,
    ) -> bool {
        Self::deregister_waiter_locked(
            &mut *self.inner.lock().await,
            queue,
            normal_queue,
            waiter_id,
        )
    }

    /// Whether the poll holding waiter `waiter_id` is still parked on `queue`,
    /// rather than reserved by a start.
    async fn holds_waiter(&self, queue: &QueueKey, waiter_id: u64) -> bool {
        Self::waiter_registered(&*self.inner.lock().await, queue, waiter_id)
    }

    fn waiter_registered(inner: &BrokerState, queue: &QueueKey, waiter_id: u64) -> bool {
        inner
            .workflow_waiters
            .get(queue)
            .is_some_and(|waiters| waiters.iter().any(|waiter| waiter.id == waiter_id))
    }

    fn deregister_waiter_locked(
        inner: &mut BrokerState,
        queue: &QueueKey,
        normal_queue: Option<&QueueKey>,
        waiter_id: u64,
    ) -> bool {
        let removed = inner
            .workflow_waiters
            .get_mut(queue)
            .and_then(|waiters| {
                let index = waiters.iter().position(|waiter| waiter.id == waiter_id)?;
                waiters.remove(index)
            })
            .is_some();
        if removed {
            Self::uncount_waiter(inner, queue, normal_queue);
        }
        removed
    }

    fn uncount_waiter(inner: &mut BrokerState, queue: &QueueKey, normal_queue: Option<&QueueKey>) {
        Self::decrement_waiter_count(inner, queue);
        if let Some(normal_queue) = normal_queue
            && let Some(count) = inner.normal_alias_waiter_counts.get_mut(normal_queue)
        {
            *count -= 1;
            if *count == 0 {
                inner.normal_alias_waiter_counts.remove(normal_queue);
            }
        }
    }

    fn decrement_waiter_count(inner: &mut BrokerState, queue: &QueueKey) {
        if let Some(count) = inner.waiter_counts.get_mut(queue) {
            *count -= 1;
            if *count == 0 {
                inner.waiter_counts.remove(queue);
            }
        }
    }

    #[cfg(test)]
    fn drain_expired_workflow_queue(
        queues: &mut ReadyQueues<TimestampedWorkflowTask>,
        protected: &HashSet<OfferKey>,
        active_queues: &HashSet<QueueKey>,
        grace_window: Duration,
        expired: &mut Vec<TimestampedWorkflowTask>,
        dedupe_keys: &mut Vec<(RunKey, LogicalTaskSeq)>,
    ) {
        for (queue, ready) in queues.iter_mut() {
            if active_queues.contains(queue) {
                continue;
            }
            while let Some(entry) = ready.remove_where(|entry| {
                entry.entered_at.elapsed() >= grace_window
                    && !protected.contains(&(entry.task.run_key, entry.task.logical_seq))
            }) {
                dedupe_keys.push((entry.task.run_key, entry.task.logical_seq));
                expired.push(entry);
            }
        }
    }

    async fn increment_query_waiter(&self, queue: &QueueKey) {
        let mut inner = self.inner.lock().await;
        *inner.query_waiter_counts.entry(queue.clone()).or_default() += 1;
    }

    async fn decrement_query_waiter(&self, queue: &QueueKey) {
        let mut inner = self.inner.lock().await;
        if let Some(count) = inner.query_waiter_counts.get_mut(queue) {
            *count -= 1;
            if *count == 0 {
                inner.query_waiter_counts.remove(queue);
            }
        }
    }

    /// Remove queued workflow tasks for a deleted run. Direct offers belong
    /// to their matching attempts, even when this broker also owns the run.
    /// Claim reads the run and returns an empty poll and the caller's error
    /// (service/matching/matching_engine.go:726-742,1150-1156 @ v1.32.0).
    pub async fn remove_run(&self, run_key: RunKey) {
        let mut inner = self.inner.lock().await;
        inner.offers.remove_run(run_key);
        for ready in inner.sticky_ready.values_mut() {
            ready.retain(|entry| entry.task.run_key != run_key);
        }
        for ready in inner.general_ready.values_mut() {
            ready.retain(|entry| entry.task.run_key != run_key);
        }
        inner
            .enqueued
            .retain(|(candidate, _)| *candidate != run_key);

        let workflow_queues = inner
            .sticky_ready
            .keys()
            .chain(inner.general_ready.keys())
            .cloned()
            .collect::<HashSet<_>>();
        inner.sticky_ready.retain(|ready| !ready.is_empty());
        inner.general_ready.retain(|ready| !ready.is_empty());
        for queue in workflow_queues {
            Self::emit_queue_depths(&inner, &queue);
        }
    }
}

impl InMemoryActivityBroker {
    /// Share this broker's attachment with its delivery adapter before spawning.
    #[cfg(any(test, feature = "test-support"))]
    pub(crate) fn hint_gate(&self) -> Option<Arc<dyn HintGate>> {
        self.hint_gate.clone()
    }

    /// Install before cloning so each fixture keeps its own gate and task tree.
    #[cfg(feature = "test-support")]
    pub(crate) fn with_hint_gate(
        mut self,
        gate: Option<Arc<dyn HintGate>>,
        tasks: crate::RuntimeShutdownHandle,
    ) -> Self {
        self.inner
            .try_lock()
            .expect("gate attaches before serving")
            .offers
            .hint_gate = gate.clone();
        self.hint_gate = gate;
        self.hint_tasks = tasks;
        self
    }

    /// Share the node source because the start receipt becomes part of its token.
    pub(crate) fn with_identity_source(
        mut self,
        identities: Arc<dyn tokeira_types::IdentitySource>,
    ) -> Self {
        self.identities = identities;
        self
    }

    /// Admission, take and cleanup share this lock; removing old tokens cannot
    /// erase a replacement admitted after the acquisition ended. A handed-off
    /// start retains its receipt identity and remains authoritative at the owner
    /// (service/history/api/recordactivitytaskstarted/api.go @ v1.32.0).
    pub(crate) async fn retire_acquisition(
        &self,
        registry: &crate::activity_discovery::ActivityDiscoveryRegistry,
        home: &QueueHome,
        reason: &'static str,
    ) {
        let mut inner = self.inner.lock().await;
        // A deadline result can wait behind admission while renewal extends the
        // shared deadline. Keep that acquisition and let the watcher loop rearm;
        // cancellation is irreversible and shutdown still retires every scope.
        if reason == "deadline" && home.valid() {
            return;
        }
        let registered = registry.retire_acquisition(home);
        let removed = inner.offers.retire_home(home);
        Self::forget_offers(&mut inner, &removed);
        if inner
            .acquisitions
            .remove(&(home.id, home.generation))
            .is_some()
            || registered
        {
            metrics::counter!(runtime_metrics::ACTIVITY_OFFER_RETIREMENTS_TOTAL, "reason" => reason).increment(1);
        }
        tokeira_storage::notify_hint!(
            self.hint_gate.as_ref(),
            self.capacity_changed,
            notify_one,
            "activity_offer_capacity",
            ResourceKey::Named {
                domain: "component".into(),
                key: "activity_discovery".into()
            },
            vec![ResourceKey::Shard(home.id)],
            Rediscovery::Pass("DiscoveryPass::run_once".into()),
        );
    }

    fn watch_locked(&self, inner: &mut ActivityBrokerState, home: &QueueHome) {
        inner
            .acquisitions
            .entry((home.id, home.generation))
            .or_insert_with(|| {
                tokeira_storage::notify_hint!(
                    self.hint_gate.as_ref(),
                    self.retirement_changed,
                    notify_one,
                    "activity_offer_retirement",
                    ResourceKey::Shard(home.id),
                    vec![ResourceKey::Shard(home.id)],
                    Rediscovery::Pass("DiscoveryPass::run_once".into()),
                );
                home.clone()
            });
    }

    fn serving(&self, home: &QueueHome, queue: &QueueKey) -> bool {
        home.valid()
            && self
                .queue_homes
                .as_ref()
                .and_then(|homes| homes.local_home(queue))
                .is_some_and(|current| {
                    current.id == home.id
                        && current.generation == home.generation
                        && current.valid()
                })
    }

    /// Own and join cancellation/deadline watchers independently of discovery.
    /// The runtime's shutdown tracker owns this loop and therefore its child work.
    /// Registration has no periodic retry: a lost wake can retain acquisition
    /// bookkeeping until another wake or shutdown. The discovery pass still
    /// expires offers and rereads durable dispatch rows without these watchers.
    pub(crate) async fn run_retirement(
        self,
        registry: crate::activity_discovery::ActivityDiscoveryRegistry,
        cancel: tokio_util::sync::CancellationToken,
    ) {
        let mut watchers = tokio::task::JoinSet::new();
        let mut watching = HashSet::new();
        loop {
            // Register before inspecting acquisitions, so first admission cannot
            // race the cleanup task into sleeping without its cancellation watcher.
            let changed = self.retirement_changed.notified();
            tokio::pin!(changed);
            changed.as_mut().enable();
            let registry_changed = registry.retirement_wake.notified();
            tokio::pin!(registry_changed);
            registry_changed.as_mut().enable();
            let mut homes = self.inner.lock().await.acquisitions.clone();
            for home in registry.acquisitions() {
                homes.insert((home.id, home.generation), home);
            }
            for (scope, home) in homes {
                if watching.insert(scope) {
                    let watcher = async move {
                        let reason = home.retired().await;
                        (home, reason)
                    };
                    #[cfg(feature = "test-support")]
                    let watcher = self.hint_tasks.scope_child(watcher);
                    watchers.spawn(watcher);
                }
            }
            tokio::select! {
                _ = cancel.cancelled() => break,
                _ = changed => {},
                _ = registry_changed => {},
                result = watchers.join_next(), if !watchers.is_empty() => {
                    if let Some(Ok((home, reason))) = result {
                        self.retire_acquisition(&registry, &home, reason).await;
                        watching.remove(&(home.id, home.generation));
                    }
                }
            }
        }
        watchers.abort_all();
        while watchers.join_next().await.is_some() {}
        let mut homes = self.inner.lock().await.acquisitions.clone();
        for home in registry.acquisitions() {
            homes.insert((home.id, home.generation), home);
        }
        for (_, home) in homes {
            self.retire_acquisition(&registry, &home, "shutdown").await;
        }
    }

    pub(crate) fn with_discovery(queue_homes: Arc<dyn QueueHomeProvider>) -> Self {
        Self {
            queue_homes: Some(queue_homes),
            ..Self::default()
        }
    }

    #[cfg(test)]
    pub(crate) async fn offer_accounting(&self, home: &QueueHome) -> (usize, usize, usize) {
        self.inner.lock().await.offers.accounting(home)
    }

    fn forget_offers(
        inner: &mut ActivityBrokerState,
        removed: &[tokeira_storage::ActivityIncarnation],
    ) {
        if removed.is_empty() {
            return;
        }
        let removed: HashSet<_> = removed.iter().collect();
        inner.enqueued.retain(|key| !removed.contains(key));
        for ready in inner.ready.values_mut() {
            ready.retain(|entry| !removed.contains(&incarnation(&entry.task)));
        }
    }

    fn expire_locked(&self, inner: &mut ActivityBrokerState, now: Instant) {
        let removed = inner
            .offers
            .expire_if_serving(now, |home, queue| self.serving(home, queue));
        Self::forget_offers(inner, &removed);
    }

    pub(crate) async fn expire_offers(&self, now: Instant) {
        self.expire_locked(&mut *self.inner.lock().await, now);
    }

    pub(crate) async fn reserve_offers(
        &self,
        home: &QueueHome,
        queue: &QueueKey,
        count: usize,
    ) -> ActivityOfferReservation {
        let mut inner = self.inner.lock().await;
        self.expire_locked(&mut inner, Instant::now());
        let count = if self.serving(home, queue) { count } else { 0 };
        if count > 0 {
            self.watch_locked(&mut inner, home);
        }
        inner.offers.reserve(home, count)
    }

    pub(crate) async fn offer_capacity_changed(&self) {
        self.capacity_changed.notified().await;
    }

    pub(crate) async fn retire_offers(&self, home: &QueueHome, queue: &QueueKey) {
        let mut inner = self.inner.lock().await;
        let removed = inner.offers.retire(home, queue);
        Self::forget_offers(&mut inner, &removed);
        tokeira_storage::notify_hint!(
            self.hint_gate.as_ref(),
            self.capacity_changed,
            notify_one,
            "activity_offer_capacity",
            ResourceKey::Named {
                domain: "component".into(),
                key: "activity_discovery".into()
            },
            vec![
                ResourceKey::Shard(home.id),
                ResourceKey::Queue(queue.clone())
            ],
            Rediscovery::Pass("DiscoveryPass::run_once".into()),
        );
    }

    /// Share the process-local worker-compute observation sink with broker clones.
    ///
    /// Publications use only the sink's non-blocking method. Replacing or stopping
    /// the controller therefore cannot alter broker ordering or success.
    pub fn set_demand_observation_sink(&self, sink: Arc<dyn DemandObservationSink>) {
        self.policy.set_observation_sink(sink);
    }

    /// Share the process-local periodic queue-metrics recorder with broker clones.
    pub fn set_worker_compute_queue_metrics(&self, metrics: WorkerComputeQueueMetrics) {
        self.policy.set_queue_metrics(metrics);
    }

    /// Share the runtime's live task-queue configuration store with this broker.
    pub fn set_task_queue_config_store(&self, store: Arc<dyn TaskQueueConfigStore>) {
        self.policy.set_config_store(store);
    }

    /// Share the server's typed delivery-mode provider with this broker.
    pub fn set_delivery_mode_provider(&self, provider: Arc<dyn DeliveryModeProvider>) {
        self.policy.set_mode_provider(provider);
    }

    fn emit_queue_depth(inner: &ActivityBrokerState, queue: &QueueKey) {
        let depth = inner
            .ready
            .get(queue)
            .map(|entries| entries.len())
            .unwrap_or(0);
        runtime_metrics::set_queue_depth(queue, "general", depth);
    }

    /// The scaling decision for an activity poll that got a task; see
    /// [`InMemoryBroker::poller_scaling_decision`]. The counts come from the
    /// ready offers that this node holds, with the same effect.
    pub(crate) async fn poller_scaling_decision(
        &self,
        queue: &QueueKey,
        matched: &PollMatch,
        poll_started: Instant,
        recent_pollers: usize,
        versions: impl FnOnce() -> Versions,
    ) -> Option<i32> {
        if let Some(decision) = poller_scaling::decide_by_wait(matched.waited(poll_started)) {
            return Some(decision);
        }
        let rates = self.inner.lock().await.scaling.admit_decision(
            &default_queue(queue),
            queue,
            Instant::now(),
            recent_pollers,
        );
        poller_scaling::decide_by_share(matched, rates?, &versions(), &PolledVersion::of(queue))
    }

    /// Count `task` as added to its queue; see
    /// [`InMemoryBroker::publish_workflow_offer`] for which admissions count.
    fn count_added(inner: &mut ActivityBrokerState, task: &DispatchableActivityTask) {
        let now = Instant::now();
        inner
            .scaling
            .queue(&task.queue, now)
            .added(activity_priority_key(task), now);
    }

    /// Whether `queue` holds runnable activity work in this broker.
    pub async fn has_runnable_backlog(&self, queue: &QueueKey) -> bool {
        self.inner
            .lock()
            .await
            .ready
            .get(queue)
            .is_some_and(|ready| !ready.is_empty())
    }

    /// Record one match delayed by the worker's advertised rate. The caller
    /// cancels this observation when its wait ends. A poll delayed on an empty
    /// queue only becomes a delayed match if work arrives during the wait.
    pub async fn observe_worker_rate_limit(&self, queue: &QueueKey) {
        let wake = self.queue_wake(queue).await;
        loop {
            // Subscribe before inspecting to cover publication between the
            // empty check and parking. Never consume a task or a rate slot.
            let notified = wake.notified();
            {
                let mut inner = self.inner.lock().await;
                self.expire_locked(&mut inner, Instant::now());
                if inner
                    .ready
                    .get(queue)
                    .is_some_and(|ready| !ready.is_empty())
                {
                    let now = Instant::now();
                    inner.scaling.queue(queue, now).limited(now);
                    return;
                }
            }
            notified.await;
        }
    }

    /// Whether this disposable broker still holds the exact durable dispatch offer.
    ///
    /// Reconciliation uses this only to avoid revalidating work that is already
    /// available to pollers. A false result is never proof that the activity is
    /// absent: after a take, authoritative state still decides whether the scanner
    /// must republish it. A take racing a true result is therefore harmless — the
    /// following scan observes the missing key and performs the full durable check.
    pub async fn contains_activity_task(&self, task: &DispatchableActivityTask) -> bool {
        let mut inner = self.inner.lock().await;
        self.expire_locked(&mut inner, Instant::now());
        let key = incarnation(task);
        inner.enqueued.contains(&key) || inner.offers.contains(&key)
    }

    /// Snapshot activity backlog for `DescribeTaskQueue`.
    pub async fn backlog_stats(&self, queue: &QueueKey) -> BrokerBacklogStats {
        aggregate_priority_stats(&self.backlog_stats_by_priority(queue).await)
    }

    /// Snapshot activity counts, ages and rates as defined by [`PriorityBacklogStats`].
    pub async fn backlog_stats_by_priority(&self, queue: &QueueKey) -> PriorityBacklogStats {
        self.priority_backlog_stats(queue, true).await.0
    }

    /// Snapshot volatile activity work, excluding offers counted from durable rows.
    pub(crate) async fn volatile_backlog_stats_by_priority(
        &self,
        queue: &QueueKey,
    ) -> (PriorityBacklogStats, bool) {
        self.priority_backlog_stats(queue, false).await
    }

    async fn priority_backlog_stats(
        &self,
        queue: &QueueKey,
        include_retained_offers: bool,
    ) -> (PriorityBacklogStats, bool) {
        let mut inner = self.inner.lock().await;
        let (mut stats, limited) = inner.scaling.snapshot_with_limit(queue, Instant::now());
        let Some(ready) = inner.ready.get(queue) else {
            return (stats, limited);
        };
        for entry in ready.iter().filter(|entry| {
            include_retained_offers || !inner.offers.contains(&incarnation(&entry.task))
        }) {
            add_priority_stat(
                &mut stats,
                entry
                    .task
                    .order
                    .map_or(3, |order| i32::from(order.priority_key)),
                entry.entered_at.elapsed(),
            );
        }
        if limited {
            for band in stats.values_mut() {
                band.rate_limiting_active = true;
            }
        }
        (stats, limited)
    }

    /// Snapshot volatile backlog for exact-version activity queues, excluding retained offers.
    pub async fn versioned_backlog_counts(&self) -> BTreeMap<WorkerComputeQueueKey, u64> {
        let inner = self.inner.lock().await;
        inner
            .ready
            .iter()
            .filter_map(|(queue, ready)| {
                queue_metrics_key(queue, WorkerComputeTaskType::Activity).map(|key| {
                    let count = ready
                        .iter()
                        .filter(|entry| !inner.offers.contains(&incarnation(&entry.task)))
                        .count();
                    (key, u64::try_from(count).unwrap_or(u64::MAX))
                })
            })
            .collect()
    }

    /// Every activity that waits on `queue`'s task queue, under any version, if
    /// the registry's listing `sequence` changes the queue's `routing`, and `None`
    /// if it doesn't. The caller settles each with [`Self::settle_waiting_task`].
    pub(crate) async fn waiting_under_old_routing(
        &self,
        queue: &QueueKey,
        sequence: u64,
        routing: impl FnOnce() -> ActivityRouting,
    ) -> Option<Vec<TimestampedActivityTask>> {
        let unversioned = default_queue(queue);
        let mut inner = self.inner.lock().await;
        inner
            .waiting_routes
            .supersede(&unversioned, sequence, routing)
            .then(|| inner.ready.of_every_version(queue).cloned().collect())
    }

    /// [`InMemoryBroker::routed_task_queues`] for activities.
    pub(crate) async fn routed_task_queues(
        &self,
        namespace_id: NamespaceId,
    ) -> BTreeSet<TaskQueueName> {
        let inner = self.inner.lock().await;
        inner
            .ready
            .names_in(namespace_id)
            .chain(inner.waiting_routes.names_in(namespace_id))
            .cloned()
            .collect()
    }

    /// [`InMemoryBroker::late_arrival`] for an activity.
    pub(crate) async fn late_arrival(
        &self,
        queue: &QueueKey,
        key: &tokeira_storage::ActivityIncarnation,
    ) -> Option<TimestampedActivityTask> {
        let inner = self.inner.lock().await;
        if !inner.waiting_routes.arrives_late(&default_queue(queue)) {
            return None;
        }
        inner
            .ready
            .get(queue)?
            .iter()
            .find(|entry| incarnation(&entry.task) == *key)
            .cloned()
    }

    /// [`InMemoryBroker::settle_waiting_task`] for an activity, which also takes
    /// the `revision` of the listing's decision: the start compares it with the
    /// run's own.
    pub(crate) async fn settle_waiting_task(
        &self,
        waiting: &TimestampedActivityTask,
        (to, revision): (QueueKey, i64),
        sequence: u64,
    ) -> bool {
        let from = &waiting.task.queue;
        let key = incarnation(&waiting.task);
        let mut inner = self.inner.lock().await;
        if !inner.waiting_routes.decides(&default_queue(from), sequence) {
            return false;
        }
        if to == *from && revision == waiting.task.dispatch_revision {
            return true;
        }
        let Some(mut entry) = inner.ready.get_mut(from).and_then(|ready| {
            ready.remove_where(|entry| {
                incarnation(&entry.task) == key && entry.token == waiting.token
            })
        }) else {
            return true;
        };
        let settled = inner.offers.reroute(&key, entry.token, &to);
        if settled {
            entry.task.queue = to.clone();
            entry.task.dispatch_revision = revision;
            entry.source = activity_source(&entry.task);
        }
        let order = entry
            .task
            .order
            .expect("broker publication assigns activity delivery order");
        inner
            .ready
            .entry(entry.task.queue.clone())
            .or_default()
            .insert(order, entry);
        if !settled || to == *from {
            return true;
        }
        Self::emit_queue_depth(&inner, from);
        Self::emit_queue_depth(&inner, &to);
        let wake = inner.wakes.entry(to.clone()).or_default().clone();
        drop(inner);
        tokeira_storage::notify_hint!(
            self.hint_gate.as_ref(),
            wake,
            notify_waiters,
            "activity_poller",
            ResourceKey::Queue(to.clone()),
            vec![
                ResourceKey::Queue(to.clone()),
                ResourceKey::Run(key.run_key)
            ],
            Rediscovery::Pass("DiscoveryPass::run_once".into()),
        );
        true
    }

    /// Take a specific activity out of the ready queue by run key and activity
    /// id, if present.
    ///
    /// The direct-claim counterpart to [`InMemoryBroker::try_claim_workflow_task`],
    /// for routing a known activity to a caller already handling it instead of
    /// via the normal poll path.
    pub async fn try_claim_activity_task(
        &self,
        queue: &QueueKey,
        run_key: RunKey,
        activity_id: &str,
    ) -> Option<(DispatchableActivityTask, Instant)> {
        self.try_claim_activity_offer(queue, run_key, activity_id)
            .await
            .map(|offer| (offer.task, offer.entered_at))
    }

    pub(crate) async fn try_claim_activity_offer(
        &self,
        queue: &QueueKey,
        run_key: RunKey,
        activity_id: &str,
    ) -> Option<crate::runtime::ActivityTaskOffer> {
        let mut inner = self.inner.lock().await;
        self.expire_locked(&mut inner, Instant::now());
        let ready = inner.ready.get_mut(queue)?;
        let removed = ready.remove_where(|task| {
            task.task.run_key == run_key && task.task.activity_id == activity_id
        })?;
        let metric_key =
            demand_observation(&removed.task.queue, WorkerComputeTaskType::Activity, false)
                .map(|observation| observation.queue_key());
        if let Some(order) = removed.task.order {
            inner.ordering.served(&removed.task.queue, order);
        }
        let taken_at = Instant::now();
        inner.last_take_at.insert(queue.clone(), taken_at);
        inner.enqueued.remove(&incarnation(&removed.task));
        let lease = match removed.token {
            Some(token) => Some(inner.offers.take(
                &incarnation(&removed.task),
                token,
                Instant::now(),
                self.capacity_changed.clone(),
            )?),
            None => None,
        };
        inner
            .scaling
            .queue(queue, taken_at)
            .dispatched(activity_priority_key(&removed.task), taken_at);
        Self::emit_queue_depth(&inner, queue);
        drop(inner);
        if let Some(metric_key) = metric_key {
            self.policy.queue_metrics().record_dispatch(metric_key);
        }
        Some(crate::runtime::ActivityTaskOffer {
            request_id: self.identities.next_uuid(),
            task: removed.task,
            execution_home: removed.execution_home,
            entered_at: removed.entered_at,
            _lease: lease,
        })
    }

    /// Enqueue an activity task for delivery.
    ///
    /// Duplicate complete incarnations are suppressed. With queue-home ownership,
    /// a match stays counted while its start is in flight.
    pub async fn publish_activity_task(
        &self,
        task: DispatchableActivityTask,
        metrics: Option<&DeliveryMetrics>,
    ) -> Result<()> {
        self.publish_offer(task, metrics, None).await;
        Ok(())
    }

    async fn publish_offer(
        &self,
        task: DispatchableActivityTask,
        metrics: Option<&DeliveryMetrics>,
        reservation: Option<&mut ActivityOfferReservation>,
    ) -> OfferAdmission {
        if self.queue_homes.is_none() {
            let queue = task.queue.clone();
            runtime_metrics::record_broker_publish(&queue);
            let (mode, scope_generation, config) = self.policy.delivery_inputs(&queue).await;
            let mut inner = self.inner.lock().await;
            inner.ordering.enter_scope(scope_generation);
            if !inner.enqueued.insert(incarnation(&task)) {
                return OfferAdmission::Known;
            }
            Self::count_added(&mut inner, &task);
            let entry = TimestampedActivityTask::new(task, None, None, Instant::now());
            self.enqueue_locked(inner, entry, mode, config.as_ref(), metrics);
            return OfferAdmission::Admitted;
        }
        let now = OffsetDateTime::now_utc();
        let hint = ActivityAdmissionHint {
            execution_home: None,
            dispatch_at: now,
            expires_at: now + time::Duration::seconds(5),
            bytes: crate::ActivityQueueOffer::task_retained_bytes(&task),
        };
        let result = self
            .admit_activity_offer_inner(task, hint, None, now, reservation, metrics, true)
            .await;
        match result {
            crate::ActivityOfferOutcome::Admitted => OfferAdmission::Admitted,
            crate::ActivityOfferOutcome::Known => OfferAdmission::Known,
            crate::ActivityOfferOutcome::NotHome => OfferAdmission::NotHome,
            crate::ActivityOfferOutcome::Expired | crate::ActivityOfferOutcome::NotDue => {
                OfferAdmission::Expired
            }
            crate::ActivityOfferOutcome::Full => OfferAdmission::Full,
        }
    }

    pub(crate) async fn admit_activity_offer(
        &self,
        offer: crate::ActivityQueueOffer,
        home: Option<&QueueHome>,
        source: impl Into<crate::activity_delivery::ActivityAdmissionSource>,
        now_wall: OffsetDateTime,
        reservation: Option<&mut ActivityOfferReservation>,
    ) -> crate::ActivityOfferOutcome {
        let source = source.into();
        let hint = ActivityAdmissionHint {
            execution_home: Some(offer.execution_home),
            dispatch_at: offer.dispatch_at,
            expires_at: offer.expires_at,
            bytes: offer.retained_bytes(),
        };
        // Recovery and discovery read existing work, like the workflow
        // backlog reader (service/matching/pri_task_reader.go:292-303 @ v1.32.0).
        let counts_as_added = !matches!(
            source,
            crate::activity_delivery::ActivityAdmissionSource::Discovery
                | crate::activity_delivery::ActivityAdmissionSource::Origin(
                    crate::activity_delivery::ActivityDeliverySource::Recovery
                )
        );
        let outcome = self
            .admit_activity_offer_inner(
                offer.task,
                hint,
                home,
                now_wall,
                reservation,
                None,
                counts_as_added,
            )
            .await;
        metrics::counter!(crate::metrics::ACTIVITY_OFFER_DELIVERY_TOTAL, "source" => source.label(), "outcome" => match outcome {
            crate::ActivityOfferOutcome::Admitted => "admitted", crate::ActivityOfferOutcome::Known => "known",
            crate::ActivityOfferOutcome::NotHome => "ownership", crate::ActivityOfferOutcome::Full => "capacity",
            crate::ActivityOfferOutcome::Expired => "expired", crate::ActivityOfferOutcome::NotDue => "not_due",
        }).increment(1);
        outcome
    }

    // Each argument belongs to admission, as for the workflow broker's.
    #[allow(clippy::too_many_arguments)]
    async fn admit_activity_offer_inner(
        &self,
        task: DispatchableActivityTask,
        hint: ActivityAdmissionHint,
        captured: Option<&QueueHome>,
        now_wall: OffsetDateTime,
        reservation: Option<&mut ActivityOfferReservation>,
        metrics: Option<&DeliveryMetrics>,
        counts_as_added: bool,
    ) -> crate::ActivityOfferOutcome {
        let observed = Instant::now();

        runtime_metrics::record_broker_publish(&task.queue);
        let queue = task.queue.clone();
        let (mode, scope_generation, config) = self.policy.delivery_inputs(&task.queue).await;
        let mut inner = self.inner.lock().await;
        let now = Instant::now();
        // Mutex/config-cache waits consume retention time too. Arrival cannot
        // renew an absolute deadline merely by waiting behind another handler.
        let now_wall = tokeira_kernel::deadline_after(
            now_wall,
            time::Duration::try_from(now - observed).unwrap_or(time::Duration::MAX),
        );
        self.expire_locked(&mut inner, now);
        inner.ordering.enter_scope(scope_generation);
        let home = if let Some(homes) = &self.queue_homes {
            let Some(home) = homes.local_home(&queue) else {
                return crate::ActivityOfferOutcome::NotHome;
            };
            if !home.valid()
                || captured.is_some_and(|captured| {
                    captured.id != home.id
                        || captured.generation != home.generation
                        || !captured.valid()
                })
            {
                return crate::ActivityOfferOutcome::NotHome;
            }
            home
        } else {
            return crate::ActivityOfferOutcome::NotHome;
        };
        if hint.dispatch_at > now_wall {
            return crate::ActivityOfferOutcome::NotDue;
        }
        if hint.expires_at <= now_wall {
            return crate::ActivityOfferOutcome::Expired;
        }
        let dedupe_key = incarnation(&task);
        if inner.enqueued.contains(&dedupe_key) || inner.offers.contains(&dedupe_key) {
            return crate::ActivityOfferOutcome::Known;
        }
        let deadline = now
            + std::time::Duration::try_from(hint.expires_at - now_wall)
                .unwrap_or_default()
                .min(std::time::Duration::from_secs(5));
        let (outcome, token) = inner.offers.admit_bounded(
            dedupe_key.clone(),
            queue.clone(),
            &home,
            now,
            reservation,
            hint.bytes,
            deadline,
        );
        match outcome {
            OfferAdmission::Admitted => {}
            OfferAdmission::Known => return crate::ActivityOfferOutcome::Known,
            OfferAdmission::NotHome => return crate::ActivityOfferOutcome::NotHome,
            OfferAdmission::Expired => return crate::ActivityOfferOutcome::Expired,
            OfferAdmission::Full => return crate::ActivityOfferOutcome::Full,
        }
        self.watch_locked(&mut inner, &home);
        inner.enqueued.insert(dedupe_key);
        if counts_as_added {
            Self::count_added(&mut inner, &task);
        }
        let entry = TimestampedActivityTask::new(
            task,
            hint.execution_home,
            token,
            created_at(now, now_wall, hint.dispatch_at),
        );
        self.enqueue_locked(inner, entry, mode, config.as_ref(), metrics);
        crate::ActivityOfferOutcome::Admitted
    }

    /// The unmanaged fixture path and bounded path retain the same ordering and
    /// observation semantics, without sharing lifetime or admission accounting.
    fn enqueue_locked(
        &self,
        mut inner: tokio::sync::MutexGuard<'_, ActivityBrokerState>,
        mut entry: TimestampedActivityTask,
        mode: crate::DeliveryMode,
        config: Option<&TaskQueueConfigEntry>,
        metrics: Option<&DeliveryMetrics>,
    ) {
        let task = &mut entry.task;
        let queue = task.queue.clone();
        let order = match task.order {
            Some(order) => inner.ordering.preserve(order),
            None => inner
                .ordering
                .assign(&task.queue, task.priority.as_ref(), false, config, mode),
        };
        task.order = Some(order);
        let has_waiter = inner
            .waiter_counts
            .get(&task.queue)
            .is_some_and(|count| count.load(Ordering::Relaxed) > 0);
        let observation =
            demand_observation(&task.queue, WorkerComputeTaskType::Activity, has_waiter);
        if let Some(metrics) = metrics {
            if has_waiter {
                metrics.record_sync_match(&task.queue);
            } else {
                metrics.record_non_sync_match(&task.queue);
            }
        }

        #[cfg(any(test, feature = "test-support"))]
        let hint_work = self.hint_gate.as_ref().map(|_| {
            vec![
                ResourceKey::Queue(queue.clone()),
                ResourceKey::Run(task.run_key),
            ]
        });
        inner
            .ready
            .entry(queue.clone())
            .or_default()
            .insert(order, entry);
        Self::emit_queue_depth(&inner, &queue);
        let wake = inner.wakes.entry(queue).or_default().clone();
        drop(inner);
        if let Some(observation) = observation {
            self.policy
                .queue_metrics()
                .record_add(observation.queue_key());
            let _ = self.policy.observation_sink().try_observe(observation);
        }
        tokeira_storage::notify_hint!(
            self.hint_gate.as_ref(),
            wake,
            notify_waiters,
            "activity_poller",
            hint_work.as_ref().expect("gate retained resources")[0].clone(),
            hint_work.expect("gate retained resources"),
            Rediscovery::Pass("DiscoveryPass::run_once".into()),
        );
    }

    /// Long-poll for an activity task on `queue`.
    ///
    /// Holds until a task for `queue` is available or `wait_for` elapses. As with
    /// the workflow polls, wakeups are per-queue and a wake is a hint to
    /// re-check, not a reason to return empty early (see the module's "Per-queue
    /// wake pattern").
    pub async fn poll_activity_task(
        &self,
        queue: &QueueKey,
        wait_for: Duration,
    ) -> Result<Option<(DispatchableActivityTask, Instant)>> {
        self.poll_activity_task_for_worker(queue, &WorkerIdentity(String::new()), wait_for)
            .await
    }

    /// Long-poll with worker-shutdown fencing.
    pub async fn poll_activity_task_for_worker(
        &self,
        queue: &QueueKey,
        worker: &WorkerIdentity,
        wait_for: Duration,
    ) -> Result<Option<(DispatchableActivityTask, Instant)>> {
        Ok(self
            .poll_activity_offer_for_worker(queue, worker, wait_for)
            .await?
            .map(|offer| (offer.task, offer.entered_at)))
    }

    pub(crate) async fn poll_activity_offer_for_worker(
        &self,
        queue: &QueueKey,
        worker: &WorkerIdentity,
        wait_for: Duration,
    ) -> Result<Option<crate::runtime::ActivityTaskOffer>> {
        self.poll_activity_offer_until_woken(queue, worker, wait_for, std::future::pending())
            .await
    }

    /// End an empty offer wait when another activity source becomes pollable.
    /// Acquiring an offer is never raced against the wake: `try_take` can reserve
    /// a rate slot and lease, so it must finish before the wake is considered.
    pub(crate) async fn poll_activity_offer_until_woken(
        &self,
        queue: &QueueKey,
        worker: &WorkerIdentity,
        wait_for: Duration,
        wake_other: impl std::future::Future<Output = ()> + Send,
    ) -> Result<Option<crate::runtime::ActivityTaskOffer>> {
        tokio::pin!(wake_other);
        // This try of the poll began here; see `InMemoryBroker::poll_workflow_inner`.
        let began = Instant::now();
        if self.is_denied(queue, worker).await {
            return Ok(None);
        }
        match self.try_take(queue, began).await? {
            ActivityTakeOutcome::Ready(task) => return Ok(Some(task)),
            ActivityTakeOutcome::WaitUntil(_)
            | ActivityTakeOutcome::Blocked
            | ActivityTakeOutcome::Empty => {}
        }

        let _waiter = self.increment_waiter(queue).await;
        let wake = self.queue_wake(queue).await;
        let config_store = self.policy.config_store();
        let config_changed = config_store.changed(&activity_config_key(queue));
        let deadline = Instant::now() + wait_for;

        loop {
            // Enable before the re-check so a publish racing it still wakes us.
            let notified = wake.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            let changed = config_changed.notified();
            tokio::pin!(changed);
            changed.as_mut().enable();

            if self.is_denied(queue, worker).await {
                break Ok(None);
            }
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                break Ok(None);
            }
            let rate_wait = match self.try_take(queue, began).await? {
                ActivityTakeOutcome::Ready(task) => break Ok(Some(task)),
                ActivityTakeOutcome::WaitUntil(eligible_at) => {
                    eligible_at.saturating_duration_since(Instant::now())
                }
                ActivityTakeOutcome::Blocked | ActivityTakeOutcome::Empty => remaining,
            };
            crate::scheduled_select::scheduled_select! { self.hint_tasks.is_scheduled();
                _ = &mut wake_other => break Ok(None),
                _ = notified.as_mut() => {}
                _ = changed.as_mut() => {}
                _ = tokio::time::sleep(rate_wait.min(remaining)) => {}
            }
        }
    }

    /// Cancel current and reject future activity polls for a shutting-down
    /// worker identity on a task-queue family.
    pub async fn deny_worker(
        &self,
        namespace_id: NamespaceId,
        task_queue: TaskQueueName,
        worker: WorkerIdentity,
    ) {
        let mut inner = self.inner.lock().await;
        inner
            .denied_workers
            .insert(namespace_id, task_queue, worker);
        self.wake_every_poll(inner);
    }

    /// [`InMemoryBroker::stop_polls`] for the activity polls. A poll that holds
    /// an offer goes on to start it.
    pub async fn stop_polls(&self) {
        let mut inner = self.inner.lock().await;
        inner.polls_stopped = true;
        self.wake_every_poll(inner);
    }

    /// See [`InMemoryBroker::wake_every_poll`].
    fn wake_every_poll(&self, inner: tokio::sync::MutexGuard<'_, ActivityBrokerState>) {
        let mut wakes: Vec<_> = inner.wakes.iter().collect();
        let in_order = inner.polls_stopped;
        #[cfg(feature = "test-support")]
        let in_order = in_order || self.hint_tasks.is_scheduled();
        if in_order {
            wakes.sort_by(|(a, _), (b, _)| compare_queues(a, b));
        }
        let wakes: Vec<_> = wakes.into_iter().map(|(_, wake)| wake.clone()).collect();
        drop(inner);
        for wake in wakes {
            wake.notify_waiters();
        }
    }

    async fn is_denied(&self, queue: &QueueKey, worker: &WorkerIdentity) -> bool {
        self.inner.lock().await.denies(queue, worker)
    }

    /// Per-queue wake handle, created on first use.
    async fn queue_wake(&self, queue: &QueueKey) -> Arc<Notify> {
        self.inner
            .lock()
            .await
            .wakes
            .entry(queue.clone())
            .or_default()
            .clone()
    }

    pub async fn queues_with_waiters(&self) -> HashSet<QueueKey> {
        self.inner
            .lock()
            .await
            .waiter_counts
            .iter()
            .filter_map(|(queue, count)| {
                (count.load(Ordering::Relaxed) > 0).then_some(queue.clone())
            })
            .collect()
    }

    #[cfg(test)]
    pub(crate) async fn take_expired(
        &self,
        grace_window: Duration,
    ) -> Vec<TimestampedActivityTask> {
        let mut inner = self.inner.lock().await;
        let active_queues: HashSet<_> = inner
            .last_take_at
            .iter()
            .filter_map(|(queue, taken_at)| {
                (taken_at.elapsed() < grace_window).then_some(queue.clone())
            })
            .chain(inner.waiter_counts.iter().filter_map(|(queue, count)| {
                (count.load(Ordering::Relaxed) > 0).then_some(queue.clone())
            }))
            .collect();
        let mut expired = Vec::new();
        let mut dedupe_keys = Vec::new();
        for (queue, ready) in inner.ready.iter_mut() {
            if active_queues.contains(queue) {
                continue;
            }
            while let Some(entry) =
                ready.remove_where(|entry| entry.entered_at.elapsed() >= grace_window)
            {
                dedupe_keys.push((incarnation(&entry.task), entry.token));
                expired.push(entry);
            }
        }
        for (key, token) in dedupe_keys {
            inner.enqueued.remove(&key);
            inner.offers.remove_ready(&key, token);
        }
        expired
    }

    async fn try_take(&self, queue: &QueueKey, began: Instant) -> Result<ActivityTakeOutcome> {
        let config_key = activity_config_key(queue);
        let config = self
            .policy
            .config_store()
            .get(&config_key)
            .await
            .expect("hydrated task-queue cache reads are infallible");
        let mut inner = self.inner.lock().await;
        self.expire_locked(&mut inner, Instant::now());
        let Some(candidate) = inner.ready.get(queue).and_then(OrderedReady::front) else {
            Self::emit_queue_depth(&inner, queue);
            return Ok(ActivityTakeOutcome::Empty);
        };
        let effective = effective_priority(candidate.task.priority.as_ref(), config.as_ref());
        let now = inner.rate_origin.elapsed();
        let eligibility = inner
            .rate_limits
            .inspect(&config_key, &effective, config.as_ref(), now);
        let ready = inner
            .ready
            .get_mut(queue)
            .expect("candidate is still locked");
        // A poll and a ready candidate must coincide. Merely setting a
        // limit is not a delayed match (service/matching/matcher_data.go:530-548 @ v1.32.0).
        match eligibility {
            DispatchEligibility::Blocked => {
                let at = Instant::now();
                inner.scaling.queue(queue, at).limited(at);
                return Ok(ActivityTakeOutcome::Blocked);
            }
            DispatchEligibility::At(offset) => {
                let at = Instant::now();
                inner.scaling.queue(queue, at).limited(at);
                return Ok(ActivityTakeOutcome::WaitUntil(inner.rate_origin + offset));
            }
            DispatchEligibility::Ready => {}
        }
        let task = ready.pop_front();
        let metric_key = task.as_ref().and_then(|task| {
            demand_observation(&task.task.queue, WorkerComputeTaskType::Activity, false)
                .map(|observation| observation.queue_key())
        });
        if let Some(task) = &task {
            if let Some(order) = task.task.order {
                inner.ordering.served(&task.task.queue, order);
            }
            inner
                .rate_limits
                .consume(&config_key, &effective, config.as_ref(), now);
            inner.enqueued.remove(&incarnation(&task.task));
            let taken_at = Instant::now();
            inner.last_take_at.insert(queue.clone(), taken_at);
        }
        Self::emit_queue_depth(&inner, queue);
        let outcome = task.map_or(ActivityTakeOutcome::Empty, |task| {
            let lease = match task.token {
                Some(token) => match inner.offers.take(
                    &incarnation(&task.task),
                    token,
                    Instant::now(),
                    self.capacity_changed.clone(),
                ) {
                    Some(lease) => Some(lease),
                    None => return ActivityTakeOutcome::Empty,
                },
                None => None,
            };
            // An expired offer can fail the lease check even after removal.
            // Count only tasks the poller actually receives.
            let at = Instant::now();
            inner
                .scaling
                .queue(queue, at)
                .dispatched(activity_priority_key(&task.task), at);
            poller_scaling::record_poll_match(began, at, || {
                let age = |created_at| at.saturating_duration_since(created_at);
                let mut backlog = inner.ready.sample(queue, age);
                backlog
                    .of(task.source)
                    .add(task.priority_key(), 1, age(task.created_at));
                backlog
            });
            ActivityTakeOutcome::Ready(crate::runtime::ActivityTaskOffer {
                request_id: self.identities.next_uuid(),
                task: task.task,
                execution_home: task.execution_home,
                entered_at: task.entered_at,
                _lease: lease,
            })
        });
        drop(inner);
        if let Some(metric_key) = metric_key {
            self.policy.queue_metrics().record_dispatch(metric_key);
        }
        Ok(outcome)
    }

    async fn increment_waiter(&self, queue: &QueueKey) -> ActivityWaiter {
        let mut inner = self.inner.lock().await;
        inner
            .waiter_counts
            .retain(|_, count| count.load(Ordering::Relaxed) != 0);
        let counter = inner
            .waiter_counts
            .entry(queue.clone())
            .or_default()
            .clone();
        counter.fetch_add(1, Ordering::Relaxed);
        ActivityWaiter(counter)
    }

    /// Remove all not-yet-delivered activity tasks for a deleted run.
    pub async fn remove_run(&self, run_key: RunKey) {
        let mut inner = self.inner.lock().await;
        inner.offers.remove_run(run_key);
        for ready in inner.ready.values_mut() {
            ready.retain(|entry| entry.task.run_key != run_key);
        }
        inner
            .enqueued
            .retain(|candidate| candidate.run_key != run_key);
        let queues = inner.ready.keys().cloned().collect::<Vec<_>>();
        inner.ready.retain(|ready| !ready.is_empty());
        for queue in queues {
            Self::emit_queue_depth(&inner, &queue);
        }
    }
}

fn activity_config_key(queue: &QueueKey) -> TaskQueueConfigKey {
    TaskQueueConfigKey {
        namespace_id: queue.namespace_id,
        task_queue: queue.task_queue.clone(),
        kind: TaskQueueConfigKind::Activity,
    }
}

/// Full physical queue order, for the places where a fixture or a simulated node
/// shows the order in which it goes through a set of queues.
pub(crate) fn compare_queues(a: &QueueKey, b: &QueueKey) -> std::cmp::Ordering {
    (
        a.namespace_id,
        &a.task_queue.0,
        a.task_kind as u8,
        a.deployment.as_ref().map(|v| &v.0),
        a.build_id.as_ref().map(|v| &v.0),
    )
        .cmp(&(
            b.namespace_id,
            &b.task_queue.0,
            b.task_kind as u8,
            b.deployment.as_ref().map(|v| &v.0),
            b.build_id.as_ref().map(|v| &v.0),
        ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        ChannelDemandObservationSink, DeliveryMode, NexusQueueKey, NexusTaskBroker,
        NexusTaskRequest, QueryTask, TaskQueueConfigMetadata,
    };
    use proptest::prelude::*;
    use time::Duration as TimeDuration;
    use tokeira_types::{
        BuildId, DeploymentId, NamespaceId, Payloads, TaskKind, TaskQueueName, WorkerTaskClass,
        WorkerTaskOrigin,
    };
    use tokio::sync::{mpsc, oneshot};
    use uuid::Uuid;

    fn arb_small_string() -> impl Strategy<Value = String> {
        prop::collection::vec(prop::char::range('a', 'z'), 1..8)
            .prop_map(|chars| chars.into_iter().collect())
    }

    fn activity_queue(name: &str) -> QueueKey {
        QueueKey {
            namespace_id: NamespaceId::new(),
            task_queue: TaskQueueName(name.to_string()),
            task_kind: TaskKind::Activity,
            deployment: None,
            build_id: None,
        }
    }

    fn activity_task(queue: QueueKey) -> DispatchableActivityTask {
        DispatchableActivityTask {
            run_key: RunKey::new(),
            queue,
            activity_id: "activity-1".to_string(),
            schedule_event_id: 7,
            attempt: 1,
            dispatch_revision: 0,
            stamp: 0,
            priority: None,
            order: None,
        }
    }

    fn workflow_queue(name: &str, deployment: Option<&str>, build_id: Option<&str>) -> QueueKey {
        QueueKey {
            namespace_id: NamespaceId::new(),
            task_queue: TaskQueueName(name.to_string()),
            task_kind: TaskKind::Workflow,
            deployment: deployment.map(|value| DeploymentId(value.to_string())),
            build_id: build_id.map(|value| BuildId(value.to_string())),
        }
    }

    fn query_origin(queue: &QueueKey) -> WorkerTaskOrigin {
        WorkerTaskOrigin::from_queue_key(queue, queue.task_queue.clone(), WorkerTaskClass::Query)
    }

    fn workflow_task(queue: QueueKey) -> DispatchableWorkflowTask {
        DispatchableWorkflowTask {
            run_key: RunKey::new(),
            queue,
            logical_seq: LogicalTaskSeq::ONE,
            sticky_preferred: None,
            normal_queue: None,
            sticky_deadline: None,
            priority: None,
            order: None,
        }
    }

    struct FixedDeliveryMode(DeliveryMode);

    impl DeliveryModeProvider for FixedDeliveryMode {
        fn mode_for(&self, _queue: &QueueKey) -> DeliveryMode {
            self.0
        }
    }

    fn set_activity_mode(broker: &InMemoryActivityBroker, mode: DeliveryMode) {
        *broker
            .policy
            .mode_provider
            .write()
            .expect("delivery mode provider lock poisoned") = Arc::new(FixedDeliveryMode(mode));
    }

    fn priority(key: i32, fairness_key: &str, fairness_weight: f32) -> tokeira_kernel::Priority {
        tokeira_kernel::Priority {
            priority_key: key,
            fairness_key: fairness_key.to_string(),
            fairness_weight,
        }
    }

    fn named_activity_task(
        queue: &QueueKey,
        activity_id: impl Into<String>,
        priority: tokeira_kernel::Priority,
    ) -> DispatchableActivityTask {
        DispatchableActivityTask {
            activity_id: activity_id.into(),
            priority: Some(priority),
            ..activity_task(queue.clone())
        }
    }

    #[derive(Debug)]
    struct PolicyHome(crate::discovery::QueueHome);

    impl crate::discovery::QueueHomeProvider for PolicyHome {
        fn local_home(&self, _queue: &QueueKey) -> Option<crate::discovery::QueueHome> {
            (!self.0.cancel.is_cancelled()).then(|| self.0.clone())
        }
    }

    // Feature: activity-dispatch, Property 11
    // Bounded canonical admission preserves existing priority/fairness/rate choices and retires on shutdown.
    proptest! {
        #![proptest_config(ProptestConfig::with_cases(100))]
        #[test]
        fn activity_discovery_preserves_broker_delivery_policy(
            priorities in prop::collection::vec(1i32..6, 2..60),
            fairness in any::<bool>(), priority_enabled in any::<bool>(),
            stop_after in 0usize..60,
        ) {
            tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap().block_on(async {
                let queue = activity_queue("policy-preservation");
                let home = PolicyHome(crate::discovery::QueueHome { id: tokeira_types::ShardId(0), generation: 7, cancel: tokio_util::sync::CancellationToken::new(), deadline: Default::default() });
                let stop = home.0.cancel.clone();
                let bounded = InMemoryActivityBroker::with_discovery(Arc::new(home));
                let existing = InMemoryActivityBroker::default();
                let mode = DeliveryMode { priority_enabled, fairness_enabled: fairness, auto_enable: false };
                let store = Arc::new(crate::RepositoryBackedTaskQueueConfigStore::new(Arc::new(tokeira_storage::InMemoryStore::default())));
                store.hydrate().await.unwrap();
                let key = activity_config_key(&queue);
                let metadata = TaskQueueConfigMetadata { reason: "property".into(), update_identity: "property".into(), update_time: OffsetDateTime::UNIX_EPOCH };
                store.apply(key.clone(), crate::TaskQueueConfigPatch { queue_rate_limit: crate::TaskQueueConfigFieldPatch::Set((Some(0.0), metadata.clone())), ..Default::default() }, 1000).await.unwrap();
                for broker in [&bounded, &existing] {
                    set_activity_mode(broker, mode);
                    broker.set_task_queue_config_store(store.clone());
                    for (index, band) in priorities.iter().enumerate() {
                        let task = named_activity_task(&queue, index.to_string(), priority(*band, if index % 2 == 0 { "heavy" } else { "light" }, if index % 2 == 0 { 2.0 } else { 1.0 }));
                        broker.publish_activity_task(task.clone(), None).await.unwrap();
                        broker.publish_activity_task(task, None).await.unwrap();
                    }
                    assert!(broker.poll_activity_task(&queue, Duration::ZERO).await.unwrap().is_none());
                    assert_eq!(broker.backlog_stats(&queue).await.count, priorities.len());
                }
                store.apply(key, crate::TaskQueueConfigPatch { queue_rate_limit: crate::TaskQueueConfigFieldPatch::Set((None, metadata)), ..Default::default() }, 1000).await.unwrap();
                let mut seen = HashSet::new();
                let mut previous = 0;
                for _ in 0..stop_after.min(priorities.len()) {
                    let old = existing.poll_activity_task(&queue, Duration::ZERO).await.unwrap().unwrap().0;
                    let new = bounded.poll_activity_task(&queue, Duration::ZERO).await.unwrap().unwrap().0;
                    assert_eq!(new.activity_id, old.activity_id);
                    let index = new.activity_id.parse::<usize>().unwrap();
                    assert!(seen.insert(index));
                    if priority_enabled { assert!(priorities[index] >= previous); previous = priorities[index]; }
                }
                stop.cancel();
                assert!(bounded.poll_activity_task(&queue, Duration::ZERO).await.unwrap().is_none());
                assert_eq!(bounded.backlog_stats(&queue).await.count, 0);
            });
        }
    }

    #[tokio::test(start_paused = true)]
    async fn worker_rate_limit_requires_ready_work_during_the_wait() {
        let broker = InMemoryActivityBroker::default();
        let queue = activity_queue("worker-limit");
        let observation = broker.observe_worker_rate_limit(&queue);
        tokio::pin!(observation);
        tokio::select! {
            biased;
            () = &mut observation => panic!("empty queue reported a delay"),
            () = std::future::ready(()) => {}
        }
        broker
            .publish_activity_task(activity_task(queue.clone()), None)
            .await
            .unwrap();
        observation.await;
        tokio::time::advance(Duration::from_secs(1)).await;
        assert!(broker.backlog_stats(&queue).await.rate_limiting_active);
        tokio::time::advance(Duration::from_secs(34)).await;
        assert!(!broker.backlog_stats(&queue).await.rate_limiting_active);
    }

    #[tokio::test(start_paused = true)]
    async fn a_delayed_activity_match_marks_every_priority() {
        let rate = crate::TaskQueueConfigFieldPatch::Set((
            Some(1.0),
            TaskQueueConfigMetadata {
                reason: "pacing".into(),
                update_identity: "operator".into(),
                update_time: OffsetDateTime::UNIX_EPOCH,
            },
        ));
        for patch in [
            crate::TaskQueueConfigPatch {
                queue_rate_limit: rate.clone(),
                ..Default::default()
            },
            crate::TaskQueueConfigPatch {
                fairness_key_rate_limit_default: rate,
                ..Default::default()
            },
        ] {
            let broker = InMemoryActivityBroker::default();
            let queue = activity_queue("rate-limited");
            let store = Arc::new(InMemoryTaskQueueConfigStore::default());
            broker.set_task_queue_config_store(store.clone());
            store
                .apply(activity_config_key(&queue), patch, 1_000)
                .await
                .unwrap();
            for i in 0..10 {
                let task =
                    named_activity_task(&queue, i.to_string(), priority(1 + i % 2, "tenant", 1.0));
                broker
                    .publish_activity_task(task.clone(), None)
                    .await
                    .unwrap();
                broker.publish_activity_task(task, None).await.unwrap();
            }
            tokio::time::advance(Duration::from_secs(1)).await;
            assert!(!broker.backlog_stats(&queue).await.rate_limiting_active);
            assert!(
                broker
                    .poll_activity_task(&queue, Duration::ZERO)
                    .await
                    .unwrap()
                    .is_some()
            );
            assert!(
                broker
                    .poll_activity_task(&queue, Duration::ZERO)
                    .await
                    .unwrap()
                    .is_none()
            );
            let bands = broker.backlog_stats_by_priority(&queue).await;
            assert_eq!(bands.len(), 2);
            assert!(
                bands
                    .values()
                    .all(|band| band.rate_limiting_active && band.add_rate == 5.0)
            );
            let total = broker.backlog_stats(&queue).await;
            assert_eq!(
                (total.count, total.add_rate, total.dispatch_rate),
                (9, 10.0, 1.0)
            );
            assert!(total.rate_limiting_active);
        }
    }

    #[tokio::test]
    async fn drained_activity_queue_retains_its_zero_count_priority_band() {
        let broker = InMemoryActivityBroker::default();
        let queue = activity_queue("drained-priority");
        broker
            .publish_activity_task(
                named_activity_task(&queue, "activity", priority(3, "", 0.0)),
                None,
            )
            .await
            .expect("publish activity");

        let stats = broker.backlog_stats_by_priority(&queue).await;
        assert_eq!(stats.get(&3).map(|band| band.count), Some(1));
        assert!(
            broker
                .poll_activity_task(&queue, Duration::ZERO)
                .await
                .expect("poll activity")
                .is_some()
        );

        let drained = broker.backlog_stats_by_priority(&queue).await;
        assert_eq!(drained[&3].count, 0);
        assert_eq!(drained[&3].oldest_age, Duration::ZERO);
        assert!(drained[&3].add_rate > 0.0);
        assert_eq!(drained[&3].add_rate, drained[&3].dispatch_rate);
    }

    /// Take every activity that waits on `to`'s task queue there.
    async fn move_waiting_activities(broker: &InMemoryActivityBroker, to: &QueueKey) {
        let waiting = broker
            .waiting_under_old_routing(to, 1, ActivityRouting::default)
            .await
            .expect("the first listing decides");
        assert!(!waiting.is_empty());
        for task in &waiting {
            assert!(broker.settle_waiting_task(task, (to.clone(), 0), 1).await);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_delay_before_the_first_dispatch_marks_only_real_activity_bands() {
        let broker = InMemoryActivityBroker::default();
        let source = activity_queue("promoted");
        let target = QueueKey {
            deployment: Some(DeploymentId("orders".into())),
            build_id: Some(BuildId("blue".into())),
            ..source.clone()
        };
        let task = activity_task(source);
        broker.publish_activity_task(task, None).await.unwrap();
        move_waiting_activities(&broker, &target).await;
        broker.observe_worker_rate_limit(&target).await;
        tokio::time::advance(Duration::from_secs(1)).await;
        let ready = broker.backlog_stats_by_priority(&target).await;
        assert_eq!(ready[&3].count, 1);
        assert!(ready[&3].rate_limiting_active);
        assert!(
            broker
                .poll_activity_task(&target, Duration::ZERO)
                .await
                .unwrap()
                .is_some()
        );
        tokio::time::advance(Duration::from_secs(1)).await;
        let drained = broker.backlog_stats_by_priority(&target).await;
        assert_eq!(drained[&3].dispatch_rate, 1.0);
        assert!(drained[&3].rate_limiting_active);
    }

    #[tokio::test]
    async fn activity_migration_retains_the_source_queue_priority_band() {
        let broker = InMemoryActivityBroker::default();
        let source = activity_queue("migrated-priority");
        let target = QueueKey {
            deployment: Some(DeploymentId("payments".into())),
            build_id: Some(BuildId("build-a".into())),
            ..source.clone()
        };
        let task = named_activity_task(&source, "activity", priority(3, "", 0.0));
        broker
            .publish_activity_task(task, None)
            .await
            .expect("publish activity");
        move_waiting_activities(&broker, &target).await;
        assert!(
            broker
                .poll_activity_task(&target, Duration::ZERO)
                .await
                .expect("poll migrated activity")
                .is_some()
        );

        let source_stats = broker.backlog_stats_by_priority(&source).await;
        assert_eq!(source_stats[&3].count, 0);
        assert!(source_stats[&3].add_rate > 0.0);
        assert_eq!(source_stats[&3].dispatch_rate, 0.0);
        let destination = broker.backlog_stats(&target).await;
        assert_eq!(destination.add_rate, 0.0);
        assert!(destination.dispatch_rate > 0.0);
    }

    #[tokio::test]
    async fn drained_workflow_queue_retains_its_zero_count_priority_band() {
        let broker = InMemoryBroker::default();
        let queue = workflow_queue("drained-priority", None, None);
        broker
            .publish_workflow_task(
                DispatchableWorkflowTask {
                    priority: Some(priority(2, "", 0.0)),
                    ..workflow_task(queue.clone())
                },
                None,
            )
            .await;
        assert_eq!(
            broker
                .backlog_stats_by_priority(&queue)
                .await
                .get(&2)
                .map(|band| band.count),
            Some(1)
        );
        assert!(
            broker
                .poll_workflow_activation(
                    &queue,
                    None,
                    &WorkerIdentity("worker".into()),
                    Duration::ZERO,
                )
                .await
                .expect("poll workflow")
                .is_some()
        );

        let drained = broker.backlog_stats_by_priority(&queue).await;
        assert_eq!(drained[&2].count, 0);
        assert_eq!(drained[&2].oldest_age, Duration::ZERO);
        assert!(drained[&2].add_rate > 0.0);
        assert_eq!(drained[&2].add_rate, drained[&2].dispatch_rate);
    }

    #[tokio::test]
    async fn priority_bands_precede_fifo_and_disabled_mode_is_global_fifo() {
        let queue = activity_queue("priority-order");
        let broker = InMemoryActivityBroker::default();
        for task in [
            named_activity_task(&queue, "low", priority(5, "", 0.0)),
            named_activity_task(&queue, "high-1", priority(1, "", 0.0)),
            named_activity_task(&queue, "default", priority(0, "", 0.0)),
            named_activity_task(&queue, "high-2", priority(1, "", 0.0)),
        ] {
            broker
                .publish_activity_task(task, None)
                .await
                .expect("publish");
        }
        let mut ordered = Vec::new();
        for _ in 0..4 {
            ordered.push(
                broker
                    .poll_activity_task(&queue, Duration::ZERO)
                    .await
                    .expect("poll")
                    .expect("ready task")
                    .0
                    .activity_id,
            );
        }
        assert_eq!(ordered, ["high-1", "high-2", "default", "low"]);

        let fifo = InMemoryActivityBroker::default();
        set_activity_mode(
            &fifo,
            DeliveryMode {
                priority_enabled: false,
                fairness_enabled: false,
                auto_enable: false,
            },
        );
        for task in [
            named_activity_task(&queue, "low-first", priority(5, "", 0.0)),
            named_activity_task(&queue, "high-second", priority(1, "", 0.0)),
        ] {
            fifo.publish_activity_task(task, None)
                .await
                .expect("publish");
        }
        let first = fifo
            .poll_activity_task(&queue, Duration::ZERO)
            .await
            .expect("poll")
            .expect("ready task")
            .0;
        let second = fifo
            .poll_activity_task(&queue, Duration::ZERO)
            .await
            .expect("poll")
            .expect("ready task")
            .0;
        assert_eq!(
            (first.activity_id, second.activity_id),
            ("low-first".into(), "high-second".into())
        );
    }

    #[tokio::test]
    async fn unavailable_observation_sinks_preserve_dedupe_and_priority_order() {
        let queue = QueueKey {
            deployment: Some(DeploymentId("payments".to_owned())),
            build_id: Some(BuildId("build-a".to_owned())),
            ..activity_queue("observation-isolation")
        };
        let broker = InMemoryActivityBroker::default();
        let (sender, _blocked_receiver) = mpsc::channel(1);
        let sink = Arc::new(ChannelDemandObservationSink::new(sender));
        assert_eq!(
            sink.try_observe(DemandObservation {
                namespace_id: queue.namespace_id,
                task_queue: queue.task_queue.clone(),
                task_type: WorkerComputeTaskType::Activity,
                deployment_name: queue.deployment.clone().expect("deployment"),
                build_id: queue.build_id.clone().expect("build ID"),
                match_kind: DemandMatchKind::NoSync,
            }),
            crate::ObserveResult::Accepted
        );
        broker.set_demand_observation_sink(sink);

        let low = named_activity_task(&queue, "low", priority(5, "", 0.0));
        let high = named_activity_task(&queue, "high", priority(1, "", 0.0));
        broker
            .publish_activity_task(low.clone(), None)
            .await
            .expect("full sink cannot fail publication");
        broker
            .publish_activity_task(high.clone(), None)
            .await
            .expect("full sink cannot fail publication");
        broker
            .publish_activity_task(high, None)
            .await
            .expect("full sink cannot change dedupe");

        let first = broker
            .poll_activity_task(&queue, Duration::ZERO)
            .await
            .expect("poll")
            .expect("high priority task")
            .0;
        let second = broker
            .poll_activity_task(&queue, Duration::ZERO)
            .await
            .expect("poll")
            .expect("low priority task")
            .0;
        assert_eq!([first.activity_id, second.activity_id], ["high", "low"]);
        assert!(
            broker
                .poll_activity_task(&queue, Duration::ZERO)
                .await
                .expect("poll")
                .is_none(),
            "duplicate publication must remain suppressed"
        );

        let closed_broker = InMemoryActivityBroker::default();
        let (sender, receiver) = mpsc::channel(1);
        drop(receiver);
        closed_broker
            .set_demand_observation_sink(Arc::new(ChannelDemandObservationSink::new(sender)));
        let closed_task = named_activity_task(&queue, "closed", priority(3, "", 0.0));
        closed_broker
            .publish_activity_task(closed_task.clone(), None)
            .await
            .expect("closed sink cannot fail publication");
        assert_eq!(
            closed_broker
                .poll_activity_task(&queue, Duration::ZERO)
                .await
                .expect("poll")
                .map(|entry| entry.0),
            Some(closed_task)
        );

        let disabled_broker = InMemoryActivityBroker::default();
        let disabled_task = named_activity_task(&queue, "disabled", priority(3, "", 0.0));
        disabled_broker
            .publish_activity_task(disabled_task.clone(), None)
            .await
            .expect("disabled sink cannot fail publication");
        assert_eq!(
            disabled_broker
                .poll_activity_task(&queue, Duration::ZERO)
                .await
                .expect("poll")
                .map(|entry| entry.0),
            Some(disabled_task)
        );
    }

    #[tokio::test]
    async fn sticky_affinity_wins_only_among_equal_or_lower_normal_priority() {
        let broker = InMemoryBroker::default();
        let namespace_id = NamespaceId::new();
        let sticky = QueueKey {
            namespace_id,
            task_queue: TaskQueueName("sticky".to_string()),
            task_kind: TaskKind::Workflow,
            deployment: None,
            build_id: None,
        };
        let normal = QueueKey {
            task_queue: TaskQueueName("normal".to_string()),
            ..sticky.clone()
        };
        let worker = WorkerIdentity("sticky-worker".to_string());
        broker
            .inner
            .lock()
            .await
            .poller_observations
            .insert((sticky.clone(), worker.clone()), Instant::now());

        let sticky_task = DispatchableWorkflowTask {
            sticky_preferred: Some(worker.clone()),
            normal_queue: Some(normal.clone()),
            sticky_deadline: Some(OffsetDateTime::now_utc() + TimeDuration::minutes(1)),
            priority: Some(priority(3, "", 0.0)),
            ..workflow_task(sticky.clone())
        };
        broker.publish_workflow_task(sticky_task, None).await;
        broker
            .publish_workflow_task(
                DispatchableWorkflowTask {
                    priority: Some(priority(1, "", 0.0)),
                    ..workflow_task(normal.clone())
                },
                None,
            )
            .await;
        broker
            .publish_workflow_task(
                DispatchableWorkflowTask {
                    priority: Some(priority(5, "", 0.0)),
                    ..workflow_task(normal.clone())
                },
                None,
            )
            .await;

        assert_eq!(
            broker
                .sticky_backlog_stats_by_priority(&sticky)
                .await
                .get(&3)
                .map(|stats| stats.count),
            Some(1)
        );
        assert_eq!(broker.backlog_stats(&sticky).await.count, 0);
        assert_eq!(broker.backlog_stats(&normal).await.count, 2);

        let first = broker
            .poll_workflow_activation(&sticky, Some(&normal), &worker, Duration::ZERO)
            .await
            .expect("poll")
            .expect("ready task");
        let second = broker
            .poll_workflow_activation(&sticky, Some(&normal), &worker, Duration::ZERO)
            .await
            .expect("poll")
            .expect("ready task");
        let third = broker
            .poll_workflow_activation(&sticky, Some(&normal), &worker, Duration::ZERO)
            .await
            .expect("poll")
            .expect("ready task");
        let priorities = [first, second, third].map(|result| {
            result
                .into_queued()
                .expect("queued workflow task")
                .0
                .priority
                .expect("priority")
                .priority_key
        });
        assert_eq!(priorities, [1, 3, 5]);
    }

    #[tokio::test]
    async fn weighted_fairness_tends_to_one_to_one_and_two_to_one_and_is_work_conserving() {
        let queue = activity_queue("weighted");
        let mode = DeliveryMode {
            priority_enabled: true,
            fairness_enabled: true,
            auto_enable: false,
        };

        let equal = InMemoryActivityBroker::default();
        set_activity_mode(&equal, mode);
        for index in 0..20 {
            equal
                .publish_activity_task(
                    named_activity_task(&queue, format!("a-{index}"), priority(3, "a", 1.0)),
                    None,
                )
                .await
                .expect("publish");
        }
        for index in 0..20 {
            equal
                .publish_activity_task(
                    named_activity_task(&queue, format!("b-{index}"), priority(3, "b", 1.0)),
                    None,
                )
                .await
                .expect("publish");
        }
        let mut equal_counts = (0, 0);
        for _ in 0..20 {
            let id = equal
                .poll_activity_task(&queue, Duration::ZERO)
                .await
                .expect("poll")
                .expect("ready task")
                .0
                .activity_id;
            if id.starts_with("a-") {
                equal_counts.0 += 1;
            } else {
                equal_counts.1 += 1;
            }
        }
        assert_eq!(equal_counts, (10, 10));

        let weighted = InMemoryActivityBroker::default();
        set_activity_mode(&weighted, mode);
        for index in 0..30 {
            weighted
                .publish_activity_task(
                    named_activity_task(
                        &queue,
                        format!("heavy-{index}"),
                        priority(3, "heavy", 2.0),
                    ),
                    None,
                )
                .await
                .expect("publish");
        }
        for index in 0..30 {
            weighted
                .publish_activity_task(
                    named_activity_task(
                        &queue,
                        format!("light-{index}"),
                        priority(3, "light", 1.0),
                    ),
                    None,
                )
                .await
                .expect("publish");
        }
        let mut weighted_counts = (0, 0);
        for _ in 0..30 {
            let id = weighted
                .poll_activity_task(&queue, Duration::ZERO)
                .await
                .expect("poll")
                .expect("ready task")
                .0
                .activity_id;
            if id.starts_with("heavy-") {
                weighted_counts.0 += 1;
            } else {
                weighted_counts.1 += 1;
            }
        }
        assert_eq!(weighted_counts, (20, 10));

        let mut remaining = 0;
        while weighted
            .poll_activity_task(&queue, Duration::ZERO)
            .await
            .expect("poll")
            .is_some()
        {
            remaining += 1;
        }
        assert_eq!(remaining, 30);
    }

    #[tokio::test]
    async fn committed_weight_override_shapes_subsequent_delivery() {
        let queue = activity_queue("durable-weight-override");
        let repository = Arc::new(tokeira_storage::InMemoryStore::default());
        let store = Arc::new(crate::RepositoryBackedTaskQueueConfigStore::new(repository));
        store.hydrate().await.expect("hydrate durable policy");
        store
            .apply(
                activity_config_key(&queue),
                crate::TaskQueueConfigPatch {
                    set_fairness_weight_overrides: BTreeMap::from([("heavy".to_string(), 2.0)]),
                    ..crate::TaskQueueConfigPatch::default()
                },
                1_000,
            )
            .await
            .expect("commit weight override");

        let broker = InMemoryActivityBroker::default();
        broker.set_task_queue_config_store(store);
        set_activity_mode(
            &broker,
            DeliveryMode {
                priority_enabled: true,
                fairness_enabled: true,
                auto_enable: false,
            },
        );
        for index in 0..30 {
            broker
                .publish_activity_task(
                    named_activity_task(
                        &queue,
                        format!("heavy-{index}"),
                        priority(3, "heavy", 1.0),
                    ),
                    None,
                )
                .await
                .expect("publish");
            broker
                .publish_activity_task(
                    named_activity_task(
                        &queue,
                        format!("light-{index}"),
                        priority(3, "light", 1.0),
                    ),
                    None,
                )
                .await
                .expect("publish");
        }

        let mut delivered = (0, 0);
        for _ in 0..30 {
            let id = broker
                .poll_activity_task(&queue, Duration::ZERO)
                .await
                .expect("poll")
                .expect("ready task")
                .0
                .activity_id;
            if id.starts_with("heavy-") {
                delivered.0 += 1;
            } else {
                delivered.1 += 1;
            }
        }
        assert_eq!(delivered, (20, 10));
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(100))]

        // Feature: task-queue-priority-fairness, Property 5
        #[test]
        fn sticky_and_normal_candidates_are_compared_by_priority(
            sticky_priority in prop::option::of(1i16..=5),
            normal_priority in prop::option::of(1i16..=5),
        ) {
            let expected = match (sticky_priority, normal_priority) {
                (Some(sticky), Some(normal)) => sticky <= normal,
                (Some(_), None) => true,
                (None, _) => false,
            };
            prop_assert_eq!(
                prefer_sticky_candidate(sticky_priority, normal_priority),
                expected
            );
        }

        // Feature: task-queue-priority-fairness, Property 15
        #[test]
        fn per_priority_stats_conserve_live_and_durable_work(
            live_keys in prop::collection::vec(prop::option::of(-10i32..20), 0..64),
            durable_keys in prop::collection::vec(prop::option::of(-10i32..20), 0..64),
        ) {
            let mut live = PriorityBacklogStats::new();
            let mut durable = PriorityBacklogStats::new();
            let mut expected = BTreeMap::<i32, usize>::new();
            for (index, raw_key) in live_keys.iter().enumerate() {
                let raw = raw_key.map(|priority_key| tokeira_kernel::Priority {
                    priority_key,
                    fairness_key: String::new(),
                    fairness_weight: 0.0,
                });
                let band = i32::from(effective_priority(raw.as_ref(), None).priority_key);
                add_priority_stat(&mut live, band, Duration::from_secs(index as u64));
                *expected.entry(band).or_default() += 1;
            }
            for (index, raw_key) in durable_keys.iter().enumerate() {
                let raw = raw_key.map(|priority_key| tokeira_kernel::Priority {
                    priority_key,
                    fairness_key: String::new(),
                    fairness_weight: 0.0,
                });
                let band = i32::from(effective_priority(raw.as_ref(), None).priority_key);
                add_priority_stat(
                    &mut durable,
                    band,
                    Duration::from_secs((index + live_keys.len()) as u64),
                );
                *expected.entry(band).or_default() += 1;
            }

            merge_priority_stats(&mut live, durable);
            prop_assert_eq!(
                live.iter()
                    .map(|(priority_key, stats)| (*priority_key, stats.count))
                    .collect::<BTreeMap<_, _>>(),
                expected.clone()
            );
            let aggregate = aggregate_priority_stats(&live);
            prop_assert_eq!(
                aggregate.count,
                live_keys.len() + durable_keys.len()
            );
            prop_assert_eq!(
                live.keys().copied().collect::<Vec<_>>(),
                expected.keys().copied().collect::<Vec<_>>()
            );
        }

        #[test]
        fn sticky_availability_matches_recent_active_and_denied_model(
            recent_observation in any::<bool>(),
            active_waiter in any::<bool>(),
            closed_waiter in any::<bool>(),
            denied in any::<bool>(),
            stopped in any::<bool>(),
        ) {
            // Feature: api-conformance-client-misc, Property 5: sticky availability and immediate fallback
            let queue = workflow_queue("sticky", None, None);
            let worker = WorkerIdentity("sticky-worker".into());
            let mut state = BrokerState::default();
            let observed_age = if recent_observation {
                Duration::from_secs(9)
            } else {
                Duration::from_secs(11)
            };
            state.poller_observations.insert(
                (queue.clone(), worker.clone()),
                Instant::now() - observed_age,
            );

            let mut live_receiver = None;
            if active_waiter {
                let (response_tx, response_rx) = oneshot::channel();
                if closed_waiter {
                    drop(response_rx);
                } else {
                    live_receiver = Some(response_rx);
                }
                state
                    .workflow_waiters
                    .entry(queue.clone())
                    .or_default()
                    .push_back(WorkflowWaiter {
                        worker_version: None,
                        id: 1,
                        worker: worker.clone(),
                        sticky: true,
                        response_tx,
                    });
            }
            if denied {
                state.denied_workers.insert(
                    queue.namespace_id,
                    queue.task_queue.clone(),
                    worker.clone(),
                );
            }

            state.polls_stopped = stopped;

            let expected = !denied
                && !stopped
                && (recent_observation || (active_waiter && !closed_waiter));
            prop_assert_eq!(
                InMemoryBroker::sticky_worker_available(&state, &queue, &worker),
                expected
            );
            drop(live_receiver);
        }
    }

    /// Spin (cooperatively) until a workflow poller is parked on `queue`, so
    /// tests synchronise on observable broker state instead of a fixed sleep.
    async fn await_workflow_waiter(broker: &InMemoryBroker, queue: &QueueKey) {
        loop {
            if broker
                .inner
                .lock()
                .await
                .waiter_counts
                .get(queue)
                .copied()
                .unwrap_or(0)
                > 0
            {
                return;
            }
            tokio::task::yield_now().await;
        }
    }

    async fn await_activity_waiter(broker: &InMemoryActivityBroker, queue: &QueueKey) {
        loop {
            if broker
                .inner
                .lock()
                .await
                .waiter_counts
                .get(queue)
                .map_or(0, |count| count.load(Ordering::Relaxed))
                > 0
            {
                return;
            }
            tokio::task::yield_now().await;
        }
    }

    #[tokio::test]
    async fn workflow_observation_is_post_dedupe_and_uses_actual_match_result() {
        let broker = InMemoryBroker::default();
        let (sender, mut receiver) = mpsc::channel(4);
        broker.set_demand_observation_sink(Arc::new(ChannelDemandObservationSink::new(sender)));
        let queue = workflow_queue("capacity", Some("payments"), Some("build-a"));
        let task = workflow_task(queue.clone());

        broker.publish_workflow_task(task.clone(), None).await;
        broker.publish_workflow_task(task, None).await;

        assert_eq!(
            receiver.try_recv().expect("one unique observation"),
            DemandObservation {
                namespace_id: queue.namespace_id,
                task_queue: queue.task_queue.clone(),
                task_type: WorkerComputeTaskType::Workflow,
                deployment_name: queue.deployment.clone().expect("deployment"),
                build_id: queue.build_id.clone().expect("build ID"),
                match_kind: DemandMatchKind::NoSync,
            }
        );
        assert!(matches!(
            receiver.try_recv(),
            Err(mpsc::error::TryRecvError::Empty)
        ));

        let sync_broker = InMemoryBroker::default();
        let (sender, mut receiver) = mpsc::channel(1);
        sync_broker
            .set_demand_observation_sink(Arc::new(ChannelDemandObservationSink::new(sender)));
        let poll = {
            let broker = sync_broker.clone();
            let queue = queue.clone();
            tokio::spawn(async move {
                broker
                    .poll_workflow_task(
                        &queue,
                        &WorkerIdentity("worker-a".to_owned()),
                        std::time::Duration::from_secs(5),
                    )
                    .await
            })
        };
        await_workflow_waiter(&sync_broker, &queue).await;
        sync_broker
            .publish_workflow_task(workflow_task(queue.clone()), None)
            .await;

        assert_eq!(
            receiver
                .try_recv()
                .expect("parked exact-version poll is observed"),
            DemandObservation {
                namespace_id: queue.namespace_id,
                task_queue: queue.task_queue,
                task_type: WorkerComputeTaskType::Workflow,
                deployment_name: queue.deployment.expect("deployment"),
                build_id: queue.build_id.expect("build ID"),
                match_kind: DemandMatchKind::Sync,
            }
        );
        assert!(
            poll.await
                .expect("poll task")
                .expect("poll result")
                .is_some()
        );
    }

    #[tokio::test]
    async fn workflow_observation_excludes_unversioned_and_sticky_until_normal_fallback() {
        let (sender, mut receiver) = mpsc::channel(2);
        let sink = Arc::new(ChannelDemandObservationSink::new(sender));
        let versioned_normal = workflow_queue("normal", Some("payments"), Some("build-a"));
        let unversioned = QueueKey {
            deployment: None,
            build_id: None,
            ..versioned_normal.clone()
        };
        let sticky_queue = QueueKey {
            task_queue: TaskQueueName("sticky".to_owned()),
            ..versioned_normal.clone()
        };
        let sticky_worker = WorkerIdentity("sticky-worker".to_owned());

        let sticky_broker = InMemoryBroker::default();
        sticky_broker.set_demand_observation_sink(sink.clone());
        assert!(
            sticky_broker
                .record_workflow_poller(&sticky_queue, &sticky_worker)
                .await
        );
        sticky_broker
            .publish_workflow_task(
                DispatchableWorkflowTask {
                    sticky_preferred: Some(sticky_worker.clone()),
                    normal_queue: Some(versioned_normal.clone()),
                    ..workflow_task(sticky_queue.clone())
                },
                None,
            )
            .await;
        sticky_broker
            .publish_workflow_task(workflow_task(unversioned), None)
            .await;
        assert!(matches!(
            receiver.try_recv(),
            Err(mpsc::error::TryRecvError::Empty)
        ));

        let fallback_broker = InMemoryBroker::default();
        fallback_broker.set_demand_observation_sink(sink);
        fallback_broker
            .publish_workflow_task(
                DispatchableWorkflowTask {
                    sticky_preferred: Some(sticky_worker),
                    normal_queue: Some(versioned_normal.clone()),
                    ..workflow_task(sticky_queue)
                },
                None,
            )
            .await;

        let observation = receiver.try_recv().expect("normal fallback observation");
        assert_eq!(observation.task_queue, versioned_normal.task_queue);
        assert_eq!(observation.deployment_name, DeploymentId("payments".into()));
        assert_eq!(observation.build_id, BuildId("build-a".into()));
        assert_eq!(observation.match_kind, DemandMatchKind::NoSync);
    }

    #[tokio::test]
    async fn activity_observation_is_post_dedupe_and_uses_actual_match_result() {
        let broker = InMemoryActivityBroker::default();
        let (sender, mut receiver) = mpsc::channel(2);
        broker.set_demand_observation_sink(Arc::new(ChannelDemandObservationSink::new(sender)));
        let queue = QueueKey {
            deployment: Some(DeploymentId("payments".to_owned())),
            build_id: Some(BuildId("build-a".to_owned())),
            ..activity_queue("capacity")
        };
        let task = activity_task(queue.clone());

        broker
            .publish_activity_task(task.clone(), None)
            .await
            .expect("publish activity");
        broker
            .publish_activity_task(task, None)
            .await
            .expect("dedupe activity");
        assert_eq!(
            receiver.try_recv().expect("one unique observation"),
            DemandObservation {
                namespace_id: queue.namespace_id,
                task_queue: queue.task_queue.clone(),
                task_type: WorkerComputeTaskType::Activity,
                deployment_name: queue.deployment.clone().expect("deployment"),
                build_id: queue.build_id.clone().expect("build ID"),
                match_kind: DemandMatchKind::NoSync,
            }
        );
        assert!(matches!(
            receiver.try_recv(),
            Err(mpsc::error::TryRecvError::Empty)
        ));

        let sync_broker = InMemoryActivityBroker::default();
        let (sender, mut receiver) = mpsc::channel(1);
        sync_broker
            .set_demand_observation_sink(Arc::new(ChannelDemandObservationSink::new(sender)));
        let poll = {
            let broker = sync_broker.clone();
            let queue = queue.clone();
            tokio::spawn(async move {
                broker
                    .poll_activity_task(&queue, std::time::Duration::from_secs(5))
                    .await
            })
        };
        await_activity_waiter(&sync_broker, &queue).await;
        sync_broker
            .publish_activity_task(activity_task(queue.clone()), None)
            .await
            .expect("publish activity to parked poller");
        assert_eq!(
            receiver
                .try_recv()
                .expect("parked exact-version poll is observed")
                .match_kind,
            DemandMatchKind::Sync
        );
        assert!(
            poll.await
                .expect("poll task")
                .expect("poll result")
                .is_some()
        );
    }

    // Property: queue isolation. A publish to queue B must not end an in-flight
    // poll on queue A — wakeups are per-queue, so unrelated traffic neither wakes
    // nor empties the poll. The poll completes only when queue A itself gets a
    // task. (Regression guard for the broker-global-wake spurious-empty bug.)
    #[tokio::test]
    async fn poll_on_one_queue_is_not_ended_by_publish_to_another() {
        let broker = InMemoryBroker::default();
        let queue_a = workflow_queue("queue-a", None, None);
        let queue_b = workflow_queue("queue-b", None, None);
        let worker = WorkerIdentity("w".to_string());
        let task_a = workflow_task(queue_a.clone());

        let poll = {
            let broker = broker.clone();
            let queue_a = queue_a.clone();
            let worker = worker.clone();
            tokio::spawn(async move {
                broker
                    .poll_workflow_activation(
                        &queue_a,
                        None,
                        &worker,
                        std::time::Duration::from_secs(5),
                    )
                    .await
            })
        };

        await_workflow_waiter(&broker, &queue_a).await;

        // A publish to an unrelated queue must not wake or empty the queue-A poll.
        broker
            .publish_workflow_task(workflow_task(queue_b.clone()), None)
            .await;
        for _ in 0..16 {
            tokio::task::yield_now().await;
        }
        assert!(
            !poll.is_finished(),
            "poll on queue-a was ended by a publish to queue-b"
        );

        // A publish to queue A delivers.
        broker.publish_workflow_task(task_a.clone(), None).await;
        match poll.await.unwrap().unwrap() {
            Some(WorkflowPollResult::Queued(task, _)) => assert_eq!(task, task_a),
            other => panic!("expected queued task from queue-a, got {other:?}"),
        }
    }

    // Property: same-queue delivery. A task published to the polled queue after
    // the poller has parked is delivered within the poll, promptly.
    #[tokio::test]
    async fn parked_poll_receives_a_later_same_queue_publish() {
        let broker = InMemoryBroker::default();
        let queue = workflow_queue("queue-a", None, None);
        let worker = WorkerIdentity("w".to_string());
        let task = workflow_task(queue.clone());

        let poll = {
            let broker = broker.clone();
            let queue = queue.clone();
            let worker = worker.clone();
            tokio::spawn(async move {
                broker
                    .poll_workflow_activation(
                        &queue,
                        None,
                        &worker,
                        std::time::Duration::from_secs(5),
                    )
                    .await
            })
        };

        await_workflow_waiter(&broker, &queue).await;
        broker.publish_workflow_task(task.clone(), None).await;

        match poll.await.unwrap().unwrap() {
            Some(WorkflowPollResult::Queued(delivered, _)) => assert_eq!(delivered, task),
            other => panic!("expected queued task, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn activity_broker_deduplicates_by_run_activity_attempt() {
        let broker = InMemoryActivityBroker::default();
        let queue = activity_queue("queue-a");
        let task = activity_task(queue.clone());

        broker
            .publish_activity_task(task.clone(), None)
            .await
            .unwrap();
        broker
            .publish_activity_task(task.clone(), None)
            .await
            .unwrap();

        let first = broker
            .poll_activity_task(&queue, std::time::Duration::from_millis(5))
            .await
            .unwrap();
        let second = broker
            .poll_activity_task(&queue, std::time::Duration::from_millis(5))
            .await
            .unwrap();

        assert_eq!(first.map(|entry| entry.0), Some(task));
        assert_eq!(second, None);
    }

    #[tokio::test]
    async fn activity_broker_isolates_queues() {
        let broker = InMemoryActivityBroker::default();
        let queue_a = activity_queue("queue-a");
        let queue_b = activity_queue("queue-b");
        let task = activity_task(queue_a.clone());

        broker
            .publish_activity_task(task.clone(), None)
            .await
            .unwrap();

        let wrong = broker
            .poll_activity_task(&queue_b, std::time::Duration::from_millis(5))
            .await
            .unwrap();
        let right = broker
            .poll_activity_task(&queue_a, std::time::Duration::from_millis(5))
            .await
            .unwrap();

        assert_eq!(wrong, None);
        assert_eq!(right.map(|entry| entry.0), Some(task));
        let _ = TimeDuration::ZERO;
    }

    #[tokio::test]
    async fn activity_broker_isolates_versioned_queues() {
        let broker = InMemoryActivityBroker::default();
        let versioned = QueueKey {
            namespace_id: NamespaceId::new(),
            task_queue: TaskQueueName("queue-a".to_string()),
            task_kind: TaskKind::Activity,
            deployment: Some(DeploymentId("deploy-a".to_string())),
            build_id: Some(BuildId("build-a".to_string())),
        };
        let unversioned = QueueKey {
            deployment: None,
            build_id: None,
            ..versioned.clone()
        };
        let task = activity_task(versioned.clone());

        broker
            .publish_activity_task(task.clone(), None)
            .await
            .unwrap();

        let wrong = broker
            .poll_activity_task(&unversioned, std::time::Duration::from_millis(5))
            .await
            .unwrap();
        let right = broker
            .poll_activity_task(&versioned, std::time::Duration::from_millis(5))
            .await
            .unwrap();

        assert_eq!(wrong, None);
        assert_eq!(right.map(|entry| entry.0), Some(task));
    }

    #[tokio::test]
    async fn workflow_broker_isolates_versioned_queues() {
        let broker = InMemoryBroker::default();
        let versioned = workflow_queue("queue-a", Some("deploy-a"), Some("build-a"));
        let unversioned = workflow_queue("queue-a", None, None);
        let task = workflow_task(versioned.clone());

        broker.publish_workflow_task(task.clone(), None).await;

        let wrong = broker
            .poll_workflow_task(
                &unversioned,
                &WorkerIdentity("worker-a".to_string()),
                std::time::Duration::from_millis(5),
            )
            .await
            .unwrap();
        let right = broker
            .poll_workflow_task(
                &versioned,
                &WorkerIdentity("worker-a".to_string()),
                std::time::Duration::from_millis(5),
            )
            .await
            .unwrap();

        assert_eq!(wrong, None);
        assert_eq!(
            right.and_then(|entry| entry.into_queued().map(|queued| queued.0)),
            Some(task)
        );
    }

    #[tokio::test]
    async fn denied_worker_cannot_receive_workflow_tasks() {
        let broker = InMemoryBroker::default();
        let queue = workflow_queue("queue-a", None, None);
        let worker = WorkerIdentity("worker-a".to_string());
        let task = workflow_task(queue.clone());

        broker
            .deny_worker(queue.namespace_id, queue.task_queue.clone(), worker.clone())
            .await;
        broker.publish_workflow_task(task, None).await;

        let denied = broker
            .poll_workflow_task(&queue, &worker, std::time::Duration::from_millis(5))
            .await
            .unwrap();
        let other_worker = broker
            .poll_workflow_task(
                &queue,
                &WorkerIdentity("worker-b".to_string()),
                std::time::Duration::from_millis(5),
            )
            .await
            .unwrap();

        assert!(denied.is_none());
        assert!(other_worker.is_some());
    }

    #[tokio::test]
    async fn denied_workflow_worker_does_not_affect_activity_delivery() {
        let workflow_broker = InMemoryBroker::default();
        let activity_broker = InMemoryActivityBroker::default();
        let workflow_queue = workflow_queue("queue-a", None, None);
        let activity_queue = QueueKey {
            task_kind: TaskKind::Activity,
            ..workflow_queue.clone()
        };
        let activity = activity_task(activity_queue.clone());

        workflow_broker
            .deny_worker(
                workflow_queue.namespace_id,
                workflow_queue.task_queue,
                WorkerIdentity("worker-a".to_string()),
            )
            .await;
        activity_broker
            .publish_activity_task(activity.clone(), None)
            .await
            .unwrap();

        let delivered = activity_broker
            .poll_activity_task(&activity_queue, std::time::Duration::from_millis(5))
            .await
            .unwrap();

        assert_eq!(delivered.map(|entry| entry.0), Some(activity));
    }

    // Tier 4.29 invariant: scaling pressure and Describe depth are two views of
    // the same live workflow backlog, and consuming the last task clears both.
    #[tokio::test]
    async fn workflow_backlog_drives_stats_and_scaling_pressure() {
        let broker = InMemoryBroker::default();
        let queue = workflow_queue("queue-a", None, None);
        let task = workflow_task(queue.clone());
        broker.publish_workflow_task(task.clone(), None).await;

        assert!(broker.has_runnable_backlog(&queue).await);
        assert_eq!(broker.backlog_stats(&queue).await.count, 1);

        assert!(
            broker
                .try_claim_workflow_task(&queue, task.run_key)
                .await
                .is_some()
        );
        assert!(!broker.has_runnable_backlog(&queue).await);
        let stats = broker.backlog_stats(&queue).await;
        assert_eq!(stats.count, 0);
        assert_eq!(stats.oldest_age, Duration::ZERO);
        assert!(stats.dispatch_rate > 0.0);
    }

    // Tier 4.29 invariant: rerouting rekeys disposable backlog without losing
    // or duplicating authoritative work.
    #[tokio::test]
    async fn rerouting_moves_workflow_and_activity_backlog_to_versioned_queues() {
        let workflow_broker = InMemoryBroker::default();
        let unversioned_workflow = workflow_queue("queue-a", None, None);
        let versioned_workflow = QueueKey {
            deployment: Some(DeploymentId("deployment-a".to_string())),
            build_id: Some(BuildId("build-a".to_string())),
            ..unversioned_workflow.clone()
        };
        workflow_broker
            .publish_workflow_task(workflow_task(unversioned_workflow.clone()), None)
            .await;
        let routing = StoredRoutingConfig::default();
        let changed = StoredRoutingConfig {
            ramping_to_unversioned: true,
            ..routing.clone()
        };
        let waiting = workflow_broker
            .waiting_under_old_routing(&versioned_workflow, 2, || routing.clone())
            .await;
        assert_eq!(waiting.len(), 1);
        // A listing applies once. One that came before it, or that changes
        // nothing, applies to no task.
        for (sequence, answer) in [(2, &changed), (1, &changed), (3, &routing)] {
            assert!(
                workflow_broker
                    .waiting_under_old_routing(&unversioned_workflow, sequence, || answer.clone())
                    .await
                    .is_empty()
            );
        }
        for task in &waiting {
            // The repeat finds the task gone from where it waited.
            for to in [&versioned_workflow, &unversioned_workflow] {
                assert!(
                    workflow_broker
                        .settle_waiting_task(task, to.clone(), TaskSource::Default, 2)
                        .await
                );
            }
        }
        let waiting = workflow_broker
            .waiting_under_old_routing(&versioned_workflow, 4, || changed.clone())
            .await;
        assert!(
            !workflow_broker
                .settle_waiting_task(
                    &waiting[0],
                    unversioned_workflow.clone(),
                    TaskSource::Default,
                    2
                )
                .await,
            "the later listing decides"
        );

        assert_eq!(
            workflow_broker
                .backlog_stats(&unversioned_workflow)
                .await
                .count,
            0
        );
        assert_eq!(
            workflow_broker
                .backlog_stats(&versioned_workflow)
                .await
                .count,
            1
        );

        let activity_broker = InMemoryActivityBroker::default();
        let unversioned_activity = QueueKey {
            task_kind: TaskKind::Activity,
            ..unversioned_workflow
        };
        let versioned_activity = QueueKey {
            deployment: versioned_workflow.deployment.clone(),
            build_id: versioned_workflow.build_id.clone(),
            ..unversioned_activity.clone()
        };
        let task = activity_task(unversioned_activity.clone());
        activity_broker
            .publish_activity_task(task, None)
            .await
            .unwrap();
        move_waiting_activities(&activity_broker, &versioned_activity).await;

        assert_eq!(
            activity_broker
                .backlog_stats(&unversioned_activity)
                .await
                .count,
            0
        );
        assert_eq!(
            activity_broker
                .backlog_stats(&versioned_activity)
                .await
                .count,
            1
        );
    }

    // Tier 4.29 invariant: the shutdown fence applies to activity polls as well
    // as workflow polls while leaving other worker identities eligible.
    #[tokio::test]
    async fn denied_activity_worker_cannot_receive_activity_tasks() {
        let broker = InMemoryActivityBroker::default();
        let queue = activity_queue("queue-a");
        let denied_worker = WorkerIdentity("worker-a".to_string());
        broker
            .deny_worker(
                queue.namespace_id,
                queue.task_queue.clone(),
                denied_worker.clone(),
            )
            .await;
        broker
            .publish_activity_task(activity_task(queue.clone()), None)
            .await
            .unwrap();

        let denied = broker
            .poll_activity_task_for_worker(
                &queue,
                &denied_worker,
                std::time::Duration::from_millis(5),
            )
            .await
            .unwrap();
        let allowed = broker
            .poll_activity_task_for_worker(
                &queue,
                &WorkerIdentity("worker-b".to_string()),
                std::time::Duration::from_millis(5),
            )
            .await
            .unwrap();

        assert!(denied.is_none());
        assert!(allowed.is_some());
    }

    #[tokio::test]
    async fn expired_workflow_tasks_move_out_of_live_ready() {
        let broker = InMemoryBroker::default();
        let queue = workflow_queue("queue-a", None, None);
        let task = workflow_task(queue);

        broker.publish_workflow_task(task.clone(), None).await;
        tokio::time::sleep(std::time::Duration::from_millis(5)).await;

        let expired = broker
            .take_expired(std::time::Duration::from_millis(1))
            .await;
        assert_eq!(expired.len(), 1);
        assert_eq!(expired[0].task, task);
    }

    #[tokio::test]
    async fn active_queues_keep_aged_work_live_until_consumption_stops() {
        let grace = std::time::Duration::from_secs(1);
        let aged_at = Instant::now() - std::time::Duration::from_secs(2);

        let workflow_broker = InMemoryBroker::default();
        let workflow_queue = workflow_queue("workflow", None, None);
        let first_workflow = workflow_task(workflow_queue.clone());
        let second_workflow = DispatchableWorkflowTask {
            run_key: RunKey::new(),
            ..workflow_task(workflow_queue.clone())
        };
        workflow_broker
            .publish_workflow_task(first_workflow, None)
            .await;
        workflow_broker
            .publish_workflow_task(second_workflow, None)
            .await;
        workflow_broker
            .poll_workflow_task(
                &workflow_queue,
                &WorkerIdentity("worker".into()),
                std::time::Duration::ZERO,
            )
            .await
            .unwrap()
            .expect("one workflow task is ready");
        {
            let mut inner = workflow_broker.inner.lock().await;
            for task in inner
                .general_ready
                .get_mut(&workflow_queue)
                .expect("second workflow task remains")
                .iter_mut()
            {
                task.entered_at = aged_at;
            }
        }
        assert!(workflow_broker.take_expired(grace).await.is_empty());
        workflow_broker
            .inner
            .lock()
            .await
            .last_take_at
            .insert(workflow_queue.clone(), aged_at);
        assert_eq!(workflow_broker.take_expired(grace).await.len(), 1);

        let activity_broker = InMemoryActivityBroker::default();
        let activity_queue = activity_queue("activity");
        let first_activity = activity_task(activity_queue.clone());
        let second_activity = DispatchableActivityTask {
            run_key: RunKey::new(),
            activity_id: "second".into(),
            ..activity_task(activity_queue.clone())
        };
        activity_broker
            .publish_activity_task(first_activity, None)
            .await
            .unwrap();
        activity_broker
            .publish_activity_task(second_activity, None)
            .await
            .unwrap();
        activity_broker
            .poll_activity_task(&activity_queue, std::time::Duration::ZERO)
            .await
            .unwrap()
            .expect("one activity task is ready");
        {
            let mut inner = activity_broker.inner.lock().await;
            for task in inner
                .ready
                .get_mut(&activity_queue)
                .expect("second activity task remains")
                .iter_mut()
            {
                task.entered_at = aged_at;
            }
        }
        assert!(activity_broker.take_expired(grace).await.is_empty());
        activity_broker
            .inner
            .lock()
            .await
            .last_take_at
            .insert(activity_queue, aged_at);
        assert_eq!(activity_broker.take_expired(grace).await.len(), 1);
    }

    #[tokio::test]
    async fn sticky_publication_falls_back_when_worker_is_unavailable() {
        let broker = InMemoryBroker::default();
        let sticky_queue = workflow_queue("sticky", None, None);
        let normal_queue = QueueKey {
            task_queue: TaskQueueName("normal".into()),
            ..sticky_queue.clone()
        };
        let deadline = OffsetDateTime::now_utc() + time::Duration::seconds(30);
        let task = DispatchableWorkflowTask {
            sticky_preferred: Some(WorkerIdentity("worker-a".to_string())),
            normal_queue: Some(normal_queue.clone()),
            sticky_deadline: Some(deadline),
            ..workflow_task(sticky_queue)
        };

        broker.publish_workflow_task(task.clone(), None).await;
        let delivered = broker
            .poll_workflow_task(
                &normal_queue,
                &WorkerIdentity("worker-b".into()),
                std::time::Duration::ZERO,
            )
            .await;
        let delivered = delivered
            .unwrap()
            .expect("normal fallback is immediately ready")
            .into_queued()
            .expect("workflow task");
        assert_eq!(delivered.0.queue, normal_queue);
        assert_eq!(delivered.0.sticky_preferred, None);
        assert_eq!(delivered.0.sticky_deadline, Some(deadline));
    }

    #[tokio::test]
    async fn waiter_visibility_tracks_active_polls() {
        let broker = InMemoryActivityBroker::default();
        let queue = activity_queue("queue-a");
        let broker_clone = broker.clone();
        let queue_clone = queue.clone();
        let handle = tokio::spawn(async move {
            broker_clone
                .poll_activity_task(&queue_clone, std::time::Duration::from_millis(50))
                .await
                .unwrap()
        });

        tokio::task::yield_now().await;
        let waiting = broker.queues_with_waiters().await;
        assert!(waiting.contains(&queue));

        let _ = handle.await.unwrap();
        let waiting = broker.queues_with_waiters().await;
        assert!(!waiting.contains(&queue));
    }

    #[tokio::test]
    async fn zero_activity_rate_unblocks_on_live_config_change() {
        let repository = Arc::new(tokeira_storage::InMemoryStore::default());
        let store = Arc::new(crate::RepositoryBackedTaskQueueConfigStore::new(repository));
        store.hydrate().await.expect("hydrate durable policy");
        let broker = InMemoryActivityBroker::default();
        broker.set_task_queue_config_store(store.clone());
        let queue = activity_queue("rate-change");
        let config_key = activity_config_key(&queue);
        let metadata = || TaskQueueConfigMetadata {
            reason: "test".to_string(),
            update_identity: "test".to_string(),
            update_time: OffsetDateTime::UNIX_EPOCH,
        };
        store
            .apply(
                config_key.clone(),
                crate::TaskQueueConfigPatch {
                    queue_rate_limit: crate::TaskQueueConfigFieldPatch::Set((
                        Some(0.0),
                        metadata(),
                    )),
                    ..crate::TaskQueueConfigPatch::default()
                },
                1_000,
            )
            .await
            .expect("zero is a valid blocking rate");
        broker
            .publish_activity_task(activity_task(queue.clone()), None)
            .await
            .expect("publish");

        let waiter = {
            let broker = broker.clone();
            let queue = queue.clone();
            tokio::spawn(async move {
                broker
                    .poll_activity_task(&queue, Duration::from_secs(1))
                    .await
                    .expect("poll")
            })
        };
        while !broker.queues_with_waiters().await.contains(&queue) {
            tokio::task::yield_now().await;
        }
        assert!(broker.backlog_stats(&queue).await.rate_limiting_active);
        store
            .apply(
                config_key,
                crate::TaskQueueConfigPatch {
                    queue_rate_limit: crate::TaskQueueConfigFieldPatch::Set((None, metadata())),
                    ..crate::TaskQueueConfigPatch::default()
                },
                1_000,
            )
            .await
            .expect("unsetting the rate is valid");

        assert!(waiter.await.expect("poll task").is_some());
    }

    #[tokio::test(start_paused = true)]
    async fn a_waiting_poll_protects_a_query_until_it_can_take_it() {
        for sticky in [false, true] {
            let broker = clocked_broker();
            let normal = workflow_queue("orders", Some("orders"), Some("blue"));
            let cache = QueueKey {
                task_queue: TaskQueueName("cache".into()),
                ..normal.clone()
            };
            let queue = if sticky { &cache } else { &normal };
            let worker = WorkerIdentity("worker".into());
            let poll = broker.poll_workflow_activation(
                queue,
                sticky.then_some(&normal),
                &worker,
                Duration::from_secs(40),
            );
            tokio::pin!(poll);
            tokio::select! {
                result = &mut poll => panic!("early poll {result:?}"),
                () = await_workflow_waiter(&broker, queue) => {}
            }
            tokio::time::advance(Duration::from_secs(21)).await;
            let (tx, _rx) = oneshot::channel();
            let offer = broker
                .publish_query_task(QueryTask {
                    claim: None,
                    required_barrier: 0,
                    priority_key: 0,
                    run_key: RunKey::new(),
                    query_type: "status".into(),
                    query_args: Payloads::default(),
                    origin: query_origin(&normal),
                    queue: normal.clone(),
                    sticky_preferred: sticky.then(|| worker.clone()),
                    sticky_queue: sticky.then(|| cache.task_queue.clone()),
                    deadline: broker.clock.now() + TimeDuration::milliseconds(500),
                    response_tx: tx,
                })
                .await;
            assert!(
                !broker.withdraw_unpolled_query(&offer).await,
                "sticky={sticky}"
            );
            assert!(matches!(
                poll.await.unwrap(),
                Some(WorkflowPollResult::Query(_))
            ));
        }
    }

    #[tokio::test(start_paused = true)]
    async fn query_poller_recency_uses_the_poll_start_and_exact_build() {
        let broker = clocked_broker();
        let queue = workflow_queue("orders", Some("orders"), Some("blue"));
        let other = QueueKey {
            build_id: Some(BuildId("green".into())),
            ..queue.clone()
        };
        let worker = WorkerIdentity("worker".into());
        let make_offer = |queue: QueueKey| {
            let (tx, rx) = oneshot::channel();
            let task = QueryTask {
                claim: None,
                required_barrier: 0,
                priority_key: 0,
                run_key: RunKey::new(),
                query_type: "status".into(),
                query_args: Payloads::default(),
                origin: query_origin(&queue),
                queue,
                sticky_preferred: None,
                sticky_queue: None,
                deadline: broker.clock.now() + TimeDuration::MINUTE,
                response_tx: tx,
            };
            (broker.publish_query_task(task), rx)
        };
        let poll = broker.poll_workflow_activation(&queue, None, &worker, Duration::from_secs(10));
        assert!(poll.await.unwrap().is_none());
        let (offer, _rx) = make_offer(queue.clone());
        let offer = offer.await;
        let other_version = broker
            .insert_workflow_waiter(&queue, None, false, worker.clone())
            .await;
        let _sticky = broker
            .insert_workflow_waiter(&other, None, true, worker.clone())
            .await;
        drop(
            broker
                .insert_workflow_waiter(&other, None, false, worker.clone())
                .await,
        );
        let (elsewhere, _other) = make_offer(other);
        assert!(broker.withdraw_unpolled_query(&elsewhere.await).await);
        drop(other_version);
        tokio::time::advance(Duration::from_secs(10)).await;
        assert!(!broker.withdraw_unpolled_query(&offer).await);
        tokio::time::advance(Duration::from_millis(1)).await;
        assert!(broker.withdraw_unpolled_query(&offer).await);
    }

    #[tokio::test(start_paused = true)]
    async fn query_claim_checks_the_deadline_and_caller_under_the_offer_lock() {
        let broker = clocked_broker();
        let queue = workflow_queue("deadline", None, None);
        let worker = WorkerIdentity("worker".into());
        let mut waiting = Vec::new();
        for name in ["expired", "gone", "cancel", "live"] {
            let (tx, mut rx) = oneshot::channel();
            let offer = broker
                .publish_query_task(QueryTask {
                    claim: None,
                    required_barrier: 0,
                    priority_key: 0,
                    run_key: RunKey::new(),
                    query_type: name.into(),
                    query_args: Payloads::default(),
                    queue: queue.clone(),
                    origin: query_origin(&queue),
                    sticky_preferred: None,
                    sticky_queue: None,
                    deadline: broker.clock.now()
                        + TimeDuration::seconds(if name == "expired" { 1 } else { 2 }),
                    response_tx: tx,
                })
                .await;
            if name == "gone" {
                rx.close();
            }
            if name != "cancel" {
                waiting.push((offer, rx));
            }
        }
        let offers = broker.inner.lock().await.query_ready.clone();
        assert_eq!(offers.lock().unwrap().queues[&queue].len(), 3);
        tokio::time::advance(Duration::from_secs(1)).await;
        let task = broker.try_take_query(&queue, &worker).await.unwrap();
        assert_eq!(task.query_type, "live");
        drop(waiting);
        assert!(offers.lock().unwrap().queues.is_empty());
        assert!(task.response_tx.is_closed());
    }

    #[tokio::test]
    async fn query_tasks_bypass_dedup_and_all_deliver() {
        let broker = InMemoryBroker::default();
        let queue = workflow_queue("queue-a", None, None);

        let mut waiting = Vec::new();
        for query_type in ["q1", "q2"] {
            let (tx, rx) = oneshot::channel();
            let offer = broker
                .publish_query_task(QueryTask {
                    claim: None,
                    required_barrier: 0,
                    priority_key: 0,
                    run_key: RunKey::new(),
                    query_type: query_type.to_string(),
                    query_args: Payloads::default(),
                    queue: queue.clone(),
                    origin: query_origin(&queue),
                    sticky_preferred: None,
                    sticky_queue: None,
                    deadline: OffsetDateTime::now_utc() + TimeDuration::minutes(1),
                    response_tx: tx,
                })
                .await;
            waiting.push((offer, rx));
        }

        let first = broker
            .poll_query_task(
                &queue,
                &WorkerIdentity("worker-a".into()),
                std::time::Duration::from_millis(5),
            )
            .await
            .expect("first query should deliver");
        let second = broker
            .poll_query_task(
                &queue,
                &WorkerIdentity("worker-a".into()),
                std::time::Duration::from_millis(5),
            )
            .await
            .expect("second query should deliver");

        assert_eq!(first.query_type, "q1");
        assert_eq!(second.query_type, "q2");
    }

    #[tokio::test]
    async fn query_poll_prefers_matching_sticky_worker() {
        let broker = InMemoryBroker::default();
        let queue = workflow_queue("queue-a", None, None);
        let sticky_worker = WorkerIdentity("worker-a".into());
        assert!(broker.record_workflow_poller(&queue, &sticky_worker).await);
        let (sticky_tx, _sticky_rx) = oneshot::channel();
        let _offer = broker
            .publish_query_task(QueryTask {
                claim: None,
                required_barrier: 0,
                priority_key: 0,
                run_key: RunKey::new(),
                query_type: "sticky".into(),
                query_args: Payloads::default(),
                queue: queue.clone(),
                origin: query_origin(&queue),
                sticky_preferred: Some(sticky_worker.clone()),
                sticky_queue: None,
                deadline: OffsetDateTime::now_utc() + TimeDuration::minutes(1),
                response_tx: sticky_tx,
            })
            .await;
        let (general_tx, _general_rx) = oneshot::channel();
        let _offer = broker
            .publish_query_task(QueryTask {
                claim: None,
                required_barrier: 0,
                priority_key: 0,
                run_key: RunKey::new(),
                query_type: "general".into(),
                query_args: Payloads::default(),
                queue: queue.clone(),
                origin: query_origin(&queue),
                sticky_preferred: None,
                sticky_queue: None,
                deadline: OffsetDateTime::now_utc() + TimeDuration::minutes(1),
                response_tx: general_tx,
            })
            .await;

        let wrong_worker = broker
            .poll_query_task(
                &queue,
                &WorkerIdentity("worker-b".into()),
                std::time::Duration::from_millis(5),
            )
            .await
            .expect("general query should still deliver");
        let sticky_worker = broker
            .poll_query_task(&queue, &sticky_worker, std::time::Duration::from_millis(5))
            .await
            .expect("sticky query should deliver to matching worker");

        assert_eq!(wrong_worker.query_type, "general");
        assert_eq!(sticky_worker.query_type, "sticky");
    }

    #[tokio::test]
    async fn sticky_queue_poll_claims_normal_indexed_query_for_its_owner_only() {
        let broker = InMemoryBroker::default();
        let normal_queue = workflow_queue("queue-a", None, None);
        let sticky_name = TaskQueueName("sticky-queue-a".into());
        let sticky_queue = QueueKey {
            task_queue: sticky_name.clone(),
            ..normal_queue.clone()
        };
        let worker = WorkerIdentity("worker-a".into());
        assert!(broker.record_workflow_poller(&sticky_queue, &worker).await);
        let (tx, _rx) = oneshot::channel();
        let _offer = broker
            .publish_query_task(QueryTask {
                claim: None,
                required_barrier: 0,
                priority_key: 0,
                run_key: RunKey::new(),
                query_type: "sticky".into(),
                query_args: Payloads::default(),
                queue: normal_queue.clone(),
                origin: query_origin(&normal_queue),
                sticky_preferred: Some(worker.clone()),
                sticky_queue: Some(sticky_name),
                deadline: OffsetDateTime::now_utc() + TimeDuration::minutes(1),
                response_tx: tx,
            })
            .await;

        assert!(
            broker
                .try_take_query(&normal_queue, &WorkerIdentity("worker-b".into()))
                .await
                .is_none()
        );
        assert!(
            broker
                .try_take_query(&sticky_queue, &WorkerIdentity("worker-b".into()))
                .await
                .is_none()
        );

        let task = broker
            .try_take_query(&sticky_queue, &worker)
            .await
            .expect("the named sticky queue and owning worker must claim the query");
        assert_eq!(task.query_type, "sticky");
    }

    #[tokio::test(start_paused = true)]
    async fn unversioned_sticky_observation_keeps_a_versioned_query_sticky() {
        let broker = InMemoryBroker::default();
        let normal_queue = workflow_queue("normal", Some("payments"), Some("build-a"));
        let sticky_name = TaskQueueName("sticky".into());
        let unversioned_sticky = QueueKey {
            task_queue: sticky_name.clone(),
            deployment: None,
            build_id: None,
            ..normal_queue.clone()
        };
        let versioned_sticky = QueueKey {
            task_queue: sticky_name.clone(),
            ..normal_queue.clone()
        };
        let worker = WorkerIdentity("worker-a".into());
        assert!(
            broker
                .record_workflow_poller(&unversioned_sticky, &worker)
                .await
        );
        let (tx, _rx) = oneshot::channel();
        let _offer = broker
            .publish_query_task(QueryTask {
                claim: None,
                required_barrier: 0,
                priority_key: 0,
                run_key: RunKey::new(),
                query_type: "cross-version-sticky".into(),
                query_args: Payloads::default(),
                queue: normal_queue.clone(),
                origin: query_origin(&normal_queue),
                sticky_preferred: Some(worker.clone()),
                sticky_queue: Some(sticky_name),
                deadline: OffsetDateTime::now_utc() + TimeDuration::minutes(1),
                response_tx: tx,
            })
            .await;

        assert!(
            broker
                .try_take_query(&normal_queue, &WorkerIdentity("worker-b".into()))
                .await
                .is_none()
        );
        assert_eq!(
            broker
                .try_take_query(&versioned_sticky, &worker)
                .await
                .expect("modern sticky poll claims query from unversioned physical queue")
                .query_type,
            "cross-version-sticky"
        );
        tokio::time::advance(Duration::from_secs(1)).await;
        let stats = broker
            .sticky_backlog_stats_by_priority(&unversioned_sticky)
            .await;
        let band = stats[&DEFAULT_PRIORITY_KEY];
        assert_eq!(
            (band.count, band.add_rate, band.dispatch_rate),
            (0, 1.0, 1.0)
        );
    }

    #[tokio::test(start_paused = true)]
    async fn workflow_poll_delivers_direct_query_task() {
        let broker = InMemoryBroker::default();
        let queue = workflow_queue("queue-a", None, None);
        let (tx, _rx) = oneshot::channel();
        let _offer = broker
            .publish_query_task(QueryTask {
                claim: None,
                required_barrier: 0,
                priority_key: 2,
                run_key: RunKey::new(),
                query_type: "direct".into(),
                query_args: Payloads::default(),
                queue: queue.clone(),
                origin: query_origin(&queue),
                sticky_preferred: None,
                sticky_queue: None,
                deadline: OffsetDateTime::now_utc() + TimeDuration::minutes(1),
                response_tx: tx,
            })
            .await;

        let polled = broker
            .poll_workflow_activation(
                &queue,
                None,
                &WorkerIdentity("worker-a".into()),
                std::time::Duration::from_millis(5),
            )
            .await
            .unwrap()
            .expect("workflow poll should deliver direct query");

        tokio::time::advance(Duration::from_secs(1)).await;
        let band = broker.backlog_stats_by_priority(&queue).await[&2];
        assert_eq!(
            (band.count, band.add_rate, band.dispatch_rate),
            (0, 1.0, 1.0)
        );
        match polled {
            WorkflowPollResult::Query(task) => assert_eq!(task.query_type, "direct"),
            other => panic!("unexpected workflow poll result: {other:?}"),
        }
    }

    #[tokio::test]
    async fn a_local_query_without_a_sticky_worker_can_be_taken_immediately() {
        let broker = InMemoryBroker::default();
        let normal_queue = workflow_queue("normal", None, None);
        let (tx, _rx) = oneshot::channel();
        let _offer = broker
            .publish_query_task(QueryTask {
                claim: None,
                required_barrier: 0,
                priority_key: 0,
                run_key: RunKey::new(),
                query_type: "fallback-now".into(),
                query_args: Payloads::default(),
                queue: normal_queue.clone(),
                origin: query_origin(&normal_queue),
                sticky_preferred: Some(WorkerIdentity("departed-worker".into())),
                sticky_queue: Some(TaskQueueName("sticky".into())),
                deadline: OffsetDateTime::now_utc() + TimeDuration::minutes(1),
                response_tx: tx,
            })
            .await;

        let task = broker
            .poll_workflow_activation(
                &normal_queue,
                None,
                &WorkerIdentity("replacement-worker".into()),
                std::time::Duration::ZERO,
            )
            .await
            .unwrap()
            .expect("unavailable sticky target must route to the normal poller");
        let WorkflowPollResult::Query(task) = task else {
            panic!("expected a query task");
        };
        assert_eq!(task.query_type, "fallback-now");
        assert_eq!(task.sticky_preferred, None);
        assert_eq!(task.sticky_queue, None);
    }

    proptest! {
        #[test]
        fn property_worker_compute_observation_is_post_dedupe_and_non_blocking(
            namespace_seed in any::<u128>(),
            queue_suffix in arb_small_string(),
            sink_case in 0_u8..4,
        ) {
            // Feature: worker-compute-controller, Property 5: observation is post-dedupe and non-blocking
            let rt = tokio::runtime::Runtime::new().unwrap();
            rt.block_on(async move {
                let namespace_id = NamespaceId(Uuid::from_u128(namespace_seed));
                let deployment = Some(DeploymentId("deployment".to_owned()));
                let build_id = Some(BuildId("build".to_owned()));
                let workflow_queue = QueueKey {
                    namespace_id,
                    task_queue: TaskQueueName(format!("workflow-{queue_suffix}")),
                    task_kind: TaskKind::Workflow,
                    deployment: deployment.clone(),
                    build_id: build_id.clone(),
                };
                let activity_queue = QueueKey {
                    namespace_id,
                    task_queue: TaskQueueName(format!("activity-{queue_suffix}")),
                    task_kind: TaskKind::Activity,
                    deployment: deployment.clone(),
                    build_id: build_id.clone(),
                };
                let nexus_queue = NexusQueueKey {
                    namespace_id,
                    task_queue: TaskQueueName(format!("nexus-{queue_suffix}")),
                    deployment,
                    build_id,
                };

                let mut receiver = None;
                let sink: Arc<dyn DemandObservationSink> = match sink_case {
                    0 => {
                        let (sender, rx) = mpsc::channel(8);
                        receiver = Some(rx);
                        Arc::new(ChannelDemandObservationSink::new(sender))
                    }
                    1 => {
                        let (sender, rx) = mpsc::channel(1);
                        sender
                            .try_send(DemandObservation {
                                namespace_id,
                                task_queue: TaskQueueName("already-full".to_owned()),
                                task_type: WorkerComputeTaskType::Workflow,
                                deployment_name: DeploymentId("deployment".to_owned()),
                                build_id: BuildId("build".to_owned()),
                                match_kind: DemandMatchKind::NoSync,
                            })
                            .expect("prefill bounded sink");
                        receiver = Some(rx);
                        Arc::new(ChannelDemandObservationSink::new(sender))
                    }
                    2 => {
                        let (sender, rx) = mpsc::channel(1);
                        drop(rx);
                        Arc::new(ChannelDemandObservationSink::new(sender))
                    }
                    _ => Arc::new(DisabledWorkerComputeSink),
                };

                let workflow_broker = InMemoryBroker::default();
                let activity_broker = InMemoryActivityBroker::default();
                let nexus_broker = NexusTaskBroker::default();
                let queue_metrics = WorkerComputeQueueMetrics::default();
                workflow_broker.set_demand_observation_sink(sink.clone());
                activity_broker.set_demand_observation_sink(sink.clone());
                nexus_broker.set_demand_observation_sink(sink);
                workflow_broker.set_worker_compute_queue_metrics(queue_metrics.clone());
                activity_broker.set_worker_compute_queue_metrics(queue_metrics.clone());
                nexus_broker.set_worker_compute_queue_metrics(queue_metrics.clone());

                let workflow = workflow_task(workflow_queue.clone());
                workflow_broker
                    .publish_workflow_task(workflow.clone(), None)
                    .await;
                workflow_broker
                    .publish_workflow_task(workflow.clone(), None)
                    .await;
                let activity = activity_task(activity_queue.clone());
                activity_broker
                    .publish_activity_task(activity.clone(), None)
                    .await
                    .expect("activity publication");
                activity_broker
                    .publish_activity_task(activity.clone(), None)
                    .await
                    .expect("activity dedupe");
                nexus_broker
                    .publish_workflow_versioned(
                        nexus_queue.clone(),
                        RunKey::new(),
                        "operation".to_owned(),
                        7,Default::default(),
                        NexusTaskRequest::CancelOperation {
                            endpoint: "endpoint".to_owned(),
                            service: "service".to_owned(),
                            operation: "cancel".to_owned(),
                            operation_id: "operation".to_owned(),
                            operation_token: "token".to_owned(),
                        },
                    )
                    .await;

                prop_assert!(
                    workflow_broker
                        .poll_workflow_task(
                            &workflow_queue,
                            &WorkerIdentity("worker".to_owned()),
                            Duration::ZERO,
                        )
                        .await
                        .expect("workflow poll")
                        .is_some()
                );
                prop_assert!(
                    workflow_broker
                        .poll_workflow_task(
                            &workflow_queue,
                            &WorkerIdentity("worker".to_owned()),
                            Duration::ZERO,
                        )
                        .await
                        .expect("workflow duplicate poll")
                        .is_none()
                );
                prop_assert!(
                    activity_broker
                        .poll_activity_task(&activity_queue, Duration::ZERO)
                        .await
                        .expect("activity poll")
                        .is_some()
                );
                prop_assert!(
                    activity_broker
                        .poll_activity_task(&activity_queue, Duration::ZERO)
                        .await
                        .expect("activity duplicate poll")
                        .is_none()
                );
                prop_assert!(
                    nexus_broker
                        .poll_versioned(nexus_queue.clone(), tokio::time::Duration::ZERO)
                        .await
                        .is_some()
                );
                let counters = queue_metrics.snapshot();
                prop_assert_eq!(counters.len(), 3);
                let all_counted_once = counters.values().all(|value| {
                    *value
                        == crate::WorkerComputeQueueCounters {
                            adds: 1,
                            dispatches: 1,
                            removals: 0,
                        }
                });
                prop_assert!(all_counted_once);

                let accepted = receiver
                    .as_mut()
                    .map(|receiver| {
                        let mut count = 0;
                        while receiver.try_recv().is_ok() {
                            count += 1;
                        }
                        count
                    })
                    .unwrap_or(0);
                prop_assert_eq!(
                    accepted,
                    match sink_case {
                        0 => 3,
                        1 => 1,
                        2 | 3 => 0,
                        _ => unreachable!(),
                    }
                );
                Ok::<(), proptest::test_runner::TestCaseError>(())
            })?;
        }

        #[test]
        fn property_publish_records_entry_timestamp(is_activity in any::<bool>()) {
            let rt = tokio::runtime::Runtime::new().unwrap();
            rt.block_on(async move {
                let before = Instant::now();
                if is_activity {
                    let broker = InMemoryActivityBroker::default();
                    let queue = activity_queue("queue-a");
                    broker.publish_activity_task(activity_task(queue.clone()), None).await.unwrap();
                    let inner = broker.inner.lock().await;
                    let entry = inner.ready.get(&queue).and_then(|q| q.front()).unwrap();
                    prop_assert!(entry.entered_at >= before);
                } else {
                    let broker = InMemoryBroker::default();
                    let queue = workflow_queue("queue-a", None, None);
                    broker.publish_workflow_task(workflow_task(queue.clone()), None).await;
                    let inner = broker.inner.lock().await;
                    let entry = inner.general_ready.get(&queue).and_then(|q| q.front()).unwrap();
                    prop_assert!(entry.entered_at >= before);
                }
                Ok::<(), proptest::test_runner::TestCaseError>(())
            })?;
        }

        #[test]
        fn property_try_claim_workflow_task_targets_requested_run(
            queue_name in arb_small_string(),
            target_run in any::<u128>(),
            other_run in any::<u128>(),
        ) {
            let rt = tokio::runtime::Runtime::new().unwrap();
            rt.block_on(async move {
                let broker = InMemoryBroker::default();
                let queue = workflow_queue(&queue_name, None, None);
                let target = DispatchableWorkflowTask {
                    run_key: RunKey(Uuid::from_u128(target_run)),
                    ..workflow_task(queue.clone())
                };
                let other = DispatchableWorkflowTask {
                    run_key: RunKey(Uuid::from_u128(other_run.wrapping_add(1))),
                    logical_seq: LogicalTaskSeq(2),
                    ..workflow_task(queue.clone())
                };

                broker.publish_workflow_task(other.clone(), None).await;
                broker.publish_workflow_task(target.clone(), None).await;

                let claimed = broker
                    .try_claim_workflow_task(&queue, target.run_key)
                    .await;
                let remaining = broker
                    .poll_workflow_task(
                        &queue,
                        &WorkerIdentity("worker-a".into()),
                        std::time::Duration::from_millis(5),
                    )
                    .await
                    .unwrap()
                    .and_then(|entry| entry.into_queued().map(|queued| queued.0));

                prop_assert_eq!(claimed.map(|entry| entry.0), Some(target));
                prop_assert_eq!(remaining, Some(other));
                Ok::<(), proptest::test_runner::TestCaseError>(())
            })?;
        }

        #[test]
        fn property_try_claim_activity_task_targets_requested_identity(
            queue_name in arb_small_string(),
            target_run in any::<u128>(),
            other_run in any::<u128>(),
            target_activity_id in arb_small_string(),
            other_activity_id in arb_small_string(),
        ) {
            let rt = tokio::runtime::Runtime::new().unwrap();
            rt.block_on(async move {
                let broker = InMemoryActivityBroker::default();
                let queue = activity_queue(&queue_name);
                let target = DispatchableActivityTask {
                    run_key: RunKey(Uuid::from_u128(target_run)),
                    activity_id: target_activity_id.clone(),
                    ..activity_task(queue.clone())
                };
                let other = DispatchableActivityTask {
                    run_key: RunKey(Uuid::from_u128(other_run.wrapping_add(1))),
                    activity_id: format!("{other_activity_id}-other"),
                    attempt: 2,
                    ..activity_task(queue.clone())
                };

                broker.publish_activity_task(other.clone(), None).await.unwrap();
                broker.publish_activity_task(target.clone(), None).await.unwrap();

                let claimed = broker
                    .try_claim_activity_task(&queue, target.run_key, &target_activity_id)
                    .await;
                let remaining = broker
                    .poll_activity_task(&queue, std::time::Duration::from_millis(5))
                    .await
                    .unwrap()
                    .map(|entry| entry.0);

                prop_assert_eq!(claimed.map(|entry| entry.0), Some(target));
                prop_assert_eq!(remaining, Some(other));
                Ok::<(), proptest::test_runner::TestCaseError>(())
            })?;
        }

        #[test]
        fn property_claimed_workflow_task_is_excluded_from_normal_poll(
            queue_name in arb_small_string(),
            run in any::<u128>(),
        ) {
            let rt = tokio::runtime::Runtime::new().unwrap();
            rt.block_on(async move {
                let broker = InMemoryBroker::default();
                let queue = workflow_queue(&queue_name, None, None);
                let task = DispatchableWorkflowTask {
                    run_key: RunKey(Uuid::from_u128(run)),
                    ..workflow_task(queue.clone())
                };

                broker.publish_workflow_task(task.clone(), None).await;
                let claimed = broker
                    .try_claim_workflow_task(&queue, task.run_key)
                    .await;
                let polled = broker
                    .poll_workflow_task(
                        &queue,
                        &WorkerIdentity("worker-a".into()),
                        std::time::Duration::from_millis(5),
                    )
                    .await
                    .unwrap();

                prop_assert_eq!(claimed.map(|entry| entry.0), Some(task));
                prop_assert_eq!(polled, None);
                Ok::<(), proptest::test_runner::TestCaseError>(())
            })?;
        }

        #[test]
        fn property_claimed_activity_task_is_excluded_from_normal_poll(
            queue_name in arb_small_string(),
            run in any::<u128>(),
            activity_id in arb_small_string(),
        ) {
            let rt = tokio::runtime::Runtime::new().unwrap();
            rt.block_on(async move {
                let broker = InMemoryActivityBroker::default();
                let queue = activity_queue(&queue_name);
                let task = DispatchableActivityTask {
                    run_key: RunKey(Uuid::from_u128(run)),
                    activity_id: activity_id.clone(),
                    ..activity_task(queue.clone())
                };

                broker.publish_activity_task(task.clone(), None).await.unwrap();
                let claimed = broker
                    .try_claim_activity_task(&queue, task.run_key, &activity_id)
                    .await;
                let polled = broker
                    .poll_activity_task(&queue, std::time::Duration::from_millis(5))
                    .await
                    .unwrap();

                prop_assert_eq!(claimed.map(|entry| entry.0), Some(task));
                prop_assert_eq!(polled, None);
                Ok::<(), proptest::test_runner::TestCaseError>(())
            })?;
        }
    }

    #[tokio::test]
    async fn active_sticky_poller_keeps_preferred_offer() {
        let broker = InMemoryBroker::default();
        let sticky_queue = workflow_queue("sticky", None, None);
        let normal_queue = QueueKey {
            task_queue: TaskQueueName("normal".into()),
            ..sticky_queue.clone()
        };
        let worker = WorkerIdentity("worker-a".into());
        let task = DispatchableWorkflowTask {
            sticky_preferred: Some(worker.clone()),
            normal_queue: Some(normal_queue),
            sticky_deadline: Some(OffsetDateTime::UNIX_EPOCH),
            ..workflow_task(sticky_queue.clone())
        };

        let poll = {
            let broker = broker.clone();
            let queue = sticky_queue.clone();
            let worker = worker.clone();
            tokio::spawn(async move {
                broker
                    .poll_workflow_task(&queue, &worker, std::time::Duration::from_secs(1))
                    .await
            })
        };
        await_workflow_waiter(&broker, &sticky_queue).await;
        broker.publish_workflow_task(task.clone(), None).await;

        let delivered = poll
            .await
            .unwrap()
            .unwrap()
            .expect("sticky poll receives task")
            .into_queued()
            .expect("workflow task");
        assert_eq!(delivered.0, task);
    }

    proptest! {
        #[test]
        fn property_dedup_prevents_double_dispatch(seq in 1u64..8u64) {
            let rt = tokio::runtime::Runtime::new().unwrap();
            rt.block_on(async move {
                let broker = InMemoryBroker::default();
                let queue = workflow_queue("queue-a", None, None);
                let task = DispatchableWorkflowTask {
                    logical_seq: LogicalTaskSeq(seq),
                    ..workflow_task(queue.clone())
                };

                broker.publish_workflow_task(task.clone(), None).await;
                broker.publish_workflow_task(task.clone(), None).await;

                let first = broker
                    .poll_workflow_task(
                        &queue,
                        &WorkerIdentity("worker-a".into()),
                        std::time::Duration::from_millis(1),
                    )
                    .await
                    .unwrap();
                let second = broker
                    .poll_workflow_task(
                        &queue,
                        &WorkerIdentity("worker-a".into()),
                        std::time::Duration::from_millis(1),
                    )
                    .await
                    .unwrap();

                prop_assert_eq!(
                    first.and_then(|entry| entry.into_queued().map(|queued| queued.0)),
                    Some(task)
                );
                prop_assert_eq!(second, None);
                Ok::<(), proptest::test_runner::TestCaseError>(())
            })?;
        }
    }

    /// A started first task, as a reserved start hands it to the poll it reserved.
    fn reserved_start_task(queue: &QueueKey, worker: &WorkerIdentity) -> StartedWorkflowTask {
        let run_key = RunKey::new();
        let now = OffsetDateTime::now_utc();
        StartedWorkflowTask {
            scheduled_task_queue: queue.task_queue.clone(),
            run_key,
            run_id: tokeira_types::RunId::new(),
            workflow_id: tokeira_types::WorkflowId("reserved-start".into()),
            task_queue: queue.task_queue.clone(),
            previous_started_event_id: 0,
            last_event_id_at_start: 3,
            is_sticky_match: false,
            scheduled_time: now,
            started_time: now,
            workflow_task_timeout: TimeDuration::seconds(10),
            worker_identity: worker.clone(),
            target_worker_deployment_version_changed: false,
            advice: Default::default(),
            token: tokeira_types::WorkflowTaskToken {
                run_key,
                logical_seq: LogicalTaskSeq::ONE,
                started_event_id: 3,
                attempt: 1,
                shard_epoch: tokeira_types::ShardEpoch::ZERO,
            },
            origin: WorkerTaskOrigin::from_queue_key(
                queue,
                queue.task_queue.clone(),
                WorkerTaskClass::Workflow,
            ),
        }
    }

    /// Park a poll on `queue` and wait until it is on the wait list.
    async fn parked_poll(
        broker: &Arc<InMemoryBroker>,
        queue: &QueueKey,
        worker: &WorkerIdentity,
        wait_for: Duration,
    ) -> tokio::task::JoinHandle<Result<Option<WorkflowPollResult>>> {
        let poll = tokio::spawn({
            let (broker, queue, worker) = (broker.clone(), queue.clone(), worker.clone());
            async move {
                broker
                    .poll_workflow_activation(&queue, None, &worker, wait_for)
                    .await
            }
        });
        while !broker.queues_with_waiters().await.contains(queue) {
            tokio::task::yield_now().await;
        }
        poll
    }

    // Feature: reserved-poll-handoff, Property 1. A start that reserves a parked
    // poll has started its run's first workflow task for that poll; another task
    // published meanwhile must wait for another poll, or the first task waits out
    // its workflow-task timeout.
    #[tokio::test(start_paused = true)]
    async fn a_reserved_poll_takes_only_its_start_task() {
        let broker = Arc::new(InMemoryBroker::default());
        let queue = workflow_queue("reserved-poll", None, None);
        let worker = WorkerIdentity("reserved".into());
        let poll = parked_poll(&broker, &queue, &worker, Duration::from_secs(60)).await;
        let reserved = broker
            .try_reserve_poller(&queue)
            .await
            .expect("the parked poll is reserved");

        let other = workflow_task(queue.clone());
        broker.publish_workflow_task(other.clone(), None).await;
        tokio::time::sleep(Duration::from_millis(10)).await;
        assert!(!poll.is_finished(), "the reserved poll took nothing else");

        assert!(
            reserved.deliver(reserved_start_task(&queue, &worker), None),
            "the reserved poll is still there for its task"
        );
        let polled = poll.await.expect("poll task").expect("poll");
        assert!(matches!(polled, Some(WorkflowPollResult::Started(_))));
        let next = broker
            .poll_workflow_activation(&queue, None, &WorkerIdentity("next".into()), Duration::ZERO)
            .await
            .expect("poll");
        assert!(
            matches!(next, Some(WorkflowPollResult::Queued(task, _)) if task.run_key == other.run_key),
            "the other task waits for another poll"
        );
    }

    // Feature: reserved-poll-handoff, Property 1. A reserved poll takes no direct
    // query: it waits for its start's task.
    #[tokio::test(start_paused = true)]
    async fn a_reserved_poll_takes_no_query() {
        let broker = Arc::new(InMemoryBroker::default());
        let queue = workflow_queue("reserved-query", None, None);
        let worker = WorkerIdentity("reserved".into());
        let poll = parked_poll(&broker, &queue, &worker, Duration::from_secs(60)).await;
        let reserved = broker
            .try_reserve_poller(&queue)
            .await
            .expect("the parked poll is reserved");

        let (query_tx, _query_rx) = oneshot::channel();
        let _offer = broker
            .publish_query_task(QueryTask {
                claim: None,
                required_barrier: 0,
                priority_key: 0,
                run_key: RunKey::new(),
                query_type: "status".into(),
                query_args: Payloads::default(),
                queue: queue.clone(),
                origin: query_origin(&queue),
                sticky_preferred: None,
                sticky_queue: None,
                deadline: OffsetDateTime::now_utc() + TimeDuration::minutes(1),
                response_tx: query_tx,
            })
            .await;
        tokio::time::sleep(Duration::from_millis(10)).await;
        assert!(!poll.is_finished(), "the reserved poll took no query");

        assert!(reserved.deliver(reserved_start_task(&queue, &worker), None));
        let polled = poll.await.expect("poll task").expect("poll");
        assert!(matches!(polled, Some(WorkflowPollResult::Started(_))));
    }

    // Feature: reserved-poll-handoff, Property 1. A start's commit can outlast the
    // poll's deadline; the poll waits for its task.
    #[tokio::test(start_paused = true)]
    async fn a_reserved_poll_outlasts_its_deadline_for_its_start_task() {
        let broker = Arc::new(InMemoryBroker::default());
        let queue = workflow_queue("reserved-deadline", None, None);
        let worker = WorkerIdentity("reserved".into());
        let poll = parked_poll(&broker, &queue, &worker, Duration::from_secs(1)).await;
        let reserved = broker
            .try_reserve_poller(&queue)
            .await
            .expect("the parked poll is reserved");

        tokio::time::sleep(Duration::from_secs(5)).await;
        assert!(
            !poll.is_finished(),
            "the reserved poll stays past its deadline"
        );

        assert!(reserved.deliver(reserved_start_task(&queue, &worker), None));
        let polled = poll.await.expect("poll task").expect("poll");
        assert!(matches!(polled, Some(WorkflowPollResult::Started(_))));
    }

    // Feature: reserved-poll-handoff, Property 1. A start can reserve a poll in the
    // moment in which another node takes the queue over. The task is started for this
    // poll and has nowhere else to go, so the poll leaves only without it.
    #[tokio::test(start_paused = true)]
    async fn a_reserved_poll_outlasts_its_queues_move_for_its_start_task() {
        for returned in [false, true] {
            let broker = Arc::new(InMemoryBroker::default());
            let queue = workflow_queue("reserved-move", None, None);
            let worker = WorkerIdentity("reserved".into());
            let moved = Arc::new(Notify::new());
            let mut poll = tokio::spawn({
                let (broker, queue, worker) = (broker.clone(), queue.clone(), worker.clone());
                let moved = moved.clone();
                async move {
                    broker
                        .poll_workflow_activation_until_moved(
                            &queue,
                            None,
                            false,
                            &worker,
                            Duration::from_secs(60),
                            moved.notified(),
                        )
                        .await
                }
            });
            while !broker.queues_with_waiters().await.contains(&queue) {
                tokio::task::yield_now().await;
            }

            moved.notify_one();
            let reserved = broker
                .try_reserve_poller(&queue)
                .await
                .expect("the poll has not run since the move");
            assert!(
                tokio::time::timeout(Duration::from_secs(5), &mut poll)
                    .await
                    .is_err(),
                "the reserved poll waits for its start"
            );

            if returned {
                broker.return_reserved_poller(reserved).await;
                let polled = poll.await.expect("poll task").expect("poll");
                assert!(polled.is_none(), "a poll handed back leaves the queue");
                assert!(!broker.queues_with_waiters().await.contains(&queue));
            } else {
                assert!(reserved.deliver(reserved_start_task(&queue, &worker), None));
                let polled = poll.await.expect("poll task").expect("poll");
                assert!(matches!(polled, Some(WorkflowPollResult::Started(_))));
            }
        }
    }

    // Feature: reserved-poll-handoff, Property 2. A start that doesn't commit hands
    // its reservation back, and the poll carries on as if it had never been
    // reserved: it takes ready work, and keeps its deadline.
    #[tokio::test(start_paused = true)]
    async fn a_returned_reservation_resumes_the_poll() {
        let broker = Arc::new(InMemoryBroker::default());
        let queue = workflow_queue("returned-reservation", None, None);
        let worker = WorkerIdentity("returned".into());
        let poll = parked_poll(&broker, &queue, &worker, Duration::from_secs(60)).await;
        let reserved = broker
            .try_reserve_poller(&queue)
            .await
            .expect("the parked poll is reserved");
        let other = workflow_task(queue.clone());
        broker.publish_workflow_task(other.clone(), None).await;
        tokio::time::sleep(Duration::from_millis(10)).await;
        assert!(!poll.is_finished());

        broker.return_reserved_poller(reserved).await;
        let polled = poll.await.expect("poll task").expect("poll");
        assert!(
            matches!(polled, Some(WorkflowPollResult::Queued(task, _)) if task.run_key == other.run_key),
            "the returned poll takes the ready task"
        );

        let poll = parked_poll(&broker, &queue, &worker, Duration::from_secs(1)).await;
        let reserved = broker
            .try_reserve_poller(&queue)
            .await
            .expect("the parked poll is reserved");
        tokio::time::sleep(Duration::from_secs(5)).await;
        broker.return_reserved_poller(reserved).await;
        let polled = poll.await.expect("poll task").expect("poll");
        assert!(
            polled.is_none(),
            "a poll handed back past its deadline returns empty"
        );
        assert!(
            !broker.queues_with_waiters().await.contains(&queue),
            "and leaves the wait list"
        );
    }

    #[derive(Clone, Debug)]
    enum Meanwhile {
        Task,
        Query,
        Wait(u64),
    }

    fn meanwhile() -> impl Strategy<Value = Meanwhile> {
        prop_oneof![
            Just(Meanwhile::Task),
            Just(Meanwhile::Query),
            (1u64..=30).prop_map(Meanwhile::Wait),
        ]
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(64))]

        // Feature: reserved-poll-handoff, Property 1. Whatever reaches its queue,
        // and however long its start takes, a reserved poll returns its start's
        // task and takes nothing else first.
        #[test]
        fn a_reserved_poll_returns_its_start_task_whatever_happens_meanwhile(
            events in prop::collection::vec(meanwhile(), 0..6)
        ) {
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_time()
                .start_paused(true)
                .build()
                .expect("runtime");
            runtime.block_on(async {
                let broker = Arc::new(InMemoryBroker::default());
                let queue = workflow_queue("reserved-property", None, None);
                let worker = WorkerIdentity("reserved".into());
                let poll = parked_poll(&broker, &queue, &worker, Duration::from_secs(10)).await;
                let reserved = broker
                    .try_reserve_poller(&queue)
                    .await
                    .expect("the parked poll is reserved");
                let mut published = 0;
                let mut queries = Vec::new();
                for event in &events {
                    match event {
                        Meanwhile::Task => {
                            broker.publish_workflow_task(workflow_task(queue.clone()), None).await;
                            published += 1;
                        }
                        Meanwhile::Query => {
                            let (query_tx, query_rx) = oneshot::channel();
                            let offer = broker
                                .publish_query_task(QueryTask {
                                    claim: None,
                                    required_barrier: 0,
                                    priority_key: 0,
                                    run_key: RunKey::new(),
                                    query_type: "status".into(),
                                    query_args: Payloads::default(),
                                    queue: queue.clone(),
                                    origin: query_origin(&queue),
                                    sticky_preferred: None,
                                    sticky_queue: None,
                                    deadline: OffsetDateTime::now_utc() + TimeDuration::minutes(5),
                                    response_tx: query_tx,
                                })
                                .await;
                            queries.push((offer, query_rx));
                        }
                        Meanwhile::Wait(seconds) => {
                            tokio::time::sleep(Duration::from_secs(*seconds)).await;
                        }
                    }
                    tokio::time::sleep(Duration::from_millis(10)).await;
                    prop_assert!(!poll.is_finished(), "the reserved poll took nothing after {event:?}");
                }

                let start = reserved_start_task(&queue, &worker);
                let run_key = start.run_key;
                prop_assert!(reserved.deliver(start, None));
                let polled = poll.await.expect("poll task").expect("poll");
                prop_assert!(
                    matches!(polled, Some(WorkflowPollResult::Started(task)) if task.run_key == run_key),
                    "the reserved poll returns its start's task"
                );
                let mut left = 0;
                while let Some(WorkflowPollResult::Queued(..)) = broker
                    .poll_workflow_task(&queue, &WorkerIdentity("next".into()), Duration::ZERO)
                    .await
                    .expect("poll")
                {
                    left += 1;
                }
                prop_assert_eq!(left, published, "every task published meanwhile waits for another poll");
                Ok(())
            })?;
        }
    }
    proptest! {
        #![proptest_config(ProptestConfig::with_cases(100))]
        // Feature: activity-queue-home-delivery, Property 2: mixed arrivals retain the local priority/fairness ordering and the original deadline.
        #[test]
        fn activity_common_admission_ordering(
            items in prop::collection::vec((1i32..6, 0u8..3, 0u8..3), 2..45),
            fairness in any::<bool>(), priority_enabled in any::<bool>(), versioned in any::<bool>(), rate_blocked in any::<bool>(),
        ) {
            tokio::runtime::Builder::new_current_thread().enable_all().start_paused(true).build().unwrap().block_on(async {
                let mut queue = activity_queue("common-admission");
                if versioned { queue.deployment = Some(DeploymentId("deployment".into())); queue.build_id = Some(BuildId(String::new())); }
                let assignment = QueueHome { id: ShardId(0), generation: 1, cancel: Default::default(), deadline: Default::default() };
                let mixed = InMemoryActivityBroker::with_discovery(Arc::new(PolicyHome(assignment.clone())));
                let baseline = InMemoryActivityBroker::default();
                let mode = DeliveryMode { priority_enabled, fairness_enabled: fairness, auto_enable: false };
                for broker in [&mixed, &baseline] { set_activity_mode(broker, mode); }
                let policy = Arc::new(crate::RepositoryBackedTaskQueueConfigStore::new(Arc::new(tokeira_storage::InMemoryStore::default())));
                policy.hydrate().await.unwrap();
                let metadata = || TaskQueueConfigMetadata { reason: "test".into(), update_identity: "test".into(), update_time: OffsetDateTime::UNIX_EPOCH };
                if rate_blocked {
                    policy.apply(activity_config_key(&queue), crate::TaskQueueConfigPatch { queue_rate_limit: crate::TaskQueueConfigFieldPatch::Set((Some(0.0), metadata())), ..Default::default() }, 1000).await.unwrap();
                    for broker in [&mixed, &baseline] { broker.set_task_queue_config_store(policy.clone()); }
                }
                let wall = OffsetDateTime::UNIX_EPOCH;
                for (index, (band, group, source)) in items.iter().enumerate() {
                    let task = named_activity_task(&queue, index.to_string(), priority(*band, &format!("group-{group}"), f32::from(*group + 1)));
                    baseline.publish_activity_task(task.clone(), None).await.unwrap();
                    let offer = crate::ActivityQueueOffer { task, execution_home: ShardId(7), dispatch_at: wall, expires_at: wall + time::Duration::seconds(1) };
                    let mut reservation = mixed.reserve_offers(&assignment, &queue, 1).await;
                    let source = match source { 0 => OfferSource::Local, 1 => OfferSource::Pushed, _ => OfferSource::Discovered };
                    let (a, b, c) = tokio::join!(
                        mixed.admit_activity_offer(offer.clone(), Some(&assignment), source, wall, Some(&mut reservation)),
                        mixed.admit_activity_offer(offer.clone(), Some(&assignment), OfferSource::Pushed, wall, None),
                        mixed.admit_activity_offer(offer, Some(&assignment), OfferSource::Discovered, wall, None),
                    );
                    prop_assert_eq!([a, b, c].iter().filter(|outcome| **outcome == crate::ActivityOfferOutcome::Admitted).count(), 1);
                    prop_assert_eq!([a, b, c].iter().filter(|outcome| **outcome == crate::ActivityOfferOutcome::Known).count(), 2);
                }
                if rate_blocked {
                    for broker in [&mixed, &baseline] { prop_assert!(broker.poll_activity_task(&queue, Duration::ZERO).await.unwrap().is_none()); }
                    policy.apply(activity_config_key(&queue), crate::TaskQueueConfigPatch { queue_rate_limit: crate::TaskQueueConfigFieldPatch::Set((None, metadata())), ..Default::default() }, 1000).await.unwrap();
                }
                for _ in 0..items.len() {
                    let a = mixed.poll_activity_offer_for_worker(&queue, &WorkerIdentity(String::new()), Duration::ZERO).await.unwrap().unwrap();
                    let b = baseline.poll_activity_task(&queue, Duration::ZERO).await.unwrap().unwrap().0;
                    prop_assert_eq!(&a.task.activity_id, &b.activity_id);
                    prop_assert_eq!(a.execution_home, Some(ShardId(7)));
                }
                let task = named_activity_task(&queue, "expires", priority(1, "", 0.0));
                let mut offer = crate::ActivityQueueOffer { task, execution_home: ShardId(7), dispatch_at: wall, expires_at: wall + time::Duration::seconds(1) };
                prop_assert_eq!(mixed.admit_activity_offer(offer.clone(), Some(&assignment), OfferSource::Local, wall, None).await, crate::ActivityOfferOutcome::Admitted);
                tokio::time::advance(Duration::from_millis(500)).await;
                offer.expires_at += time::Duration::seconds(4);
                prop_assert_eq!(mixed.admit_activity_offer(offer.clone(), Some(&assignment), OfferSource::Discovered, wall + time::Duration::milliseconds(500), None).await, crate::ActivityOfferOutcome::Known);
                tokio::time::advance(Duration::from_millis(500)).await;
                prop_assert!(mixed.poll_activity_task(&queue, Duration::ZERO).await.unwrap().is_none());
                prop_assert_eq!(mixed.admit_activity_offer(offer.clone(), Some(&assignment), OfferSource::Discovered, wall + time::Duration::seconds(1), None).await, crate::ActivityOfferOutcome::Admitted);
                assignment.cancel.cancel();
                prop_assert_eq!(mixed.admit_activity_offer(offer, Some(&assignment), OfferSource::Pushed, wall + time::Duration::seconds(1), None).await, crate::ActivityOfferOutcome::NotHome);
                Ok(())
            })?;
        }
    }

    // Offers leave the broker after a few seconds and are found again. A task's
    // age runs from its creation (service/matching/pri_task_reader.go:139-153,292 @ v1.32.0).
    #[tokio::test(start_paused = true)]
    async fn an_activity_found_again_keeps_its_age() {
        let mut queue = activity_queue("rediscovered");
        queue.deployment = Some(DeploymentId("d".into()));
        queue.build_id = Some(BuildId("blue".into()));
        let home = QueueHome {
            id: ShardId(0),
            generation: 1,
            cancel: Default::default(),
            deadline: Default::default(),
        };
        let broker = InMemoryActivityBroker::with_discovery(Arc::new(PolicyHome(home.clone())));
        let created = OffsetDateTime::UNIX_EPOCH;
        let mut offer = crate::ActivityQueueOffer {
            task: activity_task(queue.clone()),
            execution_home: ShardId(7),
            dispatch_at: created,
            expires_at: created + TimeDuration::seconds(1),
        };
        assert_eq!(
            broker
                .admit_activity_offer(
                    offer.clone(),
                    Some(&home),
                    OfferSource::Local,
                    created,
                    None
                )
                .await,
            crate::ActivityOfferOutcome::Admitted
        );
        tokio::time::advance(Duration::from_secs(1)).await;
        offer.expires_at += TimeDuration::seconds(1);
        assert_eq!(
            broker
                .admit_activity_offer(
                    offer,
                    Some(&home),
                    OfferSource::Discovered,
                    created + TimeDuration::seconds(1),
                    None,
                )
                .await,
            crate::ActivityOfferOutcome::Admitted
        );
        let (polled, matched) =
            crate::scope_poll_match(None, broker.poll_activity_task(&queue, Duration::ZERO)).await;
        assert!(polled.unwrap().is_some());
        // No dispatch revision means that the task is pinned.
        assert_eq!(
            matched.unwrap().backlog.own.total(),
            (1, Duration::from_secs(1))
        );
    }

    fn clocked_broker() -> InMemoryBroker {
        InMemoryBroker::default().with_clock(Arc::new(crate::test_clock::TestClock::new()))
    }

    /// Poll `queue` as the edge does, returning what the poll took and the
    /// match it recorded.
    async fn scoped_workflow_poll(
        broker: &InMemoryBroker,
        queue: &QueueKey,
        sticky: bool,
    ) -> (Option<WorkflowPollResult>, Option<PollMatch>) {
        let (polled, matched) = crate::scope_poll_match(
            None,
            broker.poll_workflow_activation_with_kind(
                queue,
                None,
                sticky,
                &WorkerIdentity("scaling".into()),
                Duration::ZERO,
            ),
        )
        .await;
        (polled.expect("poll"), matched)
    }

    // A poll that took a workflow task older than the backlog threshold adds a
    // poller even though the queue's rates are balanced: the task is backlog
    // until its start ends.
    #[tokio::test(start_paused = true)]
    async fn a_poll_that_took_an_aged_workflow_task_adds_a_poller() {
        let broker = clocked_broker();
        let queue = workflow_queue("scaling-aged", None, None);
        broker
            .publish_workflow_task(workflow_task(queue.clone()), None)
            .await;
        tokio::time::advance(poller_scaling::SCALING_BACKLOG_AGE + Duration::from_millis(50)).await;
        let poll_started = Instant::now();
        let (polled, matched) = scoped_workflow_poll(&broker, &queue, false).await;
        assert!(matches!(polled, Some(WorkflowPollResult::Queued(..))));
        let matched = matched.expect("the take records its match");
        assert_eq!(
            matched.backlog.default.total(),
            (
                1,
                poller_scaling::SCALING_BACKLOG_AGE + Duration::from_millis(50)
            )
        );
        assert_eq!(
            broker
                .poller_scaling_decision(
                    &queue,
                    &matched,
                    poll_started,
                    1,
                    false,
                    Versions::default
                )
                .await,
            Some(1)
        );
    }

    #[tokio::test(start_paused = true)]
    async fn workflow_rates_add_a_poller_on_normal_and_sticky_queues() {
        for sticky in [false, true] {
            let broker = clocked_broker();
            let queue = workflow_queue("scaling-rates", None, None);
            let worker = WorkerIdentity("scaling".into());
            assert!(broker.record_workflow_poller(&queue, &worker).await);
            for _ in 0..3 {
                let mut task = workflow_task(queue.clone());
                task.sticky_preferred = sticky.then(|| worker.clone());
                broker.publish_workflow_task(task, None).await;
            }
            tokio::time::advance(Duration::from_millis(10)).await;
            let poll_started = Instant::now();
            let (_, matched) = scoped_workflow_poll(&broker, &queue, sticky).await;
            let matched = matched.expect("the take records its match");
            assert_eq!(
                broker
                    .poller_scaling_decision(
                        &queue,
                        &matched,
                        poll_started,
                        1,
                        sticky,
                        Versions::default
                    )
                    .await,
                Some(1)
            );
            if sticky {
                assert!(broker.backlog_stats_by_priority(&queue).await.is_empty());
            }
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_slow_start_does_not_age_remaining_workflow_or_activity_tasks() {
        let workflows = clocked_broker();
        let activities = InMemoryActivityBroker::default();
        let workflow = workflow_queue("workflow", None, None);
        let activity = activity_queue("activity");
        // Six adds and five dispatches put both rates exactly at the
        // threshold, isolating the age of the last ready task.
        for _ in 0..6 {
            workflows
                .publish_workflow_task(workflow_task(workflow.clone()), None)
                .await;
            activities
                .publish_activity_task(activity_task(activity.clone()), None)
                .await
                .unwrap();
        }
        for _ in 0..4 {
            assert!(
                scoped_workflow_poll(&workflows, &workflow, false)
                    .await
                    .0
                    .is_some()
            );
            assert!(
                activities
                    .poll_activity_task(&activity, Duration::ZERO)
                    .await
                    .unwrap()
                    .is_some()
            );
        }
        let young = Duration::from_millis(100);
        tokio::time::advance(young).await;
        let began = Instant::now();
        let (_, workflow_match) = scoped_workflow_poll(&workflows, &workflow, false).await;
        let (_, activity_match) = crate::scope_poll_match(
            None,
            activities.poll_activity_task(&activity, Duration::ZERO),
        )
        .await;
        let workflow_match = workflow_match.unwrap();
        let activity_match = activity_match.unwrap();
        for matched in [workflow_match, activity_match] {
            assert_eq!(matched.backlog.default.total(), (2, young));
        }
        tokio::time::advance(Duration::from_millis(900)).await;
        assert_eq!(
            workflows
                .poller_scaling_decision(
                    &workflow,
                    &workflow_match,
                    began,
                    1,
                    false,
                    Versions::default
                )
                .await,
            None
        );
        assert_eq!(
            activities
                .poller_scaling_decision(&activity, &activity_match, began, 1, Versions::default)
                .await,
            None
        );
    }

    #[tokio::test(start_paused = true)]
    async fn another_poll_cannot_hide_the_oldest_ready_task_at_the_match() {
        let broker = clocked_broker();
        let queue = workflow_queue("sticky", None, None);
        let worker = WorkerIdentity("scaling".into());
        assert!(broker.record_workflow_poller(&queue, &worker).await);
        let mut older = workflow_task(queue.clone());
        older.sticky_preferred = Some(WorkerIdentity("other".into()));
        assert!(
            broker
                .record_workflow_poller(&queue, older.sticky_preferred.as_ref().unwrap())
                .await
        );
        broker.publish_workflow_task(older, None).await;
        tokio::time::advance(Duration::from_millis(300)).await;
        let mut newer = workflow_task(queue.clone());
        newer.sticky_preferred = Some(worker);
        broker.publish_workflow_task(newer, None).await;
        let began = Instant::now();
        let (_, matched) = scoped_workflow_poll(&broker, &queue, true).await;
        let matched = matched.unwrap();
        assert_eq!(
            matched.backlog.default.total(),
            (2, Duration::from_millis(300))
        );
        assert!(
            broker
                .poll_workflow_task(&queue, &WorkerIdentity("other".into()), Duration::ZERO)
                .await
                .unwrap()
                .is_some()
        );
        assert_eq!(
            broker
                .poller_scaling_decision(&queue, &matched, began, 1, true, Versions::default)
                .await,
            Some(1)
        );
    }

    #[tokio::test(start_paused = true)]
    async fn a_query_match_samples_the_polled_tier_even_with_sticky_preference() {
        for sticky in [false, true] {
            let broker = clocked_broker();
            let queue = workflow_queue("shared-name", None, None);
            let worker = WorkerIdentity("scaling".into());
            let other = WorkerIdentity("other".into());
            assert!(broker.record_workflow_poller(&queue, &worker).await);
            assert!(broker.record_workflow_poller(&queue, &other).await);
            let mut older = workflow_task(queue.clone());
            older.sticky_preferred = Some(other.clone());
            broker.publish_workflow_task(older, None).await;
            tokio::time::advance(Duration::from_millis(300)).await;

            let (response_tx, _rx) = oneshot::channel();
            let _offer = broker
                .publish_query_task(QueryTask {
                    claim: None,
                    required_barrier: 0,
                    priority_key: 0,
                    run_key: RunKey::new(),
                    query_type: "preferred".into(),
                    query_args: Payloads::default(),
                    queue: queue.clone(),
                    origin: query_origin(&queue),
                    sticky_preferred: Some(worker.clone()),
                    sticky_queue: None,
                    deadline: broker.clock.now() + TimeDuration::minutes(1),
                    response_tx,
                })
                .await;
            let began = Instant::now();
            let (polled, matched) = scoped_workflow_poll(&broker, &queue, sticky).await;
            let Some(WorkflowPollResult::Query(query)) = polled else {
                panic!("expected a query");
            };
            assert_eq!(query.sticky_preferred, Some(worker));
            let matched = matched.unwrap();
            assert_eq!(
                matched.backlog.default.total(),
                if sticky {
                    (1, Duration::from_millis(300))
                } else {
                    (0, Duration::ZERO)
                }
            );
            assert!(
                broker
                    .poll_workflow_task(&queue, &other, Duration::ZERO)
                    .await
                    .unwrap()
                    .is_some()
            );
            assert_eq!(
                broker
                    .poller_scaling_decision(&queue, &matched, began, 1, sticky, Versions::default)
                    .await,
                sticky.then_some(1)
            );
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_normal_poll_does_not_count_a_taken_sticky_task_as_its_backlog() {
        let broker = clocked_broker();
        let queue = workflow_queue("shared-name", None, None);
        let worker = WorkerIdentity("scaling".into());
        assert!(broker.record_workflow_poller(&queue, &worker).await);
        let mut task = workflow_task(queue.clone());
        task.sticky_preferred = Some(worker);
        broker.publish_workflow_task(task, None).await;
        tokio::time::advance(Duration::from_millis(300)).await;
        let (polled, matched) = scoped_workflow_poll(&broker, &queue, false).await;
        assert!(matches!(polled, Some(WorkflowPollResult::Queued(..))));
        let matched = matched.unwrap();
        assert_eq!(matched.backlog, MatchBacklog::default());
    }

    // A workflow poll that waited a second or more drops a poller.
    #[tokio::test(start_paused = true)]
    async fn a_workflow_poll_that_waited_a_second_drops_a_poller() {
        let broker = clocked_broker();
        let queue = workflow_queue("scaling-wait", None, None);
        let poll_started = Instant::now();
        tokio::time::advance(poller_scaling::SCALING_WAIT_TIME).await;
        broker
            .publish_workflow_task(workflow_task(queue.clone()), None)
            .await;
        let (_, matched) = scoped_workflow_poll(&broker, &queue, false).await;
        let matched = matched.expect("the take records its match");
        assert_eq!(
            broker
                .poller_scaling_decision(
                    &queue,
                    &matched,
                    poll_started,
                    1,
                    false,
                    Versions::default
                )
                .await,
            Some(-1)
        );
    }

    // A task a start hands to the poll it reserved is a sync match: it counts
    // as added and dispatched, is never backlog, and the poll's wait ends at the
    // reservation, however long the start took.
    #[tokio::test(start_paused = true)]
    async fn a_reserved_hand_off_is_a_sync_match_timed_at_the_reservation() {
        let broker = Arc::new(clocked_broker());
        let queue = workflow_queue("scaling-hand-off", None, None);
        let worker = WorkerIdentity("scaling".into());
        let poll_started = Instant::now();
        let poll = tokio::spawn({
            let (broker, queue, worker) = (broker.clone(), queue.clone(), worker.clone());
            async move {
                crate::scope_poll_match(
                    None,
                    broker.poll_workflow_activation(&queue, None, &worker, Duration::from_secs(60)),
                )
                .await
            }
        });
        while !broker.queues_with_waiters().await.contains(&queue) {
            tokio::task::yield_now().await;
        }
        tokio::time::advance(Duration::from_millis(100)).await;
        let reserved = broker
            .try_reserve_poller(&queue)
            .await
            .expect("the parked poll is reserved");
        tokio::time::advance(poller_scaling::SCALING_WAIT_TIME * 2).await;
        assert!(reserved.deliver(
            reserved_start_task(&queue, &worker),
            Some(&priority(1, "", 1.0))
        ));
        let (polled, matched) = poll.await.expect("poll task");
        assert!(matches!(
            polled.expect("poll"),
            Some(WorkflowPollResult::Started(_))
        ));
        let matched = matched.expect("the hand-off records its match");
        assert_eq!(matched.waited(poll_started), Duration::from_millis(100));
        assert_eq!(matched.backlog, MatchBacklog::default());
        tokio::time::advance(Duration::from_millis(100)).await;
        assert_eq!(
            broker
                .poller_scaling_decision(
                    &queue,
                    &matched,
                    poll_started,
                    1,
                    false,
                    Versions::default
                )
                .await,
            None
        );
        let rates = broker.backlog_stats_by_priority(&queue).await;
        let rates = rates
            .get(&1)
            .expect("a started task counts under its workflow's priority key");
        assert!(rates.add_rate > 0.0);
        assert_eq!(rates.add_rate, rates.dispatch_rate);
    }

    #[tokio::test(start_paused = true)]
    async fn a_hand_off_keeps_the_ready_backlog_seen_at_reservation() {
        for (age, aged) in [
            (poller_scaling::SCALING_BACKLOG_AGE, false),
            (
                poller_scaling::SCALING_BACKLOG_AGE + Duration::from_millis(1),
                true,
            ),
        ] {
            let broker = clocked_broker();
            let queue = workflow_queue("reserved", None, None);
            let worker = WorkerIdentity("reserved".into());
            let began = Instant::now();
            let poll = crate::scope_poll_match(
                None,
                broker.poll_workflow_activation(&queue, None, &worker, Duration::from_secs(60)),
            );
            tokio::pin!(poll);
            tokio::select! {
                _ = &mut poll => panic!("poll completed before reservation"),
                _ = async {
                    while !broker.queues_with_waiters().await.contains(&queue) {
                        tokio::task::yield_now().await;
                    }
                } => {}
            }
            broker
                .publish_workflow_task(workflow_task(queue.clone()), None)
                .await;
            tokio::time::advance(age).await;
            let reserved = broker.try_reserve_poller(&queue).await.unwrap();
            assert!(
                scoped_workflow_poll(&broker, &queue, false)
                    .await
                    .0
                    .is_some()
            );
            assert!(reserved.deliver(reserved_start_task(&queue, &worker), None));
            let (polled, matched) = poll.await;
            assert!(matches!(
                polled.unwrap(),
                Some(WorkflowPollResult::Started(_))
            ));
            let matched = matched.unwrap();
            assert_eq!(matched.backlog.default.total(), (1, age));
            assert_eq!(
                broker
                    .poller_scaling_decision(&queue, &matched, began, 1, false, Versions::default)
                    .await,
                aged.then_some(1)
            );
        }
    }

    #[tokio::test(start_paused = true)]
    async fn an_activity_match_finds_aged_backlog_behind_younger_tasks() {
        let broker = InMemoryActivityBroker::default();
        let queue = activity_queue("activity-priorities");
        broker
            .publish_activity_task(
                named_activity_task(&queue, "old", priority(5, "", 1.0)),
                None,
            )
            .await
            .unwrap();
        tokio::time::advance(Duration::from_millis(300)).await;
        for id in ["first", "second"] {
            broker
                .publish_activity_task(named_activity_task(&queue, id, priority(1, "", 1.0)), None)
                .await
                .unwrap();
        }
        let (polled, matched) =
            crate::scope_poll_match(None, broker.poll_activity_task(&queue, Duration::ZERO)).await;
        assert!(polled.unwrap().is_some());
        let matched = matched.unwrap();
        assert_eq!(
            matched.backlog.default.total(),
            (3, Duration::from_millis(300))
        );
    }

    // A poll that took an activity task older than the backlog threshold adds
    // a poller.
    #[tokio::test(start_paused = true)]
    async fn a_poll_that_took_an_aged_activity_task_adds_a_poller() {
        let broker = InMemoryActivityBroker::default();
        let queue = activity_queue("scaling-activity");
        broker
            .publish_activity_task(activity_task(queue.clone()), None)
            .await
            .expect("publish");
        tokio::time::advance(poller_scaling::SCALING_BACKLOG_AGE + Duration::from_millis(50)).await;
        let poll_started = Instant::now();
        let (polled, matched) =
            crate::scope_poll_match(None, broker.poll_activity_task(&queue, Duration::ZERO)).await;
        assert!(polled.expect("poll").is_some());
        let matched = matched.expect("the take records its match");
        assert_eq!(
            broker
                .poller_scaling_decision(&queue, &matched, poll_started, 1, Versions::default)
                .await,
            Some(1)
        );
    }

    // Activity rates count each task under its own priority key.
    #[tokio::test(start_paused = true)]
    async fn activity_rates_count_by_priority() {
        let broker = InMemoryActivityBroker::default();
        let queue = activity_queue("scaling-activity-rates");
        assert!(broker.backlog_stats_by_priority(&queue).await.is_empty());
        broker
            .publish_activity_task(
                named_activity_task(&queue, "high", priority(1, "", 1.0)),
                None,
            )
            .await
            .expect("publish");
        broker
            .publish_activity_task(
                named_activity_task(&queue, "low", priority(5, "", 1.0)),
                None,
            )
            .await
            .expect("publish");
        tokio::time::advance(Duration::from_millis(100)).await;
        let rates = broker.backlog_stats_by_priority(&queue).await;
        assert_eq!(rates.keys().copied().collect::<Vec<_>>(), vec![1, 5]);
        assert!(
            rates
                .values()
                .all(|rates| rates.add_rate > 0.0 && rates.dispatch_rate == 0.0)
        );
    }
}

#[cfg(all(test, feature = "test-support"))]
#[path = "broker_determinism_tests.rs"]
mod determinism_tests;
