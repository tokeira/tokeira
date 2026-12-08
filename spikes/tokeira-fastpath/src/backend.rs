//! The fast-path backend: workflow runs as [`WorkflowRun`] components on a CHASM
//! engine over a [`DurableNodeStore`], with the matching, polling and reads the
//! edge needs.
//!
//! It answers what the existing runtime answers for the stage 1 surface (start,
//! signal, workflow-task poll/complete/fail, activity poll/complete/fail) and
//! serves the reads the edge makes for those runs (state, history, current run).
//! [`crate::route`] puts it behind the edge's existing seams, per namespace.
//!
//! **Matching is disposable.** Dispatch tasks reach a per-queue in-memory list
//! through the engine's side-effect executors, after commit. Losing the lists
//! loses no work: the committed outbox still holds every dispatch, and
//! [`OutboxRebuildScanner`] delivers it again after a restart. A list may hold an
//! entry that is stale (its task already started, or superseded); starting it is
//! a fenced transition the kernel refuses, and the poll moves on.
//!
//! **What the fast path strips.** A completion's eager activity starts are
//! dropped before the kernel sees them, so every activity goes through
//! dispatch. Eager activity execution is off by default in v1.31.0
//! (`system.enableActivityEagerExecution`).
//!
//! **Sticky queues are matching queues like any other.** A completion's sticky
//! attributes reach the kernel, which schedules the run's next task on the
//! worker's sticky queue. Dispatch puts it there while that queue has a poller,
//! or had one in the last ten seconds, and on the run's normal queue otherwise;
//! the task keeps its sticky schedule-to-start deadline either way, as in
//! v1.31.0. A sticky poll takes only from its sticky queue. A task started from
//! the sticky queue carries the history after the run's previous started event;
//! one started from the normal queue clears the stickiness and carries it all.
//! A direct query goes to the sticky worker first and, if no answer comes within
//! the sticky window, clears the stickiness and goes to the normal queue
//! ([`FastPath::query`]).
//!
//! **The inline workflow task is kept.** A completion that asks for its
//! successor (`ReturnNewWorkflowTask`) gets it started in the same transition
//! and returned in the completion's response, never through matching
//! ([`FastPath::complete_workflow_task`]).
//!
//! **So is eager workflow start.** A start that asks for eager execution, and
//! that v1.31.0 would admit, gets its first workflow task started in the start's
//! own transition and returned in the start's response, never through matching
//! ([`FastPath::start`]).

use std::{
    collections::{BTreeMap, HashMap, VecDeque},
    sync::{
        Arc, Mutex, OnceLock, RwLock,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    time::Duration,
};

use anyhow::{Context as _, Result, anyhow};
use async_trait::async_trait;
use time::OffsetDateTime;
use tokeira_chasm::{
    BusinessIdPolicy, ChasmError, Component, ComponentRef, ExecutionKey, MutableContext, Registry,
    ScheduledTask, Task, archetype_id_for_fqn,
};
use tokeira_edge::HistoryWaitRegistry;
use tokeira_kernel::{
    ActivityCompletedByIdRequest, ActivityResolution, ActivityResolvedRequest, ActivityStartMode,
    ActivityStartRequest, CallbackSpec, CancelRequest, Command, CompletionWorkflowTaskStart,
    ContinueAsNewAdvicePolicy, CronContinuation, DispatchOp, FieldChange, HistoryEvent,
    HistoryEventKind, Reject, ResetStickyRequest, RetryContinuation, SignalRequest,
    StartAndUpdateRequest, StartRequest, StartWorkflowTaskRequest,
    TerminateOnWorkflowTaskFailedRequest, TerminateRequest, UpdateEventOutcome,
    UpdateExecutionOptionsRequest, UpdateProtocolBody, UpdateRequest, VersioningOverrideChange,
    WORKFLOW_START_DELAY_TIMER_ID, WorkflowCommand, WorkflowIdConflictPolicy,
    WorkflowIdReusePolicy, WorkflowState, WorkflowTaskCompletedRequest, WorkflowTaskFailedCause,
    WorkflowTaskFailedRequest, WorkflowTaskType, deadline_after,
    limits::FAIL_UPDATE_WORKFLOW_TASK_ATTEMPT, merge_priority,
};
use tokeira_runtime::{
    ActivityHeartbeatOutcome, ActivityTaskNotFound, ActivityTaskNotFoundCause,
    ActivityTokenResolutionError, BufferedQuery, BufferedQueryRegistry,
    ConsistentQueryBufferExceeded, InvalidWorkflowCommand, KernelRejected, MultiOperationError,
    MultiOperationResult, MutationMetadata, NexusNamespaceResolver, QueryResult, QueryTask,
    QueryTimedOut, StartRejectReason, StartWorkflowResult, StartedActivityTask,
    StartedWorkflowTask, UPDATE_WORKFLOW_TASK_FAILING, UpdateAbortedByClosingWorkflow,
    UpdateLifecycleError, UpdateLifecycleSnapshot, UpdateLifecycleStage, UpdateMessageNotFound,
    UpdateOutcome, UpdatePaused, UpdateWaitPolicy, WorkflowActivation, WorkflowClosing,
    WorkflowNotReady,
    chasm::{
        ChasmEngine, ChasmTimerSweeper, DispatchMultiplexer, NoopVisibilitySink,
        OutboxRebuildScanner, SideEffectExecutor, TimeoutEvaluator, TypedEngine, VisibilitySink,
    },
    retry::ActivityFailure,
};
use tokeira_storage::ChasmNodeRepository;
use tokeira_types::{
    ActivityTaskToken, BuildId, DeploymentId, EventPrincipal, ExecutionRef, ExecutionStatus,
    LogicalTaskSeq, NamespaceId, Payload, Payloads, QueueKey, RequestContext, RunId, RunKey,
    ShardEpoch, StickyAffinity, TaskKind, Uuid, WorkerIdentity, WorkerTaskClass, WorkerTaskOrigin,
    WorkflowId, WorkflowTaskToken,
};
use tokio::sync::{Notify, oneshot};
use tokio_util::sync::CancellationToken;

mod callbacks;
mod children;
mod cross_run;
mod nexus;

pub use self::nexus::NexusDeps;
use self::{callbacks::CallbackExecutor, cross_run::CrossRunExecutor};
use crate::{
    DurableNodeStore, FaultPlan, Log, ReplayReport, StoreConfig,
    callback::CallbackDelivery,
    route::unimplemented,
    successor::{self, Continuation},
    update::{UpdateRegistry, UpdateResolution},
    visibility::{DirtyRuns, VisibilityConfig, VisibilityPass, VisibilityWriter},
    workflow::{
        ActivityDispatch, FailOutcome, FastPathLibrary, WorkflowError, WorkflowRun,
        WorkflowTaskDispatch, activity_dispatch_type, workflow_task_dispatch_type,
    },
};

/// The shard epoch every fast-path token carries. One process owns the whole log
/// (the log's primary key fences a second one), so there is no shard ownership
/// to move and no epoch to advance.
const EPOCH: ShardEpoch = ShardEpoch::ZERO;

/// How many owed successors one lookup starts before it gives up.
const MAX_SUCCESSOR_HOPS: usize = 100;

/// How many times one response by ID resolves its activity again after the
/// attempt it resolved moved on. Only a retry or a new scheduling committed
/// between the resolution and the write moves it, so a response that loses
/// this many races in a row is refused, as the existing runtime bounds the
/// same loop by its optimistic-retry limit (`runtime/activity.rs`).
const BY_ID_RESOLUTIONS: u32 = 5;

/// Which namespaces' workflows run on the fast path.
#[derive(Debug, Clone)]
pub enum NamespaceSelection {
    /// Only these.
    Only(Vec<NamespaceId>),
    /// Every namespace but these. A test corpus registers its own namespaces as
    /// it runs, under names nobody knows at start, so a run that sends the
    /// corpus to the fast path can only name what to keep off it.
    AllBut(Vec<NamespaceId>),
}

impl NamespaceSelection {
    fn contains(&self, namespace_id: NamespaceId) -> bool {
        match self {
            Self::Only(namespaces) => namespaces.contains(&namespace_id),
            Self::AllBut(namespaces) => !namespaces.contains(&namespace_id),
        }
    }
}

/// How the backend is set up.
#[derive(Clone)]
pub struct FastPathConfig {
    /// The namespaces whose workflows run on the fast path.
    pub namespaces: NamespaceSelection,
    /// The sweeper's reconciliation backstop. Timers fire at their deadlines; this
    /// only bounds how late a failed evaluation is retried. It reads memory only.
    pub sweep_interval: Duration,
    /// The durable store's tuning.
    pub store: StoreConfig,
    /// Consistent queries waiting for a workflow task to finish. The edge holds
    /// the same registry and attaches the ones whose barrier a started task
    /// satisfies to its poll response, so a serving process passes the edge's
    /// registry here; the default is a private one.
    pub buffered_queries: BufferedQueryRegistry,
    /// Namespace names by id, for the event that records a signal or cancel
    /// sent to another workflow: it names the target namespace, and an
    /// unregistered one fails the request (`NAMESPACE_NOT_FOUND`). A serving
    /// process passes the edge's namespace registry; without one, every
    /// namespace counts as registered and the name is left out. The
    /// speculative-task metrics are labelled with these names too, and are not
    /// counted without them.
    pub namespace_names: Option<Arc<dyn NexusNamespaceResolver>>,
    /// What runs' Nexus operations call through. The default knows no
    /// endpoints, so every operation fails as one whose endpoint does not
    /// exist.
    pub nexus: NexusDeps,
    /// Where runs' visibility records go ([`crate::visibility`]). Without one,
    /// nothing is written and list, count and scan find no fast-path run.
    pub visibility: Option<VisibilityConfig>,
}

impl std::fmt::Debug for FastPathConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("FastPathConfig")
            .field("namespaces", &self.namespaces)
            .field("sweep_interval", &self.sweep_interval)
            .field("store", &self.store)
            .field("namespace_names", &self.namespace_names.is_some())
            .field("nexus", &self.nexus)
            .field("visibility", &self.visibility)
            .finish_non_exhaustive()
    }
}

impl FastPathConfig {
    /// Defaults, with only `namespaces` on the fast path.
    pub fn new(namespaces: Vec<NamespaceId>) -> Self {
        Self {
            namespaces: NamespaceSelection::Only(namespaces),
            sweep_interval: Duration::from_secs(1),
            store: StoreConfig::default(),
            buffered_queries: BufferedQueryRegistry::default(),
            namespace_names: None,
            nexus: NexusDeps::default(),
            visibility: None,
        }
    }
}

/// A queue: one namespace's task queue of one kind. Worker versioning is out of
/// the spike's scope, so deployment and build id do not partition queues.
type QueueId = (NamespaceId, String, TaskKind);

#[derive(Debug, Clone)]
enum Entry {
    Workflow {
        key: ExecutionKey,
        logical_seq: u64,
    },
    Activity {
        key: ExecutionKey,
        activity_id: String,
        attempt: u32,
        stamp: u64,
    },
}

/// An entry in a queue, with when it was queued and whether it is backlog.
#[derive(Debug)]
struct Queued {
    entry: Entry,
    /// When dispatch queued the entry. An entry put back after a failed start
    /// keeps it, as v1.31.0 keeps a respooled task's `CreateTime`.
    added: tokio::time::Instant,
    /// Whether the entry is backlog. v1.31.0's matching hands a new task to a
    /// poll already waiting, when one is and no backlog is ahead of it, and
    /// writes the task to its backlog only when not (`MatchTaskImmediately`,
    /// `matcher_data.go:362-384`, then `SpoolTask`,
    /// `task_queue_partition_manager.go:444-472` @ v1.31.0); a task handed over
    /// is never backlog. The fast path queues every entry and wakes a waiting
    /// poll, so it marks the entry that poll will take as not backlog, and as
    /// backlog after all if the poll leaves first ([`Entries::withdraw`]).
    spooled: bool,
}

/// What a poll takes from a queue. A backlog task comes with its place in the
/// backlog, which it holds until its start ends.
#[derive(Debug)]
enum Popped {
    Task(Queued, Option<Starting>),
    Query(Box<QueryTask>),
}

/// A query on its way to a worker ([`FastPath::dispatch_query`]): what the run
/// was when it went out, and what the worker is asked.
#[derive(Debug)]
struct DirectQuery {
    run_key: RunKey,
    /// Whether the run was running when the query went out: only then does a
    /// silent sticky worker cost it its stickiness.
    running: bool,
    /// The run's normal queue.
    queue: QueueKey,
    query_type: String,
    query_args: Payloads,
    /// The caller's deadline.
    deadline: OffsetDateTime,
}

/// How long a queue counts as served after a poll on it began: v1.31.0's
/// `stickyPollerUnavailableWindow` (`matching_engine.go:72` @ v1.31.0).
const STICKY_POLLER_WINDOW: Duration = Duration::from_secs(10);

/// A poll that waited at least this long is told to drop a poller
/// (`matching.pollerScalingWaitTime`, `common/dynamicconfig/constants.go` @
/// v1.31.0).
const SCALING_WAIT_TIME: Duration = Duration::from_secs(1);

/// A backlog older than this asks for another poller
/// (`matching.pollerScalingMinimumBacklog`, same file).
const SCALING_BACKLOG_AGE: Duration = Duration::from_millis(200);

/// Decisions a queue may give each second with one recent poller
/// (`matching.pollerScalingDecisionsPerSecond`, same file).
const SCALING_DECISIONS_PER_SECOND: f64 = 10.0;

/// v1.31.0 scales the limiter's rate and depth by this and charges a decision
/// this over the poller count, so more pollers buy more decisions
/// (`physical_task_queue_manager.go:144-147, 857-866` @ v1.31.0).
const SCALING_TOKENS_PER_DECISION: u64 = 1_000_000;

/// A match the edge has not asked about after this long belongs to a poll that
/// never will (it failed after matching, or its caller is not the edge), so it
/// is forgotten.
const SCALING_DECISION_ABANDONED: Duration = Duration::from_secs(60);

/// The add and dispatch rates' window and bucket: tasks counted over the last
/// 30 seconds in 5-second buckets, the newest one partial (`newTaskTracker`,
/// `matching_engine.go:3580`, and `task_tracker.go` @ v1.31.0).
const RATE_WINDOW: Duration = Duration::from_secs(30);
const RATE_BUCKET: Duration = Duration::from_secs(5);
const RATE_BUCKETS: usize = 7;

/// Tasks a queue added or dispatched recently, as a rate.
///
/// The rate divides the window's count by the window's length, or by the
/// queue's age while it is younger than that, so a new queue's first tasks
/// read as their true rate rather than a thirtieth of it.
#[derive(Debug)]
struct TaskRate {
    created: tokio::time::Instant,
    bucket_started: tokio::time::Instant,
    buckets: [u32; RATE_BUCKETS],
    current: usize,
}

impl TaskRate {
    fn new(now: tokio::time::Instant) -> Self {
        Self {
            created: now,
            bucket_started: now,
            buckets: [0; RATE_BUCKETS],
            current: 0,
        }
    }

    /// Move to the bucket `now` falls in, clearing every bucket passed over.
    fn advance(&mut self, now: tokio::time::Instant) {
        let elapsed = now.saturating_duration_since(self.bucket_started);
        let passed = elapsed.as_nanos() / RATE_BUCKET.as_nanos();
        if passed == 0 {
            return;
        }
        for _ in 0..passed.min(RATE_BUCKETS as u128) {
            self.current = (self.current + 1) % RATE_BUCKETS;
            self.buckets[self.current] = 0;
        }
        let passed = u32::try_from(passed).unwrap_or(u32::MAX);
        self.bucket_started += RATE_BUCKET.saturating_mul(passed);
    }

    fn count(&mut self, now: tokio::time::Instant) {
        self.advance(now);
        self.buckets[self.current] = self.buckets[self.current].saturating_add(1);
    }

    /// Tasks a second. `f32`, as v1.31.0's `TaskQueueStats` rates are, so the
    /// decision's ratio rounds as it does there.
    fn per_second(&mut self, now: tokio::time::Instant) -> f32 {
        self.advance(now);
        let total: u32 = self.buckets.iter().sum();
        let span = (now.saturating_duration_since(self.bucket_started) + RATE_WINDOW)
            .min(now.saturating_duration_since(self.created));
        if span.is_zero() {
            return 0.0;
        }
        total as f32 / span.as_secs_f32()
    }
}

/// A queue's poller-scaling state: v1.31.0's per-physical-queue rate limiter,
/// add and dispatch rates, and the backlog tasks polls are starting.
#[derive(Debug)]
struct Scaling {
    /// Tokens in the decision limiter's bucket, and when it last filled.
    tokens: f64,
    filled: tokio::time::Instant,
    added: TaskRate,
    dispatched: TaskRate,
    /// When each backlog task a poll took and is still starting was queued.
    /// v1.31.0's backlog holds a task until its start ends (`completeTask`
    /// releases it, `pri_task_reader.go:140` @ v1.31.0), so a decision made at
    /// a match, and `DescribeTaskQueue`, still count it.
    starting: Vec<tokio::time::Instant>,
}

impl Default for Scaling {
    fn default() -> Self {
        let now = tokio::time::Instant::now();
        Self {
            // The bucket starts full, as a fresh `rate.Limiter` does.
            tokens: SCALING_DECISIONS_PER_SECOND * SCALING_TOKENS_PER_DECISION as f64,
            filled: now,
            added: TaskRate::new(now),
            dispatched: TaskRate::new(now),
            starting: Vec::new(),
        }
    }
}

impl Scaling {
    /// Spend `cost` tokens if the bucket holds them. The bucket refills at its
    /// depth each second: v1.31.0's outgoing limiter's burst ratio is one
    /// (`quotas.NewDefaultOutgoingRateLimiter` @ v1.31.0).
    fn allow(&mut self, now: tokio::time::Instant, cost: u64) -> bool {
        let depth = SCALING_DECISIONS_PER_SECOND * SCALING_TOKENS_PER_DECISION as f64;
        let refill = now.saturating_duration_since(self.filled).as_secs_f64() * depth;
        self.tokens = (self.tokens + refill).min(depth);
        self.filled = self.filled.max(now);
        let cost = cost as f64;
        if cost > self.tokens {
            return false;
        }
        self.tokens -= cost;
        true
    }

    /// A backlog task queued at `added` has finished starting.
    fn started(&mut self, added: tokio::time::Instant) {
        if let Some(at) = self.starting.iter().position(|&other| other == added) {
            self.starting.swap_remove(at);
        }
    }

    /// v1.31.0's decision for a poll, from what its match saw
    /// (`makePollerScalingDecisionImpl`, `physical_task_queue_manager.go:848-895`
    /// @ v1.31.0):
    ///
    /// - a poll that waited at least [`SCALING_WAIT_TIME`] is told to drop a
    ///   poller, always;
    /// - otherwise the limiter must grant a decision, at a cost that falls as
    ///   `pollers` rises;
    /// - then a backlog older than [`SCALING_BACKLOG_AGE`] adds a poller, and so
    ///   do tasks added more than 1.2 times as fast as they are dispatched;
    ///   anything else is no decision.
    ///
    /// v1.31.0 applies the rate rule on a task queue's root partition only. A
    /// fast-path queue is its task queue's only partition, so it is the root.
    fn decide(&mut self, matched: &Matched, waited: Duration, pollers: usize) -> Option<i32> {
        if waited >= SCALING_WAIT_TIME {
            return Some(-1);
        }
        let cost = SCALING_TOKENS_PER_DECISION / pollers.max(1) as u64;
        if !self.allow(matched.at, cost) {
            return None;
        }
        let aged = matched
            .oldest
            .is_some_and(|added| matched.at.saturating_duration_since(added) > SCALING_BACKLOG_AGE);
        if matched.backlog > 0 && aged {
            return Some(1);
        }
        // Go's float division: more added than none dispatched is infinite,
        // and none of either is NaN, which is not above 1.2.
        (matched.added_rate / matched.dispatched_rate > 1.2).then_some(1)
    }
}

/// A backlog task a poll took and is starting: it stays in the backlog until
/// this is dropped, when the start ends however it ends (a failed start puts
/// the entry back in the queue, where it counts again) or the poll goes away.
#[derive(Debug)]
struct Starting {
    queue: Arc<Queue>,
    added: tokio::time::Instant,
}

impl Drop for Starting {
    fn drop(&mut self) {
        self.queue
            .scaling
            .lock()
            .expect("scaling lock poisoned")
            .started(self.added);
    }
}

/// What a poll's match saw, kept for the scaling decision the edge asks for
/// when the poll returns ([`Matching::scaling_decision`]). v1.31.0 decides at
/// the match, before the start (`PollTask`,
/// `task_queue_partition_manager.go:616-619` @ v1.31.0); the fast path is asked
/// after the start, so it records the match's view and decides from that.
#[derive(Debug)]
struct Matched {
    id: QueueId,
    queue: Arc<Queue>,
    at: tokio::time::Instant,
    /// When this take began, if the poll took a stale task before it: v1.31.0
    /// times each try afresh (`localPollStartTime` is set on each `pollTask`,
    /// `matching_engine.go:2816` @ v1.31.0).
    retried_at: Option<tokio::time::Instant>,
    /// The backlog at the match, the task taken included when it was backlog:
    /// how many tasks, and when the oldest was queued.
    backlog: usize,
    oldest: Option<tokio::time::Instant>,
    added_rate: f32,
    dispatched_rate: f32,
}

/// Matches waiting for the edge's question, by the task that ran the poll.
#[derive(Debug)]
struct MatchedPolls {
    polls: HashMap<tokio::task::Id, Matched>,
    pruned: tokio::time::Instant,
}

impl Default for MatchedPolls {
    fn default() -> Self {
        Self {
            polls: HashMap::new(),
            pruned: tokio::time::Instant::now(),
        }
    }
}

/// A queue's entries in queue order, which is also the order they were
/// queued, with how many are backlog and how many are offered to waiting
/// polls.
#[derive(Debug, Default)]
struct Entries {
    queued: VecDeque<Queued>,
    /// Entries that are not backlog: each is meant for a poll waiting now.
    offered: usize,
    spooled: usize,
}

impl Entries {
    fn insert(&mut self, at: usize, queued: Queued) {
        if queued.spooled {
            self.spooled += 1;
        } else {
            self.offered += 1;
        }
        self.queued.insert(at, queued);
    }

    fn take(&mut self) -> Option<Queued> {
        let queued = self.queued.pop_front()?;
        if queued.spooled {
            self.spooled -= 1;
        } else {
            self.offered -= 1;
        }
        Some(queued)
    }

    /// The backlog entries: how many, and when the oldest was queued. Only
    /// offered entries, as many as there are waiting polls, can come before the
    /// first backlog entry.
    fn backlog(&self) -> (usize, Option<tokio::time::Instant>) {
        let oldest = self
            .queued
            .iter()
            .find(|queued| queued.spooled)
            .map(|queued| queued.added);
        (self.spooled, oldest)
    }

    /// Make offered entries backlog until no more are offered than `waiting`
    /// polls can take: a poll that leaves without taking the entry it was
    /// woken for leaves it unmatched, which v1.31.0 would have written to its
    /// backlog when it was added. The newest go first; the age they keep is
    /// their own.
    fn withdraw(&mut self, waiting: usize) {
        for queued in self.queued.iter_mut().rev() {
            if self.offered <= waiting {
                break;
            }
            if !queued.spooled {
                queued.spooled = true;
                self.offered -= 1;
                self.spooled += 1;
            }
        }
    }
}

#[derive(Debug, Default)]
struct Queue {
    entries: Mutex<Entries>,
    /// Direct queries for a workflow queue. They are memory only, as v1.31.0's
    /// query tasks are (matching never persists them), so losing them loses a
    /// reply the caller times out on, never workflow state.
    queries: Mutex<VecDeque<QueryTask>>,
    // `notify_one` stores a permit when nobody waits, so a push between a
    // poller's empty check and its wait still wakes it.
    ready: Notify,
    /// Polls waiting on this queue right now, for the stall report and
    /// [`Matching::has_poller`].
    waiting: AtomicUsize,
    /// When the latest poll on this queue began, for [`Matching::has_poller`].
    last_poll: Mutex<Option<tokio::time::Instant>>,
    /// Set once [`Matching::unload`] has taken this queue out of matching: the
    /// polls still waiting on it end empty.
    unloaded: AtomicBool,
    /// What the queue's poller-scaling decisions read. A queue made afresh
    /// (first use, or after an unload) starts it afresh, as a reloaded v1.31.0
    /// physical queue does.
    scaling: Mutex<Scaling>,
}

/// One poll waiting on a queue (or one task start), for as long as this value lives.
struct Waiting<'a>(&'a AtomicUsize);

impl<'a> Waiting<'a> {
    fn new(count: &'a AtomicUsize) -> Self {
        count.fetch_add(1, Ordering::Relaxed);
        Self(count)
    }
}

impl Drop for Waiting<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::Relaxed);
    }
}

/// A poll waiting on a queue, for as long as this value lives. A poll that
/// leaves without being woken withdraws the offer of any entry meant for it.
struct PollWaiting<'a> {
    queue: &'a Queue,
    woken: bool,
}

impl<'a> PollWaiting<'a> {
    fn new(queue: &'a Queue) -> Self {
        queue.waiting.fetch_add(1, Ordering::Relaxed);
        Self {
            queue,
            woken: false,
        }
    }
}

impl Drop for PollWaiting<'_> {
    fn drop(&mut self) {
        // Under the entries lock, so a push sees the count and the offers
        // change together.
        let mut entries = self.queue.entries.lock().expect("queue lock poisoned");
        let waiting = self.queue.waiting.fetch_sub(1, Ordering::Relaxed) - 1;
        if !self.woken {
            entries.withdraw(waiting);
        }
    }
}

/// In-memory task lists with long-poll waiters. See the module documentation.
#[derive(Debug, Default)]
struct Matching {
    queues: Mutex<HashMap<QueueId, Arc<Queue>>>,
    matched: Mutex<MatchedPolls>,
}

impl Matching {
    fn queue(&self, id: &QueueId) -> Arc<Queue> {
        self.queues
            .lock()
            .expect("matching lock poisoned")
            .entry(id.clone())
            .or_default()
            .clone()
    }

    /// Queue `entry`: offered to a waiting poll when one is free and no
    /// backlog is ahead of it, as v1.31.0 matches it, and backlog otherwise
    /// ([`Queued::spooled`]). It counts as added, as every task history hands
    /// v1.31.0's matching does (`TrySyncMatch`,
    /// `physical_task_queue_manager.go:686` @ v1.31.0).
    fn push(&self, id: &QueueId, entry: Entry) {
        let queue = self.queue(id);
        {
            // Stamped under the lock, so the queue stays in the order its
            // entries were queued and its front is its oldest.
            let mut entries = queue.entries.lock().expect("queue lock poisoned");
            let added = tokio::time::Instant::now();
            let spooled =
                entries.spooled > 0 || queue.waiting.load(Ordering::Relaxed) <= entries.offered;
            let at = entries.queued.len();
            entries.insert(
                at,
                Queued {
                    entry,
                    added,
                    spooled,
                },
            );
        }
        queue
            .scaling
            .lock()
            .expect("scaling lock poisoned")
            .added
            .count(tokio::time::Instant::now());
        queue.ready.notify_one();
    }

    /// Whether a worker serves queue `id`: a poll waits on it now, or one began
    /// within [`STICKY_POLLER_WINDOW`]. This is v1.31.0's sticky-worker check
    /// (`stickyWorkerAvailable`, `matching_engine.go:3386-3390`, over
    /// `HasPollerAfter`, `physical_task_queue_manager.go:615-624` @ v1.31.0),
    /// which also dates a poll from when it began. Asking does not create the
    /// queue, so a queue nobody ever polled has no worker.
    fn has_poller(&self, id: &QueueId) -> bool {
        let Some(queue) = self
            .queues
            .lock()
            .expect("matching lock poisoned")
            .get(id)
            .cloned()
        else {
            return false;
        };
        queue.waiting.load(Ordering::Relaxed) > 0
            || queue
                .last_poll
                .lock()
                .expect("queue lock poisoned")
                .is_some_and(|began| began.elapsed() < STICKY_POLLER_WINDOW)
    }

    /// Unload queue `id`, as v1.31.0's `ForceUnloadTaskQueuePartition` does for
    /// a shutting-down worker's sticky queue (`workflow_handler.go:3024-3038`
    /// @ v1.31.0): the queue forgets its polls, so [`Self::has_poller`] finds
    /// no worker until one polls it again, and the polls still waiting on it
    /// end empty.
    ///
    /// Its tasks and queries go with it. A sticky task keeps its
    /// schedule-to-start timer, which moves it to the normal queue; a sticky
    /// query's dropped reply moves it there at once ([`FastPath::dispatch_query`]).
    /// A poll that took the queue just before the unload, and starts waiting
    /// just after the wake, waits out its own timeout instead; only a worker
    /// that is shutting down polls there.
    fn unload(&self, id: &QueueId) {
        let Some(queue) = self
            .queues
            .lock()
            .expect("matching lock poisoned")
            .remove(id)
        else {
            return;
        };
        queue.unloaded.store(true, Ordering::Relaxed);
        queue.ready.notify_waiters();
    }

    /// Queue a direct query. It counts as added, as v1.31.0 counts a query
    /// matching dispatches (`DispatchQueryTask`,
    /// `physical_task_queue_manager.go:581` @ v1.31.0); it never counts as
    /// backlog, which holds only tasks.
    fn push_query(&self, id: &QueueId, task: QueryTask) {
        let queue = self.queue(id);
        queue
            .queries
            .lock()
            .expect("queue lock poisoned")
            .push_back(task);
        queue
            .scaling
            .lock()
            .expect("scaling lock poisoned")
            .added
            .count(tokio::time::Instant::now());
        queue.ready.notify_one();
    }

    /// Put back an entry a poll took but could not start, as backlog, where its
    /// age puts it: ahead of every entry queued after it. That is the front,
    /// unless another poll's failed start put back an older entry first.
    /// v1.31.0 writes a task whose handed-over start failed to its backlog
    /// (`shouldBacklogSyncMatchTaskOnError`,
    /// `task_queue_partition_manager.go:445` @ v1.31.0).
    fn unpop(&self, id: &QueueId, mut queued: Queued) {
        let queue = self.queue(id);
        queued.spooled = true;
        {
            let mut entries = queue.entries.lock().expect("queue lock poisoned");
            let at = entries
                .queued
                .iter()
                .position(|other| other.added > queued.added)
                .unwrap_or(entries.queued.len());
            entries.insert(at, queued);
        }
        queue.ready.notify_one();
    }

    /// The poller-scaling decision for the poll this task ran on queue `id`,
    /// which returned what it matched: [`Scaling::decide`] over what the match
    /// saw. `poll_started` is when the edge began the poll; the wait runs from
    /// there to the match, or from the last try after a stale task.
    ///
    /// The edge asks from the task that ran the poll, as soon as the poll
    /// returns, so the match is found by that task's id. A match for another
    /// queue, or none, is no decision.
    fn scaling_decision(
        &self,
        id: &QueueId,
        poll_started: tokio::time::Instant,
        recent_pollers: usize,
    ) -> Option<i32> {
        let task = tokio::task::try_id()?;
        let matched = self
            .matched
            .lock()
            .expect("matched lock poisoned")
            .polls
            .remove(&task)?;
        if matched.id != *id {
            return None;
        }
        let waited = matched
            .at
            .saturating_duration_since(matched.retried_at.unwrap_or(poll_started));
        matched
            .queue
            .scaling
            .lock()
            .expect("scaling lock poisoned")
            .decide(&matched, waited, recent_pollers)
    }

    /// Keep what this task's poll matched for the edge's question, in place of
    /// what an earlier try of the same poll matched.
    fn file_match(&self, matched: Matched) {
        let Some(task) = tokio::task::try_id() else {
            return;
        };
        let mut matched_polls = self.matched.lock().expect("matched lock poisoned");
        let now = matched.at;
        if now.saturating_duration_since(matched_polls.pruned) >= SCALING_DECISION_ABANDONED {
            matched_polls.polls.retain(|_, other| {
                now.saturating_duration_since(other.at) < SCALING_DECISION_ABANDONED
            });
            matched_polls.pruned = now;
        }
        matched_polls.polls.insert(task, matched);
    }

    /// Forget this task's match: its poll ends without a task to decide on.
    fn forget_match(&self) {
        if let Some(task) = tokio::task::try_id() {
            self.matched
                .lock()
                .expect("matched lock poisoned")
                .polls
                .remove(&task);
        }
    }

    /// Queue `id`'s backlog for `DescribeTaskQueue`: its backlog entries, and
    /// the backlog tasks polls are still starting, as v1.31.0's backlog holds
    /// a task until it is started.
    fn backlog(&self, id: &QueueId) -> tokeira_runtime::BrokerBacklogStats {
        let Some(queue) = self
            .queues
            .lock()
            .expect("matching lock poisoned")
            .get(id)
            .cloned()
        else {
            return tokeira_runtime::BrokerBacklogStats::default();
        };
        let now = tokio::time::Instant::now();
        let entries = queue.entries.lock().expect("queue lock poisoned");
        let scaling = queue.scaling.lock().expect("scaling lock poisoned");
        let (count, oldest) = backlog_of(&entries, &scaling);
        tokeira_runtime::BrokerBacklogStats {
            count,
            oldest_age: oldest.map_or(Duration::ZERO, |added| now.saturating_duration_since(added)),
        }
    }

    /// Take the next entry, or with `include_queries` the next live direct query
    /// when no entry is ready: workflow tasks go first, as in the existing
    /// broker, so read-only work never delays progress.
    ///
    /// A take records what its match saw for the poll's scaling decision
    /// ([`Self::scaling_decision`]); `retry` says the poll took a stale task
    /// before this take.
    async fn pop(
        &self,
        id: &QueueId,
        deadline: tokio::time::Instant,
        include_queries: bool,
        retry: bool,
    ) -> Option<Popped> {
        let queue = self.queue(id);
        let began = tokio::time::Instant::now();
        *queue.last_poll.lock().expect("queue lock poisoned") = Some(began);
        loop {
            if queue.unloaded.load(Ordering::Relaxed) {
                return None;
            }
            // One critical section for the take, the emptiness check and the
            // match's view of the backlog. Lock order: entries, queries,
            // scaling.
            let taken = {
                let mut entries = queue.entries.lock().expect("queue lock poisoned");
                let task = entries.take();
                let mut more = !entries.queued.is_empty();
                let mut query = None;
                if include_queries {
                    let mut queries = queue.queries.lock().expect("queue lock poisoned");
                    if task.is_none() {
                        // A query whose caller gave up has nobody to answer;
                        // drop it rather than hand a worker dead work.
                        let now = OffsetDateTime::now_utc();
                        while let Some(candidate) = queries.pop_front() {
                            if !candidate.response_tx.is_closed() && candidate.deadline > now {
                                query = Some(Box::new(candidate));
                                break;
                            }
                        }
                    }
                    more |= !queries.is_empty();
                }
                if task.is_none() && query.is_none() {
                    None
                } else {
                    // Pass the wake on: another entry may be waiting for
                    // another poller.
                    if more {
                        queue.ready.notify_one();
                    }
                    let now = tokio::time::Instant::now();
                    let mut scaling = queue.scaling.lock().expect("scaling lock poisoned");
                    // Whatever a poll takes counts as dispatched, before it
                    // starts (`PollTask`, `physical_task_queue_manager.go:505`
                    // @ v1.31.0).
                    scaling.dispatched.count(now);
                    let starting = task.as_ref().filter(|queued| queued.spooled).map(|queued| {
                        scaling.starting.push(queued.added);
                        Starting {
                            queue: Arc::clone(&queue),
                            added: queued.added,
                        }
                    });
                    let (backlog, oldest) = backlog_of(&entries, &scaling);
                    let matched = Matched {
                        id: id.clone(),
                        queue: Arc::clone(&queue),
                        at: now,
                        retried_at: retry.then_some(began),
                        backlog,
                        oldest,
                        added_rate: scaling.added.per_second(now),
                        dispatched_rate: scaling.dispatched.per_second(now),
                    };
                    Some((task, query, starting, matched))
                }
            };
            if let Some((task, query, starting, matched)) = taken {
                self.file_match(matched);
                return match (task, query) {
                    (Some(queued), _) => Some(Popped::Task(queued, starting)),
                    (None, query) => query.map(Popped::Query),
                };
            }
            // Counted through a guard: a poll whose client goes away is dropped
            // mid-wait, and must leave the count, and any entry offered to it,
            // as it should.
            let mut waiting = PollWaiting::new(&queue);
            if tokio::time::timeout_at(deadline, queue.ready.notified())
                .await
                .is_err()
            {
                return None;
            }
            waiting.woken = true;
        }
    }
}

/// The backlog as a match or `DescribeTaskQueue` sees it: the queue's backlog
/// entries and the backlog tasks being started. How many, and when the oldest
/// was queued.
fn backlog_of(entries: &Entries, scaling: &Scaling) -> (usize, Option<tokio::time::Instant>) {
    let (queued, oldest_queued) = entries.backlog();
    let oldest_starting = scaling.starting.iter().min().copied();
    (
        queued + scaling.starting.len(),
        [oldest_queued, oldest_starting].into_iter().flatten().min(),
    )
}

fn namespace_of(key: &ExecutionKey) -> Result<NamespaceId> {
    Ok(NamespaceId(
        Uuid::parse_str(&key.namespace_id).context("fast-path execution key namespace")?,
    ))
}

fn execution_key(
    namespace_id: NamespaceId,
    workflow_id: &WorkflowId,
    run_id: RunId,
) -> ExecutionKey {
    ExecutionKey::new(
        namespace_id.0.to_string(),
        workflow_id.0.clone(),
        run_id.0.to_string(),
    )
}

fn reference(key: &ExecutionKey) -> ComponentRef {
    ComponentRef::new(
        key.clone(),
        archetype_id_for_fqn(WorkflowRun::FQN),
        Default::default(),
        Vec::new(),
        Default::default(),
    )
}

fn at(nanos: i64) -> OffsetDateTime {
    OffsetDateTime::from_unix_timestamp_nanos(i128::from(nanos))
        .unwrap_or(OffsetDateTime::UNIX_EPOCH)
}

/// Counts the speculative-workflow-task metrics a committed transition asked
/// for (`DispatchOp::RecordSpeculativeOutcome`, `RecordSpeculativeTimeout`),
/// labelled with the namespace's name, as the existing runtime's publisher does
/// (`tokeira-runtime`, `publisher.rs`). The functional corpus reads them as
/// v1.31.0's `speculative_workflow_task_commits`/`_rollbacks` and its
/// speculative timer-task counters (`tests/update_workflow_test.go`). A
/// namespace whose name cannot be resolved is not counted, as there.
#[derive(Clone)]
struct SpeculativeMetrics {
    names: Option<Arc<dyn NexusNamespaceResolver>>,
}

impl SpeculativeMetrics {
    async fn name(&self, namespace_id: NamespaceId) -> Option<String> {
        self.names
            .as_ref()?
            .name_for_id(namespace_id)
            .await
            .ok()
            .flatten()
    }

    /// Count what `ops`, a committed transition's, ask for.
    async fn record(&self, ops: &[DispatchOp]) {
        for op in ops {
            match op {
                DispatchOp::RecordSpeculativeOutcome {
                    namespace_id,
                    committed,
                } => {
                    if let Some(name) = self.name(*namespace_id).await {
                        tokeira_runtime::record_speculative_workflow_task_outcome(
                            &name, *committed,
                        );
                    }
                }
                DispatchOp::RecordSpeculativeTimeout {
                    namespace_id,
                    start_to_close,
                } => self.timeout(*namespace_id, *start_to_close).await,
                _ => {}
            }
        }
    }

    async fn timeout(&self, namespace_id: NamespaceId, start_to_close: bool) {
        if let Some(name) = self.name(namespace_id).await {
            tokeira_runtime::record_speculative_timer_fired(&name, start_to_close);
        }
    }
}

/// Hands a committed workflow-task dispatch to matching, and wakes history
/// long-polls on the run (see [`WorkflowTaskDispatch::last_event_id`]).
///
/// It also counts the speculative timeout a dispatch carries
/// ([`WorkflowTaskDispatch::speculative_timeout`]). The engine delivers a
/// dispatch still pending at a restart again, so a timeout whose next task no
/// worker had started by then is counted twice; the existing runtime's
/// publisher, which counts after the commit in memory, can miss one instead.
struct WorkflowTaskExecutor {
    matching: Arc<Matching>,
    waits: HistoryWaitRegistry,
    metrics: SpeculativeMetrics,
}

#[async_trait]
impl SideEffectExecutor for WorkflowTaskExecutor {
    fn task_type_id(&self) -> u32 {
        workflow_task_dispatch_type()
    }

    async fn execute(&self, key: &ExecutionKey, task: &ScheduledTask) -> Result<()> {
        let dispatch = WorkflowTaskDispatch::decode(&task.payload)?;
        if let Some(start_to_close) = dispatch.speculative_timeout {
            self.metrics
                .timeout(namespace_of(key)?, start_to_close)
                .await;
        }
        self.waits
            .notify(dispatch.run_key, dispatch.last_event_id)
            .await;
        let namespace_id = namespace_of(key)?;
        let mut queue = (namespace_id, dispatch.task_queue, TaskKind::Workflow);
        // A sticky task whose worker has stopped polling goes to the run's normal
        // queue, and the run stays sticky until a worker starts the task there
        // (`StickyWorkerUnavailable`, transfer_queue_active_task_executor.go
        // `processWorkflowTask` @ v1.31.0, which skips the write that clearing
        // it would cost). Its sticky schedule-to-start timer still runs, so a
        // task nobody starts in time is timed out and scheduled again.
        if let Some(normal) = dispatch.normal_task_queue
            && !self.matching.has_poller(&queue)
        {
            queue.1 = normal;
        }
        self.matching.push(
            &queue,
            Entry::Workflow {
                key: key.clone(),
                logical_seq: dispatch.logical_seq,
            },
        );
        Ok(())
    }
}

/// Hands a committed activity dispatch to matching.
struct ActivityExecutor {
    matching: Arc<Matching>,
}

#[async_trait]
impl SideEffectExecutor for ActivityExecutor {
    fn task_type_id(&self) -> u32 {
        activity_dispatch_type()
    }

    async fn execute(&self, key: &ExecutionKey, task: &ScheduledTask) -> Result<()> {
        let dispatch = ActivityDispatch::decode(&task.payload)?;
        self.matching.push(
            &(namespace_of(key)?, dispatch.task_queue, TaskKind::Activity),
            Entry::Activity {
                key: key.clone(),
                activity_id: dispatch.activity_id,
                attempt: dispatch.attempt,
                stamp: dispatch.stamp,
            },
        );
        Ok(())
    }
}

/// Why a transition did not commit, kept apart from the engine's error so the
/// edge receives the same typed errors the existing runtime returns.
enum Refusal {
    Kernel(Reject),
    NotFound(ActivityTaskNotFound),
}

/// Runs a run's due timers for the sweeper, then tells the run's callers when
/// one of them closed it.
///
/// A timer that closes the run (its run or execution timeout) schedules no
/// workflow task, so no dispatch wakes the run's history long-polls, and no
/// edge call is waiting on the transition to tell its updates. v1.31.0 does
/// both after the timeout commits: the commit notifies new history events, and
/// the timer executor then aborts the update registry as the workflow completed
/// (`timer_queue_active_task_executor.go:719,835 @ v1.31.0`), which fails an
/// accepted update and answers an admitted one NotFound (`abort_reason.go:52-64
/// @ v1.31.0`). Every other timer that makes events visible schedules a
/// workflow task, whose dispatch wakes the long-polls
/// ([`WorkflowTaskExecutor`]), so only a close needs telling here.
struct RunTimers {
    engine: Arc<ChasmEngine>,
    typed: TypedEngine<WorkflowRun>,
    waits: HistoryWaitRegistry,
    updates: Arc<UpdateRegistry>,
}

#[async_trait]
impl TimeoutEvaluator for RunTimers {
    async fn evaluate_timeouts(&self, key: &ExecutionKey, now: i64) -> Result<Option<i64>> {
        let next = self.engine.execute_due_pure_tasks(key, now).await?;
        // Read after the commit. A close is final, so a run seen closed here stays
        // closed, and telling its callers again on a later stale wake is harmless:
        // the registry holds nothing more for it and a long-poll re-reads history.
        //
        // The close event goes to the registry because a timeout that retries or
        // continues on a cron schedule names a successor in it, and v1.31.0 then
        // aborts held updates as continuing, a retryable error its internal
        // retries resend to the new run (`timer_queue_active_task_executor.go:
        // 791-794`); a timeout that ends the chain aborts them as completed
        // (:719 there @ v1.31.0).
        let closed = self
            .typed
            .read(&reference(key), |c: &WorkflowRun, _| {
                if !c.is_closed()? {
                    return Ok(None);
                }
                let close = c.history()?.pop().map(|(event, _)| event);
                Ok(c.state()?.map(|state| (state, close)))
            })
            .await
            .map_err(|e| anyhow!("read {key:?} after its timers: {e:?}"))?;
        let Some((state, close)) = closed else {
            return Ok(next);
        };
        self.updates.observe(state.run_key, close.as_slice(), true);
        self.waits.notify(state.run_key, state.last_event_id).await;
        Ok(next)
    }
}

/// What a guard on [`FastPath::apply_unless`] answers in place of applying.
enum Answer {
    /// The request repeats one the run already applied: it succeeds with the
    /// run as it stands and writes nothing.
    Repeat(Box<WorkflowState>),
    /// The request is refused with this error.
    Refuse(anyhow::Error),
}

/// The fast-path backend.
pub struct FastPath {
    store: Arc<DurableNodeStore>,
    engine: Arc<ChasmEngine>,
    typed: TypedEngine<WorkflowRun>,
    /// Closed runs' callback deliveries ([`crate::callback`]).
    callbacks: TypedEngine<CallbackDelivery>,
    matching: Arc<Matching>,
    /// Every fast-path run, by run key. The edge addresses runs by key; the engine
    /// by execution key. Rebuilt from memory at open.
    runs: RwLock<HashMap<RunKey, ExecutionKey>>,
    namespaces: NamespaceSelection,
    waits: HistoryWaitRegistry,
    /// See [`FastPathConfig::buffered_queries`].
    queries: BufferedQueryRegistry,
    /// The requests and waiters of updates no worker has accepted yet. Shared
    /// with the sweeper's [`RunTimers`], which tells it when a timer closes a run.
    updates: Arc<UpdateRegistry>,
    /// See [`FastPathConfig::namespace_names`].
    namespace_names: Option<Arc<dyn NexusNamespaceResolver>>,
    /// Counts the speculative-task metrics a request's committed transition
    /// asks for.
    metrics: SpeculativeMetrics,
    /// See [`FastPathConfig::nexus`].
    nexus: NexusDeps,
    cancel: CancellationToken,
    /// Task starts handed off by a poll and not yet finished, for the stall report.
    starting: AtomicUsize,
    /// See [`FastPathConfig::visibility`].
    visibility: Option<VisibilityWriter>,
}

impl std::fmt::Debug for FastPath {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("FastPath")
            .field("namespaces", &self.namespaces)
            .finish_non_exhaustive()
    }
}

impl Drop for FastPath {
    fn drop(&mut self) {
        self.cancel.cancel();
    }
}

impl FastPath {
    /// Replay `log`, rebuild the run index, timers and dispatch from what it
    /// held, and start the sweeper. `waits` is the edge's history wait registry.
    pub async fn open(
        log: Arc<dyn Log>,
        faults: Arc<FaultPlan>,
        config: FastPathConfig,
        waits: HistoryWaitRegistry,
    ) -> Result<(Arc<Self>, ReplayReport)> {
        let (store, report) = DurableNodeStore::open(log, faults, config.store.clone()).await?;
        let store = Arc::new(store);
        let mut registry = Registry::builder();
        registry
            .register_library::<FastPathLibrary>()
            .map_err(|e| anyhow!("register the fast-path library: {e:?}"))?;
        let matching = Arc::new(Matching::default());
        let mux = Arc::new(DispatchMultiplexer::default());
        let metrics = SpeculativeMetrics {
            names: config.namespace_names.clone(),
        };
        mux.register(Arc::new(WorkflowTaskExecutor {
            matching: matching.clone(),
            waits: waits.clone(),
            metrics: metrics.clone(),
        }))
        .map_err(|e| anyhow!("register the workflow-task executor: {e:?}"))?;
        mux.register(Arc::new(ActivityExecutor {
            matching: matching.clone(),
        }))
        .map_err(|e| anyhow!("register the activity executor: {e:?}"))?;
        // The executors carry their work out through the backend, which is
        // built after them; they share one handle it fills.
        let handle = Arc::new(OnceLock::new());
        mux.register(Arc::new(CrossRunExecutor {
            fast: handle.clone(),
        }))
        .map_err(|e| anyhow!("register the cross-run executor: {e:?}"))?;
        mux.register(Arc::new(CallbackExecutor {
            fast: handle.clone(),
        }))
        .map_err(|e| anyhow!("register the callback executor: {e:?}"))?;
        let nodes: Arc<dyn ChasmNodeRepository> = store.clone();
        let workflow_archetype = archetype_id_for_fqn(WorkflowRun::FQN);
        // The engine's visibility hook only notes which runs committed; the
        // writer builds and applies their images later ([`crate::visibility`]).
        let visibility = config.visibility.map(|config| {
            VisibilityWriter::new(config, Arc::new(DirtyRuns::new(workflow_archetype)))
        });
        let visibility_hook: Arc<dyn VisibilitySink> = match &visibility {
            Some(writer) => writer.dirty.clone(),
            None => Arc::new(NoopVisibilitySink),
        };
        let engine = Arc::new(ChasmEngine::new(
            nodes.clone(),
            Arc::new(registry.build()),
            mux.clone(),
            visibility_hook,
        ));
        let typed = TypedEngine::new(engine.clone());

        let mut runs = HashMap::new();
        for (key, root) in store.memory().scan_executions().await? {
            // Callback deliveries are executions of their own archetype.
            if root.metadata.component_type_id != workflow_archetype {
                continue;
            }
            let run_key = typed
                .read(&reference(&key), |c: &WorkflowRun, _| c.run_key())
                .await
                .map_err(|e| anyhow!("read the run key of {key:?}: {e:?}"))?;
            runs.insert(run_key, key);
        }
        // What v1.31.0 keeps only in memory is gone after a restart: forget it
        // before the timers start (`WorkflowRun::reset_volatile`). Most runs hold
        // none, so this reads every run and writes only the few that do.
        for key in runs.values() {
            let reference = reference(key);
            let volatile = typed
                .read(&reference, |c: &WorkflowRun, _| c.has_volatile_state())
                .await
                .map_err(|e| anyhow!("read {key:?}: {e:?}"))?;
            if volatile {
                typed
                    .update(&reference, |c: &mut WorkflowRun, ctx| c.reset_volatile(ctx))
                    .await
                    .map_err(|e| anyhow!("reset {key:?} after the restart: {e:?}"))?;
            }
        }
        let updates = Arc::new(UpdateRegistry::default());
        let cancel = CancellationToken::new();
        let sweeper = ChasmTimerSweeper::new(engine.clone()).with_evaluator(
            archetype_id_for_fqn(WorkflowRun::FQN),
            Arc::new(RunTimers {
                engine: engine.clone(),
                typed: TypedEngine::new(engine.clone()),
                waits: waits.clone(),
                updates: updates.clone(),
            }),
        );
        let sweep_cancel = cancel.clone();
        let interval = config.sweep_interval;
        tokio::spawn(async move { sweeper.run(interval, sweep_cancel).await });

        let fast = Arc::new(Self {
            store,
            engine: engine.clone(),
            typed,
            callbacks: TypedEngine::new(engine.clone()),
            matching,
            runs: RwLock::new(runs),
            namespaces: config.namespaces,
            waits,
            queries: config.buffered_queries,
            updates,
            namespace_names: config.namespace_names,
            metrics,
            nexus: config.nexus,
            cancel,
            starting: AtomicUsize::new(0),
            visibility,
        });
        // The cross-run executor carries its work out through the backend, so
        // the rebuild that hands it the effects the log still holds runs once
        // the backend exists.
        handle
            .set(Arc::downgrade(&fast))
            .expect("the cross-run handle is set once");
        OutboxRebuildScanner::new(nodes, engine, mux)
            .rebuild_once()
            .await
            .context("rebuild dispatch and timers from the replayed log")?;
        fast.recover_post_close()
            .await
            .context("carry out what closed runs left owed")?;
        fast.start_visibility();
        Ok((fast, report))
    }

    /// Note every run for the writer and start its loop. The noted set lives in
    /// memory, so a change a crash lost is written by this first pass; an image the
    /// store already holds comes back `Current` and changes nothing.
    fn start_visibility(self: &Arc<Self>) {
        let Some(writer) = &self.visibility else {
            return;
        };
        for key in self.runs.read().expect("run index poisoned").values() {
            writer.dirty.mark(key.clone());
        }
        let interval = writer.config.interval;
        let fast = Arc::downgrade(self);
        let cancel = self.cancel.clone();
        tokio::spawn(async move {
            let mut tick =
                tokio::time::interval_at(tokio::time::Instant::now() + interval, interval);
            tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            loop {
                tokio::select! {
                    () = cancel.cancelled() => return,
                    _ = tick.tick() => {}
                }
                let Some(fast) = fast.upgrade() else {
                    return;
                };
                fast.write_visibility().await;
            }
        });
    }

    /// Write the visibility of every run noted since the last pass whose visible
    /// fields changed ([`crate::visibility`]). The writer's loop calls this once
    /// per interval; a test calls it to write without waiting.
    pub async fn write_visibility(&self) -> VisibilityPass {
        let mut pass = VisibilityPass::default();
        let Some(writer) = &self.visibility else {
            return pass;
        };
        let (_one_pass, keys) = writer.begin().await;
        let started = std::time::Instant::now();
        let noted = keys.len();
        let mut records = Vec::with_capacity(noted);
        for key in keys {
            let read = self
                .typed
                .read(&reference(&key), |c: &WorkflowRun, _| {
                    Ok((c.state()?, c.history_bytes()?))
                })
                .await;
            let (state, history_bytes) = match read {
                Ok((Some(state), bytes)) => (state, bytes),
                // Not started yet: its start transition notes it again.
                Ok((None, _)) => continue,
                Err(error) => {
                    tracing::warn!(?error, ?key, "read a fast-path run for visibility");
                    continue;
                }
            };
            // The same size the run's workflow tasks and describe report
            // ([`FastPath::load_run_with_history_size`]).
            let history_size = i64::try_from(history_bytes).unwrap_or(i64::MAX);
            let built = tokeira_storage::prepare_workflow_projection(&state, history_size)
                .and_then(|context| {
                    writer.record_for(state.transition_seq, state.run_key, context)
                });
            match built {
                Ok(Some((record, fingerprint))) => records.push((key, record, fingerprint)),
                Ok(None) => pass.unchanged += 1,
                // Building reads only the run's state, so it would fail again:
                // the run is not noted again until it next commits.
                Err(error) => {
                    tracing::warn!(?error, run_key = %state.run_key.0, "build a fast-path visibility image");
                }
            }
        }
        writer.apply(records, &mut pass).await;
        pass.record_metrics(noted, started.elapsed());
        pass
    }

    /// Whether `namespace_id`'s workflows run here.
    pub fn owns_namespace(&self, namespace_id: NamespaceId) -> bool {
        self.namespaces.contains(namespace_id)
    }

    /// Whether `run_key` is a fast-path run.
    pub fn owns_run(&self, run_key: RunKey) -> bool {
        self.runs
            .read()
            .expect("run index poisoned")
            .contains_key(&run_key)
    }

    /// The durable store, for its statistics.
    pub fn store(&self) -> &DurableNodeStore {
        &self.store
    }

    /// The CHASM engine.
    pub fn engine(&self) -> &Arc<ChasmEngine> {
        &self.engine
    }

    fn key_of(&self, run_key: RunKey) -> Result<ExecutionKey> {
        self.runs
            .read()
            .expect("run index poisoned")
            .get(&run_key)
            .cloned()
            .ok_or_else(|| anyhow!("run {:?} is not a fast-path run", run_key.0))
    }

    /// Run one transition. A kernel refusal or a refused token commits nothing and
    /// comes back as the existing runtime's typed error.
    async fn transition<R: Send>(
        &self,
        key: &ExecutionKey,
        mut f: impl FnMut(&mut WorkflowRun, &mut dyn MutableContext) -> Result<R, WorkflowError> + Send,
        mut check: impl FnMut(&WorkflowRun) -> Result<(), ActivityTaskNotFound> + Send,
    ) -> Result<R> {
        let mut refusal = None;
        // Boxed: the engine's update future is large, and inline it sat in the
        // state of every caller's future, enough to overflow a 2 MiB test-thread
        // stack in debug builds once the closed-run answer below was added.
        let outcome = Box::pin(self.typed.update(&reference(key), |c, ctx| {
            refusal = None;
            if let Err(refused) = check(c) {
                let reason = refused.reason;
                refusal = Some(Refusal::NotFound(refused));
                return Err(ChasmError::FailedPrecondition(reason.into()));
            }
            match f(c, ctx) {
                Ok(value) => Ok(value),
                Err(WorkflowError::Rejected(reject)) => {
                    refusal = Some(Refusal::Kernel(reject));
                    Err(ChasmError::FailedPrecondition("kernel rejected".into()))
                }
                Err(WorkflowError::Chasm(error)) => Err(error),
            }
        }))
        .await;
        match (outcome, refusal) {
            (Ok((value, _)), _) => Ok(value),
            (Err(_), Some(Refusal::Kernel(reject))) => Err(KernelRejected(reject).into()),
            (Err(_), Some(Refusal::NotFound(refused))) => Err(refused.into()),
            (Err(ChasmError::ExecutionClosed), None) => Err(Box::pin(self.closed(key)).await),
            (Err(error), None) => Err(anyhow!("fast-path transition on {key:?}: {error:?}")),
        }
    }

    /// The answer to a transition the engine refused because the run is closed.
    ///
    /// The engine refuses any update to a closed execution before the component
    /// sees it, so neither a token check nor the kernel runs. Every kernel
    /// command the fast path sends checks that the run is open first and
    /// answers `RunClosed` (`expect_open`), and so do the activity calls in
    /// v1.31.0 (`recordactivitytaskheartbeat/api.go:51-53`,
    /// `respondactivitytaskcompleted/api.go:60-61`,
    /// `respondactivitytaskfailed/api.go:61-62 @ v1.31.0`); this answers the
    /// same, with the run's closed status. A closed run never changes, so the
    /// status read after the refusal is the one that refused.
    async fn closed(&self, key: &ExecutionKey) -> anyhow::Error {
        match self.read(key, |c| Ok(c.state()?.map(|s| s.status))).await {
            Ok(Some(status)) => KernelRejected(Reject::RunClosed(status)).into(),
            Ok(None) => anyhow!("closed execution {key:?} has no run state"),
            Err(error) => error,
        }
    }

    /// Apply one kernel command and return the committed state, waking history
    /// long-polls when it appended events.
    async fn apply(&self, key: &ExecutionKey, command: Command) -> Result<WorkflowState> {
        self.apply_unless(key, command, |_| Ok(None)).await
    }

    /// [`Self::apply`], unless `answer` answers the request first, in which case
    /// nothing commits and its answer is returned. The guard runs inside the
    /// transition that applies the command, so nothing can commit between the
    /// check and the apply: v1.31.0 makes the same checks under the workflow lock
    /// (`signalworkflow/api.go`, `updateworkflow/api.go` @ v1.31.0). A guard
    /// that read first and applied after would let two repeats of one signal
    /// request both write an event.
    async fn apply_unless(
        &self,
        key: &ExecutionKey,
        command: Command,
        mut answer: impl FnMut(&WorkflowRun) -> Result<Option<Answer>, ChasmError> + Send,
    ) -> Result<WorkflowState> {
        let updates = &self.updates;
        let mut answered = None;
        let outcome = self
            .transition(
                key,
                |c, ctx| {
                    // The closure may run again on a commit conflict; only the
                    // last run's answer counts.
                    answered = None;
                    answered = answer(c).map_err(WorkflowError::Chasm)?;
                    if answered.is_some() {
                        return Err(WorkflowError::Chasm(ChasmError::FailedPrecondition(
                            "answered before applying".into(),
                        )));
                    }
                    let run_key = c.run_key().map_err(WorkflowError::Chasm)?;
                    let mut command = command.clone();
                    // The in-flight payload the kernel's limit sums is the held
                    // requests' (the existing runtime's `reconcile_held_updates`).
                    if let Command::Update(update) = &mut command
                        && let Some(state) = c.state().map_err(WorkflowError::Chasm)?
                    {
                        update.in_flight_request_bytes = updates.held_request_bytes(
                            run_key,
                            state.admitted_updates.iter(),
                            &update.update_id,
                        );
                    }
                    // An inline task's continue-as-new advice reads the history
                    // size before this completion, as a polled start's does
                    // (`start_polled_workflow_task`): read under the same lock
                    // as the commit, so no event can land in between.
                    if let Some(inline) = inline_start(&mut command) {
                        inline.history_size_bytes =
                            i64::try_from(c.history_bytes().map_err(WorkflowError::Chasm)?)
                                .unwrap_or(i64::MAX);
                    }
                    // The closure may run again on a retry, so it only reads the
                    // registry; what changes it waits for the commit below.
                    // Boxed: a `Transition` is about 17 KiB, and debug builds
                    // give every temporary of it along this path its own stack
                    // slot, which overflowed a 2 MiB test-thread stack.
                    c.apply_holding(command, &|id| updates.holds(run_key, id), ctx)
                        .map(Box::new)
                },
                |_| Ok(()),
            )
            .await;
        // A closed run refuses before the guard runs, but a guard's answer comes
        // before the closed check in v1.31.0: a repeated signal request succeeds
        // on a closed run (`signalworkflow/api.go:40-52 @ v1.31.0`). A closed run
        // never changes, so the guard reads the state that refused.
        if answered.is_none()
            && let Err(error) = &outcome
            && let Some(KernelRejected(Reject::RunClosed(_))) = error.downcast_ref()
        {
            answered = Box::pin(self.read(key, |c| answer(c))).await?;
        }
        match answered {
            Some(Answer::Repeat(state)) => return Ok(*state),
            Some(Answer::Refuse(error)) => return Err(error),
            None => {}
        }
        let transition = outcome?;
        self.metrics.record(&transition.dispatch_ops).await;
        let state = transition.next_state;
        self.updates.observe(
            state.run_key,
            &transition.history_events,
            state.closed_at.is_some(),
        );
        self.waits.notify(state.run_key, state.last_event_id).await;
        Ok(state)
    }

    async fn read<R: Send>(
        &self,
        key: &ExecutionKey,
        f: impl FnOnce(&WorkflowRun) -> Result<R, ChasmError> + Send,
    ) -> Result<R> {
        self.typed
            .read(&reference(key), |c, _| f(c))
            .await
            .map_err(|e| anyhow!("read {key:?}: {e:?}"))
    }

    /// Start a workflow, resolving a collision with the id's current run as the
    /// existing runtime does (`runtime/lifecycle.rs`, `resolve_conflict`, after
    /// v1.31.0's `startworkflow/api.go` handleConflict). Terminate-existing is out
    /// of the spike's scope and refused.
    ///
    /// An eager start v1.31.0 admits (`admit_eager_start`) returns its first
    /// workflow task, started for the caller in the start's own transition. A
    /// retry of a start answers with that task again only while it is still the
    /// first attempt, started and live (`retried_eager_task`).
    pub async fn start(&self, req: StartRequest) -> Result<StartWorkflowResult> {
        self.start_command(req, None, None).await
    }

    /// [`Self::start`], with the limit on how many completion callbacks the
    /// running run may hold after a `USE_EXISTING` start attaches its own
    /// (`system.maxCallbacksPerWorkflow`, resolved by the edge).
    pub async fn start_with_callback_limit(
        &self,
        req: StartRequest,
        callback_limit: usize,
    ) -> Result<StartWorkflowResult> {
        self.start_command(req, None, Some(callback_limit)).await
    }

    /// [`Self::start`], admitting the update `update_id` in the start's own
    /// transition when one is given (`Command::StartAndUpdate`).
    async fn start_command(
        &self,
        mut req: StartRequest,
        update_id: Option<String>,
        callback_limit: Option<usize>,
    ) -> Result<StartWorkflowResult> {
        dedup_callback_links(&mut req);
        apply_client_cron(&mut req)?;
        // An update-with-start never runs eagerly: v1.31.0's frontend refuses
        // the combination before history sees it (`errMultiOpEagerWorkflow`,
        // `workflow_handler.go` @ v1.31.0), and the edge does the same.
        admit_eager_start(&mut req, update_id.is_none());
        let request_id = req.request.request_id.0.clone();
        if let Some((key, state)) = self.current(req.namespace_id, &req.workflow_id).await?
            && let Some(mut result) =
                resolve_conflict(&state, &request_id, req.conflict_policy, req.reuse_policy)?
        {
            // An update-with-start attaches nothing: the existing runtime
            // applies the options on a plain start only. A request id the run
            // already knows was answered by `resolve_conflict` as a repeat.
            if update_id.is_none()
                && !state.request_id_infos.contains_key(&request_id)
                && matches!(result, StartWorkflowResult::UsedExisting { .. })
            {
                self.attach_on_conflict(&key, &req, callback_limit).await?;
            }
            if let StartWorkflowResult::Deduped {
                eager_workflow_task,
                ..
            } = &mut result
            {
                *eager_workflow_task = retried_eager_task(&state, &req)?;
            }
            return Ok(result);
        }
        self.start_indexed(req, update_id).await
    }

    /// Apply a `USE_EXISTING` start's `OnConflictOptions` to the running run:
    /// v1.31.0 attaches the request id, completion callbacks and links it
    /// names to that run and records `WorkflowExecutionOptionsUpdated`
    /// (`startworkflow/api.go`, `handleUseExistingWorkflowOnConflictOptions`
    /// @ v1.31.0), as the existing runtime does with the same kernel command
    /// (`runtime/lifecycle.rs`, `apply_start_on_conflict_options`).
    async fn attach_on_conflict(
        &self,
        key: &ExecutionKey,
        req: &StartRequest,
        callback_limit: Option<usize>,
    ) -> Result<()> {
        let Some(options) = &req.on_conflict_options else {
            return Ok(());
        };
        let attached_request_id = options
            .attach_request_id
            .then(|| req.request.request_id.0.clone());
        let attached_completion_callbacks = if options.attach_completion_callbacks {
            req.completion_callbacks.clone()
        } else {
            Vec::new()
        };
        let attached_links = if options.attach_links {
            req.links.clone()
        } else {
            Vec::new()
        };
        if attached_request_id.is_none()
            && attached_completion_callbacks.is_empty()
            && attached_links.is_empty()
        {
            return Ok(());
        }
        let command = Command::UpdateExecutionOptions(UpdateExecutionOptionsRequest {
            versioning_override: VersioningOverrideChange::Unchanged,
            completion_callbacks: FieldChange::Unchanged,
            priority: FieldChange::Unchanged,
            attached_completion_callbacks,
            attached_links,
            attached_request_id,
            request: req.request.clone(),
            now: req.now,
            completion_callback_limit: callback_limit,
        });
        self.apply(key, command).await.map(drop)
    }

    /// Start a run with no current run to resolve against, or one the start
    /// may follow (a closed run under a reuse policy that allows it, or the
    /// run a successor continues).
    async fn start_indexed(
        &self,
        req: StartRequest,
        update_id: Option<String>,
    ) -> Result<StartWorkflowResult> {
        let key = execution_key(req.namespace_id, &req.workflow_id, req.run_id);
        let request_id = req.request.request_id.0.clone();
        // Index the run before its start commits. The engine dispatches the first
        // workflow task as soon as the commit is durable, so a worker can poll and
        // complete it before `start_with` returns here; completion looks the run up
        // in this index. Every outcome that did not create this run removes it.
        let run_key = req.run_key;
        self.runs
            .write()
            .expect("run index poisoned")
            .insert(run_key, key.clone());
        let result = self.start_new(req, key, request_id, update_id).await;
        let keep = match &result {
            Ok(StartWorkflowResult::Started { .. }) => true,
            Ok(StartWorkflowResult::Deduped { run_key: kept, .. }) => *kept == run_key,
            _ => false,
        };
        if !keep {
            self.runs
                .write()
                .expect("run index poisoned")
                .remove(&run_key);
        }
        result
    }

    /// The commit half of [`Self::start`], once no current run decides the outcome.
    async fn start_new(
        &self,
        req: StartRequest,
        key: ExecutionKey,
        request_id: String,
        update_id: Option<String>,
    ) -> Result<StartWorkflowResult> {
        let command = match update_id {
            Some(update_id) => Command::StartAndUpdate(StartAndUpdateRequest {
                start: req.clone(),
                update_id,
            }),
            None => Command::Start(req.clone()),
        };
        let mut refusal = None;
        let outcome = self
            .typed
            .start_with(
                key.clone(),
                WorkflowRun::initial(&req.run_key)?,
                Some(request_id),
                BusinessIdPolicy::default(),
                |c, ctx| match c.apply(command.clone(), ctx) {
                    Ok(_) => Ok(()),
                    Err(WorkflowError::Rejected(reject)) => {
                        refusal = Some(reject);
                        Err(ChasmError::FailedPrecondition("kernel rejected".into()))
                    }
                    Err(WorkflowError::Chasm(error)) => Err(error),
                },
            )
            .await;
        let outcome = match (outcome, refusal) {
            (Ok(outcome), _) => outcome,
            (Err(_), Some(reject)) => return Err(KernelRejected(reject).into()),
            // Another start won the id between the read above and this commit.
            (Err(ChasmError::BusinessIdConflict(_)), None) => {
                let current = self
                    .typed
                    .reference(&key.namespace_id, &key.business_id)
                    .await?
                    .ok_or_else(|| anyhow!("a start conflicted with a run that is gone"))?;
                let state = self
                    .read(&current.execution_key, |c| c.state())
                    .await?
                    .ok_or_else(|| anyhow!("conflicting run has no state"))?;
                return Ok(StartWorkflowResult::Rejected {
                    run_key: state.run_key,
                    run_id: state.run_id,
                    reason: StartRejectReason::ConflictPolicyFail,
                });
            }
            (Err(error), None) => return Err(anyhow!("fast-path start: {error:?}")),
        };
        let state = self
            .read(&outcome.reference.execution_key, |c| c.state())
            .await?
            .ok_or_else(|| anyhow!("started run has no state"))?;
        if !outcome.created {
            // The same request id started this run before (CHASM's request-id
            // idempotency on the current-run pointer).
            return Ok(StartWorkflowResult::Deduped {
                run_key: state.run_key,
                run_id: state.run_id,
                execution_status: state.status,
                eager_workflow_task: retried_eager_task(&state, &req)?,
            });
        }
        self.waits.notify(state.run_key, state.last_event_id).await;
        let eager_workflow_task = match &req.reserved_poller_identity {
            Some(identity) => eager_workflow_task(&state, identity.clone())?,
            None => None,
        };
        Ok(StartWorkflowResult::Started {
            run_key: state.run_key,
            run_id: state.run_id,
            mutation_metadata: MutationMetadata {
                transition_seq: state.transition_seq,
                last_event_id: state.last_event_id,
                execution_status: state.status,
            },
            eager_workflow_task,
        })
    }

    /// Signal a run.
    ///
    /// A request id the run already applied succeeds and writes nothing, before
    /// any other check, even on a closed run (`signalworkflow/api.go:40-45` @
    /// v1.31.0). A run trying to close then refuses a new signal as
    /// `ErrWorkflowClosing`, unless it is at the signal-count limit, which the
    /// kernel answers (`signal_workflow_util.go:53-70` @ v1.31.0).
    pub async fn signal(&self, run_key: RunKey, req: SignalRequest) -> Result<WorkflowState> {
        let key = self.key_of(run_key)?;
        let request_id = req.request.request_id.0.clone();
        self.apply_unless(&key, Command::Signal(req), |c| {
            let Some(state) = c.state()? else {
                return Ok(None);
            };
            if !request_id.is_empty() && c.has_request(&request_id)? {
                return Ok(Some(Answer::Repeat(Box::new(state))));
            }
            let below_limit =
                state.signal_count < tokeira_kernel::limits::MAXIMUM_SIGNALS_PER_EXECUTION;
            Ok((below_limit && c.closing()?).then(|| Answer::Refuse(WorkflowClosing.into())))
        })
        .await
    }

    /// Terminate a run.
    ///
    /// The kernel fails a started workflow task, flushes buffered events, writes
    /// `WorkflowExecutionTerminated` and drops the run's activities and timers,
    /// as v1.31.0's `TerminateWorkflow` does (`workflow/util.go:105` @ v1.31.0). The
    /// commit wakes history long-polls and ends held updates, as every close
    /// through the backend's `apply` does: v1.31.0's terminate action aborts the
    /// update registry once it commits (`UpdateWorkflowTerminate`,
    /// `workflow_lease.go:33-36` and `update_workflow_util.go:120-122` @ v1.31.0).
    ///
    /// A closed run answers `RunClosed`, v1.31.0's `ErrWorkflowCompleted`
    /// (`terminateworkflow/api.go:47-48` @ v1.31.0). A held query is left to its
    /// caller's deadline, as in v1.31.0, which unblocks buffered queries only
    /// when a workflow task completes (`respondworkflowtaskcompleted/api.go:942`
    /// @ v1.31.0).
    pub async fn terminate(&self, run_key: RunKey, req: TerminateRequest) -> Result<WorkflowState> {
        let key = self.key_of(run_key)?;
        self.apply(&key, Command::Terminate(req)).await
    }

    /// Request a run's cancellation.
    ///
    /// A closed run, or one already asked to cancel, succeeds and writes
    /// nothing (`requestcancelworkflow/api.go:46-53,73-80` @ v1.31.0). The kernel
    /// makes the same check, but the CHASM engine refuses any update to a closed
    /// execution before the kernel sees it, so the guard answers both cases
    /// here; `apply_unless` runs it again on a read when the engine
    /// refuses. Otherwise the kernel writes `WorkflowExecutionCancelRequested`
    /// (buffered behind a started workflow task) and schedules a workflow task
    /// if none is pending; the worker then closes the run with its
    /// `CancelWorkflowExecution` command.
    pub async fn request_cancel(
        &self,
        run_key: RunKey,
        req: CancelRequest,
    ) -> Result<WorkflowState> {
        let key = self.key_of(run_key)?;
        self.apply_unless(&key, Command::Cancel(req), |c| {
            let Some(state) = c.state()? else {
                return Ok(None);
            };
            Ok((!state.is_open() || state.cancel_requested)
                .then(|| Answer::Repeat(Box::new(state))))
        })
        .await
    }

    /// Wait up to `timeout` for a workflow task on `queue` and start it.
    ///
    /// Only the wait belongs to the caller. Once `pop` hands over an entry, this
    /// call holds the only copy of it, so the start runs on its own task: a poll
    /// whose client cancels it mid-start would otherwise drop the entry, and
    /// nothing queues it again while the process lives. If the start commits and
    /// nobody is left to receive it, the task's start-to-close timeout brings it
    /// back, as it does for a poll response lost on the wire.
    pub async fn poll_workflow_task(
        self: &Arc<Self>,
        queue: &QueueKey,
        identity: WorkerIdentity,
        timeout: Duration,
    ) -> Result<Option<StartedWorkflowTask>> {
        Ok(self
            .poll_workflow(queue, false, identity, timeout, false)
            .await?
            .and_then(|activation| match activation {
                WorkflowActivation::WorkflowTask(task) => Some(task),
                WorkflowActivation::QueryTask(_) => None,
            }))
    }

    /// Poll a workflow queue as `PollWorkflowTaskQueue` does: a started workflow
    /// task, or a direct query when no task is ready
    /// (`service/matching/matching_engine.go` @ v1.31.0 answers a workflow-task
    /// poll with either).
    ///
    /// A `sticky` poll names a worker's sticky queue and takes only from it: a
    /// sticky queue in v1.31.0 is a queue of its own, and its poller never
    /// takes the normal queue's tasks (the normal name a sticky poll carries is
    /// read for worker versioning only, `matching_engine.go:440-447` @ v1.31.0).
    pub async fn poll_workflow_activation(
        self: &Arc<Self>,
        queue: &QueueKey,
        sticky: bool,
        identity: WorkerIdentity,
        timeout: Duration,
    ) -> Result<Option<WorkflowActivation>> {
        self.poll_workflow(queue, sticky, identity, timeout, true)
            .await
    }

    async fn poll_workflow(
        self: &Arc<Self>,
        queue: &QueueKey,
        sticky: bool,
        identity: WorkerIdentity,
        timeout: Duration,
        include_queries: bool,
    ) -> Result<Option<WorkflowActivation>> {
        let deadline = tokio::time::Instant::now() + timeout;
        let id = (
            queue.namespace_id,
            queue.task_queue.0.clone(),
            TaskKind::Workflow,
        );
        let mut retry = false;
        loop {
            let popped = self
                .matching
                .pop(&id, deadline, include_queries, retry)
                .await;
            retry = true;
            // Held until the start ends: the task is backlog until then.
            let (queued, _starting) = match popped {
                None => {
                    self.matching.forget_match();
                    return Ok(None);
                }
                Some(Popped::Query(task)) => {
                    return Ok(Some(WorkflowActivation::QueryTask(*task)));
                }
                Some(Popped::Task(queued, starting)) => (queued, starting),
            };
            let (fast, id, queue, identity) = (
                Arc::clone(self),
                id.clone(),
                queue.clone(),
                identity.clone(),
            );
            let started = tokio::spawn(async move {
                let _starting = Waiting::new(&fast.starting);
                fast.start_polled_workflow_task(id, queued, &queue, sticky, identity)
                    .await
            })
            .await
            .map_err(|error| anyhow!("a workflow-task start did not finish: {error}"))
            .and_then(|started| started);
            match started {
                Ok(Some(task)) => return Ok(Some(WorkflowActivation::WorkflowTask(task))),
                Ok(None) => {}
                Err(error) => {
                    self.matching.forget_match();
                    return Err(error);
                }
            }
        }
    }

    /// Start the workflow task `queued` names: the started task, `None` when the
    /// entry is stale, or the error after putting the entry back.
    ///
    /// The kernel clears the run's stickiness when a worker starts the task from
    /// a queue other than the sticky one (`polled_task_queue`). A `sticky` poll
    /// is refused, as stale, a task whose run is no longer sticky: its
    /// stickiness was reset after the task went to the sticky queue, and the
    /// task's schedule-to-start timeout moves it to the normal queue
    /// (`ObsoleteMatchingTask`, recordworkflowtaskstarted/api.go:138-148 @
    /// v1.31.0).
    async fn start_polled_workflow_task(
        &self,
        id: QueueId,
        queued: Queued,
        queue: &QueueKey,
        sticky: bool,
        identity: WorkerIdentity,
    ) -> Result<Option<StartedWorkflowTask>> {
        let Entry::Workflow { key, logical_seq } = &queued.entry else {
            return Ok(None);
        };
        let request = StartWorkflowTaskRequest {
            advice_policy: ContinueAsNewAdvicePolicy::V1_31_0,
            logical_seq: LogicalTaskSeq(*logical_seq),
            worker_identity: identity.clone(),
            request_id: Uuid::new_v4().to_string(),
            history_size_bytes: 0,
            deployment_transition: None,
            deployment_transition_revision_number: None,
            target_version_changed_enabled: false,
            target_deployment_version: None,
            polled_task_queue: queue.task_queue.clone(),
            now: OffsetDateTime::now_utc(),
        };
        let started = self
            .transition(
                key,
                |c, ctx| {
                    let mut request = request.clone();
                    // The encoded history the run holds stands in for the
                    // persisted history size the existing path measures.
                    request.history_size_bytes =
                        i64::try_from(c.history_bytes()?).unwrap_or(i64::MAX);
                    c.apply(Command::WorkflowTaskStarted(request), ctx)
                        .map(|t| t.next_state)
                },
                |c| {
                    // A state that does not decode is left to the start, which
                    // reports it.
                    if sticky
                        && c.state()
                            .ok()
                            .flatten()
                            .is_some_and(|state| sticky_of(&state).is_none())
                    {
                        return Err(not_found("the run has moved to its normal queue"));
                    }
                    Ok(())
                },
            )
            .await;
        match started {
            Ok(state) => started_workflow_task(&state, identity, queue).map(Some),
            // Stale: the task started already or was superseded, or the run left
            // the sticky queue the task was taken from (the check's refusal).
            Err(error) if error.is::<KernelRejected>() || error.is::<ActivityTaskNotFound>() => {
                Ok(None)
            }
            Err(error) => {
                self.matching.unpop(&id, queued);
                Err(error)
            }
        }
    }

    /// Complete a started workflow task: the committed state, and the workflow
    /// task the completion started inline when it asked for one.
    ///
    /// The kernel decides whether the successor starts inline, as v1.31.0 does
    /// (`bypassTaskGeneration`, `respondworkflowtaskcompleted/api.go:512-604` @
    /// v1.31.0): only when the completion asked, failed no command, and its
    /// worker may take the task. An inline task is started in the completion's
    /// own transition with no dispatch, so no poller can also take it; the
    /// worker that asked holds it from the response on.
    ///
    /// The completion's sticky attributes set or clear the run's stickiness in
    /// the kernel. A completion of a speculative task that fails with the run
    /// still sticky clears it too (`unstick_after_speculative_error`).
    pub async fn complete_workflow_task(
        self: &Arc<Self>,
        req: WorkflowTaskCompletedRequest,
    ) -> Result<(WorkflowState, Option<StartedWorkflowTask>)> {
        let token = req.token.clone();
        let completed = self.complete_workflow_task_once(req).await;
        if completed.is_err() {
            self.unstick_after_speculative_error(&token).await;
        }
        completed
    }

    /// Clear a sticky run's stickiness when the completion of its speculative
    /// task `token` failed. The worker that hears the error drops the run from
    /// its cache, and a sticky task would carry only the history after the
    /// previous started event, while the full history it would fetch instead
    /// leaves out a speculative task's events; with the stickiness gone, the next
    /// task goes to the normal queue with all of it
    /// (respondworkflowtaskcompleted/api.go:160-191 @ v1.31.0). A completion the
    /// server failed has failed the task, which already cleared the stickiness,
    /// so this finds nothing to do. Like v1.31.0, it only logs its own failure.
    async fn unstick_after_speculative_error(&self, token: &WorkflowTaskToken) {
        let Ok(key) = self.key_of(token.run_key) else {
            return;
        };
        let sticky_speculative = self
            .read(&key, |c| {
                Ok(c.state()?.is_some_and(|state| {
                    state.is_open()
                        && sticky_of(&state).is_some()
                        && state.pending_workflow_task.as_ref().is_some_and(|task| {
                            task.logical_seq == token.logical_seq
                                && task.task_type == WorkflowTaskType::Speculative
                        })
                }))
            })
            .await;
        if !matches!(sticky_speculative, Ok(true)) {
            return;
        }
        let reset = Command::ResetSticky(ResetStickyRequest {
            now: OffsetDateTime::now_utc(),
        });
        if let Err(error) = self.apply(&key, reset).await {
            tracing::warn!(
                run_key = ?token.run_key,
                %error,
                "could not clear stickiness after a speculative workflow task failed to complete"
            );
        }
    }

    async fn complete_workflow_task_once(
        self: &Arc<Self>,
        mut req: WorkflowTaskCompletedRequest,
    ) -> Result<(WorkflowState, Option<StartedWorkflowTask>)> {
        let run_key = req.token.run_key;
        let key = self.key_of(run_key)?;
        refuse_terminate_if_running(&req.commands)?;
        self.refuse_foreign_targets(&req.commands)?;
        req.eager_activities = Default::default();
        if let Some(inline) = &mut req.inline_workflow_task {
            // The policy every start on the fast path uses
            // (`start_polled_workflow_task`). The history size is read inside
            // the transition (`apply_unless`).
            inline.advice_policy = ContinueAsNewAdvicePolicy::V1_31_0;
        }
        let inline_requested = req.inline_workflow_task.is_some();
        let token = req.token.clone();
        let identity = req.identity.clone();
        let failure_request = req.request.clone();
        let now = req.now;
        let task = token.logical_seq.0;
        let heartbeat = req.force_new_workflow_task;
        // The updates sent on this task: the kernel prunes the ones the worker
        // neither accepted nor rejected from the run's admitted set, so the next
        // task does not carry them again.
        req.delivered_update_ids = self.updates.delivered_on(run_key, task);
        // A heartbeat leaves the updates it was sent with the worker: its next
        // task must not carry them again. Marked before the commit, which can
        // make that task pollable (`UpdateRegistry::keep_across_heartbeat`).
        if heartbeat {
            self.updates.keep_across_heartbeat(run_key, task);
        }
        // A rejection writes no event, so nothing after the commit can find its
        // waiters. Claim them now, so that a close in this same completion
        // cannot abort them first, and tell them once the completion is durable
        // (the existing runtime's `complete_workflow_task`, after v1.31.0's
        // rejection-as-effect).
        let rejected: Vec<_> = req
            .commands
            .iter()
            .filter_map(|command| match command {
                WorkflowCommand::ProtocolMessage {
                    body: UpdateProtocolBody::Rejected { update_id, failure },
                    ..
                }
                | WorkflowCommand::UpdateRejected { update_id, failure } => Some((
                    update_id.clone(),
                    failure.clone(),
                    self.updates.claim_waiters(run_key, update_id),
                )),
                _ => None,
            })
            .collect();
        let command = self.completion_command(&key, req).await?;
        let state = match self.apply(&key, command).await {
            Ok(state) => state,
            // A closed run has no workflow task to complete. v1.31.0 checks the
            // run and the token together and answers both NotFound "Workflow
            // task not found." (`respondworkflowtaskcompleted/api.go:197-206`
            // @ v1.31.0); a failed task on a closed run is `ErrWorkflowCompleted`
            // (`respondworkflowtaskfailed/api.go:53-55`), which `RunClosed`
            // already is. The existing runtime answers `RunClosed` here too,
            // which the edge renders "workflow execution already completed".
            Err(error)
                if error
                    .downcast_ref::<KernelRejected>()
                    .is_some_and(|rejected| matches!(rejected.0, Reject::RunClosed(_))) =>
            {
                return Err(KernelRejected(Reject::NoPendingWorkflowTask).into());
            }
            Err(error) => {
                let Some(failure) = server_failed_completion(&error) else {
                    return Err(error);
                };
                // v1.31.0 discards the whole completion, so no rejection in it
                // happened: those updates are still sent on this task, and are
                // aborted with the rest of them.
                for (_, _, waiters) in rejected {
                    for waiter in waiters {
                        waiter.resolve(UpdateResolution::AbortedByWorkflowTaskFailure);
                    }
                }
                return Err(self
                    .fail_completion(&key, token, identity, failure_request, now, failure)
                    .await);
            }
        };
        for (update_id, failure, mut waiters) in rejected {
            waiters.extend(self.updates.take_waiters(run_key, &update_id));
            for waiter in waiters {
                waiter.resolve(UpdateResolution::Rejected {
                    failure: failure.clone(),
                });
            }
        }
        // Updates sent on this task that the worker ignored are rejected as
        // unprocessed and never sent again (`rejectUnprocessedUpdates`,
        // `workflow_task_completed_handler.go:213-262` @ v1.31.0).
        if !heartbeat && state.closed_at.is_none() {
            self.updates.reject_unprocessed(run_key, task);
        }
        // With an inline task the run is not quiescent, so this releases
        // nothing: its held queries ride the inline task's response, which the
        // edge decorates from the same buffer (`handleBufferedQueries`,
        // `respondworkflowtaskcompleted/api.go:936-1010` @ v1.31.0).
        self.release_queries(&state);
        let workflow_task = if inline_requested {
            inline_workflow_task(&state, LogicalTaskSeq(task), identity)?
        } else {
            None
        };
        Ok((state, workflow_task))
    }

    /// The kernel command for a workflow task completion: plain, or carrying
    /// the retry or cron continuation its first close command calls for
    /// ([`successor::close_continuation`]), as the existing runtime's
    /// `prepare_completion_successor` (`runtime/workflow_task.rs`) selects it.
    /// v1.31.0 acts on the first close command and ignores any later one
    /// (`workflow_task_completed_handler.go:713-721,770-778` @ v1.31.0).
    ///
    /// The decision reads only what a run never changes (its retry policy,
    /// attempt, start, timeouts and started event), so reading it before the
    /// commit cannot race the commit. A run with a retry policy always gets a
    /// retry continuation for a failure, a terminal one if it does not retry:
    /// without one the kernel records the failure as still retrying.
    async fn completion_command(
        &self,
        key: &ExecutionKey,
        req: WorkflowTaskCompletedRequest,
    ) -> Result<Command> {
        let close = req
            .commands
            .iter()
            .map(WorkflowCommand::semantic_command)
            .find(|command| {
                matches!(
                    command,
                    WorkflowCommand::CompleteWorkflow { .. }
                        | WorkflowCommand::FailWorkflow { .. }
                        | WorkflowCommand::ContinueAsNew { .. }
                        | WorkflowCommand::CancelWorkflow { .. }
                )
            });
        let failure = match close {
            Some(WorkflowCommand::CompleteWorkflow { .. }) => None,
            Some(WorkflowCommand::FailWorkflow { failure }) => Some(failure.clone()),
            _ => return Ok(Command::WorkflowTaskCompleted(req)),
        };
        let (state, started) = self
            .read(key, |c| {
                Ok((
                    c.state()?,
                    c.event(1)?
                        .and_then(|event| successor::started_inputs(&event)),
                ))
            })
            .await?;
        let (Some(state), Some(started)) = (state, started) else {
            return Ok(Command::WorkflowTaskCompleted(req));
        };
        let continuation = successor::close_continuation(
            &state,
            started.cron_schedule.as_deref(),
            failure.as_ref(),
            req.now,
        );
        Ok(match continuation {
            Continuation::Retry => Command::WorkflowTaskCompletedWithRetry {
                request: req,
                retry_continuation: RetryContinuation::Retry {
                    new_run_id: RunId(Uuid::new_v4()),
                },
            },
            Continuation::Cron {
                backoff,
                retry_state,
            } => Command::WorkflowTaskCompletedWithCron {
                request: req,
                cron_continuation: CronContinuation {
                    failure_retry_state: retry_state,
                    new_run_id: RunId(Uuid::new_v4()),
                    first_workflow_task_backoff: backoff,
                    input: started.input,
                    cron_schedule: started.cron_schedule.unwrap_or_default(),
                },
            },
            Continuation::Ends {
                retry_state: Some(retry_state),
            } => Command::WorkflowTaskCompletedWithRetry {
                request: req,
                retry_continuation: RetryContinuation::Terminal { retry_state },
            },
            Continuation::Ends { retry_state: None } => Command::WorkflowTaskCompleted(req),
        })
    }

    /// v1.31.0's answer to a completion it refuses for an invalid command or
    /// update message (`respondworkflowtaskcompleted/api.go:454-510` @ v1.31.0,
    /// as the existing runtime's `complete_workflow_task` follows it): abort the
    /// updates sent on the task, fail the task with the cause in history, and
    /// answer the worker with the cause. A transient attempt that fails again
    /// for any cause but `UnhandledCommand` writes nothing and is left to time
    /// out (api.go:478-481). Returns the error for the worker.
    async fn fail_completion(
        &self,
        key: &ExecutionKey,
        token: WorkflowTaskToken,
        identity: WorkerIdentity,
        request: RequestContext,
        now: OffsetDateTime,
        failure: ServerFailedCompletion,
    ) -> anyhow::Error {
        self.updates.abort_sent(token.run_key, token.logical_seq.0);
        let drop_without_failing =
            token.attempt > 1 && failure.cause != WorkflowTaskFailedCause::UnhandledCommand;
        if !drop_without_failing
            && let Err(error) = self
                .apply(
                    key,
                    Command::WorkflowTaskFailed(WorkflowTaskFailedRequest {
                        logical_seq: token.logical_seq,
                        started_event_id: token.started_event_id,
                        failure_cause: failure.cause,
                        failure_details: Some(server_failure(&failure.persisted)),
                        worker_identity: identity,
                        request,
                        now,
                        reset_reapply: Vec::new(),
                        history_size_bytes: 0,
                        advice_policy: ContinueAsNewAdvicePolicy::V1_31_0,
                        terminate_reason: failure.terminates.then(|| failure.persisted.clone()),
                    }),
                )
                .await
        {
            tracing::warn!(?error, run_key = ?token.run_key, "could not fail the workflow task");
        }
        failure.answer
    }

    /// The update requests to put on the started workflow task of `run_key`,
    /// marked as sent on it (see [`UpdateRegistry::take_to_send`]).
    pub async fn updates_to_send(
        &self,
        run_key: RunKey,
        include_sent: bool,
    ) -> Result<Vec<tokeira_runtime::PendingUpdateTransport>> {
        let Some(state) = self.load_run(run_key).await? else {
            return Ok(Vec::new());
        };
        let Some(task) = state.pending_workflow_task else {
            return Ok(Vec::new());
        };
        Ok(self
            .updates
            .take_to_send(run_key, task.logical_seq.0, include_sent))
    }

    /// The name and input of an update this process holds.
    pub fn update_info(&self, run_key: RunKey, update_id: &str) -> Option<(String, Payloads)> {
        self.updates.info(run_key, update_id)
    }

    /// Update a running workflow (`UpdateWorkflowExecution`): attach to the
    /// update if the id is known, otherwise hold its request and admit it, then
    /// wait for the stage `policy` asks for. The existing runtime's
    /// `update_workflow` (`runtime/query.rs`), after
    /// `service/history/api/updateworkflow/api.go` @ v1.31.0.
    #[allow(clippy::too_many_arguments)]
    pub async fn update(
        &self,
        run_key: RunKey,
        update_id: String,
        update_name: String,
        input: Payloads,
        request: RequestContext,
        timeout: Duration,
        policy: UpdateWaitPolicy,
        request_bytes: u64,
    ) -> Result<UpdateLifecycleSnapshot> {
        let key = self.key_of(run_key)?;
        let (state, closing) = self.read(&key, |c| Ok((c.state()?, c.closing()?))).await?;
        let state = state.ok_or_else(|| anyhow!("execution not found"))?;
        refuse_update(&state, closing)?;
        let readmit = match self.look_up_update(&state, &update_id).await? {
            UpdateLookup::Found(_) => {
                return self
                    .wait_for_update(run_key, update_id, policy, timeout)
                    .await;
            }
            UpdateLookup::Lost => true,
            UpdateLookup::Unknown => false,
        };
        let (tx, rx) = oneshot::channel();
        if !self.updates.register(
            run_key,
            &update_id,
            update_name.clone(),
            input.clone(),
            request.caller_identity.clone().unwrap_or_default(),
            request_bytes,
            policy.clone(),
            tx,
        ) {
            // Another request holds this id and admits it; wait with it.
            return self
                .wait_with(run_key, update_id, policy, timeout, rx)
                .await;
        }
        let command = Command::Update(UpdateRequest {
            update_id: update_id.clone(),
            update_name,
            input,
            request,
            now: OffsetDateTime::now_utc(),
            limits: crate::update::update_limits(),
            request_bytes,
            in_flight_request_bytes: 0,
            readmit,
        });
        // The refusals above ran on a read; they run again with the apply, so a
        // run that started closing in between refuses as v1.31.0 would.
        let refused = self
            .apply_unless(&key, command, |c| {
                let Some(state) = c.state()? else {
                    return Ok(None);
                };
                Ok(refuse_update(&state, c.closing()?)
                    .err()
                    .map(Answer::Refuse))
            })
            .await;
        match refused {
            Ok(_) => {}
            // Admitted already by a request the lookup above missed: that
            // admission delivers it, and this caller's waiter is attached.
            Err(error) if is_duplicate_update(&error) => {}
            Err(error) => {
                self.updates.remove(run_key, &update_id);
                return Err(update_refusal(error));
            }
        }
        self.wait_with(run_key, update_id, policy, timeout, rx)
            .await
    }

    /// Wait for a known update to reach the stage `policy` asks for
    /// (`PollWorkflowExecutionUpdate`).
    pub async fn wait_for_update(
        &self,
        run_key: RunKey,
        update_id: String,
        policy: UpdateWaitPolicy,
        timeout: Duration,
    ) -> Result<UpdateLifecycleSnapshot> {
        let snapshot = self.snapshot_or_not_found(run_key, &update_id).await?;
        let requested = requested_stage(&policy);
        if requested <= UpdateLifecycleStage::Admitted || snapshot.stage >= requested {
            return Ok(snapshot);
        }
        let (tx, rx) = oneshot::channel();
        if self.updates.attach(run_key, &update_id, policy.clone(), tx) {
            return self
                .wait_with(run_key, update_id, policy, timeout, rx)
                .await;
        }
        // Known from history alone (accepted before a restart): watch history.
        let deadline = tokio::time::Instant::now() + timeout;
        let mut latest = snapshot;
        let mut tick = tokio::time::interval(Duration::from_millis(50));
        while tokio::time::Instant::now() < deadline {
            tick.tick().await;
            let snapshot = self.snapshot_or_not_found(run_key, &update_id).await?;
            if snapshot.stage >= requested {
                return Ok(snapshot);
            }
            latest = snapshot;
        }
        Ok(latest)
    }

    /// Wait on a registered waiter, answering as the existing runtime's
    /// `wait_for_update_stage_with_receiver` does. A timeout is not an error: it
    /// answers with the stage reached.
    async fn wait_with(
        &self,
        run_key: RunKey,
        update_id: String,
        policy: UpdateWaitPolicy,
        timeout: Duration,
        rx: oneshot::Receiver<UpdateResolution>,
    ) -> Result<UpdateLifecycleSnapshot> {
        let requested = requested_stage(&policy);
        if requested <= UpdateLifecycleStage::Admitted {
            return self.snapshot_or_not_found(run_key, &update_id).await;
        }
        if let Some(snapshot) = self
            .update_snapshot(run_key, &update_id)
            .await?
            .filter(|snapshot| snapshot.stage >= requested)
        {
            return Ok(snapshot);
        }
        match tokio::time::timeout(timeout, rx).await {
            Ok(Ok(UpdateResolution::Accepted { .. } | UpdateResolution::Completed)) => {
                self.snapshot_or_not_found(run_key, &update_id).await
            }
            // A rejection leaves no event, so the resolution is the outcome
            // (`update.go:141-239` @ v1.31.0).
            Ok(Ok(UpdateResolution::Rejected { failure })) => {
                self.completed(
                    run_key,
                    &update_id,
                    UpdateOutcome::Rejected {
                        accepted_event_id: 0,
                        failure,
                    },
                )
                .await
            }
            Ok(Ok(UpdateResolution::AbortedByClosingWorkflow)) => {
                Err(UpdateAbortedByClosingWorkflow.into())
            }
            Ok(Ok(UpdateResolution::WorkflowContinuing)) => Err(WorkflowClosing.into()),
            Ok(Ok(UpdateResolution::AcceptedRunClosed)) => {
                self.completed(run_key, &update_id, UpdateOutcome::AcceptedRunClosed)
                    .await
            }
            Ok(Ok(UpdateResolution::RejectedUnprocessed)) => {
                self.completed(run_key, &update_id, UpdateOutcome::RejectedUnprocessed)
                    .await
            }
            Ok(Ok(UpdateResolution::AbortedByWorkflowTaskFailure)) => Err(WorkflowNotReady {
                message: UPDATE_WORKFLOW_TASK_FAILED,
            }
            .into()),
            Ok(Err(_)) => Err(anyhow!("update response channel closed")),
            Err(_) => {
                self.updates.clear_closed_waiters(run_key, &update_id);
                self.snapshot_or_not_found(run_key, &update_id).await
            }
        }
    }

    /// A completed snapshot carrying an outcome no event records.
    async fn completed(
        &self,
        run_key: RunKey,
        update_id: &str,
        outcome: UpdateOutcome,
    ) -> Result<UpdateLifecycleSnapshot> {
        let state = self
            .load_run(run_key)
            .await?
            .ok_or_else(|| anyhow!("execution not found"))?;
        Ok(UpdateLifecycleSnapshot {
            workflow_execution: execution_of(&state),
            update_id: update_id.to_owned(),
            update_name: String::new(),
            stage: UpdateLifecycleStage::Completed,
            outcome: Some(outcome),
        })
    }

    async fn snapshot_or_not_found(
        &self,
        run_key: RunKey,
        update_id: &str,
    ) -> Result<UpdateLifecycleSnapshot> {
        self.update_snapshot(run_key, update_id)
            .await?
            .ok_or_else(|| {
                UpdateLifecycleError::UpdateNotFound {
                    run_key,
                    update_id: update_id.to_owned(),
                }
                .into()
            })
    }

    async fn update_snapshot(
        &self,
        run_key: RunKey,
        update_id: &str,
    ) -> Result<Option<UpdateLifecycleSnapshot>> {
        let Some(state) = self.load_run(run_key).await? else {
            return Ok(None);
        };
        Ok(match self.look_up_update(&state, update_id).await? {
            UpdateLookup::Found(snapshot) => Some(snapshot),
            UpdateLookup::Lost | UpdateLookup::Unknown => None,
        })
    }

    /// Find an update as a client sees it: in history, as an update this process
    /// holds, as an admitted id whose request a restart lost, or nowhere. The
    /// existing runtime's `look_up_update_in`, which cites v1.31.0's registry
    /// rebuild (`update/registry.go:168-236, 455-484` @ v1.31.0).
    async fn look_up_update(&self, state: &WorkflowState, update_id: &str) -> Result<UpdateLookup> {
        let execution = execution_of(state);
        let found = |update_name: String, stage, outcome| {
            UpdateLookup::Found(UpdateLifecycleSnapshot {
                workflow_execution: execution.clone(),
                update_id: update_id.to_owned(),
                update_name,
                stage,
                outcome,
            })
        };
        let history = self.history(state.run_key, 0, usize::MAX).await?;
        let mut accepted: Option<String> = None;
        for (event, _) in history {
            match event.kind {
                HistoryEventKind::WorkflowExecutionUpdateAccepted {
                    update_id: id,
                    update_name,
                    ..
                } if id == update_id => accepted = Some(update_name),
                HistoryEventKind::WorkflowExecutionUpdateCompleted {
                    update_id: id,
                    accepted_event_id,
                    result,
                } if id == update_id => {
                    return Ok(found(
                        accepted.unwrap_or_default(),
                        UpdateLifecycleStage::Completed,
                        Some(UpdateOutcome::Completed {
                            accepted_event_id,
                            result,
                        }),
                    ));
                }
                HistoryEventKind::WorkflowExecutionUpdateCompletedV2 {
                    update_id: id,
                    update_name,
                    accepted_event_id,
                    outcome,
                } if id == update_id => {
                    let name = if update_name.is_empty() {
                        accepted.unwrap_or_default()
                    } else {
                        update_name
                    };
                    let outcome = match outcome {
                        UpdateEventOutcome::Success(result) => UpdateOutcome::Completed {
                            accepted_event_id,
                            result,
                        },
                        UpdateEventOutcome::Failure(failure) => UpdateOutcome::Rejected {
                            accepted_event_id,
                            failure,
                        },
                    };
                    return Ok(found(name, UpdateLifecycleStage::Completed, Some(outcome)));
                }
                HistoryEventKind::WorkflowExecutionUpdateRejected {
                    update_id: id,
                    failure,
                    rejected_request_sequencing_event_id,
                    ..
                } if id == update_id => {
                    return Ok(found(
                        accepted.unwrap_or_default(),
                        UpdateLifecycleStage::Completed,
                        Some(UpdateOutcome::Rejected {
                            accepted_event_id: rejected_request_sequencing_event_id,
                            failure,
                        }),
                    ));
                }
                _ => {}
            }
        }
        if let Some(name) = accepted {
            return Ok(if state.is_open() {
                found(name, UpdateLifecycleStage::Accepted, None)
            } else {
                // Accepted, never completed, run closed: completed with the
                // completed-before outcome (`registry.go:455-484` @ v1.31.0).
                found(
                    name,
                    UpdateLifecycleStage::Completed,
                    Some(UpdateOutcome::AcceptedRunClosed),
                )
            });
        }
        if self.updates.holds(state.run_key, update_id)
            || state.history_admitted_updates.contains(update_id)
        {
            let (name, _) = self
                .updates
                .info(state.run_key, update_id)
                .unwrap_or_default();
            return Ok(found(name, UpdateLifecycleStage::Admitted, None));
        }
        if state.admitted_updates.contains(update_id) {
            return Ok(UpdateLookup::Lost);
        }
        Ok(UpdateLookup::Unknown)
    }

    /// Update-with-start (`ExecuteMultiOperation` with `[Start, Update]`,
    /// `service/history/api/multioperation/api.go` @ v1.31.0), as the existing
    /// runtime's `execute_multi_operation` runs it: attach to an update the
    /// workflow already knows; otherwise start the workflow with the update
    /// admitted in the same transition, or, when the start policy keeps an
    /// existing run, update that run.
    #[allow(clippy::too_many_arguments)]
    pub async fn start_and_update(
        &self,
        start: StartRequest,
        update_id: String,
        update_name: String,
        input: Payloads,
        request: RequestContext,
        timeout: Duration,
        policy: UpdateWaitPolicy,
        request_bytes: u64,
    ) -> Result<MultiOperationResult> {
        // An update the current run already knows: attach, start nothing.
        if let Some(current) = self
            .resolve(start.namespace_id, &start.workflow_id, None)
            .await?
            && let Some(state) = self.load_run(current).await?
            && let UpdateLookup::Found(_) = self.look_up_update(&state, &update_id).await?
        {
            if requested_stage(&policy) < UpdateLifecycleStage::Completed {
                let closing = self.closing(current).await?;
                refuse_update(&state, closing).map_err(|source| {
                    MultiOperationError::UpdateFailed {
                        started: false,
                        source,
                    }
                })?;
            }
            let update = self
                .wait_for_update(current, update_id, policy, timeout)
                .await
                .map_err(|source| MultiOperationError::UpdateFailed {
                    started: false,
                    source,
                })?;
            return Ok(MultiOperationResult {
                run_key: state.run_key,
                run_id: state.run_id,
                started: false,
                execution_status: state.status,
                update,
            });
        }

        let run_key = start.run_key;
        let (tx, rx) = oneshot::channel();
        self.updates.register(
            run_key,
            &update_id,
            update_name.clone(),
            input.clone(),
            request.caller_identity.clone().unwrap_or_default(),
            request_bytes,
            policy.clone(),
            tx,
        );
        let started = self
            .start_command(start, Some(update_id.clone()), None)
            .await;
        let existing = match started {
            Ok(StartWorkflowResult::Started { run_id, .. }) => {
                let update = self
                    .wait_with(run_key, update_id, policy, timeout, rx)
                    .await
                    .map_err(|source| MultiOperationError::UpdateFailed {
                        started: true,
                        source,
                    })?;
                let status = self
                    .load_run(run_key)
                    .await?
                    .map_or(ExecutionStatus::Running, |state| state.status);
                return Ok(MultiOperationResult {
                    run_key,
                    run_id,
                    started: true,
                    execution_status: status,
                    update,
                });
            }
            Ok(StartWorkflowResult::Rejected {
                run_key: conflicting,
                run_id,
                reason,
            }) => {
                self.updates.remove(run_key, &update_id);
                return Err(MultiOperationError::StartRejected {
                    run_key: conflicting,
                    run_id,
                    reason,
                }
                .into());
            }
            Ok(StartWorkflowResult::UsedExisting {
                run_key: existing, ..
            })
            | Ok(StartWorkflowResult::Deduped {
                run_key: existing, ..
            }) => existing,
            Err(error) => {
                self.updates.remove(run_key, &update_id);
                return Err(error);
            }
        };
        // The start policy kept another run: the update goes to it, as a plain
        // update would.
        self.updates.remove(run_key, &update_id);
        let update = self
            .update(
                existing,
                update_id,
                update_name,
                input,
                request,
                timeout,
                policy,
                request_bytes,
            )
            .await
            .map_err(|source| MultiOperationError::UpdateFailed {
                started: false,
                source,
            })?;
        let state = self
            .load_run(existing)
            .await?
            .ok_or_else(|| anyhow!("execution not found"))?;
        Ok(MultiOperationResult {
            run_key: existing,
            run_id: state.run_id,
            started: false,
            execution_status: state.status,
            update,
        })
    }

    /// Run a consistent query (`service/history/api/queryworkflow/api.go` @
    /// v1.31.0): refuse what no worker can answer, then hand the query to a
    /// worker directly when the run is quiescent, or hold it behind the run's
    /// last event until the workflow task in flight finishes.
    ///
    /// Nothing here is written but a sticky worker's failure to answer, which
    /// clears the run's stickiness as in v1.31.0 (`dispatch_query`): a
    /// query reads state that is already in memory and its task lives in
    /// matching only.
    pub async fn query(
        self: &Arc<Self>,
        run_key: RunKey,
        query_type: String,
        query_args: Payloads,
        timeout: Duration,
    ) -> Result<QueryResult> {
        let key = self.key_of(run_key)?;
        let state = self
            .read(&key, |c| c.state())
            .await?
            .ok_or_else(|| anyhow!("run {run_key:?} has no state"))?;
        let now = OffsetDateTime::now_utc();
        let deadline = now
            .checked_add(time::Duration::try_from(timeout)?)
            .ok_or_else(|| anyhow!("query deadline exceeds the supported time range"))?;

        // The guards of `queryworkflow/api.go:116-143` @ v1.31.0, with the
        // existing runtime's messages (`runtime/query.rs`).
        let has_completed_any_wft = state.previous_started_event_id > 0;
        if !has_completed_any_wft {
            if !state.status.is_open() {
                return Err(WorkflowNotReady {
                    message: "Workflow execution closed before WorkflowTaskStarted event",
                }
                .into());
            }
            if let Some(delay) = state
                .timers
                .get(WORKFLOW_START_DELAY_TIMER_ID)
                .filter(|_| state.pending_workflow_task.is_none())
                && deadline < delay.fire_at
            {
                return Err(WorkflowNotReady {
                    message: "Workflow task is not scheduled yet.",
                }
                .into());
            }
        }
        if state.workflow_task_attempt >= 3 {
            return Err(WorkflowNotReady {
                message: "Unable to query workflow due to Workflow Task in failed state.",
            }
            .into());
        }

        let (response_tx, response_rx) = oneshot::channel();
        // Direct only when a worker has seen the run and no workflow task is in
        // flight (`safeToDispatchDirectly`, queryworkflow/api.go:147-183 @
        // v1.31.0); otherwise the query waits for the task and rides the next
        // one, or is released when the run goes quiescent.
        let direct = has_completed_any_wft
            && (!state.status.is_open() || state.pending_workflow_task.is_none());
        let query_id = Uuid::new_v4().to_string();
        if direct {
            self.dispatch_query(&state, query_type, query_args, deadline, response_tx);
        } else {
            self.queries
                .buffer(
                    run_key,
                    BufferedQuery {
                        query_id: query_id.clone(),
                        query_type,
                        query_args,
                        required_barrier: state.last_event_id,
                        enqueued_at: std::time::Instant::now(),
                        deadline,
                        response_tx,
                    },
                )
                .map_err(|_| anyhow::Error::new(ConsistentQueryBufferExceeded))?;
            // The task in flight may have finished between the read above and
            // the buffer: then the completion's release ran before this query
            // was there to release. Read again and release it here; the
            // registry's take is atomic, so the query goes out once either way.
            if let Some(now_state) = self.read(&key, |c| c.state()).await? {
                self.release_queries(&now_state);
            }
        }

        let answer = tokio::time::timeout(timeout, response_rx).await;
        if !direct {
            // No-op once the query went out; otherwise it frees the buffer slot.
            self.queries.remove(run_key, &query_id);
        }
        match answer {
            Ok(Ok(result)) => Ok(result),
            Ok(Err(_)) => Err(anyhow!("query response channel closed")),
            Err(_) => Err(QueryTimedOut.into()),
        }
    }

    /// Hand the run's held queries to a worker once the run is quiescent: closed,
    /// or open with no workflow task scheduled or started. With a task still to
    /// come, the edge attaches them to that task's poll response instead.
    ///
    /// The fast path does this itself rather than leaving it to the edge, whose
    /// release after a completion publishes to the existing runtime's matching,
    /// which fast-path workers never poll.
    fn release_queries(self: &Arc<Self>, state: &WorkflowState) {
        if state.status.is_open() && state.pending_workflow_task.is_some() {
            return;
        }
        let released = self
            .queries
            .drain_satisfied(state.run_key, state.last_event_id);
        for query in released {
            self.dispatch_query(
                state,
                query.query_type,
                query.query_args,
                query.deadline,
                query.response_tx,
            );
        }
    }

    /// Hand a query to a worker as v1.31.0's `queryDirectlyThroughMatching`
    /// does (queryworkflow/api.go:311-404 @ v1.31.0).
    ///
    /// A sticky run's query goes to its sticky queue first, for the worker that
    /// holds the run in its cache; the edge sends that worker no history. If
    /// nobody serves the sticky queue (`StickyWorkerUnavailable`), or no answer
    /// comes within the sticky schedule-to-start window, a running run's
    /// stickiness is cleared and the query goes to the normal queue with the
    /// run's whole history. The sticky attempt has a window of its own, not the
    /// caller's: v1.31.0 runs it under a fresh context, so it clears a silent
    /// sticky worker even for a caller that has gone. The normal attempt is made
    /// only for a caller still waiting.
    ///
    /// The answer the sticky worker gives is the answer, a failed query
    /// included; only its silence moves the query on.
    fn dispatch_query(
        self: &Arc<Self>,
        state: &WorkflowState,
        query_type: String,
        query_args: Payloads,
        deadline: OffsetDateTime,
        response_tx: oneshot::Sender<QueryResult>,
    ) {
        let query = DirectQuery {
            run_key: state.run_key,
            running: state.status == ExecutionStatus::Running,
            queue: QueueKey {
                namespace_id: state.namespace_id,
                task_queue: state.task_queue.clone(),
                task_kind: TaskKind::Workflow,
                deployment: state.deployment.clone(),
                build_id: state.build_id.clone(),
            },
            query_type,
            query_args,
            deadline,
        };
        let Some(sticky) = sticky_of(state) else {
            self.push_query(query, response_tx);
            return;
        };
        let fast = Arc::downgrade(self);
        let sticky_id = (
            state.namespace_id,
            sticky.sticky_queue.0.clone(),
            TaskKind::Workflow,
        );
        if !self.matching.has_poller(&sticky_id) {
            tokio::spawn(async move {
                if let Some(fast) = fast.upgrade() {
                    fast.query_after_sticky(query, response_tx).await;
                }
            });
            return;
        }
        let window = Duration::try_from(sticky.schedule_to_start_timeout).unwrap_or_default();
        let sticky_deadline = OffsetDateTime::now_utc() + sticky.schedule_to_start_timeout;
        let (sticky_tx, sticky_rx) = oneshot::channel();
        self.matching.push_query(
            &sticky_id,
            QueryTask {
                run_key: query.run_key,
                query_type: query.query_type.clone(),
                query_args: query.query_args.clone(),
                origin: WorkerTaskOrigin::from_queue_key(
                    &query.queue,
                    query.queue.task_queue.clone(),
                    WorkerTaskClass::Query,
                ),
                queue: query.queue.clone(),
                sticky_preferred: Some(sticky.worker_identity.clone()),
                sticky_queue: Some(sticky.sticky_queue.clone()),
                sticky_deadline: Some(sticky_deadline),
                deadline: sticky_deadline,
                response_tx: sticky_tx,
            },
        );
        // Weak: a sticky window may outlast the backend, which then has no
        // query left to move on.
        tokio::spawn(async move {
            if let Ok(Ok(result)) = tokio::time::timeout(window, sticky_rx).await {
                let _ = response_tx.send(result);
                return;
            }
            if let Some(fast) = fast.upgrade() {
                fast.query_after_sticky(query, response_tx).await;
            }
        });
    }

    /// The query's normal-queue attempt, after its sticky one went unanswered:
    /// clear a running run's stickiness, then queue the query for a caller
    /// still waiting. A run closed since then answers that it is
    /// (`ErrWorkflowCompleted`), which v1.31.0 ignores here; any other failure
    /// to clear fails the query, as there.
    async fn query_after_sticky(
        &self,
        query: DirectQuery,
        response_tx: oneshot::Sender<QueryResult>,
    ) {
        if query.running
            && let Err(error) = self.reset_sticky_task_queue(query.run_key).await
            && !error
                .downcast_ref::<KernelRejected>()
                .is_some_and(|rejected| matches!(rejected.0, Reject::RunClosed(_)))
        {
            tracing::warn!(
                run_key = ?query.run_key,
                %error,
                "could not clear stickiness after the sticky worker left a query unanswered"
            );
            return;
        }
        if response_tx.is_closed() || query.deadline <= OffsetDateTime::now_utc() {
            return;
        }
        self.push_query(query, response_tx);
    }

    /// Queue `query` on the run's normal queue, for any of its workers, with
    /// the run's whole history.
    fn push_query(&self, query: DirectQuery, response_tx: oneshot::Sender<QueryResult>) {
        let id = (
            query.queue.namespace_id,
            query.queue.task_queue.0.clone(),
            TaskKind::Workflow,
        );
        self.matching.push_query(
            &id,
            QueryTask {
                run_key: query.run_key,
                query_type: query.query_type,
                query_args: query.query_args,
                origin: WorkerTaskOrigin::from_queue_key(
                    &query.queue,
                    query.queue.task_queue.clone(),
                    WorkerTaskClass::Query,
                ),
                queue: query.queue,
                sticky_preferred: None,
                sticky_queue: None,
                sticky_deadline: None,
                deadline: query.deadline,
                response_tx,
            },
        );
    }

    /// Fail a started workflow task. A message-too-large failure terminates the
    /// run instead of retrying the task, as v1.31.0 does (the existing runtime's
    /// `fail_workflow_task`). An explicit failure leaves the updates sent on the
    /// task admitted, and the next task carries them again.
    #[allow(clippy::too_many_arguments)]
    pub async fn fail_workflow_task(
        &self,
        token: WorkflowTaskToken,
        failure_cause: WorkflowTaskFailedCause,
        failure_details: Option<Payload>,
        worker_identity: WorkerIdentity,
        request: RequestContext,
        now: OffsetDateTime,
    ) -> Result<()> {
        let key = self.key_of(token.run_key)?;
        let command = if matches!(failure_cause, WorkflowTaskFailedCause::GrpcMessageTooLarge) {
            Command::TerminateOnWorkflowTaskFailed(TerminateOnWorkflowTaskFailedRequest {
                logical_seq: token.logical_seq,
                started_event_id: token.started_event_id,
                reason: "GrpcMessageTooLarge".to_owned(),
                identity: "history-service".to_owned(),
                request,
                now,
            })
        } else {
            Command::WorkflowTaskFailed(WorkflowTaskFailedRequest {
                logical_seq: token.logical_seq,
                started_event_id: token.started_event_id,
                failure_cause,
                failure_details,
                worker_identity,
                request,
                now,
                reset_reapply: Vec::new(),
                // Consulted only when a reset synthesizes a started event; a
                // worker-reported failure never does.
                history_size_bytes: 0,
                advice_policy: ContinueAsNewAdvicePolicy::V1_31_0,
                terminate_reason: None,
            })
        };
        self.apply(&key, command).await?;
        Ok(())
    }

    /// Wait up to `timeout` for an activity task on `queue` and start it. As for
    /// a workflow task, only the wait belongs to the caller; see
    /// [`FastPath::poll_workflow_task`].
    pub async fn poll_activity_task(
        self: &Arc<Self>,
        queue: &QueueKey,
        identity: WorkerIdentity,
        timeout: Duration,
    ) -> Result<Option<StartedActivityTask>> {
        let deadline = tokio::time::Instant::now() + timeout;
        let id = (
            queue.namespace_id,
            queue.task_queue.0.clone(),
            TaskKind::Activity,
        );
        let mut retry = false;
        loop {
            let popped = self.matching.pop(&id, deadline, false, retry).await;
            retry = true;
            // Held until the start ends: the task is backlog until then.
            let Some(Popped::Task(queued, _starting)) = popped else {
                self.matching.forget_match();
                return Ok(None);
            };
            let (fast, id, queue, identity) = (
                Arc::clone(self),
                id.clone(),
                queue.clone(),
                identity.clone(),
            );
            let started = tokio::spawn(async move {
                let _starting = Waiting::new(&fast.starting);
                fast.start_polled_activity_task(id, queued, &queue, identity)
                    .await
            })
            .await
            .map_err(|error| anyhow!("an activity-task start did not finish: {error}"))
            .and_then(|started| started);
            match started {
                Ok(Some(task)) => return Ok(Some(task)),
                Ok(None) => {}
                Err(error) => {
                    self.matching.forget_match();
                    return Err(error);
                }
            }
        }
    }

    /// Start the activity attempt `queued` names: the started task, `None` when
    /// the entry is stale, or the error after putting the entry back.
    async fn start_polled_activity_task(
        &self,
        id: QueueId,
        queued: Queued,
        queue: &QueueKey,
        identity: WorkerIdentity,
    ) -> Result<Option<StartedActivityTask>> {
        let Entry::Activity {
            key,
            activity_id,
            attempt,
            stamp,
        } = &queued.entry
        else {
            return Ok(None);
        };
        let started = self
            .transition(
                key,
                |c, ctx| {
                    let now = at(ctx.now_unix_nanos());
                    let transition = c.start_activity(
                        ActivityStartRequest {
                            request_id: Some(Uuid::new_v4()),
                            activity_id: activity_id.clone(),
                            identity: identity.clone(),
                            principal: None,
                            mode: ActivityStartMode::Poll,
                            now,
                        },
                        ctx,
                    )?;
                    let schedule = scheduled_event(c, &transition.next_state, activity_id)?;
                    Ok((transition.next_state, schedule))
                },
                |c| {
                    // A dispatch is for one attempt; once that attempt started
                    // or moved on, the entry is stale.
                    let waiting = c.state().ok().flatten().is_some_and(|s| {
                        s.activities.get(activity_id).is_some_and(|a| {
                            a.attempt == *attempt
                                && a.stamp == *stamp
                                && a.started_event_id.is_none()
                                && a.started_at.is_none()
                        })
                    });
                    if waiting {
                        Ok(())
                    } else {
                        Err(not_found("stale activity dispatch"))
                    }
                },
            )
            .await;
        match started {
            Ok((state, schedule)) => {
                started_activity_task(&state, activity_id, &schedule, queue).map(Some)
            }
            Err(error) if error.is::<KernelRejected>() || error.is::<ActivityTaskNotFound>() => {
                Ok(None)
            }
            Err(error) => {
                self.matching.unpop(&id, queued);
                Err(error)
            }
        }
    }

    /// Complete the started attempt `token` names.
    pub async fn complete_activity(
        &self,
        token: ActivityTaskToken,
        result: Payloads,
        identity: Option<WorkerIdentity>,
        request: RequestContext,
    ) -> Result<WorkflowState> {
        let key = self.key_of(token.run_key)?;
        let state = self
            .transition(
                &key,
                |c, ctx| {
                    let now = at(ctx.now_unix_nanos());
                    c.apply(
                        Command::ActivityResolved(ActivityResolvedRequest {
                            activity_id: token.activity_id.clone(),
                            resolution: ActivityResolution::Completed {
                                result: result.clone(),
                            },
                            worker_identity: identity.clone(),
                            request: request.clone(),
                            now,
                        }),
                        ctx,
                    )
                    .map(|t| t.next_state)
                },
                |c| check_token(c, &token),
            )
            .await?;
        self.waits.notify(state.run_key, state.last_event_id).await;
        Ok(state)
    }

    /// Cancel the started attempt `token` names: the worker's answer to a cancel
    /// the workflow requested (`RespondActivityTaskCanceled`), which writes
    /// `ActivityTaskCanceled` and schedules a workflow task.
    ///
    /// v1.31.0 checks, in this order, that the run is running, that the token
    /// names the started attempt, and that a cancel was requested
    /// (`respondactivitytaskcanceled/api.go:58-88 @ v1.31.0`). Here the engine
    /// answers a closed run first (`FastPath::transition`), the token check comes
    /// next, and the kernel refuses an unrequested cancel
    /// (`Reject::ActivityCancelNotRequested`), which the edge answers with
    /// v1.31.0's `InvalidArgument`.
    pub async fn cancel_activity(
        &self,
        token: ActivityTaskToken,
        details: Option<Payloads>,
        identity: Option<WorkerIdentity>,
        request: RequestContext,
    ) -> Result<WorkflowState> {
        let key = self.key_of(token.run_key)?;
        let state = self
            .transition(
                &key,
                |c, ctx| {
                    let now = at(ctx.now_unix_nanos());
                    c.apply(
                        Command::ActivityResolved(ActivityResolvedRequest {
                            activity_id: token.activity_id.clone(),
                            resolution: ActivityResolution::Canceled {
                                details: details.clone(),
                            },
                            worker_identity: identity.clone(),
                            request: request.clone(),
                            now,
                        }),
                        ctx,
                    )
                    .map(|t| t.next_state)
                },
                |c| check_token(c, &token),
            )
            .await?;
        self.waits.notify(state.run_key, state.last_event_id).await;
        Ok(state)
    }

    /// Unload a shutting-down worker's sticky queue (`ShutdownWorker`'s
    /// `ForceUnloadTaskQueuePartition`, `workflow_handler.go:3024-3038` @
    /// v1.31.0). No run changes: its runs stay sticky, and their next tasks find
    /// no worker on the queue and go to the normal one, which clears the
    /// stickiness when a worker starts them there.
    pub fn unload_sticky_task_queue(&self, namespace_id: NamespaceId, sticky_queue: &str) {
        self.matching
            .unload(&(namespace_id, sticky_queue.to_owned(), TaskKind::Workflow));
    }

    /// The poller-scaling decision for a poll on `queue` that returned a task
    /// or query: the decision v1.31.0 attaches to its response
    /// (`PollerScalingDecision`), made from what the poll's match saw. See
    /// [`Matching::scaling_decision`]. Asked from any task but the one that ran
    /// the poll, it is no decision.
    pub fn poller_scaling_decision(
        &self,
        queue: &QueueKey,
        poll_started: tokio::time::Instant,
        recent_pollers: usize,
    ) -> Option<i32> {
        self.matching.scaling_decision(
            &(
                queue.namespace_id,
                queue.task_queue.0.clone(),
                queue.task_kind,
            ),
            poll_started,
            recent_pollers,
        )
    }

    /// `queue`'s backlog for `DescribeTaskQueue`.
    pub fn task_queue_backlog(&self, queue: &QueueKey) -> tokeira_runtime::BrokerBacklogStats {
        self.matching.backlog(&(
            queue.namespace_id,
            queue.task_queue.0.clone(),
            queue.task_kind,
        ))
    }

    /// `ResetStickyTaskQueue`: clear an open run's stickiness, and answer
    /// `ErrWorkflowCompleted` (the kernel's `RunClosed`) for a closed one
    /// (`resetstickytaskqueue/api.go:35-43` @ v1.31.0). A task already on the
    /// sticky queue stays there with its deadline: the sticky worker's poll is
    /// refused it (`start_polled_workflow_task`), and its schedule-to-start
    /// timeout moves it to the normal queue.
    ///
    /// v1.31.0 clears the stickiness in its cached copy of the run and writes it
    /// with the run's next change (a no-op update); the fast path writes it
    /// now, through the kernel's `ResetSticky`. A run that is not sticky is not
    /// written at all.
    pub async fn reset_sticky_task_queue(&self, run_key: RunKey) -> Result<()> {
        let key = self.key_of(run_key)?;
        let status = self
            .read(&key, |c| {
                Ok(c.state()?
                    .map(|s| (s.is_open(), s.status, sticky_of(&s).is_some())))
            })
            .await?;
        match status {
            Some((true, _, false)) => Ok(()),
            Some((true, _, true)) => {
                let reset = Command::ResetSticky(ResetStickyRequest {
                    now: OffsetDateTime::now_utc(),
                });
                self.apply(&key, reset).await.map(drop)
            }
            Some((false, status, _)) => Err(KernelRejected(Reject::RunClosed(status)).into()),
            None => Err(anyhow!("fast-path run {run_key:?} has no state")),
        }
    }

    /// Fail the started attempt `token` names: retry it if its policy allows,
    /// else fail the activity. `last_heartbeat_details` is the progress the
    /// worker sent with the failure ([`WorkflowRun::fail_activity`]).
    pub async fn fail_activity(
        &self,
        token: ActivityTaskToken,
        failure: Payload,
        classification: ActivityFailure,
        last_heartbeat_details: Option<Payloads>,
        identity: Option<WorkerIdentity>,
        request: RequestContext,
    ) -> Result<FailOutcome> {
        let key = self.key_of(token.run_key)?;
        let outcome = self
            .transition(
                &key,
                |c, ctx| {
                    c.fail_activity(
                        &token.activity_id,
                        failure.clone(),
                        &classification,
                        last_heartbeat_details.clone(),
                        identity.clone(),
                        request.clone(),
                        ctx,
                    )
                },
                |c| check_token(c, &token),
            )
            .await?;
        if let FailOutcome::Failed(_) = outcome {
            let state = self.load_run(token.run_key).await?;
            if let Some(state) = state {
                self.waits.notify(state.run_key, state.last_event_id).await;
            }
        }
        Ok(outcome)
    }

    /// Record a heartbeat from the started attempt `token` names
    /// ([`WorkflowRun::record_heartbeat`]). It appends no history, so no
    /// history long-poll is woken.
    ///
    /// A closed run answers v1.31.0's `ErrWorkflowCompleted` (the kernel's
    /// `RunClosed`) before the token is checked, since v1.31.0 tests that the
    /// run is running before it looks the activity up
    /// (`recordactivitytaskheartbeat/api.go:51-53 @ v1.31.0`). Any token that
    /// does not name the started attempt answers `ErrActivityTaskNotFound`
    /// (`api.go:73-75`, `IsActivityTaskNotFoundForToken`).
    pub async fn record_heartbeat(
        &self,
        token: ActivityTaskToken,
        details: Option<Payloads>,
        identity: Option<WorkerIdentity>,
    ) -> Result<ActivityHeartbeatOutcome> {
        let key = self
            .key_of(token.run_key)
            .map_err(|_| not_found("run not found for activity heartbeat"))?;
        self.transition(
            &key,
            |c, ctx| c.record_heartbeat(&token.activity_id, details.clone(), identity.clone(), ctx),
            |c| {
                if c.state().ok().flatten().is_some_and(|s| !s.is_open()) {
                    // Let the transition answer `RunClosed`.
                    return Ok(());
                }
                check_token(c, &token)
            },
        )
        .await
    }

    /// The token of `activity_id`'s started attempt, for the by-id activity
    /// calls (`RecordActivityTaskHeartbeatById`, `RespondActivityTask*ById`).
    ///
    /// The same checks, in the same order, as the existing runtime's
    /// `resolve_activity_token` (`runtime/activity.rs`): every by-id verb in
    /// v1.31.0 tests that the run is running before it resolves the activity
    /// id, so a closed run answers `RunClosed` whether or not the activity
    /// exists (`recordactivitytaskheartbeat/api.go:51-53`,
    /// `respondactivitytaskcompleted/api.go:60-61`,
    /// `respondactivitytaskfailed/api.go:61-62`,
    /// `respondactivitytaskcanceled/api.go:59-60 @ v1.31.0`).
    pub async fn resolve_activity_token(
        &self,
        run_key: RunKey,
        activity_id: &str,
    ) -> std::result::Result<ActivityTaskToken, ActivityTokenResolutionError> {
        let state = self
            .load_run(run_key)
            .await
            .map_err(|error| ActivityTokenResolutionError::Runtime(error.to_string()))?
            .ok_or(ActivityTokenResolutionError::RunNotFound { run_key })?;
        if !state.is_open() {
            return Err(ActivityTokenResolutionError::RunClosed { run_key });
        }
        let activity = state.activities.get(activity_id).ok_or_else(|| {
            ActivityTokenResolutionError::ActivityNotFound {
                run_key,
                activity_id: activity_id.to_owned(),
            }
        })?;
        if activity.started_event_id.is_none() {
            return Err(ActivityTokenResolutionError::ActivityNotStarted {
                run_key,
                activity_id: activity_id.to_owned(),
            });
        }
        Ok(ActivityTaskToken {
            run_key,
            activity_id: activity_id.to_owned(),
            schedule_event_id: activity.schedule_event_id,
            attempt: activity.attempt,
            shard_epoch: EPOCH,
        })
    }

    /// Complete `activity_id`'s current attempt, addressed by ID
    /// (`RespondActivityTaskCompletedById`).
    ///
    /// A response by ID names no attempt: v1.31.0 finds the activity by its ID
    /// under the workflow lock and skips the attempt comparison, so it applies
    /// to whichever attempt is current when it is written
    /// (`service/history/api/activity_util.go:58-79 @ v1.31.0`). The token
    /// resolved here only carries it there; when a retry moves the attempt on
    /// first, it resolves again. An attempt no worker started is completed with
    /// a start fabricated for it ([`Self::complete_unstarted_activity_by_id`]).
    /// The same steps as the existing runtime's `complete_activity_task_by_id`
    /// (`runtime/activity.rs`).
    pub async fn complete_activity_by_id(
        &self,
        run_key: RunKey,
        activity_id: &str,
        result: Payloads,
        identity: Option<WorkerIdentity>,
        request: RequestContext,
    ) -> Result<WorkflowState> {
        let mut resolutions = 0;
        loop {
            let token = match self.resolve_activity_token(run_key, activity_id).await {
                Ok(token) => token,
                Err(ActivityTokenResolutionError::ActivityNotStarted { .. }) => {
                    return self
                        .complete_unstarted_activity_by_id(
                            run_key,
                            activity_id,
                            result,
                            identity,
                            request,
                        )
                        .await;
                }
                Err(error) => return Err(error.into()),
            };
            match self
                .complete_activity(token, result.clone(), identity.clone(), request.clone())
                .await
            {
                Err(error) if attempt_changed(&error) && resolutions < BY_ID_RESOLUTIONS => {
                    resolutions += 1;
                }
                outcome => return outcome,
            }
        }
    }

    /// Fail `activity_id`'s current attempt, addressed by ID
    /// (`RespondActivityTaskFailedById`). An attempt no worker started refuses
    /// it (`respondactivitytaskfailed/api.go:83-85 @ v1.31.0`), and v1.31.0's
    /// frontend drops the request's heartbeat details on this path
    /// (`service/frontend/workflow_handler.go:1965-1969 @ v1.31.0`).
    pub async fn fail_activity_by_id(
        &self,
        run_key: RunKey,
        activity_id: &str,
        failure: Payload,
        classification: ActivityFailure,
        identity: Option<WorkerIdentity>,
        request: RequestContext,
    ) -> Result<FailOutcome> {
        self.by_id(run_key, activity_id, |token| {
            self.fail_activity(
                token,
                failure.clone(),
                classification.clone(),
                None,
                identity.clone(),
                request.clone(),
            )
        })
        .await
    }

    /// Cancel `activity_id`'s current attempt, addressed by ID
    /// (`RespondActivityTaskCanceledById`). An attempt no worker started refuses
    /// it (`respondactivitytaskcanceled/api.go:81-88 @ v1.31.0`).
    pub async fn cancel_activity_by_id(
        &self,
        run_key: RunKey,
        activity_id: &str,
        details: Option<Payloads>,
        identity: Option<WorkerIdentity>,
        request: RequestContext,
    ) -> Result<WorkflowState> {
        self.by_id(run_key, activity_id, |token| {
            self.cancel_activity(token, details.clone(), identity.clone(), request.clone())
        })
        .await
    }

    /// Record a heartbeat for `activity_id`'s current attempt, addressed by ID
    /// (`RecordActivityTaskHeartbeatById`). An attempt no worker started
    /// refuses it (`recordactivitytaskheartbeat/api.go:73-75 @ v1.31.0`).
    pub async fn record_heartbeat_by_id(
        &self,
        run_key: RunKey,
        activity_id: &str,
        details: Option<Payloads>,
        identity: Option<WorkerIdentity>,
    ) -> Result<ActivityHeartbeatOutcome> {
        self.by_id(run_key, activity_id, |token| {
            self.record_heartbeat(token, details.clone(), identity.clone())
        })
        .await
    }

    /// Answer a by-ID response with `answer` for the attempt current now,
    /// resolving again while a retry or a new scheduling moves the attempt on
    /// between the resolution and the write. The refused write changed
    /// nothing, so the response can still apply to the attempt that replaced it.
    async fn by_id<T, Fut>(
        &self,
        run_key: RunKey,
        activity_id: &str,
        mut answer: impl FnMut(ActivityTaskToken) -> Fut,
    ) -> Result<T>
    where
        Fut: Future<Output = Result<T>>,
    {
        let mut resolutions = 0;
        loop {
            let token = self.resolve_activity_token(run_key, activity_id).await?;
            match answer(token).await {
                Err(error) if attempt_changed(&error) && resolutions < BY_ID_RESOLUTIONS => {
                    resolutions += 1;
                }
                outcome => return outcome,
            }
        }
    }

    /// Complete by ID an activity whose current attempt no worker started.
    ///
    /// v1.31.0 writes a started event carrying the completing caller's
    /// identity and then the completion, in one update of the run
    /// (`respondactivitytaskcompleted/api.go:89-105 @ v1.31.0`); only that verb
    /// does. The kernel's `ActivityCompletedById` computes both in one
    /// transition, so neither half commits alone, and a worker that started the
    /// attempt first keeps its own start. Its start's stamp bump makes the
    /// attempt's queued dispatch stale.
    ///
    /// A refusal whose request the run already recorded is the success it was,
    /// as the existing runtime answers a repeat (`runtime/activity.rs`).
    async fn complete_unstarted_activity_by_id(
        &self,
        run_key: RunKey,
        activity_id: &str,
        result: Payloads,
        identity: Option<WorkerIdentity>,
        request: RequestContext,
    ) -> Result<WorkflowState> {
        let key = self.key_of(run_key)?;
        let request_id = request.request_id.0.clone();
        let completed = self
            .transition(
                &key,
                |c, ctx| {
                    let now = at(ctx.now_unix_nanos());
                    c.apply(
                        Command::ActivityCompletedById(ActivityCompletedByIdRequest {
                            activity_id: activity_id.to_owned(),
                            result: result.clone(),
                            worker_identity: identity.clone(),
                            request: request.clone(),
                            now,
                        }),
                        ctx,
                    )
                    .map(|t| t.next_state)
                },
                |_| Ok(()),
            )
            .await;
        let state = match completed {
            Ok(state) => state,
            Err(error) if error.is::<KernelRejected>() && !request_id.is_empty() => {
                let repeat = self
                    .read(&key, |c| {
                        Ok(match c.has_request(&request_id)? {
                            true => c.state()?,
                            false => None,
                        })
                    })
                    .await?;
                return repeat.ok_or(error);
            }
            Err(error) => return Err(error),
        };
        self.waits.notify(state.run_key, state.last_event_id).await;
        Ok(state)
    }

    /// A fast-path run's state; `None` when `run_key` is not one.
    ///
    /// A closed run's completion callbacks are shown as their delivery has
    /// left them ([`crate::callback`]): the run itself keeps them as its close
    /// scheduled them.
    pub async fn load_run(&self, run_key: RunKey) -> Result<Option<WorkflowState>> {
        Ok(self
            .load_run_with_history_size(run_key)
            .await?
            .map(|(state, _)| state))
    }

    /// [`FastPath::load_run`], with the encoded size of the history the run
    /// holds, read with the state.
    ///
    /// It is the number the run's workflow tasks record as their history size
    /// for continue-as-new advice, so `DescribeWorkflowExecution` reports the
    /// same one, as the existing runtime's store does (`RunHistoryStats`).
    /// v1.31.0 reads both from one counter of the history persisted
    /// (`ExecutionStats.HistorySize`, `describeworkflow/api.go:126` @ v1.31.0);
    /// the bytes differ by encoding, as they do on the existing runtime.
    pub async fn load_run_with_history_size(
        &self,
        run_key: RunKey,
    ) -> Result<Option<(WorkflowState, i64)>> {
        let Ok(key) = self.key_of(run_key) else {
            return Ok(None);
        };
        let (state, history_bytes) = self
            .read(&key, |c| Ok((c.state()?, c.history_bytes()?)))
            .await?;
        let Some(mut state) = state else {
            return Ok(None);
        };
        if callbacks::delivers_callbacks(&state)
            && let Some(callbacks) = self.delivered_callbacks(&state).await?
        {
            state.completion_callbacks = callbacks;
        }
        Ok(Some((
            state,
            i64::try_from(history_bytes).unwrap_or(i64::MAX),
        )))
    }

    /// Whether `run_key` is trying to close ([`WorkflowRun::closing`]).
    async fn closing(&self, run_key: RunKey) -> Result<bool> {
        let key = self.key_of(run_key)?;
        self.read(&key, |c| c.closing()).await
    }

    /// The events after `after_event_id`, at most `limit`, with principals.
    pub async fn history(
        &self,
        run_key: RunKey,
        after_event_id: i64,
        limit: usize,
    ) -> Result<Vec<(HistoryEvent, Option<EventPrincipal>)>> {
        let key = self.key_of(run_key)?;
        let history = self.read(&key, |c| c.history()).await?;
        Ok(history
            .into_iter()
            .filter(|(event, _)| event.event_id > after_event_id)
            .take(limit)
            .collect())
    }

    /// The run a workflow id resolves to: `run_id`'s run, or the current one.
    pub async fn resolve(
        &self,
        namespace_id: NamespaceId,
        workflow_id: &WorkflowId,
        run_id: Option<RunId>,
    ) -> Result<Option<RunKey>> {
        let Some(run_id) = run_id else {
            return Ok(self
                .current(namespace_id, workflow_id)
                .await?
                .map(|(_, state)| state.run_key));
        };
        let run_key = RunKey::derive(namespace_id, workflow_id, run_id);
        if self.owns_run(run_key) {
            return Ok(Some(run_key));
        }
        // The run may be a successor its predecessor's close named but has not
        // started yet: whoever read that close can ask for it. Looking the
        // workflow up starts it.
        self.current(namespace_id, workflow_id).await?;
        Ok(self.owns_run(run_key).then_some(run_key))
    }

    /// The current run of a workflow, with its state.
    ///
    /// A current run that closed as continued-as-new and has not started its
    /// successor yet (the close's delivery is still on its way, or a crash cut
    /// it off) starts it first, and the successor is the answer: v1.31.0 starts
    /// the successor in the close's own transaction, so no lookup there can see
    /// the closed run as current. Every lookup of a workflow by id comes here,
    /// so none can see it here either, and no start can take the id from the
    /// successor.
    async fn current(
        &self,
        namespace_id: NamespaceId,
        workflow_id: &WorkflowId,
    ) -> Result<Option<(ExecutionKey, WorkflowState)>> {
        // A chain of successors each started on a lookup would be a chain of
        // closes no delivery got to; it ends at a run that owes none.
        for _ in 0..MAX_SUCCESSOR_HOPS {
            let Some(current) = self
                .typed
                .reference(&namespace_id.0.to_string(), &workflow_id.0)
                .await?
            else {
                return Ok(None);
            };
            let key = current.execution_key;
            let (state, successor) = self
                .read(&key, |c| Ok((c.state()?, c.continued_as()?)))
                .await?;
            let state =
                state.ok_or_else(|| anyhow!("current run of {:?} has no state", workflow_id.0))?;
            let Some(run_id) = successor else {
                return Ok(Some((key, state)));
            };
            Box::pin(self.start_successor(&key, run_id)).await?;
        }
        Err(anyhow!(
            "workflow {:?} has more than {MAX_SUCCESSOR_HOPS} successors waiting to start",
            workflow_id.0
        ))
    }

    /// How many runs the fast path holds, open and closed: nothing is evicted.
    pub fn run_count(&self) -> usize {
        self.runs.read().expect("run index poisoned").len()
    }

    /// Open runs by what each waits on (with the oldest wait and a few workflow
    /// ids), and the depth of every matching queue. A diagnostic for runs that
    /// stop making progress: it reads memory only, never the log.
    pub async fn stall_report(&self) -> String {
        let keys: Vec<ExecutionKey> = self
            .runs
            .read()
            .expect("run index poisoned")
            .values()
            .cloned()
            .collect();
        let now = OffsetDateTime::now_utc();
        // class -> (count, oldest wait in seconds, example workflow ids)
        let mut classes: BTreeMap<&'static str, (usize, f64, Vec<String>)> = BTreeMap::new();
        for key in keys {
            let state = self
                .read(&key, |c| Ok(c.state().ok().flatten()))
                .await
                .ok()
                .flatten();
            let (class, since) = match &state {
                None => ("unreadable", None),
                Some(s) if !s.status.is_open() => ("closed", None),
                Some(s) => match &s.pending_workflow_task {
                    Some(t) if t.started_at.is_none() => ("wft scheduled", Some(t.scheduled_at)),
                    Some(t) => ("wft started", t.started_at),
                    None if let Some(a) =
                        s.activities.values().find(|a| a.started_at.is_none()) =>
                    {
                        ("activity scheduled", Some(a.scheduled_at))
                    }
                    None if !s.activities.is_empty() => ("activity started", None),
                    None => ("open, nothing pending", None),
                },
            };
            let entry = classes.entry(class).or_insert((0, 0.0, Vec::new()));
            entry.0 += 1;
            if let Some(since) = since {
                entry.1 = entry.1.max((now - since).as_seconds_f64());
            }
            if class != "closed" && entry.2.len() < 3 {
                entry.2.push(key.business_id.clone());
            }
        }
        let queues: Vec<String> = self
            .matching
            .queues
            .lock()
            .expect("matching lock poisoned")
            .iter()
            .map(|((_, task_queue, kind), queue)| {
                let depth = queue
                    .entries
                    .lock()
                    .expect("queue lock poisoned")
                    .queued
                    .len();
                let waiting = queue.waiting.load(Ordering::Relaxed);
                format!("{task_queue}/{kind:?}={depth} ({waiting} waiting)")
            })
            .collect();
        let runs: Vec<String> = classes
            .iter()
            .map(|(class, (n, oldest, ids))| {
                format!("{class}={n} (oldest {oldest:.0}s, e.g. {ids:?})")
            })
            .collect();
        format!(
            "runs: {}; queues: {}; starts in flight: {}",
            runs.join(", "),
            queues.join(", "),
            self.starting.load(Ordering::Relaxed)
        )
    }

    /// Every fast-path run in `namespace_id`.
    pub fn runs_in(&self, namespace_id: NamespaceId) -> Vec<RunKey> {
        let wanted = namespace_id.0.to_string();
        self.runs
            .read()
            .expect("run index poisoned")
            .iter()
            .filter(|(_, key)| key.namespace_id == wanted)
            .map(|(run_key, _)| *run_key)
            .collect()
    }
}

/// The existing runtime's conflict and reuse matrix against the id's current run
/// (`runtime/lifecycle.rs`, `resolve_conflict`). `None` means start a new run.
/// What a client finds for an update id.
enum UpdateLookup {
    /// In history, or held by this process.
    Found(UpdateLifecycleSnapshot),
    /// Admitted, but its request is gone (a restart): a retry is a new update.
    Lost,
    /// No such update.
    Unknown,
}

fn requested_stage(policy: &UpdateWaitPolicy) -> UpdateLifecycleStage {
    match policy {
        UpdateWaitPolicy::Unspecified => UpdateLifecycleStage::Unspecified,
        UpdateWaitPolicy::Admitted => UpdateLifecycleStage::Admitted,
        UpdateWaitPolicy::Accepted => UpdateLifecycleStage::Accepted,
        UpdateWaitPolicy::Completed => UpdateLifecycleStage::Completed,
    }
}

/// Refuse an update request to a running workflow in v1.31.0's order: paused,
/// then a workflow task that keeps failing, then a workflow already trying to
/// close (`updateworkflow/api.go:118-155` @ v1.31.0). `closing` is
/// [`WorkflowRun::closing`]. The kernel refuses an update to a closed run.
fn refuse_update(state: &WorkflowState, closing: bool) -> Result<()> {
    if !state.status.is_open() {
        return Ok(());
    }
    if state.status == ExecutionStatus::Paused {
        return Err(UpdatePaused.into());
    }
    if state.workflow_task_attempt >= FAIL_UPDATE_WORKFLOW_TASK_ATTEMPT {
        return Err(WorkflowNotReady {
            message: UPDATE_WORKFLOW_TASK_FAILING,
        }
        .into());
    }
    if closing {
        return Err(WorkflowClosing.into());
    }
    Ok(())
}

/// `workflowTaskFailErr`'s message (`errors_failures.go:14` @ v1.31.0).
const UPDATE_WORKFLOW_TASK_FAILED: &str =
    "Unable to perform workflow execution update due to unexpected workflow task failure.";

/// A completion the kernel refused for a reason v1.31.0 answers by failing the
/// workflow task: what to write and what to tell the worker.
struct ServerFailedCompletion {
    cause: WorkflowTaskFailedCause,
    /// The failure's message, `wtFailedCause.Message()`
    /// (`workflow_task_completed_handler.go:1502-1510` @ v1.31.0).
    persisted: String,
    /// A command over a size limit also terminates the run
    /// (`workflow_task_completed_handler.go:1477-1491` @ v1.31.0).
    terminates: bool,
    answer: anyhow::Error,
}

/// Classify a completion's error as the existing runtime's
/// `complete_workflow_task` does: an invalid command, a command over a limit, or
/// a bad update message fail the task; anything else is returned as it is.
fn server_failed_completion(error: &anyhow::Error) -> Option<ServerFailedCompletion> {
    let rendered = |cause: &WorkflowTaskFailedCause, message: Option<&str>| match message {
        Some(message) => format!("{}: {message}", cause.as_str()),
        None => cause.as_str().to_owned(),
    };
    match error.downcast_ref::<KernelRejected>() {
        Some(KernelRejected(Reject::InvalidCommandAttributes { cause, message })) => {
            let persisted = rendered(cause, message.as_deref());
            Some(ServerFailedCompletion {
                cause: cause.clone(),
                answer: InvalidWorkflowCommand {
                    message: persisted.clone(),
                }
                .into(),
                persisted,
                terminates: false,
            })
        }
        Some(KernelRejected(Reject::CommandExceedsLimit { cause, message })) => {
            let persisted = rendered(cause, Some(message));
            Some(ServerFailedCompletion {
                cause: cause.clone(),
                answer: InvalidWorkflowCommand {
                    message: persisted.clone(),
                }
                .into(),
                persisted,
                terminates: true,
            })
        }
        // The worker hears the cause's error alone: NotFound for an update the
        // server does not know, InvalidArgument otherwise
        // (`respondworkflowtaskcompleted/api.go:454-485` @ v1.31.0).
        Some(KernelRejected(Reject::BadUpdateMessage { message, not_found })) => {
            let cause = WorkflowTaskFailedCause::BadUpdateWorkflowExecutionMessage;
            Some(ServerFailedCompletion {
                persisted: rendered(&cause, Some(message)),
                cause,
                terminates: false,
                answer: if *not_found {
                    UpdateMessageNotFound {
                        message: message.clone(),
                    }
                    .into()
                } else {
                    InvalidWorkflowCommand {
                        message: message.clone(),
                    }
                    .into()
                },
            })
        }
        _ => None,
    }
}

/// The two fields of `temporal.api.failure.v1.Failure` a server failure sets
/// (`proto/upstream/temporal/api/failure/v1/message.proto`): its message (1) and
/// an empty `server_failure_info` (9). Encoded here rather than through the
/// generated type to keep the spike's dependencies as they are; the bytes are
/// the same.
#[derive(Clone, PartialEq, prost::Message)]
struct ServerFailureProto {
    #[prost(string, tag = "1")]
    message: String,
    #[prost(message, optional, tag = "9")]
    server_failure_info: Option<ServerFailureInfoProto>,
}

#[derive(Clone, PartialEq, prost::Message)]
struct ServerFailureInfoProto {
    #[prost(bool, tag = "1")]
    non_retryable: bool,
}

/// `failure.NewServerFailure(message, false)` as a failure payload, as the
/// existing runtime writes it on a workflow task the server failed
/// (`respondworkflowtaskcompleted/api.go:1049-1059` @ v1.31.0).
fn server_failure(message: &str) -> Payload {
    use prost::Message as _;
    let failure = ServerFailureProto {
        message: message.to_owned(),
        server_failure_info: Some(ServerFailureInfoProto {
            non_retryable: false,
        }),
    };
    Payload {
        data: failure.encode_to_vec(),
        metadata: [("encoding".to_owned(), "temporal/failure+proto".to_owned())]
            .into_iter()
            .collect(),
        external_payloads: Vec::new(),
    }
}

/// Refuse a completion with a child that would terminate a running workflow
/// to take its id (`TerminateIfRunning`), as a start that would do so is
/// refused ([`resolve_conflict`]). Nothing commits.
fn refuse_terminate_if_running(commands: &[WorkflowCommand]) -> Result<()> {
    for command in commands {
        if let WorkflowCommand::StartChildWorkflow {
            reuse_policy: WorkflowIdReusePolicy::TerminateIfRunning,
            ..
        } = command.semantic_command()
        {
            return Err(unimplemented(
                "terminating a running workflow to start a new one",
            ));
        }
    }
    Ok(())
}

impl FastPath {
    /// Refuse a completion with a command aimed at a workflow in a namespace
    /// whose runs are not on the fast path: only fast-path runs can be reached
    /// from here ([`cross_run`]). Nothing commits. v1.31.0 refuses commands aimed
    /// at another namespace by default (`system.enableCrossNamespaceCommands`),
    /// so with the default every target is in the source's own namespace.
    fn refuse_foreign_targets(&self, commands: &[WorkflowCommand]) -> Result<()> {
        for command in commands {
            let target = match command.semantic_command() {
                WorkflowCommand::StartChildWorkflow { namespace_id, .. } => namespace_id,
                WorkflowCommand::SignalExternalWorkflowExecution {
                    target_namespace_id,
                    ..
                }
                | WorkflowCommand::RequestCancelExternalWorkflowExecution {
                    target_namespace_id,
                    ..
                } => target_namespace_id,
                _ => continue,
            };
            if !self.owns_namespace(*target) {
                return Err(unimplemented(
                    "a command aimed at a namespace whose workflows are not on the fast path",
                ));
            }
        }
        Ok(())
    }
}

/// Drop a start's links that one of its Nexus completion callbacks already
/// carries, as v1.31.0 does before the start reaches history
/// (`dedupLinksFromCallbacks`, `service/frontend/workflow_handler.go:675,
/// 6230-6257` @ v1.31.0) and the existing runtime does when it prepares a
/// start (`runtime/lifecycle.rs`, `prepare_start_request`). The started event
/// then carries only the other links, and so does every later run of the
/// chain, which inherits them from it.
fn dedup_callback_links(req: &mut StartRequest) {
    let callbacks = &req.completion_callbacks;
    req.links.retain(|link| {
        !callbacks.iter().any(|callback| {
            matches!(callback.spec, CallbackSpec::Nexus { .. }) && callback.links.contains(link)
        })
    });
}

/// Delay a client cron start's first workflow task to the schedule's first
/// time: v1.31.0 turns the schedule into `FirstWorkflowTaskBackoff` before
/// history is written (`common/util.go:550` @ v1.31.0), as the existing runtime
/// does (`runtime/lifecycle.rs`, `apply_client_cron_start_backoff`). The edge
/// sets the start's `CRON_SCHEDULE` initiator.
fn apply_client_cron(req: &mut StartRequest) -> Result<()> {
    let Some(schedule) = req
        .client_cron_schedule
        .as_deref()
        .filter(|schedule| !schedule.is_empty())
    else {
        return Ok(());
    };
    if req.workflow_start_delay.is_some() {
        return Err(anyhow!(
            "CronSchedule and WorkflowStartDelay may not be used together."
        ));
    }
    req.workflow_start_delay = Some(tokeira_runtime::cron_initial_backoff(schedule, req.now)?);
    Ok(())
}

/// Decide a start's eager execution as v1.31.0 does (`startworkflow/api.go:144-157`
/// @ v1.31.0): a start that asks for it runs eagerly unless
/// `system.enableEagerWorkflowStart` is off (on by default,
/// `dynamicconfig/constants.go` @ v1.31.0, and the existing runtime never turns
/// it off) or its first workflow task backs off, from a start delay or from a
/// client cron schedule [`apply_client_cron`] has already turned into one.
/// `allowed` is false for a start that may not run eagerly at all.
///
/// An admitted start names its caller as the worker its first task starts for:
/// v1.31.0 records the request's identity, possibly empty, on that task's
/// started event (`create_workflow_util.go` @ v1.31.0). The kernel records
/// eager admission only for a start that names one, and starts the task in the
/// start's own transition; a start that is not admitted names none.
fn admit_eager_start(req: &mut StartRequest, allowed: bool) {
    let backoff = req
        .workflow_start_delay
        .is_some_and(|delay| delay.is_positive());
    req.eager_execution_accepted &= allowed && !backoff;
    req.reserved_poller_identity = req
        .eager_execution_accepted
        .then(|| WorkerIdentity(req.request.caller_identity.clone().unwrap_or_default()));
}

/// The first workflow task an eager start's transition started, as its
/// response carries it: a normal-queue task with the run's whole history,
/// since nothing came before it (`generateResponse`, `startworkflow/api.go` @
/// v1.31.0). `None` if the kernel did not start one.
fn eager_workflow_task(
    state: &WorkflowState,
    worker_identity: WorkerIdentity,
) -> Result<Option<StartedWorkflowTask>> {
    if !state
        .pending_workflow_task
        .as_ref()
        .is_some_and(|task| task.started_event_id.is_some())
    {
        return Ok(None);
    }
    // The run's own queue and deployment, as the existing runtime stamps its
    // eager task's origin (`runtime/workflow_task.rs`, `started_workflow_task`).
    let queue = QueueKey {
        namespace_id: state.namespace_id,
        task_queue: state.task_queue.clone(),
        task_kind: TaskKind::Workflow,
        deployment: state.deployment.clone(),
        build_id: state.build_id.clone(),
    };
    started_workflow_task(state, worker_identity, &queue).map(Some)
}

/// A retried eager start's answer (`respondToRetriedRequest`,
/// `startworkflow/api.go:538-576` @ v1.31.0): the first workflow task again,
/// for a retry that is itself admitted eager, while that task is still started
/// at event 3 on its first attempt. Once it timed out or completed the retry
/// gets the run alone, and the worker polls for what follows.
///
/// v1.31.0 does not ask whether the original start ran eagerly, and neither
/// does this: a first task a worker polled is answered the same way. The
/// existing runtime also checks the original start's eager flag, because its
/// lane can hand a non-eager start's first task straight to a parked poll; the
/// fast path has no such hand-off. Like the existing runtime, it treats a task
/// past its start-to-close deadline as gone: the timeout's own transition may
/// land a moment after the deadline, and v1.31.0's timer would already have
/// fired.
fn retried_eager_task(
    state: &WorkflowState,
    req: &StartRequest,
) -> Result<Option<StartedWorkflowTask>> {
    let Some(identity) = &req.reserved_poller_identity else {
        return Ok(None);
    };
    let Some(task) = &state.pending_workflow_task else {
        return Ok(None);
    };
    let Some(started_at) = task.started_at else {
        return Ok(None);
    };
    if task.started_event_id != Some(3)
        || task.attempt != 1
        || req.now >= deadline_after(started_at, state.workflow_task_timeout)
    {
        return Ok(None);
    }
    eager_workflow_task(state, identity.clone())
}

/// The kernel's paused and failing refusals, raised when the run changed between
/// the read and the commit, answered as [`refuse_update`] answers them.
fn update_refusal(error: anyhow::Error) -> anyhow::Error {
    match error.downcast_ref::<KernelRejected>() {
        Some(KernelRejected(Reject::WorkflowPaused)) => UpdatePaused.into(),
        Some(KernelRejected(Reject::UpdateWorkflowTaskFailing)) => WorkflowNotReady {
            message: UPDATE_WORKFLOW_TASK_FAILING,
        }
        .into(),
        _ => error,
    }
}

fn is_duplicate_update(error: &anyhow::Error) -> bool {
    error
        .downcast_ref::<KernelRejected>()
        .is_some_and(|rejected| matches!(rejected.0, Reject::DuplicateUpdateId(_)))
}

fn execution_of(state: &WorkflowState) -> ExecutionRef {
    ExecutionRef {
        namespace_id: state.namespace_id,
        workflow_id: state.workflow_id.clone(),
        run_id: Some(state.run_id),
    }
}

fn resolve_conflict(
    state: &WorkflowState,
    request_id: &str,
    conflict_policy: WorkflowIdConflictPolicy,
    reuse_policy: WorkflowIdReusePolicy,
) -> Result<Option<StartWorkflowResult>> {
    // A start whose request id the run already knows is a repeat, deduped
    // before any policy applies, open or closed (startworkflow/api.go
    // handleConflict @ v1.31.0). One that authored the start event is answered
    // as the original start; one an earlier `USE_EXISTING` start attached is
    // answered with the run, not started, and writes nothing more. The
    // existing runtime reaches the same answer for an open run through its
    // request-id dedupe of the attaching transition.
    if let Some(info) = state.request_id_infos.get(request_id) {
        if info.event_type == tokeira_kernel::EVENT_TYPE_WORKFLOW_EXECUTION_STARTED {
            return Ok(Some(StartWorkflowResult::Deduped {
                run_key: state.run_key,
                run_id: state.run_id,
                execution_status: state.status,
                eager_workflow_task: None,
            }));
        }
        return Ok(Some(StartWorkflowResult::UsedExisting {
            run_key: state.run_key,
            run_id: state.run_id,
        }));
    }
    let rejected = |reason| {
        Ok(Some(StartWorkflowResult::Rejected {
            run_key: state.run_key,
            run_id: state.run_id,
            reason,
        }))
    };
    if state.status.is_open() {
        return match conflict_policy {
            WorkflowIdConflictPolicy::Fail => rejected(StartRejectReason::ConflictPolicyFail),
            WorkflowIdConflictPolicy::UseExisting => Ok(Some(StartWorkflowResult::UsedExisting {
                run_key: state.run_key,
                run_id: state.run_id,
            })),
            WorkflowIdConflictPolicy::TerminateExisting => Err(unimplemented(
                "terminating a running workflow to start a new one",
            )),
        };
    }
    match reuse_policy {
        WorkflowIdReusePolicy::AllowDuplicate | WorkflowIdReusePolicy::TerminateIfRunning => {
            Ok(None)
        }
        WorkflowIdReusePolicy::AllowDuplicateFailedOnly => {
            if matches!(
                state.status,
                ExecutionStatus::Failed
                    | ExecutionStatus::Cancelled
                    | ExecutionStatus::Terminated
                    | ExecutionStatus::TimedOut
            ) {
                Ok(None)
            } else {
                rejected(StartRejectReason::ReuseAllowFailedOnly)
            }
        }
        WorkflowIdReusePolicy::RejectDuplicate => rejected(StartRejectReason::ReuseRejectDuplicate),
    }
}

/// The existing runtime's activity-token fence, minus the shard epoch (see
/// [`EPOCH`]): the token's attempt must still be the live, started attempt.
fn check_token(c: &WorkflowRun, token: &ActivityTaskToken) -> Result<(), ActivityTaskNotFound> {
    let Some(state) = c.state().ok().flatten() else {
        return Err(not_found("run not found"));
    };
    let Some(activity) = state.activities.get(&token.activity_id) else {
        return Err(not_found("activity not found"));
    };
    // A token naming an earlier schedule or attempt of an activity that still
    // exists is the one refusal a by-ID response resolves again from, as the
    // existing runtime marks it (`activity_answers_token`, `runtime/activity.rs`).
    if activity.schedule_event_id != token.schedule_event_id {
        return Err(ActivityTaskNotFound {
            reason: "schedule event id mismatch",
            cause: ActivityTaskNotFoundCause::AttemptChanged,
        });
    }
    if activity.attempt != token.attempt {
        return Err(ActivityTaskNotFound {
            reason: "attempt mismatch",
            cause: ActivityTaskNotFoundCause::AttemptChanged,
        });
    }
    if activity.started_at.is_none() {
        return Err(not_found("activity not started"));
    }
    Ok(())
}

/// A refusal no fresh resolution can change: the run or activity is gone, the
/// attempt has not started, or a queued task is stale.
fn not_found(reason: &'static str) -> ActivityTaskNotFound {
    ActivityTaskNotFound {
        reason,
        cause: ActivityTaskNotFoundCause::Other,
    }
}

/// Whether `error` refused a by-ID response only because the attempt it
/// resolved has moved on, so resolving again can apply it to the current one.
fn attempt_changed(error: &anyhow::Error) -> bool {
    error
        .downcast_ref::<ActivityTaskNotFound>()
        .is_some_and(|refused| refused.cause == ActivityTaskNotFoundCause::AttemptChanged)
}

/// What an activity's scheduled event carries that its state does not.
#[derive(Debug, Clone)]
struct Schedule {
    input: Payloads,
    header: Option<tokeira_types::Headers>,
}

/// The activity's scheduled event, read from the run's own history: v1.31.0
/// takes input and header from it (`mutable_state_impl.go` GetActivityScheduledEvent).
fn scheduled_event(
    c: &WorkflowRun,
    state: &WorkflowState,
    activity_id: &str,
) -> Result<Schedule, WorkflowError> {
    let schedule_event_id = state
        .activities
        .get(activity_id)
        .map(|a| a.schedule_event_id)
        .ok_or_else(|| ChasmError::Internal(format!("no activity {activity_id}")))?;
    let history = c.history()?;
    history
        .into_iter()
        .find_map(|(event, _)| match event {
            HistoryEvent {
                event_id,
                kind:
                    HistoryEventKind::ActivityTaskScheduled {
                        activity_id: scheduled,
                        input,
                        header,
                        ..
                    },
                ..
            } if event_id == schedule_event_id && scheduled == activity_id => {
                Some(Schedule { input, header })
            }
            _ => None,
        })
        .ok_or_else(|| {
            WorkflowError::Chasm(ChasmError::Internal(format!(
                "no scheduled event {schedule_event_id} for activity {activity_id}"
            )))
        })
}

/// The inline successor request a workflow-task completion carries, whatever
/// continuation it is wrapped in.
fn inline_start(command: &mut Command) -> Option<&mut CompletionWorkflowTaskStart> {
    match command {
        Command::WorkflowTaskCompleted(request)
        | Command::WorkflowTaskCompletedWithRetry { request, .. }
        | Command::WorkflowTaskCompletedWithCron { request, .. } => {
            request.inline_workflow_task.as_mut()
        }
        _ => None,
    }
}

/// The workflow task a completion started inline, as the existing runtime's
/// `complete_workflow_task_with_result` (`runtime/workflow_task.rs`) returns
/// it: only a task the completion itself started, never the one it completed.
///
/// It counts as a sticky match, so the edge sends history from the previous
/// started event on: v1.31.0 marks every inline task sticky ("sticky is always
/// enabled when worker request for new workflow task from
/// RespondWorkflowTaskCompleted") and builds its history window from that
/// (`respondworkflowtaskcompleted/api.go:752-760,817-821` @ v1.31.0). The
/// worker's cache already holds the earlier events, since it just completed the
/// task before.
fn inline_workflow_task(
    state: &WorkflowState,
    completed: LogicalTaskSeq,
    worker_identity: WorkerIdentity,
) -> Result<Option<StartedWorkflowTask>> {
    let Some(pending) = &state.pending_workflow_task else {
        return Ok(None);
    };
    if pending.logical_seq == completed || pending.started_event_id.is_none() {
        return Ok(None);
    }
    // The queue the task belongs to, on the deployment the completion left the
    // run on, as the existing runtime stamps its inline task's origin.
    let effective = state.effective_deployment();
    let queue = QueueKey {
        namespace_id: state.namespace_id,
        task_queue: state.task_queue.clone(),
        task_kind: TaskKind::Workflow,
        deployment: effective
            .map(|version| DeploymentId(version.deployment_name.clone()))
            .or_else(|| state.deployment.clone()),
        build_id: effective
            .map(|version| BuildId(version.build_id.clone()))
            .or_else(|| state.build_id.clone()),
    };
    let mut started = started_workflow_task(state, worker_identity, &queue)?;
    started.is_sticky_match = true;
    Ok(Some(started))
}

/// The run's sticky affinity, when it has one: a worker's sticky queue its next
/// task goes to (`IsStickyTaskQueueSet` @ v1.31.0, an empty name being none).
fn sticky_of(state: &WorkflowState) -> Option<&StickyAffinity> {
    state
        .sticky
        .as_ref()
        .filter(|sticky| !sticky.sticky_queue.0.is_empty())
}

/// The runtime's `started_workflow_task` (`runtime/workflow_task.rs`).
///
/// A task is a sticky match when the run is still sticky once it has started:
/// v1.31.0 answers `StickyExecutionEnabled` from the run after the start, and
/// sends a sticky task only the history after the previous started event
/// (`recordworkflowtaskstarted/api.go:272-278,418` @ v1.31.0). A start from any
/// queue but the sticky one clears the stickiness in the kernel, so a task the
/// normal queue delivers always carries the whole history. An inline task is
/// a sticky match whatever the run holds ([`inline_workflow_task`]).
fn started_workflow_task(
    state: &WorkflowState,
    worker_identity: WorkerIdentity,
    queue: &QueueKey,
) -> Result<StartedWorkflowTask> {
    let pending = state
        .pending_workflow_task
        .clone()
        .ok_or_else(|| anyhow!("no workflow task after its start"))?;
    let started_event_id = pending
        .started_event_id
        .ok_or_else(|| anyhow!("started workflow task has no started event"))?;
    let started_at = pending
        .started_at
        .ok_or_else(|| anyhow!("started workflow task has no start time"))?;
    Ok(StartedWorkflowTask {
        scheduled_task_queue: state.current_workflow_task_queue().clone(),
        advice: pending.advice.clone(),
        run_key: state.run_key,
        run_id: state.run_id,
        workflow_id: state.workflow_id.clone(),
        task_queue: state.task_queue.clone(),
        previous_started_event_id: state.previous_started_event_id,
        last_event_id_at_start: state.last_event_id,
        is_sticky_match: sticky_of(state).is_some(),
        scheduled_time: pending.scheduled_at,
        started_time: started_at,
        workflow_task_timeout: state.workflow_task_timeout,
        worker_identity,
        target_worker_deployment_version_changed: pending.target_worker_deployment_version_changed,
        token: WorkflowTaskToken {
            run_key: state.run_key,
            logical_seq: pending.logical_seq,
            started_event_id,
            attempt: pending.attempt,
            shard_epoch: EPOCH,
        },
        origin: WorkerTaskOrigin::from_queue_key(
            queue,
            state.task_queue.clone(),
            WorkerTaskClass::Workflow,
        ),
    })
}

/// The runtime's `activity_start_response` (`runtime/activity.rs`) for a fresh
/// start (never a replayed duplicate).
fn started_activity_task(
    state: &WorkflowState,
    activity_id: &str,
    schedule: &Schedule,
    queue: &QueueKey,
) -> Result<StartedActivityTask> {
    let activity = state
        .activities
        .get(activity_id)
        .ok_or_else(|| anyhow!("no activity {activity_id} after its start"))?;
    Ok(StartedActivityTask {
        replayed: false,
        priority: merge_priority(state.priority.as_ref(), activity.priority.as_ref()),
        run_key: state.run_key,
        run_id: state.run_id,
        activity_id: activity.activity_id.clone(),
        activity_type: activity.activity_type.clone(),
        task_queue: queue.task_queue.clone(),
        token: ActivityTaskToken {
            run_key: state.run_key,
            activity_id: activity.activity_id.clone(),
            schedule_event_id: activity.schedule_event_id,
            attempt: activity.attempt,
            shard_epoch: EPOCH,
        },
        input: schedule.input.clone(),
        attempt: activity.attempt,
        workflow_id: state.workflow_id.0.clone(),
        workflow_type: state.workflow_type.0.clone(),
        header: schedule.header.clone(),
        retry_policy: activity.retry_policy.clone(),
        heartbeat_details: activity.heartbeat_details.clone(),
        scheduled_time: activity.scheduled_at,
        current_attempt_scheduled_time: activity.current_attempt_scheduled_at,
        started_time: activity
            .started_at
            .ok_or_else(|| anyhow!("started activity has no start time"))?,
        schedule_to_close_timeout: activity.schedule_to_close_timeout,
        start_to_close_timeout: activity.start_to_close_timeout,
        heartbeat_timeout: activity.heartbeat_timeout,
        origin: WorkerTaskOrigin::from_queue_key(
            queue,
            queue.task_queue.clone(),
            WorkerTaskClass::Activity,
        ),
    })
}
#[cfg(test)]
mod scaling_tests {
    use super::*;

    fn queue_id() -> QueueId {
        (NamespaceId::new(), "scaling".to_owned(), TaskKind::Workflow)
    }

    fn entry(n: u64) -> Entry {
        Entry::Workflow {
            key: ExecutionKey::new("namespace", format!("workflow-{n}"), "run"),
            logical_seq: n,
        }
    }

    fn far() -> tokio::time::Instant {
        tokio::time::Instant::now() + Duration::from_secs(60)
    }

    /// Run `poll` on a task of its own, as the edge runs each poll.
    async fn on_task<T: Send + 'static>(poll: impl Future<Output = T> + Send + 'static) -> T {
        tokio::spawn(poll).await.expect("poll task failed")
    }

    async fn polls_waiting(matching: &Matching, id: &QueueId, polls: usize) {
        while matching.queue(id).waiting.load(Ordering::Relaxed) < polls {
            tokio::task::yield_now().await;
        }
    }

    // A poll that waited a second or more is told to drop a poller.
    #[tokio::test(start_paused = true)]
    async fn a_poll_that_waited_a_second_drops_a_poller() {
        let matching = Arc::new(Matching::default());
        let id = queue_id();
        let poll_started = tokio::time::Instant::now();
        tokio::time::advance(SCALING_WAIT_TIME).await;
        matching.push(&id, entry(1));
        let (m, i) = (Arc::clone(&matching), id.clone());
        let decision = on_task(async move {
            m.pop(&i, far(), false, false).await;
            m.scaling_decision(&i, poll_started, 1)
        })
        .await;
        assert_eq!(decision, Some(-1));
    }

    // v1.31.0 hands a task to a poll already waiting, and such a task is never
    // backlog; with balanced rates, the poll gets no decision.
    #[tokio::test(start_paused = true)]
    async fn a_task_handed_to_a_waiting_poll_is_not_backlog() {
        let matching = Arc::new(Matching::default());
        let id = queue_id();
        let poll_started = tokio::time::Instant::now();
        let (m, i) = (Arc::clone(&matching), id.clone());
        let poll = tokio::spawn(async move {
            let popped = m.pop(&i, far(), false, false).await;
            let starting = match popped {
                Some(Popped::Task(_, starting)) => starting.is_some(),
                other => panic!("expected a task, got {other:?}"),
            };
            (starting, m.scaling_decision(&i, poll_started, 1))
        });
        polls_waiting(&matching, &id, 1).await;
        tokio::time::advance(Duration::from_millis(10)).await;
        matching.push(&id, entry(1));
        assert_eq!(matching.backlog(&id).count, 0);
        let (starting, decision) = poll.await.expect("poll task failed");
        assert!(!starting);
        assert_eq!(decision, None);
    }

    // A task no poll was waiting for is backlog until its start ends, so the
    // match that takes it still sees it, as v1.31.0's does.
    #[tokio::test(start_paused = true)]
    async fn a_backlog_task_counts_until_its_start_ends() {
        let matching = Arc::new(Matching::default());
        let id = queue_id();
        matching.push(&id, entry(1));
        tokio::time::advance(SCALING_BACKLOG_AGE + Duration::from_millis(50)).await;
        let (m, i) = (Arc::clone(&matching), id.clone());
        let (while_starting, after, decision) = on_task(async move {
            let starting = match m.pop(&i, far(), false, false).await {
                Some(Popped::Task(_, starting)) => starting,
                other => panic!("expected a task, got {other:?}"),
            };
            assert!(starting.is_some());
            let while_starting = m.backlog(&i);
            drop(starting);
            let after = m.backlog(&i).count;
            let decision = m.scaling_decision(&i, tokio::time::Instant::now(), 1);
            (while_starting, after, decision)
        })
        .await;
        assert_eq!(while_starting.count, 1);
        assert!(while_starting.oldest_age > SCALING_BACKLOG_AGE);
        assert_eq!(after, 0);
        assert_eq!(decision, Some(1));
    }

    // Tasks added more than 1.2 times as fast as they are dispatched add a
    // poller, however young the backlog.
    #[tokio::test(start_paused = true)]
    async fn tasks_added_faster_than_dispatched_add_a_poller() {
        let matching = Arc::new(Matching::default());
        let id = queue_id();
        for n in 0..3 {
            matching.push(&id, entry(n));
        }
        tokio::time::advance(Duration::from_millis(10)).await;
        let (m, i) = (Arc::clone(&matching), id.clone());
        let decision = on_task(async move {
            m.pop(&i, far(), false, false).await;
            m.scaling_decision(&i, tokio::time::Instant::now(), 1)
        })
        .await;
        assert_eq!(decision, Some(1));
    }

    // The limiter grants ten decisions a second at one poller, a decision
    // costs less as pollers rise, and a long wait is never limited.
    #[tokio::test(start_paused = true)]
    async fn the_limiter_spaces_decisions_by_pollers() {
        let matching = Arc::new(Matching::default());
        let id = queue_id();
        for n in 0..24 {
            matching.push(&id, entry(n));
        }
        tokio::time::advance(SCALING_BACKLOG_AGE * 2).await;
        let (m, i) = (Arc::clone(&matching), id.clone());
        let decisions = on_task(async move {
            let decide = async |pollers: usize, poll_started: tokio::time::Instant| {
                m.pop(&i, far(), false, false).await;
                m.scaling_decision(&i, poll_started, pollers)
            };
            let now = tokio::time::Instant::now;
            let mut decisions = Vec::new();
            for _ in 0..11 {
                decisions.push(decide(1, now()).await);
            }
            decisions.push(decide(1, now() - SCALING_WAIT_TIME).await);
            // 155 ms refills 1.55 decisions at one poller: one, then none;
            // the rest pays for five at ten pollers.
            tokio::time::advance(Duration::from_millis(155)).await;
            decisions.push(decide(1, now()).await);
            decisions.push(decide(1, now()).await);
            for _ in 0..6 {
                decisions.push(decide(10, now()).await);
            }
            decisions
        })
        .await;
        let mut expected = vec![Some(1); 10];
        expected.extend([None, Some(-1), Some(1), None]);
        expected.extend([Some(1); 5]);
        expected.push(None);
        assert_eq!(decisions, expected);
    }

    // v1.31.0 times each try afresh, so the wait a poll spent before taking a
    // stale task does not count.
    #[tokio::test(start_paused = true)]
    async fn a_stale_task_restarts_the_wait() {
        let matching = Arc::new(Matching::default());
        let id = queue_id();
        let poll_started = tokio::time::Instant::now();
        tokio::time::advance(Duration::from_millis(900)).await;
        matching.push(&id, entry(1));
        matching.push(&id, entry(2));
        let (m, i) = (Arc::clone(&matching), id.clone());
        let decision = on_task(async move {
            m.pop(&i, far(), false, false).await;
            tokio::time::advance(Duration::from_millis(200)).await;
            m.pop(&i, far(), false, true).await;
            m.scaling_decision(&i, poll_started, 1)
        })
        .await;
        assert_eq!(decision, None);
    }

    // A poll that leaves before taking the task it was woken for leaves it
    // unmatched, so it is backlog, as v1.31.0 would have written it.
    #[tokio::test(start_paused = true)]
    async fn a_poll_that_leaves_puts_its_task_in_the_backlog() {
        let matching = Arc::new(Matching::default());
        let id = queue_id();
        let (m, i) = (Arc::clone(&matching), id.clone());
        let poll = tokio::spawn(async move {
            m.pop(&i, far(), false, false).await;
        });
        polls_waiting(&matching, &id, 1).await;
        matching.push(&id, entry(1));
        assert_eq!(matching.backlog(&id).count, 0);
        poll.abort();
        assert!(poll.await.is_err_and(|error| error.is_cancelled()));
        assert_eq!(matching.backlog(&id).count, 1);
    }

    // A task put back after a failed start is backlog, even one that was
    // handed to a waiting poll, and keeps its age.
    #[tokio::test(start_paused = true)]
    async fn a_failed_start_puts_the_task_back_as_backlog() {
        let matching = Arc::new(Matching::default());
        let id = queue_id();
        let (m, i) = (Arc::clone(&matching), id.clone());
        let poll = tokio::spawn(async move {
            let queued = match m.pop(&i, far(), false, false).await {
                Some(Popped::Task(queued, None)) => queued,
                other => panic!("expected a task handed over, got {other:?}"),
            };
            tokio::time::advance(Duration::from_millis(300)).await;
            m.unpop(&i, queued);
        });
        polls_waiting(&matching, &id, 1).await;
        matching.push(&id, entry(1));
        poll.await.expect("poll task failed");
        let backlog = matching.backlog(&id);
        assert_eq!(backlog.count, 1);
        assert_eq!(backlog.oldest_age, Duration::from_millis(300));
    }

    // A match is decided only for the task that ran its poll, and only for its
    // queue.
    #[tokio::test(start_paused = true)]
    async fn a_match_is_decided_only_for_its_own_poll() {
        let matching = Arc::new(Matching::default());
        let (id, other) = (queue_id(), queue_id());
        let started = tokio::time::Instant::now() - SCALING_WAIT_TIME;
        matching.push(&id, entry(1));
        matching.push(&id, entry(2));
        let (m, i) = (Arc::clone(&matching), id.clone());
        on_task(async move { m.pop(&i, far(), false, false).await }).await;
        let (m, i) = (Arc::clone(&matching), id.clone());
        assert_eq!(
            on_task(async move { m.scaling_decision(&i, started, 1) }).await,
            None
        );
        let (m, i) = (Arc::clone(&matching), id.clone());
        let decision = on_task(async move {
            m.pop(&i, far(), false, false).await;
            m.scaling_decision(&other, started, 1)
        })
        .await;
        assert_eq!(decision, None);
    }
}
