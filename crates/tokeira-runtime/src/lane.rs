//! Command execution lanes.
//!
//! A lane is the serialization boundary for all state mutations on a run.
//! Every command — signal, timer fire, activity resolution, WFT completion —
//! enters its run's queue on the run's lane, and the lane applies each run's
//! commands one at a time in the order it accepted them: a run has at most
//! one activation in flight, and that activation takes the run's commands
//! from the front of its queue. That is the per-execution exclusion v1.32.0
//! keeps with a weight-one lock on each workflow context (`ContextImpl.Lock`,
//! `service/history/workflow/context.go @ v1.32.0`), so no other per-run
//! locking is needed. The start of a workflow task is the one command that a
//! lane may leave out: if its poll has gone away before the commit begins, the
//! lane goes on with the run's next command.
//!
//! Different runs on one lane are not serialised. Their activations run
//! concurrently, each holding one of the node's activation slots, which every
//! lane on the node shares (`node_activation_bound`). Serialising them would
//! add no guarantee: run-key routing already spreads one shard's runs across
//! lanes, and a commit touches only its own run's rows.
//!
//! Admission is bounded and never waits. A lane holds at most 1024
//! accepted-but-unstarted commands, and a run at most half of that. Past either
//! bound a submit is refused at once with v1.32.0's matching overload shape
//! (`service/history/consts/const.go`, `common/cache/lru.go @ v1.32.0`).
//! Internal submitters treat a refusal as transient and retry from their
//! durable source.
//!
//! A lane never sends to its own input: nothing in the lane submits to the
//! lane, so a full lane can always drain. A lane's dispatcher starts an
//! activation for the first ready run whenever a slot is free, and an
//! activation takes only its own run's commands. The lane's queues and cache
//! share one mutex that is never held across an await; each access says why it
//! is race-free.
//!
//! A close and its successor are applied separately by the pure kernel, then
//! committed together. A recognized size refusal instead atomically reserves a
//! durable successor for owned recovery. The successor
//! inherits the predecessor's execution chain metadata (`first_execution_run_id`,
//! `first_run_started_at`) so the server can enforce execution-level timeouts
//! across the entire chain, not just the current run.

use tokeira_kernel::deadline_after;

use std::{
    collections::{HashMap, HashSet, VecDeque},
    sync::{Arc, Mutex, RwLock},
};

use anyhow::{Result, anyhow};
use async_trait::async_trait;
use smallvec::SmallVec;
use tokeira_clock::{Clock, system_clock};
use tokeira_kernel::{
    ActivityOp, Command, CurrentRunSeen, DispatchOp, HistoryEvent, HistoryEventKind, Kernel,
    LoadedRun, StartRequest, WorkflowState,
};
use tokeira_observability::{
    ChannelTraceContext, ErrorBiasedSamplingReason, NotShardOwnerOperationLabel, RetryOutcomeLabel,
    mark_error_biased_sample,
};
use tokeira_storage::{
    CommitResult, ConflictsExhausted, PairCommitResult, RequestRecord, RunRepository,
    metrics as storage_metrics,
};
use tokeira_types::{NamespaceId, RunId, RunKey, ShardId, WorkflowId, execution_home_bundle};
use tokio::sync::{OwnedSemaphorePermit, Semaphore, mpsc, oneshot};
use tracing::Instrument;
use tracing_opentelemetry::OpenTelemetrySpanExt;

mod activation_waits;
mod run_queues;

pub use activation_waits::ActivationWaits;
#[cfg(test)]
pub(crate) use activation_waits::WaitingRun;
pub(crate) use run_queues::LaneRefusal;
use run_queues::{LANE_BUDGET, RunQueues};

use crate::{
    UpdateRegistry, UpdateResolution,
    broker::ReservedPoller,
    buffered_queries::QueryAnswers,
    close_attempts::CloseAttempts,
    metrics as runtime_metrics,
    outbound::{announced::added_by, driver::Work as OutboundWork},
    runtime::SignalWithStartResult,
    shard::ShardOwner,
    successor::{SuccessorPlan, build_successor_start},
};

/// Configuration knobs for a single lane executor.
///
/// See [`spawn_lane`] and the
/// [runtime architecture](../../../docs/crates/runtime.md)
/// for how these values influence command processing.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LaneConfig {
    /// Maximum optimistic-concurrency-control retries
    /// before surfacing a conflict error to the caller.
    pub max_occ_retries: u32,
    /// Maximum commands drained from the channel for the
    /// same run in a single activation before yielding.
    pub max_drain_per_activation: u32,
    /// Whether durable placement-controller takeover fencing is enabled.
    ///
    /// No-controller single-node deployments can pass `ShardEpoch::ZERO` to
    /// storage after local ownership validation. Controller-managed deployments
    /// must pass the real local epoch so storage keeps its durable lease read.
    pub controller_managed_placement: bool,
    /// Maximum loaded runs retained by a lane between activations.
    pub cache_max_entries: usize,
    /// Maximum idle age for a cached run before the lane reloads it.
    pub cache_idle_timeout: std::time::Duration,
}

impl Default for LaneConfig {
    fn default() -> Self {
        Self {
            max_occ_retries: 5,
            max_drain_per_activation: 16,
            controller_managed_placement: false,
            cache_max_entries: 4096,
            cache_idle_timeout: std::time::Duration::from_secs(60),
        }
    }
}

/// Publishes dispatch operations produced by a committed
/// transition (workflow tasks, activity tasks, etc.).
///
/// The lane retains write admission through [`publish`](DispatchPublisher::publish).
/// Implementations must keep the batch cheap and spawn any follow-up submission:
/// awaiting a command on the same lane would deadlock.
#[async_trait]
pub trait DispatchPublisher: Send + Sync {
    /// Publish a committed run's dispatch batch under its execution home.
    ///
    /// The caller derives `execution_home` from the committed state while holding
    /// write admission. Every originator in `ops` belongs to this run; tracker
    /// installation must not reload state or fall back to the run-key hash.
    async fn publish(
        &self,
        run_key: RunKey,
        execution_home: ShardId,
        ops: &[DispatchOp],
    ) -> Result<()>;

    /// Publish the dispatch batch of a transition the caller has just
    /// committed, routing from `committed` — the transition's applied state —
    /// instead of reading the run back from storage.
    ///
    /// Only the lane that committed the transition may call this, still holding
    /// the commit's write admission and before it takes its next command. Every
    /// write that can change what routing reads (versioning, deployment and
    /// workflow-task fields) is a lane-ordered kernel transition. The commits
    /// that bypass the lane (activity heartbeat, start, retry, rule pause) touch
    /// only activity entries. An exclusive publication (reset, successor) waits
    /// for the admission. So while the lane waits on this publish, `committed`
    /// is the run's routing state. The default reads storage as
    /// [`publish`](Self::publish) does.
    async fn publish_committed(
        &self,
        committed: &WorkflowState,
        execution_home: ShardId,
        ops: &[DispatchOp],
    ) -> Result<()> {
        self.publish(committed.run_key, execution_home, ops).await
    }

    /// Name the work for other workflows that a commit of the run has just added, so
    /// that the outbound driver tries it without waiting for its round.
    ///
    /// Call it only after the commit. It is a hint: the work is in the store, and a
    /// publisher that drops the hint delays the work until the round comes by. The
    /// default does so.
    fn announce_outbound(
        &self,
        _run_key: RunKey,
        _execution_home: ShardId,
        _work: Vec<OutboundWork>,
    ) {
    }

    /// Settle the queries that wait for a workflow task of the run, now that
    /// `committed` is its state. `answers` are the worker's, if the commit ended the
    /// task that carried the queries.
    ///
    /// The lane calls this before it answers the command, so nothing here may wait:
    /// whatever needs a read is left to a task of its own. A publisher that takes no
    /// queries has none to settle.
    fn settle_queries(&self, _committed: &WorkflowState, _answers: Option<&QueryAnswers>) {}

    /// Resolve the caller's namespace for metrics after commit. A publisher
    /// without a namespace registry cannot supply an accurate label.
    async fn metric_namespace(&self, _namespace_id: NamespaceId) -> Option<String> {
        None
    }

    /// Submit a command to a specific run, used by
    /// orchestration follow-up paths such as child
    /// resolution delivery.
    async fn submit_to_run(&self, run_key: RunKey, command: Command) -> Result<CommitResult>;

    /// Reserve a poll for a start's first workflow task, waiting where
    /// publication would send that task, with what the start then records.
    /// `state` is the run as the start commits it. The reserved poll takes no
    /// other work until the lane hands it the task or returns it.
    ///
    /// The start holds its lane meanwhile, so this reads no storage. A node that
    /// doesn't hold the queue's routing reserves none, and publication routes the
    /// task. The default reserves none.
    async fn reserve_start_poller(
        &self,
        _state: &WorkflowState,
    ) -> Option<(ReservedPoller, tokeira_kernel::ReservedStartTarget)> {
        None
    }

    /// Return a poll reserved for a start that didn't commit its first
    /// workflow task, so the poll carries on. The default drops it, and the
    /// poll ends empty.
    async fn return_start_poller(&self, reserved: ReservedPoller) {
        drop(reserved);
    }
}

/// A handle to one lane: it admits commands into the lane's per-run queues.
///
/// Insight: lanes are *execution locality* devices. They reduce lock pressure
/// and make it obvious which piece of code serializes commands for a run, but
/// they do not define correctness. If a run moves between lanes later, the run's
/// durable state remains the source of truth.
///
/// Every submit takes a [`SubmitReservation`] first, which never waits: a lane
/// at its bounds refuses at once with [`WorkflowBusy`](crate::WorkflowBusy) or
/// [`LaneOverloaded`](crate::LaneOverloaded), and the caller backs off.
#[derive(Clone, Debug)]
pub struct LaneHandle {
    /// Timeout submitters share this source with request-side successor allocation.
    pub(crate) identities: Arc<dyn tokeira_types::IdentitySource>,
    lane_id: usize,
    /// Retry budget shared by command execution and outbound metadata updates.
    pub(crate) max_occ_retries: u32,
    shared: Arc<LaneShared>,
    /// Learns from the runs that a lookup of an identity reads, as from the lane's own
    /// reads: the lane may take such an image from its cache.
    update_registry: UpdateRegistry,
    /// Wakes the dispatcher when a run becomes ready. Only handles and
    /// reservations hold a sender, so the dispatcher learns that the lane is
    /// closing when the last one is gone.
    wake: mpsc::Sender<()>,
    #[cfg(test)]
    pub(crate) identity_requests: Arc<std::sync::atomic::AtomicUsize>,
}

/// Original destination acquisition plus committed source authority. A delayed
/// outcome cannot borrow a replacement acquisition, even at the same lease epoch.
#[derive(Clone, Debug)]
pub(crate) struct OutboundSubmission {
    /// Derived at the receiver from the committed external initiation. A
    /// sending peer cannot assert or suppress the parent restriction.
    pub(crate) required_parent: Option<(tokeira_types::WorkflowId, RunId)>,
    pub(crate) attempt: crate::outbound::driver::Attempt,
    pub(crate) source_fence: tokeira_storage::WriteFence,
    pub(crate) authority: tokeira_storage::DeliveryGuard,
}

/// A decision made from one run image must be recomputed if that image changes.
/// The original acquisition also fences time spent waiting in the lane queue.
#[derive(Clone, Debug)]
pub(crate) struct ObservedSubmission {
    /// Lease and local acquisition captured before evaluating the decision.
    pub(crate) attempt: crate::outbound::driver::Attempt,
    /// Expected version of the run image used by the decision.
    pub(crate) sequence: tokeira_types::TransitionSeq,
    /// Prevent replacement of a deleted run key with another execution identity.
    pub(crate) run_id: tokeira_types::RunId,
}

#[derive(Debug)]
struct OutboundMetadataRequest {
    transition: Box<tokeira_kernel::Transition>,
    attempt: crate::outbound::driver::Attempt,
    reply: oneshot::Sender<Result<CommitResult>>,
}

/// Why an existing run may answer a system delivery that commits nothing new.
#[derive(Clone, Debug)]
pub(crate) enum SystemProof {
    /// The operation's request record names the run. `proposed` is the run that
    /// this delivery would itself start.
    Recorded {
        record: Box<RequestRecord>,
        proposed: RunKey,
    },
    /// The store refused this delivery's create in favour of `winner`. The run
    /// answers if its own request IDs hold `request_id`, whatever its status.
    LostCreate {
        winner: RunKey,
        request_id: tokeira_types::RequestId,
    },
}

impl SystemProof {
    fn run_key(&self) -> RunKey {
        match self {
            Self::Recorded { record, .. } => record.run_key,
            Self::LostCreate { winner, .. } => *winner,
        }
    }
}

#[derive(Debug)]
struct SystemObservation {
    proof: SystemProof,
    submission: OutboundSubmission,
    reply: oneshot::Sender<Result<Option<SignalWithStartResult>>>,
}

/// One unit of work in a run's queue. Outbound metadata commits share the
/// run's queue so they apply in arrival order with the run's commands.
enum LaneItem {
    Command(LaneMessage),
    OutboundMetadata(OutboundMetadataRequest),
    SystemObservation(Box<SystemObservation>),
}

impl std::fmt::Debug for LaneItem {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Command(message) => formatter
                .debug_struct("Command")
                .field("run_key", &message.run_key)
                .field("command", &command_type_name(&message.command))
                .finish_non_exhaustive(),
            Self::SystemObservation(request) => formatter
                .debug_tuple("SystemObservation")
                .field(&request.proof.run_key())
                .finish(),
            Self::OutboundMetadata(request) => formatter
                .debug_tuple("OutboundMetadata")
                .field(request)
                .finish(),
        }
    }
}

/// State shared by a lane's handles, its dispatcher and its activations.
///
/// One mutex covers the queues and the cache, so an identity lookup's install
/// rule (no entry, no activation in flight, nothing changed since its read) is
/// one atomic check and no lock order exists. The lock is never held across an
/// await.
struct LaneShared {
    state: Mutex<LaneState>,
    schedule_watchers: crate::schedule::ScheduleWatchers,
    shard_owner: Arc<RwLock<ShardOwner>>,
    /// Where this lane records how long its runs waited for a slot, shared by
    /// every lane whose activations use the same slots.
    activation_waits: Arc<ActivationWaits>,
}

struct LaneState {
    queues: RunQueues<LaneItem>,
    cache: LaneCache,
    /// Set when the dispatcher has gone, so a late submit drops its command and
    /// its caller sees the lane closed instead of waiting forever.
    closed: bool,
}

impl std::fmt::Debug for LaneShared {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.debug_struct("LaneShared").finish_non_exhaustive()
    }
}

impl LaneShared {
    /// A lane's state, with its waiting runs counted in `activation_waits` for
    /// as long as the state lives.
    fn new(
        config: &LaneConfig,
        shard_owner: Arc<RwLock<ShardOwner>>,
        schedule_watchers: crate::schedule::ScheduleWatchers,
        activation_waits: Arc<ActivationWaits>,
    ) -> Arc<Self> {
        let shared = Arc::new(Self {
            schedule_watchers,
            state: Mutex::new(LaneState {
                queues: RunQueues::new(LANE_BUDGET),
                cache: LaneCache::new(config),
                closed: false,
            }),
            shard_owner,
            activation_waits,
        });
        shared.activation_waits.watch(&shared);
        shared
    }

    /// Hand the first ready run to an activation that has its slot, and record
    /// how long the run waited for it. Answers the run, and the lane's queued
    /// commands and activations in flight.
    fn start_next(&self) -> Option<(RunKey, usize, usize)> {
        let mut state = self.lock();
        let (run_key, ready_since) = state.queues.pop_ready()?;
        // Under the lock, so that start admission, which looks at the ready
        // order before it drains what was recorded, never misses this run.
        self.activation_waits.record(ready_since.elapsed());
        Some((run_key, state.queues.queued(), state.queues.active()))
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, LaneState> {
        self.state.lock().expect("lane state lock poisoned")
    }

    fn owner_generation(&self) -> u64 {
        self.shard_owner
            .read()
            .expect("shard owner lock poisoned")
            .cache_generation()
    }

    fn take_next(&self, run_key: RunKey) -> Option<LaneItem> {
        self.lock().queues.take_next(run_key)
    }
}

/// A claim on one place in a lane's budget and in its run's share, taken
/// before the caller builds its command so that a refusal costs nothing.
///
/// Spending it with a command moves the claim onto the queued command, which
/// gives it back when the command starts. Dropping it unspent, on any early
/// return, gives it back at once.
#[derive(Debug)]
pub struct SubmitReservation {
    shared: Arc<LaneShared>,
    wake: mpsc::Sender<()>,
    lane_id: usize,
    run_key: RunKey,
    spent: bool,
}

impl SubmitReservation {
    /// The run this reservation admits a command for.
    pub fn run_key(&self) -> RunKey {
        self.run_key
    }

    fn enqueue(mut self, item: LaneItem) {
        self.spent = true;
        let mut state = self.shared.lock();
        if state.closed {
            state.queues.release(self.run_key);
            drop(state);
            // Dropping the item drops its reply sender: the caller sees the
            // lane closed, as a send to a closed channel would have shown.
            drop(item);
            return;
        }
        let became_ready = state
            .queues
            .enqueue(self.run_key, item, tokio::time::Instant::now());
        drop(state);
        if became_ready {
            // Capacity one is enough: a pending wake already makes the
            // dispatcher look at the ready order, which holds this run.
            let _ = self.wake.try_send(());
        }
    }

    /// Spend the reservation on `command` and wait for its commit result.
    pub(crate) async fn submit(
        self,
        command: Command,
        reserve_poller: bool,
    ) -> Result<CommitResult> {
        self.submit_checked(command, reserve_poller, None, None)
            .await
    }

    /// Keep the incumbent's lane ownership through both runs' post-commit effects.
    /// The second result carries the exact new image, or none for a refused pair
    /// or the explicitly selected size fallback.
    pub(crate) async fn submit_replacement(
        self,
        command: Command,
        replacement: Command,
        reserve_poller: bool,
        outbound: Option<OutboundSubmission>,
    ) -> Result<(CommitResult, Option<Box<tokeira_kernel::WorkflowState>>)> {
        let (reply_tx, reply_rx) = oneshot::channel();
        let (replacement_tx, replacement_rx) = oneshot::channel();
        let mut message = LaneMessage::new(self.lane_id, self.run_key, command, reply_tx);
        message.reserve_poller = reserve_poller;
        message.replacement = Some(Box::new(replacement));
        message.replacement_reply = Some(replacement_tx);
        message.outbound = outbound;
        self.enqueue(LaneItem::Command(message));
        let result = reply_rx.await??;
        Ok((result, replacement_rx.await?))
    }

    /// Keep run-dependent checks inside the retry loop under ordinary lane admission.
    pub(crate) async fn submit_checked(
        self,
        command: Command,
        reserve_poller: bool,
        check: Option<WorkflowCheck>,
        outbound: Option<OutboundSubmission>,
    ) -> Result<CommitResult> {
        let (reply_tx, reply_rx) = oneshot::channel();
        let mut message = LaneMessage::new(self.lane_id, self.run_key, command, reply_tx);
        message.reserve_poller = reserve_poller;
        if let Some(WorkflowCheck::Delete(deletion)) = &check {
            // The tracked deletion submits from a different task than the RPC.
            message.trace_context.clone_from(&deletion.origin);
        }
        message.workflow_check = check;
        message.outbound = outbound;
        self.enqueue(LaneItem::Command(message));
        reply_rx.await?
    }
}

impl Drop for SubmitReservation {
    fn drop(&mut self) {
        if !self.spent {
            self.shared.lock().queues.release(self.run_key);
        }
    }
}

impl LaneHandle {
    /// Claim room for one command for `run_key`, or refuse without waiting.
    pub(crate) fn reserve(&self, run_key: RunKey) -> Result<SubmitReservation, LaneRefusal> {
        let reserved = self.shared.lock().queues.try_reserve(run_key);
        if let Err(refusal) = reserved {
            runtime_metrics::record_lane_refusal(self.lane_id, refusal.metric_kind());
            return Err(refusal);
        }
        Ok(SubmitReservation {
            shared: self.shared.clone(),
            wake: self.wake.clone(),
            lane_id: self.lane_id,
            run_key,
            spent: false,
        })
    }

    async fn send(
        &self,
        message: LaneMessage,
        reply: oneshot::Receiver<Result<CommitResult>>,
    ) -> Result<CommitResult> {
        self.reserve(message.run_key)?
            .enqueue(LaneItem::Command(message));
        reply.await?
    }

    /// Enqueue a prepared message, or refuse it, without waiting.
    #[cfg(test)]
    fn try_enqueue(&self, message: LaneMessage) -> Result<(), LaneRefusal> {
        self.reserve(message.run_key)?
            .enqueue(LaneItem::Command(message));
        Ok(())
    }

    /// Serialize a source outcome or destination effect with its captured fence.
    pub(crate) async fn submit_outbound(
        &self,
        run_key: RunKey,
        command: Command,
        submission: OutboundSubmission,
        replacement: Option<Box<Command>>,
    ) -> Result<CommitResult> {
        let (reply, received) = oneshot::channel();
        let mut message = LaneMessage::new(self.lane_id, run_key, command, reply);
        message.outbound = Some(submission);
        message.replacement = replacement;
        self.send(message, received).await
    }

    /// Apply a state-dependent decision only to its original run image.
    pub(crate) async fn submit_observed(
        &self,
        run_key: RunKey,
        command: Command,
        observed: ObservedSubmission,
    ) -> Result<CommitResult> {
        let (reply, received) = oneshot::channel();
        let mut message = LaneMessage::new(self.lane_id, run_key, command, reply);
        message.observed = Some(observed);
        self.send(message, received).await
    }

    /// Revalidate a scanner timeout against each state used by its fenced commit.
    /// The observation is volatile; worker resolution commands keep their shape.
    pub(crate) async fn submit_activity_timeout(
        &self,
        run_key: RunKey,
        request: tokeira_kernel::ActivityResolvedRequest,
        check: crate::activity_timeout::ActivityTimeoutCheck,
    ) -> Result<CommitResult> {
        let (reply, received) = oneshot::channel();
        let mut message = LaneMessage::new(
            self.lane_id,
            run_key,
            Command::ActivityResolved(request),
            reply,
        );
        message.activity_check = Some(ActivityCheck::Timeout(check));
        self.send(message, received).await
    }

    /// Apply a worker's activity response only to the attempt it answers. The
    /// lane checks the attempt against each state the response would change.
    pub(crate) async fn submit_activity_response(
        &self,
        run_key: RunKey,
        request: tokeira_kernel::ActivityResolvedRequest,
        check: crate::runtime::activity::ActivityResponseCheck,
    ) -> Result<CommitResult> {
        let (reply, received) = oneshot::channel();
        let mut message = LaneMessage::new(
            self.lane_id,
            run_key,
            Command::ActivityResolved(request),
            reply,
        );
        message.activity_check = Some(ActivityCheck::Response(check));
        self.send(message, received).await
    }

    /// Answer a system delivery from an existing run while the delivery still
    /// holds its lease. Queue the check behind earlier commands on this run. The
    /// lane reads the image after dequeue so its own writes cannot consume the
    /// observation's OCC budget. `None` leaves the call to the policies.
    pub(crate) async fn observe_system_request(
        &self,
        proof: SystemProof,
        submission: OutboundSubmission,
    ) -> Result<Option<SignalWithStartResult>> {
        let (reply, received) = oneshot::channel();
        self.reserve(proof.run_key())?
            .enqueue(LaneItem::SystemObservation(Box::new(SystemObservation {
                proof,
                submission,
                reply,
            })));
        received.await?
    }

    /// Persist runtime observations without inventing kernel commands or history.
    /// The caller's sequence fences all reads used to select these metadata.
    ///
    /// The commit joins its run's queue, so it applies in arrival order with
    /// that run's commands and never alongside one of them.
    pub(crate) async fn commit_outbound_metadata(
        &self,
        transition: Box<tokeira_kernel::Transition>,
        attempt: crate::outbound::driver::Attempt,
    ) -> Result<CommitResult> {
        let (reply, received) = oneshot::channel();
        self.reserve(transition.next_state.run_key)?
            .enqueue(LaneItem::OutboundMetadata(OutboundMetadataRequest {
                transition,
                attempt,
                reply,
            }));
        received.await?
    }
    /// Carry runtime reads alongside a close, without adding I/O or plans to the kernel.
    pub(crate) async fn submit_with_successor(
        &self,
        run_key: RunKey,
        command: Command,
        successor_plan: Option<SuccessorPlan>,
    ) -> Result<CommitResult> {
        self.submit_with_workflow_check(run_key, command, successor_plan, None)
            .await
    }

    /// Submit a command with the check its lane repeats on every run image it
    /// applies the command to.
    pub(crate) async fn submit_with_workflow_check(
        &self,
        run_key: RunKey,
        command: Command,
        successor_plan: Option<SuccessorPlan>,
        check: Option<WorkflowCheck>,
    ) -> Result<CommitResult> {
        let (reply_tx, reply_rx) = oneshot::channel();
        let mut message = LaneMessage::new(self.lane_id, run_key, command, reply_tx);
        message.workflow_check = check;
        message.successor_plan = successor_plan;
        self.send(message, reply_rx).await
    }
    /// Submit a command for `run_key` and wait for the
    /// commit result.
    ///
    /// The lane runs the run's commands one at a time in arrival order, so
    /// callers never need external locking on the run. A lane or run at its
    /// bound refuses at once instead of making the caller wait.
    pub async fn submit(&self, run_key: RunKey, command: Command) -> Result<CommitResult> {
        self.submit_message(run_key, command, false).await
    }

    /// Submit a workflow start whose lane reserves a poll parked at the start's
    /// queue when it takes the start, commits the run's first workflow task as
    /// started for that poll, and hands it the task after the commit, whether
    /// or not this call still waits for the reply.
    pub async fn submit_reserving_poller(
        &self,
        run_key: RunKey,
        command: Command,
    ) -> Result<CommitResult> {
        self.submit_message(run_key, command, true).await
    }

    async fn submit_message(
        &self,
        run_key: RunKey,
        command: Command,
        reserve_poller: bool,
    ) -> Result<CommitResult> {
        self.reserve(run_key)?.submit(command, reserve_poller).await
    }

    /// The run's identity if the lane has its state cached, with no read.
    ///
    /// The cache first drops images from before an ownership change, as an
    /// activation does, so an answer also means that the image is still in use.
    pub(crate) fn cached_identity(&self, run_key: RunKey) -> Option<(NamespaceId, WorkflowId)> {
        let generation = self.shared.owner_generation();
        let mut state = self.shared.lock();
        state.cache.synchronize_to(generation);
        state
            .cache
            .get_with(run_key, loaded_execution_identity)?
            .ok()
    }

    /// Resolve routing identity from the lane's cache, or by a load in the
    /// caller's task, so a lookup never waits for an activation.
    ///
    /// A cold load is installed for the following command only when it cannot
    /// be staler than what the cache would otherwise hold: the cache is at the
    /// generation the load was read under, nothing in the cache changed while
    /// the load ran, the run has no entry, no activation for the run is in
    /// flight, and every commit to the run has had its answer when the load
    /// begins. Otherwise the load only answers this lookup.
    pub(crate) async fn execution_identity<R: RunRepository + ?Sized>(
        &self,
        run_key: RunKey,
        repo: &R,
    ) -> Result<(NamespaceId, WorkflowId)> {
        #[cfg(test)]
        self.identity_requests
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        // Images from before an ownership change are dropped before the
        // lookup reads the cache, as an activation drops them.
        let generation = self.shared.owner_generation();
        let revision = {
            let mut state = self.shared.lock();
            state.cache.synchronize_to(generation);
            if let Some(identity) = state.cache.get_with(run_key, loaded_execution_identity) {
                return identity;
            }
            state.cache.revision
        };
        let unsettled = is_unsettled(&self.shared.shard_owner, run_key);
        let loaded = tokeira_storage::read_probe::scope(
            "execution-owner/admission-cache",
            repo.load_run(run_key),
        )
        .await?;
        if let LoadedRun::Existing(state) = &loaded {
            self.update_registry.learn(state);
        }
        let identity = loaded_execution_identity(&loaded);
        let mut state = self.shared.lock();
        if !unsettled
            && state.cache.generation == generation
            && state.cache.revision == revision
            && !state.queues.is_active(run_key)
            && !state.cache.entries.contains_key(&run_key)
        {
            state.cache.insert_at(run_key, loaded, generation);
        }
        identity
    }

    /// Commands accepted by this lane and not yet started.
    pub fn queued_depth(&self) -> usize {
        self.shared.lock().queues.queued()
    }

    /// Activations in flight on this lane, one per active run.
    pub fn active_activations(&self) -> usize {
        self.shared.lock().queues.active()
    }

    /// Claims held on this lane, queued or still being built.
    #[cfg(test)]
    pub(crate) fn reserved_claims(&self) -> usize {
        self.shared.lock().queues.reserved()
    }
}
/// Only committed pairs and explicit size fallbacks can produce successor effects.
enum SuccessorEffect {
    Committed(Box<CommittedSuccessor>),
}

struct CommittedSuccessor {
    state: tokeira_kernel::WorkflowState,
    dispatch: SmallVec<[DispatchOp; 4]>,
    history: SmallVec<[HistoryEvent; 1]>,
}

// Scope the whole command, including post-commit publication, without allocating
// another identity. The production expansion is only the original block: it adds
// neither a future nor fields to the lane's command-processing state machine.
#[cfg(feature = "test-support")]
macro_rules! lane_command_scope {
    ($message:ident, $body:block) => {
        tokeira_storage::test_hooks::with_origin($message.origin.clone(), Box::pin(async $body)).await
    };
}
#[cfg(not(feature = "test-support"))]
macro_rules! lane_command_scope {
    ($message:ident, $body:block) => {
        $body
    };
}

struct LaneMessage {
    lane_id: usize,
    run_key: RunKey,
    command: Command,
    reply_tx: oneshot::Sender<Result<CommitResult>>,
    enqueued_at: std::time::Instant,
    trace_context: Option<ChannelTraceContext>,
    #[cfg(feature = "test-support")]
    origin: Option<tokeira_storage::test_hooks::TaskKey>,
    /// A start asking its lane for a parked poll (`reserved-poll-handoff`).
    reserve_poller: bool,
    successor_plan: Option<SuccessorPlan>,
    replacement: Option<Box<Command>>,
    replacement_reply: Option<oneshot::Sender<Option<Box<tokeira_kernel::WorkflowState>>>>,
    outbound: Option<OutboundSubmission>,
    observed: Option<ObservedSubmission>,
    activity_check: Option<ActivityCheck>,
    workflow_check: Option<WorkflowCheck>,
}

/// Per-attempt workflow inputs that depend on the loaded run and never
/// belong in a stored command or event.
pub(crate) enum WorkflowCheck {
    /// Recheck the prepared worker routing decision.
    Start(Box<crate::runtime::workflow_task::WorkflowStartCheck>),
    /// Recheck the worker before applying its commands or publishing any effects.
    Completion {
        /// The original wire form, kept across retries: a legacy deployment and
        /// versioned options can translate to the same version.
        deployment: crate::CompletionDeployment,
        /// The lane gives these out if the commit ends the task.
        answers: Arc<QueryAnswers>,
    },
    /// The answers of a completion that the run refused. They count all the same
    /// if this command fails the task in its place
    /// (service/history/api/respondworkflowtaskcompleted/api.go:510-513,768
    /// @ v1.32.0).
    RefusedCompletion(Arc<QueryAnswers>),
    /// The attempt a worker's failed-task reply names. The kernel compares it
    /// for a completion, and the task and its start for both
    /// (service/history/api/respondworkflowtaskfailed/api.go:61-69 @ v1.32.0).
    FailedAttempt(u32),
    /// Deleting an open run first terminates it. Only this commit may
    /// clear the buffered queries in place of dispatching them on close.
    Delete(Arc<crate::runtime::DeletionProgress>),
    /// A late refusal must never clear a successor's sticky cache.
    ResetSpeculativeSticky(tokeira_types::WorkflowTaskToken),
    /// A later recorded task protects a renewed affinity. A discarded
    /// speculative task or late completion can renew the same affinity
    /// without advancing the recorded start, so a reset can still clear it.
    ResetQuerySticky {
        previous_started_event_id: i64,
        affinity: tokeira_types::StickyAffinity,
    },
    /// The run that a start's caller saw as the workflow's current one. It joins
    /// the start's transition, and the store compares it in the commit.
    Create(CurrentRunSeen),
    /// The ID to record a signal under, once its own request ID has proved to be
    /// another request's in this run (`crate::signal_limits::signal_record_id`).
    SignalRecord(tokeira_types::RequestId),
    /// The hold on the registry entry of the update to admit. The lane keeps the
    /// entry if the run has the update by the end, and gives it up otherwise,
    /// also when the caller has gone.
    Admission(crate::update::Admission),
    /// Only inferred pins depend on a particular pre-merge run image.
    /// An eligible request can reactivate the committed target even if the
    /// mask selects only priority.
    Options {
        /// Sequence that supplied an inferred pin. A mismatch requires
        /// fresh inference and queue validation before another attempt.
        inferred_at: Option<tokeira_types::TransitionSeq>,
        /// Present only when admission permits reactivation and the registry
        /// is installed. The committed merge determines which version to use.
        reactivation: Option<Box<(crate::DeploymentRegistry, crate::VersionReactivation)>>,
    },
}

/// Retry outside the lane so the new run image gets its own membership check.
#[derive(Debug, thiserror::Error)]
#[error("workflow changed during implied pin validation")]
pub(crate) struct StaleImpliedPin;

fn completion_request(command: &Command) -> Option<&tokeira_kernel::WorkflowTaskCompletedRequest> {
    match command {
        Command::WorkflowTaskCompleted(request)
        | Command::WorkflowTaskCompletedWithRetry { request, .. }
        | Command::WorkflowTaskCompletedWithCron { request, .. } => Some(request),
        _ => None,
    }
}

/// Whether a command carries a worker's reply to a workflow task, or the
/// failure this node records in the place of a reply it refused.
fn is_workflow_task_reply(command: &Command) -> bool {
    completion_request(command).is_some()
        || matches!(
            command,
            Command::WorkflowTaskCompletionFailed(_)
                | Command::WorkflowTaskFailed(_)
                | Command::TerminateOnWorkflowTaskFailed(_)
        )
}

impl WorkflowCheck {
    /// The worker's answers to queries that come with its reply.
    fn query_answers(&self) -> Option<&QueryAnswers> {
        match self {
            Self::Completion { answers, .. } | Self::RefusedCompletion(answers) => Some(answers),
            _ => None,
        }
    }

    fn validate(&self, loaded: &LoadedRun, command: &Command) -> Result<()> {
        match self {
            Self::Start(check) => check.validate(loaded),
            Self::Completion { deployment, .. } => {
                let req = completion_request(command)
                    .expect("a completion check accompanies a completion");
                crate::runtime::workflow_task::validate_completion_version(loaded, req, *deployment)
            }
            Self::FailedAttempt(attempt) => {
                // A closed run or a missing task is the kernel's to refuse.
                if let LoadedRun::Existing(state) = loaded
                    && state.is_open()
                    && let Some(task) = &state.pending_workflow_task
                    && task.attempt != *attempt
                {
                    return Err(
                        KernelRejected(tokeira_kernel::Reject::WorkflowTaskTokenMismatch).into(),
                    );
                }
                Ok(())
            }
            Self::ResetQuerySticky {
                previous_started_event_id,
                affinity,
            } => {
                // Run on every OCC retry. A separate read before submitting
                // ResetSticky would let a completion race the reset.
                if let LoadedRun::Existing(state) = loaded
                    && state.status == tokeira_types::ExecutionStatus::Running
                    && state.previous_started_event_id == *previous_started_event_id
                    && state.sticky.as_ref() == Some(affinity)
                {
                    Ok(())
                } else {
                    Err(KernelRejected(tokeira_kernel::Reject::WorkflowTaskTokenMismatch).into())
                }
            }
            Self::ResetSpeculativeSticky(token) => {
                if !crate::runtime::workflow_task::speculative_sticky_matches(loaded, token) {
                    return Err(
                        KernelRejected(tokeira_kernel::Reject::WorkflowTaskTokenMismatch).into(),
                    );
                }
                Ok(())
            }
            // No loaded image answers this: the current run is another run's.
            Self::Create(_)
            | Self::SignalRecord(_)
            | Self::Admission(_)
            | Self::RefusedCompletion(_)
            | Self::Delete(_)
            | Self::Options {
                inferred_at: None, ..
            } => Ok(()),
            Self::Options {
                inferred_at: Some(seq),
                ..
            } => {
                // Every attempt, including a reload after an OCC conflict,
                // must still name the image that supplied the checked pin.
                // The commit fences a writer racing this comparison.
                if !matches!(loaded, LoadedRun::Existing(state) if state.transition_seq == *seq) {
                    return Err(StaleImpliedPin.into());
                }
                Ok(())
            }
        }
    }
}

/// What an activity resolution claims about its activity. The lane checks the
/// claim against every image it computes the resolution from.
#[derive(Clone, Debug)]
pub(crate) enum ActivityCheck {
    /// A scanner's timeout observation.
    Timeout(crate::activity_timeout::ActivityTimeoutCheck),
    /// The attempt a worker's response answers.
    Response(crate::runtime::activity::ActivityResponseCheck),
}

impl LaneMessage {
    fn new(
        lane_id: usize,
        run_key: RunKey,
        command: Command,
        reply_tx: oneshot::Sender<Result<CommitResult>>,
    ) -> Self {
        Self {
            lane_id,
            run_key,
            command,
            reply_tx,
            enqueued_at: std::time::Instant::now(),
            // Capture the submitter's trace context at enqueue time: crossing
            // the lane channel is an async hop that severs span parentage, so
            // the origin ids are carried explicitly to relink the processing
            // span back to the caller.
            trace_context: ChannelTraceContext::capture_current(),
            #[cfg(feature = "test-support")]
            origin: tokeira_storage::test_hooks::current_task().map(|task| task.key().clone()),
            reserve_poller: false,
            successor_plan: None,
            replacement: None,
            replacement_reply: None,
            outbound: None,
            observed: None,
            activity_check: None,
            workflow_check: None,
        }
    }
}

/// Lane-local cache of loaded run state.
///
/// This is an execution-locality optimization, never a source of truth: it
/// lets consecutive commands on the same run skip a storage reload while the
/// run is hot. Entries are evicted on OCC conflict (the cached base lost the
/// commit race) and bounded by capacity and idle age so dormant runs don't
/// pin memory.
///
/// Every entry records the shard owner's cache generation it was read under,
/// and the cache only moves forward through generations: an image from an
/// older generation is never installed and never returned. Several runs'
/// activations and identity lookups share one cache, so a load that started
/// before an ownership change can finish after another task has already
/// moved the cache on; the per-entry generation is what keeps that load's
/// image out.
struct LaneCache {
    max_entries: usize,
    idle_timeout: std::time::Duration,
    entries: HashMap<RunKey, CachedRun>,
    order: VecDeque<RunKey>,
    generation: u64,
    /// Bumped by every insert, eviction and clear. An identity lookup installs
    /// its load only if this is unchanged since it missed, so a load that
    /// raced an activation's commit can't replace the newer image.
    revision: u64,
}

#[derive(Clone)]
struct CachedRun {
    loaded: LoadedRun,
    last_accessed: std::time::Instant,
    /// The shard owner's cache generation the image was read or committed
    /// under.
    generation: u64,
}

impl LaneCache {
    fn new(config: &LaneConfig) -> Self {
        Self {
            max_entries: config.cache_max_entries,
            idle_timeout: config.cache_idle_timeout,
            entries: HashMap::new(),
            order: VecDeque::new(),
            generation: 0,
            revision: 0,
        }
    }

    /// Move the cache to `generation`, clearing it, if that is newer.
    ///
    /// The owner's generation only grows, so an older value is a read that
    /// raced a newer one already applied here; going back to it would let a
    /// stale image in again.
    fn synchronize_to(&mut self, generation: u64) -> bool {
        if generation <= self.generation {
            return false;
        }
        self.entries.clear();
        self.order.clear();
        self.generation = generation;
        self.revision += 1;
        true
    }

    // Admission needs only identity; it must not copy the whole cached state.
    fn get_with<T>(&mut self, run_key: RunKey, extract: impl FnOnce(&LoadedRun) -> T) -> Option<T> {
        self.get_entry(run_key, extract).map(|(value, _)| value)
    }

    /// The entry's extracted value and the generation its image was read
    /// under.
    fn get_entry<T>(
        &mut self,
        run_key: RunKey,
        extract: impl FnOnce(&LoadedRun) -> T,
    ) -> Option<(T, u64)> {
        let now = std::time::Instant::now();
        let entry = self.entries.get_mut(&run_key)?;
        // Inserts never install an older generation and moving forward clears
        // every entry, so this holds; checking keeps a stale image from ever
        // reaching a commit should either rule be weakened.
        if now.duration_since(entry.last_accessed) > self.idle_timeout
            || entry.generation != self.generation
        {
            self.entries.remove(&run_key);
            return None;
        }
        entry.last_accessed = now;
        Some((extract(&entry.loaded), entry.generation))
    }

    fn insert(&mut self, run_key: RunKey, loaded: LoadedRun) {
        self.insert_at(run_key, loaded, self.generation);
    }

    /// Install `loaded`, read or committed under `generation`.
    ///
    /// An image from before the cache's generation is dropped, and the run's
    /// entry with it: the run's own activation is the only other writer of
    /// that entry, so nothing newer is lost. An image from a newer generation
    /// moves the cache forward first.
    fn insert_at(&mut self, run_key: RunKey, loaded: LoadedRun, generation: u64) {
        // Another run's lane can now create this run in a pair commit. An
        // earlier missing-run lookup must not hide that start until cache expiry.
        if matches!(loaded, LoadedRun::Absent) || generation < self.generation {
            self.evict(run_key);
            return;
        }
        self.synchronize_to(generation);
        self.revision += 1;
        if self.max_entries == 0 {
            return;
        }
        let now = std::time::Instant::now();
        self.order.retain(|key| *key != run_key);
        self.order.push_back(run_key);
        self.entries.insert(
            run_key,
            CachedRun {
                loaded,
                last_accessed: now,
                generation,
            },
        );
        self.evict_over_capacity();
    }

    fn evict(&mut self, run_key: RunKey) {
        self.revision += 1;
        self.entries.remove(&run_key);
        self.order.retain(|key| *key != run_key);
    }

    fn evict_over_capacity(&mut self) {
        while self.entries.len() > self.max_entries {
            let Some(run_key) = self.order.pop_front() else {
                break;
            };
            self.entries.remove(&run_key);
        }
    }
}

/// The cache operations an activation makes.
///
/// A lane's activations run in their own tasks while identity lookups read the
/// same cache from callers' tasks, so a lane's activation goes through
/// [`CacheAccess`], which locks the lane state for each operation and never
/// across an await. Tests drive a bare [`LaneCache`].
trait ActivationCache: Send {
    /// Clear the cache if the shard owner's generation moved since the last
    /// call, returning whether this call cleared it.
    fn synchronize_generation(&mut self, owner: &Arc<RwLock<ShardOwner>>) -> bool;
    fn get(&mut self, run_key: RunKey) -> Option<LoadedRun>;
    fn insert(&mut self, run_key: RunKey, loaded: LoadedRun);
    fn evict(&mut self, run_key: RunKey);
}

impl ActivationCache for LaneCache {
    fn synchronize_generation(&mut self, owner: &Arc<RwLock<ShardOwner>>) -> bool {
        let generation = owner
            .read()
            .expect("shard owner lock poisoned")
            .cache_generation();
        self.synchronize_to(generation)
    }

    fn get(&mut self, run_key: RunKey) -> Option<LoadedRun> {
        self.get_with(run_key, Clone::clone)
    }

    fn insert(&mut self, run_key: RunKey, loaded: LoadedRun) {
        LaneCache::insert(self, run_key, loaded);
    }

    fn evict(&mut self, run_key: RunKey) {
        LaneCache::evict(self, run_key);
    }
}

/// An activation's view of its lane's shared cache.
///
/// Each operation locks the lane state on its own and never across an await,
/// so other runs' activations and identity lookups interleave freely between
/// them. That is race-free because each entry belongs to one run, only that
/// run's single activation writes an image for it while it is active, and
/// generations are compared rather than inferred: the access remembers the
/// generation of the image it is working from (the cached entry's, or the one
/// it observed before loading) and the generation it last observed from the
/// shard owner. Whether *this* access cleared the shared cache says nothing
/// about its image, since any task may move the cache forward.
struct CacheAccess<'a> {
    shared: &'a LaneShared,
    /// Generation of the image this activation is working from.
    image: Option<u64>,
    /// The shard owner's generation at this activation's latest check.
    observed: u64,
}

impl<'a> CacheAccess<'a> {
    fn new(shared: &'a LaneShared) -> Self {
        Self {
            shared,
            image: None,
            observed: 0,
        }
    }
}

impl ActivationCache for CacheAccess<'_> {
    /// Returns whether this activation's image predates the owner's current
    /// generation, so the check before a commit reloads it.
    fn synchronize_generation(&mut self, owner: &Arc<RwLock<ShardOwner>>) -> bool {
        let generation = owner
            .read()
            .expect("shard owner lock poisoned")
            .cache_generation();
        self.shared.lock().cache.synchronize_to(generation);
        self.observed = generation;
        self.image.is_some_and(|image| image < generation)
    }

    fn get(&mut self, run_key: RunKey) -> Option<LoadedRun> {
        let (loaded, generation) = self.shared.lock().cache.get_entry(run_key, Clone::clone)?;
        self.image = Some(generation);
        Some(loaded)
    }

    /// The image is either a load issued after the latest check or a commit
    /// that check admitted, so it belongs to the generation that check saw.
    fn insert(&mut self, run_key: RunKey, loaded: LoadedRun) {
        self.image = Some(self.observed);
        self.shared
            .lock()
            .cache
            .insert_at(run_key, loaded, self.observed);
    }

    fn evict(&mut self, run_key: RunKey) {
        self.shared.lock().cache.evict(run_key);
    }
}

fn loaded_execution_identity(loaded: &LoadedRun) -> Result<(NamespaceId, WorkflowId)> {
    match loaded {
        LoadedRun::Existing(state) => Ok((state.namespace_id, state.workflow_id.clone())),
        LoadedRun::Absent => Err(anyhow::Error::new(KernelRejected(
            tokeira_kernel::Reject::MissingRun,
        ))),
    }
}

/// Spawn a new lane executor as a background Tokio task.
///
/// The lane keeps a bounded queue per run and runs one activation per run at
/// a time, different runs' activations concurrently up to
/// `max(1, commit ceiling)` slots of its own. Commands for the same run are
/// coalesced within a single activation up to
/// [`LaneConfig::max_drain_per_activation`].
///
/// Returns a [`LaneHandle`] that callers use to submit
/// commands.
pub fn spawn_lane<K, R, P>(
    kernel: K,
    repo: R,
    publisher: P,
    shard_owner: Arc<RwLock<ShardOwner>>,
    activity_tracking: crate::activity_timeout::ActivityTrackingState,
    workflow_timeout_tracking: crate::timeout::WorkflowTimeoutTrackingState,
    wft_timeout_tracking: crate::wft_timeout::WftTimeoutTrackingState,
    nexus_timeout_tracking: crate::nexus::NexusTimeoutTrackingState,
    update_registry: UpdateRegistry,
    config: LaneConfig,
) -> LaneHandle
where
    K: Kernel + Send + Sync + 'static,
    R: RunRepository + Clone + 'static,
    P: DispatchPublisher + Clone + 'static,
{
    // A standalone lane is a node of one lane: `max(1, ceiling)` slots.
    let slots = node_activation_bound(1, repo.commit_concurrency_ceiling());
    spawn_lane_with_id(
        0,
        kernel,
        repo,
        publisher,
        shard_owner,
        activity_tracking,
        workflow_timeout_tracking,
        wft_timeout_tracking,
        nexus_timeout_tracking,
        update_registry,
        CloseAttempts::default(),
        config,
        system_clock(),
        Arc::new(Semaphore::new(slots)),
    )
}

/// The node activation bound `N`: how many activations may be in flight
/// across all of a node's lanes, as `max(lane_count, ceiling)`.
///
/// `ceiling` is the repository's
/// [`commit_concurrency_ceiling`](RunRepository::commit_concurrency_ceiling).
/// For DSQL it is the most connections the process allowed at startup, capped
/// by the fleet's ceiling. Every commit runs on a connection the node holds,
/// so an activation past that could only wait for a connection while holding
/// a loaded image and a serving-gate read permit: more memory and a longer
/// quiesce for acquisition repair, and no more throughput. The ceiling is
/// fixed for the connection director's life, so `N` is fixed when the lanes
/// are built; when the fleet's ledger gives the node fewer connections, class
/// admission is the tighter limit.
///
/// The `lane_count` floor keeps at least the one activation per lane a node
/// had when each lane ran one activation at a time, so a small connection
/// budget, or a repository with no commit budget at all, never lowers a
/// node's concurrency. The bound is at least one so a lane can always run.
pub(crate) fn node_activation_bound(lane_count: usize, ceiling: Option<usize>) -> usize {
    lane_count.max(ceiling.unwrap_or(0)).max(1)
}

/// Everything an activation needs, built once per lane and shared by its
/// activation tasks.
struct LaneContext<K, R, P> {
    lane_id: usize,
    kernel: K,
    repo: R,
    publisher: P,
    shard_owner: Arc<RwLock<ShardOwner>>,
    activity_tracking: crate::activity_timeout::ActivityTrackingState,
    workflow_timeout_tracking: crate::timeout::WorkflowTimeoutTrackingState,
    wft_timeout_tracking: crate::wft_timeout::WftTimeoutTrackingState,
    nexus_timeout_tracking: crate::nexus::NexusTimeoutTrackingState,
    update_registry: UpdateRegistry,
    close_attempt_tracking: CloseAttempts,
    config: LaneConfig,
    clock: Arc<dyn Clock>,
    shared: Arc<LaneShared>,
    shutdown: Option<crate::RuntimeShutdownHandle>,
}

/// Spawn lane `lane_id`, whose activations each hold one of `slots`.
///
/// The runtime gives every lane on a node the same `slots`, so a busy lane can
/// run as many activations as idle lanes leave room for.
///
/// The lane never sends to its own input: nothing in the lane submits to the
/// lane, and its dispatcher only moves run keys between the ready order and
/// activations. So a full lane can always make progress, and commands for a
/// run start in the order the lane accepted them.
pub(crate) fn spawn_lane_with_id<K, R, P>(
    lane_id: usize,
    kernel: K,
    repo: R,
    publisher: P,
    shard_owner: Arc<RwLock<ShardOwner>>,
    activity_tracking: crate::activity_timeout::ActivityTrackingState,
    workflow_timeout_tracking: crate::timeout::WorkflowTimeoutTrackingState,
    wft_timeout_tracking: crate::wft_timeout::WftTimeoutTrackingState,
    nexus_timeout_tracking: crate::nexus::NexusTimeoutTrackingState,
    update_registry: UpdateRegistry,
    close_attempt_tracking: CloseAttempts,
    config: LaneConfig,
    clock: Arc<dyn Clock>,
    slots: Arc<Semaphore>,
) -> LaneHandle
where
    K: Kernel + Send + Sync + 'static,
    R: RunRepository + Clone + 'static,
    P: DispatchPublisher + Clone + 'static,
{
    spawn_lane_owned(
        lane_id,
        kernel,
        repo,
        publisher,
        shard_owner,
        activity_tracking,
        workflow_timeout_tracking,
        wft_timeout_tracking,
        nexus_timeout_tracking,
        update_registry,
        Default::default(),
        close_attempt_tracking,
        config,
        clock,
        slots,
        // No runtime reads the waits of a lane spawned on its own.
        Arc::default(),
        None,
        Arc::new(tokeira_types::RandomIdentities),
    )
}

/// Own dispatcher and activation destruction in fixtures while keeping the
/// production dispatcher lifetime unchanged. All lane submissions share the
/// stack identity source, including timeout-created successors.
pub(crate) fn spawn_lane_owned<K, R, P>(
    lane_id: usize,
    kernel: K,
    repo: R,
    publisher: P,
    shard_owner: Arc<RwLock<ShardOwner>>,
    activity_tracking: crate::activity_timeout::ActivityTrackingState,
    workflow_timeout_tracking: crate::timeout::WorkflowTimeoutTrackingState,
    wft_timeout_tracking: crate::wft_timeout::WftTimeoutTrackingState,
    nexus_timeout_tracking: crate::nexus::NexusTimeoutTrackingState,
    update_registry: UpdateRegistry,
    schedule_watchers: crate::schedule::ScheduleWatchers,
    close_attempt_tracking: CloseAttempts,
    config: LaneConfig,
    clock: Arc<dyn Clock>,
    slots: Arc<Semaphore>,
    activation_waits: Arc<ActivationWaits>,
    shutdown: Option<crate::RuntimeShutdownHandle>,
    identities: Arc<dyn tokeira_types::IdentitySource>,
) -> LaneHandle
where
    K: Kernel + Send + Sync + 'static,
    R: RunRepository + Clone + 'static,
    P: DispatchPublisher + Clone + 'static,
{
    // Capacity one: a wake only says "look at the ready order", so one pending
    // wake covers any number of runs that became ready since the last look.
    let (wake, wake_rx) = mpsc::channel::<()>(1);
    let max_occ_retries = config.max_occ_retries;
    let shared = LaneShared::new(
        &config,
        shard_owner.clone(),
        schedule_watchers,
        activation_waits,
    );
    let context = Arc::new(LaneContext {
        lane_id,
        kernel,
        repo,
        publisher,
        shard_owner,
        activity_tracking,
        workflow_timeout_tracking,
        wft_timeout_tracking,
        nexus_timeout_tracking,
        update_registry: update_registry.clone(),
        close_attempt_tracking,
        config,
        clock,
        shared: shared.clone(),
        shutdown: shutdown.clone(),
    });
    if let Some(shutdown) = shutdown {
        let _dispatcher = shutdown.spawn(dispatch(context, slots, wake_rx));
    } else {
        tokio::spawn(dispatch(context, slots, wake_rx));
    }
    LaneHandle {
        identities,
        lane_id,
        max_occ_retries,
        shared,
        update_registry,
        wake,
        #[cfg(test)]
        identity_requests: Arc::default(),
    }
}

/// Marks the lane closed when its dispatcher ends, however it ends, and drops
/// whatever is still queued so those callers see the lane closed.
struct CloseOnExit(Arc<LaneShared>);

impl Drop for CloseOnExit {
    fn drop(&mut self) {
        let orphans = {
            let mut state = self.0.lock();
            state.closed = true;
            state.queues.drain_all()
        };
        drop(orphans);
    }
}

/// The lane's dispatcher: start an activation for the first ready run whenever
/// a slot is free, and hand each run back when its activation ends.
///
/// It is the only code that moves a run into or out of activation, so a run
/// never has two activations at once. It ends only when every handle and
/// reservation is gone, no run is ready, and every activation it spawned has
/// ended, so every accepted command gets its reply.
async fn dispatch<K, R, P>(
    context: Arc<LaneContext<K, R, P>>,
    slots: Arc<Semaphore>,
    mut wake: mpsc::Receiver<()>,
) where
    K: Kernel + Send + Sync + 'static,
    R: RunRepository + Clone + 'static,
    P: DispatchPublisher + Clone + 'static,
{
    let _close = CloseOnExit(context.shared.clone());
    let mut activations = tokio::task::JoinSet::new();
    let mut running = HashMap::new();
    let mut open = true;
    loop {
        let ready = context.shared.lock().queues.has_ready();
        if !open && !ready && activations.is_empty() {
            break;
        }
        tokio::select! {
            biased;
            Some(joined) = activations.join_next_with_id() => {
                let (id, slot) = match joined {
                    Ok((id, slot)) => (id, Some(slot)),
                    // A panicked or aborted activation dropped its slot and the
                    // reply of the command it held; the run's later commands
                    // still run.
                    Err(error) => (error.id(), None),
                };
                let run_key = running.remove(&id).expect("every activation task is tracked");
                let (depth, active) = {
                    let mut state = context.shared.lock();
                    state.queues.finish(run_key, tokio::time::Instant::now());
                    (state.queues.queued(), state.queues.active())
                };
                // The slot is held until the run is handed back, so it counts
                // the activation for its whole life.
                drop(slot);
                runtime_metrics::set_lane_queue_depth(context.lane_id, depth);
                runtime_metrics::set_lane_active_activations(context.lane_id, active);
            }
            slot = slots.clone().acquire_owned(), if ready => {
                let slot = slot.expect("lane activation slots are never closed");
                // Only this task pops the ready order, so the run seen ready
                // above is still there; `None` is only a defensive path that
                // gives the slot straight back.
                let Some((run_key, depth, active)) = context.shared.start_next() else {
                    continue;
                };
                let future = activate(context.clone(), run_key, slot);
                let handle = if let Some(shutdown) = &context.shutdown {
                    shutdown.spawn_in(&mut activations, future)
                } else {
                    activations.spawn(future)
                };
                running.insert(handle.id(), run_key);
                runtime_metrics::set_lane_queue_depth(context.lane_id, depth);
                runtime_metrics::set_lane_active_activations(context.lane_id, active);
            }
            // Not armed while a run is ready. The slot semaphore is shared by
            // every lane on the node and serves waiters in arrival order; a
            // wake winning this select would drop the pending acquire and send
            // the lane to the back of that queue, so a lane whose runs keep
            // becoming ready could lose its place to quieter lanes forever. A
            // wake says nothing new while `ready` holds: only this task pops
            // the ready order, so it stays non-empty until a slot comes. The
            // wake waits in the capacity-one channel and is read, or the close
            // seen, once nothing is ready. Some branch is always armed: the
            // acquire when ready, this one when open, the join when closed with
            // activations in flight, and otherwise the loop has ended.
            woken = wake.recv(), if open && !ready => {
                if woken.is_none() {
                    open = false;
                }
            }
        }
    }
}

/// One activation of `run_key`, holding `slot` until the dispatcher has handed
/// the run back.
async fn activate<K, R, P>(
    context: Arc<LaneContext<K, R, P>>,
    run_key: RunKey,
    slot: OwnedSemaphorePermit,
) -> OwnedSemaphorePermit
where
    K: Kernel + Send + Sync + 'static,
    R: RunRepository + Clone + 'static,
    P: DispatchPublisher + Clone + 'static,
{
    let mut cache = CacheAccess::new(&context.shared);
    Box::pin(run_activation_with_cache(
        &context.kernel,
        &context.repo,
        &context.publisher,
        &context.shard_owner,
        &context.activity_tracking,
        &context.workflow_timeout_tracking,
        &context.wft_timeout_tracking,
        &context.nexus_timeout_tracking,
        &context.update_registry,
        &context.close_attempt_tracking,
        &context.shared,
        run_key,
        &context.config,
        &mut cache,
        context.clock.as_ref(),
    ))
    .await;
    slot
}

/// Confirm `proof` without appending history, and return the run's answer. An
/// outside writer can still invalidate the target sequence. Keep the same leases
/// and pending attempt through every reload and guarded no-op.
pub(crate) async fn verify_system_target<R: RunRepository + 'static>(
    repo: &R,
    owner: &Arc<RwLock<ShardOwner>>,
    proof: &SystemProof,
    submission: &OutboundSubmission,
    max_occ_retries: u32,
) -> Result<Option<SignalWithStartResult>> {
    let run_key = proof.run_key();
    let home = submission.attempt.acquisition.shard_id;
    submission.attempt.validate(owner)?;
    let _permit = crate::serving_gate::admit(owner, home).await?;
    let mut retries = 0;
    loop {
        submission.attempt.validate(owner)?;
        let target = match (repo.load_outbound_source(run_key).await?, proof) {
            (LoadedRun::Existing(target), _) => target,
            // A winner that has been deleted by now leaves the workflow ID free.
            (LoadedRun::Absent, SystemProof::LostCreate { .. }) => return Ok(None),
            (LoadedRun::Absent, SystemProof::Recorded { .. }) => {
                anyhow::bail!("system Nexus target unavailable")
            }
        };
        match proof {
            SystemProof::Recorded { record, proposed } => {
                anyhow::ensure!(
                    target.namespace_id == record.namespace_id
                        && target.workflow_id == record.workflow_id
                        && target.run_id == record.run_id
                        && target.transition_seq >= record.first_seen_transition_seq,
                    "system Nexus target record mismatch"
                );
                // Only a retransmission can observe its own successful start after
                // close. A new invocation must apply reuse policy, even when this
                // attempt recorded the signal (service/history/api/workflow_id_dedup.go:48-76 @ v1.32.0).
                if !target.status.is_open()
                    && !(record.run_key == *proposed
                        && crate::outbound::delivery::committed_by_attempt(
                            record,
                            submission.authority,
                        ))
                {
                    return Ok(None);
                }
            }
            // A create that lost to this run is answered from it whatever its
            // status, and from its own IDs, not from the request record: an
            // update's ID has no record, and a later start with the same ID
            // takes the record over
            // (service/history/api/signalwithstartworkflow/signal_with_start_workflow.go:291-305 @ v1.32.0).
            SystemProof::LostCreate { request_id, .. } => {
                if !crate::runtime::run_records_request(repo, &target, request_id).await? {
                    return Ok(None);
                }
            }
        }
        let answer = crate::runtime::signaled(&target);
        let observation = Box::new(tokeira_kernel::Transition {
            expected_seq: target.transition_seq,
            next_state: target,
            history_events: Default::default(),
            event_principals: Default::default(),
            request_dedupe_ops: Default::default(),
            activity_ops: Default::default(),
            timer_ops: Default::default(),
            dispatch_ops: Default::default(),
            events_numbered_at_close: 0,
            workflow_task_heartbeat_timed_out: false,
            growth_limits: None,
            current_run_seen: None,
        });
        submission.attempt.validate(owner)?;
        let result = single_commit(
            repo,
            run_key,
            home,
            observation,
            Some(submission),
            submission.attempt.fence.clone(),
        )
        .await
        .map_err(|error| crate::errors::lease_loss(error, owner))?;
        match result {
            CommitResult::Applied { .. } => {
                submission.attempt.validate(owner)?;
                return Ok(Some(answer));
            }
            CommitResult::Conflict { .. } if retries < max_occ_retries => retries += 1,
            _ => anyhow::bail!("system Nexus target observation conflicted"),
        }
    }
}

/// Commit an outbound metadata transition; returns whether it committed.
async fn commit_outbound_metadata<R: RunRepository, C: ActivationCache>(
    repo: &R,
    owner: &Arc<RwLock<ShardOwner>>,
    cache: &mut C,
    request: OutboundMetadataRequest,
) -> bool {
    let run = request.transition.next_state.run_key;
    let result = async {
        let transition = *request.transition;
        anyhow::ensure!(
            transition.history_events.is_empty()
                && transition.event_principals.is_empty()
                && transition.request_dedupe_ops.is_empty()
                && transition.activity_ops.is_empty()
                && transition.timer_ops.is_empty()
                && transition.dispatch_ops.is_empty(),
            "outbound metadata transition contains semantic effects"
        );
        request.attempt.validate(owner)?;
        let _permit =
            crate::serving_gate::admit(owner, request.attempt.acquisition.shard_id).await?;
        request.attempt.validate(owner)?;
        repo.commit_transition(run, transition, request.attempt.fence)
            .await
    }
    .await;
    // Even an ambiguous commit may have written. Reload before the next command
    // instead of allowing a cached no-op to hide that committed observation.
    cache.evict(run);
    let committed = result.is_ok();
    let _ = request.reply.send(result);
    committed
}

/// Run one activation of the first message's run against a lane holding
/// `first_message` and everything queued in `rx`, then return the first
/// command still queued, if any.
#[cfg(test)]
async fn run_activation<K, R, P>(
    kernel: &K,
    repo: &R,
    publisher: &P,
    shard_owner: &Arc<RwLock<ShardOwner>>,
    activity_tracking: &crate::activity_timeout::ActivityTrackingState,
    workflow_timeout_tracking: &crate::timeout::WorkflowTimeoutTrackingState,
    wft_timeout_tracking: &crate::wft_timeout::WftTimeoutTrackingState,
    nexus_timeout_tracking: &crate::nexus::NexusTimeoutTrackingState,
    update_registry: &UpdateRegistry,
    rx: &mut mpsc::Receiver<LaneMessage>,
    first_message: LaneMessage,
    config: &LaneConfig,
) -> Option<LaneMessage>
where
    K: Kernel + Send + Sync + 'static,
    R: RunRepository + Clone + 'static,
    P: DispatchPublisher + Clone + 'static,
{
    let shared = LaneShared::new(
        config,
        shard_owner.clone(),
        Default::default(),
        Arc::default(),
    );
    let now = tokio::time::Instant::now();
    {
        let mut state = shared.lock();
        let mut message = Some(first_message);
        while let Some(next) = message.take().or_else(|| rx.try_recv().ok()) {
            state
                .queues
                .try_reserve(next.run_key)
                .expect("the test lane has room");
            state
                .queues
                .enqueue(next.run_key, LaneItem::Command(next), now);
        }
    }
    let (run_key, _) = shared
        .lock()
        .queues
        .pop_ready()
        .expect("the first message's run is ready");
    let mut cache = CacheAccess::new(&shared);
    Box::pin(run_activation_with_cache(
        kernel,
        repo,
        publisher,
        shard_owner,
        activity_tracking,
        workflow_timeout_tracking,
        wft_timeout_tracking,
        nexus_timeout_tracking,
        update_registry,
        &CloseAttempts::default(),
        &shared,
        run_key,
        config,
        &mut cache,
        &tokeira_clock::SystemClock,
    ))
    .await;
    let mut state = shared.lock();
    state.queues.finish(run_key, now);
    let (next, _) = state.queues.pop_ready()?;
    match state.queues.take_next(next)? {
        LaneItem::Command(message) => Some(message),
        LaneItem::OutboundMetadata(_) | LaneItem::SystemObservation(_) => None,
    }
}

/// Process one activation for `run_key`: take commands from the front of its
/// queue one at a time and run each to its reply.
///
/// Coalescing same-run work into one activation is what makes bursty runs
/// cheap (signal storms, rapid update/resolution traffic) — the run's state
/// stays hot in the lane cache across the batch instead of being reloaded per
/// command. Other runs' commands wait in their own queues and never interrupt
/// the drain. The drain is bounded by
/// [`LaneConfig::max_drain_per_activation`]; the dispatcher then puts a run
/// with work left behind every run already waiting, so one hot run can't
/// starve the rest of the lane.
async fn run_activation_with_cache<K, R, P, C>(
    kernel: &K,
    repo: &R,
    publisher: &P,
    shard_owner: &Arc<RwLock<ShardOwner>>,
    activity_tracking: &crate::activity_timeout::ActivityTrackingState,
    workflow_timeout_tracking: &crate::timeout::WorkflowTimeoutTrackingState,
    wft_timeout_tracking: &crate::wft_timeout::WftTimeoutTrackingState,
    nexus_timeout_tracking: &crate::nexus::NexusTimeoutTrackingState,
    update_registry: &UpdateRegistry,
    close_attempt_tracking: &CloseAttempts,
    shared: &LaneShared,
    run_key: RunKey,
    config: &LaneConfig,
    cache: &mut C,
    clock: &dyn Clock,
) where
    K: Kernel + Send + Sync + 'static,
    R: RunRepository + Clone + 'static,
    P: DispatchPublisher + Clone + 'static,
    C: ActivationCache,
{
    let mut drained = 0usize;
    let drain_limit = config.max_drain_per_activation.max(1) as usize;

    while drained < drain_limit {
        let Some(item) = shared.take_next(run_key) else {
            break;
        };
        drained += 1;
        let mut message = match item {
            LaneItem::Command(message) => message,
            LaneItem::SystemObservation(request) => {
                let result = verify_system_target(
                    repo,
                    shard_owner,
                    &request.proof,
                    &request.submission,
                    config.max_occ_retries,
                )
                .await;
                let failed = result.is_err();
                let _ = request.reply.send(result);
                if failed {
                    break;
                }
                continue;
            }
            LaneItem::OutboundMetadata(request) => {
                if commit_outbound_metadata(repo, shard_owner, cache, request).await {
                    continue;
                }
                break;
            }
        };
        let stop_draining = lane_command_scope!(message, {
            // A start asking for a parked poll reserves it now, as its lane takes
            // it: until then the poll takes other work, so a start waiting behind
            // a busy lane holds none.
            let reserved_poller = if message.reserve_poller {
                reserve_start_poller(
                    kernel,
                    publisher,
                    message
                        .replacement
                        .as_deref_mut()
                        .unwrap_or(&mut message.command),
                )
                .await
            } else {
                None
            };
            let committed_command = message.command.clone();
            // Once the write lands, discovery can retire the acquisition's
            // retry entry before the lane resumes. Keep the diagnostic out
            // of the kernel command and take it before the commit.
            let nexus_stop = match &message.command {
                Command::NexusDeliveryStopped { .. } => message
                    .outbound
                    .as_ref()
                    .and_then(|submission| submission.attempt.nexus_stop()),
                _ => None,
            };
            let command_type = command_type_name(&message.command);
            runtime_metrics::record_lane_queue_wait(message.enqueued_at.elapsed());
            let processing_start = std::time::Instant::now();
            let processing_span = lane_processing_span(&message, command_type);
            let mut write_admission = None;
            let mut successor_effect = None;
            let result = Box::pin(handle_message_with_replacement(
                kernel,
                repo,
                shard_owner,
                update_registry,
                message.run_key,
                message.command,
                message.successor_plan.as_ref(),
                message.replacement.as_deref(),
                message.outbound.as_ref(),
                message.observed.as_ref(),
                message.activity_check.as_ref(),
                message.workflow_check.as_ref(),
                &mut successor_effect,
                config.max_occ_retries,
                cache,
                &mut write_admission,
                clock,
                Some(&message.reply_tx),
            ))
            .instrument(processing_span.clone())
            .await;
            // A terminal event can still be buffered behind a started workflow
            // task. Count the winning resolution once, independent of when the
            // event becomes visible or whether dispatch succeeds.
            if let Ok(LaneOutcome {
                result: CommitResult::Applied { new_state },
                effects: Some(effects),
            }) = &result
                && let Some(metric) = &effects.nexus_metric
                && let Some(namespace) = publisher.metric_namespace(new_state.namespace_id).await
            {
                metric.record(&namespace, &new_state.workflow_type.0);
            }
            // A commit refused for a limit that terminates the run: terminate the
            // run as stored in this activation, treat the terminate as the
            // committed command so every post-commit step runs for it, and answer
            // the caller with the breach (`run-growth-limits` criteria 2.1-2.3,
            // 2.5 and 2.6).
            let breach = result
                .as_ref()
                .err()
                .filter(|_| message.replacement_reply.is_none())
                .and_then(|error| {
                    crate::run_growth::terminating_breach(
                        error,
                        crate::run_growth::completes_workflow_task(&committed_command),
                    )
                });
            let (result, committed_command) = match &breach {
                Some(breach) => {
                    let terminate =
                        crate::run_growth::terminate_command(message.run_key, breach, clock.now());
                    let terminated = Box::pin(handle_message_with_replacement(
                        kernel,
                        repo,
                        shard_owner,
                        update_registry,
                        message.run_key,
                        terminate.clone(),
                        None,
                        None,
                        None,
                        None,
                        None,
                        None,
                        &mut None,
                        config.max_occ_retries,
                        cache,
                        &mut write_admission,
                        clock,
                        None,
                    ))
                    .instrument(processing_span.clone())
                    .await;
                    if let Err(error) = &terminated {
                        tracing::error!(
                            ?error,
                            run_key = ?message.run_key,
                            limit = ?breach.limit,
                            "failed to terminate a run over a growth limit"
                        );
                    }
                    (terminated, terminate)
                }
                None => (result, committed_command),
            };

            // Close clears pending operations in the kernel. Only the
            // winning pre-commit image can tell us whether to visit the
            // broker. For a growth breach this must be the termination's
            // own image, which may have changed since the refused write.
            let had_nexus = result.as_ref().is_ok_and(|outcome| {
                outcome
                    .effects
                    .as_ref()
                    .is_some_and(|effects| effects.had_nexus)
            });
            let result = result.map(|mut outcome| {
                let lists = outcome.effects.as_mut().map(|it| {
                    (
                        std::mem::take(&mut it.activity_ends),
                        std::mem::take(&mut it.outbound),
                    )
                });
                (outcome.into_effects(), lists.unwrap_or_default())
            });
            let stop_draining = result.is_err() || breach.is_some();
            let mut replacement_state = None;
            let reply = match result {
                Ok((
                    (
                        commit_result,
                        mut dispatch_ops,
                        history_events,
                        activity_starts,
                        heartbeat_timed_out,
                    ),
                    (activity_ends, outbound),
                )) => {
                    // Only an applied transition has post-commit effects. Derive
                    // their home from that state, with no run-hash fallback for a
                    // duplicate or conflict.
                    let shard_id = match &commit_result {
                        CommitResult::Applied { new_state } => Some(execution_home_bundle(
                            new_state.namespace_id.0.as_bytes(),
                            new_state.workflow_id.0.as_bytes(),
                            shard_owner
                                .read()
                                .expect("shard_owner lock poisoned")
                                .shard_count(),
                        )),
                        _ => None,
                    };
                    if let CommitResult::Applied { new_state } = &commit_result {
                        let shard_id = shard_id.expect("applied transition has an execution home");
                        // Both worker and HTTP replies can retry a stop write.
                        // Only the winning commit replaces the terminal queue
                        // disposition (service/history/queues/executable.go:614-620 @ v1.32.0).
                        if let Command::NexusDeliveryStopped {
                            operation_id,
                            incarnation,
                            ..
                        } = &committed_command
                        {
                            let (kind, method) = match incarnation.key.kind {
                                tokeira_kernel::OperationKind::NexusStart => {
                                    ("start", "StartOperation")
                                }
                                tokeira_kernel::OperationKind::NexusCancel => {
                                    ("cancel", "CancelOperation")
                                }
                                _ => unreachable!("the kernel fences stops to Nexus deliveries"),
                            };
                            let namespace =
                                publisher.metric_namespace(new_state.namespace_id).await;
                            let namespace = namespace.as_deref().unwrap_or("_unknown_");
                            // The invocation's completed attempts stay unchanged
                            // while history retries conversion of the reply.
                            let (unexpected_error_attempts, error) = nexus_stop.unzip();
                            // If storage commits but returns an error, the log
                            // and count can be lost. The delivery_stopped guard
                            // in apply_nexus_delivery_stopped rejects a second
                            // stop, preventing a double count
                            // (crates/tokeira-kernel/src/kernel.rs:3268-3278).
                            tracing::error!(
                                namespace,
                                namespace_id = %new_state.namespace_id.0,
                                workflow_id = %new_state.workflow_id.0,
                                run_id = %new_state.run_id.0,
                                %operation_id,
                                kind,
                                attempt = incarnation.attempt,
                                unexpected_error_attempts,
                                error = error.flatten().as_deref(),
                                "Nexus delivery stopped after repeated conversion errors. The operation stays pending until it completes, times out or is canceled, or the run is reset."
                            );
                            runtime_metrics::record_nexus_delivery_stop(namespace, method);
                        }
                        // Clear on every committed started-task closure, including
                        // transient failures with no history event. Do this in the
                        // lane before publishing a retry: an RPC/scanner callback
                        // could otherwise race a newer close attempt. Only an
                        // UnhandledCommand failure sets it again
                        // (service/history/workflow/workflow_task_state_machine.go:
                        // 963, 1146 @ v1.32.0).
                        let closes_started_task = match &committed_command {
                            Command::WorkflowTaskCompletionFailed(_) => !new_state
                                .pending_workflow_task
                                .as_ref()
                                .is_some_and(|task| task.started_event_id.is_some()),
                            Command::WorkflowTaskFailed(_)
                            | Command::TerminateOnWorkflowTaskFailed(_) => true,
                            Command::WorkflowTaskTimedOut(request) => matches!(
                                request.timeout_type,
                                tokeira_kernel::WorkflowTaskTimeoutType::StartToClose
                            ),
                            _ => crate::run_growth::completes_workflow_task(&committed_command),
                        };
                        if closes_started_task || new_state.closed_at.is_some() {
                            close_attempt_tracking.remove(message.run_key);
                            if new_state.closed_at.is_none()
                                && matches!(
                                    &committed_command,
                                    Command::WorkflowTaskFailed(request) | Command::WorkflowTaskCompletionFailed(request)
                                        if request.failure_cause == tokeira_kernel::WorkflowTaskFailedCause::UnhandledCommand
                                )
                            {
                                // The home may have left since the commit, and its
                                // marks with it. A new acquisition isn't active
                                // before this activation has given back its write
                                // permit, so a home that is active now is held as it
                                // was at the commit, and this lock keeps it until the
                                // mark is in.
                                let owner = shard_owner.read().expect("shard_owner lock poisoned");
                                if owner.is_active(shard_id) {
                                    close_attempt_tracking.record(message.run_key, shard_id);
                                }
                            }
                        }
                        // An option update can expose a deferred attempt to eligibility.
                        // Its old retry anchors must be reset before that wake escapes.
                        if let Command::UpdateActivityOptions(request) = &committed_command {
                            for (id, at) in &request.reschedule_at {
                                if let Some(activity) = new_state.activities.get(id)
                                    && activity.started_at.is_none()
                                    && activity.pause_info.is_none()
                                {
                                    activity_tracking.record_retry_with_timeouts(
                                        new_state.run_key,
                                        id,
                                        *at,
                                        Some(crate::activity_timeout::ActivityTimeouts::from(
                                            activity,
                                        )),
                                    );
                                }
                            }
                        }
                        // By activity and not by event: the event of an end can wait for the
                        // workflow task in hand. By the time that it is written, another
                        // activity can have the ID, even one that starts with this commit.
                        for activity_id in activity_ends {
                            activity_tracking.remove(message.run_key, &activity_id);
                        }
                        // A started speculative task keeps what is tracked. A look can have made
                        // that for it, and its own timer tries only once: a full lane refuses it.
                        if new_state.pending_workflow_task.as_ref().is_none_or(|task| {
                            task.started_at.is_none() && task.schedule_to_start_deadline.is_none()
                        }) {
                            wft_timeout_tracking
                                .remove_up_to(message.run_key, new_state.transition_seq);
                        }
                        // Option updates, pause and reset may move a deadline without
                        // starting an attempt. Unchanged caches do not rearm failed work.
                        activity_tracking.refresh_timeouts(new_state);
                        // Only this commit's starts need new deadlines. Existing
                        // started activities keep their tracking across unrelated commits.
                        for activity_id in activity_starts {
                            let Some(activity) = new_state.activities.get(&activity_id) else {
                                continue;
                            };
                            activity_tracking.insert(
                                crate::activity_timeout::ActivityTrackingEntry {
                                    timeouts: Some(
                                        crate::activity_timeout::ActivityTimeouts::from(activity),
                                    ),
                                    run_key: new_state.run_key,
                                    shard_id,
                                    activity_id: activity.activity_id.clone(),
                                    original_scheduled_at: activity.scheduled_at,
                                    last_dispatched_at: activity
                                        .current_attempt_scheduled_at
                                        .unwrap_or(activity.scheduled_at),
                                    started_at: activity.started_at,
                                    last_heartbeat_at: activity.last_heartbeat_at,
                                    cancel_requested: activity.cancel_requested,
                                },
                            );
                        }

                        track_committed_run(
                            new_state,
                            &history_events,
                            shard_id,
                            workflow_timeout_tracking,
                            wft_timeout_tracking,
                        );
                        for event in &history_events {
                            match &event.kind {
                                HistoryEventKind::ActivityTaskCancelRequested {
                                    activity_id,
                                    ..
                                } => activity_tracking
                                    .mark_cancel_requested(message.run_key, activity_id),
                                HistoryEventKind::WorkflowExecutionUpdateAccepted {
                                    update_id,
                                    ..
                                }
                                | HistoryEventKind::WorkflowExecutionUpdateAcceptedV2 {
                                    update_id,
                                    ..
                                } => {
                                    update_registry.notify_accepted(
                                        message.run_key,
                                        update_id,
                                        event.event_id,
                                    );
                                }
                                HistoryEventKind::WorkflowExecutionUpdateCompleted {
                                    update_id,
                                    result,
                                    ..
                                } => {
                                    update_registry.notify(
                                        message.run_key,
                                        update_id,
                                        UpdateResolution::Completed {
                                            result: result.clone(),
                                        },
                                    );
                                }
                                HistoryEventKind::WorkflowExecutionUpdateCompletedV2 {
                                    update_id,
                                    outcome,
                                    ..
                                }
                                | HistoryEventKind::WorkflowExecutionUpdateCompletedV3 {
                                    update_id,
                                    outcome,
                                    ..
                                } => {
                                    let resolution = match outcome {
                                        tokeira_kernel::UpdateEventOutcome::Success(result) => {
                                            UpdateResolution::Completed {
                                                result: result.clone(),
                                            }
                                        }
                                        // A COMPLETED update whose outcome is a
                                        // Failure resolves waiters exactly like a
                                        // rejection: v1.32.0's caller-visible
                                        // Outcome carries the same Failure value
                                        // either way — rejected and
                                        // completed-with-failure are
                                        // indistinguishable on the wire, only the
                                        // persisted history differs (rejections
                                        // persist nothing; spec speculative-wft
                                        // K6, Req 7.2).
                                        tokeira_kernel::UpdateEventOutcome::Failure(failure) => {
                                            UpdateResolution::Rejected {
                                                failure: failure.clone(),
                                            }
                                        }
                                        // The payloads only wake the waiter: it
                                        // reads the empty outcome from the
                                        // committed event, as every completed
                                        // waiter does
                                        // (`wait_for_update_stage_with_receiver`).
                                        tokeira_kernel::UpdateEventOutcome::Empty => {
                                            UpdateResolution::Completed {
                                                result: Default::default(),
                                            }
                                        }
                                    };
                                    update_registry.notify(message.run_key, update_id, resolution);
                                }
                                HistoryEventKind::WorkflowExecutionUpdateRejected {
                                    update_id,
                                    failure,
                                    ..
                                } => {
                                    update_registry.notify(
                                        message.run_key,
                                        update_id,
                                        UpdateResolution::Rejected {
                                            failure: failure.clone(),
                                        },
                                    );
                                }
                                _ => {}
                            }
                        }
                        // Resolve the previous task before selecting an inline
                        // successor. Otherwise its freshly sent updates would
                        // be rejected as ignored by the previous worker.
                        let started_task = update_registry.commit_workflow_task(
                            new_state,
                            &committed_command,
                            match &message.workflow_check {
                                Some(WorkflowCheck::Start(check)) => Some(check.updates.as_slice()),
                                _ => None,
                            },
                            heartbeat_timed_out,
                        );
                        if started_task && !new_state.history_admitted_updates.is_empty() {
                            // These entries can stay without a caller, so none may be
                            // made once the home's departure has cleared the others.
                            // An active home is held as it was at the commit, as for
                            // the close mark above.
                            let owner = shard_owner.read().expect("shard_owner lock poisoned");
                            if owner.is_active(shard_id) {
                                update_registry.send_by_event(
                                    shard_id,
                                    message.run_key,
                                    &new_state.history_admitted_updates,
                                );
                            }
                        }
                        if new_state.closed_at.is_some() {
                            // The run is durably closed; tear down its in-memory
                            // timeout/update tracking so background scanners can't
                            // fire spurious timeouts or strand update waiters
                            // against a run that can no longer transition.
                            workflow_timeout_tracking.remove(message.run_key);
                            wft_timeout_tracking.remove(message.run_key);
                            if had_nexus {
                                nexus_timeout_tracking.remove_all_for_run(message.run_key);
                                if let Some(broker) = &nexus_timeout_tracking.broker {
                                    broker.remove_run(message.run_key).await;
                                }
                            }
                            let continuing = close_continues_into_successor(&history_events);
                            update_registry.drain_for_run(message.run_key, continuing);
                            // A successor still holds the schedule slot. Only the
                            // committed end of the chain can wake a waiting start
                            // (service/worker/scheduler/activities.go:316-365 @ v1.32.0).
                            if !continuing {
                                shared.schedule_watchers.closed(new_state);
                            }
                        }
                        // A reply that leaves its task started answers nothing, and
                        // neither does one whose write was replaced by a termination
                        // (service/history/api/respondworkflowtaskcompleted/api.go:
                        // 510-513,673-710,768 @ v1.32.0).
                        let answers = message
                            .workflow_check
                            .as_ref()
                            .filter(|_| closes_started_task)
                            .and_then(WorkflowCheck::query_answers);
                        // Deletion terminates first (service/history/api/deleteworkflow/api.go:49-81
                        // @ v1.32.0). The ordinary close path would turn a buffered query
                        // into a direct offer before cleanup could clear it. Decide here,
                        // after the fenced commit, even if the delete caller has left.
                        if let Some(WorkflowCheck::Delete(deletion)) = &message.workflow_check {
                            deletion.terminated(message.run_key);
                        } else {
                            publisher.settle_queries(new_state, answers);
                        }
                    }
                    if reserved_start_has_direct_delivery(&committed_command) {
                        // A start that reserved a waiting poller will hand the
                        // first workflow task straight to that poller, so drop the
                        // broker-enqueue op to avoid scheduling the same WFT twice.
                        dispatch_ops
                            .retain(|op| !matches!(op, DispatchOp::EnqueueWorkflowTask { .. }));
                    }
                    // Only an applied commit has any, and an ordinary close has no other
                    // dispatch to publish.
                    if !outbound.is_empty()
                        && let Some(shard_id) = shard_id
                    {
                        publisher.announce_outbound(message.run_key, shard_id, outbound);
                    }
                    // Route from the state this activation just committed: the lane
                    // holds the run until the publish returns, so a reload would read
                    // the same routing fields back at the cost of a storage read on
                    // the run's critical path.
                    if !dispatch_ops.is_empty()
                        && let CommitResult::Applied { new_state } = &commit_result
                        && let Some(shard_id) = shard_id
                        && let Err(error) = publisher
                            .publish_committed(new_state, shard_id, &dispatch_ops)
                            .instrument(processing_span.clone())
                            .await
                    {
                        // Dispatch is a derived effect, not authority: a failed
                        // publish is logged but not fatal because the sweeper
                        // reconstructs dispatchable work from committed state.
                        tracing::warn!(?error, run_key = ?message.run_key, "failed to publish dispatch ops");
                    }
                    {
                        if let CommitResult::Applied { new_state } = &commit_result {
                            let shard_id =
                                shard_id.expect("applied transition has an execution home");
                            // Publication has installed schedule tracking. Only now
                            // expose any remaining deferred obligations to the scanner.
                            activity_tracking.refresh_eligibility(new_state, shard_id, clock.now());
                            if let Command::NexusOperationResolved(request) = &committed_command
                                && matches!(
                                    request.resolution,
                                    tokeira_kernel::NexusResolution::Completed { .. }
                                        | tokeira_kernel::NexusResolution::Failed { .. }
                                        | tokeira_kernel::NexusResolution::Canceled
                                        | tokeira_kernel::NexusResolution::CanceledWithFailure { .. }
                                        | tokeira_kernel::NexusResolution::CompletionReceived { .. }
                                        | tokeira_kernel::NexusResolution::TimedOut { .. }
                                )
                            {
                                nexus_timeout_tracking
                                    .remove(message.run_key, &request.operation_id);
                                // Completion or the operation timer can win before a
                                // worker answers, even with no dispatch to publish.
                                if let Some(broker) = &nexus_timeout_tracking.broker {
                                    broker
                                        .remove_operation(
                                            message.run_key,
                                            request.scheduled_event_id,
                                        )
                                        .await;
                                }
                            }
                            // Retry authority lives in durable operation discovery. Keep
                            // timeout tracking aligned with the original deadline while
                            // backing off, and replace schedule-to-start with the committed
                            // start-to-close anchor after an asynchronous start.
                            if let Command::NexusOperationResolved(request) = &committed_command
                                && matches!(
                                    request.resolution,
                                    tokeira_kernel::NexusResolution::AttemptFailed { .. }
                                        | tokeira_kernel::NexusResolution::Started { .. }
                                )
                                && let Some(op) = new_state
                                    .pending_nexus_operations
                                    .get(&request.operation_id)
                            {
                                nexus_timeout_tracking.insert(crate::nexus::NexusTimeoutEntry {
                                    timeouts: Some(crate::nexus::NexusTimeouts::from(op)),
                                    run_key: message.run_key,
                                    shard_id,
                                    operation_id: request.operation_id.clone(),
                                    scheduled_event_id: request.scheduled_event_id,
                                    scheduled_at: op.scheduled_at,
                                });
                            }
                        }
                        if let Some(effect) = successor_effect.take() {
                            match effect {
                                SuccessorEffect::Committed(committed) => {
                                    let CommittedSuccessor {
                                        state,
                                        mut dispatch,
                                        history,
                                    } = *committed;
                                    if let Some(command) = message.replacement.as_deref()
                                        && reserved_start_has_direct_delivery(command)
                                    {
                                        dispatch.retain(|op| {
                                            !matches!(op, DispatchOp::EnqueueWorkflowTask { .. })
                                        });
                                    }
                                    let home =
                                        shard_id.expect("paired close has an execution home");
                                    track_committed_run(
                                        &state,
                                        &history,
                                        home,
                                        workflow_timeout_tracking,
                                        wft_timeout_tracking,
                                    );
                                    // The replacing start may have started its first task for
                                    // a reserved poll. Select that task's updates now, as for
                                    // the run that this message names, before the hand-over.
                                    if let Some(command) = message.replacement.as_deref() {
                                        update_registry
                                            .commit_workflow_task(&state, command, None, false);
                                    }
                                    let published = if message.replacement_reply.is_some() {
                                        publisher.publish_committed(&state, home, &dispatch).await
                                    } else {
                                        publisher.publish(state.run_key, home, &dispatch).await
                                    };
                                    if let Err(error) = published {
                                        tracing::warn!(?error, run_key = ?state.run_key, "failed to publish successor dispatch");
                                    }
                                    activity_tracking.refresh_eligibility(
                                        &state,
                                        home,
                                        clock.now(),
                                    );
                                    // Move the committed image into the reply rather than
                                    // keeping extra inline state copies in the lane future.
                                    if message.replacement_reply.is_some() {
                                        replacement_state = Some(Box::new(state));
                                    }
                                }
                            }
                        }
                        if heartbeat_timed_out
                            && matches!(commit_result, CommitResult::Applied { .. })
                        {
                            // All durable and tracking effects precede this committed
                            // outcome. In particular, no successor response is built.
                            Err(crate::errors::WorkflowTaskHeartbeatTimedOut.into())
                        } else {
                            Ok(commit_result)
                        }
                    }
                }
                Err(error) => Err(error),
            };
            let reply = match breach {
                Some(breach) => Err(anyhow::Error::new(breach)),
                None => reply,
            };
            if let Some(reserved) = reserved_poller {
                let state = if message.replacement_reply.is_some() {
                    replacement_state.as_deref()
                } else if let Ok(CommitResult::Applied { new_state }) = &reply {
                    Some(new_state)
                } else {
                    None
                };
                hand_over_start_poller(publisher, shard_owner, state, reserved).await;
            }
            runtime_metrics::record_lane_processing_duration(
                command_type,
                processing_start.elapsed(),
            );
            if let Some(sender) = message.replacement_reply {
                let _ = sender.send(replacement_state);
            }
            if let Some(WorkflowCheck::Admission(admission)) = message.workflow_check {
                let run_has_update = match &reply {
                    Ok(result) => matches!(result, CommitResult::Applied { .. }),
                    Err(error) => crate::update::is_duplicate_update(error),
                };
                if run_has_update {
                    admission.keep();
                } else {
                    // Before the reply, so that the caller's next try finds no
                    // entry and admits the update.
                    drop(admission);
                }
            }
            let _ = message.reply_tx.send(reply);

            stop_draining
        });

        // Stop the activation on error so a failing command doesn't drag the
        // rest of the batch down.
        if stop_draining {
            break;
        }
    }
}

fn lane_processing_span(message: &LaneMessage, command_type: &'static str) -> tracing::Span {
    let origin_trace_id = message
        .trace_context
        .as_ref()
        .map(ChannelTraceContext::trace_id_hex)
        .unwrap_or_default();
    let origin_span_id = message
        .trace_context
        .as_ref()
        .map(ChannelTraceContext::span_id_hex)
        .unwrap_or_default();
    let span = tracing::info_span!(
        "lane.process",
        tokeira.lane_id = message.lane_id,
        tokeira.shard_id = tracing::field::Empty,
        tokeira.bundle_id = tracing::field::Empty,
        tokeira.run_key = %message.run_key.0,
        tokeira.command_type = command_type,
        tokeira.origin_trace_id = origin_trace_id.as_str(),
        tokeira.origin_span_id = origin_span_id.as_str(),
    );
    if let Some(context) = &message.trace_context {
        // The lane message is a direct causal hop. Rebuilding a remote parent
        // preserves W3C flags/tracestate without carrying subscriber-owned span
        // state through the bounded channel.
        let _ = span.set_parent(context.as_remote_parent());
    }
    span
}

#[cfg(test)]
async fn handle_message<K, R>(
    kernel: &K,
    repo: &R,
    shard_owner: &Arc<RwLock<ShardOwner>>,
    run_key: RunKey,
    command: Command,
    config: &LaneConfig,
    max_retries: u32,
) -> Result<(
    CommitResult,
    SmallVec<[DispatchOp; 4]>,
    SmallVec<[HistoryEvent; 1]>,
)>
where
    K: Kernel + Send + Sync + 'static,
    R: RunRepository + 'static,
{
    let mut cache = LaneCache::new(config);
    handle_message_with_cache(
        kernel,
        repo,
        shard_owner,
        &UpdateRegistry::new(),
        run_key,
        command,
        max_retries,
        &mut cache,
        &mut None,
        &tokeira_clock::SystemClock,
    )
    .await
    .map(|(result, dispatch, history, _, _)| (result, dispatch, history))
}

/// Bring the loaded state and the command up to date with the update requests
/// this node holds, immediately before the kernel applies the command: forget
/// the run's lost updates ([`tokeira_kernel::forget_lost_updates`]), and give an
/// update command the held requests' sizes, the in-flight payload limit's
/// operand.
///
/// This happens here because the lane applies a run's commands one at a time:
/// no update can be admitted, accepted or completed between this look at the
/// registry and the kernel's transition. A look taken before the command
/// reached the lane could miss an update admitted in between.
fn reconcile_held_updates(
    mut loaded: LoadedRun,
    mut command: Command,
    update_registry: &UpdateRegistry,
    run_key: RunKey,
) -> (LoadedRun, Command) {
    let LoadedRun::Existing(state) = &mut loaded else {
        return (loaded, command);
    };
    tokeira_kernel::forget_lost_updates(state, |update_id| {
        update_registry.contains_registered_update(run_key, update_id)
    });
    if let Command::AttachUpdateCallbacks { options, sent, .. } = &mut command {
        // Admission alone says nothing about worker delivery. Re-sample for
        // each OCC attempt so acceptance can win the race with this request.
        *sent = update_registry
            .sent_update_ids(run_key)
            .contains(&options.update_id);
    }
    if let Command::Update(request) = &mut command {
        request.in_flight_request_bytes = update_registry.held_request_bytes(
            run_key,
            &state.admitted_updates,
            &request.update_id,
        );
    }
    (loaded, command)
}

/// Run one command through the kernel and commit it, retrying the
/// load → apply → commit cycle on OCC conflict up to `max_retries`.
///
/// The retry loop reloads state on each conflict because the kernel is pure:
/// a correct transition must be recomputed against the state that actually
/// won the previous commit race, never replayed blindly. Returns the dispatch
/// ops and history events from the *committed* transition so the caller can
/// publish derived effects only after durability is established.
#[cfg(test)]
#[allow(clippy::too_many_arguments)]
async fn handle_message_with_cache<K, R, C>(
    kernel: &K,
    repo: &R,
    shard_owner: &Arc<RwLock<ShardOwner>>,
    update_registry: &UpdateRegistry,
    run_key: RunKey,
    command: Command,
    max_retries: u32,
    cache: &mut C,
    write_admission: &mut Option<crate::serving_gate::WritePermit>,
    clock: &dyn Clock,
) -> Result<(
    CommitResult,
    SmallVec<[DispatchOp; 4]>,
    SmallVec<[HistoryEvent; 1]>,
    SmallVec<[String; 4]>,
    bool,
)>
where
    K: Kernel + Send + Sync + 'static,
    R: RunRepository + 'static,
    C: ActivationCache,
{
    Box::pin(handle_message_with_successor(
        kernel,
        repo,
        shard_owner,
        update_registry,
        run_key,
        command,
        None,
        None,
        None,
        None,
        None,
        &mut None,
        max_retries,
        cache,
        write_admission,
        clock,
    ))
    .await
}

#[cfg(test)]
#[allow(clippy::too_many_arguments)]
async fn handle_message_with_successor<K, R, C>(
    kernel: &K,
    repo: &R,
    shard_owner: &Arc<RwLock<ShardOwner>>,
    update_registry: &UpdateRegistry,
    run_key: RunKey,
    command: Command,
    successor_plan: Option<&SuccessorPlan>,
    outbound: Option<&OutboundSubmission>,
    observed: Option<&ObservedSubmission>,
    activity_check: Option<&ActivityCheck>,
    workflow_check: Option<&WorkflowCheck>,
    successor_effect: &mut Option<SuccessorEffect>,
    max_retries: u32,
    cache: &mut C,
    write_admission: &mut Option<crate::serving_gate::WritePermit>,
    clock: &dyn Clock,
) -> Result<(
    CommitResult,
    SmallVec<[DispatchOp; 4]>,
    SmallVec<[HistoryEvent; 1]>,
    SmallVec<[String; 4]>,
    bool,
)>
where
    K: Kernel + Send + Sync + 'static,
    R: RunRepository + 'static,
    C: ActivationCache,
{
    Box::pin(handle_message_with_replacement(
        kernel,
        repo,
        shard_owner,
        update_registry,
        run_key,
        command,
        successor_plan,
        None,
        outbound,
        observed,
        activity_check,
        workflow_check,
        successor_effect,
        max_retries,
        cache,
        write_admission,
        clock,
        None,
    ))
    .await
    .map(LaneOutcome::into_effects)
}

// Empty SmallVecs still carry their inline history storage. Constructing these
// together keeps every refusal branch from adding another large poll-frame temporary.
fn without_commit_effects(
    result: CommitResult,
) -> (
    CommitResult,
    SmallVec<[DispatchOp; 4]>,
    SmallVec<[HistoryEvent; 1]>,
    SmallVec<[String; 4]>,
    bool,
) {
    (
        result,
        SmallVec::new(),
        SmallVec::new(),
        SmallVec::new(),
        false,
    )
}

// How a lane command ended. The polling frame of `handle_message_with_replacement`
// stays on the stack while the store commits, and a debug build gives each of
// its temporaries, returns and `?` conversions a slot of its own. Keeping this
// small, with the effects boxed, keeps those slots small; the effects tuple
// carries inline histories and is built once, after polling.
struct LaneOutcome {
    result: CommitResult,
    effects: Option<Box<CommitEffects>>,
}

// The committed transition's effects, cloned before its commit takes it.
struct CommitEffects {
    had_nexus: bool,
    nexus_metric: Option<runtime_metrics::NexusOperationMetric>,
    timer_due: Option<time::OffsetDateTime>,
    dispatch_ops: SmallVec<[DispatchOp; 4]>,
    history_events: SmallVec<[HistoryEvent; 1]>,
    activity_starts: SmallVec<[String; 4]>,
    // The activities that the commit removes from the run.
    activity_ends: Vec<String>,
    fabricated_activity_start: bool,
    heartbeat_timed_out: bool,
    // What the commit adds for the outbound driver.
    outbound: Vec<OutboundWork>,
}

// The successor's effects, cloned before the pair takes the successor.
struct SuccessorEffects {
    timer_due: Option<time::OffsetDateTime>,
    dispatch: SmallVec<[DispatchOp; 4]>,
    history: SmallVec<[HistoryEvent; 1]>,
}

impl LaneOutcome {
    fn bare(result: CommitResult) -> Self {
        Self {
            result,
            effects: None,
        }
    }

    fn into_effects(
        self,
    ) -> (
        CommitResult,
        SmallVec<[DispatchOp; 4]>,
        SmallVec<[HistoryEvent; 1]>,
        SmallVec<[String; 4]>,
        bool,
    ) {
        match self.effects {
            None => without_commit_effects(self.result),
            Some(effects) => {
                let CommitEffects {
                    dispatch_ops,
                    history_events,
                    activity_starts,
                    heartbeat_timed_out,
                    ..
                } = *effects;
                (
                    self.result,
                    dispatch_ops,
                    history_events,
                    activity_starts,
                    heartbeat_timed_out,
                )
            }
        }
    }
}

type StoreCommit<'a, T> =
    std::pin::Pin<Box<dyn std::future::Future<Output = Result<T>> + Send + 'a>>;

// The helpers below build an attempt's large values in their own frames, which
// leave the stack before the store is polled, and return boxes.

fn apply_attempt<K: Kernel>(
    kernel: &K,
    loaded: LoadedRun,
    command: &Command,
    update_registry: &UpdateRegistry,
    run_key: RunKey,
    transition_span: &tracing::Span,
) -> Result<Box<tokeira_kernel::Transition>> {
    let (loaded, mut attempt_command) =
        reconcile_held_updates(loaded, command.clone(), update_registry, run_key);
    if let (LoadedRun::Existing(state), Command::NexusOperationResolved(request)) =
        (&loaded, &mut attempt_command)
    {
        crate::nexus::prepare_callback(state, request)?;
    }
    transition_span.in_scope(|| {
        kernel
            .apply(loaded, attempt_command)
            .map(Box::new)
            .map_err(|reject| anyhow::Error::new(KernelRejected(reject)))
    })
}

fn commit_effects(
    transition: &tokeira_kernel::Transition,
    command: &Command,
    nexus_metric: Option<runtime_metrics::NexusOperationMetric>,
    had_nexus: bool,
    outbound: Vec<OutboundWork>,
) -> Box<CommitEffects> {
    Box::new(CommitEffects {
        had_nexus,
        nexus_metric,
        timer_due: crate::scanner::earliest_timer_write(&transition.timer_ops),
        dispatch_ops: transition.dispatch_ops.clone(),
        history_events: transition.history_events.clone(),
        activity_starts: newly_started_activity_ids(&transition.activity_ops),
        activity_ends: transition
            .activity_ops
            .iter()
            .filter_map(|op| match op {
                ActivityOp::Delete { activity_id } => Some(activity_id.clone()),
                ActivityOp::Upsert(_) => None,
            })
            .collect(),
        // Use the final attempted transition, not a pre-lane read or emitted
        // history: OCC may observe a real start, and fabricated events may buffer.
        fabricated_activity_start: matches!(command, Command::ActivityCompletedById(_))
            && transition.activity_ops.iter().any(|op| {
                matches!(op,
            ActivityOp::Upsert(activity) if activity.started_event_id.is_some())
            }),
        heartbeat_timed_out: transition.workflow_task_heartbeat_timed_out,
        outbound,
    })
}

// What `transition` adds for the outbound driver, with the start of a `successor` that the
// store keeps with it. The kernel took the image that the command applied to, and a close
// needs that image's children, so take it from the cache again. If it isn't there any
// more, name nothing: the round finds the rows.
fn outbound_work<C: ActivationCache>(
    transition: &tokeira_kernel::Transition,
    successor: Option<&StartRequest>,
    had_children: bool,
    cache: &mut C,
    home: ShardId,
    shard_owner: &RwLock<ShardOwner>,
) -> Vec<OutboundWork> {
    let before = if had_children && !transition.next_state.is_open() {
        match cache.get(transition.next_state.run_key) {
            Some(LoadedRun::Existing(state)) if state.transition_seq == transition.expected_seq => {
                Some(state)
            }
            _ => return Vec::new(),
        }
    } else {
        None
    };
    added_by(before.as_ref(), transition, successor, home, shard_owner)
}

fn boxed_successor_start(
    transition: &tokeira_kernel::Transition,
    successor_plan: Option<&SuccessorPlan>,
    successor_now: time::OffsetDateTime,
) -> Result<Option<Box<StartRequest>>> {
    Ok(build_successor_start(transition, successor_plan, successor_now)?.map(Box::new))
}

fn apply_successor<K: Kernel>(
    kernel: &K,
    replacement: Option<&Command>,
    successor_start: Option<&StartRequest>,
    expiration: Option<time::OffsetDateTime>,
) -> Result<Box<tokeira_kernel::Transition>> {
    // Replacing a running execution starts a separate chain.
    match replacement {
        Some(command) => kernel.apply(LoadedRun::Absent, command.clone()),
        None => kernel.start_successor(
            successor_start.expect("successor start prepared").clone(),
            expiration,
        ),
    }
    .map(Box::new)
    .map_err(|reject| anyhow::Error::new(KernelRejected(reject)))
}

fn successor_effects(successor: &tokeira_kernel::Transition) -> Box<SuccessorEffects> {
    Box::new(SuccessorEffects {
        timer_due: crate::scanner::earliest_timer_write(&successor.timer_ops),
        dispatch: successor.dispatch_ops.clone(),
        history: successor.history_events.clone(),
    })
}

fn committed_successor(state: WorkflowState, effects: Box<SuccessorEffects>) -> SuccessorEffect {
    let SuccessorEffects {
        dispatch, history, ..
    } = *effects;
    SuccessorEffect::Committed(Box::new(CommittedSuccessor {
        state,
        dispatch,
        history,
    }))
}

// The closing transition is cloned here and the successor moved here, so
// neither is copied through the polling frame.
fn pair_commit<'a, R: RunRepository + 'static>(
    repo: &'a R,
    run_key: RunKey,
    closing: &tokeira_kernel::Transition,
    successor: Box<tokeira_kernel::Transition>,
    outbound: Option<&OutboundSubmission>,
    fence: &tokeira_storage::WriteFence,
) -> StoreCommit<'a, PairCommitResult> {
    let successor = *successor;
    let successor_run_key = successor.next_state.run_key;
    match outbound {
        Some(submission) => repo.commit_outbound_transition_pair(
            run_key,
            closing.clone(),
            successor_run_key,
            successor,
            submission.authority,
            submission.source_fence.clone(),
            fence.clone(),
        ),
        None => repo.commit_transition_pair(
            run_key,
            closing.clone(),
            successor_run_key,
            successor,
            fence.clone(),
        ),
    }
}

fn single_commit<'a, R: RunRepository + 'static>(
    repo: &'a R,
    run_key: RunKey,
    execution_home_bundle: ShardId,
    transition: Box<tokeira_kernel::Transition>,
    outbound: Option<&OutboundSubmission>,
    fence: tokeira_storage::WriteFence,
) -> StoreCommit<'a, CommitResult> {
    match outbound {
        Some(submission) => repo.commit_outbound_transition(
            run_key,
            *transition,
            submission.authority,
            submission.source_fence.clone(),
            fence,
        ),
        None => {
            repo.commit_transition_for_bundle(run_key, execution_home_bundle, *transition, fence)
        }
    }
}

fn successor_fallback<'a, R: RunRepository + 'static>(
    repo: &'a R,
    run_key: RunKey,
    transition: Box<tokeira_kernel::Transition>,
    start: Box<StartRequest>,
    fence: tokeira_storage::WriteFence,
) -> StoreCommit<'a, CommitResult> {
    repo.commit_successor_fallback(run_key, *transition, start, fence)
}

/// Read the run into the lane's cache. The registry learns from it, because this is what
/// follows a commit whose answer was lost, before the kernel or a task's end looks at the
/// updates again.
///
/// The cache doesn't keep what is read while such a commit can still be applied.
async fn read_from_store<R, C>(
    repo: &R,
    shard_owner: &Arc<RwLock<ShardOwner>>,
    cache: &mut C,
    update_registry: &UpdateRegistry,
    run_key: RunKey,
) -> Result<LoadedRun>
where
    R: RunRepository + 'static,
    C: ActivationCache,
{
    // Before the read: it can end after the commit was found, with the state before it.
    let unsettled = is_unsettled(shard_owner, run_key);
    let loaded = tokeira_storage::read_probe::scope(
        "execution-owner/lane-cache-or-retry",
        repo.load_run(run_key),
    )
    .await?;
    if let LoadedRun::Existing(state) = &loaded {
        update_registry.learn(state);
    }
    // In any case the activation has to learn of which generation its image is.
    cache.insert(run_key, loaded.clone());
    if unsettled {
        cache.evict(run_key);
    }
    Ok(loaded)
}

/// See [`LostAnswers::unsettled`](crate::lost_answers::LostAnswers::unsettled).
fn is_unsettled(shard_owner: &RwLock<ShardOwner>, run_key: RunKey) -> bool {
    let owner = shard_owner.read().expect("shard owner lock poisoned");
    owner.lost_answers.unsettled(run_key)
}

// Ownership, command guards and derived effects share this fenced write boundary.
// Callers box this future: its state holds the attempt's transitions.
#[allow(clippy::too_many_arguments)]
async fn handle_message_with_replacement<K, R, C>(
    kernel: &K,
    repo: &R,
    shard_owner: &Arc<RwLock<ShardOwner>>,
    update_registry: &UpdateRegistry,
    run_key: RunKey,
    command: Command,
    successor_plan: Option<&SuccessorPlan>,
    replacement: Option<&Command>,
    outbound: Option<&OutboundSubmission>,
    observed: Option<&ObservedSubmission>,
    activity_check: Option<&ActivityCheck>,
    workflow_check: Option<&WorkflowCheck>,
    successor_effect: &mut Option<SuccessorEffect>,
    max_retries: u32,
    cache: &mut C,
    write_admission: &mut Option<crate::serving_gate::WritePermit>,
    clock: &dyn Clock,
    reply: Option<&oneshot::Sender<Result<CommitResult>>>,
) -> Result<LaneOutcome>
where
    K: Kernel + Send + Sync + 'static,
    R: RunRepository + 'static,
    C: ActivationCache,
{
    if matches!(command, Command::Reset(_)) {
        return Err(
            crate::KernelRejected(tokeira_kernel::Reject::ResetConstraintViolation {
                reason: "reset must use the atomic runtime reset coordinator".into(),
            })
            .into(),
        );
    }
    // Start timing is frozen across OCC retries, independently of the retry/cron
    // delay evaluation clock carried in the plan (see successor::build_successor_start).
    let successor_now = clock.now();
    let mut attempts = 0u32;
    let mut original_acquisition = outbound
        .map(|submission| &submission.attempt)
        .or_else(|| observed.map(|submission| &submission.attempt))
        .map(|attempt| (attempt.acquisition.clone(), attempt.fence.clone()));
    // A start is for the poll that waits for its answer. Committed for nobody, it would
    // keep the task from every worker until its start-to-close timeout. In v1.32.0 a start
    // that waits for the workflow ends with its poll as well
    // (service/history/workflow/cache/cache.go:327-357 @ v1.32.0). Every other command
    // counts whether or not its caller still waits.
    let start_reply = reply.filter(|_| matches!(command, Command::WorkflowTaskStarted(_)));
    let nobody_waits = || start_reply.is_some_and(oneshot::Sender::is_closed);
    loop {
        if nobody_waits() {
            break;
        }
        let transition_span = tracing::info_span!(
            "kernel.transition",
            command_type = command_type_name(&command),
            run_key = %run_key.0,
            tokeira.run_id = tracing::field::Empty,
            tokeira.workflow_type = tracing::field::Empty,
            tokeira.transition_number = tracing::field::Empty,
            transition_seq = tracing::field::Empty,
        );
        cache.synchronize_generation(shard_owner);
        // Whether this turn's image came from the cache, not from the store.
        let mut cached = true;
        let mut loaded = match cache.get(run_key) {
            Some(loaded)
                if !matches!(activity_check, Some(ActivityCheck::Timeout(check))
                    if check.predates_observation(&loaded)) =>
            {
                loaded
            }
            _ => {
                cached = false;
                read_from_store(repo, shard_owner, cache, update_registry, run_key).await?
            }
        };
        // A replacement must re-resolve a displaced or closed incumbent at the
        // facade. Reapplying terminate to it would turn a pointer race into a
        // false kernel refusal (startworkflow/api.go:556-562 @ v1.32.0).
        if replacement.is_some()
            && !matches!(&loaded, LoadedRun::Existing(state) if state.status.is_open())
        {
            cache.evict(run_key);
            return Ok(LaneOutcome::bare(CommitResult::Conflict {
                reason: "replacement incumbent changed".into(),
            }));
        }
        let (namespace, workflow) = match (&loaded, &command) {
            (LoadedRun::Existing(state), _) => (state.namespace_id, state.workflow_id.clone()),
            (LoadedRun::Absent, Command::Start(start)) => {
                (start.namespace_id, start.workflow_id.clone())
            }
            (LoadedRun::Absent, Command::StartAndUpdate(request)) => (
                request.start.namespace_id,
                request.start.workflow_id.clone(),
            ),
            (LoadedRun::Absent, Command::SignalWithStart(start)) => {
                (start.namespace_id, start.workflow_id.clone())
            }
            _ => {
                return Err(anyhow::Error::new(KernelRejected(
                    tokeira_kernel::Reject::MissingRun,
                )));
            }
        };
        let execution_home_bundle = {
            let owner = shard_owner.read().expect("shard owner lock poisoned");
            execution_home_bundle(
                namespace.0.as_bytes(),
                workflow.0.as_bytes(),
                owner.shard_count(),
            )
        };
        if original_acquisition.is_none() {
            let owner = shard_owner.read().expect("shard owner lock poisoned");
            // The home can leave this node after its command was accepted here.
            // That is the refusal `admit` gives below, not a conflict: the
            // caller has to find the new owner, and trying again here cannot
            // succeed.
            let Some(acquisition) = owner.acquisition(execution_home_bundle) else {
                return Err(crate::NotShardOwner::local(
                    execution_home_bundle,
                    tokeira_types::ShardEpoch::ZERO,
                )
                .into());
            };
            let fence = owner.fence_at(execution_home_bundle, acquisition.epoch);
            original_acquisition = Some((acquisition, fence));
        }
        if write_admission.is_none() {
            *write_admission =
                crate::serving_gate::admit(shard_owner, execution_home_bundle).await?;
        }
        let (acquisition, fence) = original_acquisition
            .as_ref()
            .expect("acquisition selected above");
        crate::serving_gate::validate(shard_owner, acquisition)?;
        anyhow::ensure!(
            acquisition.shard_id == execution_home_bundle,
            "outbound destination home mismatch"
        );
        if let Some(submission) = outbound {
            submission.attempt.validate(shard_owner)?;
        }
        let fence = fence.clone();
        // A reset may publish while this command waits for the home barrier.
        // Refresh after admission, before applying the kernel: stale state can
        // otherwise return a false no-op or rejection without any OCC check.
        if cache.synchronize_generation(shard_owner) {
            cached = false;
            loaded = read_from_store(repo, shard_owner, cache, update_registry, run_key).await?;
        }
        if let Some(observed) = observed {
            observed.attempt.validate(shard_owner)?;
            if !matches!(&loaded, LoadedRun::Existing(state)
            if state.transition_seq == observed.sequence && state.run_id == observed.run_id)
            {
                // A cache predating a direct activity start is also obsolete.
                // Recompute the decision outside the lane from a fresh read.
                cache.evict(run_key);
                return Ok(LaneOutcome::bare(CommitResult::Conflict {
                    reason: "observed run image changed".into(),
                }));
            }
        }
        if let Some(ActivityCheck::Timeout(check)) = activity_check
            && let Err(error) = check.validate(&loaded)
        {
            // This rejected image may itself have been superseded. Evict it
            // before the scanner reloads. Successful validation is fenced by
            // the transition sequence; OCC conflicts reload and revalidate.
            cache.evict(run_key);
            return Err(error.into());
        }
        if let Some(ActivityCheck::Response(check)) = activity_check
            && check.validate(&loaded).is_err()
        {
            // Activity starts and retries commit outside the lane, so a cached
            // image may predate the attempt this response answers. Only the
            // stored state refuses a response. A check that passes is fenced by
            // the transition sequence; an OCC conflict reloads and rechecks.
            cached = false;
            loaded = read_from_store(repo, shard_owner, cache, update_registry, run_key).await?;
            check.validate(&loaded)?;
        }
        // A closed cancel succeeds without advancing even the transition
        // sequence (service/history/api/requestcancelworkflow/api.go:44-53 @ v1.32.0).
        // Return this image so the caller can distinguish that no-op from
        // cancelling an open run. Outbound delivery still needs its receipt.
        if matches!(command, Command::Cancel(_))
            && outbound.is_none()
            && observed.is_none()
            && let LoadedRun::Existing(state) = &loaded
            && !state.is_open()
        {
            return Ok(LaneOutcome::bare(CommitResult::Applied {
                new_state: state.clone(),
            }));
        }
        let command = &command;
        if let Some(check) = workflow_check
            && let Err(error) = check.validate(&loaded, command)
        {
            cache.evict(run_key);
            if cached && !matches!(check, WorkflowCheck::Start(_)) {
                continue;
            }
            return Err(error);
        }
        let processing_span = tracing::Span::current();
        processing_span.record("tokeira.shard_id", execution_home_bundle.0);
        processing_span.record("tokeira.bundle_id", execution_home_bundle.0);
        // Recording a new signal backlink, or resolving a buffered one at a
        // flush, needs the image the command applied to, and both happen only
        // while the override is on. Keep the image only then, so the usual
        // commit takes no extra state copy.
        let backlink_previous = crate::signal_backlinks::enabled().then(|| loaded.clone());
        let had_nexus =
            matches!(&loaded, LoadedRun::Existing(run) if !run.pending_nexus_operations.is_empty());
        let had_children = matches!(&loaded, LoadedRun::Existing(run) if !run.children.is_empty());
        let nexus_metric = runtime_metrics::NexusOperationMetric::for_attempt(&loaded, command);
        let mut transition = match apply_attempt(
            kernel,
            loaded,
            command,
            update_registry,
            run_key,
            &transition_span,
        ) {
            Ok(transition) => transition,
            // A refusal writes nothing, so no sequence check tells a cached
            // image from the stored state. A response refused on a cached image
            // is judged again on the stored state, where the attempt check
            // comes first, as it does under v1.32.0's workflow lock
            // (service/history/api/respondactivitytaskcanceled/api.go:81-88 @ v1.32.0).
            //
            // A worker's workflow-task reply is judged the same way. A node that
            // lost the home without noticing keeps the images it cached, and the
            // task its new owner started is not in them. Refusing from such an
            // image would tell the worker that its task is gone. On the stored
            // state the reply is accepted instead, and its fenced commit finds
            // the lost lease. v1.32.0 compares the token's shard clock for this,
            // and reloads an image that is behind the token
            // (service/history/api/consistency_checker.go:201-226,
            // service/history/api/respondworkflowtaskcompleted/api.go:132-144 @ v1.32.0).
            Err(_)
                if cached
                    && (matches!(activity_check, Some(ActivityCheck::Response(_)))
                        || is_workflow_task_reply(command)) =>
            {
                cache.evict(run_key);
                continue;
            }
            Err(error) => return Err(error),
        };
        // Check the exact image each OCC attempt would commit. Neither
        // command changes parentage. Signal validation comes first and a
        // closed cancel succeeds even for an unrelated sender. An open
        // duplicate cancel still needs the same parent. Refuse before any
        // effects or receipt can escape (service/history/api/signalworkflow/api.go:45-85
        // and service/history/api/requestcancelworkflow/api.go:46-79 @ v1.32.0).
        if let Some((workflow, run)) = outbound.and_then(|s| s.required_parent.as_ref())
            && transition.next_state.is_open()
            && (transition.next_state.parent_workflow_id.as_ref() != Some(workflow)
                || transition.next_state.parent_run_id != Some(*run))
        {
            if cached {
                cache.evict(run_key);
                continue;
            }
            return Err(KernelRejected(tokeira_kernel::Reject::MissingRun).into());
        }
        // The backlinks join the transition before its fenced commit: they are
        // part of the run's image, never a side map.
        crate::signal_backlinks::record(repo, backlink_previous.as_ref(), command, &mut transition)
            .await?;
        // The store checks the commit's growth against these limits and writes
        // nothing of a commit over one (`run-growth-limits`).
        transition.growth_limits = Some(crate::run_growth::run_growth_limits());
        match workflow_check {
            Some(WorkflowCheck::Create(seen)) => transition.current_run_seen = Some(*seen),
            // The store looks for this record in the commit's own transaction, so
            // of two copies of the signal only one is applied. Nothing about the
            // run is read again when another commit comes between.
            Some(WorkflowCheck::SignalRecord(id)) => {
                for op in &mut transition.request_dedupe_ops {
                    op.request_id = id.clone();
                }
            }
            _ => {}
        }
        transition_span.record("tokeira.run_id", transition.next_state.run_id.0.to_string());
        transition_span.record(
            "tokeira.workflow_type",
            transition.next_state.workflow_type.0.as_str(),
        );
        transition_span.record(
            "tokeira.transition_number",
            transition.next_state.transition_seq.0 as i64,
        );
        transition_span.record(
            "transition_seq",
            transition.next_state.transition_seq.0 as i64,
        );
        if transition.is_noop() && outbound.is_none() && observed.is_none() {
            // A no-op has no commit fence. Verify an inferred version on a
            // fresh image before returning success for an unchanged pin.
            if cached
                && matches!(
                    workflow_check,
                    Some(WorkflowCheck::Options {
                        inferred_at: Some(_),
                        ..
                    })
                )
            {
                cache.evict(run_key);
                continue;
            }
            // A state-equivalent options update is linearized by this lane
            // load/apply turn but has no durable write set. Temporal returns
            // `Noop=true` without persisting mutable state in the equivalent
            // lease-protected path (`updateworkflowoptions/api.go @ v1.32.0`).
            // Ownership was checked above, so returning the authoritative
            // loaded state cannot bypass shard routing or a fencing decision.
            return Ok(LaneOutcome::bare(CommitResult::Applied {
                new_state: transition.next_state,
            }));
        }
        let mut effects = commit_effects(
            &transition,
            command,
            nexus_metric,
            had_nexus,
            outbound_work(
                &transition,
                None,
                had_children,
                cache,
                execution_home_bundle,
                shard_owner,
            ),
        );

        let successor_start = if replacement.is_none() && outbound.is_none() {
            boxed_successor_start(&transition, successor_plan, successor_now)?
        } else {
            None
        };
        // The last look, with nothing awaited between it and the commit. A commit under way
        // is never dropped: it may have landed, and its timeout is tracked only after it.
        if nobody_waits() {
            break;
        }
        let written = transition.next_state.transition_seq;
        let unchanged = transition.is_noop();
        let mut new_run = None;
        let mut timer_due = effects.timer_due;
        // The scanner hears of the commit's timers while the commit waits for its answer. The
        // new run of a pair can have another lane, where its timer fires meanwhile. A timer of
        // this run is queued behind the commit, but at its own time: it keeps its place before
        // what is queued later, and history says when it was due.
        let (timers, lost_answers) = {
            let owner = shard_owner.read().expect("shard owner lock poisoned");
            (owner.timer_wake.clone(), owner.lost_answers.clone())
        };
        let commit_result = if replacement.is_some() || successor_start.is_some() {
            // Temporal rejects a completion whose new run cannot be set up:
            // workflow_task_completed_handler.go:1137-1146, 1466-1481 @ v1.32.0.
            // Replacements have the same all-or-none boundary
            // (service/history/api/startworkflow/api.go:496-563 and
            // signalwithstartworkflow/signal_with_start_workflow.go:217-238 @
            // v1.32.0). Apply before committing either run, so rejection cannot
            // strand a close.
            let expiration = transition
                .next_state
                .execution_expiration(successor_plan.and_then(SuccessorPlan::recorded_expiration));
            let mut successor =
                apply_successor(kernel, replacement, successor_start.as_deref(), expiration)?;
            // A signal-with-start replacement authors its signal in the new run.
            crate::signal_backlinks::record_new_run(&mut successor);
            successor.growth_limits = transition.growth_limits;
            let started = &successor.next_state;
            new_run = Some((started.run_key, started.transition_seq));
            let successor_effects = successor_effects(&successor);
            timer_due = timer_due
                .into_iter()
                .chain(successor_effects.timer_due)
                .min();
            // Select the boxed store future before awaiting it. Each pair
            // result owns two inline states; separate await branches would
            // retain extra large result temporaries on the polling stack.
            let pair = pair_commit(repo, run_key, &transition, successor, outbound, &fence);
            let pair = timers.until_answered(execution_home_bundle, timer_due, clock, pair);
            match pair.await {
                Err(error) => Err(error),
                Ok(PairCommitResult::Applied {
                    closing_state,
                    successor_state,
                }) => {
                    *successor_effect =
                        Some(committed_successor(successor_state, successor_effects));
                    Ok(CommitResult::Applied {
                        new_state: closing_state,
                    })
                }
                Ok(PairCommitResult::Conflict { reason }) => {
                    if replacement.is_some() {
                        // The facade must re-resolve the workflow ID; retrying
                        // this incumbent cannot recover a moved current pointer.
                        cache.evict(run_key);
                        return Ok(LaneOutcome::bare(CommitResult::Conflict { reason }));
                    }
                    Ok(CommitResult::Conflict { reason })
                }
                Ok(PairCommitResult::Duplicate) => Ok(CommitResult::Duplicate),
                Ok(PairCommitResult::SizeRefused) => {
                    // The refused pair wrote nothing, so the new run has no timer yet.
                    timer_due = effects.timer_due;
                    new_run = None;
                    let alone = if replacement.is_some() {
                        // This is the sole replacement fallback: commit the terminate
                        // here, then let the facade start after the old run's close
                        // effects.
                        // For an outbound child, a size refusal wrote neither run:
                        // the legacy terminate keeps the source guard, and
                        // discovery creates the child on its next attempt.
                        single_commit(
                            repo,
                            run_key,
                            execution_home_bundle,
                            transition,
                            outbound,
                            fence,
                        )
                    } else {
                        // The store keeps the new run's start with the close. That takes
                        // room, so the children's rows may no longer fit beside it.
                        let start = successor_start.expect("continuation has a start request");
                        effects.outbound = outbound_work(
                            &transition,
                            Some(&start),
                            had_children,
                            cache,
                            execution_home_bundle,
                            shard_owner,
                        );
                        successor_fallback(repo, run_key, transition, start, fence)
                    };
                    timers
                        .until_answered(execution_home_bundle, timer_due, clock, alone)
                        .await
                }
            }
        } else {
            let span = if outbound.is_some() {
                tracing::Span::none()
            } else {
                storage_commit_span(
                    execution_home_bundle,
                    "commit_transition_for_bundle",
                    attempts,
                )
            };
            let commit = single_commit(
                repo,
                run_key,
                execution_home_bundle,
                transition,
                outbound,
                fence,
            )
            .instrument(span);
            timers
                .until_answered(execution_home_bundle, timer_due, clock, commit)
                .await
        };
        let may_be_written = crate::errors::may_be_written(&commit_result);
        // Nobody else tells the scanner of these timers. An error can hide a commit that was
        // applied, and announcing a timer that isn't there costs one look.
        if let Some(due) = timer_due
            && may_be_written
            && !matches!(
                &commit_result,
                Ok(CommitResult::Conflict { .. } | CommitResult::CurrentExecutionConflict { .. })
            )
        {
            timers.changed(execution_home_bundle, due);
        }
        if commit_result.is_err() && may_be_written {
            // The cached image may be behind the store now. The kernel would refuse the
            // new timer on it as unknown, and a refusal reads nothing again. After a
            // refusal that certainly wrote nothing the image is still right, and the
            // termination of a run over its limit must not depend on another read.
            //
            // A loop of its own finds the commit's timeouts. The runs are noted before the
            // image goes, so that no lookup keeps an older one from here on.
            //
            // A commit that changes nothing has lost nothing. Its note would take the place of
            // the one for an earlier commit, which the store can still apply, and the next look
            // would end the search for that one.
            let changed = (!unchanged).then_some((run_key, written));
            lost_answers.note([changed, new_run].into_iter().flatten(), acquisition);
            cache.evict(run_key);
        }
        match commit_result.map_err(|error| crate::errors::lease_loss(error, shard_owner))? {
            CommitResult::Applied { new_state } => {
                if effects.fabricated_activity_start {
                    runtime_metrics::record_activity_task_started(
                        tokeira_observability::OutcomeLabel::Success,
                    );
                }
                // Since the store compared the number of an unchanged run, a commit without an
                // answer can have been applied and found. This image is then too old to keep.
                if !unchanged {
                    cache.insert(run_key, LoadedRun::Existing(new_state.clone()));
                }
                if attempts > 0 {
                    storage_metrics::record_dsql_retry(
                        tokeira_observability::StorageOperationLabel::CommitTransitionForBundle,
                        RetryOutcomeLabel::Success,
                    );
                }
                runtime_metrics::record_transition_committed(
                    &new_state.namespace_id.0.to_string(),
                    command_type_name(command),
                );
                runtime_metrics::record_commands_processed(command_type_name(command));
                for event in &effects.history_events {
                    runtime_metrics::record_events_emitted(history_event_type_name(event), 1);
                }
                // Only this branch persisted a change. The no-op path also
                // returns Applied, and an edge reload can see another writer.
                // Eligibility belongs to the request, the target to the merge
                // (service/history/api/updateworkflowoptions/api.go:85-107,123-125 @ v1.32.0).
                if let Some(WorkflowCheck::Options {
                    reactivation: Some(attempt),
                    ..
                }) = workflow_check
                {
                    let (registry, reactivation) = attempt.as_ref();
                    registry.reactivate_override(
                        new_state.namespace_id,
                        new_state.versioning_override(),
                        *reactivation,
                    );
                }
                return Ok(LaneOutcome {
                    result: CommitResult::Applied { new_state },
                    effects: Some(effects),
                });
            }
            CommitResult::Duplicate => {
                return Ok(LaneOutcome::bare(CommitResult::Duplicate));
            }
            CommitResult::CurrentExecutionConflict {
                existing_run_key,
                existing_open,
                request_ids,
            } => {
                // A current-execution conflict is terminal, not a stale-base OCC
                // collision: retrying re-runs the same losing start forever (this
                // is the old `lane OCC retry exhausted` bug). Propagate it up so
                // the start path resolves it by the request's conflict policy.
                return Ok(LaneOutcome::bare(CommitResult::CurrentExecutionConflict {
                    existing_run_key,
                    existing_open,
                    request_ids,
                }));
            }
            CommitResult::Conflict { reason } => {
                // A conflict means our loaded base state was stale relative to
                // what storage committed. Evict so the retry reloads fresh
                // state and re-runs the kernel against it — retrying against the
                // cached (losing) base would just conflict again.
                cache.evict(run_key);
                runtime_metrics::record_occ_retry(RetryOutcomeLabel::Retry);
                if attempts >= max_retries {
                    runtime_metrics::record_occ_retry(RetryOutcomeLabel::Exhausted);
                    storage_metrics::record_dsql_retry(
                        tokeira_observability::StorageOperationLabel::CommitTransitionForBundle,
                        RetryOutcomeLabel::Exhausted,
                    );
                    mark_error_biased_sample(ErrorBiasedSamplingReason::OccRetryExhausted);
                    tracing::warn!(?run_key, conflicts = attempts + 1, %reason,
                    "lane OCC retry exhausted");
                    return Err(ConflictsExhausted { write: "lane" }.into());
                }
                attempts += 1;
            }
        }
    }
    tracing::debug!(
        run_key = %run_key.0,
        "the poll of a workflow task went away, so its start isn't committed"
    );
    // Not an error, which would end the run's turn. Its next command is often the start for
    // the poll that has the task now.
    Ok(LaneOutcome::bare(CommitResult::Conflict {
        reason: "nobody waits for this start of a workflow task".into(),
    }))
}

// Lane-owned starts are completion starts: scheduling emits an unstarted upsert
// before the shared start mutation emits its started upsert. Ordinary starts
// commit outside the lane and own their tracking. Matching that pair avoids both
// a scan of every running activity and refreshing an existing start's clocks when
// another upsert changes its options or cancellation bit. No history event is
// required, so transient retry-policy starts are included.
fn newly_started_activity_ids(ops: &[ActivityOp]) -> SmallVec<[String; 4]> {
    let mut unstarted = HashSet::new();
    let mut started = SmallVec::new();
    for op in ops {
        if let ActivityOp::Upsert(activity) = op {
            let incarnation = (activity.activity_id.as_str(), activity.schedule_event_id);
            if activity.started_at.is_none() {
                unstarted.insert(incarnation);
            } else if unstarted.remove(&incarnation) {
                started.push(activity.activity_id.clone());
            }
        }
    }
    started
}

fn storage_commit_span(
    execution_home_bundle: tokeira_types::ShardId,
    operation: &'static str,
    occ_retries: u32,
) -> tracing::Span {
    tracing::info_span!(
        "storage.commit",
        tokeira.storage_operation = operation,
        tokeira.dsql_class = "commit",
        tokeira.occ_retries = occ_retries,
        tokeira.bundle_id = execution_home_bundle.0,
    )
}

/// A kernel [`Reject`](tokeira_kernel::Reject) crossing the lane boundary.
///
/// Display is identical to the old stringified form ("kernel rejected
/// command: …") so every existing string matcher keeps working, while the
/// typed reject stays downcastable — the completion path needs
/// [`tokeira_kernel::Reject::InvalidCommandAttributes`] to run v1.32.0's
/// fail-the-WFT-then-error contract.
#[derive(Debug, thiserror::Error)]
#[error("kernel rejected command: {0}")]
pub struct KernelRejected(pub tokeira_kernel::Reject);

fn command_type_name(command: &Command) -> &'static str {
    match command {
        Command::Start(_) => "Start",
        Command::SignalWithStart(_) => "SignalWithStart",
        Command::StartAndUpdate(_) => "StartAndUpdate",
        Command::Update(_) => "Update",
        Command::AttachUpdateCallbacks { .. } => "AttachUpdateCallbacks",
        Command::Signal(_) => "Signal",
        Command::Cancel(_) => "Cancel",
        Command::Terminate(_) => "Terminate",
        Command::ResetSticky(_) => "ResetSticky",
        Command::TerminateOnWorkflowTaskFailed(_) => "TerminateOnWorkflowTaskFailed",
        Command::Reset(_) => "Reset",
        Command::PauseWorkflow(_) => "PauseWorkflow",
        Command::UnpauseWorkflow(_) => "UnpauseWorkflow",
        Command::UpdateActivityOptions(_) => "UpdateActivityOptions",
        Command::PauseActivity(_) => "PauseActivity",
        Command::UnpauseActivity(_) => "UnpauseActivity",
        Command::ResetActivity(_) => "ResetActivity",
        Command::UpdateExecutionOptions(_) => "UpdateExecutionOptions",
        Command::WorkflowExecutionTimedOut(_) => "WorkflowExecutionTimedOut",
        Command::WorkflowTaskStarted(_) => "WorkflowTaskStarted",
        Command::StartDeploymentTransition(_) => "StartDeploymentTransition",
        Command::WorkflowTaskCompleted(_)
        | Command::WorkflowTaskCompletedWithCron { .. }
        | Command::WorkflowTaskCompletedWithRetry { .. } => "WorkflowTaskCompleted",
        Command::WorkflowTaskFailed(_) | Command::WorkflowTaskCompletionFailed(_) => {
            "WorkflowTaskFailed"
        }
        Command::WorkflowTaskTimedOut(_) => "WorkflowTaskTimedOut",
        Command::ActivityResolved(_) => "ActivityResolved",
        Command::ActivityCompletedById(_) => "ActivityResolved",
        Command::ChildStartConfirmed(_) => "ChildStartConfirmed",
        Command::ParentChildStartRecorded(_) => "ParentChildStartRecorded",
        Command::ChildResolved(_) | Command::ChildResolvedV2 { .. } => "ChildResolved",
        Command::ExternalSignalResolved(_) | Command::ExternalSignalResolvedV2 { .. } => {
            "ExternalSignalResolved"
        }
        Command::ExternalCancelResolved(_) | Command::ExternalCancelResolvedV2 { .. } => {
            "ExternalCancelResolved"
        }
        Command::NexusOperationResolved(_) => "NexusOperationResolved",
        Command::NexusDeliveryStopped { .. } => "NexusDeliveryStopped",
        Command::ForgetLostWorkflowTask { .. } => "ForgetLostWorkflowTask",
        Command::NexusOperationRetry(_) => "NexusOperationRetry",
        Command::NexusCancellationAttempted(_) => "NexusCancellationAttempted",
        Command::NexusCancellationRetry(_) => "NexusCancellationRetry",
        Command::TimerDue(_) => "TimerDue",
        Command::WorkflowStartDelayElapsed(_) => "WorkflowStartDelayElapsed",
        Command::ScheduleQueryTask(_) => "ScheduleQueryTask",
        Command::CompletionCallbackAttempted(_) => "CompletionCallbackAttempted",
    }
}

/// True when a start reserved a waiting poller and will hand it the first
/// workflow task directly, meaning the broker-enqueue dispatch op for that WFT
/// would be a duplicate and must be suppressed.
fn reserved_start_has_direct_delivery(command: &Command) -> bool {
    matches!(
        command,
        Command::Start(StartRequest {
            reserved_poller_identity: Some(_),
            ..
        }) | Command::StartAndUpdate(tokeira_kernel::StartAndUpdateRequest {
            start: StartRequest {
                reserved_poller_identity: Some(_),
                ..
            },
            ..
        })
    )
}

/// Reserve a poll for a start as its lane takes the start, and start the run's
/// first workflow task for that poll in the start's own commit
/// (`reserved-poll-handoff`). A start with an eager worker carries its own
/// identity and reserves none.
async fn reserve_start_poller<K, P>(
    kernel: &K,
    publisher: &P,
    command: &mut Command,
) -> Option<ReservedPoller>
where
    K: Kernel,
    P: DispatchPublisher + ?Sized,
{
    let request = match command {
        Command::Start(request) => request,
        Command::StartAndUpdate(request) => &mut request.start,
        _ => return None,
    };
    if request.reserved_poller_identity.is_some() {
        return None;
    }
    // Publication routes the state that a start commits. Derive that state here
    // too, so that the reservation can't follow a rule of its own. Routing never
    // reads the input, so the draft goes without a copy of it.
    let input = std::mem::take(&mut request.input);
    let draft = kernel.apply(LoadedRun::Absent, Command::Start(request.clone()));
    request.input = input;
    let (reserved, target) = publisher
        .reserve_start_poller(&draft.ok()?.next_state)
        .await?;
    request.reserved_poller_identity = Some(tokeira_kernel::ReservedPollerIdentity {
        identity: reserved.worker_identity().clone(),
        worker_version: reserved.worker_version().cloned(),
        target: Some(target),
    });
    Some(reserved)
}

/// Hand a start's first workflow task to the poll its lane reserved, once the
/// start has committed, whether or not the start's caller still waits. A start
/// that didn't commit returns the poll, which carries on.
async fn hand_over_start_poller<P>(
    publisher: &P,
    shard_owner: &Arc<RwLock<ShardOwner>>,
    state: Option<&tokeira_kernel::WorkflowState>,
    reserved: ReservedPoller,
) where
    P: DispatchPublisher + ?Sized,
{
    let Some(new_state) = state else {
        publisher.return_start_poller(reserved).await;
        return;
    };
    let shard_epoch = {
        let owner = shard_owner.read().expect("shard_owner lock poisoned");
        owner.owns(execution_home_bundle(
            new_state.namespace_id.0.as_bytes(),
            new_state.workflow_id.0.as_bytes(),
            owner.shard_count(),
        ))
    };
    let task = match shard_epoch {
        Some(shard_epoch) => crate::runtime::workflow_task::started_workflow_task(
            new_state,
            false,
            reserved.worker_identity().clone(),
            shard_epoch,
        ),
        // The home was lost between the commit and the hand-off; recorded as
        // the runtime's `current_shard_epoch` records it.
        None => {
            runtime_metrics::record_not_shard_owner(NotShardOwnerOperationLabel::CurrentShardEpoch);
            mark_error_biased_sample(ErrorBiasedSamplingReason::NotShardOwner);
            Err(anyhow!(
                "execution home not owned after the start committed"
            ))
        }
    };
    match task {
        // The run is durably started, and its first task's start-to-close
        // timeout is tracked, or rebuilt from committed state by a new
        // owner's sweep, so a poll gone by now costs that timeout.
        Ok(task) => {
            if !reserved.deliver(task, new_state.priority.as_ref()) {
                tracing::warn!(
                    run_key = %new_state.run_key.0,
                    "reserved workflow task poller disappeared after durable start commit; timeout scanner will recover"
                );
            }
        }
        Err(error) => {
            tracing::warn!(
                ?error,
                run_key = %new_state.run_key.0,
                "reserved start could not hand over its workflow task; timeout scanner will recover"
            );
            publisher.return_start_poller(reserved).await;
        }
    }
}

fn history_event_type_name(event: &HistoryEvent) -> &'static str {
    match &event.kind {
        HistoryEventKind::WorkflowExecutionStarted { .. }
        | HistoryEventKind::WorkflowExecutionStartedV2 { .. }
        | HistoryEventKind::WorkflowExecutionStartedV3 { .. } => "WorkflowExecutionStarted",
        HistoryEventKind::WorkflowExecutionSignaled { .. } => "WorkflowExecutionSignaled",
        HistoryEventKind::WorkflowExecutionCancelRequested { .. } => {
            "WorkflowExecutionCancelRequested"
        }
        HistoryEventKind::WorkflowExecutionPaused { .. } => "WorkflowExecutionPaused",
        HistoryEventKind::WorkflowExecutionUnpaused { .. } => "WorkflowExecutionUnpaused",
        HistoryEventKind::WorkflowExecutionTerminated { .. } => "WorkflowExecutionTerminated",
        HistoryEventKind::WorkflowExecutionTimedOut { .. } => "WorkflowExecutionTimedOut",
        HistoryEventKind::WorkflowTaskScheduled { .. } => "WorkflowTaskScheduled",
        HistoryEventKind::WorkflowTaskStarted { .. } => "WorkflowTaskStarted",
        HistoryEventKind::WorkflowTaskCompleted { .. } => "WorkflowTaskCompleted",
        HistoryEventKind::WorkflowTaskFailed { .. } => "WorkflowTaskFailed",
        HistoryEventKind::WorkflowTaskTimedOut { .. } => "WorkflowTaskTimedOut",
        HistoryEventKind::ActivityTaskScheduled { .. } => "ActivityTaskScheduled",
        HistoryEventKind::ActivityTaskStarted { .. }
        | HistoryEventKind::ActivityTaskStartedWithVersion { .. } => "ActivityTaskStarted",
        HistoryEventKind::ActivityTaskCompleted { .. } => "ActivityTaskCompleted",
        HistoryEventKind::ActivityTaskFailed { .. } => "ActivityTaskFailed",
        HistoryEventKind::ActivityTaskTimedOut { .. } => "ActivityTaskTimedOut",
        HistoryEventKind::ActivityTaskCanceled { .. } => "ActivityTaskCanceled",
        HistoryEventKind::TimerStarted { .. } => "TimerStarted",
        HistoryEventKind::MarkerRecorded { .. } => "MarkerRecorded",
        HistoryEventKind::TimerCanceled { .. } => "TimerCanceled",
        HistoryEventKind::TimerFired { .. } => "TimerFired",
        HistoryEventKind::ActivityTaskCancelRequested { .. } => "ActivityTaskCancelRequested",
        HistoryEventKind::StartChildWorkflowExecutionInitiated { .. }
        | HistoryEventKind::StartChildWorkflowExecutionInitiatedV2 { .. } => {
            "StartChildWorkflowExecutionInitiated"
        }
        HistoryEventKind::ChildWorkflowExecutionStarted { .. } => "ChildWorkflowExecutionStarted",
        HistoryEventKind::StartChildWorkflowExecutionFailed { .. } => {
            "StartChildWorkflowExecutionFailed"
        }
        HistoryEventKind::ChildWorkflowExecutionCompleted { .. } => {
            "ChildWorkflowExecutionCompleted"
        }
        HistoryEventKind::ChildWorkflowExecutionFailed { .. } => "ChildWorkflowExecutionFailed",
        HistoryEventKind::ChildWorkflowExecutionCanceled { .. } => "ChildWorkflowExecutionCanceled",
        HistoryEventKind::ChildWorkflowExecutionTerminated { .. }
        | HistoryEventKind::ChildWorkflowExecutionTerminatedV2 { .. } => {
            "ChildWorkflowExecutionTerminated"
        }
        HistoryEventKind::ChildWorkflowExecutionTimedOut { .. }
        | HistoryEventKind::ChildWorkflowExecutionTimedOutV2 { .. } => {
            "ChildWorkflowExecutionTimedOut"
        }
        HistoryEventKind::SignalExternalWorkflowExecutionInitiated { .. }
        | HistoryEventKind::SignalExternalWorkflowExecutionInitiatedChildOnly { .. } => {
            "SignalExternalWorkflowExecutionInitiated"
        }
        HistoryEventKind::ExternalWorkflowExecutionSignaled { .. }
        | HistoryEventKind::ExternalWorkflowExecutionSignaledV2 { .. } => {
            "ExternalWorkflowExecutionSignaled"
        }
        HistoryEventKind::SignalExternalWorkflowExecutionFailed { .. }
        | HistoryEventKind::SignalExternalWorkflowExecutionFailedV2 { .. } => {
            "SignalExternalWorkflowExecutionFailed"
        }
        HistoryEventKind::RequestCancelExternalWorkflowExecutionInitiated { .. }
        | HistoryEventKind::RequestCancelExternalWorkflowExecutionInitiatedChildOnly { .. }
        | HistoryEventKind::RequestCancelExternalWorkflowExecutionInitiatedWithReason { .. } => {
            "RequestCancelExternalWorkflowExecutionInitiated"
        }
        HistoryEventKind::ExternalWorkflowExecutionCancelRequested { .. } => {
            "ExternalWorkflowExecutionCancelRequested"
        }
        HistoryEventKind::RequestCancelExternalWorkflowExecutionFailed { .. }
        | HistoryEventKind::RequestCancelExternalWorkflowExecutionFailedV2 { .. } => {
            "RequestCancelExternalWorkflowExecutionFailed"
        }
        HistoryEventKind::NexusOperationScheduled { .. } => "NexusOperationScheduled",
        HistoryEventKind::NexusOperationStarted { .. } => "NexusOperationStarted",
        HistoryEventKind::NexusOperationCompleted { .. } => "NexusOperationCompleted",
        HistoryEventKind::NexusOperationFailed { .. } => "NexusOperationFailed",
        HistoryEventKind::NexusOperationCanceled { .. }
        | HistoryEventKind::NexusOperationCanceledWithFailure { .. } => "NexusOperationCanceled",
        HistoryEventKind::NexusOperationTimedOut { .. } => "NexusOperationTimedOut",
        HistoryEventKind::NexusOperationCancelRequested { .. } => "NexusOperationCancelRequested",
        HistoryEventKind::NexusOperationCancelRequestCompleted { .. } => {
            "NexusOperationCancelRequestCompleted"
        }
        HistoryEventKind::NexusOperationCancelRequestFailed { .. } => {
            "NexusOperationCancelRequestFailed"
        }
        HistoryEventKind::WorkflowExecutionUpdateAccepted { .. }
        | HistoryEventKind::WorkflowExecutionUpdateAcceptedV2 { .. } => {
            "WorkflowExecutionUpdateAccepted"
        }
        HistoryEventKind::WorkflowExecutionUpdateAdmitted { .. }
        | HistoryEventKind::WorkflowExecutionUpdateAdmittedV2 { .. } => {
            "WorkflowExecutionUpdateAdmitted"
        }
        HistoryEventKind::WorkflowPropertiesModified { .. } => "WorkflowPropertiesModified",
        HistoryEventKind::UpsertWorkflowSearchAttributes { .. } => "UpsertWorkflowSearchAttributes",
        HistoryEventKind::WorkflowExecutionUpdateCompleted { .. } => {
            "WorkflowExecutionUpdateCompleted"
        }
        HistoryEventKind::WorkflowExecutionUpdateRejected { .. } => {
            "WorkflowExecutionUpdateRejected"
        }
        HistoryEventKind::WorkflowUpdateCallbacksAttached { .. }
        | HistoryEventKind::WorkflowExecutionOptionsUpdated { .. } => {
            "WorkflowExecutionOptionsUpdated"
        }
        HistoryEventKind::WorkflowExecutionCompleted { .. } => "WorkflowExecutionCompleted",
        HistoryEventKind::WorkflowExecutionFailed { .. } => "WorkflowExecutionFailed",
        HistoryEventKind::WorkflowExecutionContinuedAsNew { .. } => {
            "WorkflowExecutionContinuedAsNew"
        }
        HistoryEventKind::WorkflowExecutionCanceled { .. } => "WorkflowExecutionCanceled",
        // Every completed variant serializes to the one public event type.
        HistoryEventKind::WorkflowExecutionUpdateCompletedV2 { .. }
        | HistoryEventKind::WorkflowExecutionUpdateCompletedV3 { .. } => {
            "WorkflowExecutionUpdateCompleted"
        }
    }
}

/// Whether a close authored by this transition continues into a SUCCESSOR
/// run — continue-as-new, or a retry/cron chain successor named on the close
/// event. Distinguishes v1.32.0's `AbortReasonWorkflowContinuing` (in-flight
/// updates abort RETRYABLE so a retried request lands on the new run) from
/// `AbortReasonWorkflowCompleted` (abort_reason.go:25-121,
/// respondworkflowtaskcompleted/api.go:717-736 @ v1.32.0).
fn close_continues_into_successor(history_events: &[HistoryEvent]) -> bool {
    history_events.iter().any(|event| match &event.kind {
        HistoryEventKind::WorkflowExecutionContinuedAsNew { .. } => true,
        // A cron run closes with its real outcome (Completed/Failed/TimedOut)
        // carrying the successor run id, not a ContinueAsNew.
        HistoryEventKind::WorkflowExecutionCompleted {
            new_execution_run_id,
            ..
        }
        | HistoryEventKind::WorkflowExecutionFailed {
            new_execution_run_id,
            ..
        }
        | HistoryEventKind::WorkflowExecutionTimedOut {
            new_execution_run_id,
            ..
        } => new_execution_run_id.is_some(),
        _ => false,
    })
}

/// Select eligible reapply events from a captured lineage segment. This
/// selection performs no I/O.
/// The reset coordinator limits the history walk. Child events and options
/// updates remain eligible in the current base's termination batch even
/// when the walk skips the entire tail
/// (service/history/ndc/workflow_resetter.go:179-203,730-734,1038-1102 @ v1.32.0).
pub(crate) fn collect_reset_reapply(
    base_history: &[HistoryEvent],
    fork_event_id: i64,
    exclusions: crate::ResetReapplyExclusions,
) -> Vec<HistoryEventKind> {
    let exclude_signal = exclusions.signal || exclusions.all;
    let exclude_update = exclusions.update || exclusions.all;
    let exclude_nexus = exclusions.nexus || exclusions.all;
    base_history
        .iter()
        .filter(|event| event.event_id > fork_event_id)
        .filter_map(|event| match &event.kind {
            HistoryEventKind::WorkflowUpdateCallbacksAttached { .. }
            | HistoryEventKind::WorkflowExecutionOptionsUpdated { .. } => Some(event.kind.clone()),
            HistoryEventKind::WorkflowExecutionSignaled { .. } if !exclude_signal => {
                Some(event.kind.clone())
            }
            // v1.32.0 reapplies an accepted update as an admitted event that
            // carries the accepted event's request, with origin REAPPLY, and an
            // admitted event with its own request and origin. An accepted event
            // without a request is skipped: the admitted event before it
            // carries the request and is reapplied itself
            // (`service/history/ndc/workflow_resetter.go:970-1013 @ v1.32.0`).
            HistoryEventKind::WorkflowExecutionUpdateAcceptedV2 {
                accepted_request, ..
            } if !exclude_update => accepted_request.as_ref().map(|request| {
                HistoryEventKind::WorkflowExecutionUpdateAdmittedV2 {
                    request: request.clone(),
                    origin: tokeira_kernel::UpdateAdmittedOrigin::Reapply,
                }
            }),
            HistoryEventKind::WorkflowExecutionUpdateAdmittedV2 { .. } if !exclude_update => {
                Some(event.kind.clone())
            }
            // The earlier forms hold the update's id, name and arguments, which
            // become the reapplied request. A reset writes them only in the
            // current form.
            HistoryEventKind::WorkflowExecutionUpdateAccepted {
                update_id,
                update_name,
                input,
                ..
            }
            | HistoryEventKind::WorkflowExecutionUpdateAdmitted {
                update_id,
                update_name,
                input,
            } if !exclude_update => Some(HistoryEventKind::WorkflowExecutionUpdateAdmittedV2 {
                request: tokeira_kernel::AdmittedUpdateRequest::new(
                    update_id.clone(),
                    update_name.clone(),
                    input.clone(),
                ),
                origin: tokeira_kernel::UpdateAdmittedOrigin::Reapply,
            }),
            // Initiations stay in the copied prefix. Only the kernel has the
            // successor state needed to match subsequent child events to them
            // (service/history/ndc/workflow_resetter.go:1088-1102,1252-1346 @ v1.32.0).
            HistoryEventKind::ChildWorkflowExecutionStarted { .. }
            | HistoryEventKind::StartChildWorkflowExecutionFailed { .. }
            | HistoryEventKind::ChildWorkflowExecutionCompleted { .. }
            | HistoryEventKind::ChildWorkflowExecutionFailed { .. }
            | HistoryEventKind::ChildWorkflowExecutionCanceled { .. }
            | HistoryEventKind::ChildWorkflowExecutionTerminated { .. }
            | HistoryEventKind::ChildWorkflowExecutionTerminatedV2 { .. }
            | HistoryEventKind::ChildWorkflowExecutionTimedOut { .. }
            | HistoryEventKind::ChildWorkflowExecutionTimedOutV2 { .. } => Some(event.kind.clone()),
            // What the handler did is reapplied, and the kernel matches each
            // event to a copied operation. Scheduled and the three
            // cancel-request events never are
            // (components/nexusoperations/events.go:32-35,55-58,89-92,124-127,
            // 151-156,182-187,214-219,245-250,275-280 @ v1.32.0).
            HistoryEventKind::NexusOperationStarted { .. }
            | HistoryEventKind::NexusOperationCompleted { .. }
            | HistoryEventKind::NexusOperationFailed { .. }
            | HistoryEventKind::NexusOperationCanceled { .. }
            | HistoryEventKind::NexusOperationCanceledWithFailure { .. }
            | HistoryEventKind::NexusOperationTimedOut { .. }
                if !exclude_nexus =>
            {
                Some(event.kind.clone())
            }
            _ => None,
        })
        .collect()
}

/// Install durable-run deadlines before a start's reply or dispatch. Paired
/// successors use the same path as ordinary starts, with the same execution home.
pub(crate) fn track_committed_run(
    new_state: &tokeira_kernel::WorkflowState,
    history_events: &[HistoryEvent],
    shard_id: ShardId,
    workflow_timeout_tracking: &crate::timeout::WorkflowTimeoutTrackingState,
    wft_timeout_tracking: &crate::wft_timeout::WftTimeoutTrackingState,
) {
    if let Some(start) = history_events.iter().find(|event| {
        matches!(
            event.kind,
            HistoryEventKind::WorkflowExecutionStarted { .. }
                | HistoryEventKind::WorkflowExecutionStartedV2 { .. }
                | HistoryEventKind::WorkflowExecutionStartedV3 { .. }
        )
    }) && (new_state.workflow_execution_timeout.is_some()
        || new_state.workflow_run_timeout.is_some())
    {
        // All starts, including folded starts and successors, install
        // before replying and while holding write admission. A lost
        // reply must not lose the deadline, and a caller resuming
        // after reacquisition must not replace recovered tracking.
        workflow_timeout_tracking.insert(crate::timeout::WorkflowTimeoutEntry {
            recorded_execution_expiration: new_state
                .execution_expiration(start.kind.recorded_execution_expiration()),
            run_key: new_state.run_key,
            shard_id,
            workflow_execution_timeout: new_state.workflow_execution_timeout,
            workflow_run_timeout: new_state.workflow_run_timeout,
            started_at: new_state.started_at,
            workflow_start_delay: new_state.workflow_start_delay,
            first_run_started_at: new_state.first_run_started_at,
            has_retry_policy: new_state.retry_policy.is_some(),
        });
    }
    // Workflow-task timeout tracking, split by task type:
    //
    // A SPECULATIVE task's deadlines are enforced by PRECISE
    // in-memory timers (spec speculative-wft R.2) — the coarse
    // 1s sweep cannot meet the corpus's ~100ms firing margin.
    // Schedule-to-start while unstarted, start-to-close once a
    // worker starts it. Deadlines are absolute, so re-arming on
    // an unrelated commit for the same run is idempotent.
    //
    // A NON-speculative sticky task keeps the coarse sweep
    // (durable, long timeout, no tight race): its
    // schedule-to-start deadline is tracked so the scanner can
    // reroute it to the normal queue (sticky raise S2/S3). Any
    // non-speculative pending (or none) also DISARMS a stale
    // speculative timer left by a prior task on the run
    // (completion / conversion-to-normal / failure).
    match &new_state.pending_workflow_task {
        Some(pending) if pending.task_type == tokeira_kernel::WorkflowTaskType::Speculative => {
            if let Some(started_at) = pending.started_at {
                wft_timeout_tracking.arm_speculative(
                    new_state.run_key,
                    shard_id,
                    pending.logical_seq,
                    pending.started_event_id.unwrap_or(0),
                    deadline_after(started_at, new_state.workflow_task_timeout),
                    crate::wft_timeout::WftTimeoutKind::StartToClose,
                );
            } else if let Some(deadline) = pending.schedule_to_start_deadline {
                wft_timeout_tracking.arm_speculative(
                    new_state.run_key,
                    shard_id,
                    pending.logical_seq,
                    0,
                    deadline,
                    crate::wft_timeout::WftTimeoutKind::ScheduleToStart,
                );
            }
        }
        Some(pending) => {
            wft_timeout_tracking.disarm_speculative(new_state.run_key);
            // Timeout ownership follows the execution home used by
            // storage and acquisition, not the lane's run-key hash.
            let home = shard_id;
            let deadline = if let (Some(started_event_id), Some(started_at)) =
                (pending.started_event_id, pending.started_at)
            {
                Some((
                    crate::wft_timeout::WftTimeoutKind::StartToClose,
                    started_event_id,
                    started_at,
                    new_state.workflow_task_timeout,
                ))
            } else {
                pending.schedule_to_start_deadline.map(|deadline| {
                    (
                        crate::wft_timeout::WftTimeoutKind::ScheduleToStart,
                        0,
                        deadline,
                        time::Duration::ZERO,
                    )
                })
            };
            if let Some((kind, started_event_id, started_at, workflow_task_timeout)) = deadline {
                // Install before returning the commit result: loss
                // of a successful start reply must still leave its
                // start-to-close recovery path. Response assembly
                // must never reinstall an older state afterwards.
                wft_timeout_tracking.insert(crate::wft_timeout::WftTimeoutEntry {
                    run_key: new_state.run_key,
                    shard_id: home,
                    transition_seq: new_state.transition_seq,
                    logical_seq: pending.logical_seq,
                    started_event_id,
                    started_at,
                    workflow_task_timeout,
                    kind,
                });
            }
        }
        _ => {
            wft_timeout_tracking.disarm_speculative(new_state.run_key);
        }
    }
}

#[cfg(test)]
mod tests {
    mod atomic_successors;
    mod cache_generations;
    mod committed_publish;
    mod concurrency;
    mod heartbeat;
    mod outbound_publication;
    mod reset_reapply_updates;
    mod timer_announcements;
    mod unapplied_commits;
    use std::{
        collections::{BTreeMap, HashMap, VecDeque},
        future::poll_fn,
        sync::{Arc, Mutex},
        task::Poll,
        time::{Duration as StdDuration, Instant},
    };
    use tokeira_clock::SystemClock;
    use tokeira_storage::WriteFence;

    use opentelemetry::trace::TracerProvider;
    use proptest::prelude::*;
    use smallvec::smallvec;
    use time::{Duration, OffsetDateTime};
    use tokeira_kernel::{
        ActivityState, CallbackSpec, CallbackState, CallbackTrigger, CompletionCallback,
        ContinueAsNewVersioningBehavior, HistoryEvent, LoadedRun, PendingWorkflowTask, Reject,
        RequestDedupeOp, TimerOp, Transition, VersionTarget, VersioningBehavior,
        WorkerDeploymentVersionRef, WorkflowState, WorkflowVersioningInfo,
        limits::{RunLimit, RunLimitExceeded},
    };
    use tokeira_storage::{
        BacklogEntry, CommitResult, DispatchableActivityTask, DispatchableWorkflowTask, DueTimer,
        LeaseOutcome, LeaseRepository, ProjectionImageKey, ProjectionLog, ProjectionPage,
        RequestRecord, TransitionAuditRecord,
    };
    use tokeira_types::{
        ExecutionRef, ExecutionStatus, LogicalTaskSeq, Memo, NamespaceId, Payloads, QueueKey,
        RequestContext, RequestId, RunId, RunKey, SearchAttributes, ShardEpoch, ShardId, TaskKind,
        TaskQueueName, TransitionSeq as DurableTransitionSeq, WorkerIdentity, WorkflowId,
        WorkflowType,
    };
    use tokio::{
        runtime::Runtime,
        sync::{Mutex as AsyncMutex, Notify},
    };
    use tracing::{
        Subscriber,
        field::{Field, Visit},
        span::{Attributes, Id},
    };
    use tracing_subscriber::{
        Layer,
        layer::{Context, SubscriberExt},
        registry::LookupSpan,
    };

    use super::*;

    #[derive(Clone)]
    struct MockKernel {
        state: Arc<Mutex<MockKernelState>>,
    }

    /// Captured spans by creation order, plus a span-id → entry index so
    /// `on_record` finds its span without any registry lookup. The capture
    /// deliberately never calls `ctx.span(id)`: that is a sharded-registry
    /// read whose `None` result this layer used to swallow silently, losing
    /// a span under rare high-parallelism conditions (the same registry the
    /// span-lifecycle-hygiene spec tracks for tokeirad). `attrs.metadata()`
    /// carries everything the capture needs.
    #[derive(Clone, Default)]
    struct SpanCapture(
        Arc<Mutex<Vec<(String, HashMap<String, String>)>>>,
        Arc<Mutex<HashMap<u64, usize>>>,
    );

    struct FieldRecorder {
        values: HashMap<String, String>,
    }

    impl Visit for FieldRecorder {
        fn record_debug(&mut self, field: &Field, value: &dyn std::fmt::Debug) {
            self.values
                .insert(field.name().to_string(), format!("{value:?}"));
        }

        fn record_str(&mut self, field: &Field, value: &str) {
            self.values
                .insert(field.name().to_string(), value.to_string());
        }

        fn record_u64(&mut self, field: &Field, value: u64) {
            self.values
                .insert(field.name().to_string(), value.to_string());
        }

        fn record_i64(&mut self, field: &Field, value: i64) {
            self.values
                .insert(field.name().to_string(), value.to_string());
        }
    }

    impl SpanCapture {
        fn capture_new(&self, attrs: &Attributes<'_>, id: &Id) {
            let mut recorder = FieldRecorder {
                values: HashMap::new(),
            };
            attrs.record(&mut recorder);
            let mut captured = self.0.lock().expect("0 lock poisoned");
            let index = captured.len();
            captured.push((attrs.metadata().name().to_string(), recorder.values));
            // Slab ids can be reused after close; last write wins, which is
            // what "the most recent span with this id" means.
            self.1
                .lock()
                .expect("1 lock poisoned")
                .insert(id.into_u64(), index);
        }

        fn capture_record(&self, id: &Id, values: &tracing::span::Record<'_>) {
            let mut recorder = FieldRecorder {
                values: HashMap::new(),
            };
            values.record(&mut recorder);
            let Some(index) = self
                .1
                .lock()
                .expect("1 lock poisoned")
                .get(&id.into_u64())
                .copied()
            else {
                return;
            };
            let mut captured = self.0.lock().expect("0 lock poisoned");
            if let Some((_, fields)) = captured.get_mut(index) {
                fields.extend(recorder.values);
            }
        }
    }

    impl<S> Layer<S> for SpanCapture
    where
        S: Subscriber + for<'lookup> LookupSpan<'lookup>,
    {
        fn on_new_span(&self, attrs: &Attributes<'_>, id: &Id, _ctx: Context<'_, S>) {
            self.capture_new(attrs, id);
        }

        fn on_record(&self, id: &Id, values: &tracing::span::Record<'_>, _ctx: Context<'_, S>) {
            self.capture_record(id, values);
        }
    }

    struct MockKernelState {
        applied_commands: Vec<Command>,
        loaded_runs: Vec<LoadedRun>,
        dispatch_ops: SmallVec<[DispatchOp; 4]>,
        reject: bool,
        noop: bool,
    }

    impl MockKernel {
        fn new(dispatch_ops: SmallVec<[DispatchOp; 4]>) -> Self {
            Self {
                state: Arc::new(Mutex::new(MockKernelState {
                    applied_commands: Vec::new(),
                    loaded_runs: Vec::new(),
                    dispatch_ops,
                    reject: false,
                    noop: false,
                })),
            }
        }

        fn with_reject(self) -> Self {
            self.state.lock().expect("state lock poisoned").reject = true;
            self
        }

        fn with_noop(self) -> Self {
            self.state.lock().expect("state lock poisoned").noop = true;
            self
        }

        fn snapshot(&self) -> (Vec<Command>, Vec<LoadedRun>) {
            let state = self.state.lock().expect("state lock poisoned");
            (state.applied_commands.clone(), state.loaded_runs.clone())
        }
    }

    impl Kernel for MockKernel {
        fn apply(&self, loaded: LoadedRun, command: Command) -> Result<Transition, Reject> {
            let mut state = self.state.lock().expect("state lock poisoned");
            if matches!(&command, Command::Signal(signal) if signal.signal_name == PANIC_SIGNAL) {
                drop(state);
                panic!("the test kernel panics on {PANIC_SIGNAL}");
            }
            state.applied_commands.push(command.clone());
            state.loaded_runs.push(loaded.clone());
            if state.reject {
                return Err(Reject::WorkflowPaused);
            }

            let LoadedRun::Existing(current) = loaded else {
                panic!("tests expect an existing run");
            };

            if state.noop {
                return Ok(Transition {
                    expected_seq: current.transition_seq,
                    next_state: current,
                    history_events: SmallVec::new(),
                    event_principals: SmallVec::new(),
                    request_dedupe_ops: SmallVec::new(),
                    activity_ops: SmallVec::new(),
                    timer_ops: SmallVec::new(),
                    dispatch_ops: SmallVec::new(),
                    events_numbered_at_close: 0,
                    workflow_task_heartbeat_timed_out: false,
                    growth_limits: None,
                    current_run_seen: None,
                });
            }

            let mut next_state = current.clone();
            next_state.transition_seq = current.transition_seq.next();
            next_state.last_event_id += 1;

            // A transition against an already-closed state stands in for a
            // real close-authoring commit in these tests, so it must carry
            // the terminal event — the lane's parent-notify keys on the
            // close being authored by THIS transition, not on closed state.
            let event_kind = if current.closed_at.is_some() {
                tokeira_kernel::HistoryEventKind::WorkflowExecutionCompleted {
                    workflow_task_completed_event_id: 0,
                    result: Payloads::default(),
                    new_execution_run_id: None,
                }
            } else {
                tokeira_kernel::HistoryEventKind::WorkflowExecutionSignaled {
                    // The signal's own name, so a test can read which
                    // commands a run's history holds.
                    signal_name: match &command {
                        Command::Signal(signal) => signal.signal_name.clone(),
                        _ => "test".to_string(),
                    },
                    input: Payloads::default(),
                    header: None,
                    links: Vec::new(),
                    request_id: "req".to_string(),
                    identity: None,
                }
            };

            Ok(Transition {
                expected_seq: current.transition_seq,
                next_state,
                history_events: smallvec![HistoryEvent {
                    event_group_markers: Vec::new(),
                    user_metadata: None,
                    event_id: current.last_event_id + 1,
                    happened_at: OffsetDateTime::now_utc(),
                    kind: event_kind,
                }],
                event_principals: smallvec![None],
                request_dedupe_ops: SmallVec::<[RequestDedupeOp; 1]>::new(),
                activity_ops: SmallVec::<[tokeira_kernel::ActivityOp; 4]>::new(),
                timer_ops: SmallVec::<[TimerOp; 4]>::new(),
                dispatch_ops: state.dispatch_ops.clone(),
                events_numbered_at_close: 0,
                workflow_task_heartbeat_timed_out: false,
                growth_limits: None,
                current_run_seen: None,
            })
        }
    }

    /// A signal the test kernel panics on, standing in for an activation
    /// task that ends without finishing.
    const PANIC_SIGNAL: &str = "panic";

    #[derive(Clone)]
    struct MockRepo {
        state: Arc<AsyncMutex<MockRepoState>>,
    }

    struct MockRepoState {
        loaded: LoadedRun,
        load_calls: usize,
        fail_loads: bool,
        commit_calls: usize,
        commit_behaviors: VecDeque<CommitBehavior>,
        commit_gate: Option<CommitGate>,
        /// Gates on one run's next commit, for tests that park chosen runs.
        run_gates: HashMap<RunKey, CommitGate>,
        /// Commits in flight per run; a second one for the same run would
        /// mean two activations of that run at once.
        in_flight: HashMap<RunKey, usize>,
        overlapped: bool,
        /// Gates on one run's next load.
        load_gates: HashMap<RunKey, CommitGate>,
        /// When set, every load stamps its image with this owner's cache
        /// generation as the load starts, and every commit records that stamp
        /// beside the owner's generation as the commit starts.
        stamp_owner: Option<Arc<RwLock<ShardOwner>>>,
        stamps: Vec<(u64, u64)>,
        /// Commits in flight across every run, and the most ever at once.
        commits_in_flight: usize,
        commit_high_water: usize,
        pair_behaviors: VecDeque<PairBehavior>,
        pairs: Vec<(Transition, Transition)>,
        fallbacks: Vec<StartRequest>,
    }

    struct CommitGate {
        held: oneshot::Sender<()>,
        release: oneshot::Receiver<()>,
    }

    #[derive(Clone, Copy, Debug)]
    enum CommitBehavior {
        Applied,
        Conflict,
        /// Another run has the workflow ID.
        CurrentConflict,
        Duplicate,
        Error,
        FenceLost,
        /// The run's history is too long for another write.
        OverLimit,
        NoConnection,
        StoreClosed,
    }

    #[derive(Clone, Copy, Debug)]
    enum PairBehavior {
        Applied,
        Conflict,
        Duplicate,
        Error,
        FenceLost,
        SizeRefused,
        /// The store may have applied it, and never says.
        Unanswered,
    }

    fn fence_lost() -> anyhow::Error {
        tokeira_storage::LeaseFenceLost {
            home: ShardId(0),
            epoch: ShardEpoch::ZERO,
            found: None,
        }
        .into()
    }

    impl MockRepo {
        fn new(initial: LoadedRun, commit_behaviors: Vec<CommitBehavior>) -> Self {
            Self {
                state: Arc::new(AsyncMutex::new(MockRepoState {
                    loaded: initial,
                    load_calls: 0,
                    fail_loads: false,
                    commit_calls: 0,
                    commit_behaviors: commit_behaviors.into(),
                    commit_gate: None,
                    run_gates: HashMap::new(),
                    in_flight: HashMap::new(),
                    overlapped: false,
                    load_gates: HashMap::new(),
                    stamp_owner: None,
                    stamps: Vec::new(),
                    commits_in_flight: 0,
                    commit_high_water: 0,
                    pair_behaviors: VecDeque::new(),
                    pairs: Vec::new(),
                    fallbacks: Vec::new(),
                })),
            }
        }

        /// Holds the next commit: the receiver fires once it is held, and the
        /// sender releases it.
        async fn hold_next_commit(&self) -> (oneshot::Receiver<()>, oneshot::Sender<()>) {
            let (held_tx, held_rx) = oneshot::channel();
            let (release_tx, release_rx) = oneshot::channel();
            self.state.lock().await.commit_gate = Some(CommitGate {
                held: held_tx,
                release: release_rx,
            });
            (held_rx, release_tx)
        }

        /// Holds `run_key`'s next commit, as [`Self::hold_next_commit`] does.
        async fn hold_run_commit(
            &self,
            run_key: RunKey,
        ) -> (oneshot::Receiver<()>, oneshot::Sender<()>) {
            let (held_tx, held_rx) = oneshot::channel();
            let (release_tx, release_rx) = oneshot::channel();
            self.state.lock().await.run_gates.insert(
                run_key,
                CommitGate {
                    held: held_tx,
                    release: release_rx,
                },
            );
            (held_rx, release_tx)
        }

        /// Whether two commits for one run were ever in flight together.
        async fn overlapped(&self) -> bool {
            self.state.lock().await.overlapped
        }

        /// Holds `run_key`'s next load, as [`Self::hold_next_commit`] does.
        async fn hold_run_load(
            &self,
            run_key: RunKey,
        ) -> (oneshot::Receiver<()>, oneshot::Sender<()>) {
            let (held_tx, held_rx) = oneshot::channel();
            let (release_tx, release_rx) = oneshot::channel();
            self.state.lock().await.load_gates.insert(
                run_key,
                CommitGate {
                    held: held_tx,
                    release: release_rx,
                },
            );
            (held_rx, release_tx)
        }

        async fn stamp_generations(&self, owner: Arc<RwLock<ShardOwner>>) {
            self.state.lock().await.stamp_owner = Some(owner);
        }

        /// Each commit's image stamp beside the owner's generation at commit.
        async fn stamps(&self) -> Vec<(u64, u64)> {
            self.state.lock().await.stamps.clone()
        }

        /// The most commits ever in flight at once, across every run.
        async fn commit_high_water(&self) -> usize {
            self.state.lock().await.commit_high_water
        }

        async fn snapshot(&self) -> (usize, usize, LoadedRun) {
            let state = self.state.lock().await;
            (state.load_calls, state.commit_calls, state.loaded.clone())
        }
    }

    #[async_trait]
    impl RunRepository for MockRepo {
        // No loop runs beside a lane under test, so nobody waits for these.
        fn wakes(&self) -> Arc<tokeira_storage::StoreWakes> {
            Arc::default()
        }

        async fn expand_close_batch(
            &self,
            _key: tokeira_storage::IntentKey,
            _fence: tokeira_storage::WriteFence,
        ) -> anyhow::Result<bool> {
            anyhow::bail!("test repository has no outbound store")
        }

        async fn validate_activity_start_observation(
            &self,
            _observed: &tokeira_kernel::WorkflowState,
            _activity_id: &str,
            _home: tokeira_types::ShardId,
            _fence: tokeira_storage::WriteFence,
        ) -> anyhow::Result<bool> {
            anyhow::bail!("this fixture does not implement activity start replay")
        }

        async fn commit_successor_fallback(
            &self,
            run: RunKey,
            closing: Transition,
            start: Box<StartRequest>,
            fence: WriteFence,
        ) -> Result<CommitResult> {
            let result = self.commit_transition(run, closing, fence).await?;
            if matches!(result, CommitResult::Applied { .. }) {
                self.state.lock().await.fallbacks.push(*start);
            }
            Ok(result)
        }

        async fn commit_transition_pair(
            &self,
            _run_key: RunKey,
            closing: Transition,
            _successor_run_key: RunKey,
            successor: Transition,
            _fence: WriteFence,
        ) -> Result<PairCommitResult> {
            let mut state = self.state.lock().await;
            state.pairs.push((closing.clone(), successor.clone()));
            match state
                .pair_behaviors
                .pop_front()
                .unwrap_or(PairBehavior::SizeRefused)
            {
                PairBehavior::Applied => {
                    state.loaded = LoadedRun::Existing(closing.next_state.clone());
                    Ok(PairCommitResult::Applied {
                        closing_state: closing.next_state,
                        successor_state: successor.next_state,
                    })
                }
                PairBehavior::Conflict => Ok(PairCommitResult::Conflict {
                    reason: "injected pair conflict".into(),
                }),
                PairBehavior::Duplicate => Ok(PairCommitResult::Duplicate),
                PairBehavior::Error => Err(anyhow!("injected pair rejection")),
                PairBehavior::FenceLost => Err(fence_lost()),
                PairBehavior::SizeRefused => Ok(PairCommitResult::SizeRefused),
                PairBehavior::Unanswered => std::future::pending().await,
            }
        }

        async fn resolve_execution(&self, _execution: &ExecutionRef) -> Result<Option<RunKey>> {
            Ok(None)
        }

        async fn find_latest_run(
            &self,
            _namespace_id: tokeira_types::NamespaceId,
            _workflow_id: &tokeira_types::WorkflowId,
        ) -> Result<Option<RunKey>> {
            Ok(None)
        }

        async fn lookup_run(
            &self,
            _namespace_id: tokeira_types::NamespaceId,
            _workflow_id: &tokeira_types::WorkflowId,
            _run_id: Option<tokeira_types::RunId>,
        ) -> Result<Option<tokeira_storage::RunLookup>> {
            Ok(None)
        }

        async fn list_runs_for_namespace(
            &self,
            _namespace_id: tokeira_types::NamespaceId,
        ) -> Result<Vec<RunKey>> {
            Ok(Vec::new())
        }

        async fn load_run(&self, run_key: RunKey) -> Result<LoadedRun> {
            let (gate, stamp) = {
                let mut state = self.state.lock().await;
                let stamp = state
                    .stamp_owner
                    .as_ref()
                    .map(|owner| owner.read().expect("owner lock").cache_generation());
                (state.load_gates.remove(&run_key), stamp)
            };
            if let Some(gate) = gate {
                let _ = gate.held.send(());
                let _ = gate.release.await;
            }
            let mut state = self.state.lock().await;
            state.load_calls += 1;
            if state.fail_loads {
                anyhow::bail!("injected run load failure");
            }
            let mut loaded = state.loaded.clone();
            if let (Some(stamp), LoadedRun::Existing(image)) = (stamp, &mut loaded) {
                image.wft_stamp = stamp;
            }
            Ok(loaded)
        }

        async fn load_run_identity(
            &self,
            _run_key: RunKey,
        ) -> Result<Option<(tokeira_types::NamespaceId, tokeira_types::WorkflowId)>> {
            Ok(match &self.state.lock().await.loaded {
                LoadedRun::Existing(state) => Some((state.namespace_id, state.workflow_id.clone())),
                LoadedRun::Absent => None,
            })
        }

        async fn read_history(
            &self,
            _run_key: RunKey,
            _after_event_id: i64,
            _limit: usize,
        ) -> Result<Vec<HistoryEvent>> {
            Ok(Vec::new())
        }

        async fn lookup_request_dedupe(
            &self,
            _execution: &ExecutionRef,
            _request_id: &RequestId,
        ) -> Result<Option<RequestRecord>> {
            Ok(None)
        }

        async fn read_transition_audit(
            &self,
            _run_key: RunKey,
        ) -> Result<Vec<TransitionAuditRecord>> {
            Ok(Vec::new())
        }

        // Test mock: ShardEpoch is intentionally ignored. The lane tests
        // validate OCC retry logic and dispatch behaviour, not epoch fencing.
        // Production code routes through commit_transition_for_bundle which
        // carries the real epoch from the ShardOwner.
        async fn commit_transition(
            &self,
            run_key: RunKey,
            transition: Transition,
            _fence: WriteFence,
        ) -> Result<CommitResult> {
            let gate = {
                let mut state = self.state.lock().await;
                let in_flight = state.in_flight.entry(run_key).or_default();
                *in_flight += 1;
                if *in_flight > 1 {
                    state.overlapped = true;
                }
                state.commits_in_flight += 1;
                state.commit_high_water = state.commit_high_water.max(state.commits_in_flight);
                if let Some(owner) = &state.stamp_owner {
                    let generation = owner.read().expect("owner lock").cache_generation();
                    let stamp = (transition.next_state.wft_stamp, generation);
                    state.stamps.push(stamp);
                }
                let run_gate = state.run_gates.remove(&run_key);
                state.commit_gate.take().or(run_gate)
            };
            if let Some(gate) = gate {
                let _ = gate.held.send(());
                let _ = gate.release.await;
            }
            let mut state = self.state.lock().await;
            *state.in_flight.entry(run_key).or_default() -= 1;
            state.commits_in_flight -= 1;
            state.commit_calls += 1;
            match state
                .commit_behaviors
                .pop_front()
                .unwrap_or(CommitBehavior::Applied)
            {
                CommitBehavior::Applied => {
                    state.loaded = LoadedRun::Existing(transition.next_state.clone());
                    Ok(CommitResult::Applied {
                        new_state: transition.next_state,
                    })
                }
                CommitBehavior::Conflict => Ok(CommitResult::Conflict {
                    reason: "conflict".to_string(),
                }),
                CommitBehavior::CurrentConflict => Ok(CommitResult::CurrentExecutionConflict {
                    existing_run_key: RunKey::new(),
                    existing_open: true,
                    request_ids: Vec::new(),
                }),
                CommitBehavior::Duplicate => Ok(CommitResult::Duplicate),
                CommitBehavior::Error => Err(anyhow!("commit failed")),
                CommitBehavior::FenceLost => Err(fence_lost()),
                CommitBehavior::OverLimit => {
                    Err(RunLimitExceeded::of(RunLimit::HistoryCount).into())
                }
                CommitBehavior::NoConnection => Err(anyhow!("the pool is empty")
                    .context(tokeira_storage::PersistenceCapacityExhausted)),
                CommitBehavior::StoreClosed => {
                    Err(anyhow!("the gate is closed").context(tokeira_storage::StorageClosed))
                }
            }
        }

        async fn commit_transition_for_bundle(
            &self,
            run_key: RunKey,
            _execution_home_bundle: ShardId,
            transition: Transition,
            fence: WriteFence,
        ) -> Result<CommitResult> {
            self.commit_transition(run_key, transition, fence).await
        }

        async fn delete_run_for_bundle(
            &self,
            _run_key: RunKey,
            _execution_home_bundle: ShardId,
            _request: tokeira_storage::DeleteRunRequest,
            _fence: WriteFence,
        ) -> Result<tokeira_storage::DeleteRunResult> {
            Err(anyhow!("unused"))
        }

        async fn abandon_materialization(
            &self,
            _run_key: RunKey,
            _fence: WriteFence,
        ) -> Result<()> {
            Ok(())
        }

        async fn purge_run(&self, _run_key: RunKey) -> Result<()> {
            Ok(())
        }

        async fn list_run_bulk_writes(
            &self,
            _shard_id: tokeira_types::ShardId,
            _after: Option<RunKey>,
            _limit: usize,
        ) -> Result<Vec<tokeira_storage::RunBulkWrite>> {
            Ok(Vec::new())
        }

        async fn materialize_reset_successor(
            &self,
            _base_run_key: RunKey,
            _fork_event_id: i64,
            successor_run_id: RunId,
            _expected_current: Option<RunKey>,
            _fence: WriteFence,
        ) -> Result<()> {
            let mut state = self.state.lock().await;
            let successor_run_key = RunKey::derive(
                NamespaceId(uuid::Uuid::nil()),
                &WorkflowId("test".to_owned()),
                successor_run_id,
            );
            state.loaded = LoadedRun::Existing(sample_state(successor_run_key));
            if let LoadedRun::Existing(run) = &mut state.loaded {
                run.run_id = successor_run_id;
            }
            Ok(())
        }

        /// Read one fixed-cutoff queue-family page without claiming or mutating work.
        /// Per-row payload errors retain their position; SQL/key errors fail the page.
        async fn list_activity_dispatch_page(
            &self,
            _range: &tokeira_storage::ActivityDiscoveryRange,
            _cutoff: time::OffsetDateTime,
            _after: Option<tokeira_storage::ActivityDispatchPosition>,
            _limit: std::num::NonZeroU32,
        ) -> Result<tokeira_storage::ActivityDispatchPage> {
            anyhow::bail!("activity discovery is outside this test repository")
        }

        /// Enumerate every physical activity slot for a home, including legacy/orphan rows.
        async fn list_activity_dispatch_home_page(
            &self,
            _home: tokeira_types::ShardId,
            _after: Option<tokeira_storage::ActivityHomePosition>,
            _limit: std::num::NonZeroU32,
        ) -> Result<tokeira_storage::ActivityHomePage> {
            anyhow::bail!("activity discovery is outside this test repository")
        }

        async fn list_workflow_dispatch_page(
            &self,
            _range: &tokeira_storage::WorkflowDiscoveryRange,
            _after: Option<tokeira_storage::WorkflowDispatchPosition>,
            _limit: std::num::NonZeroU32,
        ) -> Result<tokeira_storage::WorkflowDispatchPage> {
            anyhow::bail!("workflow discovery is outside this test repository")
        }

        async fn list_workflow_dispatch_for_home(
            &self,
            _home: tokeira_types::ShardId,
            _after: Option<RunKey>,
            _limit: std::num::NonZeroU32,
        ) -> Result<Vec<RunKey>> {
            anyhow::bail!("workflow acquisition is outside this test repository")
        }

        async fn list_dispatchable_workflow_tasks(
            &self,
            _queue: &QueueKey,
            _limit: usize,
        ) -> Result<Vec<DispatchableWorkflowTask>> {
            Ok(Vec::new())
        }

        async fn list_due_dispatchable_activity_tasks(
            &self,
            _queue: &QueueKey,
            _now: OffsetDateTime,
            _limit: usize,
        ) -> Result<Vec<DispatchableActivityTask>> {
            Ok(Vec::new())
        }

        async fn list_all_dispatchable_activity_tasks(
            &self,
            _queue: &QueueKey,
            _limit: usize,
        ) -> Result<Vec<DispatchableActivityTask>> {
            Ok(Vec::new())
        }

        async fn delete_activity_dispatch_if_matches(
            &self,
            _candidate: &tokeira_storage::ActivityDispatchIdentity,
        ) -> Result<bool> {
            Ok(false)
        }

        async fn persist_to_backlog(
            &self,
            _entries: Vec<BacklogEntry>,
        ) -> std::result::Result<(), tokeira_storage::BacklogPersistError> {
            Ok(())
        }

        async fn drain_backlog(
            &self,
            _queue: &QueueKey,
            _limit: usize,
        ) -> Result<Vec<BacklogEntry>> {
            Ok(Vec::new())
        }

        async fn list_due_timers(
            &self,
            _now: OffsetDateTime,
            _limit: usize,
        ) -> Result<Vec<DueTimer>> {
            Ok(Vec::new())
        }

        async fn list_recovery_candidates_for_shard(
            &self,
            _shard_id: ShardId,
            _cursor: Option<&tokeira_storage::RecoveryCursor>,
            _limit: usize,
        ) -> Result<tokeira_storage::RecoveryPage> {
            Ok(tokeira_storage::RecoveryPage {
                states: Vec::new(),
                next: None,
            })
        }

        async fn list_due_dispatchable_activity_tasks_for_shard(
            &self,
            _shard_id: ShardId,
            _now: OffsetDateTime,
            _after: Option<&tokeira_storage::DueActivityDispatch>,
            _limit: usize,
        ) -> Result<Vec<tokeira_storage::DueActivityDispatch>> {
            Ok(Vec::new())
        }

        async fn list_due_timers_for_shard(
            &self,
            _shard_id: ShardId,
            _now: OffsetDateTime,
            _after: Option<&DueTimer>,
            _limit: usize,
        ) -> Result<tokeira_storage::DueTimers> {
            Ok(Default::default())
        }

        async fn delete_due_timer_if_matches(
            &self,
            _timer: &DueTimer,
            _reason: tokeira_storage::StaleTimer,
        ) -> Result<bool> {
            Ok(false)
        }
    }

    #[async_trait]
    impl ProjectionLog for MockRepo {
        async fn read_page(
            &self,
            _partition_id: u32,
            _fanout: u16,
            _after: Option<ProjectionImageKey>,
            _limit: usize,
        ) -> Result<ProjectionPage> {
            Ok(ProjectionPage {
                images: Vec::new(),
                oldest_written_at: None,
            })
        }

        async fn delete_images(
            &self,
            _partition_id: u32,
            _fanout: u16,
            _keys: &[ProjectionImageKey],
        ) -> Result<u64> {
            Ok(0)
        }
    }

    #[async_trait]
    impl LeaseRepository for MockRepo {
        async fn prepare_to_take(&self) -> Result<()> {
            Ok(())
        }

        fn bundle_lease_duration(&self) -> Option<time::Duration> {
            None
        }

        async fn try_acquire_bundle(
            &self,
            _bundle: ShardId,
            _owner: String,
            _node_endpoint: String,
        ) -> Result<LeaseOutcome> {
            Ok(LeaseOutcome::Acquired {
                epoch: ShardEpoch::ZERO,
            })
        }

        async fn renew_bundle(
            &self,
            _bundle: ShardId,
            _owner: String,
            _epoch: ShardEpoch,
            _node_endpoint: String,
            _deadline: Option<tokio::time::Instant>,
        ) -> Result<LeaseOutcome> {
            Ok(LeaseOutcome::Renewed {
                epoch: ShardEpoch::ZERO,
            })
        }

        async fn list_bundle_leases(&self) -> Result<Vec<tokeira_storage::BundleLease>> {
            Ok(Vec::new())
        }

        async fn relinquish_bundle(
            &self,
            _bundle: ShardId,
            _owner: String,
            _epoch: ShardEpoch,
        ) -> Result<LeaseOutcome> {
            Ok(LeaseOutcome::Acquired {
                epoch: ShardEpoch::ZERO,
            })
        }
    }

    #[derive(Clone)]
    struct MockPublisher {
        state: Arc<AsyncMutex<MockPublisherState>>,
        wake: Arc<Notify>,
        /// The broker whose parked polls starts reserve, when a test gives one.
        broker: Option<crate::broker::InMemoryBroker>,
    }

    #[derive(Default)]
    struct MockPublisherState {
        publishes: Vec<(RunKey, Vec<DispatchOp>)>,
        submits: Vec<(RunKey, Command)>,
        submit_result: Option<CommitResult>,
        fail: bool,
    }

    impl MockPublisher {
        fn new() -> Self {
            Self {
                state: Arc::new(AsyncMutex::new(MockPublisherState::default())),
                wake: Arc::new(Notify::new()),
                broker: None,
            }
        }

        fn with_broker(mut self, broker: crate::broker::InMemoryBroker) -> Self {
            self.broker = Some(broker);
            self
        }

        async fn with_failure(self) -> Self {
            self.state.lock().await.fail = true;
            self
        }

        async fn with_submit_result(self, submit_result: CommitResult) -> Self {
            self.state.lock().await.submit_result = Some(submit_result);
            self
        }

        async fn snapshot(&self) -> MockPublisherStateSnapshot {
            let state = self.state.lock().await;
            MockPublisherStateSnapshot {
                publishes: state.publishes.clone(),
                submits: state.submits.clone(),
            }
        }
    }

    #[derive(Debug, PartialEq)]
    struct MockPublisherStateSnapshot {
        publishes: Vec<(RunKey, Vec<DispatchOp>)>,
        submits: Vec<(RunKey, Command)>,
    }

    #[async_trait]
    impl DispatchPublisher for MockPublisher {
        async fn metric_namespace(&self, _: NamespaceId) -> Option<String> {
            Some("default".to_string())
        }

        async fn publish(
            &self,
            run_key: RunKey,
            _execution_home: ShardId,
            ops: &[DispatchOp],
        ) -> Result<()> {
            let mut state = self.state.lock().await;
            state.publishes.push((run_key, ops.to_vec()));
            drop(state);
            self.wake.notify_waiters();
            let state = self.state.lock().await;
            if state.fail {
                return Err(anyhow!("publisher failed"));
            }
            Ok(())
        }

        async fn submit_to_run(&self, run_key: RunKey, command: Command) -> Result<CommitResult> {
            let mut state = self.state.lock().await;
            state.submits.push((run_key, command));
            drop(state);
            self.wake.notify_waiters();
            let state = self.state.lock().await;
            if state.fail {
                return Err(anyhow!("publisher failed"));
            }
            Ok(state
                .submit_result
                .clone()
                .unwrap_or(CommitResult::Duplicate))
        }

        async fn reserve_start_poller(
            &self,
            state: &WorkflowState,
        ) -> Option<(ReservedPoller, tokeira_kernel::ReservedStartTarget)> {
            // A task queue that no deployment routes.
            let routing = tokeira_storage::StoredRoutingConfig::default();
            let (queue, target) =
                crate::runtime::workflow_task::reserved_start_target(state, Some(&routing))?;
            Some((
                self.broker.as_ref()?.try_reserve_poller(&queue).await?,
                target,
            ))
        }

        async fn return_start_poller(&self, reserved: ReservedPoller) {
            match &self.broker {
                Some(broker) => broker.return_reserved_poller(reserved).await,
                None => drop(reserved),
            }
        }
    }

    #[derive(Clone)]
    struct ContinueAsNewKernel {
        status: ExecutionStatus,
        include_continue_event: bool,
        workflow_run_timeout: Option<Duration>,
        retry_policy: Option<tokeira_types::RetryPolicy>,
        first_run_started_at: Option<OffsetDateTime>,
        initial_versioning_behavior: ContinueAsNewVersioningBehavior,
        successor_versioning_info: Option<WorkflowVersioningInfo>,
    }

    impl ContinueAsNewKernel {
        fn continued_as_new() -> Self {
            Self {
                status: ExecutionStatus::ContinuedAsNew,
                include_continue_event: true,
                workflow_run_timeout: Some(Duration::minutes(5)),
                retry_policy: None,
                first_run_started_at: None,
                initial_versioning_behavior: ContinueAsNewVersioningBehavior::Unspecified,
                successor_versioning_info: None,
            }
        }
    }

    impl Kernel for ContinueAsNewKernel {
        fn apply(&self, loaded: LoadedRun, command: Command) -> Result<Transition, Reject> {
            if matches!(&command, Command::Start(_)) {
                return tokeira_kernel::BasicKernel.apply(loaded, command);
            }
            let LoadedRun::Existing(current) = loaded else {
                panic!("tests expect an existing run");
            };

            let mut next_state = current.clone();
            next_state.transition_seq = current.transition_seq.next();
            next_state.last_event_id += 1;
            next_state.status = self.status;
            next_state.closed_at = Some(OffsetDateTime::now_utc());
            next_state.first_run_started_at =
                self.first_run_started_at.or(current.first_run_started_at);
            next_state.pending_workflow_task = None;

            let history_events = if self.include_continue_event {
                smallvec![HistoryEvent {
                    event_group_markers: Vec::new(),
                    user_metadata: None,
                    event_id: current.last_event_id + 1,
                    happened_at: OffsetDateTime::now_utc(),
                    kind: tokeira_kernel::HistoryEventKind::WorkflowExecutionContinuedAsNew {
                        inherit_build_id: false,
                        new_run_id: RunId::new(),
                        workflow_type: WorkflowType("continued".to_string()),
                        task_queue: TaskQueueName("continued-q".to_string()),
                        input: Payloads(vec![]),
                        memo: Memo::default(),
                        search_attributes: SearchAttributes::default(),
                        workflow_execution_timeout: current.workflow_execution_timeout,
                        workflow_run_timeout: self.workflow_run_timeout,
                        workflow_task_timeout: Duration::seconds(15),
                        retry_policy: self.retry_policy.clone(),
                        initiator: tokeira_kernel::ContinueAsNewInitiator::Workflow,
                        failure: None,
                        last_completion_result: None,
                        backoff_start_interval: None,
                        cron_schedule: None,
                        header: None,
                        workflow_task_completed_event_id: 0,
                        initial_versioning_behavior: self.initial_versioning_behavior,
                        successor_versioning_info: self.successor_versioning_info.clone(),
                    },
                }]
            } else {
                smallvec![HistoryEvent {
                    event_group_markers: Vec::new(),
                    user_metadata: None,
                    event_id: current.last_event_id + 1,
                    happened_at: OffsetDateTime::now_utc(),
                    kind: tokeira_kernel::HistoryEventKind::WorkflowExecutionCompleted {
                        result: Payloads::default(),
                        workflow_task_completed_event_id: 0,
                        new_execution_run_id: None,
                    },
                }]
            };

            Ok(Transition {
                expected_seq: current.transition_seq,
                next_state,
                history_events,
                event_principals: smallvec![None],
                request_dedupe_ops: SmallVec::new(),
                activity_ops: SmallVec::new(),
                timer_ops: SmallVec::new(),
                dispatch_ops: SmallVec::new(),
                events_numbered_at_close: 0,
                workflow_task_heartbeat_timed_out: false,
                growth_limits: None,
                current_run_seen: None,
            })
        }
    }

    #[derive(Clone)]
    struct CapturingKernel {
        observed: Arc<Mutex<Vec<String>>>,
    }

    impl Kernel for CapturingKernel {
        fn apply(&self, loaded: LoadedRun, _command: Command) -> Result<Transition, Reject> {
            if let Some(metadata) = tracing::Span::current().metadata() {
                self.observed
                    .lock()
                    .expect("observed lock poisoned")
                    .push(metadata.name().to_string());
            }
            let LoadedRun::Existing(current) = loaded else {
                panic!("tests expect an existing run");
            };

            let mut next_state = current.clone();
            next_state.transition_seq = current.transition_seq.next();
            next_state.last_event_id += 1;

            Ok(Transition {
                expected_seq: current.transition_seq,
                next_state,
                history_events: SmallVec::new(),
                event_principals: SmallVec::new(),
                request_dedupe_ops: SmallVec::new(),
                activity_ops: SmallVec::new(),
                timer_ops: SmallVec::new(),
                dispatch_ops: SmallVec::new(),
                events_numbered_at_close: 0,
                workflow_task_heartbeat_timed_out: false,
                growth_limits: None,
                current_run_seen: None,
            })
        }
    }

    fn sample_state(run_key: RunKey) -> WorkflowState {
        let namespace_id = NamespaceId::new();
        WorkflowState {
            activity_start_receipts: std::collections::BTreeMap::new(),
            inherited_build_id: None,
            used_worker_deployment_versions: Some(Vec::new()),
            completed_update_count: 0,
            signal_count: 0,
            outbound: Some(Default::default()),
            run_key,
            namespace_id,
            workflow_id: WorkflowId("workflow".to_string()),
            run_id: RunId::new(),
            workflow_type: WorkflowType("example".to_string()),
            task_queue: TaskQueueName("queue-a".to_string()),
            deployment: None,
            build_id: None,
            status: ExecutionStatus::Running,
            transition_seq: DurableTransitionSeq::ZERO,
            last_event_id: 0,
            external_payload_count: 0,
            external_payload_size_bytes: 0,
            next_workflow_task_seq: LogicalTaskSeq::ONE,
            pending_workflow_task: Some(PendingWorkflowTask {
                original_scheduled_at: None,
                advice: Default::default(),
                task_type: tokeira_kernel::WorkflowTaskType::Normal,
                schedule_to_start_deadline: None,
                target_worker_deployment_version_changed: false,
                target_version_changed_enabled: false,
                target_revision_number: 0,
                target_deployment_version: None,
                logical_seq: LogicalTaskSeq::ONE,
                scheduled_event_id: 1,
                scheduled_at: OffsetDateTime::now_utc(),
                started_event_id: None,
                started_at: None,
                attempt: 1,
            }),
            previous_started_event_id: 0,
            workflow_task_attempt: 1,
            workflow_task_attempts_since_last_success: 0,
            workflow_task_build: None,
            workflow_task_redirect_counter: 0,
            last_workflow_task_problem: None,
            sticky: None,
            pause_info: None,
            cancel_requested: false,
            wft_stamp: 0,
            memo: Memo::default(),
            search_attributes: SearchAttributes::default(),
            workflow_execution_timeout: None,
            workflow_run_timeout: None,
            workflow_task_timeout: Duration::seconds(10),
            retry_policy: None,
            attempt: 1,
            first_execution_run_id: None,
            original_execution_run_id: None,
            reset_run_id: None,
            parent_run_key: None,
            parent_workflow_id: None,
            parent_run_id: None,
            parent_namespace_id: None,
            parent_namespace_name: None,
            parent_initiated_event_id: 0,
            root_workflow_id: None,
            root_run_id: None,
            last_completion_result: None,
            activities: BTreeMap::<String, ActivityState>::new(),
            timers: BTreeMap::new(),
            children: BTreeMap::new(),
            closed_children_for_describe: None,
            pending_external_signals: BTreeMap::new(),
            pending_external_cancels: BTreeMap::new(),
            pending_updates: BTreeMap::new(),
            admitted_updates: std::collections::HashSet::new(),
            history_admitted_updates: Default::default(),
            held_update_callbacks: Default::default(),
            completed_updates: Default::default(),
            pending_nexus_operations: BTreeMap::new(),
            versioning_info: None,
            worker_deployment_name: None,
            completion_callbacks: Vec::new(),
            user_metadata: None,
            links: Vec::new(),
            workflow_start_delay: None,
            priority: None,
            started_at: OffsetDateTime::now_utc(),
            first_run_started_at: None,
            closed_at: None,
            close_result: None,
            close_failure: None,
            request_id_infos: std::collections::BTreeMap::new(),
            buffered_events: Vec::new(),
            auto_reset_points: Vec::new(),
        }
    }

    fn sample_command(label: &str) -> Command {
        Command::Signal(tokeira_kernel::SignalRequest {
            signal_name: label.to_string(),
            input: Payloads::default(),
            header: None,
            links: Vec::new(),
            request: RequestContext {
                request_id: RequestId(format!("req-{label}")),
                caller_identity: None,
                principal: None,
                received_at: OffsetDateTime::now_utc(),
            },
            now: OffsetDateTime::now_utc(),
        })
    }

    fn sample_dispatch_ops(namespace_id: NamespaceId) -> SmallVec<[DispatchOp; 4]> {
        smallvec![DispatchOp::EnqueueWorkflowTask {
            speculative: false,
            normal_task_queue: None,
            queue: QueueKey {
                namespace_id,
                task_queue: TaskQueueName("queue-a".to_string()),
                task_kind: TaskKind::Workflow,
                deployment: None,
                build_id: None,
            },
            logical_seq: LogicalTaskSeq::ONE,
            sticky_preferred: Some(WorkerIdentity("worker-a".to_string())),
            priority: None,
        }]
    }

    fn lane_message(
        run_key: RunKey,
        label: &str,
    ) -> (LaneMessage, oneshot::Receiver<Result<CommitResult>>) {
        let (reply_tx, reply_rx) = oneshot::channel();
        (
            LaneMessage::new(0, run_key, sample_command(label), reply_tx),
            reply_rx,
        )
    }

    /// A lane whose activations each hold one of `slots`, as the runtime's
    /// lanes share the node's.
    fn spawn_slotted_lane<R>(
        lane_id: usize,
        kernel: MockKernel,
        repo: R,
        owner: Arc<RwLock<ShardOwner>>,
        config: LaneConfig,
        slots: Arc<Semaphore>,
    ) -> LaneHandle
    where
        R: RunRepository + Clone + 'static,
    {
        spawn_lane_with_id(
            lane_id,
            kernel,
            repo,
            MockPublisher::new(),
            owner,
            crate::activity_timeout::ActivityTrackingState::default(),
            crate::timeout::WorkflowTimeoutTrackingState::default(),
            crate::wft_timeout::WftTimeoutTrackingState::default(),
            crate::nexus::NexusTimeoutTrackingState::default(),
            crate::UpdateRegistry::new(),
            CloseAttempts::default(),
            config,
            system_clock(),
            slots,
        )
    }

    fn test_shard_owner() -> Arc<RwLock<ShardOwner>> {
        let owner = Arc::new(RwLock::new(ShardOwner::new(1)));
        {
            let mut guard = owner.write().expect("owner lock poisoned");
            let _ = guard.record_acquired(ShardId(0), ShardEpoch::ZERO);
            guard.mark_active(ShardId(0));
        }
        owner
    }

    #[test]
    fn lane_config_defaults() {
        let config = LaneConfig::default();
        assert_eq!(config.max_occ_retries, 5);
        assert_eq!(config.max_drain_per_activation, 16);
        assert!(!config.controller_managed_placement);
        assert_eq!(config.cache_max_entries, 4096);
    }

    #[test]
    fn lane_config_edge_values_are_representable() {
        let config = LaneConfig {
            max_occ_retries: 0,
            max_drain_per_activation: 1,
            controller_managed_placement: true,
            cache_max_entries: 0,
            cache_idle_timeout: std::time::Duration::ZERO,
        };
        assert_eq!(config.max_occ_retries, 0);
        assert_eq!(config.max_drain_per_activation, 1);
        assert!(config.controller_managed_placement);
    }

    #[tokio::test]
    async fn lane_cache_reuses_loaded_state_between_commands() {
        let run_key = RunKey::new();
        let state = sample_state(run_key);
        let repo = MockRepo::new(
            LoadedRun::Existing(state.clone()),
            vec![CommitBehavior::Applied, CommitBehavior::Applied],
        );
        let kernel = MockKernel::new(SmallVec::new());
        let shard_owner = test_shard_owner();
        let config = LaneConfig::default();
        let mut cache = LaneCache::new(&config);

        let first = handle_message_with_cache(
            &kernel,
            &repo,
            &shard_owner,
            &UpdateRegistry::new(),
            run_key,
            sample_command("first"),
            config.max_occ_retries,
            &mut cache,
            &mut None,
            &SystemClock,
        )
        .await
        .unwrap();
        assert!(matches!(first.0, CommitResult::Applied { .. }));

        let second = handle_message_with_cache(
            &kernel,
            &repo,
            &shard_owner,
            &UpdateRegistry::new(),
            run_key,
            sample_command("second"),
            config.max_occ_retries,
            &mut cache,
            &mut None,
            &SystemClock,
        )
        .await
        .unwrap();
        assert!(matches!(second.0, CommitResult::Applied { .. }));

        let (load_calls, commit_calls, _) = repo.snapshot().await;
        assert_eq!(load_calls, 1);
        assert_eq!(commit_calls, 2);
    }

    // Feature: projection-accumulator, Property 2: complete baseline image equivalence
    // Feature: projection-accumulator, Property 7: failure isolation and existing commit contract
    // Cache the persisted winner and discard every losing local fold.
    #[tokio::test]
    async fn projection_accumulator_lane_seeds_reloads_and_caches_committed_state() {
        let key = RunKey::new();
        let repo = tokeira_storage::InMemoryStore::default();
        let mut state = sample_state(key);
        state.transition_seq = DurableTransitionSeq(1);
        crate::projection_accumulator_tests::commit_state(&repo, state, DurableTransitionSeq::ZERO)
            .await;
        let repo =
            crate::projection_accumulator_tests::legacy_copy(&repo, key, vec!["legacy".into()])
                .await;
        let before_noop = repo.snapshot().await.unwrap();
        let config = LaneConfig::default();
        let owner = test_shard_owner();
        let noop = MockKernel::new(SmallVec::new()).with_noop();
        handle_message(
            &noop,
            &repo,
            &owner,
            key,
            sample_command("seed-only"),
            &config,
            0,
        )
        .await
        .unwrap();
        assert_eq!(repo.snapshot().await.unwrap(), before_noop);

        let kernel = MockKernel::new(SmallVec::new());
        let mut cache = LaneCache::new(&config);
        let (result, ..) = handle_message_with_cache(
            &kernel,
            &repo,
            &owner,
            &UpdateRegistry::new(),
            key,
            sample_command("cold"),
            2,
            &mut cache,
            &mut None,
            &SystemClock,
        )
        .await
        .unwrap();
        let CommitResult::Applied { new_state: first } = result else {
            panic!("cold commit")
        };
        assert_eq!(
            first.used_worker_deployment_versions,
            Some(vec!["legacy".into()])
        );
        assert_eq!(cache.get(key), Some(LoadedRun::Existing(first.clone())));

        let mut winner = first.clone();
        winner.transition_seq = first.transition_seq.next();
        winner
            .used_worker_deployment_versions
            .as_mut()
            .unwrap()
            .push("winner".into());
        crate::projection_accumulator_tests::commit_state(&repo, winner, first.transition_seq)
            .await;
        let LoadedRun::Existing(mut loser) = cache.get(key).unwrap() else {
            panic!("cache")
        };
        loser
            .used_worker_deployment_versions
            .as_mut()
            .unwrap()
            .push("loser".into());
        cache.insert(key, LoadedRun::Existing(loser));
        let (result, ..) = handle_message_with_cache(
            &kernel,
            &repo,
            &owner,
            &UpdateRegistry::new(),
            key,
            sample_command("occ"),
            2,
            &mut cache,
            &mut None,
            &SystemClock,
        )
        .await
        .unwrap();
        let CommitResult::Applied { new_state } = result else {
            panic!("retry commit")
        };
        assert_eq!(
            new_state.used_worker_deployment_versions,
            Some(vec!["legacy".into(), "winner".into()])
        );
        assert_eq!(cache.get(key), Some(LoadedRun::Existing(new_state.clone())));
        assert_eq!(
            repo.load_run(key).await.unwrap(),
            LoadedRun::Existing(new_state)
        );
        cache.evict(key);
        let (result, ..) = handle_message_with_cache(
            &kernel,
            &repo,
            &owner,
            &UpdateRegistry::new(),
            key,
            sample_command("evicted"),
            2,
            &mut cache,
            &mut None,
            &SystemClock,
        )
        .await
        .unwrap();
        let CommitResult::Applied { new_state } = result else {
            panic!("evicted commit")
        };
        assert_eq!(
            new_state.used_worker_deployment_versions,
            Some(vec!["legacy".into(), "winner".into()])
        );
    }

    #[tokio::test]
    async fn explicit_kernel_noop_bypasses_durable_commit() {
        let run_key = RunKey::new();
        let state = sample_state(run_key);
        let repo = MockRepo::new(
            LoadedRun::Existing(state.clone()),
            vec![CommitBehavior::Error],
        );
        let kernel = MockKernel::new(SmallVec::new()).with_noop();

        let result = handle_message(
            &kernel,
            &repo,
            &test_shard_owner(),
            run_key,
            sample_command("noop"),
            &LaneConfig::default(),
            0,
        )
        .await
        .unwrap();

        assert_eq!(result.1, SmallVec::<[DispatchOp; 4]>::new());
        assert_eq!(result.2, SmallVec::<[HistoryEvent; 1]>::new());
        assert_eq!(result.0, CommitResult::Applied { new_state: state });
        let (load_calls, commit_calls, _) = repo.snapshot().await;
        assert_eq!(load_calls, 1);
        assert_eq!(commit_calls, 0);
    }

    #[tokio::test]
    async fn lane_cache_evicts_on_occ_conflict_before_retry() {
        let run_key = RunKey::new();
        let state = sample_state(run_key);
        let repo = MockRepo::new(
            LoadedRun::Existing(state.clone()),
            vec![CommitBehavior::Conflict, CommitBehavior::Applied],
        );
        let kernel = MockKernel::new(SmallVec::new());
        let shard_owner = test_shard_owner();
        let config = LaneConfig::default();
        let mut cache = LaneCache::new(&config);

        let result = handle_message_with_cache(
            &kernel,
            &repo,
            &shard_owner,
            &UpdateRegistry::new(),
            run_key,
            sample_command("conflict"),
            config.max_occ_retries,
            &mut cache,
            &mut None,
            &SystemClock,
        )
        .await
        .unwrap();

        assert!(matches!(result.0, CommitResult::Applied { .. }));
        let (load_calls, commit_calls, _) = repo.snapshot().await;
        assert_eq!(load_calls, 2);
        assert_eq!(commit_calls, 2);
    }

    #[test]
    fn lane_cache_idle_timeout_evicts_stale_entries_without_sleeping() {
        let run_key = RunKey::new();
        let config = LaneConfig {
            cache_idle_timeout: StdDuration::from_secs(1),
            ..LaneConfig::default()
        };
        let mut cache = LaneCache::new(&config);
        cache.insert(run_key, LoadedRun::Existing(sample_state(run_key)));
        cache.entries.get_mut(&run_key).unwrap().last_accessed = Instant::now()
            .checked_sub(StdDuration::from_secs(2))
            .unwrap();

        assert!(cache.get(run_key).is_none());
        assert!(!cache.entries.contains_key(&run_key));
    }

    #[tokio::test]
    async fn workflow_dispatch_start_submission_preserves_request_across_occ_retries() {
        let key = RunKey::new();
        let repo = MockRepo::new(
            LoadedRun::Existing(sample_state(key)),
            vec![
                CommitBehavior::Conflict,
                CommitBehavior::Conflict,
                CommitBehavior::Applied,
            ],
        );
        let kernel = MockKernel::new(SmallVec::new());
        let command = Command::WorkflowTaskStarted(tokeira_kernel::StartWorkflowTaskRequest {
            worker_version: None,
            logical_seq: LogicalTaskSeq(17),
            worker_identity: WorkerIdentity("worker".into()),
            request_id: "one-submission".into(),
            history_size_bytes: 0,
            advice_policy: tokeira_kernel::ContinueAsNewAdvicePolicy::V1_31_0,
            deployment_transition: None,
            deployment_transition_revision_number: None,
            target_version_changed_enabled: false,
            target_revision_number: 0,
            target_deployment_version: None,
            polled_task_queue: TaskQueueName("queue".into()),
            now: OffsetDateTime::UNIX_EPOCH,
        });
        let result = handle_message(
            &kernel,
            &repo,
            &test_shard_owner(),
            key,
            command.clone(),
            &LaneConfig::default(),
            3,
        )
        .await
        .unwrap();
        assert!(matches!(result.0, CommitResult::Applied { .. }));
        let (commands, _) = kernel.snapshot();
        assert_eq!(commands, vec![command.clone(), command.clone(), command]);
    }

    proptest! {
        #[test]
        fn lane_cache_never_exceeds_configured_capacity(max_entries in 1usize..32, count in 1usize..128) {
            let config = LaneConfig {
                cache_max_entries: max_entries,
                ..LaneConfig::default()
            };
            let mut cache = LaneCache::new(&config);

            for index in 0..count {
                let run_key = RunKey(uuid::Uuid::from_u128(index as u128));
                cache.insert(run_key, LoadedRun::Existing(sample_state(run_key)));
                prop_assert!(cache.entries.len() <= max_entries);
            }
        }
    }

    /// A lane handle whose queue nothing drains, for accounting tests.
    fn detached_lane() -> LaneHandle {
        let (wake, _) = mpsc::channel(1);
        LaneHandle {
            lane_id: 0,
            max_occ_retries: LaneConfig::default().max_occ_retries,
            shared: LaneShared::new(
                &LaneConfig::default(),
                test_shard_owner(),
                Default::default(),
                Arc::default(),
            ),
            update_registry: UpdateRegistry::new(),
            wake,
            identity_requests: Arc::default(),
            identities: Arc::new(tokeira_types::RandomIdentities),
        }
    }

    #[test]
    fn queued_depth_counts_accepted_unstarted_commands() {
        let handle = detached_lane();
        let run_key = RunKey::new();
        assert_eq!(handle.queued_depth(), 0);

        let unspent = handle.reserve(run_key).unwrap();
        let (reply_tx, _reply_rx) = oneshot::channel();
        handle
            .try_enqueue(LaneMessage::new(
                0,
                run_key,
                sample_command("queued"),
                reply_tx,
            ))
            .unwrap();
        assert_eq!(handle.queued_depth(), 1);
        assert_eq!(handle.reserved_claims(), 2);

        // A reservation dropped without a command gives its claim back.
        drop(unspent);
        assert_eq!(handle.queued_depth(), 1);
        assert_eq!(handle.reserved_claims(), 1);
    }

    /// Serializes the tests that install tracing dispatchers.
    ///
    /// Cross-test tracing interference is real but cannot be deterministically
    /// eliminated from test code: `Dispatch::new` registration races other
    /// threads' one-time lock-free callsite registrations inside tracing-core,
    /// and a missed callsite stays cached `Interest::never` for the process
    /// (diagnosed during the deployment-restructuring slice; a process-global
    /// test dispatcher was tried and rejected — it changes behaviour for every
    /// test, e.g. `ChannelTraceContext::capture_current` starts returning
    /// `Some` everywhere). The §10.4 bar therefore runs tests under nextest's
    /// per-test process isolation, where no sibling tests exist to race; this
    /// guard remains so plain `cargo test` stays orderly rather than flaky by
    /// design. Poisoning is ignored: no shared state outlives a holder.
    fn tracing_dispatch_guard() -> std::sync::MutexGuard<'static, ()> {
        static TRACING_DISPATCH_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());
        TRACING_DISPATCH_LOCK
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    #[test]
    fn lane_processing_span_records_origin_trace_context() {
        let _tracing = tracing_dispatch_guard();
        let provider = opentelemetry_sdk::trace::SdkTracerProvider::builder().build();
        let tracer = provider.tracer("lane-test");
        let capture = SpanCapture::default();
        let subscriber = tracing_subscriber::registry()
            .with(capture.clone())
            .with(tracing_opentelemetry::layer().with_tracer(tracer));
        let dispatch = tracing::Dispatch::new(subscriber);

        let (message, expected_trace_id, expected_span_id) =
            tracing::dispatcher::with_default(&dispatch, || {
                let dispatch_span = tracing::info_span!("edge.dispatch");
                let _entered = dispatch_span.enter();
                let (reply_tx, _reply_rx) = oneshot::channel();
                let message =
                    LaneMessage::new(7, RunKey::new(), sample_command("traced"), reply_tx);
                let context = message
                    .trace_context
                    .as_ref()
                    .expect("message should capture active OTel span context");
                let expected_trace_id = context.trace_id_hex();
                let expected_span_id = context.span_id_hex();
                let _processing_span =
                    lane_processing_span(&message, command_type_name(&message.command));
                (message, expected_trace_id, expected_span_id)
            });

        assert!(message.trace_context.is_some());
        let spans = capture.0.lock().expect("0 lock poisoned");
        let (_, fields) = spans
            .iter()
            .find(|(name, _)| name == "lane.process")
            .expect("lane processing span should be created");
        assert_eq!(
            fields.get("tokeira.origin_trace_id"),
            Some(&expected_trace_id)
        );
        assert_eq!(
            fields.get("tokeira.origin_span_id"),
            Some(&expected_span_id)
        );
        assert_eq!(fields.get("tokeira.lane_id"), Some(&"7".to_string()));
        assert!(!fields.contains_key("tokeira.shard_id"));
        assert!(!fields.contains_key("tokeira.bundle_id"));
        assert_eq!(
            fields.get("tokeira.command_type"),
            Some(&"Signal".to_string())
        );
    }

    #[tokio::test(flavor = "current_thread")]
    // The process-global tracing dispatcher fixture is intentionally serialized
    // across the awaited operation so another test cannot replace it mid-span.
    #[allow(clippy::await_holding_lock)]
    async fn handle_message_records_kernel_and_storage_span_attributes() {
        let _tracing = tracing_dispatch_guard();
        let capture = SpanCapture::default();
        let subscriber = tracing_subscriber::registry().with(capture.clone());
        let dispatch = tracing::Dispatch::new(subscriber);
        let _guard = tracing::dispatcher::set_default(&dispatch);

        let mut state = sample_state(RunKey::new());
        let home = execution_home_bundle(
            state.namespace_id.0.as_bytes(),
            state.workflow_id.0.as_bytes(),
            8,
        );
        state.run_key = RunKey(uuid::Uuid::from_u128(u128::from((home.0 + 1) % 8)));
        let run_key = state.run_key;
        let repo = MockRepo::new(
            LoadedRun::Existing(state.clone()),
            vec![CommitBehavior::Applied],
        );
        let kernel = MockKernel::new(SmallVec::new());
        let mut owner = ShardOwner::new(8);
        owner.record_acquired(home, ShardEpoch(17));
        owner.mark_active(home);
        let shard_owner = Arc::new(RwLock::new(owner));
        let (reply, _) = oneshot::channel();
        let message = LaneMessage::new(0, run_key, sample_command("span-attrs"), reply);
        let processing_span = lane_processing_span(&message, command_type_name(&message.command));

        let result = handle_message(
            &kernel,
            &repo,
            &shard_owner,
            run_key,
            sample_command("span-attrs"),
            &LaneConfig::default(),
            5,
        )
        .instrument(processing_span)
        .await
        .unwrap();

        assert!(matches!(result.0, CommitResult::Applied { .. }));
        let captured = capture.0.lock().expect("0 lock poisoned");
        let processing = captured
            .iter()
            .find(|(name, _)| name == "lane.process")
            .unwrap();
        assert_eq!(
            processing.1.get("tokeira.shard_id"),
            Some(&home.0.to_string())
        );
        assert_eq!(
            processing.1.get("tokeira.bundle_id"),
            Some(&home.0.to_string())
        );
        let kernel_span = captured
            .iter()
            .find(|(name, _)| name == "kernel.transition")
            .expect("kernel transition span should be emitted");
        assert_eq!(
            kernel_span.1.get("tokeira.run_id"),
            Some(&state.run_id.0.to_string())
        );
        assert_eq!(
            kernel_span.1.get("tokeira.workflow_type"),
            Some(&state.workflow_type.0)
        );
        assert_eq!(
            kernel_span.1.get("tokeira.transition_number"),
            Some(&state.transition_seq.next().0.to_string())
        );

        let storage_span = captured
            .iter()
            .find(|(name, _)| name == "storage.commit")
            .expect("storage commit span should be emitted");
        assert_eq!(
            storage_span.1.get("tokeira.storage_operation"),
            Some(&"commit_transition_for_bundle".to_string())
        );
        assert_eq!(
            storage_span.1.get("tokeira.dsql_class"),
            Some(&"commit".to_string())
        );
        assert_eq!(
            storage_span.1.get("tokeira.occ_retries"),
            Some(&"0".to_string())
        );
    }

    proptest! {
        #[test]
        fn property_reload_and_recompute_on_conflict(conflicts in 0u32..4) {
            let rt = Runtime::new().unwrap();
            let (result, load_calls, commit_calls, command_len, loaded_len) = rt.block_on(async move {
                let run_key = RunKey::new();
                let state = sample_state(run_key);
                let repo = MockRepo::new(
                    LoadedRun::Existing(state.clone()),
                    std::iter::repeat_n(CommitBehavior::Conflict, conflicts as usize)
                        .chain(std::iter::once(CommitBehavior::Applied))
                        .collect(),
                );
                let kernel = MockKernel::new(sample_dispatch_ops(state.namespace_id));
                let shard_owner = test_shard_owner();

                let (result, _, _) = handle_message(&kernel, &repo, &shard_owner, run_key, sample_command("a"), &LaneConfig::default(), 8).await.unwrap();
                let (load_calls, commit_calls, _) = repo.snapshot().await;
                let (commands, loaded_runs) = kernel.snapshot();
                (result, load_calls, commit_calls, commands.len(), loaded_runs.len())
            });
            let applied = matches!(result, CommitResult::Applied { .. });
            prop_assert!(applied);
            prop_assert_eq!(load_calls, conflicts as usize + 1);
            prop_assert_eq!(commit_calls, conflicts as usize + 1);
            prop_assert_eq!(command_len, conflicts as usize + 1);
            prop_assert_eq!(loaded_len, conflicts as usize + 1);
        }

        #[test]
        fn property_same_command_across_retries(conflicts in 0u32..4) {
            let rt = Runtime::new().unwrap();
            let commands = rt.block_on(async move {
                let run_key = RunKey::new();
                let state = sample_state(run_key);
                let repo = MockRepo::new(
                    LoadedRun::Existing(state.clone()),
                    std::iter::repeat_n(CommitBehavior::Conflict, conflicts as usize)
                        .chain(std::iter::once(CommitBehavior::Applied))
                        .collect(),
                );
                let kernel = MockKernel::new(sample_dispatch_ops(state.namespace_id));
                let command = sample_command("stable");
                let shard_owner = test_shard_owner();

                let _ = handle_message(&kernel, &repo, &shard_owner, run_key, command.clone(), &LaneConfig::default(), 8).await.unwrap();
                kernel.snapshot().0
            });
            prop_assert!(!commands.is_empty());
            let expected = commands[0].clone();
            for seen in commands {
                prop_assert_eq!(seen, expected.clone());
            }
        }

        #[test]
        fn property_retry_bound_and_exhaustion(max_retries in 0u32..8) {
            let rt = Runtime::new().unwrap();
            let (message, load_calls, commit_calls, run_key) = rt.block_on(async move {
                let run_key = RunKey::new();
                let state = sample_state(run_key);
                let repo = MockRepo::new(
                    LoadedRun::Existing(state.clone()),
                    std::iter::repeat_n(CommitBehavior::Conflict, max_retries as usize + 1)
                        .collect(),
                );
                let kernel = MockKernel::new(sample_dispatch_ops(state.namespace_id));
                let shard_owner = test_shard_owner();

                let error = handle_message(&kernel, &repo, &shard_owner, run_key, sample_command("bound"), &LaneConfig::default(), max_retries)
                    .await
                    .expect_err("retry exhaustion should surface as an error");
                let (load_calls, commit_calls, _) = repo.snapshot().await;
                (error.to_string(), load_calls, commit_calls, run_key)
            });
            prop_assert!(message.contains("retry exhausted"));
            prop_assert!(!message.contains(&run_key.0.to_string()));
            prop_assert!(!message.contains("conflict"));
            prop_assert_eq!(load_calls, max_retries as usize + 1);
            prop_assert_eq!(commit_calls, max_retries as usize + 1);
        }

        #[test]
        fn property_duplicate_passthrough_without_retry(seed in 0u8..4) {
            let rt = Runtime::new().unwrap();
            let (result, ops, load_calls, commit_calls) = rt.block_on(async move {
                let run_key = RunKey::new();
                let state = sample_state(run_key);
                let repo = MockRepo::new(
                    LoadedRun::Existing(state.clone()),
                    vec![CommitBehavior::Duplicate],
                );
                let kernel = MockKernel::new(sample_dispatch_ops(state.namespace_id));
                let shard_owner = test_shard_owner();

                let (result, ops, _) = handle_message(
                    &kernel,
                    &repo,
                    &shard_owner,
                    run_key,
                    sample_command(&format!("dup-{seed}")),
                    &LaneConfig::default(),
                    5,
                )
                .await
                .unwrap();

                let (load_calls, commit_calls, _) = repo.snapshot().await;
                (result, ops, load_calls, commit_calls)
            });
            let _ = seed;
            prop_assert_eq!(result, CommitResult::Duplicate);
            prop_assert!(ops.is_empty());
            prop_assert_eq!(load_calls, 1);
            prop_assert_eq!(commit_calls, 1);
        }
    }

    #[tokio::test]
    async fn run_activation_coalesces_same_run_and_uses_fresh_state() {
        let run_key = RunKey::new();
        let state = sample_state(run_key);
        let repo = MockRepo::new(
            LoadedRun::Existing(state.clone()),
            vec![CommitBehavior::Applied, CommitBehavior::Applied],
        );
        let kernel = MockKernel::new(sample_dispatch_ops(state.namespace_id));
        let publisher = MockPublisher::new();
        let (first, first_reply) = lane_message(run_key, "first");
        let foreign_key = RunKey::new();
        let (_foreign, _foreign_reply) = lane_message(foreign_key, "foreign");
        let (second, second_reply) = lane_message(run_key, "second");
        let (tx, mut rx) = mpsc::channel(8);
        let activity_tracking = crate::activity_timeout::ActivityTrackingState::default();
        let tracking = crate::timeout::WorkflowTimeoutTrackingState::default();
        let wft_tracking = crate::wft_timeout::WftTimeoutTrackingState::default();
        let nexus_tracking = crate::nexus::NexusTimeoutTrackingState::default();
        let update_registry = crate::UpdateRegistry::new();
        let shard_owner = test_shard_owner();
        tx.send(second).await.unwrap();
        tx.send(_foreign).await.unwrap();

        let next_queued = run_activation(
            &kernel,
            &repo,
            &publisher,
            &shard_owner,
            &activity_tracking,
            &tracking,
            &wft_tracking,
            &nexus_tracking,
            &update_registry,
            &mut rx,
            first,
            &LaneConfig {
                max_occ_retries: 5,
                max_drain_per_activation: 4,
                ..LaneConfig::default()
            },
        )
        .await;

        assert!(matches!(
            first_reply.await.unwrap().unwrap(),
            CommitResult::Applied { .. }
        ));
        assert!(matches!(
            second_reply.await.unwrap().unwrap(),
            CommitResult::Applied { .. }
        ));
        assert_eq!(
            next_queued.map(|message| message.run_key),
            Some(foreign_key)
        );

        let (commands, loaded_runs) = kernel.snapshot();
        assert_eq!(commands.len(), 2);
        assert_eq!(loaded_runs.len(), 2);
        assert_eq!(
            loaded_runs,
            vec![
                LoadedRun::Existing(state.clone()),
                LoadedRun::Existing({
                    let mut next = state.clone();
                    next.transition_seq = state.transition_seq.next();
                    next.last_event_id = 1;
                    next
                }),
            ]
        );
        assert_eq!(publisher.snapshot().await.publishes.len(), 2);
    }

    fn spawn_test_lane(kernel: MockKernel, repo: MockRepo) -> LaneHandle {
        spawn_lane(
            kernel,
            repo,
            MockPublisher::new(),
            test_shard_owner(),
            crate::activity_timeout::ActivityTrackingState::default(),
            crate::timeout::WorkflowTimeoutTrackingState::default(),
            crate::wft_timeout::WftTimeoutTrackingState::default(),
            crate::nexus::NexusTimeoutTrackingState::default(),
            crate::UpdateRegistry::new(),
            LaneConfig::default(),
        )
    }

    fn enqueue_signal(
        lane: &LaneHandle,
        run_key: RunKey,
        label: &str,
    ) -> oneshot::Receiver<Result<CommitResult>> {
        let (reply_tx, reply_rx) = oneshot::channel();
        lane.try_enqueue(LaneMessage::new(
            0,
            run_key,
            sample_command(label),
            reply_tx,
        ))
        .unwrap();
        reply_rx
    }

    fn applied_signals(kernel: &MockKernel) -> Vec<String> {
        kernel
            .snapshot()
            .0
            .into_iter()
            .map(|command| match command {
                Command::Signal(signal) => signal.signal_name,
                other => panic!("unexpected command {other:?}"),
            })
            .collect()
    }

    async fn first_poll_error(
        submit: impl std::future::Future<Output = Result<CommitResult>>,
    ) -> anyhow::Error {
        let mut submit = std::pin::pin!(submit);
        match poll_fn(|cx| Poll::Ready(submit.as_mut().poll(cx))).await {
            Poll::Ready(Err(error)) => error,
            Poll::Ready(Ok(result)) => panic!("expected a refusal, got {result:?}"),
            Poll::Pending => panic!("a refusal must not wait"),
        }
    }

    /// Two runs fill the lane's budget while a third run's command is in
    /// flight. The next submit is refused at once, and the lane, which never
    /// sends to its own input, drains every accepted command, each run's in
    /// arrival order.
    #[tokio::test]
    async fn a_full_lane_refuses_at_once_and_drains_in_arrival_order() {
        let (run_a, run_b, run_c) = (RunKey::new(), RunKey::new(), RunKey::new());
        let repo = MockRepo::new(LoadedRun::Existing(sample_state(run_a)), Vec::new());
        let (commit_held, release_commit) = repo.hold_next_commit().await;
        let kernel = MockKernel::new(SmallVec::new());
        let lane = spawn_test_lane(kernel.clone(), repo);

        let mut replies = vec![enqueue_signal(&lane, run_c, "c-0")];
        commit_held.await.unwrap();
        let mut arrivals: HashMap<char, Vec<String>> = HashMap::new();
        arrivals.entry('c').or_default().push("c-0".into());
        for index in 1..=LANE_BUDGET {
            let (run_key, prefix) = if index % 2 == 1 {
                (run_b, 'b')
            } else {
                (run_a, 'a')
            };
            let label = format!("{prefix}-{index}");
            replies.push(enqueue_signal(&lane, run_key, &label));
            arrivals.entry(prefix).or_default().push(label);
        }
        assert_eq!(lane.queued_depth(), LANE_BUDGET);

        let error = first_poll_error(lane.submit(run_c, sample_command("refused"))).await;
        assert!(error.is::<crate::LaneOverloaded>(), "{error:?}");

        release_commit.send(()).unwrap();
        tokio::time::timeout(StdDuration::from_secs(10), async {
            for reply in replies {
                assert!(matches!(
                    reply.await.unwrap().unwrap(),
                    CommitResult::Applied { .. }
                ));
            }
        })
        .await
        .expect("the lane stalled at its budget");

        let mut applied: HashMap<char, Vec<String>> = HashMap::new();
        for label in applied_signals(&kernel) {
            applied
                .entry(label.chars().next().unwrap())
                .or_default()
                .push(label);
        }
        assert_eq!(applied, arrivals);
        assert_eq!(lane.reserved_claims(), 0);
    }

    #[tokio::test]
    async fn a_submit_past_its_runs_share_is_refused_on_its_first_poll() {
        let (run_a, run_b) = (RunKey::new(), RunKey::new());
        let repo = MockRepo::new(LoadedRun::Existing(sample_state(run_a)), Vec::new());
        let (commit_held, release_commit) = repo.hold_next_commit().await;
        let kernel = MockKernel::new(SmallVec::new());
        let lane = spawn_test_lane(kernel.clone(), repo);

        let mut replies = vec![enqueue_signal(&lane, run_a, "in-flight")];
        commit_held.await.unwrap();
        for index in 0..LANE_BUDGET / 2 {
            replies.push(enqueue_signal(&lane, run_a, &index.to_string()));
        }

        let error = first_poll_error(lane.submit(run_a, sample_command("refused"))).await;
        assert!(error.is::<crate::WorkflowBusy>(), "{error:?}");
        // The lane itself still has room for other runs.
        drop(lane.reserve(run_b).expect("another run still has room"));

        release_commit.send(()).unwrap();
        for reply in replies {
            assert!(matches!(
                reply.await.unwrap().unwrap(),
                CommitResult::Applied { .. }
            ));
        }
        assert!(!applied_signals(&kernel).contains(&"refused".to_string()));
    }

    #[tokio::test]
    async fn run_activation_honors_drain_limit() {
        let run_key = RunKey::new();
        let state = sample_state(run_key);
        let repo = MockRepo::new(
            LoadedRun::Existing(state.clone()),
            vec![
                CommitBehavior::Applied,
                CommitBehavior::Applied,
                CommitBehavior::Applied,
            ],
        );
        let kernel = MockKernel::new(sample_dispatch_ops(state.namespace_id));
        let publisher = MockPublisher::new();
        let (first, first_reply) = lane_message(run_key, "first");
        let (second, second_reply) = lane_message(run_key, "second");
        let (third, _third_reply) = lane_message(run_key, "third");
        let (tx, mut rx) = mpsc::channel(8);
        let activity_tracking = crate::activity_timeout::ActivityTrackingState::default();
        let tracking = crate::timeout::WorkflowTimeoutTrackingState::default();
        let wft_tracking = crate::wft_timeout::WftTimeoutTrackingState::default();
        let nexus_tracking = crate::nexus::NexusTimeoutTrackingState::default();
        let update_registry = crate::UpdateRegistry::new();
        let shard_owner = test_shard_owner();
        tx.send(second).await.unwrap();
        tx.send(third).await.unwrap();

        let next_queued = run_activation(
            &kernel,
            &repo,
            &publisher,
            &shard_owner,
            &activity_tracking,
            &tracking,
            &wft_tracking,
            &nexus_tracking,
            &update_registry,
            &mut rx,
            first,
            &LaneConfig {
                max_occ_retries: 5,
                max_drain_per_activation: 2,
                ..LaneConfig::default()
            },
        )
        .await;

        // The third command stays queued for the run's next activation.
        assert_eq!(next_queued.map(|message| message.run_key), Some(run_key));
        assert!(matches!(
            first_reply.await.unwrap().unwrap(),
            CommitResult::Applied { .. }
        ));
        assert!(matches!(
            second_reply.await.unwrap().unwrap(),
            CommitResult::Applied { .. }
        ));
    }

    #[tokio::test]
    async fn run_activation_stops_drain_on_error() {
        let run_key = RunKey::new();
        let state = sample_state(run_key);
        let repo = MockRepo::new(
            LoadedRun::Existing(state.clone()),
            vec![
                CommitBehavior::Applied,
                CommitBehavior::Error,
                CommitBehavior::Applied,
            ],
        );
        let kernel = MockKernel::new(sample_dispatch_ops(state.namespace_id));
        let publisher = MockPublisher::new();
        let (first, first_reply) = lane_message(run_key, "first");
        let (second, second_reply) = lane_message(run_key, "second");
        let (third, _third_reply) = lane_message(run_key, "third");
        let (tx, mut rx) = mpsc::channel(8);
        let activity_tracking = crate::activity_timeout::ActivityTrackingState::default();
        let tracking = crate::timeout::WorkflowTimeoutTrackingState::default();
        let wft_tracking = crate::wft_timeout::WftTimeoutTrackingState::default();
        let nexus_tracking = crate::nexus::NexusTimeoutTrackingState::default();
        let update_registry = crate::UpdateRegistry::new();
        let shard_owner = test_shard_owner();
        tx.send(second).await.unwrap();
        tx.send(third).await.unwrap();

        let next_queued = run_activation(
            &kernel,
            &repo,
            &publisher,
            &shard_owner,
            &activity_tracking,
            &tracking,
            &wft_tracking,
            &nexus_tracking,
            &update_registry,
            &mut rx,
            first,
            &LaneConfig::default(),
        )
        .await;

        // The failure ends the activation; the third command stays queued.
        assert_eq!(next_queued.map(|message| message.run_key), Some(run_key));
        assert!(matches!(
            first_reply.await.unwrap().unwrap(),
            CommitResult::Applied { .. }
        ));
        assert!(second_reply.await.unwrap().is_err());
    }

    #[tokio::test]
    async fn run_activation_publishes_dispatch_ops_and_swallow_publisher_errors() {
        let run_key = RunKey::new();
        let state = sample_state(run_key);
        let dispatch_ops = sample_dispatch_ops(state.namespace_id);
        let repo = MockRepo::new(
            LoadedRun::Existing(state.clone()),
            vec![CommitBehavior::Applied],
        );
        let kernel = MockKernel::new(dispatch_ops.clone());
        let publisher = MockPublisher::new().with_failure().await;
        let (first, first_reply) = lane_message(run_key, "first");
        let (_tx, mut rx) = mpsc::channel(8);
        let activity_tracking = crate::activity_timeout::ActivityTrackingState::default();
        let tracking = crate::timeout::WorkflowTimeoutTrackingState::default();
        let wft_tracking = crate::wft_timeout::WftTimeoutTrackingState::default();
        let nexus_tracking = crate::nexus::NexusTimeoutTrackingState::default();
        let update_registry = crate::UpdateRegistry::new();
        let shard_owner = test_shard_owner();

        let next_queued = run_activation(
            &kernel,
            &repo,
            &publisher,
            &shard_owner,
            &activity_tracking,
            &tracking,
            &wft_tracking,
            &nexus_tracking,
            &update_registry,
            &mut rx,
            first,
            &LaneConfig::default(),
        )
        .await;

        assert!(next_queued.is_none());
        assert!(matches!(
            first_reply.await.unwrap().unwrap(),
            CommitResult::Applied { .. }
        ));
        assert_eq!(
            publisher.snapshot().await.publishes,
            vec![(run_key, dispatch_ops.into_vec())]
        );
    }

    #[test]
    fn nexus_operation_metrics_only_count_the_committed_attempt() {
        let executor = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        for start in [false, true] {
            for (results, expected) in [
                (vec![CommitBehavior::Error], 0),
                (vec![CommitBehavior::Duplicate], 0),
                (vec![CommitBehavior::Conflict, CommitBehavior::Applied], 1),
            ] {
                let recorder = metrics_util::debugging::DebuggingRecorder::new();
                metrics::with_local_recorder(&recorder, || {
                    executor.block_on(async {
                        let key = RunKey::new();
                        let mut state = sample_state(key);
                        state.transition_seq = DurableTransitionSeq::ZERO.next();
                        state.last_event_id = 3;
                        let now = OffsetDateTime::UNIX_EPOCH;
                        state.pending_nexus_operations.insert(
                            "op".into(),
                            tokeira_kernel::PendingNexusOperation {
                                delivery_stopped: false,
                                operation_id: "op".into(),
                                scheduled_event_id: 2,
                                endpoint: "billing".into(),
                                service: "service".into(),
                                operation: "charge".into(),
                                scheduled_at: now,
                                schedule_to_close_timeout: None,
                                schedule_to_start_timeout: None,
                                start_to_close_timeout: None,
                                started: false,
                                started_at: None,
                                attempt: 1,
                                last_attempt_complete_time: None,
                                last_attempt_failure: None,
                                next_attempt_at: None,
                                operation_token: String::new(),
                                input: Default::default(),
                                cancellation: None,
                            },
                        );
                        let repo = MockRepo::new(LoadedRun::Existing(state), results);
                        let (mut message, reply) = lane_message(key, "resolve");
                        message.command = Command::NexusOperationResolved(
                            tokeira_kernel::NexusOperationResolvedRequest {
                                operation_id: "op".into(),
                                scheduled_event_id: 2,
                                expected_attempt: None,
                                resolution: if start {
                                    tokeira_kernel::NexusResolution::Started {
                                        operation_token: "token".into(),
                                        links: vec![],
                                    }
                                } else {
                                    tokeira_kernel::NexusResolution::Completed {
                                        result: Default::default(),
                                        links: vec![],
                                    }
                                },
                                now: now + Duration::seconds(3),
                            },
                        );
                        let (_tx, mut rx) = mpsc::channel(1);
                        run_activation(
                            &tokeira_kernel::BasicKernel,
                            &repo,
                            &MockPublisher::new(),
                            &test_shard_owner(),
                            &Default::default(),
                            &Default::default(),
                            &Default::default(),
                            &Default::default(),
                            &crate::UpdateRegistry::new(),
                            &mut rx,
                            message,
                            &LaneConfig::default(),
                        )
                        .await;
                        let result = reply.await.unwrap();
                        assert_eq!(
                            matches!(result, Ok(CommitResult::Applied { .. })),
                            expected == 1,
                            "{result:?}"
                        );
                    })
                });
                let samples = recorder.snapshotter().snapshot().into_vec();
                let mut found = 0;
                for (key, _, _, value) in samples {
                    match key.key().name() {
                        runtime_metrics::NEXUS_OPERATION_SUCCESS_TOTAL => {
                            assert_eq!(value, metrics_util::debugging::DebugValue::Counter(1));
                            found += 1;
                        }
                        runtime_metrics::NEXUS_OPERATION_SCHEDULE_TO_CLOSE_LATENCY_SECONDS
                        | runtime_metrics::NEXUS_OPERATION_SCHEDULE_TO_START_LATENCY_SECONDS => {
                            assert!(
                                matches!(value, metrics_util::debugging::DebugValue::Histogram(v) if v.len() == 1 && v[0].into_inner() == 3.0)
                            );
                            found += 1;
                        }
                        runtime_metrics::NEXUS_OPERATION_START_TO_CLOSE_LATENCY_SECONDS => {
                            panic!("unexpected async close")
                        }
                        _ => {}
                    }
                }
                assert_eq!(found, if start { expected } else { expected * 3 });
            }
        }
    }

    #[tokio::test]
    async fn run_activation_does_not_publish_when_commit_fails() {
        let run_key = RunKey::new();
        let state = sample_state(run_key);
        let repo = MockRepo::new(
            LoadedRun::Existing(state.clone()),
            vec![CommitBehavior::Conflict],
        );
        let kernel = MockKernel::new(sample_dispatch_ops(state.namespace_id));
        let publisher = MockPublisher::new();
        let (first, first_reply) = lane_message(run_key, "first");
        let (_tx, mut rx) = mpsc::channel(8);
        let activity_tracking = crate::activity_timeout::ActivityTrackingState::default();
        let tracking = crate::timeout::WorkflowTimeoutTrackingState::default();
        let wft_tracking = crate::wft_timeout::WftTimeoutTrackingState::default();
        let nexus_tracking = crate::nexus::NexusTimeoutTrackingState::default();
        let update_registry = crate::UpdateRegistry::new();
        let shard_owner = test_shard_owner();

        let _ = run_activation(
            &kernel,
            &repo,
            &publisher,
            &shard_owner,
            &activity_tracking,
            &tracking,
            &wft_tracking,
            &nexus_tracking,
            &update_registry,
            &mut rx,
            first,
            &LaneConfig {
                max_occ_retries: 0,
                max_drain_per_activation: 16,
                ..LaneConfig::default()
            },
        )
        .await;

        assert!(first_reply.await.unwrap().is_err());
        let snapshot = publisher.snapshot().await;
        assert!(snapshot.publishes.is_empty());
        assert!(snapshot.submits.is_empty());
    }

    #[tokio::test]
    async fn run_activation_leaves_child_close_delivery_to_committed_intents() {
        let child_run_key = RunKey::new();
        let parent_run_key = RunKey::new();
        let mut state = sample_state(child_run_key);
        state.workflow_id = WorkflowId("child-workflow".to_string());
        state.status = ExecutionStatus::Completed;
        state.parent_run_key = Some(parent_run_key);
        state.parent_workflow_id = Some(WorkflowId("parent-workflow".to_string()));
        state.close_result = Some(Payloads::default());
        state.closed_at = Some(OffsetDateTime::now_utc());

        let repo = MockRepo::new(
            LoadedRun::Existing(state.clone()),
            vec![CommitBehavior::Applied],
        );
        let kernel = MockKernel::new(SmallVec::new());
        let publisher = MockPublisher::new();
        let (first, first_reply) = lane_message(child_run_key, "first");
        let (_tx, mut rx) = mpsc::channel(8);
        let activity_tracking = crate::activity_timeout::ActivityTrackingState::default();
        let tracking = crate::timeout::WorkflowTimeoutTrackingState::default();
        let wft_tracking = crate::wft_timeout::WftTimeoutTrackingState::default();
        let nexus_tracking = crate::nexus::NexusTimeoutTrackingState::default();
        let update_registry = crate::UpdateRegistry::new();
        let shard_owner = test_shard_owner();

        let next_queued = run_activation(
            &kernel,
            &repo,
            &publisher,
            &shard_owner,
            &activity_tracking,
            &tracking,
            &wft_tracking,
            &nexus_tracking,
            &update_registry,
            &mut rx,
            first,
            &LaneConfig::default(),
        )
        .await;

        assert!(next_queued.is_none());
        assert!(matches!(
            first_reply.await.unwrap().unwrap(),
            CommitResult::Applied { .. }
        ));

        let snapshot = publisher.snapshot().await;
        assert!(snapshot.publishes.is_empty());
        assert!(snapshot.submits.is_empty());
    }

    #[tokio::test]
    async fn run_activation_does_not_deliver_child_resolution_for_non_child_run() {
        let run_key = RunKey::new();
        let mut state = sample_state(run_key);
        state.status = ExecutionStatus::Completed;
        state.closed_at = Some(OffsetDateTime::now_utc());

        let repo = MockRepo::new(
            LoadedRun::Existing(state.clone()),
            vec![CommitBehavior::Applied],
        );
        let kernel = MockKernel::new(SmallVec::new());
        let publisher = MockPublisher::new();
        let (first, first_reply) = lane_message(run_key, "first");
        let (_tx, mut rx) = mpsc::channel(8);
        let activity_tracking = crate::activity_timeout::ActivityTrackingState::default();
        let tracking = crate::timeout::WorkflowTimeoutTrackingState::default();
        let wft_tracking = crate::wft_timeout::WftTimeoutTrackingState::default();
        let nexus_tracking = crate::nexus::NexusTimeoutTrackingState::default();
        let update_registry = crate::UpdateRegistry::new();
        let shard_owner = test_shard_owner();

        let next_queued = run_activation(
            &kernel,
            &repo,
            &publisher,
            &shard_owner,
            &activity_tracking,
            &tracking,
            &wft_tracking,
            &nexus_tracking,
            &update_registry,
            &mut rx,
            first,
            &LaneConfig::default(),
        )
        .await;

        assert!(next_queued.is_none());
        assert!(matches!(
            first_reply.await.unwrap().unwrap(),
            CommitResult::Applied { .. }
        ));

        let snapshot = publisher.snapshot().await;
        assert!(snapshot.submits.is_empty());
    }

    #[tokio::test]
    async fn size_fallback_persists_continue_as_new_successor_with_chain_fields() {
        let run_key = RunKey::new();
        let mut state = sample_state(run_key);
        let chain_start = OffsetDateTime::now_utc() - Duration::hours(2);
        let first_run_id = RunId::new();
        state.run_id = RunId::new();
        state.first_execution_run_id = Some(first_run_id);
        state.first_run_started_at = Some(chain_start);
        state.workflow_execution_timeout = Some(Duration::minutes(30));
        state.retry_policy = Some(tokeira_types::RetryPolicy {
            initial_interval: Duration::seconds(1),
            backoff_coefficient: 2.0,
            maximum_interval: Some(Duration::seconds(30)),
            maximum_attempts: 3,
            non_retryable_error_types: vec![],
        });
        let callback = CompletionCallback {
            spec: CallbackSpec::Nexus {
                url: "https://callback.example/run".to_string(),
                header: BTreeMap::new(),
            },
            links: Vec::new(),
            trigger: CallbackTrigger::WorkflowClosed,
            registration_time: Some(OffsetDateTime::now_utc()),
            state: CallbackState::Standby,
            attempt: 0,
            last_attempt_failure: None,
            last_attempt_complete_time: None,
            next_attempt_at: None,
        };
        state.completion_callbacks = vec![callback.clone()];
        let successor_retry_policy = Some(tokeira_types::RetryPolicy {
            initial_interval: Duration::seconds(5),
            backoff_coefficient: 1.5,
            maximum_interval: Some(Duration::seconds(60)),
            maximum_attempts: 9,
            non_retryable_error_types: vec!["fatal".to_string()],
        });
        let inherited_versioning_info = WorkflowVersioningInfo {
            behavior: VersioningBehavior::AutoUpgrade,
            deployment_version: Some(WorkerDeploymentVersionRef {
                deployment_name: "deployment".into(),
                build_id: "source".into(),
            }),
            revision_number: 41,
            continue_as_new_initial_versioning_behavior:
                ContinueAsNewVersioningBehavior::UseRampingVersion,
            declined_target_version_upgrade: Some(VersionTarget::Unversioned),
            ..WorkflowVersioningInfo::default()
        };

        let successor_run_key = RunKey::new();
        let mut successor_state = sample_state(successor_run_key);
        successor_state.run_key = successor_run_key;
        successor_state.started_at = OffsetDateTime::now_utc();
        successor_state.first_run_started_at = Some(chain_start);
        successor_state.first_execution_run_id = Some(first_run_id);
        successor_state.workflow_execution_timeout = Some(Duration::minutes(30));
        successor_state.workflow_run_timeout = Some(Duration::minutes(5));

        let repo = MockRepo::new(
            LoadedRun::Existing(state.clone()),
            vec![CommitBehavior::Applied],
        );
        let mut kernel = ContinueAsNewKernel::continued_as_new();
        kernel.retry_policy = successor_retry_policy.clone();
        kernel.initial_versioning_behavior = ContinueAsNewVersioningBehavior::UseRampingVersion;
        kernel.successor_versioning_info = Some(inherited_versioning_info.clone());
        let publisher = MockPublisher::new()
            .with_submit_result(CommitResult::Applied {
                new_state: successor_state.clone(),
            })
            .await;
        let (mut first, first_reply) = lane_message(run_key, "continue");
        first.successor_plan = Some(SuccessorPlan::ContinueAsNew {
            links: Vec::new(),
            recorded_expiration: None,
            zero_execution_timeout: false,
        });
        let (_tx, mut rx) = mpsc::channel(8);
        let activity_tracking = crate::activity_timeout::ActivityTrackingState::default();
        let tracking = crate::timeout::WorkflowTimeoutTrackingState::default();
        let wft_tracking = crate::wft_timeout::WftTimeoutTrackingState::default();
        let nexus_tracking = crate::nexus::NexusTimeoutTrackingState::default();
        let update_registry = crate::UpdateRegistry::new();
        let shard_owner = test_shard_owner();

        let next_queued = run_activation(
            &kernel,
            &repo,
            &publisher,
            &shard_owner,
            &activity_tracking,
            &tracking,
            &wft_tracking,
            &nexus_tracking,
            &update_registry,
            &mut rx,
            first,
            &LaneConfig::default(),
        )
        .await;

        assert!(next_queued.is_none());
        assert!(matches!(
            first_reply.await.unwrap().unwrap(),
            CommitResult::Applied { .. }
        ));

        assert!(publisher.snapshot().await.submits.is_empty());
        let recorded = repo.state.lock().await;
        assert_eq!(recorded.fallbacks.len(), 1);
        let request = &recorded.fallbacks[0];
        {
            assert_eq!(request.workflow_id, state.workflow_id);
            assert_eq!(request.namespace_id, state.namespace_id);
            assert_eq!(request.continued_execution_run_id, Some(state.run_id));
            assert_eq!(request.first_execution_run_id, Some(first_run_id));
            assert_eq!(request.first_run_started_at, Some(chain_start));
            assert_eq!(request.retry_policy, successor_retry_policy);
            assert_eq!(request.attempt, 1);
            assert_eq!(
                request.workflow_execution_timeout,
                Some(Duration::minutes(30))
            );
            assert_eq!(request.workflow_run_timeout, Some(Duration::minutes(5)));
            assert_eq!(request.completion_callbacks, vec![callback]);
            assert_eq!(
                request.inherited_versioning_info,
                Some(inherited_versioning_info)
            );
            assert_eq!(request.versioning_override, None);
            assert!(
                request
                    .completion_callbacks
                    .iter()
                    .all(|callback| callback.state == CallbackState::Standby)
            );
        }

        assert!(tracking.snapshot().is_empty());
    }

    proptest! {
        #[test]
        fn property_size_fallback_detects_continue_as_new(
            is_continued_as_new in any::<bool>(),
        ) {
            let rt = Runtime::new().unwrap();
            rt.block_on(async move {
                let run_key = RunKey::new();
                let state = sample_state(run_key);
                let repo = MockRepo::new(
                    LoadedRun::Existing(state.clone()),
                    vec![CommitBehavior::Applied],
                );
                let mut kernel = ContinueAsNewKernel::continued_as_new();
                kernel.status = if is_continued_as_new {
                    ExecutionStatus::ContinuedAsNew
                } else {
                    ExecutionStatus::Completed
                };
                kernel.include_continue_event = is_continued_as_new;
                let publisher = MockPublisher::new();
                let (mut first, first_reply) = lane_message(run_key, "continue");
                first.successor_plan = Some(SuccessorPlan::ContinueAsNew {
                    links: Vec::new(),
                    recorded_expiration: None,
                    zero_execution_timeout: false,
                });
                let (_tx, mut rx) = mpsc::channel(8);
                let activity_tracking =
                    crate::activity_timeout::ActivityTrackingState::default();
                let tracking = crate::timeout::WorkflowTimeoutTrackingState::default();
                let wft_tracking = crate::wft_timeout::WftTimeoutTrackingState::default();
                let nexus_tracking = crate::nexus::NexusTimeoutTrackingState::default();
                let update_registry = crate::UpdateRegistry::new();
                let shard_owner = test_shard_owner();

                let _ = run_activation(
                    &kernel,
                    &repo,
                    &publisher,
                    &shard_owner,
                    &activity_tracking,
                    &tracking,
                    &wft_tracking,
                    &nexus_tracking,
                    &update_registry,
                    &mut rx,
                    first,
                    &LaneConfig::default(),
                ).await;

                let _ = first_reply.await.unwrap().unwrap();
                prop_assert!(publisher.snapshot().await.submits.is_empty());
                prop_assert_eq!(repo.state.lock().await.fallbacks.len(), usize::from(is_continued_as_new));
                Ok::<(), proptest::test_runner::TestCaseError>(())
            })?;
        }
    }

    #[tokio::test]
    async fn size_fallback_remains_durable_when_publisher_fails() {
        let run_key = RunKey::new();
        let state = sample_state(run_key);
        let repo = MockRepo::new(
            LoadedRun::Existing(state.clone()),
            vec![CommitBehavior::Applied],
        );
        let kernel = ContinueAsNewKernel::continued_as_new();
        let publisher = MockPublisher::new().with_failure().await;
        let (mut first, first_reply) = lane_message(run_key, "continue");
        first.successor_plan = Some(SuccessorPlan::ContinueAsNew {
            links: Vec::new(),
            recorded_expiration: None,
            zero_execution_timeout: false,
        });
        let (_tx, mut rx) = mpsc::channel(8);
        let activity_tracking = crate::activity_timeout::ActivityTrackingState::default();
        let tracking = crate::timeout::WorkflowTimeoutTrackingState::default();
        let wft_tracking = crate::wft_timeout::WftTimeoutTrackingState::default();
        let nexus_tracking = crate::nexus::NexusTimeoutTrackingState::default();
        let update_registry = crate::UpdateRegistry::new();
        let shard_owner = test_shard_owner();

        let _ = run_activation(
            &kernel,
            &repo,
            &publisher,
            &shard_owner,
            &activity_tracking,
            &tracking,
            &wft_tracking,
            &nexus_tracking,
            &update_registry,
            &mut rx,
            first,
            &LaneConfig::default(),
        )
        .await;

        assert!(matches!(
            first_reply.await.unwrap().unwrap(),
            CommitResult::Applied { .. }
        ));
        assert!(publisher.snapshot().await.submits.is_empty());
        assert_eq!(repo.state.lock().await.fallbacks.len(), 1);
        assert!(tracking.snapshot().is_empty());
    }

    #[tokio::test]
    async fn size_fallback_commit_failure_leaves_close_unpublished() {
        let run_key = RunKey::new();
        let state = sample_state(run_key);
        let repo = MockRepo::new(
            LoadedRun::Existing(state.clone()),
            vec![CommitBehavior::Error],
        );
        let kernel = ContinueAsNewKernel::continued_as_new();
        let publisher = MockPublisher::new()
            .with_submit_result(CommitResult::Duplicate)
            .await;
        let (mut first, first_reply) = lane_message(run_key, "continue");
        first.successor_plan = Some(SuccessorPlan::ContinueAsNew {
            links: Vec::new(),
            recorded_expiration: None,
            zero_execution_timeout: false,
        });
        let (_tx, mut rx) = mpsc::channel(8);
        let activity_tracking = crate::activity_timeout::ActivityTrackingState::default();
        let tracking = crate::timeout::WorkflowTimeoutTrackingState::default();
        let wft_tracking = crate::wft_timeout::WftTimeoutTrackingState::default();
        let nexus_tracking = crate::nexus::NexusTimeoutTrackingState::default();
        let update_registry = crate::UpdateRegistry::new();
        let shard_owner = test_shard_owner();

        let _ = run_activation(
            &kernel,
            &repo,
            &publisher,
            &shard_owner,
            &activity_tracking,
            &tracking,
            &wft_tracking,
            &nexus_tracking,
            &update_registry,
            &mut rx,
            first,
            &LaneConfig::default(),
        )
        .await;

        assert!(first_reply.await.unwrap().is_err());
        assert!(publisher.snapshot().await.submits.is_empty());
        assert!(repo.state.lock().await.fallbacks.is_empty());
        assert_eq!(repo.snapshot().await.2, LoadedRun::Existing(state));
        assert!(tracking.snapshot().is_empty());
    }

    #[tokio::test]
    async fn handle_message_returns_kernel_reject_without_retry() {
        let run_key = RunKey::new();
        let state = sample_state(run_key);
        let repo = MockRepo::new(
            LoadedRun::Existing(state.clone()),
            vec![CommitBehavior::Applied],
        );
        let kernel = MockKernel::new(sample_dispatch_ops(state.namespace_id)).with_reject();
        let shard_owner = test_shard_owner();

        let error = handle_message(
            &kernel,
            &repo,
            &shard_owner,
            run_key,
            sample_command("reject"),
            &LaneConfig::default(),
            5,
        )
        .await
        .expect_err("reject should surface as error");
        assert!(error.to_string().contains("kernel rejected command"));

        let (load_calls, commit_calls, _) = repo.snapshot().await;
        assert_eq!(load_calls, 1);
        assert_eq!(commit_calls, 0);
    }

    #[tokio::test]
    // The process-global tracing dispatcher fixture is intentionally serialized
    // across the awaited operation so another test cannot replace it mid-span.
    #[allow(clippy::await_holding_lock)]
    async fn handle_message_uses_kernel_transition_span_name() {
        let _tracing = tracing_dispatch_guard();
        let run_key = RunKey::new();
        let state = sample_state(run_key);
        let repo = MockRepo::new(LoadedRun::Existing(state), vec![CommitBehavior::Applied]);
        let observed = Arc::new(Mutex::new(Vec::new()));
        let kernel = CapturingKernel {
            observed: observed.clone(),
        };
        let shard_owner = test_shard_owner();
        let subscriber = tracing_subscriber::registry()
            .with(tracing_subscriber::fmt::layer().with_test_writer());
        let dispatch = tracing::Dispatch::new(subscriber);
        let _guard = tracing::dispatcher::set_default(&dispatch);

        let _ = handle_message(
            &kernel,
            &repo,
            &shard_owner,
            run_key,
            sample_command("span"),
            &LaneConfig::default(),
            0,
        )
        .await
        .unwrap();

        let observed = observed.lock().expect("observed lock poisoned");
        assert!(observed.iter().any(|name| name == "kernel.transition"));
    }

    /// Applies a start as a new run with the real kernel, whatever the mock
    /// repository loaded, and any other command as [`MockKernel`] does: the
    /// mock repository holds one run.
    #[derive(Clone)]
    struct StartingKernel(MockKernel);

    impl Kernel for StartingKernel {
        fn apply(&self, loaded: LoadedRun, command: Command) -> Result<Transition, Reject> {
            match command {
                Command::Start(_) => tokeira_kernel::BasicKernel.apply(LoadedRun::Absent, command),
                other => self.0.apply(loaded, other),
            }
        }
    }

    fn start_queue(request: &StartRequest) -> QueueKey {
        QueueKey {
            namespace_id: request.namespace_id,
            task_queue: request.task_queue.clone(),
            task_kind: TaskKind::Workflow,
            deployment: None,
            build_id: None,
        }
    }

    /// A start asking its lane for a parked poll, as `submit_reserving_poller`
    /// sends it.
    fn reserving_start_message(
        request: &StartRequest,
    ) -> (LaneMessage, oneshot::Receiver<Result<CommitResult>>) {
        let (reply_tx, reply_rx) = oneshot::channel();
        let mut message = LaneMessage::new(
            0,
            request.run_key,
            Command::Start(request.clone()),
            reply_tx,
        );
        message.reserve_poller = true;
        (message, reply_rx)
    }

    /// A poll parked at `queue`, returned once the broker lists its waiter.
    async fn parked_workflow_poll(
        broker: &crate::broker::InMemoryBroker,
        queue: &QueueKey,
        worker: &WorkerIdentity,
    ) -> tokio::task::JoinHandle<Result<Option<crate::broker::WorkflowPollResult>>> {
        let poll = {
            let broker = broker.clone();
            let queue = queue.clone();
            let worker = worker.clone();
            tokio::spawn(async move {
                broker
                    .poll_workflow_activation(&queue, None, &worker, StdDuration::from_secs(30))
                    .await
            })
        };
        while !broker.queues_with_waiters().await.contains(queue) {
            tokio::task::yield_now().await;
        }
        poll
    }

    fn other_workflow_task(queue: &QueueKey) -> DispatchableWorkflowTask {
        DispatchableWorkflowTask {
            run_key: RunKey::new(),
            queue: queue.clone(),
            logical_seq: LogicalTaskSeq::ONE,
            sticky_preferred: None,
            normal_queue: None,
            sticky_deadline: None,
            priority: None,
            order: None,
        }
    }

    fn publishes_workflow_task(publishes: &[(RunKey, Vec<DispatchOp>)]) -> bool {
        publishes.iter().any(|(_, ops)| {
            ops.iter()
                .any(|op| matches!(op, DispatchOp::EnqueueWorkflowTask { .. }))
        })
    }

    /// One activation of a start's lane, with the real kernel.
    async fn run_start_activation(
        publisher: &MockPublisher,
        repo: &MockRepo,
        shard_owner: &Arc<RwLock<ShardOwner>>,
        message: LaneMessage,
    ) {
        let (_tx, mut rx) = mpsc::channel(8);
        let next_queued = run_activation(
            &tokeira_kernel::BasicKernel,
            repo,
            publisher,
            shard_owner,
            &crate::activity_timeout::ActivityTrackingState::default(),
            &crate::timeout::WorkflowTimeoutTrackingState::default(),
            &crate::wft_timeout::WftTimeoutTrackingState::default(),
            &crate::nexus::NexusTimeoutTrackingState::default(),
            &crate::UpdateRegistry::new(),
            &mut rx,
            message,
            &LaneConfig {
                max_occ_retries: 0,
                ..LaneConfig::default()
            },
        )
        .await;
        assert!(next_queued.is_none());
    }

    // Feature: reserved-poll-handoff, Property 3. A start's lane reserves a
    // parked poll as it takes the start, and hands it the start's first task.
    #[tokio::test]
    async fn a_start_lane_reserves_a_parked_poll_and_hands_it_the_first_workflow_task() {
        let broker = crate::broker::InMemoryBroker::default();
        let request = crate::runtime::tests::sample_start_request(None, None);
        let queue = start_queue(&request);
        let worker = WorkerIdentity("parked-poller".to_string());
        let poll = parked_workflow_poll(&broker, &queue, &worker).await;
        let publisher = MockPublisher::new().with_broker(broker.clone());
        let (message, reply) = reserving_start_message(&request);

        let repo = MockRepo::new(LoadedRun::Absent, vec![CommitBehavior::Applied]);
        run_start_activation(&publisher, &repo, &test_shard_owner(), message).await;

        let Ok(CommitResult::Applied { new_state }) = reply.await.unwrap() else {
            panic!("the start should commit");
        };
        let started_event_id = new_state
            .pending_workflow_task
            .as_ref()
            .and_then(|task| task.started_event_id)
            .expect("the start's commit starts its first workflow task");
        match poll.await.unwrap().unwrap() {
            Some(crate::broker::WorkflowPollResult::Started(task)) => {
                assert_eq!(task.run_key, request.run_key);
                assert_eq!(task.worker_identity, worker);
                assert_eq!(task.token.started_event_id, started_event_id);
            }
            other => panic!("expected the start's first workflow task, got {other:?}"),
        }
        // The task went to the poll, not to the queue.
        assert!(!publishes_workflow_task(
            &publisher.snapshot().await.publishes
        ));
    }

    #[tokio::test]
    async fn one_time_start_reserves_only_the_target_poll() {
        let broker = crate::broker::InMemoryBroker::default();
        let mut request = crate::runtime::tests::sample_start_request(None, None);
        request.versioning_override = Some(tokeira_kernel::VersioningOverride::OneTime {
            target: tokeira_kernel::WorkerDeploymentVersionRef {
                deployment_name: "d".into(),
                build_id: "b1".into(),
            },
        });
        let queue = QueueKey {
            deployment: Some(tokeira_types::DeploymentId("d".into())),
            build_id: Some(tokeira_types::BuildId("b1".into())),
            ..start_queue(&request)
        };
        let poll = parked_workflow_poll(&broker, &queue, &WorkerIdentity("worker".into())).await;
        let publisher = MockPublisher::new().with_broker(broker);
        let (message, reply) = reserving_start_message(&request);
        let repo = MockRepo::new(LoadedRun::Absent, vec![CommitBehavior::Applied]);
        run_start_activation(&publisher, &repo, &test_shard_owner(), message).await;
        let Ok(CommitResult::Applied { new_state }) = reply.await.unwrap() else {
            panic!("start")
        };
        assert!(
            new_state
                .pending_workflow_task
                .unwrap()
                .started_event_id
                .is_some()
        );
        assert_eq!((new_state.deployment, new_state.build_id), (None, None));
        let Some(crate::broker::WorkflowPollResult::Started(task)) = poll.await.unwrap().unwrap()
        else {
            panic!("missing task")
        };
        assert_eq!(task.origin.build_id.0, "b1");
    }

    // Feature: reserved-poll-handoff, Property 3. The lane hands the task over
    // whether or not the start's caller still waits.
    #[tokio::test]
    async fn a_start_lane_hands_over_the_first_workflow_task_after_the_caller_has_gone() {
        let broker = crate::broker::InMemoryBroker::default();
        let request = crate::runtime::tests::sample_start_request(None, None);
        let queue = start_queue(&request);
        let worker = WorkerIdentity("parked-poller".to_string());
        let poll = parked_workflow_poll(&broker, &queue, &worker).await;
        let publisher = MockPublisher::new().with_broker(broker.clone());
        let (message, reply) = reserving_start_message(&request);
        // The start's caller gives up before its lane takes the start.
        drop(reply);

        let repo = MockRepo::new(LoadedRun::Absent, vec![CommitBehavior::Applied]);
        run_start_activation(&publisher, &repo, &test_shard_owner(), message).await;

        match poll.await.unwrap().unwrap() {
            Some(crate::broker::WorkflowPollResult::Started(task)) => {
                assert_eq!(task.run_key, request.run_key);
                assert_eq!(task.worker_identity, worker);
            }
            other => panic!("expected the start's first workflow task, got {other:?}"),
        }
    }

    // Feature: reserved-poll-handoff, Property 3. A start that doesn't commit
    // returns its poll, which carries on.
    #[tokio::test]
    async fn a_start_that_does_not_commit_returns_its_poll() {
        let broker = crate::broker::InMemoryBroker::default();
        let request = crate::runtime::tests::sample_start_request(None, None);
        let queue = start_queue(&request);
        let worker = WorkerIdentity("parked-poller".to_string());
        let poll = parked_workflow_poll(&broker, &queue, &worker).await;
        let publisher = MockPublisher::new().with_broker(broker.clone());
        let (message, reply) = reserving_start_message(&request);

        let repo = MockRepo::new(LoadedRun::Absent, vec![CommitBehavior::Error]);
        run_start_activation(&publisher, &repo, &test_shard_owner(), message).await;

        assert!(reply.await.unwrap().is_err());
        // The poll is parked again, and takes the queue's next task.
        assert!(broker.queues_with_waiters().await.contains(&queue));
        let next = other_workflow_task(&queue);
        broker.publish_workflow_task(next.clone(), None).await;
        match poll.await.unwrap().unwrap() {
            Some(crate::broker::WorkflowPollResult::Queued(task, _)) => assert_eq!(task, next),
            other => panic!("expected the queue's next task, got {other:?}"),
        }
    }

    // Feature: reserved-poll-handoff, Property 3. With no poll parked, the start
    // commits its first task unstarted and publishes it.
    #[tokio::test]
    async fn a_start_lane_without_a_parked_poll_commits_a_plain_start() {
        let broker = crate::broker::InMemoryBroker::default();
        let request = crate::runtime::tests::sample_start_request(None, None);
        let publisher = MockPublisher::new().with_broker(broker.clone());
        let (message, reply) = reserving_start_message(&request);

        let repo = MockRepo::new(LoadedRun::Absent, vec![CommitBehavior::Applied]);
        run_start_activation(&publisher, &repo, &test_shard_owner(), message).await;

        let Ok(CommitResult::Applied { new_state }) = reply.await.unwrap() else {
            panic!("the start should commit");
        };
        let pending = new_state
            .pending_workflow_task
            .expect("the start schedules its first workflow task");
        assert_eq!(pending.started_event_id, None);
        // The task is published to its queue, for the next poll.
        assert!(publishes_workflow_task(
            &publisher.snapshot().await.publishes
        ));
    }

    // Feature: reserved-poll-handoff, Property 3. A start reserves nothing while
    // it waits in its lane's queue, so a parked poll stays free for other work.
    #[tokio::test]
    async fn a_parked_poll_stays_free_while_its_start_waits_in_the_lane_queue() {
        let broker = crate::broker::InMemoryBroker::default();
        let busy_run = RunKey::new();
        let repo = MockRepo::new(LoadedRun::Existing(sample_state(busy_run)), Vec::new());
        let (commit_held, release_commit) = repo.hold_next_commit().await;
        let publisher = MockPublisher::new().with_broker(broker.clone());
        let lane = spawn_lane(
            StartingKernel(MockKernel::new(SmallVec::new())),
            repo,
            publisher.clone(),
            test_shard_owner(),
            crate::activity_timeout::ActivityTrackingState::default(),
            crate::timeout::WorkflowTimeoutTrackingState::default(),
            crate::wft_timeout::WftTimeoutTrackingState::default(),
            crate::nexus::NexusTimeoutTrackingState::default(),
            crate::UpdateRegistry::new(),
            LaneConfig::default(),
        );
        // The lane is busy with another run's command.
        let (reply_tx, busy_reply) = oneshot::channel();
        lane.try_enqueue(LaneMessage::new(
            0,
            busy_run,
            sample_command("busy"),
            reply_tx,
        ))
        .unwrap();
        commit_held.await.unwrap();

        let request = crate::runtime::tests::sample_start_request(None, None);
        let queue = start_queue(&request);
        let worker = WorkerIdentity("parked-poller".to_string());
        let poll = parked_workflow_poll(&broker, &queue, &worker).await;
        let start = {
            let lane = lane.clone();
            let command = Command::Start(request.clone());
            tokio::spawn(
                async move { lane.submit_reserving_poller(request.run_key, command).await },
            )
        };
        while lane.queued_depth() == 0 {
            tokio::task::yield_now().await;
        }

        // Another workflow task reaches the queue while the start waits, and
        // the parked poll, which nothing has reserved, takes it.
        let other = other_workflow_task(&queue);
        broker.publish_workflow_task(other.clone(), None).await;
        match poll.await.unwrap().unwrap() {
            Some(crate::broker::WorkflowPollResult::Queued(task, _)) => assert_eq!(task, other),
            other => panic!("expected the other task, got {other:?}"),
        }

        // The lane then takes the start with no poll parked and commits a
        // plain start: its first task goes to its queue, not stranded.
        release_commit.send(()).unwrap();
        assert!(matches!(
            busy_reply.await.unwrap().unwrap(),
            CommitResult::Applied { .. }
        ));
        let CommitResult::Applied { new_state } = start.await.unwrap().unwrap() else {
            panic!("the start should commit");
        };
        assert_eq!(
            new_state
                .pending_workflow_task
                .and_then(|task| task.started_event_id),
            None
        );
        assert!(publishes_workflow_task(
            &publisher.snapshot().await.publishes
        ));
    }

    // Feature: reserved-poll-handoff, Property 3. A start waiting for its
    // lane's activation slot holds no poll; once it has the slot, it reserves
    // the parked poll and hands it the first workflow task.
    #[tokio::test]
    async fn a_start_reserves_its_parked_poll_only_once_it_holds_a_slot() {
        let broker = crate::broker::InMemoryBroker::default();
        let busy_run = RunKey::new();
        let repo = MockRepo::new(LoadedRun::Existing(sample_state(busy_run)), Vec::new());
        let (commit_held, release_commit) = repo.hold_next_commit().await;
        let publisher = MockPublisher::new().with_broker(broker.clone());
        let lane = spawn_lane(
            StartingKernel(MockKernel::new(SmallVec::new())),
            repo,
            publisher.clone(),
            test_shard_owner(),
            crate::activity_timeout::ActivityTrackingState::default(),
            crate::timeout::WorkflowTimeoutTrackingState::default(),
            crate::wft_timeout::WftTimeoutTrackingState::default(),
            crate::nexus::NexusTimeoutTrackingState::default(),
            crate::UpdateRegistry::new(),
            LaneConfig::default(),
        );
        // Another run's activation holds the lane's only slot.
        let busy_reply = enqueue_signal(&lane, busy_run, "busy");
        commit_held.await.unwrap();

        let request = crate::runtime::tests::sample_start_request(None, None);
        let queue = start_queue(&request);
        let worker = WorkerIdentity("parked-poller".to_string());
        let poll = parked_workflow_poll(&broker, &queue, &worker).await;
        let start = {
            let lane = lane.clone();
            let command = Command::Start(request.clone());
            tokio::spawn(
                async move { lane.submit_reserving_poller(request.run_key, command).await },
            )
        };
        while lane.queued_depth() == 0 {
            tokio::task::yield_now().await;
        }
        assert!(
            !poll.is_finished(),
            "a start waiting for a slot took the poll"
        );

        release_commit.send(()).unwrap();
        assert!(matches!(
            busy_reply.await.unwrap().unwrap(),
            CommitResult::Applied { .. }
        ));
        let CommitResult::Applied { new_state } = start.await.unwrap().unwrap() else {
            panic!("the start should commit");
        };
        let started_event_id = new_state
            .pending_workflow_task
            .as_ref()
            .and_then(|task| task.started_event_id)
            .expect("the start's commit starts its first workflow task");
        match poll.await.unwrap().unwrap() {
            Some(crate::broker::WorkflowPollResult::Started(task)) => {
                assert_eq!(task.worker_identity, worker);
                assert_eq!(task.token.started_event_id, started_event_id);
            }
            other => panic!("expected the start's first workflow task, got {other:?}"),
        }
    }

    // Feature: reserved-poll-handoff, Property 3. A home lost between the commit
    // and the hand-off returns the poll, which carries on; the started task is
    // left to its timeout, as a new owner's sweep would find it.
    #[tokio::test]
    async fn a_start_whose_home_is_lost_after_its_commit_returns_its_poll() {
        let broker = crate::broker::InMemoryBroker::default();
        let request = crate::runtime::tests::sample_start_request(None, None);
        let queue = start_queue(&request);
        let worker = WorkerIdentity("parked-poller".to_string());
        let poll = parked_workflow_poll(&broker, &queue, &worker).await;
        let publisher = MockPublisher::new().with_broker(broker.clone());
        let (message, reply) = reserving_start_message(&request);
        let repo = MockRepo::new(LoadedRun::Absent, vec![CommitBehavior::Applied]);
        let (commit_held, release_commit) = repo.hold_next_commit().await;
        let shard_owner = test_shard_owner();
        let activation = tokio::spawn({
            let (publisher, repo, shard_owner) =
                (publisher.clone(), repo.clone(), shard_owner.clone());
            async move { run_start_activation(&publisher, &repo, &shard_owner, message).await }
        });

        commit_held.await.unwrap();
        shard_owner
            .write()
            .expect("owner lock poisoned")
            .mark_draining(ShardId(0));
        release_commit.send(()).unwrap();
        activation.await.unwrap();

        assert!(matches!(
            reply.await.unwrap().unwrap(),
            CommitResult::Applied { .. }
        ));
        assert!(broker.queues_with_waiters().await.contains(&queue));
        let next = other_workflow_task(&queue);
        broker.publish_workflow_task(next.clone(), None).await;
        match poll.await.unwrap().unwrap() {
            Some(crate::broker::WorkflowPollResult::Queued(task, _)) => assert_eq!(task, next),
            other => panic!("expected the queue's next task, got {other:?}"),
        }
    }

    fn running_activity(attempt: u32) -> tokeira_kernel::ActivityState {
        let scheduled_at = OffsetDateTime::now_utc();
        tokeira_kernel::ActivityState {
            last_attempt_complete_time: None,
            cancel_requested: false,
            pause_request_id: String::new(),
            activity_reset: false,
            reset_heartbeats: false,
            started_identity: None,
            worker_versioning: Default::default(),
            retry_last_worker_identity: None,
            activity_id: "activity-1".into(),
            activity_type: "activity-type".into(),
            schedule_event_id: 7,
            task_queue: TaskQueueName("activity-q".into()),
            deployment: None,
            build_id: None,
            retired_input: Default::default(),
            retired_header: Default::default(),
            last_failure: None,
            heartbeat_details: None,
            attempt,
            retry_policy: None,
            schedule_to_close_timeout: None,
            schedule_to_start_timeout: None,
            start_to_close_timeout: None,
            heartbeat_timeout: None,
            scheduled_at,
            kept_retry_expiration: None,
            current_attempt_scheduled_at: Some(scheduled_at),
            started_at: Some(scheduled_at),
            started_event_id: Some(8),
            pause_info: None,
            stamp: 0,
            priority: None,
            last_heartbeat_at: None,
        }
    }

    // A worker's response waits in its run's lane behind a command in flight
    // while a retry commits outside the lane. The lane checks the response's
    // attempt against the state it would change, so the response is refused
    // and the retry stands
    // (service/history/api/respondactivitytaskcompleted/api.go:84-86 @ v1.32.0).
    #[tokio::test]
    async fn a_response_held_in_its_lane_while_a_retry_commits_is_refused() {
        let run_key = RunKey::new();
        let mut state = sample_state(run_key);
        let activity = running_activity(1);
        state
            .activities
            .insert(activity.activity_id.clone(), activity.clone());
        // The command in flight loses its first commit to the retry, as a
        // store does for a write that expects an earlier sequence.
        let repo = MockRepo::new(
            LoadedRun::Existing(state.clone()),
            vec![CommitBehavior::Conflict, CommitBehavior::Applied],
        );
        let (commit_held, release_commit) = repo.hold_next_commit().await;
        let kernel = MockKernel::new(SmallVec::new());
        let lane = spawn_test_lane(kernel.clone(), repo.clone());

        let in_flight = enqueue_signal(&lane, run_key, "in-flight");
        commit_held.await.unwrap();

        // The response's token names the running first attempt, which the
        // lane's cached image still shows.
        let (reply_tx, response) = oneshot::channel();
        let mut message = LaneMessage::new(
            0,
            run_key,
            Command::ActivityResolved(tokeira_kernel::ActivityResolvedRequest {
                worker_version: None,
                activity_id: activity.activity_id.clone(),
                resolution: tokeira_kernel::ActivityResolution::Completed {
                    result: Payloads::default(),
                },
                worker_identity: None,
                request: RequestContext::unattributed(OffsetDateTime::now_utc()),
                now: OffsetDateTime::now_utc(),
            }),
            reply_tx,
        );
        message.activity_check = Some(ActivityCheck::Response(
            crate::runtime::activity::ActivityResponseCheck::new(
                &tokeira_types::ActivityTaskToken {
                    run_key,
                    activity_id: activity.activity_id.clone(),
                    schedule_event_id: activity.schedule_event_id,
                    attempt: 1,
                    shard_epoch: ShardEpoch::ZERO,
                },
            ),
        ));
        lane.try_enqueue(message).unwrap();
        assert_eq!(lane.queued_depth(), 1);

        // The retry: the second attempt, which no worker has started.
        let mut retried = state.clone();
        retried.transition_seq = state.transition_seq.next();
        let next = retried
            .activities
            .get_mut(&activity.activity_id)
            .expect("activity");
        next.attempt = 2;
        next.started_at = None;
        next.started_event_id = None;
        let retried_activity = next.clone();
        repo.state.lock().await.loaded = LoadedRun::Existing(retried);

        release_commit.send(()).unwrap();
        assert!(matches!(
            in_flight.await.unwrap().unwrap(),
            CommitResult::Applied { .. }
        ));
        let error = response
            .await
            .unwrap()
            .expect_err("the first attempt's response is refused");
        assert!(error.is::<crate::ActivityTaskNotFound>(), "{error:?}");

        let (applied, _) = kernel.snapshot();
        assert!(
            applied
                .iter()
                .all(|command| matches!(command, Command::Signal(_))),
            "the response reached no transition"
        );
        let (_, commit_calls, loaded) = repo.snapshot().await;
        assert_eq!(commit_calls, 2, "only the command in flight commits");
        let LoadedRun::Existing(stored) = loaded else {
            panic!("the run exists");
        };
        assert_eq!(
            stored.activities[&activity.activity_id], retried_activity,
            "the retry stands"
        );
    }
}
