//! The fast-path workflow: one Temporal workflow run as one CHASM root component,
//! with the pure workflow kernel inside.
//!
//! The component holds what the existing path keeps in its run tables: the
//! kernel's [`WorkflowState`] and the run's history. A transition decodes the
//! state, applies one kernel [`Command`], and stores the kernel's next state and
//! appended events. The kernel's derived effects become CHASM tasks:
//!
//! | Kernel effect | CHASM task |
//! |---|---|
//! | `DispatchOp::EnqueueWorkflowTask` | side-effect [`WorkflowTaskDispatch`] |
//! | `DispatchOp::EnqueueActivityTask`, due now | side-effect [`ActivityDispatch`] |
//! | `DispatchOp::EnqueueActivityTask`, due later (a retry's backoff) | pure [`ActivityRetryDue`], which stages the dispatch when it fires |
//! | `TimerOp::Upsert` | pure [`TimerFire`] at the timer's `fire_at` |
//! | a workflow task starts | pure [`WorkflowTaskTimeout`] at start + the task timeout |
//! | a workflow task is scheduled with a schedule-to-start deadline (speculative, or sticky) | pure [`WorkflowTaskScheduleTimeout`] at the deadline |
//! | a run starts with an execution or run timeout | pure [`RunTimeout`] at each deadline |
//! | an activity is first scheduled | pure [`ActivityTimeout`] for schedule-to-close |
//! | an activity attempt is scheduled | pure [`ActivityTimeout`] for schedule-to-start |
//! | an activity attempt starts | pure [`ActivityTimeout`] for start-to-close, heartbeat |
//! | `DispatchOp::SignalExternalWorkflow`, `RequestCancelExternalWorkflow`, `StartChildWorkflow` | side-effect [`CrossRunEffect`] |
//! | a `ChildWorkflowExecutionStarted` event | side-effect [`CrossRunEffect::ReleaseChild`] |
//! | a close: a continue-as-new, retry or cron close (its successor), `DispatchOp::TerminateChild`, `CancelChild`, an `ABANDON` child's release, a child's result | side-effect [`CrossRunEffect`], also written to [`WorkflowData::post_close`] |
//! | `DispatchOp::ScheduleNexusOperation` | side-effect [`CrossRunEffect::NexusStart`]; on the first, pure [`NexusTimeout`] at the operation's first deadline |
//! | `DispatchOp::CancelNexusOperation` | side-effect [`CrossRunEffect::NexusCancel`] |
//! | a Nexus operation starts | pure [`NexusTimeout`] at its start-to-close deadline |
//! | a Nexus start or cancel attempt fails retryably | pure [`NexusRetryDue`] or [`NexusCancelRetryDue`] at the backoff's end |
//! | `DispatchOp::DispatchCompletionCallback` (a close) | side-effect [`CrossRunEffect::DeliverCallbacks`], also written to [`WorkflowData::post_close`] |
//!
//! A speculative workflow task (an update's) is dispatched as a normal one is.
//! An eager start's first task is not dispatched at all: the kernel schedules
//! and starts it in the start's own transition, for the caller.
//!
//! **Work on other runs.** A [`CrossRunEffect`] is carried out by the backend
//! after the commit that owes it, as v1.31.0 carries out a transfer task, and
//! its outcome is recorded on this run by an ordinary kernel command. Work a
//! close leaves owed cannot be recorded back: the engine accepts no transition
//! on a closed run. So the close writes that work down once
//! ([`WorkflowData::post_close`]), and whether it is done is read from the
//! other run: the successor exists, the child is closed, the parent no longer
//! holds the child pending.
//!
//! **What v1.31.0 keeps only in memory.** Two things v1.31.0 holds outside
//! durable state, and so loses when it reloads a run, live in this component's
//! data: admitted updates (with an idle speculative task to deliver them) and
//! the close-attempt record. [`WorkflowRun::reset_volatile`] drops both when the
//! fast path opens, so a restart here forgets what a reload forgets there.
//!
//! **Two opinions on staleness.** Every pure task carries the identity of what it
//! is for — a timer's id and start event, a workflow task's sequence and start
//! event, an activity's attempt and stamp — and its CHASM validator drops it once
//! the state no longer matches. The kernel checks the same command again when the
//! handler applies it. A task CHASM keeps but the kernel rejects is counted in
//! [`staleness_disagreements`] and dropped (finding 4 of the spike).
//!
//! **Activity retry is not a kernel command.** The existing runtime builds the
//! retry transition by hand (`tokeira-runtime`, `runtime/activity.rs`,
//! `commit_activity_retry`). [`WorkflowRun::fail_activity`] copies that
//! mutation, without workflow rules (pause rules are out of scope), and uses the
//! runtime's own retry evaluation.
//!
//! **History is a field.** The engine materializes a component from its root node
//! only, so the history lives in the root's data and every transition rewrites
//! it. It is kept as encoded batches (one per transition), so a transition copies
//! the bytes but never decodes them; only reads that serve history decode it.

use std::sync::atomic::{AtomicU64, Ordering};

use prost::Message as _;
use serde::{Deserialize, Serialize};
use time::{Duration, OffsetDateTime};
use tokeira_chasm::{
    ChasmError, Context, ContextMetadata, EngineComponent, Field, Library, Lifecycle,
    LifecycleState, MutableContext, PureTaskHandler, RegistryBuilder, RootComponent,
    SearchAttributeProvider, SearchAttributes, SideEffectTaskHandler, Task, TaskKind, TaskOutcome,
    TaskValidity, TerminateReason, VisibilityContributor, VisibilitySnapshot, task_type_id_for_fqn,
};
use tokeira_chasm_derive::Component;
use tokeira_kernel::{
    ActivityResolution, ActivityResolvedRequest, ActivityStartRequest, ActivityState, BasicKernel,
    ChildStartSeed, Command, DispatchOp, HistoryEvent, HistoryEventKind, Kernel as _, LoadedRun,
    NexusCancellationAttemptedRequest, NexusCancellationRetryRequest,
    NexusOperationCancellationState, NexusOperationResolvedRequest, NexusOperationRetryRequest,
    NexusResolution, ParentClosePolicy, PendingNexusOperation, Reject, RetryState, StartRequest,
    TimerDueRequest, TimerOp, Transition, WORKFLOW_START_DELAY_TIMER_ID,
    WorkflowExecutionTimedOutRequest, WorkflowStartDelayElapsedRequest, WorkflowState,
    WorkflowTaskFailedCause, WorkflowTaskTimedOutRequest, WorkflowTaskTimeoutType,
    WorkflowTimeoutType, deadline_after, forget_lost_updates,
};
use tokeira_runtime::{
    ActivityHeartbeatOutcome, evaluate_nexus_timeout,
    retry::{ActivityFailure, RetryDecision, RetryExhaustedReason, evaluate_activity_retry},
};
use tokeira_storage::codec::{
    decode_history_events, decode_history_principals, decode_workflow_state, encode_history_events,
    encode_history_principals, encode_workflow_state,
};
use tokeira_types::{
    EventPrincipal, ExecutionStatus, LogicalTaskSeq, NamespaceId, Payload, Payloads,
    RequestContext, RunId, RunKey, Uuid, WorkerIdentity, WorkflowId,
};

use crate::{
    callback::{CallbackAttemptHandler, CallbackDelivery, CallbackRetryDueHandler},
    child, failure,
    successor::{self, Continuation},
};

/// The library name the component registers under.
pub const LIBRARY: &str = "fastpath";

/// Tasks CHASM kept that the kernel then rejected. See the module documentation.
static STALENESS_DISAGREEMENTS: AtomicU64 = AtomicU64::new(0);

/// Tasks CHASM's validator kept but the kernel rejected, since the process began.
pub fn staleness_disagreements() -> u64 {
    STALENESS_DISAGREEMENTS.load(Ordering::Relaxed)
}

/// The component's persisted data. History comes first in the encoding and the
/// state after it, so consecutive versions share the whole earlier history as a
/// byte prefix — which a delta-encoding log could exploit (not built).
#[derive(Clone, PartialEq, prost::Message)]
pub struct WorkflowData {
    /// One entry per transition that appended events: the storage codec's
    /// encoding of that batch.
    #[prost(bytes = "vec", repeated, tag = "1")]
    pub history: Vec<Vec<u8>>,
    /// The events' principals, one entry per history entry.
    #[prost(bytes = "vec", repeated, tag = "2")]
    pub principals: Vec<Vec<u8>>,
    /// The run key, postcard-encoded; the state codec needs it to decode.
    #[prost(bytes = "vec", tag = "3")]
    pub run_key: Vec<u8>,
    /// The kernel's state, in the storage codec's encoding.
    #[prost(bytes = "vec", tag = "4")]
    pub state: Vec<u8>,
    /// The CHASM lifecycle: 0 running, 1 completed, 2 failed. Kept apart from the
    /// state so the engine can read it without decoding the state.
    #[prost(int32, tag = "5")]
    pub lifecycle: i32,
    /// Request ids the kernel asked to keep for deduplication.
    #[prost(string, repeated, tag = "6")]
    pub request_ids: Vec<String>,
    /// The worker tried to close the run and the close bounced off events that
    /// arrived meanwhile (a workflow task failed with `UnhandledCommand`), and no
    /// started workflow task has closed since. v1.31.0 keeps this as
    /// `workflowCloseAttempted` on mutable state, in memory only
    /// (`mutable_state_impl.go:191`, set at
    /// `workflow_task_state_machine.go:924-928`, cleared at :1094-1108 @
    /// v1.31.0); while it holds and a workflow task is started, new signals and
    /// updates are refused as `ErrWorkflowClosing`. It is kept here, not in a
    /// process-local set, because a timer-driven workflow-task timeout clears it
    /// and timers run inside the engine. Like v1.31.0's, it does not survive a
    /// restart: [`WorkflowRun::reset_volatile`] clears it when the fast path opens.
    #[prost(bool, tag = "7")]
    pub close_attempted: bool,
    /// The [`CrossRunEffect`]s the run's close left owed to other runs (its
    /// successor, its children, its parent), postcard encoded. The close writes
    /// it and nothing changes it after: the engine accepts no transition on a
    /// closed run, so whether an effect is done is read from the other run,
    /// never recorded here. It is what a restart reads to finish them; see the
    /// backend's `cross_run` module.
    #[prost(bytes = "vec", repeated, tag = "8")]
    pub post_close: Vec<Vec<u8>>,
}

/// One workflow run on the fast path (archetype `"fastpath.workflow"`).
#[derive(Component)]
#[chasm(fqn = "fastpath.workflow")]
#[derive(Debug)]
pub struct WorkflowRun {
    #[chasm(data)]
    data: Field<WorkflowData>,
    #[chasm(transient)]
    meta: ContextMetadata,
}

/// A kernel refusal, or a CHASM error.
#[derive(Debug)]
pub enum WorkflowError {
    /// The kernel rejected the command; nothing changed.
    Rejected(Reject),
    /// The component or the engine failed.
    Chasm(ChasmError),
}

impl From<ChasmError> for WorkflowError {
    fn from(error: ChasmError) -> Self {
        Self::Chasm(error)
    }
}

/// Inside an engine transition a kernel refusal must abort the commit, and the
/// engine's closures speak [`ChasmError`]. A caller that needs the [`Reject`]
/// itself (to map it to a gRPC status) captures it before this conversion.
impl From<WorkflowError> for ChasmError {
    fn from(error: WorkflowError) -> Self {
        match error {
            WorkflowError::Rejected(reject) => {
                ChasmError::FailedPrecondition(format!("kernel rejected the command: {reject:?}"))
            }
            WorkflowError::Chasm(error) => error,
        }
    }
}

/// What a failed activity attempt led to.
#[derive(Debug, Clone, PartialEq)]
pub enum FailOutcome {
    /// A new attempt is scheduled for this time.
    Retrying {
        /// The new attempt's number.
        attempt: u32,
        /// When it becomes dispatchable.
        dispatch_at: OffsetDateTime,
    },
    /// Retries are over; the activity failed with this retry state.
    Failed(RetryState),
}

pub(crate) fn internal(context: &str) -> impl Fn(anyhow::Error) -> ChasmError + '_ {
    move |e| ChasmError::Internal(format!("{context}: {e:#}"))
}

pub(crate) fn at(nanos: i64) -> OffsetDateTime {
    OffsetDateTime::from_unix_timestamp_nanos(i128::from(nanos))
        .unwrap_or(OffsetDateTime::UNIX_EPOCH)
}

pub(crate) fn nanos(time: OffsetDateTime) -> i64 {
    i64::try_from(time.unix_timestamp_nanos()).unwrap_or(i64::MAX)
}

fn lifecycle_code(status: ExecutionStatus) -> i32 {
    match status {
        ExecutionStatus::Running | ExecutionStatus::Paused => 0,
        ExecutionStatus::Completed | ExecutionStatus::ContinuedAsNew => 1,
        _ => 2,
    }
}

pub(crate) fn stage<T: Task>(ctx: &mut dyn MutableContext, task: &T) -> Result<(), ChasmError> {
    ctx.add_task(
        T::KIND,
        task_type_id_for_fqn(T::FQN),
        task.encode()?,
        task.fire_at(),
    )
}

impl WorkflowRun {
    fn data(&self) -> Result<&WorkflowData, ChasmError> {
        self.data
            .value()
            .ok_or_else(|| ChasmError::Internal("workflow data not materialized".into()))
    }

    fn data_mut(&mut self) -> Result<&mut WorkflowData, ChasmError> {
        self.data
            .value_mut()
            .ok_or_else(|| ChasmError::Internal("workflow data not materialized".into()))
    }

    /// The initial data for a run that does not exist yet.
    pub fn initial(run_key: &RunKey) -> Result<WorkflowData, ChasmError> {
        Ok(WorkflowData {
            run_key: postcard::to_allocvec(run_key)
                .map_err(|e| ChasmError::Internal(format!("encode run key: {e}")))?,
            ..WorkflowData::default()
        })
    }

    /// The run key.
    pub fn run_key(&self) -> Result<RunKey, ChasmError> {
        postcard::from_bytes(&self.data()?.run_key)
            .map_err(|e| ChasmError::Internal(format!("decode run key: {e}")))
    }

    /// The kernel state; `None` before the start transition.
    pub fn state(&self) -> Result<Option<WorkflowState>, ChasmError> {
        let data = self.data()?;
        if data.state.is_empty() {
            return Ok(None);
        }
        decode_workflow_state(self.run_key()?, &data.state)
            .map(Some)
            .map_err(internal("decode workflow state"))
    }

    fn loaded(&self) -> Result<LoadedRun, ChasmError> {
        Ok(match self.state()? {
            Some(state) => LoadedRun::Existing(state),
            None => LoadedRun::Absent,
        })
    }

    /// Every history event with its principal, in order.
    pub fn history(&self) -> Result<Vec<(HistoryEvent, Option<EventPrincipal>)>, ChasmError> {
        let data = self.data()?;
        let run_key = self.run_key()?;
        let mut out = Vec::new();
        for (events, principals) in data.history.iter().zip(&data.principals) {
            let events =
                decode_history_events(run_key, events).map_err(internal("decode history"))?;
            let principals =
                decode_history_principals(principals).map_err(internal("decode principals"))?;
            if principals.len() != events.len() {
                return Err(ChasmError::Internal(
                    "history batch and principals disagree in length".into(),
                ));
            }
            out.extend(events.into_iter().zip(principals));
        }
        Ok(out)
    }

    /// One history event, by id.
    pub fn event(&self, event_id: i64) -> Result<Option<HistoryEvent>, ChasmError> {
        Ok(self
            .history()?
            .into_iter()
            .map(|(event, _)| event)
            .find(|event| event.event_id == event_id))
    }

    /// Whether the run still owes `effect`. An open run owes what its kernel
    /// state still holds a pending entry for; a closed run owes only what its
    /// close wrote down ([`WorkflowData::post_close`]), and whether that is done
    /// shows on the other run.
    pub fn owes(&self, effect: &CrossRunEffect) -> bool {
        let Ok(Some(state)) = self.state() else {
            return false;
        };
        if !state.is_open() {
            return self.post_close().is_ok_and(|owed| owed.contains(effect));
        }
        match effect {
            CrossRunEffect::SignalExternal { initiated_event_id } => state
                .pending_external_signals
                .contains_key(initiated_event_id),
            CrossRunEffect::CancelExternal { initiated_event_id } => state
                .pending_external_cancels
                .contains_key(initiated_event_id),
            CrossRunEffect::StartChild { initiated_event_id } => {
                unstarted_child(&state, *initiated_event_id)
            }
            CrossRunEffect::ReleaseChild { initiated_event_id } => state
                .outbound
                .as_ref()
                .and_then(|outbound| outbound.child_releases.get(initiated_event_id))
                .is_some_and(|release| release.parent_started_event_id.is_some()),
            CrossRunEffect::NexusStart {
                scheduled_event_id,
                attempt,
            } => pending_nexus(&state, *scheduled_event_id).is_some_and(|op| {
                !op.started && op.attempt == *attempt && op.next_attempt_at.is_none()
            }),
            CrossRunEffect::NexusCancel {
                scheduled_event_id,
                requested_event_id,
                attempt,
            } => pending_nexus(&state, *scheduled_event_id)
                .and_then(|op| op.cancellation.as_ref())
                .is_some_and(|cancel| {
                    cancel.requested_event_id == *requested_event_id
                        && cancel.attempt == *attempt
                        && cancel.state == NexusOperationCancellationState::Scheduled
                }),
            CrossRunEffect::StartSuccessor { .. }
            | CrossRunEffect::ChildResult
            | CrossRunEffect::ParentClose { .. }
            | CrossRunEffect::DeliverCallbacks => false,
        }
    }

    /// The cross-run effects the run's close left owed, in the order the close
    /// wrote them; empty for an open run.
    pub fn post_close(&self) -> Result<Vec<CrossRunEffect>, ChasmError> {
        self.data()?
            .post_close
            .iter()
            .map(|bytes| {
                postcard::from_bytes(bytes)
                    .map_err(|e| ChasmError::Internal(format!("decode a post-close effect: {e}")))
            })
            .collect()
    }

    /// Choose, once, the identity the start of the child initiated at
    /// `initiated_event_id` uses: the seed already committed, or else
    /// `candidate`, committed now. `None` once the child is started or failed.
    ///
    /// Every attempt at the start (a retry, a restart's redelivery) reuses the
    /// winner, so the child is started with one run id and one request id
    /// however often the start is tried. The existing runtime commits its seed
    /// the same way, by hand, as metadata the kernel does not author
    /// (`tokeira-runtime`, `publisher/outbound/child.rs` `drive_child_start`).
    pub fn seed_child(
        &mut self,
        initiated_event_id: i64,
        candidate: &ChildStartSeed,
        ctx: &mut dyn MutableContext,
    ) -> Result<Option<ChildStartSeed>, ChasmError> {
        let Some(mut state) = self.state()? else {
            return Ok(None);
        };
        if !state.is_open() || !unstarted_child(&state, initiated_event_id) {
            return Ok(None);
        }
        let outbound = state.outbound.as_mut().ok_or_else(|| {
            ChasmError::Internal("a fast-path run has no outbound metadata".into())
        })?;
        if let Some(seed) = outbound.child_seeds.get(&initiated_event_id) {
            return Ok(Some(seed.clone()));
        }
        outbound
            .child_seeds
            .insert(initiated_event_id, candidate.clone());
        state.transition_seq = state.transition_seq.next();
        self.data_mut()?.state =
            encode_workflow_state(&state).map_err(internal("encode workflow state"))?;
        ctx.mark_dirty()?;
        Ok(Some(candidate.clone()))
    }

    /// Drop the release of the child initiated at `initiated_event_id` once the
    /// child holds it: the existing runtime does the same, by hand
    /// (`publisher/outbound/child.rs` `drive_child_release`). The commit drops
    /// the [`CrossRunEffect::ReleaseChild`] task with it.
    pub fn forget_child_release(
        &mut self,
        initiated_event_id: i64,
        ctx: &mut dyn MutableContext,
    ) -> Result<(), ChasmError> {
        let Some(mut state) = self.state()? else {
            return Ok(());
        };
        let removed = state
            .outbound
            .as_mut()
            .and_then(|outbound| outbound.child_releases.remove(&initiated_event_id));
        if removed.is_none() {
            return Ok(());
        }
        state.transition_seq = state.transition_seq.next();
        self.data_mut()?.state =
            encode_workflow_state(&state).map_err(internal("encode workflow state"))?;
        ctx.mark_dirty()
    }

    /// The run this one continued as, if its close named one: a
    /// continue-as-new's successor, or the next run of a retry or cron chain.
    /// The close event names it, and the kernel state does not keep it.
    pub fn continued_as(&self) -> Result<Option<RunId>, ChasmError> {
        if self.data()?.lifecycle == 0
            || !matches!(
                self.state()?.map(|state| state.status),
                Some(
                    ExecutionStatus::ContinuedAsNew
                        | ExecutionStatus::Completed
                        | ExecutionStatus::Failed
                        | ExecutionStatus::TimedOut
                )
            )
        {
            return Ok(None);
        }
        Ok(self
            .history()?
            .into_iter()
            .rev()
            .find_map(|(event, _)| {
                child::continues(&event.kind).map(|_| successor::next_run(&event.kind))
            })
            .flatten())
    }

    /// Whether the run's status is closed, whatever it still owes.
    pub fn is_closed(&self) -> Result<bool, ChasmError> {
        Ok(self.data()?.lifecycle != 0)
    }

    /// Whether the kernel asked to remember `request_id`.
    pub fn has_request(&self, request_id: &str) -> Result<bool, ChasmError> {
        Ok(self.data()?.request_ids.iter().any(|r| r == request_id))
    }

    /// Bytes of history held, encoded.
    pub fn history_bytes(&self) -> Result<usize, ChasmError> {
        Ok(self.data()?.history.iter().map(Vec::len).sum())
    }

    /// Whether v1.31.0 would refuse a new signal or update as `ErrWorkflowClosing`:
    /// a close attempt is recorded and a workflow task is started
    /// (`IsWorkflowCloseAttempted() && HasStartedWorkflowTask()`,
    /// `signal_workflow_util.go:63-70`, `updateworkflow/api.go:147-155` @ v1.31.0).
    pub fn closing(&self) -> Result<bool, ChasmError> {
        if !self.data()?.close_attempted {
            return Ok(false);
        }
        Ok(self.state()?.is_some_and(|state| {
            state.status.is_open()
                && state
                    .pending_workflow_task
                    .is_some_and(|task| task.started_event_id.is_some())
        }))
    }

    /// Whether the run holds state that v1.31.0 keeps only in memory and so loses
    /// on a reload: admitted updates whose requests a restart lost, an idle
    /// speculative workflow task left to deliver them, and a close attempt.
    pub fn has_volatile_state(&self) -> Result<bool, ChasmError> {
        let Some(state) = self.state()? else {
            return Ok(false);
        };
        let mut reset = state.clone();
        forget_lost_updates(&mut reset, |_| false);
        Ok(self.data()?.close_attempted
            || reset.admitted_updates != state.admitted_updates
            || reset.pending_workflow_task != state.pending_workflow_task)
    }

    /// Drop what [`Self::has_volatile_state`] finds, as a v1.31.0 reload does
    /// (`update/registry.go:189-204` @ v1.31.0 for updates). The fast path runs
    /// this on every run when it opens, after replay and before any timer can
    /// fire, and only then. That is what lets every later command assume the
    /// registry holds each admitted update (see [`Self::apply`]). It writes no
    /// history: v1.31.0's reload writes none either. A workflow task it drops
    /// leaves its staged dispatch and timeouts behind, and their validators drop
    /// them.
    pub fn reset_volatile(&mut self, ctx: &mut dyn MutableContext) -> Result<(), ChasmError> {
        let Some(mut state) = self.state()? else {
            return Ok(());
        };
        forget_lost_updates(&mut state, |_| false);
        let data = self.data_mut()?;
        data.state = encode_workflow_state(&state).map_err(internal("encode workflow state"))?;
        data.close_attempted = false;
        ctx.mark_dirty()
    }

    /// Apply a kernel command; on success store the result and stage its tasks.
    ///
    /// Every admitted update counts as held. Within one process that is true:
    /// the fast path admits an update only after registering its request, and
    /// drops a registered request only once the kernel no longer holds the update
    /// admitted. A restart loses requests, and [`Self::reset_volatile`] forgets
    /// them before anything applies a command. Timer handlers run inside the
    /// engine, which cannot reach the fast path's registry, so they rely on this;
    /// requests from the edge go through [`Self::apply_holding`] with the
    /// registry's own answer.
    pub fn apply(
        &mut self,
        command: Command,
        ctx: &mut dyn MutableContext,
    ) -> Result<Transition, WorkflowError> {
        self.apply_holding(command, &|_| true, ctx)
    }

    /// [`Self::apply`], first forgetting the admitted updates whose request
    /// `held` says this process no longer holds: a restart lost them, as a
    /// reload loses them in v1.31.0 (`update/registry.go` @ v1.31.0), and an id
    /// left admitted with no request would schedule empty workflow tasks to
    /// deliver it. The kernel's own [`forget_lost_updates`] does the forgetting.
    pub fn apply_holding(
        &mut self,
        command: Command,
        held: &dyn Fn(&str) -> bool,
        ctx: &mut dyn MutableContext,
    ) -> Result<Transition, WorkflowError> {
        let mut loaded = self.loaded()?;
        let starting = matches!(loaded, LoadedRun::Absent);
        if let LoadedRun::Existing(state) = &mut loaded {
            forget_lost_updates(state, held);
        }
        // The task started before this transition, if one was: any transition
        // that leaves a different started task started it, whether a poll's
        // start or a completion's inline successor, and each started task gets
        // its start-to-close timeout (v1.31.0's task generator adds the timer
        // for every `AddWorkflowTaskStartedEvent`, the inline one included).
        let started_before = match &loaded {
            LoadedRun::Existing(state) => started_task(state),
            _ => None,
        };
        let close_attempt = close_attempt_after(&command);
        let transition = BasicKernel
            .apply(loaded, command)
            .map_err(WorkflowError::Rejected)?;
        self.commit(&transition, ctx)?;
        if let Some(attempted) = close_attempt {
            self.data_mut()?.close_attempted =
                attempted && transition.next_state.closed_at.is_none();
        } else if transition.next_state.closed_at.is_some() {
            self.data_mut()?.close_attempted = false;
        }
        if let Some(started) = started_task(&transition.next_state)
            && Some(started) != started_before
        {
            self.stage_workflow_task_timeout(&transition.next_state, ctx)?;
        }
        if starting {
            stage_run_timeouts(&transition.next_state, ctx)?;
        }
        Ok(transition)
    }

    /// The start transition.
    pub fn start(
        &mut self,
        request: StartRequest,
        ctx: &mut dyn MutableContext,
    ) -> Result<Transition, WorkflowError> {
        self.apply(Command::Start(request), ctx)
    }

    /// Apply a Nexus operation's outcome (a call's answer, a worker's response,
    /// an async completion, a timeout) and arm what it leaves waiting: the next
    /// attempt of a call that failed retryably, and the start-to-close deadline
    /// of an operation that started. The kernel writes no event for a
    /// retryable failure, and v1.31.0 arms a backoff timer for it
    /// (`BackoffTask`, `components/nexusoperations/executors.go` @ v1.31.0).
    pub fn resolve_nexus(
        &mut self,
        request: NexusOperationResolvedRequest,
        ctx: &mut dyn MutableContext,
    ) -> Result<Transition, WorkflowError> {
        let scheduled = request.scheduled_event_id;
        let started = matches!(request.resolution, NexusResolution::Started { .. });
        let transition = self.apply(Command::NexusOperationResolved(request), ctx)?;
        if let Some(op) = pending_nexus(&transition.next_state, scheduled) {
            if let Some(due) = op.next_attempt_at {
                stage(
                    ctx,
                    &NexusRetryDue {
                        scheduled_event_id: scheduled,
                        attempt: op.attempt,
                        fire_at_nanos: nanos(due),
                    },
                )?;
            }
            if started && let Some(deadline) = nexus_deadline(op) {
                stage(
                    ctx,
                    &NexusTimeout {
                        scheduled_event_id: scheduled,
                        fire_at_nanos: nanos(deadline),
                    },
                )?;
            }
        }
        Ok(transition)
    }

    /// Apply a Nexus cancellation attempt's outcome, and arm the next attempt
    /// of one that failed retryably.
    pub fn record_nexus_cancellation(
        &mut self,
        request: NexusCancellationAttemptedRequest,
        ctx: &mut dyn MutableContext,
    ) -> Result<Transition, WorkflowError> {
        let (scheduled, requested) = (request.scheduled_event_id, request.requested_event_id);
        let transition = self.apply(Command::NexusCancellationAttempted(request), ctx)?;
        if let Some(cancel) =
            pending_nexus(&transition.next_state, scheduled).and_then(|op| op.cancellation.as_ref())
            && cancel.requested_event_id == requested
            && cancel.state == NexusOperationCancellationState::BackingOff
            && let Some(due) = cancel.next_attempt_at
        {
            stage(
                ctx,
                &NexusCancelRetryDue {
                    scheduled_event_id: scheduled,
                    requested_event_id: requested,
                    attempt: cancel.attempt,
                    fire_at_nanos: nanos(due),
                },
            )?;
        }
        Ok(transition)
    }

    /// Record an activity attempt's start.
    pub fn start_activity(
        &mut self,
        request: ActivityStartRequest,
        ctx: &mut dyn MutableContext,
    ) -> Result<Transition, WorkflowError> {
        let activity_id = request.activity_id.clone();
        let transition = BasicKernel
            .apply_activity_started(self.loaded()?, request)
            .map_err(WorkflowError::Rejected)?;
        self.commit(&transition, ctx)?;
        if let Some(activity) = transition.next_state.activities.get(&activity_id) {
            if let (Some(started), Some(timeout)) =
                (activity.started_at, activity.start_to_close_timeout)
            {
                stage(
                    ctx,
                    &ActivityTimeout {
                        activity_id: activity_id.clone(),
                        attempt: activity.attempt,
                        stamp: activity.stamp,
                        kind: TimeoutKind::StartToClose,
                        fire_at_nanos: nanos(deadline_after(started, timeout)),
                    },
                )?;
            }
            // One heartbeat deadline per attempt, armed at its start. Heartbeats
            // move the deadline without arming another; the armed one re-arms
            // itself when it fires early (see [`ActivityTimeoutHandler`]).
            if let Some(deadline) = heartbeat_deadline(activity) {
                stage(
                    ctx,
                    &ActivityTimeout {
                        activity_id,
                        attempt: activity.attempt,
                        stamp: activity.stamp,
                        kind: TimeoutKind::Heartbeat,
                        fire_at_nanos: nanos(deadline),
                    },
                )?;
            }
        }
        Ok(transition)
    }

    /// Record a heartbeat from the started attempt of `activity_id`: its details,
    /// their time and the worker's identity, with no history event. The caller
    /// has checked the token names that attempt.
    ///
    /// This is v1.31.0's `RecordActivityTaskHeartbeat`
    /// (`recordactivitytaskheartbeat/api.go:51-97 @ v1.31.0`): a closed run
    /// answers `ErrWorkflowCompleted` before anything else; a non-empty identity
    /// becomes `RetryLastWorkerIdentity`; `UpdateActivityProgress` stores the
    /// details and the time (`mutable_state_impl.go:1956-1966 @ v1.31.0`); the
    /// answer carries cancel, pause and reset independently. The existing
    /// runtime makes the same change by hand (`runtime/activity.rs`,
    /// `record_activity_heartbeat_inner`), since a heartbeat is not a kernel
    /// command.
    ///
    /// Through the engine a closed run never gets here: the engine refuses an
    /// update to a closed execution first, and the backend answers that refusal
    /// as `RunClosed` (`FastPath::transition`). The check below keeps the
    /// method's own answer right for any other caller.
    ///
    /// No task is staged: the attempt's armed heartbeat deadline finds the new
    /// time when it fires.
    pub fn record_heartbeat(
        &mut self,
        activity_id: &str,
        details: Option<Payloads>,
        identity: Option<WorkerIdentity>,
        ctx: &mut dyn MutableContext,
    ) -> Result<ActivityHeartbeatOutcome, WorkflowError> {
        let now = at(ctx.now_unix_nanos());
        let mut state = self
            .state()?
            .ok_or(WorkflowError::Chasm(ChasmError::ExecutionNotFound))?;
        if !state.is_open() {
            return Err(WorkflowError::Rejected(Reject::RunClosed(state.status)));
        }
        let mut activity =
            state.activities.get(activity_id).cloned().ok_or_else(|| {
                ChasmError::FailedPrecondition(format!("no activity {activity_id}"))
            })?;
        activity.heartbeat_details = details;
        activity.last_heartbeat_at = Some(now);
        if let Some(identity) = identity.filter(|identity| !identity.0.is_empty()) {
            activity.retry_last_worker_identity = Some(identity);
        }
        let outcome = ActivityHeartbeatOutcome {
            cancel_requested: activity.cancel_requested,
            activity_paused: activity.pause_info.is_some(),
            activity_reset: activity.activity_reset,
        };
        state.transition_seq = state.transition_seq.next();
        state
            .activities
            .insert(activity.activity_id.clone(), activity);
        let data = self.data_mut()?;
        data.state = encode_workflow_state(&state).map_err(internal("encode workflow state"))?;
        ctx.mark_dirty()?;
        Ok(outcome)
    }

    /// Resolve a failed attempt: retry it if its policy allows, else fail the
    /// activity through the kernel.
    ///
    /// `last_heartbeat_details` is the progress the worker reported with the
    /// failure. v1.31.0 saves it as a heartbeat does, details and time, before
    /// deciding the retry (`respondactivitytaskfailed/api.go:87-94 @ v1.31.0`),
    /// so the next attempt is dispatched with it. A terminal failure removes the
    /// activity, so there it changes nothing.
    #[allow(clippy::too_many_arguments)]
    pub fn fail_activity(
        &mut self,
        activity_id: &str,
        failure: Payload,
        classification: &ActivityFailure,
        last_heartbeat_details: Option<Payloads>,
        identity: Option<WorkerIdentity>,
        request: RequestContext,
        ctx: &mut dyn MutableContext,
    ) -> Result<FailOutcome, WorkflowError> {
        let now = at(ctx.now_unix_nanos());
        let state = self
            .state()?
            .ok_or(WorkflowError::Chasm(ChasmError::ExecutionNotFound))?;
        let mut activity =
            state.activities.get(activity_id).cloned().ok_or_else(|| {
                ChasmError::FailedPrecondition(format!("no activity {activity_id}"))
            })?;
        if let Some(details) = last_heartbeat_details {
            activity.heartbeat_details = Some(details);
            activity.last_heartbeat_at = Some(now);
        }
        match retry_decision(&activity, classification, now) {
            Retry::Again { attempt, backoff } => {
                let dispatch_at = deadline_after(now, backoff);
                self.retry(
                    state,
                    activity,
                    attempt,
                    dispatch_at,
                    Some(failure),
                    now,
                    ctx,
                )?;
                Ok(FailOutcome::Retrying {
                    attempt,
                    dispatch_at,
                })
            }
            Retry::No(retry_state) => {
                self.apply(
                    Command::ActivityResolved(ActivityResolvedRequest {
                        activity_id: activity_id.to_owned(),
                        resolution: ActivityResolution::Failed {
                            failure,
                            retry_state: retry_state.clone(),
                        },
                        worker_identity: identity,
                        request,
                        now,
                    }),
                    ctx,
                )?;
                Ok(FailOutcome::Failed(retry_state))
            }
        }
    }

    /// Advance an activity to its next attempt: the runtime's
    /// `commit_activity_retry` mutation, minus pause rules.
    #[allow(clippy::too_many_arguments)]
    fn retry(
        &mut self,
        mut state: WorkflowState,
        mut activity: ActivityState,
        attempt: u32,
        dispatch_at: OffsetDateTime,
        failure: Option<Payload>,
        now: OffsetDateTime,
        ctx: &mut dyn MutableContext,
    ) -> Result<(), ChasmError> {
        state.transition_seq = state.transition_seq.next();
        state.activity_start_receipts.remove(&activity.activity_id);
        activity.last_attempt_complete_time = Some(now);
        activity.attempt = attempt;
        activity.stamp += 1;
        activity.started_at = None;
        activity.started_event_id = None;
        activity.current_attempt_scheduled_at = Some(dispatch_at);
        if let Some(failure) = failure {
            activity.last_failure = Some(failure);
        }
        activity.retry_last_worker_identity = activity.started_identity.clone();
        if activity.reset_heartbeats {
            activity.heartbeat_details = None;
            activity.last_heartbeat_at = None;
        }
        activity.activity_reset = false;
        activity.reset_heartbeats = false;
        state
            .activities
            .insert(activity.activity_id.clone(), activity.clone());
        let data = self.data_mut()?;
        data.state = encode_workflow_state(&state).map_err(internal("encode workflow state"))?;
        stage_activity(ctx, &activity, dispatch_at, now)?;
        ctx.mark_dirty()
    }

    /// Store a kernel transition and stage the tasks its effects call for.
    fn commit(
        &mut self,
        transition: &Transition,
        ctx: &mut dyn MutableContext,
    ) -> Result<(), ChasmError> {
        let now = at(ctx.now_unix_nanos());
        let state = &transition.next_state;
        let closing = self.data()?.lifecycle == 0 && !state.is_open();
        let mut post_close = Vec::new();
        {
            let data = self.data_mut()?;
            data.state = encode_workflow_state(state).map_err(internal("encode workflow state"))?;
            data.lifecycle = lifecycle_code(state.status);
            if !transition.history_events.is_empty() {
                data.history.push(
                    encode_history_events(&transition.history_events)
                        .map_err(internal("encode history"))?,
                );
                data.principals.push(
                    encode_history_principals(&transition.event_principals)
                        .map_err(internal("encode principals"))?,
                );
            }
            for op in &transition.request_dedupe_ops {
                data.request_ids.push(op.request_id.0.clone());
            }
        }
        for event in &transition.history_events {
            // A continue-as-new, retry or cron close names the run that
            // carries the workflow on.
            if let Some(run_id) = successor::next_run(&event.kind) {
                post_close.push(CrossRunEffect::StartSuccessor { run_id });
            }
            // The release waits for this event to be durable: one buffered
            // behind a started workflow task is written here once that task
            // completes, and only then does the release carry its id.
            if let HistoryEventKind::ChildWorkflowExecutionStarted {
                initiated_event_id, ..
            } = &event.kind
            {
                stage(
                    ctx,
                    &CrossRunEffect::ReleaseChild {
                        initiated_event_id: *initiated_event_id,
                    },
                )?;
            }
        }
        for op in &transition.timer_ops {
            if let TimerOp::Upsert(timer) = op {
                stage(
                    ctx,
                    &TimerFire {
                        timer_id: timer.timer_id.clone(),
                        started_event_id: timer.started_event_id,
                        fire_at_nanos: nanos(timer.fire_at),
                    },
                )?;
            }
        }
        for op in &transition.dispatch_ops {
            match op {
                // An eager start's first task: the kernel scheduled it and then
                // started it for the start's caller in the same transition, and
                // it goes back in the start's response. v1.31.0 writes no
                // transfer task for it (`AddFirstWorkflowTaskScheduled` with
                // `bypassTaskGeneration`, `create_workflow_util.go` @ v1.31.0),
                // so it never reaches a queue.
                DispatchOp::EnqueueWorkflowTask { logical_seq, .. }
                    if state.pending_workflow_task.as_ref().is_some_and(|task| {
                        task.logical_seq == *logical_seq && task.started_event_id.is_some()
                    }) => {}
                // A speculative task (an update's, on a run with no task pending)
                // goes through the same durable dispatch as a normal one, where
                // v1.31.0 adds it to matching directly
                // (`updateworkflow/api.go:218-252` @ v1.31.0). What a client sees
                // is the same: the kernel writes no events for it until it
                // completes with something to keep. Its schedule-to-start
                // deadline, the five seconds v1.31.0 gives a speculative task on
                // the normal queue (`workflow_task_timer.go:14-19` @ v1.31.0) or a
                // sticky task's window, is the kernel's, armed here as a timer.
                // The queue is the one the kernel scheduled the task on: the
                // run's sticky queue for a first attempt while the run is sticky,
                // its normal queue otherwise.
                DispatchOp::EnqueueWorkflowTask {
                    queue, logical_seq, ..
                } => {
                    stage(
                        ctx,
                        &WorkflowTaskDispatch {
                            logical_seq: logical_seq.0,
                            task_queue: queue.task_queue.0.clone(),
                            normal_task_queue: (queue.task_queue != state.task_queue)
                                .then(|| state.task_queue.0.clone()),
                            run_key: state.run_key,
                            last_event_id: state.last_event_id,
                            speculative_timeout: speculative_timeout(transition),
                        },
                    )?;
                    if let Some(task) = &state.pending_workflow_task
                        && task.logical_seq == *logical_seq
                        && task.started_event_id.is_none()
                        && let Some(deadline) = task.schedule_to_start_deadline
                    {
                        stage(
                            ctx,
                            &WorkflowTaskScheduleTimeout {
                                logical_seq: logical_seq.0,
                                fire_at_nanos: nanos(deadline),
                            },
                        )?;
                    }
                }
                DispatchOp::EnqueueActivityTask {
                    activity_id,
                    dispatch_at,
                    ..
                } => {
                    let activity = state.activities.get(activity_id).ok_or_else(|| {
                        ChasmError::Internal(format!("dispatch of unknown activity {activity_id}"))
                    })?;
                    stage_activity(ctx, activity, *dispatch_at, now)?;
                    if activity.attempt == 1
                        && let Some(timeout) = activity.schedule_to_close_timeout
                    {
                        stage(
                            ctx,
                            &ActivityTimeout {
                                activity_id: activity_id.clone(),
                                attempt: activity.attempt,
                                stamp: activity.stamp,
                                kind: TimeoutKind::ScheduleToClose,
                                fire_at_nanos: nanos(deadline_after(
                                    activity.scheduled_at,
                                    timeout,
                                )),
                            },
                        )?;
                    }
                }
                DispatchOp::SignalExternalWorkflow {
                    initiated_event_id, ..
                } => stage(
                    ctx,
                    &CrossRunEffect::SignalExternal {
                        initiated_event_id: *initiated_event_id,
                    },
                )?,
                DispatchOp::RequestCancelExternalWorkflow {
                    initiated_event_id, ..
                } => stage(
                    ctx,
                    &CrossRunEffect::CancelExternal {
                        initiated_event_id: *initiated_event_id,
                    },
                )?,
                DispatchOp::StartChildWorkflow {
                    initiated_event_id, ..
                } => stage(
                    ctx,
                    &CrossRunEffect::StartChild {
                        initiated_event_id: *initiated_event_id,
                    },
                )?,
                // The kernel emits these only as the parent closes, for each
                // started child (`apply_parent_close_policy`).
                DispatchOp::TerminateChild {
                    namespace_id,
                    child_workflow_id,
                    child_run_id,
                    ..
                }
                | DispatchOp::CancelChild {
                    namespace_id,
                    child_workflow_id,
                    child_run_id,
                    ..
                } => post_close.push(CrossRunEffect::ParentClose {
                    namespace_id: *namespace_id,
                    child_workflow_id: child_workflow_id.clone(),
                    child_run_id: *child_run_id,
                    terminate: matches!(op, DispatchOp::TerminateChild { .. }),
                }),
                DispatchOp::ScheduleNexusOperation {
                    operation_id,
                    scheduled_event_id,
                    ..
                } => {
                    let op = state
                        .pending_nexus_operations
                        .get(operation_id)
                        .ok_or_else(|| {
                            ChasmError::Internal(format!(
                                "dispatch of unknown operation {operation_id}"
                            ))
                        })?;
                    stage(
                        ctx,
                        &CrossRunEffect::NexusStart {
                            scheduled_event_id: *scheduled_event_id,
                            attempt: op.attempt,
                        },
                    )?;
                    // The deadlines count from the schedule, so a retry's
                    // dispatch moves none of them; only the first arms one.
                    if op.attempt == 0
                        && let Some(deadline) = nexus_deadline(op)
                    {
                        stage(
                            ctx,
                            &NexusTimeout {
                                scheduled_event_id: *scheduled_event_id,
                                fire_at_nanos: nanos(deadline),
                            },
                        )?;
                    }
                }
                DispatchOp::CancelNexusOperation {
                    operation_id,
                    scheduled_event_id,
                    requested_event_id,
                    ..
                } => {
                    let attempt = state
                        .pending_nexus_operations
                        .get(operation_id)
                        .and_then(|op| op.cancellation.as_ref())
                        .map(|cancel| cancel.attempt)
                        .ok_or_else(|| {
                            ChasmError::Internal(format!(
                                "cancel dispatch of unknown operation {operation_id}"
                            ))
                        })?;
                    stage(
                        ctx,
                        &CrossRunEffect::NexusCancel {
                            scheduled_event_id: *scheduled_event_id,
                            requested_event_id: *requested_event_id,
                            attempt,
                        },
                    )?;
                }
                // The kernel schedules every callback the close fires in the
                // closing transition, one op each; one delivery execution
                // takes them all.
                DispatchOp::DispatchCompletionCallback { .. } => {
                    if !post_close.contains(&CrossRunEffect::DeliverCallbacks) {
                        post_close.push(CrossRunEffect::DeliverCallbacks);
                    }
                }
                // Metrics, counted once the transition commits: an outcome by
                // the request that applied it (`FastPath::apply_unless`), a
                // timeout by the dispatch of the task it schedules
                // ([`WorkflowTaskDispatch::speculative_timeout`]).
                DispatchOp::RecordSpeculativeOutcome { .. }
                | DispatchOp::RecordSpeculativeTimeout { .. } => {}
            }
        }
        if closing {
            post_close.extend(closing_effects(transition));
            let data = self.data_mut()?;
            for effect in &post_close {
                data.post_close.push(
                    postcard::to_allocvec(effect)
                        .map_err(|e| ChasmError::Internal(format!("encode an effect: {e}")))?,
                );
            }
            for effect in &post_close {
                stage(ctx, effect)?;
            }
        } else if !post_close.is_empty() {
            return Err(ChasmError::Internal(format!(
                "work owed after a close, from a transition that does not close: {post_close:?}"
            )));
        }
        ctx.mark_dirty()
    }

    fn stage_workflow_task_timeout(
        &self,
        state: &WorkflowState,
        ctx: &mut dyn MutableContext,
    ) -> Result<(), ChasmError> {
        if let Some(task) = &state.pending_workflow_task
            && let (Some(started_event_id), Some(started_at)) =
                (task.started_event_id, task.started_at)
        {
            stage(
                ctx,
                &WorkflowTaskTimeout {
                    logical_seq: task.logical_seq.0,
                    started_event_id,
                    fire_at_nanos: nanos(deadline_after(started_at, state.workflow_task_timeout)),
                },
            )?;
        }
        Ok(())
    }
}

/// The run's started workflow task, by the incarnation and started event its
/// timeout is fenced on.
fn started_task(state: &WorkflowState) -> Option<(LogicalTaskSeq, i64)> {
    let task = state.pending_workflow_task.as_ref()?;
    Some((task.logical_seq, task.started_event_id?))
}

/// How `command` leaves the run's close-attempt record, if it closes a started
/// workflow task: set by a failure for `UnhandledCommand` (a close command that
/// bounced off events that arrived meanwhile), cleared by any other closure
/// (`workflow_task_state_machine.go:923-925, 1094-1108` @ v1.31.0; the existing
/// runtime's lane applies the same rule). `None` leaves the record as it is.
fn close_attempt_after(command: &Command) -> Option<bool> {
    match command {
        Command::WorkflowTaskFailed(request) => {
            Some(request.failure_cause == WorkflowTaskFailedCause::UnhandledCommand)
        }
        Command::TerminateOnWorkflowTaskFailed(_)
        | Command::WorkflowTaskCompleted(_)
        | Command::WorkflowTaskCompletedWithCron { .. }
        | Command::WorkflowTaskCompletedWithRetry { .. } => Some(false),
        Command::WorkflowTaskTimedOut(request) => {
            (request.timeout_type == WorkflowTaskTimeoutType::StartToClose).then_some(false)
        }
        _ => None,
    }
}

/// Arm a new run's execution and run timeouts, at the deadlines v1.31.0 sets
/// when it writes the started event (`task_generator.go`
/// `GenerateWorkflowStartTasks` @ v1.31.0): the execution timeout from the first
/// run's start, the run timeout from when the run begins executing, after any
/// start delay. The existing runtime computes the same deadlines
/// (`tokeira-runtime`, `timeout.rs`).
fn stage_run_timeouts(
    state: &WorkflowState,
    ctx: &mut dyn MutableContext,
) -> Result<(), ChasmError> {
    if let Some(timeout) = state.workflow_execution_timeout {
        let anchor = state.first_run_started_at.unwrap_or(state.started_at);
        stage(
            ctx,
            &RunTimeout {
                execution: true,
                fire_at_nanos: nanos(deadline_after(anchor, timeout)),
            },
        )?;
    }
    if let Some(timeout) = state.workflow_run_timeout {
        let anchor = deadline_after(
            state.started_at,
            state.workflow_start_delay.unwrap_or(Duration::ZERO),
        );
        stage(
            ctx,
            &RunTimeout {
                execution: false,
                fire_at_nanos: nanos(deadline_after(anchor, timeout)),
            },
        )?;
    }
    Ok(())
}

/// Stage an activity attempt's dispatch: now if due, else a pure task at its time.
fn stage_activity(
    ctx: &mut dyn MutableContext,
    activity: &ActivityState,
    dispatch_at: OffsetDateTime,
    now: OffsetDateTime,
) -> Result<(), ChasmError> {
    if dispatch_at <= now {
        stage(ctx, &ActivityDispatch::of(activity))?;
    } else {
        stage(
            ctx,
            &ActivityRetryDue {
                activity_id: activity.activity_id.clone(),
                attempt: activity.attempt,
                stamp: activity.stamp,
                fire_at_nanos: nanos(dispatch_at),
            },
        )?;
    }
    // Every attempt gets its own schedule-to-start deadline, from the time the
    // attempt is scheduled for (after any backoff), as v1.31.0 arms one per
    // attempt from `ScheduledTime` (`getActivityScheduleToStartTimeout`,
    // timer_sequence.go:228-258 @ v1.31.0).
    if let Some(deadline) = schedule_to_start_deadline(activity) {
        stage(
            ctx,
            &ActivityTimeout {
                activity_id: activity.activity_id.clone(),
                attempt: activity.attempt,
                stamp: activity.stamp,
                kind: TimeoutKind::ScheduleToStart,
                fire_at_nanos: nanos(deadline),
            },
        )?;
    }
    Ok(())
}

/// The current attempt's schedule-to-start deadline, if it has one.
fn schedule_to_start_deadline(activity: &ActivityState) -> Option<OffsetDateTime> {
    activity
        .schedule_to_start_timeout
        .filter(|timeout| timeout.is_positive())
        .map(|timeout| {
            deadline_after(
                activity
                    .current_attempt_scheduled_at
                    .unwrap_or(activity.scheduled_at),
                timeout,
            )
        })
}

/// The timeout an attempt resolves with when the deadline `t` fires. Deadlines
/// that fall together fire in timeout-type order (`TimerSequenceIDs.Less`,
/// timer_sequence.go:394-420 @ v1.31.0), and the first resolves the attempt; the
/// engine gives no such order to tasks due at the same instant. So a
/// schedule-to-close deadline that the attempt's start-to-close or
/// schedule-to-start deadline has reached resolves as that one. The common case
/// is an activity with only a schedule-to-close timeout: its schedule-to-start
/// timeout defaults to the same, and an attempt that never starts times out as
/// ScheduleToStart.
fn fired_kind(t: &ActivityTimeout, activity: &ActivityState) -> TimeoutKind {
    if t.kind != TimeoutKind::ScheduleToClose {
        return t.kind;
    }
    let reached = |deadline: Option<OffsetDateTime>| {
        deadline.is_some_and(|deadline| nanos(deadline) <= t.fire_at_nanos)
    };
    match activity.started_at {
        Some(started)
            if reached(
                activity
                    .start_to_close_timeout
                    .filter(|timeout| timeout.is_positive())
                    .map(|timeout| deadline_after(started, timeout)),
            ) =>
        {
            TimeoutKind::StartToClose
        }
        None if reached(schedule_to_start_deadline(activity)) => TimeoutKind::ScheduleToStart,
        _ => TimeoutKind::ScheduleToClose,
    }
}

enum Retry {
    Again { attempt: u32, backoff: Duration },
    No(RetryState),
}

/// The runtime's retry decision (`runtime/activity.rs`, `activity_retry_decision`),
/// minus pause rules: with no pause, an exhausted budget is terminal.
fn retry_decision(
    activity: &ActivityState,
    failure: &ActivityFailure,
    now: OffsetDateTime,
) -> Retry {
    let Some(policy) = activity.retry_policy.as_ref() else {
        return Retry::No(RetryState::RetryPolicyNotSet);
    };
    if activity.cancel_requested {
        return Retry::No(RetryState::CancelRequested);
    }
    // `ActivityFailure::is_schedule_timeout` is crate-private to the runtime.
    if matches!(failure, ActivityFailure::Timeout(kind) if *kind == 2 || *kind == 3) {
        return Retry::No(RetryState::Timeout);
    }
    let expiration = activity
        .schedule_to_close_timeout
        .filter(|timeout| !timeout.is_zero())
        .map(|timeout| deadline_after(activity.scheduled_at, timeout));
    match evaluate_activity_retry(policy, activity.attempt, failure, now, expiration) {
        RetryDecision::Retry {
            next_attempt,
            backoff,
        } => Retry::Again {
            attempt: next_attempt,
            backoff,
        },
        RetryDecision::Exhausted { reason } => Retry::No(match reason {
            RetryExhaustedReason::NonRetryableFailure => RetryState::NonRetryableFailure,
            RetryExhaustedReason::MaximumAttemptsReached => RetryState::MaximumAttemptsReached,
            RetryExhaustedReason::Timeout => RetryState::Timeout,
        }),
    }
}

impl WorkflowRun {
    /// The CHASM lifecycle, read from the stored code without decoding the state.
    ///
    /// It closes with the run. The engine accepts nothing more on a closed root,
    /// so work a close leaves owed to other runs (a successor to start, ...) is
    /// staged by the close itself and carried out by the backend after it
    /// commits, never recorded back here; see the backend's `cross_run` module.
    pub fn lifecycle(&self) -> LifecycleState {
        match self.data.value().map_or(0, |d| d.lifecycle) {
            0 => LifecycleState::Running,
            1 => LifecycleState::Completed,
            _ => LifecycleState::Failed,
        }
    }
}

impl Lifecycle for WorkflowRun {
    fn lifecycle_state(&self, _ctx: &dyn Context) -> LifecycleState {
        self.lifecycle()
    }
}

impl EngineComponent for WorkflowRun {
    fn from_data(data: WorkflowData) -> Self {
        Self {
            data: Field::with_value(data),
            meta: ContextMetadata::default(),
        }
    }

    fn into_data(self) -> WorkflowData {
        self.data.into_value().unwrap_or_default()
    }
}

impl RootComponent for WorkflowRun {
    // A run is terminated through the kernel's `Terminate` command
    // (`FastPath::terminate`), which writes v1.31.0's history for it. The
    // engine's generic hook carries only a reason, with no identity, details or
    // request, so it could not write that history, and nothing on the fast path
    // calls it.
    fn terminate(
        &mut self,
        _ctx: &mut dyn MutableContext,
        _reason: &TerminateReason,
    ) -> Result<(), ChasmError> {
        Err(ChasmError::Unsupported(
            "a fast-path run is terminated through its kernel command, not the engine's \
             terminate"
                .into(),
        ))
    }

    fn context_metadata(&self) -> &ContextMetadata {
        &self.meta
    }
}

// A run's visibility record is built from its kernel state by the fast path's
// writer (`crate::visibility`), with the existing path's own image builder, so the
// component's CHASM search attributes stay empty.
impl SearchAttributeProvider for WorkflowRun {
    fn search_attributes(&self) -> SearchAttributes {
        Vec::new()
    }
}

// The engine hands a component's snapshot to its visibility hook after every
// commit, and only when there is one. The fast path's hook takes it as the note
// that the run committed (`crate::visibility::DirtyRuns`) and ignores its fields,
// so the snapshot is empty: building a real one here would decode the run's state
// on every request for nothing.
impl VisibilityContributor for WorkflowRun {
    fn visibility_snapshot(&self) -> Option<VisibilitySnapshot> {
        Some(VisibilitySnapshot {
            status_keyword: String::new(),
            lifecycle_state: self.lifecycle(),
            execution_type: None,
            task_queue: None,
            start_time_unix_nanos: None,
            close_time_unix_nanos: None,
            search_attributes: Default::default(),
            memo: Default::default(),
        })
    }
}

macro_rules! postcard_task {
    ($task:ty, $kind:expr, $fqn:literal, $fire_at:expr) => {
        impl Task for $task {
            const KIND: TaskKind = $kind;
            const FQN: &'static str = $fqn;

            fn encode(&self) -> Result<Vec<u8>, ChasmError> {
                postcard::to_allocvec(self)
                    .map_err(|e| ChasmError::Internal(format!("encode {}: {e}", Self::FQN)))
            }

            fn decode(bytes: &[u8]) -> Result<Self, ChasmError> {
                postcard::from_bytes(bytes)
                    .map_err(|e| ChasmError::Validation(format!("decode {}: {e}", Self::FQN)))
            }

            fn fire_at(&self) -> Option<i64> {
                let fire_at: fn(&Self) -> Option<i64> = $fire_at;
                fire_at(self)
            }
        }
    };
}
pub(crate) use postcard_task;

/// Hand a scheduled workflow task to matching.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorkflowTaskDispatch {
    /// The task's logical sequence.
    pub logical_seq: u64,
    /// The task queue it goes to.
    pub task_queue: String,
    /// The run's normal task queue, set only when `task_queue` is its sticky
    /// queue: where the task goes instead when no worker polls the sticky one.
    pub normal_task_queue: Option<String>,
    /// The run, so the dispatcher can wake history long-polls without a read.
    pub run_key: RunKey,
    /// The run's last event when the task was scheduled. A transition a pure
    /// task drives (a timer firing, a timeout) appends events outside any
    /// request, and this dispatch is the one effect every such transition that
    /// changes what a worker sees produces.
    pub last_event_id: i64,
    /// Set when the transition that scheduled this task applied a speculative
    /// task's timeout: `Some(true)` for start-to-close, `Some(false)` for
    /// schedule-to-start. The dispatch's executor counts the timeout's metrics
    /// once the transition has committed, as the existing runtime's publisher
    /// counts `DispatchOp::RecordSpeculativeTimeout`. Either timeout schedules
    /// the next task (`executeWorkflowTaskTimeoutTask`,
    /// `timer_queue_active_task_executor.go:422-459` @ v1.31.0), so this
    /// dispatch is there to carry it; the timer itself is a pure task, whose
    /// commit nothing outside the engine observes.
    pub speculative_timeout: Option<bool>,
}
postcard_task!(
    WorkflowTaskDispatch,
    TaskKind::SideEffect,
    "fastpath.workflow_task_dispatch",
    |_| None
);

/// Which speculative timeout, if any, `transition` applied
/// ([`WorkflowTaskDispatch::speculative_timeout`]).
fn speculative_timeout(transition: &Transition) -> Option<bool> {
    transition.dispatch_ops.iter().find_map(|op| match op {
        DispatchOp::RecordSpeculativeTimeout { start_to_close, .. } => Some(*start_to_close),
        _ => None,
    })
}

/// Hand a scheduled activity attempt to matching.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ActivityDispatch {
    /// The activity.
    pub activity_id: String,
    /// The attempt.
    pub attempt: u32,
    /// The attempt's stamp.
    pub stamp: u64,
    /// The task queue it goes to.
    pub task_queue: String,
}
postcard_task!(
    ActivityDispatch,
    TaskKind::SideEffect,
    "fastpath.activity_dispatch",
    |_| None
);

/// Work outside this run that a kernel effect of this run calls for, on another
/// run or on a Nexus endpoint, carried out after the commit by the backend's
/// cross-run executor.
///
/// v1.31.0 carries each of these out as a transfer task (or, for Nexus, an
/// outbound invocation task) of the source run, asynchronously, retrying
/// transient failures, and records the outcome on the source with a second
/// transition (`transfer_queue_active_task_executor.go`,
/// `components/nexusoperations/executors.go` @ v1.31.0). The task names only
/// what identifies the work; the executor reads everything else from the
/// source's state and history, as the transfer task reads it from mutable state
/// and the initiated event. Variants are only ever appended: the payload is
/// postcard, which encodes a variant by its index.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum CrossRunEffect {
    /// Signal the workflow a `SignalExternalWorkflowExecutionInitiated` event
    /// names, then record `ExternalWorkflowExecutionSignaled` or
    /// `SignalExternalWorkflowExecutionFailed` on this run.
    SignalExternal {
        /// The initiated event.
        initiated_event_id: i64,
    },
    /// Request cancellation of the workflow a
    /// `RequestCancelExternalWorkflowExecutionInitiated` event names, then record
    /// the outcome on this run.
    CancelExternal {
        /// The initiated event.
        initiated_event_id: i64,
    },
    /// Start the run this closed run continued as: a continue-as-new's
    /// successor, or the next run of a retry or cron chain. v1.31.0 creates it
    /// in the close's own transaction (`workflow_task_completed_handler.go`
    /// `handleCommandContinueAsNewWorkflow`, `handleRetry`, `handleCron` @
    /// v1.31.0); here it starts right after the close commits. The engine never delivers a closed run's tasks
    /// again, so this one stays in the closed run's outbox, inert; the backend's
    /// `cross_run` module covers a start the close's delivery did not finish.
    StartSuccessor {
        /// The successor's run id, from the close event.
        run_id: RunId,
    },
    /// Start the child a `StartChildWorkflowExecutionInitiated` event asks for,
    /// then record `ChildWorkflowExecutionStarted` or
    /// `StartChildWorkflowExecutionFailed` on this run (v1.31.0's
    /// `processStartChildExecution`, `transfer_queue_active_task_executor.go:
    /// 767-1000` @ v1.31.0). Owed while the run is open and the child is
    /// neither started nor failed; a closed parent's unstarted child is never
    /// started (:816-834 there).
    StartChild {
        /// The initiated event.
        initiated_event_id: i64,
    },
    /// Let a started child's first workflow task be scheduled. v1.31.0 creates
    /// it only once the parent has recorded `ChildWorkflowExecutionStarted`
    /// (`createFirstWorkflowTask`, :838-860 there); the kernel holds the child
    /// behind a gate until then. Owed while this run holds the release; after
    /// the close only for an `ABANDON` child, the one case v1.31.0 still
    /// releases for a closed parent.
    ReleaseChild {
        /// The child's initiated event.
        initiated_event_id: i64,
    },
    /// Report this closed child's outcome to its parent: the last run of a
    /// child's chain owes it (`processCloseExecution`, :347-483 there).
    ChildResult,
    /// Apply a child's parent close policy once this run closed
    /// (`processParentClosePolicy`, :1779-1900 there).
    ParentClose {
        /// The child's namespace.
        namespace_id: NamespaceId,
        /// The child's workflow id.
        child_workflow_id: WorkflowId,
        /// The child's first run: the policy applies to whichever run of its
        /// chain is current.
        child_run_id: RunId,
        /// Terminate the child; otherwise request its cancellation.
        terminate: bool,
    },
    /// Call attempt `attempt` of the Nexus operation scheduled at
    /// `scheduled_event_id` and record its outcome (`executeInvocationTask`,
    /// `components/nexusoperations/executors.go` @ v1.31.0). Owed while the
    /// operation is unstarted, not backing off, and at that attempt, the same
    /// fence v1.31.0's `InvocationTask.Validate` applies (`tasks.go` there).
    NexusStart {
        /// The operation's scheduled event.
        scheduled_event_id: i64,
        /// The attempt this call is (the kernel's count of earlier attempts).
        attempt: u32,
    },
    /// Deliver attempt `attempt` of the cancellation requested at
    /// `requested_event_id` to the started Nexus operation scheduled at
    /// `scheduled_event_id` (`executeCancelationTask`, there). Owed while that
    /// cancellation is scheduled and at that attempt.
    NexusCancel {
        /// The operation's scheduled event.
        scheduled_event_id: i64,
        /// The cancel request's event.
        requested_event_id: i64,
        /// The attempt this delivery is.
        attempt: u32,
    },
    /// Create the execution that delivers the closed run's completion
    /// callbacks ([`crate::callback`]). Owed by a closed run; done once that
    /// execution exists, which a repeat of its creation finds.
    DeliverCallbacks,
}
postcard_task!(
    CrossRunEffect,
    TaskKind::SideEffect,
    "fastpath.cross_run",
    |_| None
);

impl ActivityDispatch {
    fn of(activity: &ActivityState) -> Self {
        Self {
            activity_id: activity.activity_id.clone(),
            attempt: activity.attempt,
            stamp: activity.stamp,
            task_queue: activity.task_queue.0.clone(),
        }
    }
}

/// A user timer's deadline.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TimerFire {
    /// The timer.
    pub timer_id: String,
    /// The event that started it.
    pub started_event_id: i64,
    /// When it fires.
    pub fire_at_nanos: i64,
}
postcard_task!(TimerFire, TaskKind::Pure, "fastpath.timer_fire", |t| Some(
    t.fire_at_nanos
));

/// A retried activity attempt becoming dispatchable after its backoff.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ActivityRetryDue {
    /// The activity.
    pub activity_id: String,
    /// The new attempt.
    pub attempt: u32,
    /// The new attempt's stamp.
    pub stamp: u64,
    /// When it becomes dispatchable.
    pub fire_at_nanos: i64,
}
postcard_task!(
    ActivityRetryDue,
    TaskKind::Pure,
    "fastpath.activity_retry_due",
    |t| Some(t.fire_at_nanos)
);

/// A started workflow task's start-to-close deadline.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorkflowTaskTimeout {
    /// The task's logical sequence.
    pub logical_seq: u64,
    /// Its started event.
    pub started_event_id: i64,
    /// The deadline.
    pub fire_at_nanos: i64,
}
postcard_task!(
    WorkflowTaskTimeout,
    TaskKind::Pure,
    "fastpath.workflow_task_timeout",
    |t| Some(t.fire_at_nanos)
);

/// An unstarted workflow task's schedule-to-start deadline: a speculative task's
/// five seconds on the normal queue, or a sticky task's window.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorkflowTaskScheduleTimeout {
    /// The task's logical sequence.
    pub logical_seq: u64,
    /// The deadline.
    pub fire_at_nanos: i64,
}
postcard_task!(
    WorkflowTaskScheduleTimeout,
    TaskKind::Pure,
    "fastpath.workflow_task_schedule_timeout",
    |t| Some(t.fire_at_nanos)
);

/// A run's execution or run timeout.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RunTimeout {
    /// The execution timeout, else the run timeout.
    pub execution: bool,
    /// The deadline.
    pub fire_at_nanos: i64,
}
postcard_task!(
    RunTimeout,
    TaskKind::Pure,
    "fastpath.run_timeout",
    |t| Some(t.fire_at_nanos)
);

/// Which activity timeout a deadline is.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum TimeoutKind {
    /// Start-to-close: one attempt ran too long.
    StartToClose,
    /// Schedule-to-start: one attempt waited too long for a worker.
    ScheduleToStart,
    /// Schedule-to-close: the whole activity, across attempts, ran too long.
    ScheduleToClose,
    /// Heartbeat: a started attempt went too long without a heartbeat.
    Heartbeat,
}

impl TimeoutKind {
    /// The proto `TimeoutType` value.
    fn proto(self) -> i32 {
        match self {
            Self::StartToClose => 1,
            Self::ScheduleToStart => 2,
            Self::ScheduleToClose => 3,
            Self::Heartbeat => 4,
        }
    }

    /// The enum-name form v1.31.0 puts in failure messages
    /// (`enumspb.TimeoutType.String()`, api-go v1.62.8).
    fn name(self) -> &'static str {
        match self {
            Self::StartToClose => "StartToClose",
            Self::ScheduleToStart => "ScheduleToStart",
            Self::ScheduleToClose => "ScheduleToClose",
            Self::Heartbeat => "Heartbeat",
        }
    }

    /// The failure an attempt that timed out and will be retried keeps as its
    /// last failure: `"activity <Type> timeout"`
    /// (`common.FailureReasonActivityTimeout`, `common/util.go:95 @ v1.31.0`).
    /// No heartbeat details: v1.31.0 adds those to the terminal failure only
    /// (`timer_queue_active_task_executor.go:341 @ v1.31.0`).
    fn retry_failure(self) -> Payload {
        failure::timeout_failure(
            format!("activity {} timeout", self.name()),
            self.proto(),
            None,
            None,
        )
    }

    /// The failure on the `ActivityTaskTimedOut` event when retries are over
    /// (`processSingleActivityTimeoutTask`,
    /// `timer_queue_active_task_executor.go:307-345 @ v1.31.0`). When the retry
    /// state is TIMEOUT there was no time for another attempt, and the failure
    /// becomes a ScheduleToClose one with v1.31.0's "not enough time" message,
    /// except for a ScheduleToStart timeout, which is never retried and keeps
    /// its own failure (`:311` there).
    /// The last heartbeat details ride along, and the previous attempt's
    /// failure is the cause, since this timeout never replaced it
    /// (`AddActivityTaskTimedOutEvent`, `mutable_state_impl.go:4327 @ v1.31.0`).
    fn terminal_failure(
        self,
        retry_state: &RetryState,
        activity: &ActivityState,
    ) -> (&'static str, Payload) {
        let (kind, message) =
            if *retry_state == RetryState::Timeout && self != Self::ScheduleToStart {
                (
                    Self::ScheduleToClose,
                    "Not enough time to schedule next retry before activity ScheduleToClose \
                 timeout, giving up retrying"
                        .to_owned(),
                )
            } else {
                (self, format!("activity {} timeout", self.name()))
            };
        (
            kind.name(),
            failure::timeout_failure(
                message,
                kind.proto(),
                activity.heartbeat_details.as_ref(),
                activity.last_failure.as_ref(),
            ),
        )
    }
}

/// When a started attempt's heartbeat deadline falls, if it has a heartbeat
/// timeout: its heartbeat timeout after the later of its start and its latest
/// heartbeat. A heartbeat kept from an earlier attempt cannot move the deadline
/// before this attempt's start (`evaluate_activity_timeout`,
/// `tokeira-runtime` `activity_timeout.rs`; `timer_sequence.go @ v1.31.0`).
fn heartbeat_deadline(activity: &ActivityState) -> Option<OffsetDateTime> {
    let started = activity.started_at?;
    let timeout = activity
        .heartbeat_timeout
        .filter(|timeout| *timeout > Duration::ZERO)?;
    let anchor = activity.last_heartbeat_at.unwrap_or(started).max(started);
    Some(deadline_after(anchor, timeout))
}

/// An activity's timeout deadline.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ActivityTimeout {
    /// The activity.
    pub activity_id: String,
    /// The attempt it was set for (schedule-to-close spans attempts).
    pub attempt: u32,
    /// That attempt's stamp.
    pub stamp: u64,
    /// Which timeout.
    pub kind: TimeoutKind,
    /// The deadline.
    pub fire_at_nanos: i64,
}
postcard_task!(
    ActivityTimeout,
    TaskKind::Pure,
    "fastpath.activity_timeout",
    |t| Some(t.fire_at_nanos)
);

/// The run's state while it is open. Every task a run holds is for an open run:
/// a close ends its workflow tasks, activities and timers, and v1.31.0 skips the
/// transfer tasks of a closed source (`transfer_queue_active_task_executor.go:501-503,
/// 644-647` @ v1.31.0). So every validator starts here, and the close's own
/// commit drops them all.
fn current_state(c: &WorkflowRun) -> Option<WorkflowState> {
    c.state().ok().flatten().filter(WorkflowState::is_open)
}

/// Whether the child initiated at `initiated_event_id` is pending and not yet
/// started: neither `ChildWorkflowExecutionStarted` nor
/// `StartChildWorkflowExecutionFailed` is recorded.
fn unstarted_child(state: &WorkflowState, initiated_event_id: i64) -> bool {
    state
        .children
        .values()
        .any(|child| child.initiated_event_id == initiated_event_id && child.child_run_id.is_none())
}

/// The pending Nexus operation scheduled at `scheduled_event_id`. The kernel
/// keys them by operation id; tasks name the scheduled event, which is unique
/// to one operation for the run's life.
pub(crate) fn pending_nexus(
    state: &WorkflowState,
    scheduled_event_id: i64,
) -> Option<&PendingNexusOperation> {
    state
        .pending_nexus_operations
        .values()
        .find(|op| op.scheduled_event_id == scheduled_event_id)
}

/// A pending Nexus operation's earliest deadline still to come, under the
/// rules [`evaluate_nexus_timeout`] applies: schedule-to-close from the
/// schedule, schedule-to-start from the schedule until it starts,
/// start-to-close from its start; an unset or zero timeout has no deadline.
fn nexus_deadline(op: &PendingNexusOperation) -> Option<OffsetDateTime> {
    let set = |timeout: Option<Duration>| timeout.filter(|timeout| !timeout.is_zero());
    [
        set(op.schedule_to_close_timeout).map(|t| deadline_after(op.scheduled_at, t)),
        set(op.schedule_to_start_timeout)
            .filter(|_| !op.started)
            .map(|t| deadline_after(op.scheduled_at, t)),
        op.started_at
            .zip(set(op.start_to_close_timeout))
            .map(|(started, t)| deadline_after(started, t)),
    ]
    .into_iter()
    .flatten()
    .min()
}

/// What a closing transition leaves owed beyond the kernel's own effects: the
/// release of each started `ABANDON` child (the kernel keeps only those
/// releases at the close, `apply_parent_close_policy`), and, for the last run
/// of a child's chain, its result to the parent. The existing runtime derives
/// the same obligations from a close (`tokeira-storage`, `outbound.rs`).
fn closing_effects(transition: &Transition) -> Vec<CrossRunEffect> {
    let state = &transition.next_state;
    let mut effects: Vec<CrossRunEffect> = state
        .outbound
        .iter()
        .flat_map(|outbound| outbound.child_releases.values())
        .filter(|release| {
            release.parent_close_policy == ParentClosePolicy::Abandon
                && release.parent_started_event_id.is_some()
        })
        .map(|release| CrossRunEffect::ReleaseChild {
            initiated_event_id: release.initiating_event,
        })
        .collect();
    let continues = transition
        .history_events
        .iter()
        .rev()
        .find_map(|event| child::continues(&event.kind));
    if state.parent_run_key.is_some() && continues == Some(false) {
        effects.push(CrossRunEffect::ChildResult);
    }
    effects
}

pub(crate) fn validity(keep: bool) -> TaskValidity {
    if keep {
        TaskValidity::Valid
    } else {
        TaskValidity::Drop
    }
}

/// Apply a kernel command from a pure task. A kernel rejection of a task CHASM
/// kept valid is the two opinions disagreeing: count it and drop the task.
fn apply_from_task(
    c: &mut WorkflowRun,
    command: Command,
    ctx: &mut dyn MutableContext,
    task: &str,
) -> Result<(), ChasmError> {
    match c.apply(command, ctx) {
        Ok(_) => Ok(()),
        Err(WorkflowError::Rejected(reject)) => {
            STALENESS_DISAGREEMENTS.fetch_add(1, Ordering::Relaxed);
            tracing::warn!(task, ?reject, "the kernel rejected a task CHASM kept valid");
            Ok(())
        }
        Err(WorkflowError::Chasm(error)) => Err(error),
    }
}

/// Side-effect dispatch handlers: matching consumes the tasks; outcomes come back
/// as requests (a worker's poll and response), not as task outcomes.
#[derive(Debug, Clone, Copy, Default)]
pub struct WorkflowTaskDispatchHandler;

impl SideEffectTaskHandler for WorkflowTaskDispatchHandler {
    type Component = WorkflowRun;
    type Task = WorkflowTaskDispatch;

    fn validate(&self, c: &WorkflowRun, t: &WorkflowTaskDispatch, _: &dyn Context) -> TaskValidity {
        validity(current_state(c).is_some_and(|s| {
            s.pending_workflow_task.as_ref().is_some_and(|p| {
                p.logical_seq == LogicalTaskSeq(t.logical_seq) && p.started_event_id.is_none()
            })
        }))
    }

    fn on_outcome(
        &self,
        _: &mut WorkflowRun,
        _: &WorkflowTaskDispatch,
        _: &TaskOutcome,
        _: &mut dyn MutableContext,
    ) -> Result<(), ChasmError> {
        Err(ChasmError::Unsupported(
            "a workflow task's outcome arrives as a worker request".into(),
        ))
    }
}

/// See [`WorkflowTaskDispatchHandler`].
#[derive(Debug, Clone, Copy, Default)]
pub struct ActivityDispatchHandler;

fn attempt_waiting(s: &WorkflowState, activity_id: &str, attempt: u32, stamp: u64) -> bool {
    s.activities
        .get(activity_id)
        .is_some_and(|a| a.attempt == attempt && a.stamp == stamp && a.started_event_id.is_none())
}

impl SideEffectTaskHandler for ActivityDispatchHandler {
    type Component = WorkflowRun;
    type Task = ActivityDispatch;

    fn validate(&self, c: &WorkflowRun, t: &ActivityDispatch, _: &dyn Context) -> TaskValidity {
        validity(
            current_state(c)
                .is_some_and(|s| attempt_waiting(&s, &t.activity_id, t.attempt, t.stamp)),
        )
    }

    fn on_outcome(
        &self,
        _: &mut WorkflowRun,
        _: &ActivityDispatch,
        _: &TaskOutcome,
        _: &mut dyn MutableContext,
    ) -> Result<(), ChasmError> {
        Err(ChasmError::Unsupported(
            "an activity's outcome arrives as a worker request".into(),
        ))
    }
}

/// Holds a [`CrossRunEffect`] while the work is still owed.
///
/// For an open run the executor records the outcome with an ordinary kernel
/// command on this run (`ExternalSignalResolvedV2`, `ChildStartConfirmed`,
/// ...), which removes the pending entry the validator looks for, so that same
/// commit drops the task. A duplicate delivery (a restart's rebuild racing a
/// retry) finds the entry gone, or the kernel refuses the second resolution,
/// and does nothing. A closed run's effects stay valid while its post-close
/// list names them, which is for good: the engine never delivers a closed
/// run's tasks again, so they sit inert, and the backend finishes any a crash
/// cut off when it opens.
#[derive(Debug, Clone, Copy, Default)]
pub struct CrossRunHandler;

impl SideEffectTaskHandler for CrossRunHandler {
    type Component = WorkflowRun;
    type Task = CrossRunEffect;

    fn validate(&self, c: &WorkflowRun, t: &CrossRunEffect, _: &dyn Context) -> TaskValidity {
        validity(c.owes(t))
    }

    fn on_outcome(
        &self,
        _: &mut WorkflowRun,
        _: &CrossRunEffect,
        _: &TaskOutcome,
        _: &mut dyn MutableContext,
    ) -> Result<(), ChasmError> {
        Err(ChasmError::Unsupported(
            "a cross-run effect's outcome arrives as a kernel command".into(),
        ))
    }
}

/// Fires a user timer.
#[derive(Debug, Clone, Copy, Default)]
pub struct TimerFireHandler;

impl PureTaskHandler for TimerFireHandler {
    type Component = WorkflowRun;
    type Task = TimerFire;

    fn validate(&self, c: &WorkflowRun, t: &TimerFire, _: &dyn Context) -> TaskValidity {
        validity(current_state(c).is_some_and(|s| {
            s.timers
                .get(&t.timer_id)
                .is_some_and(|timer| timer.started_event_id == t.started_event_id)
        }))
    }

    fn execute(
        &self,
        c: &mut WorkflowRun,
        t: &TimerFire,
        ctx: &mut dyn MutableContext,
    ) -> Result<(), ChasmError> {
        let fired_at = at(ctx.now_unix_nanos());
        // The kernel keeps a delayed first workflow task (a start delay, or the
        // backoff v1.31.0 puts between continue-as-new runs) as a timer, but it
        // is a workflow backoff timer, which schedules the first task and
        // records no `TimerFired` (`executeWorkflowBackoffTimerTask` vs
        // `executeUserTimerTimeoutTask`, timer_queue_active_task_executor.go:137,
        // 462 @ v1.31.0). The existing runtime makes the same split
        // (`scanner.rs`, `command_for_due_timer`).
        let command = if t.timer_id == WORKFLOW_START_DELAY_TIMER_ID {
            Command::WorkflowStartDelayElapsed(WorkflowStartDelayElapsedRequest { fired_at })
        } else {
            Command::TimerDue(TimerDueRequest {
                timer_id: t.timer_id.clone(),
                fired_at,
            })
        };
        apply_from_task(c, command, ctx, TimerFire::FQN)
    }
}

/// A pending Nexus operation's next deadline.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct NexusTimeout {
    /// The operation's scheduled event.
    pub scheduled_event_id: i64,
    /// The deadline.
    pub fire_at_nanos: i64,
}
postcard_task!(
    NexusTimeout,
    TaskKind::Pure,
    "fastpath.nexus_timeout",
    |t| { Some(t.fire_at_nanos) }
);

/// The end of a Nexus call's backoff: the operation's next attempt is due.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct NexusRetryDue {
    /// The operation's scheduled event.
    pub scheduled_event_id: i64,
    /// The attempt count the backoff followed.
    pub attempt: u32,
    /// When the next attempt is due.
    pub fire_at_nanos: i64,
}
postcard_task!(
    NexusRetryDue,
    TaskKind::Pure,
    "fastpath.nexus_retry_due",
    |t| { Some(t.fire_at_nanos) }
);

/// The end of a Nexus cancellation's backoff: its next delivery is due.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct NexusCancelRetryDue {
    /// The operation's scheduled event.
    pub scheduled_event_id: i64,
    /// The cancel request's event.
    pub requested_event_id: i64,
    /// The attempt count the backoff followed.
    pub attempt: u32,
    /// When the next delivery is due.
    pub fire_at_nanos: i64,
}
postcard_task!(
    NexusCancelRetryDue,
    TaskKind::Pure,
    "fastpath.nexus_cancel_retry_due",
    |t| Some(t.fire_at_nanos)
);

/// Times out a pending Nexus operation whose deadline passed, or re-arms at
/// its next deadline when none has (one armed at schedule-to-start, say, for
/// an operation that has started since). v1.31.0 checks the same deadlines
/// when its timeout task fires (`components/nexusoperations/executors.go`
/// @ v1.31.0); the existing runtime's scanner uses the same evaluation.
#[derive(Debug, Clone, Copy, Default)]
pub struct NexusTimeoutHandler;

impl PureTaskHandler for NexusTimeoutHandler {
    type Component = WorkflowRun;
    type Task = NexusTimeout;

    fn validate(&self, c: &WorkflowRun, t: &NexusTimeout, _: &dyn Context) -> TaskValidity {
        validity(
            current_state(c).is_some_and(|s| pending_nexus(&s, t.scheduled_event_id).is_some()),
        )
    }

    fn execute(
        &self,
        c: &mut WorkflowRun,
        t: &NexusTimeout,
        ctx: &mut dyn MutableContext,
    ) -> Result<(), ChasmError> {
        let now = at(ctx.now_unix_nanos());
        let state = c.state()?.ok_or(ChasmError::ExecutionNotFound)?;
        let Some(op) = pending_nexus(&state, t.scheduled_event_id).cloned() else {
            return Ok(());
        };
        match evaluate_nexus_timeout(&op, now) {
            Some(timeout_type) => apply_from_task(
                c,
                Command::NexusOperationResolved(NexusOperationResolvedRequest {
                    // A timeout ends the operation whatever attempt is in
                    // flight (the kernel's fence applies to call outcomes).
                    expected_attempt: None,
                    operation_id: op.operation_id,
                    scheduled_event_id: op.scheduled_event_id,
                    resolution: NexusResolution::TimedOut { timeout_type },
                    now,
                }),
                ctx,
                NexusTimeout::FQN,
            ),
            None => {
                if let Some(deadline) = nexus_deadline(&op) {
                    stage(
                        ctx,
                        &NexusTimeout {
                            scheduled_event_id: t.scheduled_event_id,
                            fire_at_nanos: nanos(deadline),
                        },
                    )?;
                }
                ctx.mark_dirty()
            }
        }
    }
}

/// Dispatches a Nexus operation's next attempt once its backoff ends: the
/// kernel's retry clears the backoff and dispatches the call again.
#[derive(Debug, Clone, Copy, Default)]
pub struct NexusRetryDueHandler;

impl PureTaskHandler for NexusRetryDueHandler {
    type Component = WorkflowRun;
    type Task = NexusRetryDue;

    fn validate(&self, c: &WorkflowRun, t: &NexusRetryDue, _: &dyn Context) -> TaskValidity {
        validity(current_state(c).is_some_and(|s| {
            pending_nexus(&s, t.scheduled_event_id)
                .is_some_and(|op| op.attempt == t.attempt && op.next_attempt_at.is_some())
        }))
    }

    fn execute(
        &self,
        c: &mut WorkflowRun,
        t: &NexusRetryDue,
        ctx: &mut dyn MutableContext,
    ) -> Result<(), ChasmError> {
        let now = at(ctx.now_unix_nanos());
        let state = c.state()?.ok_or(ChasmError::ExecutionNotFound)?;
        let Some(op) = pending_nexus(&state, t.scheduled_event_id) else {
            return Ok(());
        };
        let command = Command::NexusOperationRetry(NexusOperationRetryRequest {
            operation_id: op.operation_id.clone(),
            scheduled_event_id: op.scheduled_event_id,
            now,
        });
        apply_from_task(c, command, ctx, NexusRetryDue::FQN)
    }
}

/// Dispatches a Nexus cancellation's next delivery once its backoff ends.
#[derive(Debug, Clone, Copy, Default)]
pub struct NexusCancelRetryDueHandler;

impl PureTaskHandler for NexusCancelRetryDueHandler {
    type Component = WorkflowRun;
    type Task = NexusCancelRetryDue;

    fn validate(&self, c: &WorkflowRun, t: &NexusCancelRetryDue, _: &dyn Context) -> TaskValidity {
        validity(current_state(c).is_some_and(|s| {
            pending_nexus(&s, t.scheduled_event_id)
                .and_then(|op| op.cancellation.as_ref())
                .is_some_and(|cancel| {
                    cancel.requested_event_id == t.requested_event_id
                        && cancel.attempt == t.attempt
                        && cancel.state == NexusOperationCancellationState::BackingOff
                })
        }))
    }

    fn execute(
        &self,
        c: &mut WorkflowRun,
        t: &NexusCancelRetryDue,
        ctx: &mut dyn MutableContext,
    ) -> Result<(), ChasmError> {
        let now = at(ctx.now_unix_nanos());
        let state = c.state()?.ok_or(ChasmError::ExecutionNotFound)?;
        let Some(op) = pending_nexus(&state, t.scheduled_event_id) else {
            return Ok(());
        };
        let command = Command::NexusCancellationRetry(NexusCancellationRetryRequest {
            operation_id: op.operation_id.clone(),
            scheduled_event_id: op.scheduled_event_id,
            requested_event_id: t.requested_event_id,
            now,
        });
        apply_from_task(c, command, ctx, NexusCancelRetryDue::FQN)
    }
}

/// Makes a retried attempt dispatchable.
#[derive(Debug, Clone, Copy, Default)]
pub struct ActivityRetryDueHandler;

impl PureTaskHandler for ActivityRetryDueHandler {
    type Component = WorkflowRun;
    type Task = ActivityRetryDue;

    fn validate(&self, c: &WorkflowRun, t: &ActivityRetryDue, _: &dyn Context) -> TaskValidity {
        validity(
            current_state(c)
                .is_some_and(|s| attempt_waiting(&s, &t.activity_id, t.attempt, t.stamp)),
        )
    }

    fn execute(
        &self,
        c: &mut WorkflowRun,
        t: &ActivityRetryDue,
        ctx: &mut dyn MutableContext,
    ) -> Result<(), ChasmError> {
        let state = c.state()?.ok_or(ChasmError::ExecutionNotFound)?;
        let activity = state
            .activities
            .get(&t.activity_id)
            .ok_or_else(|| ChasmError::Internal(format!("no activity {}", t.activity_id)))?;
        stage(ctx, &ActivityDispatch::of(activity))?;
        // The dispatch is the only change; the node must still be rewritten so the
        // staged task commits with it.
        ctx.mark_dirty()
    }
}

/// Times out a started workflow task.
#[derive(Debug, Clone, Copy, Default)]
pub struct WorkflowTaskTimeoutHandler;

impl PureTaskHandler for WorkflowTaskTimeoutHandler {
    type Component = WorkflowRun;
    type Task = WorkflowTaskTimeout;

    fn validate(&self, c: &WorkflowRun, t: &WorkflowTaskTimeout, _: &dyn Context) -> TaskValidity {
        validity(current_state(c).is_some_and(|s| {
            s.pending_workflow_task.as_ref().is_some_and(|p| {
                p.logical_seq == LogicalTaskSeq(t.logical_seq)
                    && p.started_event_id == Some(t.started_event_id)
            })
        }))
    }

    fn execute(
        &self,
        c: &mut WorkflowRun,
        t: &WorkflowTaskTimeout,
        ctx: &mut dyn MutableContext,
    ) -> Result<(), ChasmError> {
        let now = at(ctx.now_unix_nanos());
        apply_from_task(
            c,
            Command::WorkflowTaskTimedOut(WorkflowTaskTimedOutRequest {
                logical_seq: LogicalTaskSeq(t.logical_seq),
                started_event_id: t.started_event_id,
                timeout_type: WorkflowTaskTimeoutType::StartToClose,
                now,
            }),
            ctx,
            WorkflowTaskTimeout::FQN,
        )
    }
}

/// Times out a workflow task no worker started in time. The kernel decides what
/// follows: a sticky task moves to the normal queue, a speculative one becomes a
/// normal attempt written into history.
#[derive(Debug, Clone, Copy, Default)]
pub struct WorkflowTaskScheduleTimeoutHandler;

impl PureTaskHandler for WorkflowTaskScheduleTimeoutHandler {
    type Component = WorkflowRun;
    type Task = WorkflowTaskScheduleTimeout;

    fn validate(
        &self,
        c: &WorkflowRun,
        t: &WorkflowTaskScheduleTimeout,
        _: &dyn Context,
    ) -> TaskValidity {
        validity(current_state(c).is_some_and(|s| {
            s.pending_workflow_task.as_ref().is_some_and(|p| {
                p.logical_seq == LogicalTaskSeq(t.logical_seq)
                    && p.started_event_id.is_none()
                    && p.schedule_to_start_deadline.map(nanos) == Some(t.fire_at_nanos)
            })
        }))
    }

    fn execute(
        &self,
        c: &mut WorkflowRun,
        t: &WorkflowTaskScheduleTimeout,
        ctx: &mut dyn MutableContext,
    ) -> Result<(), ChasmError> {
        let now = at(ctx.now_unix_nanos());
        apply_from_task(
            c,
            Command::WorkflowTaskTimedOut(WorkflowTaskTimedOutRequest {
                logical_seq: LogicalTaskSeq(t.logical_seq),
                // An unstarted task has no started event; the kernel matches a
                // schedule-to-start timeout on the sequence alone.
                started_event_id: 0,
                timeout_type: WorkflowTaskTimeoutType::ScheduleToStart,
                now,
            }),
            ctx,
            WorkflowTaskScheduleTimeout::FQN,
        )
    }
}

/// Times out a run. An execution timeout ends the workflow's whole chain and
/// records `Timeout` (`executeWorkflowExecutionTimeoutTask`,
/// `timer_queue_active_task_executor.go:826` @ v1.31.0). A run timeout retries
/// the run or continues it on its cron schedule when v1.31.0 would
/// ([`successor::timeout_continuation`]); the close then names the next run,
/// which the close's post-close work starts.
///
/// The existing runtime records `RetryPolicyNotSet` on an execution timeout of
/// a run with no retry policy; v1.31.0 records `Timeout`, and this follows
/// v1.31.0.
#[derive(Debug, Clone, Copy, Default)]
pub struct RunTimeoutHandler;

impl PureTaskHandler for RunTimeoutHandler {
    type Component = WorkflowRun;
    type Task = RunTimeout;

    fn validate(&self, c: &WorkflowRun, _: &RunTimeout, _: &dyn Context) -> TaskValidity {
        validity(current_state(c).is_some_and(|s| s.status.is_open()))
    }

    fn execute(
        &self,
        c: &mut WorkflowRun,
        t: &RunTimeout,
        ctx: &mut dyn MutableContext,
    ) -> Result<(), ChasmError> {
        let now = at(ctx.now_unix_nanos());
        let (retry_state, new_execution_run_id) = if t.execution {
            (RetryState::Timeout, None)
        } else {
            let state = current_state(c)
                .ok_or_else(|| ChasmError::Internal("a timed-out run has no state".into()))?;
            let cron_schedule = c
                .event(1)?
                .and_then(|event| successor::started_inputs(&event))
                .and_then(|started| started.cron_schedule);
            // The successor's run id is chosen here and committed with the
            // close; a timeout that does not commit chose nothing.
            match successor::timeout_continuation(&state, cron_schedule.as_deref(), now) {
                Continuation::Retry => (RetryState::InProgress, Some(RunId(Uuid::new_v4()))),
                Continuation::Cron { retry_state, .. } => {
                    (retry_state, Some(RunId(Uuid::new_v4())))
                }
                Continuation::Ends { retry_state } => {
                    (retry_state.unwrap_or(RetryState::Timeout), None)
                }
            }
        };
        apply_from_task(
            c,
            Command::WorkflowExecutionTimedOut(WorkflowExecutionTimedOutRequest {
                timeout_type: if t.execution {
                    WorkflowTimeoutType::ExecutionTimeout
                } else {
                    WorkflowTimeoutType::RunTimeout
                },
                retry_state,
                new_execution_run_id,
                now,
            }),
            ctx,
            RunTimeout::FQN,
        )
    }
}

/// Times out an activity: retries the attempt if its policy allows, else resolves
/// it as timed out.
#[derive(Debug, Clone, Copy, Default)]
pub struct ActivityTimeoutHandler;

impl PureTaskHandler for ActivityTimeoutHandler {
    type Component = WorkflowRun;
    type Task = ActivityTimeout;

    fn validate(&self, c: &WorkflowRun, t: &ActivityTimeout, _: &dyn Context) -> TaskValidity {
        validity(current_state(c).is_some_and(|s| {
            s.activities
                .get(&t.activity_id)
                .is_some_and(|a| match t.kind {
                    // Per attempt: holds while the attempt it was armed for runs.
                    TimeoutKind::StartToClose | TimeoutKind::Heartbeat => {
                        a.attempt == t.attempt && a.stamp == t.stamp && a.started_event_id.is_some()
                    }
                    // Per attempt: holds while the attempt it was armed for waits.
                    TimeoutKind::ScheduleToStart => {
                        a.attempt == t.attempt && a.stamp == t.stamp && a.started_event_id.is_none()
                    }
                    // Spans every attempt: holds while the activity is open.
                    TimeoutKind::ScheduleToClose => true,
                })
        }))
    }

    fn execute(
        &self,
        c: &mut WorkflowRun,
        t: &ActivityTimeout,
        ctx: &mut dyn MutableContext,
    ) -> Result<(), ChasmError> {
        let now = at(ctx.now_unix_nanos());
        let state = c.state()?.ok_or(ChasmError::ExecutionNotFound)?;
        let Some(activity) = state.activities.get(&t.activity_id).cloned() else {
            return Ok(());
        };
        // A heartbeat since this deadline was armed moved it later: arm the new
        // deadline instead of timing out. v1.31.0 keeps one heartbeat timer per
        // attempt the same way: a fired heartbeat timer clears its mark, and
        // the attempt's next timer is created at the deadline the latest
        // heartbeat gives (`timer_queue_active_task_executor.go:228-241`,
        // `timer_sequence.go` `CreateNextActivityTimer` @ v1.31.0).
        if t.kind == TimeoutKind::Heartbeat
            && let Some(deadline) = heartbeat_deadline(&activity)
            && nanos(deadline) > t.fire_at_nanos
        {
            stage(
                ctx,
                &ActivityTimeout {
                    fire_at_nanos: nanos(deadline),
                    ..t.clone()
                },
            )?;
            return ctx.mark_dirty();
        }
        let kind = fired_kind(t, &activity);
        let classification = ActivityFailure::Timeout(kind.proto());
        match retry_decision(&activity, &classification, now) {
            Retry::Again { attempt, backoff } => {
                let dispatch_at = deadline_after(now, backoff);
                let failure = kind.retry_failure();
                c.retry(
                    state,
                    activity,
                    attempt,
                    dispatch_at,
                    Some(failure),
                    now,
                    ctx,
                )
            }
            Retry::No(retry_state) => {
                let (timeout_type, failure) = kind.terminal_failure(&retry_state, &activity);
                apply_from_task(
                    c,
                    Command::ActivityResolved(ActivityResolvedRequest {
                        activity_id: t.activity_id.clone(),
                        resolution: ActivityResolution::TimedOut {
                            timeout_type: timeout_type.to_owned(),
                            retry_state,
                            failure: Some(failure),
                        },
                        worker_identity: None,
                        request: RequestContext::unattributed(now),
                        now,
                    }),
                    ctx,
                    ActivityTimeout::FQN,
                )
            }
        }
    }
}

/// The fast-path library: the workflow root and its tasks.
#[derive(Debug)]
pub struct FastPathLibrary;

impl Library for FastPathLibrary {
    const NAME: &'static str = LIBRARY;

    fn register(builder: &mut RegistryBuilder) -> Result<(), ChasmError> {
        builder
            .register_root::<WorkflowRun>(Self::NAME)?
            .register_side_effect_task(Self::NAME, WorkflowTaskDispatchHandler)?
            .register_side_effect_task(Self::NAME, ActivityDispatchHandler)?
            .register_side_effect_task(Self::NAME, CrossRunHandler)?
            .register_pure_task(Self::NAME, TimerFireHandler)?
            .register_pure_task(Self::NAME, ActivityRetryDueHandler)?
            .register_pure_task(Self::NAME, WorkflowTaskTimeoutHandler)?
            .register_pure_task(Self::NAME, WorkflowTaskScheduleTimeoutHandler)?
            .register_pure_task(Self::NAME, RunTimeoutHandler)?
            .register_pure_task(Self::NAME, ActivityTimeoutHandler)?
            .register_pure_task(Self::NAME, NexusTimeoutHandler)?
            .register_pure_task(Self::NAME, NexusRetryDueHandler)?
            .register_pure_task(Self::NAME, NexusCancelRetryDueHandler)?
            .register_root::<CallbackDelivery>(Self::NAME)?
            .register_side_effect_task(Self::NAME, CallbackAttemptHandler)?
            .register_pure_task(Self::NAME, CallbackRetryDueHandler)?;
        Ok(())
    }
}

/// The task type id the engine's dispatch sink sees for a workflow task dispatch.
pub fn workflow_task_dispatch_type() -> u32 {
    task_type_id_for_fqn(WorkflowTaskDispatch::FQN)
}

/// The task type id for an activity dispatch.
pub fn activity_dispatch_type() -> u32 {
    task_type_id_for_fqn(ActivityDispatch::FQN)
}

/// The task type id for a cross-run effect.
pub fn cross_run_type() -> u32 {
    task_type_id_for_fqn(CrossRunEffect::FQN)
}

/// Encode component data for a start request.
pub fn encode_data(data: &WorkflowData) -> Vec<u8> {
    data.encode_to_vec()
}
