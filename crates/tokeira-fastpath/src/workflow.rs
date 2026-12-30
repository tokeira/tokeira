//! One workflow run on the fast path: a CHASM root component with the pure workflow kernel
//! inside.
//!
//! The component holds what the normal engine keeps in its run tables: the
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
//! | a close: `DispatchOp::TerminateChild`, `CancelChild`, an `ABANDON` child's release, a child's result | side-effect [`CrossRunEffect`], also written to [`WorkflowData::post_close`] |
//! | `DispatchOp::ScheduleNexusOperation` | side-effect [`CrossRunEffect::NexusStart`]; on the first, pure [`NexusTimeout`] at the operation's first deadline |
//! | `DispatchOp::CancelNexusOperation` | side-effect [`CrossRunEffect::NexusCancel`] |
//! | a Nexus operation starts | pure [`NexusTimeout`] at its start-to-close deadline |
//! | a Nexus start or cancel attempt fails retryably | pure [`NexusRetryDue`] or [`NexusCancelRetryDue`] at the backoff's end |
//! | `DispatchOp::DispatchCompletionCallback` (a close) | side-effect [`CrossRunEffect::DeliverCallbacks`], also written to [`WorkflowData::post_close`] |
//!
//! A speculative workflow task (an update's) is dispatched as a normal one is.
//! An eager start's first task is not dispatched at all: the kernel schedules
//! and starts it in the start's own transition, for the caller. An activity that
//! a completion asks to run eagerly is started in that completion the same way.
//!
//! **Work on other runs.** A [`CrossRunEffect`] is carried out after the commit
//! that owes it, as v1.32.0 carries out a transfer task, and its outcome is
//! recorded on this run by an ordinary kernel command. Work a close leaves owed
//! cannot be recorded back: the engine accepts no transition on a closed run. So
//! the close writes that work down once ([`WorkflowData::post_close`]), and
//! whether it is done is read from the other run: the child is closed, the
//! parent no longer holds the child pending. The next run of a chain isn't such
//! work. It starts in the close's own record (see [`crate::successor`]).
//!
//! **What v1.32.0 keeps only in memory.** Two things v1.32.0 holds outside
//! durable state, and so loses when it reloads a run, live in this component's
//! data: admitted updates (with an idle speculative task to deliver them) and
//! the close-attempt record. [`WorkflowRun::reset_volatile`] drops both when the
//! fast path opens, so a restart here forgets what a reload forgets there.
//!
//! **Two opinions on whether a task still holds.** Every pure task carries the
//! identity of what it is for (a timer's id and start event, a workflow task's
//! sequence and start event, an activity's attempt and stamp), and its CHASM
//! validator drops it once the state no longer matches. The kernel checks the
//! same command again when the handler applies it. A task that CHASM keeps and
//! the kernel rejects is counted ([`task_disagreements`]) and dropped.
//!
//! **Activity retry is not a kernel command.** The normal engine builds the
//! retry transition by hand (`tokeira-runtime`, `runtime/activity.rs`,
//! `commit_activity_retry`). [`WorkflowRun::fail_activity`] makes the same
//! change, without workflow rules (the fast path pauses no activity), and uses
//! the runtime's own retry evaluation.
//!
//! **History is a field.** The engine materializes a component from its root node
//! only, so the history lives in the root's data and every transition rewrites
//! it. It is kept as encoded batches (one per transition), so a transition copies
//! the bytes but never decodes them; only reads that serve history decode it. The
//! log gets only what a change adds (see [`WorkflowData`]).

use std::sync::atomic::{AtomicU64, Ordering};

use time::OffsetDateTime;
use tokeira_chasm::{
    ChasmError, Context, ContextMetadata, EngineComponent, Field, Lifecycle, LifecycleState,
    MutableContext, RootComponent, SearchAttributeProvider, SearchAttributes, Task,
    TerminateReason, VisibilityContributor, VisibilitySnapshot, task_type_id_for_fqn,
};
use tokeira_chasm_derive::Component;
use tokeira_kernel::{
    ActivityResolution, ActivityResolvedRequest, ActivityStartRequest, ActivityState, BasicKernel,
    ChildStartSeed, Command, HistoryEvent, Kernel as _, LoadedRun,
    NexusCancellationAttemptedRequest, NexusOperationCancellationState,
    NexusOperationResolvedRequest, NexusResolution, Reject, RetryState, StartRequest, Transition,
    WorkflowState, deadline_after, forget_lost_updates,
};
use tokeira_runtime::{
    ActivityHeartbeatOutcome, retained_activity_failure, retry::ActivityFailure, worker_stamp,
};
use tokeira_storage::codec::{
    decode_history_events, decode_history_principals, decode_workflow_state, encode_workflow_state,
};
use tokeira_types::{
    EventPrincipal, ExecutionStatus, Payload, Payloads, RequestContext, RunKey, Uuid,
    WorkerIdentity,
};

use crate::successor::{SuccessorStart, continues};

mod effects;
mod handlers;
mod tasks;
#[cfg(test)]
mod tests;

use effects::{
    Before, Retry, close_attempt_after, retry_decision, stage_activity, stage_run_timeouts,
    stage_started_activity, started_task,
};
pub use handlers::FastPathLibrary;
pub(crate) use handlers::pending_nexus;
use handlers::{nexus_deadline, unstarted_child};
pub use tasks::{
    ActivityDispatch, ActivityRetryDue, ActivityTimeout, CrossRunEffect, NexusCancelRetryDue,
    NexusRetryDue, NexusTimeout, RunTimeout, TimeoutKind, TimerFire, WorkflowTaskDispatch,
    WorkflowTaskScheduleTimeout, WorkflowTaskTimeout, activity_dispatch_type, cross_run_type,
    workflow_task_dispatch_type,
};

/// The library name the component registers under.
pub const LIBRARY: &str = "fastpath";

/// Tasks CHASM kept that the kernel then rejected. See the module documentation.
static TASK_DISAGREEMENTS: AtomicU64 = AtomicU64::new(0);

/// How many tasks CHASM's validator kept and the kernel rejected, since the process began.
pub fn task_disagreements() -> u64 {
    TASK_DISAGREEMENTS.load(Ordering::Relaxed)
}

/// What a run stores in its root node.
///
/// A change goes to the log without the bytes at the front that the node had before it. So
/// the order of the tags is the order of change: first what never changes, then what only
/// grows, last what each change writes anew.
#[derive(Clone, PartialEq, prost::Message)]
pub struct WorkflowData {
    /// The 16 bytes of the run key, which the state's codec needs to decode.
    #[prost(bytes = "vec", tag = "1")]
    pub run_key: Vec<u8>,
    /// The request ID of the call that started the run. A repeated start is recognised by it,
    /// and the kernel's own map of request IDs can lose it: an update with the same ID takes
    /// its place there (`AttachRequestID`, `mutable_state_impl.go:2584-2601` @ v1.32.0).
    #[prost(string, tag = "2")]
    pub start_request_id: String,
    /// What each transition added for good, one entry for each that added something.
    #[prost(message, repeated, tag = "3")]
    pub batches: Vec<Batch>,
    /// The kernel's state, in the storage codec's encoding.
    #[prost(bytes = "vec", tag = "4")]
    pub state: Vec<u8>,
    /// The CHASM lifecycle: 0 running, 1 completed, 2 failed. Kept apart from the
    /// state so the engine can read it without decoding the state.
    #[prost(int32, tag = "5")]
    pub lifecycle: i32,
    /// The worker tried to close the run and the close bounced off events that
    /// arrived meanwhile (a workflow task failed with `UnhandledCommand`), and no
    /// started workflow task has closed since. v1.32.0 keeps this as
    /// `workflowCloseAttempted` on mutable state, in memory only
    /// (`mutable_state_impl.go:195`, set at
    /// `workflow_task_state_machine.go:963`, cleared at :1132-1147 @
    /// v1.32.0); while it holds and a workflow task is started, new signals and
    /// updates are refused as `ErrWorkflowClosing`. It is kept here, not in a
    /// process-local set, because a timer-driven workflow-task timeout clears it
    /// and timers run inside the engine. Like v1.32.0's, it does not survive a
    /// restart: [`WorkflowRun::reset_volatile`] clears it when the fast path opens.
    #[prost(bool, tag = "6")]
    pub close_attempted: bool,
    /// The [`CrossRunEffect`]s the run's close left owed to other runs (its
    /// children, its parent), postcard encoded. The close writes
    /// it and nothing changes it after: the engine accepts no transition on a
    /// closed run, so whether an effect is done is read from the other run,
    /// never recorded here. It is what a restart reads to finish them.
    #[prost(bytes = "vec", repeated, tag = "7")]
    pub post_close: Vec<Vec<u8>>,
}

/// What one transition of a run added for good.
#[derive(Clone, PartialEq, prost::Message)]
pub struct Batch {
    /// The events that it appended to the history, in the storage codec's encoding. Empty if
    /// it appended none.
    #[prost(bytes = "vec", tag = "1")]
    pub events: Vec<u8>,
    /// Who caused each of these events, in the storage codec's encoding. Empty if no event
    /// has a principal. It lies beside its events and not in a list of its own, which would
    /// come after the history and so go to the log whole with every change.
    #[prost(bytes = "vec", tag = "2")]
    pub principals: Vec<u8>,
    /// The request ID of the signal that it took, if it took one with an ID. v1.32.0
    /// compares a signal's request ID with those of earlier signals alone, so a signal that
    /// reuses the ID of the run's start or of an update is a new one (`IsSignalRequested`,
    /// `mutable_state_impl.go:2511-2530` @ v1.32.0). The signal's event can come later than
    /// the signal: a run with a started workflow task keeps it back until the task closes.
    #[prost(string, tag = "3")]
    pub signal_id: String,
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

fn decode_events(run_key: RunKey, batch: &Batch) -> Result<Vec<HistoryEvent>, ChasmError> {
    decode_history_events(run_key, &batch.events).map_err(internal("decode history"))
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

    /// The data of the run that `request` starts, before the start is applied.
    pub fn initial(request: &StartRequest) -> WorkflowData {
        debug_assert!(
            request.run_key.is_on_fast_path(),
            "a run of the fast path needs a key that says so"
        );
        WorkflowData {
            run_key: request.run_key.0.as_bytes().to_vec(),
            start_request_id: request.request.request_id.0.clone(),
            ..WorkflowData::default()
        }
    }

    /// The run key.
    pub fn run_key(&self) -> Result<RunKey, ChasmError> {
        Uuid::from_slice(&self.data()?.run_key)
            .map(RunKey)
            .map_err(|e| ChasmError::Internal(format!("decode run key: {e}")))
    }

    /// The request ID of the call that started the run.
    pub fn start_request_id(&self) -> Result<&str, ChasmError> {
        Ok(&self.data()?.start_request_id)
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
        let run_key = self.run_key()?;
        let mut out = Vec::new();
        for batch in self.data()?.batches.iter().filter(|b| !b.events.is_empty()) {
            let events = decode_events(run_key, batch)?;
            if batch.principals.is_empty() {
                out.extend(events.into_iter().map(|event| (event, None)));
                continue;
            }
            let principals = decode_history_principals(&batch.principals)
                .map_err(internal("decode principals"))?;
            if principals.len() != events.len() {
                return Err(ChasmError::Internal(
                    "history batch and principals disagree in length".into(),
                ));
            }
            out.extend(events.into_iter().zip(principals));
        }
        Ok(out)
    }

    /// One history event, by id. Decodes no batch after the event's own.
    pub fn event(&self, event_id: i64) -> Result<Option<HistoryEvent>, ChasmError> {
        let run_key = self.run_key()?;
        for batch in self.data()?.batches.iter().filter(|b| !b.events.is_empty()) {
            let events = decode_events(run_key, batch)?;
            if let Some(event) = events.into_iter().find(|event| event.event_id == event_id) {
                return Ok(Some(event));
            }
        }
        Ok(None)
    }

    /// The event that closed the run; `None` while it is open. A closed run takes nothing
    /// more, so the event is in the last batch.
    pub fn close_event(&self) -> Result<Option<HistoryEvent>, ChasmError> {
        let data = self.data()?;
        if data.lifecycle == 0 {
            return Ok(None);
        }
        let Some(last) = data.batches.iter().rfind(|b| !b.events.is_empty()) else {
            return Ok(None);
        };
        Ok(decode_events(self.run_key()?, last)?
            .into_iter()
            .rfind(|event| continues(&event.kind).is_some()))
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
            CrossRunEffect::ChildResult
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
    /// however often the start is tried. The normal engine commits its seed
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
    /// child holds it: the normal engine does the same, by hand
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

    /// Whether the run's status is closed, whatever it still owes.
    pub fn is_closed(&self) -> Result<bool, ChasmError> {
        Ok(self.data()?.lifecycle != 0)
    }

    /// Whether the run took a signal with `request_id`. A signal without one
    /// repeats nothing (`signalworkflow/api.go:45` @ v1.32.0).
    pub fn has_signal(&self, request_id: &str) -> Result<bool, ChasmError> {
        Ok(!request_id.is_empty()
            && self
                .data()?
                .batches
                .iter()
                .any(|batch| batch.signal_id == request_id))
    }

    /// Bytes of history held, encoded.
    pub fn history_bytes(&self) -> Result<usize, ChasmError> {
        Ok(self.data()?.batches.iter().map(|b| b.events.len()).sum())
    }

    /// Whether v1.32.0 would refuse a new signal or update as `ErrWorkflowClosing`:
    /// a close attempt is recorded and a workflow task is started
    /// (`IsWorkflowCloseAttempted() && HasStartedWorkflowTask()`,
    /// `signal_workflow_util.go:63-70`, `updateworkflow/api.go:148-155` @ v1.32.0).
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

    /// Whether the run holds state that v1.32.0 keeps only in memory and so loses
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

    /// Drop what [`Self::has_volatile_state`] finds, as a v1.32.0 reload does
    /// (`update/registry.go:189-215` @ v1.32.0 for updates: only those that
    /// history or mutable state names come back). The fast path runs
    /// this on every run when it opens, after replay and before any timer can
    /// fire, and only then. That is what lets every later command assume the
    /// registry holds each admitted update (see [`Self::apply`]). It writes no
    /// history: v1.32.0's reload writes none either. A workflow task it drops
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
    /// reload loses them in v1.32.0 (`update/registry.go` @ v1.32.0), and an id
    /// left admitted with no request would schedule empty workflow tasks to
    /// deliver it. The kernel's own [`forget_lost_updates`] does the forgetting.
    pub fn apply_holding(
        &mut self,
        command: Command,
        held: &dyn Fn(&str) -> bool,
        ctx: &mut dyn MutableContext,
    ) -> Result<Transition, WorkflowError> {
        let mut loaded = self.loaded()?;
        if let LoadedRun::Existing(state) = &mut loaded {
            forget_lost_updates(state, held);
        }
        let before = match &loaded {
            LoadedRun::Existing(state) => Before::Open(started_task(state)),
            _ => Before::Absent,
        };
        let close_attempt = close_attempt_after(&command);
        let signal_id = match &command {
            Command::Signal(request) => request.request.request_id.0.clone(),
            Command::SignalWithStart(request) => request.request.request_id.0.clone(),
            _ => String::new(),
        };
        let transition = BasicKernel
            .apply(loaded, command)
            .map_err(WorkflowError::Rejected)?;
        self.record(&transition, before, close_attempt, signal_id, ctx)?;
        Ok(transition)
    }

    /// Commit `transition` and arm what it starts: the timeout of a workflow
    /// task that is started now and was not in `before`, and a new run's own
    /// deadlines. `close_attempt` is [`close_attempt_after`]'s answer for the
    /// command, and `signal_id` the request ID of the signal it brings.
    fn record(
        &mut self,
        transition: &Transition,
        before: Before,
        close_attempt: Option<bool>,
        signal_id: String,
        ctx: &mut dyn MutableContext,
    ) -> Result<(), ChasmError> {
        let state = &transition.next_state;
        self.commit(transition, signal_id, ctx)?;
        let started_before = match before {
            Before::Open(started) => started,
            Before::Absent => None,
        };
        let started = started_task(state);
        if state.closed_at.is_some() {
            self.data_mut()?.close_attempted = false;
        } else if let Some(attempted) = close_attempt
            // A refused completion can leave the worker's task as it was: then
            // no started task closed, and the record stands.
            && started != started_before
        {
            self.data_mut()?.close_attempted = attempted;
        }
        // Any transition that leaves a different started task started it,
        // whether a poll's start or a completion's inline successor, and each
        // started task gets its start-to-close timeout (v1.32.0's task
        // generator adds the timer for every `AddWorkflowTaskStartedEvent`, the
        // inline one included).
        if started.is_some() && started != started_before {
            self.stage_workflow_task_timeout(state, ctx)?;
        }
        if matches!(before, Before::Absent) {
            let recorded = transition
                .history_events
                .first()
                .and_then(|event| event.kind.recorded_execution_expiration());
            stage_run_timeouts(state, recorded, ctx)?;
        }
        Ok(())
    }

    /// The start transition.
    pub fn start(
        &mut self,
        request: StartRequest,
        ctx: &mut dyn MutableContext,
    ) -> Result<Transition, WorkflowError> {
        self.apply(Command::Start(request), ctx)
    }

    /// The start transition of a chain's next run, which keeps the chain's
    /// deadline as the run before it recorded it.
    pub fn start_successor(
        &mut self,
        start: SuccessorStart,
        ctx: &mut dyn MutableContext,
    ) -> Result<Transition, WorkflowError> {
        if self.state()?.is_some() {
            return Err(WorkflowError::Chasm(ChasmError::Internal(
                "a successor starts a run that exists".into(),
            )));
        }
        let transition = BasicKernel
            .start_successor(start.request, start.expiration)
            .map_err(WorkflowError::Rejected)?;
        self.record(&transition, Before::Absent, None, String::new(), ctx)?;
        Ok(transition)
    }

    /// Apply a Nexus operation's outcome (a call's answer, a worker's response,
    /// an async completion, a timeout) and arm what it leaves waiting: the next
    /// attempt of a call that failed retryably, and the start-to-close deadline
    /// of an operation that started. The kernel writes no event for a
    /// retryable failure, and v1.32.0 arms a backoff timer for it
    /// (`BackoffTask`, `components/nexusoperations/tasks.go:119-150`,
    /// `executors.go:607` @ v1.32.0).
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
        self.commit(&transition, String::new(), ctx)?;
        if let Some(activity) = transition.next_state.activities.get(&activity_id) {
            stage_started_activity(ctx, activity)?;
        }
        Ok(transition)
    }

    /// Record a heartbeat from the started attempt of `activity_id`: its details,
    /// their time and the worker's identity, with no history event. The caller
    /// has checked the token names that attempt.
    ///
    /// This is v1.32.0's `RecordActivityTaskHeartbeat`
    /// (`recordactivitytaskheartbeat/api.go:49-94 @ v1.32.0`): a closed run
    /// answers `ErrWorkflowCompleted` before anything else; a non-empty identity
    /// becomes `RetryLastWorkerIdentity`; `UpdateActivityProgress` stores the
    /// details and the time (`mutable_state_impl.go:2101 @ v1.32.0`); the
    /// answer carries cancel, pause and reset independently. The normal
    /// engine makes the same change by hand (`runtime/activity.rs`,
    /// `record_activity_heartbeat_inner`), since a heartbeat is not a kernel
    /// command.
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
    /// failure. v1.32.0 saves it as a heartbeat does, details and time, before
    /// deciding the retry (`respondactivitytaskfailed/api.go:87-105 @ v1.32.0`),
    /// so the next attempt is dispatched with it. A terminal failure removes the
    /// activity, so there it changes nothing.
    ///
    /// v1.32.0 also evaluates the namespace's workflow rules here, one of which
    /// can pause the activity instead of retrying it (`RetryActivity`,
    /// `mutable_state_impl.go:6799-6843 @ v1.32.0`). The fast path pauses no
    /// activity and reads no rules.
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
                // Only an answer of the worker's counts as the attempt's
                // completion; an attempt that timed out keeps the time of the
                // one before it (`RecordLastActivityCompleteTime`,
                // respondactivitytaskfailed/api.go:104 @ v1.32.0).
                activity.last_attempt_complete_time = Some(now);
                self.retry(state, activity, attempt, dispatch_at, failure, now, ctx)?;
                Ok(FailOutcome::Retrying {
                    attempt,
                    dispatch_at,
                })
            }
            Retry::No(retry_state) => {
                self.apply(
                    Command::ActivityResolved(ActivityResolvedRequest {
                        activity_id: activity_id.to_owned(),
                        worker_version: worker_stamp(),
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
    /// `commit_activity_retry` mutation, minus pause rules
    /// (`UpdateActivityInfoForRetries`, `service/history/workflow/activity.go:59-90
    /// @ v1.32.0`).
    #[allow(clippy::too_many_arguments)]
    fn retry(
        &mut self,
        mut state: WorkflowState,
        mut activity: ActivityState,
        attempt: u32,
        dispatch_at: OffsetDateTime,
        failure: Payload,
        now: OffsetDateTime,
        ctx: &mut dyn MutableContext,
    ) -> Result<(), ChasmError> {
        state.transition_seq = state.transition_seq.next();
        state.activity_start_receipts.remove(&activity.activity_id);
        activity.attempt = attempt;
        activity.stamp += 1;
        activity.started_at = None;
        activity.started_event_id = None;
        activity.current_attempt_scheduled_at = Some(dispatch_at);
        activity.last_failure = Some(retained_activity_failure(failure));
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

    /// The CHASM lifecycle, read from the stored code without decoding the state.
    /// It closes with the run.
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
    // A run is terminated through the kernel's `Terminate` command, which writes
    // v1.32.0's history for it. The engine's generic hook carries only a reason,
    // with no identity, details or request, so it could not write that history,
    // and nothing on the fast path calls it.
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

// A run is recorded in visibility from its kernel state and not through CHASM, so it has
// neither search attributes nor a snapshot for the engine. Making one here would decode the
// state after every change for nobody.
impl SearchAttributeProvider for WorkflowRun {
    fn search_attributes(&self) -> SearchAttributes {
        Vec::new()
    }
}

impl VisibilityContributor for WorkflowRun {
    fn visibility_snapshot(&self) -> Option<VisibilitySnapshot> {
        None
    }
}
