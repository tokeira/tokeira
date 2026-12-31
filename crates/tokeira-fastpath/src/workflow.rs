//! One workflow run on the fast path: a CHASM root component with the pure workflow kernel
//! inside.
//!
//! The component holds what the normal engine keeps in its run tables: the
//! kernel's [`WorkflowState`](tokeira_kernel::WorkflowState) and the run's history.
//! A transition decodes the state, applies one kernel [`Command`], and stores the
//! kernel's next state and appended events. The kernel's derived effects become
//! CHASM tasks:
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
//! | a close: `DispatchOp::TerminateChild`, `CancelChild`, a child whose start may be on its way, an `ABANDON` child's release, a child's result | side-effect [`CrossRunEffect`], also written to [`WorkflowData::post_close`] |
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
//! data: admitted updates (with a speculative task to deliver them) and
//! the close-attempt record. [`WorkflowRun::forget_volatile`] drops both from a
//! run that an earlier server has left, so a restart here forgets what a reload
//! forgets there. Any change that v1.32.0 stores makes the speculative task a
//! normal one, in history like every other. So it does here, in the two places
//! that store a change: one for the kernel's, one for those made by hand.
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
    ChasmError, Context, Lifecycle, LifecycleState, MutableContext, SearchAttributeProvider,
    SearchAttributes, Task, VisibilityContributor, VisibilitySnapshot, task_type_id_for_fqn,
};
use tokeira_kernel::{
    ActivityResolution, ActivityResolvedRequest, ActivityStartRequest, ActivityState, BasicKernel,
    Command, HistoryEvent, Kernel as _, LoadedRun, NexusCancellationAttemptedRequest,
    NexusOperationCancellationState, NexusOperationResolvedRequest, NexusResolution, Reject,
    RetryState, StartRequest, Transition, WorkflowTaskType, deadline_after, forget_lost_updates,
};
use tokeira_runtime::{
    ActivityHeartbeatOutcome, retained_activity_failure, retry::ActivityFailure, worker_stamp,
};
use tokeira_storage::codec::{decode_history_events, decode_history_principals};
use tokeira_types::{
    EventPrincipal, ExecutionStatus, Payload, Payloads, RequestContext, RunKey, Uuid,
    WorkerIdentity,
};

use crate::successor::{SuccessorStart, continues};

mod component;
mod effects;
mod handlers;
mod tasks;
#[cfg(test)]
mod tests;

pub use component::WorkflowRun;
pub(crate) use component::workflow_archetype;
pub(crate) use effects::time_for_attempt;
use effects::{
    Before, Retry, close_attempt_after, retry_decision, stage_activity, stage_run_timeouts,
    stage_started_activity, started_task,
};
pub use handlers::FastPathLibrary;
pub(crate) use handlers::{attempt_waiting, pending_nexus, task_waiting};
use handlers::{nexus_deadline, wants};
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
    /// restart ([`WorkflowRun::forget_volatile`]).
    #[prost(bool, tag = "6")]
    pub close_attempted: bool,
    /// The [`CrossRunEffect`]s the run's close left owed to other runs (its
    /// children, its parent), postcard encoded. The close writes
    /// it and nothing changes it after: the engine accepts no transition on a
    /// closed run, so whether an effect is done is read from the other run,
    /// never recorded here. It is what a restart reads to finish them.
    #[prost(bytes = "vec", repeated, tag = "7")]
    pub post_close: Vec<Vec<u8>>,
    /// The calls of other runs that this one has taken, or one before it with its workflow ID,
    /// and that can come again. A caller that crashes before it has recorded the answer makes
    /// its call again, and by then the workflow can have gone on in another run. So each run
    /// hands these on to the next one. Nearly every run has none.
    #[prost(message, repeated, tag = "8")]
    pub taken: Vec<Taken>,
    /// When the store may let go of the run, in Unix nanoseconds, for one that has closed. It
    /// stays what it was at the close, whatever becomes of the namespace's retention.
    #[prost(int64, tag = "9")]
    pub delete_at: i64,
}

/// A signal, a request to cancel or a close policy that a run has sent to another one.
#[derive(Clone, PartialEq, prost::Message)]
pub struct Taken {
    /// The 16 bytes of the caller's run key.
    #[prost(bytes = "vec", tag = "1")]
    pub by: Vec<u8>,
    /// The caller's event that asks for the call. For a close policy it is the one that asks for
    /// the child.
    #[prost(int64, tag = "2")]
    pub event: i64,
}

impl Taken {
    /// The call that the run `by` has asked for with its event `event`.
    pub(crate) fn new(by: RunKey, event: i64) -> Self {
        Self {
            by: by.0.as_bytes().to_vec(),
            event,
        }
    }

    /// The caller.
    pub(crate) fn caller(&self) -> Result<RunKey, ChasmError> {
        decode_run_key(&self.by)
    }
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
    /// The request ID of the client's signal that it took, if it took one with an ID. v1.32.0
    /// compares a signal's request ID with those of earlier signals alone, so a signal that
    /// reuses the ID of the run's start or of an update is a new one (`IsSignalRequested`,
    /// `mutable_state_impl.go:2511-2530` @ v1.32.0). So is one that reuses the ID of a
    /// workflow's signal, because v1.32.0 forgets that as soon as the other workflow knows of
    /// the delivery (`transfer_queue_active_task_executor.go:789-814` @ v1.32.0). The signal's
    /// event can come later than the signal: a run with a started workflow task keeps it back
    /// until the task closes.
    #[prost(string, tag = "3")]
    pub signal_id: String,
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

fn decode_run_key(bytes: &[u8]) -> Result<RunKey, ChasmError> {
    let key = Uuid::from_slice(bytes).map(RunKey);
    key.map_err(|e| ChasmError::Internal(format!("decode run key: {e}")))
}

fn decode_events(run_key: RunKey, batch: &Batch) -> Result<Vec<HistoryEvent>, ChasmError> {
    decode_history_events(run_key, &batch.events).map_err(internal("decode history"))
}

/// The ID of the first event in `batch`, without the rest of it. The storage codec begins a batch
/// with its version and the number of events, and each event with its ID.
fn first_event_id(batch: &Batch) -> Result<i64, ChasmError> {
    let ((_, _, first), _) = postcard::take_from_bytes::<(u32, usize, i64)>(&batch.events)
        .map_err(|e| ChasmError::Internal(format!("decode the front of a batch: {e}")))?;
    Ok(first)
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
        decode_run_key(&self.data()?.run_key)
    }

    /// The request ID of the call that started the run.
    pub fn start_request_id(&self) -> Result<&str, ChasmError> {
        Ok(&self.data()?.start_request_id)
    }

    /// The run for the kernel, which makes the next state of it.
    fn loaded(&mut self) -> Result<LoadedRun, ChasmError> {
        Ok(match self.take_state()? {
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

    /// One history event, by ID. This decodes only the batch that has it.
    ///
    /// The kernel gives each event the ID after the last one, so the batches ascend. An event that
    /// it holds back while a worker has a task has no ID yet, and is in no batch.
    pub fn event(&self, event_id: i64) -> Result<Option<HistoryEvent>, ChasmError> {
        // A change can leave a batch without events.
        let batches = self.data()?.batches.iter();
        let batches: Vec<_> = batches.filter(|it| !it.events.is_empty()).collect();
        let (mut from, mut to) = (0, batches.len());
        while from < to {
            let middle = from.midpoint(to);
            if first_event_id(batches[middle])? <= event_id {
                from = middle + 1;
            } else {
                to = middle;
            }
        }
        let Some(last) = from.checked_sub(1) else {
            return Ok(None);
        };
        let events = decode_events(self.run_key()?, batches[last])?;
        Ok(events.into_iter().find(|event| event.event_id == event_id))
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
        match state.is_open() {
            true => wants(state, effect),
            false => self.post_close().is_ok_and(|owed| owed.contains(effect)),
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

    /// Whether the run's status is closed, whatever it still owes.
    pub fn is_closed(&self) -> Result<bool, ChasmError> {
        Ok(self.data()?.lifecycle != 0)
    }

    /// Whether the run took a client's signal with `request_id`. A signal without one
    /// repeats nothing (`signalworkflow/api.go:45` @ v1.32.0).
    pub fn has_signal(&self, request_id: &str) -> Result<bool, ChasmError> {
        Ok(!request_id.is_empty()
            && self
                .data()?
                .batches
                .iter()
                .any(|batch| batch.signal_id == request_id))
    }

    /// The calls of other runs that the workflow has taken ([`WorkflowData::taken`]).
    pub(crate) fn taken(&self) -> Result<&[Taken], ChasmError> {
        Ok(&self.data()?.taken)
    }

    /// From now on the workflow has taken these calls and no others.
    pub(crate) fn set_taken(&mut self, taken: Vec<Taken>) -> Result<(), ChasmError> {
        self.data_mut()?.taken = taken;
        Ok(())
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
                    .as_ref()
                    .is_some_and(|task| task.started_event_id.is_some())
        }))
    }

    /// Drop what v1.32.0 keeps only in memory, and so loses when it loads the run again: admitted
    /// updates, whose requests are gone, the speculative workflow task that is to deliver them,
    /// whether or not a worker has started it, and a close attempt (`update/registry.go:189-215 @
    /// v1.32.0`: only updates that are in history or in the mutable state come back).
    ///
    /// Only a task that no change has been stored beside is still a speculative one. The change
    /// makes it a normal task, and that stays.
    ///
    /// Whoever reads a run that this server hasn't changed yet does this first. So nothing has to
    /// go through all runs at a start, and the first change writes the run without them. It writes
    /// no event, and neither does v1.32.0. The dispatch and the timeouts of a task that is dropped
    /// are still staged, and their validators drop them.
    pub fn forget_volatile(&mut self) -> Result<(), ChasmError> {
        let Some(state) = self.state()? else {
            return Ok(());
        };
        let task = state.pending_workflow_task.as_ref();
        let loses_the_task = task.is_some_and(|it| it.task_type == WorkflowTaskType::Speculative);
        self.forget_updates()?;
        if loses_the_task && let Some(mut state) = self.take_state()? {
            state.pending_workflow_task = None;
            self.set_state(&state)?;
        }
        // Nearly every run has nothing to forget. Then the decoded state stays for the reader.
        if self.data()?.close_attempted {
            self.data_mut()?.close_attempted = false;
        }
        Ok(())
    }

    /// Forget the updates that no worker has accepted, and with them a speculative workflow task
    /// that no worker has started. This writes no event.
    pub fn forget_updates(&mut self) -> Result<(), ChasmError> {
        let Some(mut state) = self.state()?.cloned() else {
            return Ok(());
        };
        let (updates, task) = (
            state.admitted_updates.len(),
            state.pending_workflow_task.is_some(),
        );
        forget_lost_updates(&mut state, |_| false);
        if state.admitted_updates.len() != updates || state.pending_workflow_task.is_some() != task
        {
            self.set_state(&state)?;
        }
        Ok(())
    }

    /// Apply a kernel command; on success store the result and stage its tasks.
    ///
    /// The kernel can forget admitted updates whose request nobody has. Here there are none. The
    /// request of an update is held as soon as its admission is durable, and before anybody can
    /// change the run again. It goes only when the update isn't admitted any more. Those that a
    /// restart has lost are forgotten when the run is read ([`Self::forget_volatile`]).
    pub fn apply(
        &mut self,
        command: Command,
        ctx: &mut dyn MutableContext,
    ) -> Result<Transition, WorkflowError> {
        self.apply_unless(command, ctx, |_| Ok(()))
    }

    /// [`Self::apply`], unless `refuse` refuses what the kernel would make of the run. Nothing has
    /// changed then.
    pub fn apply_unless(
        &mut self,
        command: Command,
        ctx: &mut dyn MutableContext,
        refuse: impl FnOnce(&Transition) -> Result<(), WorkflowError>,
    ) -> Result<Transition, WorkflowError> {
        let signal_id = match &command {
            Command::Signal(request) => request.request.request_id.0.clone(),
            Command::SignalWithStart(request) => request.request.request_id.0.clone(),
            _ => String::new(),
        };
        self.apply_as(command, signal_id, ctx, refuse)
    }

    /// [`Self::apply`] for what another workflow asks for.
    ///
    /// The request ID of such a signal is only in its event. A client whose signal has the same ID
    /// repeats nothing, and whether the other workflow does says [`Self::taken`]
    /// ([`Batch::signal_id`]).
    pub(crate) fn apply_call(
        &mut self,
        command: Command,
        ctx: &mut dyn MutableContext,
    ) -> Result<Transition, WorkflowError> {
        self.apply_as(command, String::new(), ctx, |_| Ok(()))
    }

    /// [`Self::apply_unless`]. `signal_id` is the request ID by which a client's signal is known
    /// from now on.
    fn apply_as(
        &mut self,
        command: Command,
        signal_id: String,
        ctx: &mut dyn MutableContext,
        refuse: impl FnOnce(&Transition) -> Result<(), WorkflowError>,
    ) -> Result<Transition, WorkflowError> {
        let loaded = self.loaded()?;
        let before = Before::of(&loaded, Some(&command));
        let close_attempt = close_attempt_after(&command);
        let mut transition = BasicKernel
            .apply(loaded, command)
            .map_err(WorkflowError::Rejected)?;
        let run_key = transition.next_state.run_key;
        before.time_tasks(run_key, &mut transition.history_events);
        refuse(&transition)?;
        self.record(&mut transition, &before, close_attempt, signal_id, ctx)?;
        Ok(transition)
    }

    /// Commit `transition` and arm what it starts: the timeout of a workflow
    /// task that is started now and was not in `before`, and a new run's own
    /// deadlines. `close_attempt` is [`close_attempt_after`]'s answer for the
    /// command, and `signal_id` the request ID of the signal it brings.
    fn record(
        &mut self,
        transition: &mut Transition,
        before: &Before,
        close_attempt: Option<bool>,
        signal_id: String,
        ctx: &mut dyn MutableContext,
    ) -> Result<(), ChasmError> {
        self.commit(transition, before, signal_id, ctx)?;
        let state = &transition.next_state;
        let started_before = started_task(before.task());
        let started = started_task(state.pending_workflow_task.as_ref());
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
            self.stage_workflow_task_timeout(state, before, ctx)?;
        }
        if !before.exists {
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
        let mut transition = BasicKernel
            .start_successor(start.request, start.expiration)
            .map_err(WorkflowError::Rejected)?;
        self.record(
            &mut transition,
            &Before::default(),
            None,
            String::new(),
            ctx,
        )?;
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
        let loaded = self.loaded()?;
        let before = Before::of(&loaded, None);
        let mut transition = BasicKernel
            .apply_activity_started(loaded, request)
            .map_err(WorkflowError::Rejected)?;
        self.commit(&mut transition, &before, String::new(), ctx)?;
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
        let mut state = self.take_state()?.ok_or(ChasmError::ExecutionNotFound)?;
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
        self.store(state, ctx)?;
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
    #[allow(
        clippy::too_many_arguments,
        reason = "these are the parts of the worker's request"
    )]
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
        let state = self.state()?.ok_or(ChasmError::ExecutionNotFound)?;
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
                self.retry(activity, attempt, dispatch_at, failure, now, ctx)?;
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
    fn retry(
        &mut self,
        mut activity: ActivityState,
        attempt: u32,
        dispatch_at: OffsetDateTime,
        failure: Payload,
        now: OffsetDateTime,
        ctx: &mut dyn MutableContext,
    ) -> Result<(), ChasmError> {
        let mut state = self.take_state()?.ok_or(ChasmError::ExecutionNotFound)?;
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
        self.store(state, ctx)?;
        stage_activity(ctx, &activity, dispatch_at, now)
    }

    /// The CHASM lifecycle, read from the stored code without decoding the state.
    /// It closes with the run.
    pub fn lifecycle(&self) -> LifecycleState {
        match self.data().map_or(0, |d| d.lifecycle) {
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
