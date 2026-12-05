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
//! | an activity is first scheduled, or starts | pure [`ActivityTimeout`] for schedule-to-close, start-to-close |
//!
//! Any other dispatch op (child workflows, external signals and cancels, Nexus,
//! completion callbacks) and any speculative workflow task is out of the spike's
//! stage 1 and is refused with [`ChasmError::Unsupported`], never ignored.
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
    Command, DispatchOp, HistoryEvent, Kernel as _, LoadedRun, Reject, RetryState, StartRequest,
    TimerDueRequest, TimerOp, Transition, WorkflowState, WorkflowTaskTimedOutRequest,
    WorkflowTaskTimeoutType, deadline_after,
};
use tokeira_runtime::retry::{
    ActivityFailure, RetryDecision, RetryExhaustedReason, evaluate_activity_retry,
};
use tokeira_storage::codec::{
    decode_history_events, decode_history_principals, decode_workflow_state, encode_history_events,
    encode_history_principals, encode_workflow_state,
};
use tokeira_types::{
    EventPrincipal, ExecutionStatus, LogicalTaskSeq, Payload, RequestContext, RunKey,
    WorkerIdentity,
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

fn internal(context: &str) -> impl Fn(anyhow::Error) -> ChasmError + '_ {
    move |e| ChasmError::Internal(format!("{context}: {e:#}"))
}

fn at(nanos: i64) -> OffsetDateTime {
    OffsetDateTime::from_unix_timestamp_nanos(i128::from(nanos))
        .unwrap_or(OffsetDateTime::UNIX_EPOCH)
}

fn nanos(time: OffsetDateTime) -> i64 {
    i64::try_from(time.unix_timestamp_nanos()).unwrap_or(i64::MAX)
}

fn lifecycle_code(status: ExecutionStatus) -> i32 {
    match status {
        ExecutionStatus::Running | ExecutionStatus::Paused => 0,
        ExecutionStatus::Completed | ExecutionStatus::ContinuedAsNew => 1,
        _ => 2,
    }
}

fn stage<T: Task>(ctx: &mut dyn MutableContext, task: &T) -> Result<(), ChasmError> {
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

    /// Whether the kernel asked to remember `request_id`.
    pub fn has_request(&self, request_id: &str) -> Result<bool, ChasmError> {
        Ok(self.data()?.request_ids.iter().any(|r| r == request_id))
    }

    /// Bytes of history held, encoded.
    pub fn history_bytes(&self) -> Result<usize, ChasmError> {
        Ok(self.data()?.history.iter().map(Vec::len).sum())
    }

    /// Apply a kernel command; on success store the result and stage its tasks.
    pub fn apply(
        &mut self,
        command: Command,
        ctx: &mut dyn MutableContext,
    ) -> Result<Transition, WorkflowError> {
        let started_task = matches!(command, Command::WorkflowTaskStarted(_));
        let transition = BasicKernel
            .apply(self.loaded()?, command)
            .map_err(WorkflowError::Rejected)?;
        self.commit(&transition, ctx)?;
        if started_task {
            self.stage_workflow_task_timeout(&transition.next_state, ctx)?;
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
        if let Some(activity) = transition.next_state.activities.get(&activity_id)
            && let (Some(started), Some(timeout)) =
                (activity.started_at, activity.start_to_close_timeout)
        {
            stage(
                ctx,
                &ActivityTimeout {
                    activity_id,
                    attempt: activity.attempt,
                    stamp: activity.stamp,
                    kind: TimeoutKind::StartToClose,
                    fire_at_nanos: nanos(deadline_after(started, timeout)),
                },
            )?;
        }
        Ok(transition)
    }

    /// Resolve a failed attempt: retry it if its policy allows, else fail the
    /// activity through the kernel.
    pub fn fail_activity(
        &mut self,
        activity_id: &str,
        failure: Payload,
        classification: &ActivityFailure,
        identity: Option<WorkerIdentity>,
        request: RequestContext,
        ctx: &mut dyn MutableContext,
    ) -> Result<FailOutcome, WorkflowError> {
        let now = at(ctx.now_unix_nanos());
        let state = self
            .state()?
            .ok_or(WorkflowError::Chasm(ChasmError::ExecutionNotFound))?;
        let activity =
            state.activities.get(activity_id).cloned().ok_or_else(|| {
                ChasmError::FailedPrecondition(format!("no activity {activity_id}"))
            })?;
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
                DispatchOp::EnqueueWorkflowTask {
                    logical_seq,
                    speculative: false,
                    ..
                } => stage(
                    ctx,
                    &WorkflowTaskDispatch {
                        logical_seq: logical_seq.0,
                        task_queue: state.current_workflow_task_queue().0.clone(),
                        run_key: state.run_key,
                        last_event_id: state.last_event_id,
                    },
                )?,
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
                other => {
                    return Err(ChasmError::Unsupported(format!(
                        "the fast path's stage 1 does not support {}",
                        dispatch_name(other)
                    )));
                }
            }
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

fn dispatch_name(op: &DispatchOp) -> &'static str {
    match op {
        DispatchOp::EnqueueWorkflowTask { .. } => "speculative workflow tasks",
        DispatchOp::RecordSpeculativeOutcome { .. }
        | DispatchOp::RecordSpeculativeTimeout { .. } => "speculative workflow tasks",
        DispatchOp::EnqueueActivityTask { .. } => "activities",
        DispatchOp::StartChildWorkflow { .. }
        | DispatchOp::TerminateChild { .. }
        | DispatchOp::CancelChild { .. } => "child workflows",
        DispatchOp::SignalExternalWorkflow { .. } => "signalling another workflow",
        DispatchOp::RequestCancelExternalWorkflow { .. } => "cancelling another workflow",
        DispatchOp::ScheduleNexusOperation { .. } | DispatchOp::CancelNexusOperation { .. } => {
            "Nexus operations"
        }
        DispatchOp::DispatchCompletionCallback { .. } => "completion callbacks",
    }
}

/// Stage an activity attempt's dispatch: now if due, else a pure task at its time.
fn stage_activity(
    ctx: &mut dyn MutableContext,
    activity: &ActivityState,
    dispatch_at: OffsetDateTime,
    now: OffsetDateTime,
) -> Result<(), ChasmError> {
    if dispatch_at <= now {
        stage(ctx, &ActivityDispatch::of(activity))
    } else {
        stage(
            ctx,
            &ActivityRetryDue {
                activity_id: activity.activity_id.clone(),
                attempt: activity.attempt,
                stamp: activity.stamp,
                fire_at_nanos: nanos(dispatch_at),
            },
        )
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
    fn terminate(
        &mut self,
        _ctx: &mut dyn MutableContext,
        _reason: &TerminateReason,
    ) -> Result<(), ChasmError> {
        Err(ChasmError::Unsupported(
            "terminating a workflow is out of the fast path's stage 1".into(),
        ))
    }

    fn context_metadata(&self) -> &ContextMetadata {
        &self.meta
    }
}

// List and count are out of the spike's scope: the component contributes no
// visibility, and the engine's visibility sink is never asked to project it.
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

/// Hand a scheduled workflow task to matching.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorkflowTaskDispatch {
    /// The task's logical sequence.
    pub logical_seq: u64,
    /// The task queue it goes to.
    pub task_queue: String,
    /// The run, so the dispatcher can wake history long-polls without a read.
    pub run_key: RunKey,
    /// The run's last event when the task was scheduled. A transition a pure
    /// task drives (a timer firing, a timeout) appends events outside any
    /// request, and this dispatch is the one effect every such transition that
    /// changes what a worker sees produces.
    pub last_event_id: i64,
}
postcard_task!(
    WorkflowTaskDispatch,
    TaskKind::SideEffect,
    "fastpath.workflow_task_dispatch",
    |_| None
);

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

/// Which activity timeout a deadline is.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum TimeoutKind {
    /// Start-to-close: one attempt ran too long.
    StartToClose,
    /// Schedule-to-close: the whole activity, across attempts, ran too long.
    ScheduleToClose,
}

impl TimeoutKind {
    /// The proto `TimeoutType` value.
    fn proto(self) -> i32 {
        match self {
            Self::StartToClose => 1,
            Self::ScheduleToClose => 3,
        }
    }

    fn name(self) -> &'static str {
        match self {
            Self::StartToClose => "StartToClose",
            Self::ScheduleToClose => "ScheduleToClose",
        }
    }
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

fn current_state(c: &WorkflowRun) -> Option<WorkflowState> {
    c.state().ok().flatten()
}

fn validity(keep: bool) -> TaskValidity {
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
        apply_from_task(
            c,
            Command::TimerDue(TimerDueRequest {
                timer_id: t.timer_id.clone(),
                fired_at,
            }),
            ctx,
            TimerFire::FQN,
        )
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
                    TimeoutKind::StartToClose => {
                        a.attempt == t.attempt && a.stamp == t.stamp && a.started_event_id.is_some()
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
        let failure = ActivityFailure::Timeout(t.kind.proto());
        match retry_decision(&activity, &failure, now) {
            Retry::Again { attempt, backoff } => {
                let dispatch_at = deadline_after(now, backoff);
                c.retry(state, activity, attempt, dispatch_at, None, now, ctx)
            }
            Retry::No(retry_state) => apply_from_task(
                c,
                Command::ActivityResolved(ActivityResolvedRequest {
                    activity_id: t.activity_id.clone(),
                    resolution: ActivityResolution::TimedOut {
                        timeout_type: t.kind.name().to_owned(),
                        retry_state,
                        failure: None,
                    },
                    worker_identity: None,
                    request: RequestContext::unattributed(now),
                    now,
                }),
                ctx,
                ActivityTimeout::FQN,
            ),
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
            .register_pure_task(Self::NAME, TimerFireHandler)?
            .register_pure_task(Self::NAME, ActivityRetryDueHandler)?
            .register_pure_task(Self::NAME, WorkflowTaskTimeoutHandler)?
            .register_pure_task(Self::NAME, ActivityTimeoutHandler)?;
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

/// Encode component data for a start request.
pub fn encode_data(data: &WorkflowData) -> Vec<u8> {
    data.encode_to_vec()
}
