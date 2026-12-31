//! When a run's tasks still hold, and what the deadlines among them do.

use std::sync::atomic::Ordering;

use time::{Duration, OffsetDateTime};
use tokeira_chasm::{
    ChasmError, Context, Library, MutableContext, PureTaskHandler, RegistryBuilder,
    SideEffectTaskHandler, Task, TaskOutcome, TaskValidity,
};
use tokeira_kernel::{
    ActivityResolvedRequest, ActivityState, Command, NexusCancellationRetryRequest,
    NexusOperationCancellationState, NexusOperationResolvedRequest, NexusOperationRetryRequest,
    NexusResolution, PendingNexusOperation, PendingWorkflowTask, RetryState, TimerDueRequest,
    WORKFLOW_START_DELAY_TIMER_ID, WorkflowExecutionTimedOutRequest,
    WorkflowStartDelayElapsedRequest, WorkflowState, WorkflowTaskTimedOutRequest,
    WorkflowTaskTimeoutType, WorkflowTimeoutType, deadline_after,
};
use tokeira_runtime::{
    decisions::started_event_inputs, evaluate_nexus_timeout, retried_timeout_failure,
    retry::ActivityFailure,
};
use tokeira_types::{LogicalTaskSeq, RequestContext, RunId, Uuid};

use super::{
    LIBRARY, TASK_DISAGREEMENTS, WorkflowError, WorkflowRun, at,
    effects::{Retry, fired_kind, retry_decision},
    internal, nanos, stage,
    tasks::{
        ActivityDispatch, ActivityRetryDue, ActivityTimeout, CrossRunEffect, NexusCancelRetryDue,
        NexusRetryDue, NexusTimeout, RunTimeout, TimeoutKind, TimerFire, WorkflowTaskDispatch,
        WorkflowTaskScheduleTimeout, WorkflowTaskTimeout, heartbeat_deadline,
    },
};
use crate::{
    callback::CallbackDelivery,
    successor::{Continuation, timeout_continuation},
};

/// The run's state while it is open. A run's tasks are for an open run:
/// a close ends its workflow tasks, activities and timers, and v1.32.0 skips the
/// transfer tasks of a closed source (`processCancelExecution`,
/// `processSignalExecution`, `transfer_queue_active_task_executor.go:511-815`
/// @ v1.32.0). So these validators start here, and the close's own
/// commit drops the tasks. Only what a close itself leaves owed stays
/// ([`CrossRunHandler`]).
fn current_state(c: &WorkflowRun) -> Option<&WorkflowState> {
    c.state().ok().flatten().filter(|state| state.is_open())
}

/// The workflow task `logical_seq`, if it waits for a worker.
pub(crate) fn task_waiting(
    state: &WorkflowState,
    logical_seq: LogicalTaskSeq,
) -> Option<&PendingWorkflowTask> {
    let task = state.pending_workflow_task.as_ref();
    task.filter(|task| task.logical_seq == logical_seq && task.started_event_id.is_none())
}

impl WorkflowTaskDispatch {
    /// When this task of the run in `state` was added, if it waits for a worker.
    pub(crate) fn waits_since(&self, state: &WorkflowState) -> Option<OffsetDateTime> {
        let task = task_waiting(state, LogicalTaskSeq(self.logical_seq));
        task.map(|task| task.scheduled_at)
    }
}

impl ActivityDispatch {
    /// When this attempt of an activity of the run in `state` was added, if it waits for a worker.
    pub(crate) fn waits_since(&self, state: &WorkflowState) -> Option<OffsetDateTime> {
        let activity = (self.activity_id.as_str(), self.scheduled_event_id);
        let activity = attempt_waiting(state, activity, self.attempt, self.stamp)?;
        let of_attempt = activity.current_attempt_scheduled_at;
        Some(of_attempt.unwrap_or(activity.scheduled_at))
    }
}

/// Whether the timer `timer_id` runs that `started_event_id` has started. Another timer can have
/// had the same ID before it.
pub(super) fn timer_runs(state: &WorkflowState, timer_id: &str, started_event_id: i64) -> bool {
    let timer = state.timers.get(timer_id);
    timer.is_some_and(|timer| timer.started_event_id == started_event_id)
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

/// Whether an open run in `state` still wants `effect` done, which is as long as it holds a
/// pending entry for it. A closed run wants none of these. What it owes is in the list that its
/// close wrote ([`super::WorkflowData::post_close`]).
pub(super) fn wants(state: &WorkflowState, effect: &CrossRunEffect) -> bool {
    if !state.is_open() {
        return false;
    }
    match effect {
        CrossRunEffect::SignalExternal { initiated_event_id } => state
            .pending_external_signals
            .contains_key(initiated_event_id),
        CrossRunEffect::CancelExternal { initiated_event_id } => state
            .pending_external_cancels
            .contains_key(initiated_event_id),
        CrossRunEffect::StartChild { initiated_event_id } => {
            unstarted_child(state, *initiated_event_id)
        }
        CrossRunEffect::ReleaseChild { initiated_event_id } => state
            .outbound
            .as_ref()
            .and_then(|outbound| outbound.child_releases.get(initiated_event_id))
            .is_some_and(|release| release.parent_started_event_id.is_some()),
        CrossRunEffect::NexusStart {
            scheduled_event_id,
            attempt,
        } => pending_nexus(state, *scheduled_event_id).is_some_and(|op| {
            !op.started
                && op.attempt == *attempt
                && op.next_attempt_at.is_none()
                && !op.delivery_stopped
        }),
        CrossRunEffect::NexusCancel {
            scheduled_event_id,
            requested_event_id,
            attempt,
        } => pending_nexus(state, *scheduled_event_id)
            .filter(|op| !op.delivery_stopped)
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
pub(super) fn nexus_deadline(op: &PendingNexusOperation) -> Option<OffsetDateTime> {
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
            TASK_DISAGREEMENTS.fetch_add(1, Ordering::Relaxed);
            tracing::warn!(task, ?reject, "the kernel rejected a task CHASM kept valid");
            Ok(())
        }
        Err(WorkflowError::Chasm(error)) => Err(error),
    }
}

/// Side-effect dispatch handlers: matching consumes the tasks; outcomes come back
/// as requests (a worker's poll and response), not as task outcomes.
#[derive(Debug, Clone, Copy)]
struct WorkflowTaskDispatchHandler;

impl SideEffectTaskHandler for WorkflowTaskDispatchHandler {
    type Component = WorkflowRun;
    type Task = WorkflowTaskDispatch;

    fn validate(&self, c: &WorkflowRun, t: &WorkflowTaskDispatch, _: &dyn Context) -> TaskValidity {
        let task = LogicalTaskSeq(t.logical_seq);
        validity(current_state(c).is_some_and(|s| task_waiting(s, task).is_some()))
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
#[derive(Debug, Clone, Copy)]
struct ActivityDispatchHandler;

/// The pending activity `activity_id`, if it is still the one that `scheduled_event_id`
/// scheduled. One completion can cancel an activity that no worker has started and schedule
/// another under its ID, and that one begins with the same attempt and stamp.
fn scheduled<'a>(
    state: &'a WorkflowState,
    activity_id: &str,
    scheduled_event_id: i64,
) -> Option<&'a ActivityState> {
    state
        .activities
        .get(activity_id)
        .filter(|activity| activity.schedule_event_id == scheduled_event_id)
}

/// The activity of an open run that waits for a worker with this attempt. A closed run keeps the
/// activities that it had.
pub(crate) fn attempt_waiting<'a>(
    state: &'a WorkflowState,
    (activity_id, scheduled_event_id): (&str, i64),
    attempt: u32,
    stamp: u64,
) -> Option<&'a ActivityState> {
    scheduled(state, activity_id, scheduled_event_id).filter(|activity| {
        state.is_open()
            && activity.attempt == attempt
            && activity.stamp == stamp
            && activity.started_event_id.is_none()
    })
}

impl SideEffectTaskHandler for ActivityDispatchHandler {
    type Component = WorkflowRun;
    type Task = ActivityDispatch;

    fn validate(&self, c: &WorkflowRun, t: &ActivityDispatch, _: &dyn Context) -> TaskValidity {
        let activity = (t.activity_id.as_str(), t.scheduled_event_id);
        let waiting = |s| attempt_waiting(s, activity, t.attempt, t.stamp);
        validity(current_state(c).and_then(waiting).is_some())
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
/// For an open run the outcome is recorded with an ordinary kernel
/// command on this run (`ExternalSignalResolvedV2`, `ChildStartConfirmed`,
/// ...), which removes the pending entry the validator looks for, so that same
/// commit drops the task. A duplicate delivery (a restart's rebuild racing a
/// retry) finds the entry gone, or the kernel refuses the second resolution,
/// and does nothing. A closed run's effects stay valid for good, as its
/// [post-close list](super::WorkflowData::post_close) does. The engine hands
/// them out once, at the close; what a crash cut off is read from the list.
#[derive(Debug, Clone, Copy)]
struct CrossRunHandler;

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
#[derive(Debug, Clone, Copy)]
struct TimerFireHandler;

impl PureTaskHandler for TimerFireHandler {
    type Component = WorkflowRun;
    type Task = TimerFire;

    fn validate(&self, c: &WorkflowRun, t: &TimerFire, _: &dyn Context) -> TaskValidity {
        validity(current_state(c).is_some_and(|s| timer_runs(s, &t.timer_id, t.started_event_id)))
    }

    fn execute(
        &self,
        c: &mut WorkflowRun,
        t: &TimerFire,
        ctx: &mut dyn MutableContext,
    ) -> Result<(), ChasmError> {
        let fired_at = at(ctx.now_unix_nanos());
        // The kernel keeps a delayed first workflow task (a start delay, or the
        // backoff v1.32.0 puts between continue-as-new runs) as a timer, but it
        // is a workflow backoff timer, which schedules the first task and
        // records no `TimerFired` (`executeWorkflowBackoffTimerTask` vs
        // `executeUserTimerTimeoutTask`, timer_queue_active_task_executor.go:467,
        // 142 @ v1.32.0). No event has started it. A workflow can give a timer
        // of its own the same name, and that one has a `TimerStarted`.
        let delays_the_start =
            t.timer_id == WORKFLOW_START_DELAY_TIMER_ID && t.started_event_id == 0;
        let command = if delays_the_start {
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

/// Times out a pending Nexus operation whose deadline passed, or re-arms at
/// its next deadline when none has (one armed at schedule-to-start, say, for
/// an operation that has started since). v1.32.0 checks the same deadlines
/// when its timeout tasks fire (`components/nexusoperations/executors.go:615-678`
/// @ v1.32.0); the normal engine's scanner uses the same evaluation.
#[derive(Debug, Clone, Copy)]
struct NexusTimeoutHandler;

impl PureTaskHandler for NexusTimeoutHandler {
    type Component = WorkflowRun;
    type Task = NexusTimeout;

    fn validate(&self, c: &WorkflowRun, t: &NexusTimeout, _: &dyn Context) -> TaskValidity {
        validity(current_state(c).is_some_and(|s| pending_nexus(s, t.scheduled_event_id).is_some()))
    }

    fn execute(
        &self,
        c: &mut WorkflowRun,
        t: &NexusTimeout,
        ctx: &mut dyn MutableContext,
    ) -> Result<(), ChasmError> {
        let now = at(ctx.now_unix_nanos());
        let state = c.state()?.ok_or(ChasmError::ExecutionNotFound)?;
        let Some(op) = pending_nexus(state, t.scheduled_event_id).cloned() else {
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
#[derive(Debug, Clone, Copy)]
struct NexusRetryDueHandler;

impl PureTaskHandler for NexusRetryDueHandler {
    type Component = WorkflowRun;
    type Task = NexusRetryDue;

    fn validate(&self, c: &WorkflowRun, t: &NexusRetryDue, _: &dyn Context) -> TaskValidity {
        validity(current_state(c).is_some_and(|s| {
            pending_nexus(s, t.scheduled_event_id)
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
        let Some(op) = pending_nexus(state, t.scheduled_event_id) else {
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
#[derive(Debug, Clone, Copy)]
struct NexusCancelRetryDueHandler;

impl PureTaskHandler for NexusCancelRetryDueHandler {
    type Component = WorkflowRun;
    type Task = NexusCancelRetryDue;

    fn validate(&self, c: &WorkflowRun, t: &NexusCancelRetryDue, _: &dyn Context) -> TaskValidity {
        validity(current_state(c).is_some_and(|s| {
            pending_nexus(s, t.scheduled_event_id)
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
        let Some(op) = pending_nexus(state, t.scheduled_event_id) else {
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
#[derive(Debug, Clone, Copy)]
struct ActivityRetryDueHandler;

impl PureTaskHandler for ActivityRetryDueHandler {
    type Component = WorkflowRun;
    type Task = ActivityRetryDue;

    fn validate(&self, c: &WorkflowRun, t: &ActivityRetryDue, _: &dyn Context) -> TaskValidity {
        let activity = (t.activity_id.as_str(), t.scheduled_event_id);
        let waiting = |s| attempt_waiting(s, activity, t.attempt, t.stamp);
        validity(current_state(c).and_then(waiting).is_some())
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
#[derive(Debug, Clone, Copy)]
struct WorkflowTaskTimeoutHandler;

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
#[derive(Debug, Clone, Copy)]
struct WorkflowTaskScheduleTimeoutHandler;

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
/// `timer_queue_active_task_executor.go:807-845` @ v1.32.0). A run timeout
/// retries the run or continues it on its cron schedule when v1.32.0 would
/// ([`timeout_continuation`], `executeWorkflowRunTimeoutTask`,
/// :645-805 there). The close then names the next run, and whoever carries this
/// task out has to start that run in the same record.
#[derive(Debug, Clone, Copy)]
struct RunTimeoutHandler;

impl PureTaskHandler for RunTimeoutHandler {
    type Component = WorkflowRun;
    type Task = RunTimeout;

    fn validate(&self, c: &WorkflowRun, _: &RunTimeout, _: &dyn Context) -> TaskValidity {
        validity(current_state(c).is_some())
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
            let first = c
                .event(1)?
                .ok_or_else(|| ChasmError::Internal("a run has no start event".into()))?;
            let started = started_event_inputs(&first).map_err(internal("read the start event"))?;
            // The successor's run id is chosen here and committed with the
            // close; a timeout that does not commit chose nothing.
            match timeout_continuation(state, &started, now) {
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
#[derive(Debug, Clone, Copy)]
struct ActivityTimeoutHandler;

impl PureTaskHandler for ActivityTimeoutHandler {
    type Component = WorkflowRun;
    type Task = ActivityTimeout;

    fn validate(&self, c: &WorkflowRun, t: &ActivityTimeout, _: &dyn Context) -> TaskValidity {
        validity(current_state(c).is_some_and(|s| {
            let Some(activity) = scheduled(s, &t.activity_id, t.scheduled_event_id) else {
                return false;
            };
            let same_attempt = activity.attempt == t.attempt && activity.stamp == t.stamp;
            match t.kind {
                // Per attempt: holds while the attempt it was armed for runs.
                TimeoutKind::StartToClose | TimeoutKind::Heartbeat => {
                    same_attempt && activity.started_event_id.is_some()
                }
                // Per attempt: holds while the attempt it was armed for waits.
                TimeoutKind::ScheduleToStart => same_attempt && activity.started_event_id.is_none(),
                // Spans every attempt: holds while the activity is open.
                TimeoutKind::ScheduleToClose => true,
            }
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
        // deadline instead of timing out. v1.32.0 keeps one heartbeat timer per
        // attempt the same way: a fired heartbeat timer clears its mark, and
        // the attempt's next timer is created at the deadline the latest
        // heartbeat gives (`executeActivityTimeoutTask`,
        // `timer_queue_active_task_executor.go:202`, `CreateNextActivityTimer`,
        // `timer_sequence.go:118` @ v1.32.0).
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
            // v1.32.0 keeps that mark with the run, so it stores the run.
            let state = c.take_state()?.ok_or(ChasmError::ExecutionNotFound)?;
            return c.store(state, ctx);
        }
        let kind = fired_kind(t, state.run_key, &activity);
        let classification = ActivityFailure::Timeout(kind.proto());
        match retry_decision(&activity, &classification, now) {
            Retry::Again { attempt, backoff } => {
                let dispatch_at = deadline_after(now, backoff);
                let failure = retried_timeout_failure(kind.violation());
                c.retry(activity, attempt, dispatch_at, failure, now, ctx)
            }
            Retry::No(retry_state) => apply_from_task(
                c,
                Command::ActivityResolved(ActivityResolvedRequest {
                    activity_id: t.activity_id.clone(),
                    // A timeout has no worker to name.
                    worker_version: None,
                    resolution: kind.terminal(retry_state, &activity),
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

/// The fast-path library: the workflow root with its tasks, and the deliveries of callbacks, which
/// have none.
#[derive(Debug)]
pub struct FastPathLibrary;

impl Library for FastPathLibrary {
    const NAME: &'static str = LIBRARY;

    fn register(builder: &mut RegistryBuilder) -> Result<(), ChasmError> {
        builder
            .register_root::<WorkflowRun>(Self::NAME)?
            .register_root::<CallbackDelivery>(Self::NAME)?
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
            .register_pure_task(Self::NAME, NexusCancelRetryDueHandler)?;
        Ok(())
    }
}
