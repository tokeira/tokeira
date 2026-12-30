//! From a kernel transition to what the run stores: the new state, the batch that it adds,
//! and the tasks that its effects call for.

use time::{Duration, OffsetDateTime};
use tokeira_chasm::{ChasmError, MutableContext};
use tokeira_kernel::{
    ActivityState, Command, DispatchOp, HistoryEventKind, ParentClosePolicy, RetryState, TimerOp,
    Transition, WorkflowState, WorkflowTaskFailedCause, WorkflowTaskTimeoutType, deadline_after,
};
use tokeira_runtime::{
    ActivityTrackingEntry, TimeoutViolation,
    decisions::{
        ActivityRetryBackoff, ActivityRetryDecision, activity_retry, exhausted_retry_state,
    },
    evaluate_activity_timeout,
    retry::ActivityFailure,
};
use tokeira_storage::codec::{
    encode_history_events, encode_history_principals, encode_workflow_state,
};
use tokeira_types::{LogicalTaskSeq, RunKey, ShardId};

use super::{
    Batch, WorkflowRun, at,
    handlers::nexus_deadline,
    internal, lifecycle_code, nanos, stage,
    tasks::{
        ActivityDispatch, ActivityRetryDue, ActivityTimeout, CrossRunEffect, NexusTimeout,
        RunTimeout, TimeoutKind, TimerFire, WorkflowTaskDispatch, WorkflowTaskScheduleTimeout,
        WorkflowTaskTimeout, heartbeat_deadline, speculative_timeout,
    },
};
use crate::{child::child_run, successor::continues};

/// What `transition` adds to the run for good, and `signal_id` with it; `None` if nothing.
fn batch(transition: &Transition, signal_id: String) -> Result<Option<Batch>, ChasmError> {
    let events = if transition.history_events.is_empty() {
        Vec::new()
    } else {
        encode_history_events(&transition.history_events).map_err(internal("encode history"))?
    };
    let principals = if transition.event_principals.iter().any(Option::is_some) {
        encode_history_principals(&transition.event_principals)
            .map_err(internal("encode principals"))?
    } else {
        Vec::new()
    };
    let batch = Batch {
        events,
        principals,
        signal_id,
    };
    Ok((batch != Batch::default()).then_some(batch))
}

impl WorkflowRun {
    /// Store a kernel transition, with the ID of the signal it brings, and stage the tasks
    /// its effects call for.
    pub(super) fn commit(
        &mut self,
        transition: &Transition,
        signal_id: String,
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
            data.batches.extend(batch(transition, signal_id)?);
        }
        for event in &transition.history_events {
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
                // it goes back in the start's response. v1.32.0 writes no
                // transfer task for it (`AddFirstWorkflowTaskScheduled` with
                // `bypassTaskGeneration`, `create_workflow_util.go:181-190` @
                // v1.32.0), so it never reaches a queue.
                DispatchOp::EnqueueWorkflowTask { logical_seq, .. }
                    if state.pending_workflow_task.as_ref().is_some_and(|task| {
                        task.logical_seq == *logical_seq && task.started_event_id.is_some()
                    }) => {}
                // A speculative task (an update's, on a run with no task pending)
                // goes through the same durable dispatch as a normal one, where
                // v1.32.0 adds it to matching directly
                // (`updateworkflow/api.go:227-262` @ v1.32.0). What a client sees
                // is the same: the kernel writes no events for it until it
                // completes with something to keep. Its schedule-to-start
                // deadline, the five seconds v1.32.0 gives a speculative task on
                // the normal queue (`service/history/tasks/workflow_task_timer.go:15-18`
                // @ v1.32.0) or a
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
                    if activity.attempt == 1 {
                        stage_schedule_to_close(ctx, activity)?;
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
                    policy: match op {
                        DispatchOp::TerminateChild { .. } => ParentClosePolicy::Terminate,
                        _ => ParentClosePolicy::RequestCancel,
                    },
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
                // closing transition, one op each. The run's state names them,
                // so one debt stands for all.
                DispatchOp::DispatchCompletionCallback { .. } => {
                    if !post_close.contains(&CrossRunEffect::DeliverCallbacks) {
                        post_close.push(CrossRunEffect::DeliverCallbacks);
                    }
                }
                // Metrics, counted once the transition commits: an outcome by
                // the request that applied it, a timeout by the dispatch of
                // the task it schedules
                // ([`WorkflowTaskDispatch::speculative_timeout`]).
                DispatchOp::RecordSpeculativeOutcome { .. }
                | DispatchOp::RecordSpeculativeTimeout { .. } => {}
            }
        }
        // An eager activity: the completion that scheduled it started it too, for
        // the worker that completed, so the kernel asks for no dispatch and only
        // its deadlines are armed here. v1.32.0 leaves out the transfer task the
        // same way (`bypassActivityTaskGeneration`,
        // `workflow_task_completed_handler.go:542-561` @ v1.32.0).
        for event in &transition.history_events {
            if matches!(event.kind, HistoryEventKind::ActivityTaskScheduled { .. })
                && let Some(activity) = state.activities.values().find(|activity| {
                    activity.schedule_event_id == event.event_id && activity.started_at.is_some()
                })
            {
                stage_schedule_to_close(ctx, activity)?;
                stage_started_activity(ctx, activity)?;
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

    /// Arm the start-to-close timeout of the run's started workflow task.
    pub(super) fn stage_workflow_task_timeout(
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

/// The run as a transition found it.
#[derive(Clone, Copy)]
pub(super) enum Before {
    /// The transition starts the run.
    Absent,
    /// The run existed, with this started workflow task.
    Open(Option<(LogicalTaskSeq, i64)>),
}

/// The run's started workflow task, by the incarnation and started event its
/// timeout is fenced on.
pub(super) fn started_task(state: &WorkflowState) -> Option<(LogicalTaskSeq, i64)> {
    let task = state.pending_workflow_task.as_ref()?;
    Some((task.logical_seq, task.started_event_id?))
}

/// How `command` leaves the run's close-attempt record, if it closes a started
/// workflow task: set by a failure for `UnhandledCommand` (a close command that
/// bounced off events that arrived meanwhile), cleared by any other closure
/// (`workflow_task_state_machine.go:963, 1132-1147` @ v1.32.0; the normal
/// engine's lane applies the same rule). `None` leaves the record as it is.
pub(super) fn close_attempt_after(command: &Command) -> Option<bool> {
    match command {
        Command::WorkflowTaskFailed(request) | Command::WorkflowTaskCompletionFailed(request) => {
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

/// Arm a new run's execution and run timeouts, at the deadlines v1.32.0 sets
/// when it writes the started event (`mutable_state_impl.go:3063-3084`,
/// `task_generator.go:127-192` `GenerateWorkflowStartTasks` @ v1.32.0): the
/// chain's deadline, which the start event records (`recorded`), and the run
/// timeout from when the run begins executing, after any start delay. A zero
/// timeout is no timeout. The normal engine computes the same deadlines
/// (`tokeira-runtime`, `timeout.rs`).
///
/// v1.32.0 caps the run's deadline at the chain's; here the chain's own timer
/// ends the run first.
pub(super) fn stage_run_timeouts(
    state: &WorkflowState,
    recorded: Option<OffsetDateTime>,
    ctx: &mut dyn MutableContext,
) -> Result<(), ChasmError> {
    if let Some(deadline) = state.execution_expiration(recorded) {
        stage(
            ctx,
            &RunTimeout {
                execution: true,
                fire_at_nanos: nanos(deadline),
            },
        )?;
    }
    if let Some(timeout) = state.workflow_run_timeout.filter(|t| t.is_positive()) {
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
pub(super) fn stage_activity(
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
                scheduled_event_id: activity.schedule_event_id,
                attempt: activity.attempt,
                stamp: activity.stamp,
                fire_at_nanos: nanos(dispatch_at),
            },
        )?;
    }
    // Every attempt gets its own schedule-to-start deadline, from the time the
    // attempt is scheduled for (after any backoff), as v1.32.0 arms one per
    // attempt from `ScheduledTime` (`getActivityScheduleToStartTimeout`,
    // timer_sequence.go:292-326 @ v1.32.0).
    if let Some(deadline) = schedule_to_start_deadline(activity) {
        stage_timeout(ctx, activity, TimeoutKind::ScheduleToStart, deadline)?;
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

/// Arm an activity's schedule-to-close deadline, which spans its attempts.
fn stage_schedule_to_close(
    ctx: &mut dyn MutableContext,
    activity: &ActivityState,
) -> Result<(), ChasmError> {
    let Some(timeout) = activity
        .schedule_to_close_timeout
        .filter(|timeout| timeout.is_positive())
    else {
        return Ok(());
    };
    stage_timeout(
        ctx,
        activity,
        TimeoutKind::ScheduleToClose,
        deadline_after(activity.scheduled_at, timeout),
    )
}

/// Arm one of an activity's deadlines.
fn stage_timeout(
    ctx: &mut dyn MutableContext,
    activity: &ActivityState,
    kind: TimeoutKind,
    deadline: OffsetDateTime,
) -> Result<(), ChasmError> {
    stage(
        ctx,
        &ActivityTimeout {
            activity_id: activity.activity_id.clone(),
            scheduled_event_id: activity.schedule_event_id,
            attempt: activity.attempt,
            stamp: activity.stamp,
            kind,
            fire_at_nanos: nanos(deadline),
        },
    )
}

/// Arm the deadlines of an attempt that has just started.
pub(super) fn stage_started_activity(
    ctx: &mut dyn MutableContext,
    activity: &ActivityState,
) -> Result<(), ChasmError> {
    let start_to_close = activity
        .started_at
        .zip(
            activity
                .start_to_close_timeout
                .filter(|timeout| timeout.is_positive()),
        )
        .map(|(started, timeout)| deadline_after(started, timeout));
    // One heartbeat deadline per attempt, armed at its start. Heartbeats
    // move the deadline without arming another; the armed one re-arms
    // itself when it fires early (see [`ActivityTimeoutHandler`]).
    for (kind, deadline) in [
        (TimeoutKind::StartToClose, start_to_close),
        (TimeoutKind::Heartbeat, heartbeat_deadline(activity)),
    ] {
        if let Some(deadline) = deadline {
            stage_timeout(ctx, activity, kind, deadline)?;
        }
    }
    Ok(())
}

/// The timeout an attempt resolves with when the deadline `t` fires. Deadlines
/// that fall together fire in timeout-type order (`TimerSequenceIDs.Less`,
/// timer_sequence.go:481-513 @ v1.32.0), and the first resolves the attempt; the
/// CHASM engine gives no such order to tasks due at the same instant, so the
/// runtime's rule picks among the deadlines reached by `t`'s. The common case
/// is an activity with only a schedule-to-close timeout: its schedule-to-start
/// timeout defaults to the same, and an attempt that never starts times out as
/// ScheduleToStart.
pub(super) fn fired_kind(
    t: &ActivityTimeout,
    run_key: RunKey,
    activity: &ActivityState,
) -> TimeoutKind {
    // The normal engine's entry adds what it knows of an attempt and hasn't
    // stored, which is a later heartbeat. The fast path stores every heartbeat,
    // so this one only names the activity.
    let entry = ActivityTrackingEntry {
        timeouts: None,
        run_key,
        shard_id: ShardId(0),
        activity_id: activity.activity_id.clone(),
        original_scheduled_at: activity.scheduled_at,
        last_dispatched_at: activity.scheduled_at,
        started_at: activity.started_at,
        last_heartbeat_at: None,
        cancel_requested: activity.cancel_requested,
    };
    match evaluate_activity_timeout(&entry, activity, at(t.fire_at_nanos)) {
        Some(TimeoutViolation::StartToClose) => TimeoutKind::StartToClose,
        Some(TimeoutViolation::ScheduleToStart) => TimeoutKind::ScheduleToStart,
        Some(TimeoutViolation::ScheduleToClose) => TimeoutKind::ScheduleToClose,
        Some(TimeoutViolation::Heartbeat) => TimeoutKind::Heartbeat,
        None => t.kind,
    }
}

/// Whether a failed attempt is tried again.
pub(super) enum Retry {
    /// As this attempt, after this pause.
    Again { attempt: u32, backoff: Duration },
    /// The activity ends, and this is why.
    No(RetryState),
}

/// The runtime's retry decision. It leaves a spent budget open, because a pause
/// could still hold the activity; the fast path has none, so there the budget
/// ends it.
pub(super) fn retry_decision(
    activity: &ActivityState,
    failure: &ActivityFailure,
    now: OffsetDateTime,
) -> Retry {
    match activity_retry(activity, failure, now) {
        ActivityRetryDecision::Retry {
            next_attempt,
            backoff: ActivityRetryBackoff::Delay(backoff),
        } => Retry::Again {
            attempt: next_attempt,
            backoff,
        },
        ActivityRetryDecision::Retry {
            backoff: ActivityRetryBackoff::Exhausted(reason),
            ..
        } => Retry::No(exhausted_retry_state(reason)),
        ActivityRetryDecision::Terminal(retry_state) => Retry::No(retry_state),
    }
}

/// What a closing transition leaves owed beyond the kernel's own effects: the
/// release of each started `ABANDON` child (the kernel keeps only those
/// releases at the close, `apply_parent_close_policy`), the close policy of
/// each child whose start may be on its way ([`CrossRunEffect::ParentClose`]),
/// and, for the last run of a child's chain, its result to the parent.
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
    let children = state.closed_children_for_describe.iter().flatten();
    effects.extend(
        children
            .filter(|child| child.run_id.is_none())
            .map(|child| {
                CrossRunEffect::ParentClose {
                    // A child runs in the namespace of its parent.
                    namespace_id: state.namespace_id,
                    child_workflow_id: child.workflow_id.clone(),
                    child_run_id: child_run(state.run_key, child.initiated_event_id),
                    policy: child.parent_close_policy,
                }
            }),
    );
    let goes_on = transition
        .history_events
        .iter()
        .rev()
        .find_map(|event| continues(&event.kind));
    if state.parent_run_key.is_some() && goes_on == Some(false) {
        effects.push(CrossRunEffect::ChildResult);
    }
    effects
}
