//! From a kernel transition to what the run stores: the new state, the batch that it adds,
//! and the tasks that its effects call for.

use time::{Duration, OffsetDateTime};
use tokeira_chasm::{ChasmError, MutableContext};
use tokeira_kernel::{
    ActivityState, Command, DispatchOp, HistoryEvent, HistoryEventKind, LoadedRun,
    ParentClosePolicy, PendingWorkflowTask, RetryState, TimerOp, Transition, WorkflowState,
    WorkflowTaskFailedCause, WorkflowTaskTimeoutType, WorkflowTaskType, deadline_after,
};
use tokeira_runtime::{
    ActivityTrackingEntry, TimeoutViolation,
    decisions::{
        ActivityRetryBackoff, ActivityRetryDecision, activity_retry, exhausted_retry_state,
    },
    evaluate_activity_timeout, fingerprint32,
    retry::ActivityFailure,
};
use tokeira_storage::codec::{encode_history_events, encode_history_principals};
use tokeira_types::{
    EventPrincipal, LogicalTaskSeq, RunKey, ShardId, WorkerIdentity, dsql_spread_uuid,
};

use super::{
    Batch, WorkflowRun, at,
    handlers::{attempt_waiting, nexus_deadline, pending_nexus, task_waiting, timer_runs, wants},
    internal, lifecycle_code, nanos, stage,
    tasks::{
        ActivityDispatch, ActivityRetryDue, ActivityTimeout, CrossRunEffect, NexusTimeout,
        RunTimeout, TimeoutKind, TimerFire, WorkflowTaskDispatch, WorkflowTaskScheduleTimeout,
        WorkflowTaskTimeout, heartbeat_deadline, speculative_timeout,
    },
};
use crate::{child::child_run, successor::continues};

/// What a change adds to the run for good: `events`, who caused each of them, and `signal_id`.
/// `None` if nothing.
fn batch(
    events: &[HistoryEvent],
    principals: &[Option<EventPrincipal>],
    signal_id: String,
) -> Result<Option<Batch>, ChasmError> {
    let events = if events.is_empty() {
        Vec::new()
    } else {
        encode_history_events(events).map_err(internal("encode history"))?
    };
    let principals = if principals.iter().any(Option::is_some) {
        encode_history_principals(principals).map_err(internal("encode principals"))?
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

/// Make the workflow task of `state` a normal one if it is speculative, and give the events that
/// this writes.
///
/// v1.32.0 does so with every change of an open run that it stores, because a speculative task
/// ends in memory only (`closeTransactionHandleSpeculativeWorkflowTask`,
/// `mutable_state_impl.go:7832-7844`, `convertSpeculativeWorkflowTaskToNormal`,
/// `workflow_task_state_machine.go:1517-1581 @ v1.32.0`). From then on the task outlives a
/// restart, and whatever its worker answers is in history. The events have the numbers that the
/// worker knows already, and the deadlines of the task stay. The kernel does this itself where it
/// has an event of another kind to put after them. What isn't known of the start any more it
/// leaves out like the kernel, who was asked for the task among it.
fn keep_speculative_task(state: &mut WorkflowState) -> Vec<HistoryEvent> {
    let speculative = state.pending_workflow_task.clone();
    let speculative = speculative.filter(|it| it.task_type == WorkflowTaskType::Speculative);
    let (Some(mut task), true) = (speculative, state.is_open()) else {
        return Vec::new();
    };
    let event = |event_id, happened_at, kind| HistoryEvent {
        event_id,
        happened_at,
        kind,
        event_group_markers: Vec::new(),
        user_metadata: None,
    };
    let scheduled = state.last_event_id + 1;
    let mut events = vec![event(
        scheduled,
        task.scheduled_at,
        HistoryEventKind::WorkflowTaskScheduled {
            logical_seq: task.logical_seq,
            task_queue: state.current_workflow_task_queue().clone(),
            workflow_task_timeout: state.workflow_task_timeout,
            attempt: task.attempt,
        },
    )];
    task.scheduled_event_id = scheduled;
    if let Some(started_at) = task.started_at {
        let advice = task.advice.clone();
        let started = HistoryEventKind::WorkflowTaskStarted {
            worker_version: None,
            build_id_redirect_counter: state.workflow_task_redirect_counter,
            logical_seq: task.logical_seq,
            scheduled_event_id: scheduled,
            attempt: task.attempt,
            identity: WorkerIdentity(String::new()),
            // The start had a random UUID, which nobody has kept and nobody has seen
            // (`workflow_task_state_machine.go:1556-1572 @ v1.32.0`). A change that is made again
            // after a crash gives this one again.
            request_id: dsql_spread_uuid(&[
                b"fast-path-start",
                state.run_key.0.as_bytes(),
                &task.logical_seq.0.to_be_bytes(),
            ])
            .to_string(),
            history_size_bytes: advice.history_size_bytes,
            suggest_continue_as_new: advice.suggest_continue_as_new,
            suggest_continue_as_new_reasons: advice.suggest_continue_as_new_reasons,
            target_worker_deployment_version_changed: task.target_worker_deployment_version_changed,
            target_version_changed_enabled: task.target_version_changed_enabled,
            target_revision_number: task.target_revision_number,
            target_deployment_version: task.target_deployment_version.clone(),
        };
        events.push(event(scheduled + 1, started_at, started));
        task.started_event_id = Some(scheduled + 1);
    }
    task.task_type = WorkflowTaskType::Normal;
    state.last_event_id = events.last().map_or(scheduled, |event| event.event_id);
    state.pending_workflow_task = Some(task);
    events
}

impl WorkflowRun {
    /// Store `state`, which a change has made of the run that isn't one of the kernel's.
    ///
    /// Such a change writes no event of its own, and is stored in v1.32.0 all the same. So it
    /// keeps a speculative workflow task like any other ([`keep_speculative_task`]).
    pub(super) fn store(
        &mut self,
        mut state: WorkflowState,
        ctx: &mut dyn MutableContext,
    ) -> Result<(), ChasmError> {
        let kept = keep_speculative_task(&mut state);
        self.set_state(&state)?;
        let kept = batch(&kept, &[], String::new())?;
        self.data_mut()?.batches.extend(kept);
        ctx.mark_dirty()
    }

    /// Store a kernel transition of the run as it was `before`, with the ID of the signal it
    /// brings, and stage the tasks its effects call for.
    ///
    /// One command of a completion can take back what an earlier one asked for: it cancels an
    /// activity that no worker has, or closes the run. The kernel names the effects of both. So
    /// only what the run still wants after the transition is staged, by the tests that the
    /// tasks' validators use as well.
    pub(super) fn commit(
        &mut self,
        transition: &mut Transition,
        before: &Before,
        signal_id: String,
        ctx: &mut dyn MutableContext,
    ) -> Result<(), ChasmError> {
        let now = at(ctx.now_unix_nanos());
        if before.keeps_task_of(&transition.next_state) {
            for kept in keep_speculative_task(&mut transition.next_state) {
                transition.history_events.push(kept);
                transition.event_principals.push(None);
            }
        }
        let state = &transition.next_state;
        let closing = self.data()?.lifecycle == 0 && !state.is_open();
        // What the run asks others for while it is open, and what its close leaves owed.
        let (mut asked, mut post_close) = (Vec::new(), Vec::new());
        self.set_state(state)?;
        let data = self.data_mut()?;
        data.lifecycle = lifecycle_code(state.status);
        data.batches.extend(batch(
            &transition.history_events,
            &transition.event_principals,
            signal_id,
        )?);
        for event in &transition.history_events {
            // The release waits for this event to be durable: one buffered
            // behind a started workflow task is written here once that task
            // completes, and only then does the release carry its id.
            if let HistoryEventKind::ChildWorkflowExecutionStarted {
                initiated_event_id, ..
            } = &event.kind
            {
                asked.push(CrossRunEffect::ReleaseChild {
                    initiated_event_id: *initiated_event_id,
                });
            }
        }
        for op in &transition.timer_ops {
            if let TimerOp::Upsert(timer) = op
                && timer_runs(state, &timer.timer_id, timer.started_event_id)
            {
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
                //
                // An eager start's first task has started when the transition ends:
                // the kernel started it for the start's caller, and it goes back in
                // the start's response. v1.32.0 writes no transfer task for it
                // (`AddFirstWorkflowTaskScheduled` with `bypassTaskGeneration`,
                // `create_workflow_util.go:181-190` @ v1.32.0), so it never reaches
                // a queue.
                DispatchOp::EnqueueWorkflowTask {
                    queue, logical_seq, ..
                } => {
                    let Some(task) = task_waiting(state, *logical_seq) else {
                        continue;
                    };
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
                    if let Some(deadline) = task.schedule_to_start_deadline {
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
                    schedule_event_id,
                    attempt,
                    stamp,
                    dispatch_at,
                    ..
                } => {
                    let named = (activity_id.as_str(), *schedule_event_id);
                    if let Some(activity) = attempt_waiting(state, named, *attempt, *stamp) {
                        stage_activity(ctx, activity, *dispatch_at, now)?;
                        if activity.attempt == 1 {
                            stage_schedule_to_close(ctx, activity)?;
                        }
                    }
                }
                DispatchOp::SignalExternalWorkflow {
                    initiated_event_id, ..
                } => asked.push(CrossRunEffect::SignalExternal {
                    initiated_event_id: *initiated_event_id,
                }),
                DispatchOp::RequestCancelExternalWorkflow {
                    initiated_event_id, ..
                } => asked.push(CrossRunEffect::CancelExternal {
                    initiated_event_id: *initiated_event_id,
                }),
                DispatchOp::StartChildWorkflow {
                    initiated_event_id, ..
                } => asked.push(CrossRunEffect::StartChild {
                    initiated_event_id: *initiated_event_id,
                }),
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
                    scheduled_event_id, ..
                } => {
                    let Some(op) = pending_nexus(state, *scheduled_event_id) else {
                        continue;
                    };
                    asked.push(CrossRunEffect::NexusStart {
                        scheduled_event_id: *scheduled_event_id,
                        attempt: op.attempt,
                    });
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
                    scheduled_event_id,
                    requested_event_id,
                    ..
                } => asked.extend(
                    pending_nexus(state, *scheduled_event_id)
                        .and_then(|op| op.cancellation.as_ref())
                        .map(|cancel| CrossRunEffect::NexusCancel {
                            scheduled_event_id: *scheduled_event_id,
                            requested_event_id: *requested_event_id,
                            attempt: cancel.attempt,
                        }),
                ),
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
            if state.is_open()
                && matches!(event.kind, HistoryEventKind::ActivityTaskScheduled { .. })
                && let Some(activity) = state.activities.values().find(|activity| {
                    activity.schedule_event_id == event.event_id && activity.started_at.is_some()
                })
            {
                stage_schedule_to_close(ctx, activity)?;
                stage_started_activity(ctx, activity)?;
            }
        }
        for effect in asked.iter().filter(|effect| wants(state, effect)) {
            stage(ctx, effect)?;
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
        before: &Before,
        ctx: &mut dyn MutableContext,
    ) -> Result<(), ChasmError> {
        if let Some(task) = &state.pending_workflow_task
            && let (Some(started_event_id), Some(started_at)) =
                (task.started_event_id, task.started_at)
        {
            let attempt = before.attempt_of(task.logical_seq).unwrap_or(task.attempt);
            let first = state.workflow_task_timeout;
            let timeout = time_for_attempt(state.run_key, task.logical_seq, first, attempt);
            stage(
                ctx,
                &WorkflowTaskTimeout {
                    logical_seq: task.logical_seq.0,
                    started_event_id,
                    fire_at_nanos: nanos(deadline_after(started_at, timeout)),
                },
            )?;
        }
        Ok(())
    }
}

/// The run as a transition found it. By default the transition starts it.
#[derive(Default)]
pub(super) struct Before {
    pub(super) exists: bool,
    /// Its workflow task.
    task: Option<PendingWorkflowTask>,
    /// Whether v1.32.0 stores what the transition does.
    stored: bool,
}

impl Before {
    /// `run`, which `command` is about to change, or a transition that isn't a command.
    ///
    /// v1.32.0 admits an update and ends a stickiness in memory only
    /// (`updateworkflow/api.go:178-228`, `resetstickytaskqueue/api.go:34-45 @ v1.32.0`).
    pub(super) fn of(run: &LoadedRun, command: Option<&Command>) -> Self {
        let LoadedRun::Existing(state) = run else {
            return Self::default();
        };
        Self {
            exists: true,
            task: state.pending_workflow_task.clone(),
            stored: !matches!(command, Some(Command::Update(_) | Command::ResetSticky(_))),
        }
    }

    pub(super) fn task(&self) -> Option<&PendingWorkflowTask> {
        self.task.as_ref()
    }

    /// Whether the transition keeps the workflow task that the run has `after` it, should that be
    /// speculative ([`keep_speculative_task`]).
    ///
    /// It doesn't if the task is new or has only just started. v1.32.0 adds a speculative task
    /// after it has stored a completion, and doesn't store its start
    /// (`respondworkflowtaskcompleted/api.go:665-770`,
    /// `recordworkflowtaskstarted/api.go:180-191 @ v1.32.0`).
    fn keeps_task_of(&self, after: &WorkflowState) -> bool {
        let incarnation = |task: &PendingWorkflowTask| (task.logical_seq, task.started_at);
        let task = after.pending_workflow_task.as_ref().map(incarnation);
        self.stored && task.is_some() && task == self.task().map(incarnation)
    }

    /// Which attempt the workflow task `logical_seq` was, if the run had it.
    ///
    /// A repeated attempt has no events until it ends. If something else is written before its
    /// start, its start is written too, and it counts as a first attempt from then on. But it
    /// keeps the time that it was scheduled with (`workflow_task_state_machine.go:571-590 @
    /// v1.32.0`).
    fn attempt_of(&self, logical_seq: LogicalTaskSeq) -> Option<u32> {
        let task = self.task().filter(|task| task.logical_seq == logical_seq);
        task.map(|task| task.attempt)
    }

    /// Have the workflow tasks that `events` of `run` schedule say how long their workers have.
    /// The kernel gives each attempt the same.
    pub(super) fn time_tasks(&self, run: RunKey, events: &mut [HistoryEvent]) {
        for event in events {
            if let HistoryEventKind::WorkflowTaskScheduled {
                logical_seq,
                workflow_task_timeout,
                attempt,
                ..
            } = &mut event.kind
            {
                let attempt = self.attempt_of(*logical_seq).unwrap_or(*attempt);
                *workflow_task_timeout =
                    time_for_attempt(run, *logical_seq, *workflow_task_timeout, attempt);
            }
        }
    }
}

/// How long a worker has for `task` of `run`, which is attempt `attempt`, if it has `first` for the
/// first one.
///
/// A worker may be failing because its time is too short. So v1.32.0 adds five seconds to the
/// fourth attempt and twice as much to each one after it, up to ten minutes
/// (`getStartToCloseTimeout`, `workflow_task_state_machine.go:1465-1488`,
/// `common/dynamicconfig/constants.go:2708-2712 @ v1.32.0`). It leaves up to a fifth of that out,
/// at random (`addJitter`, `common/backoff/retrypolicy.go:173-184 @ v1.32.0`), and keeps the
/// result with the task.
///
/// Here the random part follows from the run and the task, and each attempt is a task of its own.
/// So everybody comes to the same without storing it, also after a restart.
pub(crate) fn time_for_attempt(
    run: RunKey,
    task: LogicalTaskSeq,
    first: Duration,
    attempt: u32,
) -> Duration {
    let Some(doubled) = attempt.checked_sub(4) else {
        return first;
    };
    // Seven times doubled it is more than the limit.
    let more = (5_u64 << doubled.min(7)).min(600);
    // Four fifths of it are certain. A hash with 32 bits takes the place of the random number.
    let fifth = more * 200_000_000;
    let who = [&run.0.as_bytes()[..], &task.0.to_be_bytes()].concat();
    let drawn = (u128::from(fingerprint32(&who)) * u128::from(fifth)) >> u32::BITS;
    let drawn = u64::try_from(drawn).expect("it is less than the fifth");
    let more = i64::try_from(4 * fifth + drawn).expect("it is less than ten minutes");
    first.saturating_add(Duration::nanoseconds(more))
}

/// The run's started workflow task, by the incarnation and started event its
/// timeout is fenced on.
pub(super) fn started_task(task: Option<&PendingWorkflowTask>) -> Option<(LogicalTaskSeq, i64)> {
    let task = task?;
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
