//! Pure state-machine kernel for workflow execution.
//!
//! This module is the single source of truth for all workflow state
//! transitions. It enforces a strict contract: one writer at a time,
//! zero I/O, and deterministic outputs for any given (state, command)
//! pair. That contract is what makes the kernel safe to test with
//! golden-file snapshots and property-based fuzzing, and what lets
//! the runtime layer treat it as an opaque, infallible oracle.
//!
//! Unrepresentable deadlines saturate at the latest date. Admission caps new
//! client durations, but recovered history can still contain earlier uncapped
//! values; those must never panic or wrap into a different deadline.

use std::collections::BTreeMap;

use smallvec::SmallVec;
use thiserror::Error;
use time::{Duration, OffsetDateTime};
use tokeira_types::{
    BuildId, DeploymentId, EventPrincipal, ExecutionStatus, LogicalTaskSeq, Memo, NamespaceId,
    Payloads, QueueKey, RunId, RunKey, SearchAttrValue, SearchAttributes, StickyAffinity,
    TransitionSeq, WorkerIdentity, WorkflowId, WorkflowTaskToken,
};

use crate::{
    command::{
        ActivityControlTarget, ActivityResolvedRequest, ActivityStartMode, ActivityStartRequest,
        CallbackAttemptOutcome, CancelRequest, ChildResolution, ChildResolvedRequest,
        ChildStartConfirmedRequest, ChildStartResult, Command, CommandAnnotations,
        CommandPayloadSizes, CompletionCallbackAttemptedRequest, ContinueAsNewInitiator,
        CronContinuation, ExternalCancelResolvedRequest, ExternalCancelResult,
        ExternalSignalResolvedRequest, ExternalSignalResult, FieldChange, MemoPatch,
        NexusCancellationAttemptOutcome, NexusCancellationAttemptedRequest,
        NexusCancellationRetryRequest, NexusCompletionOutcome, NexusOperationResolvedRequest,
        NexusOperationRetryRequest, NexusResolution, PauseActivityRequest, PauseWorkflowRequest,
        PriorityPatch, ResetActivityRequest, ResetRequest, ResetStickyRequest, RetryContinuation,
        RetryState, ScheduleQueryTaskRequest, SearchAttributeSizes, SearchAttributesPatch,
        SignalRequest, SignalWithStartRequest, StartAndUpdateRequest, StartRequest,
        StartWorkflowTaskRequest, TerminateOnWorkflowTaskFailedRequest, TerminateRequest,
        TimerDueRequest, UnpauseActivityRequest, UnpauseWorkflowRequest,
        UpdateActivityOptionsRequest, UpdateExecutionOptionsRequest, UpdateProtocolBody,
        UpdateRequest, VersioningOverrideChange, WorkerVersionStamp, WorkflowCommand,
        WorkflowExecutionTimedOutRequest, WorkflowStartDelayElapsedRequest,
        WorkflowTaskCompletedRequest, WorkflowTaskCompletionLimits, WorkflowTaskFailedCause,
        WorkflowTaskFailedRequest, WorkflowTaskTimedOutRequest, WorkflowTaskTimeoutType,
        WorkflowTaskWorkerVersion,
    },
    event::{
        ActivityResolution, AdmittedUpdateRequest, HistoryEvent, HistoryEventKind,
        UpdateEventOutcome, WorkflowUpdateOptionsUpdate,
    },
    integrity::{PriorRun, check_transition},
    limits,
    state::{
        ActivityPauseInfo, ActivityState, AutoResetPoint, ChildWorkflowState,
        DEFAULT_HISTORY_MAX_AUTO_RESET_POINTS, EVENT_TYPE_WORKFLOW_EXECUTION_OPTIONS_UPDATED,
        EVENT_TYPE_WORKFLOW_EXECUTION_SIGNALED, EVENT_TYPE_WORKFLOW_EXECUTION_STARTED,
        EVENT_TYPE_WORKFLOW_EXECUTION_UPDATE_ACCEPTED,
        EVENT_TYPE_WORKFLOW_EXECUTION_UPDATE_ADMITTED, Link, LoadedRun, NexusOperationCancellation,
        NexusOperationCancellationState, ParentClosePolicy, PauseInfo, PendingExternalCancel,
        PendingExternalSignal, PendingNexusOperation, PendingUpdate, PendingWorkflowTask,
        RecordedAdvice, RequestIdInfo, RetiredField, TimerState, VersionTransitionError,
        VersioningBehavior, VersioningOverride, WorkflowState, WorkflowTaskProblem,
        WorkflowTaskType, WorkflowVersioningInfo, merge_priority,
    },
    transition::{
        ActivityOp, CallbackCompletionOutcome, DispatchOp, RequestDedupeOp, TimerOp, Transition,
    },
};

/// Compute a stored deadline without panicking. Any unrepresentable result is
/// the latest UTC date, including underflow from malformed legacy durations.
/// New client durations are validated at admission; replay cannot assume that
/// older history passed those checks.
pub fn deadline_after(anchor: OffsetDateTime, duration: Duration) -> OffsetDateTime {
    anchor
        .checked_add(duration)
        .unwrap_or(time::PrimitiveDateTime::MAX.assume_utc())
}

/// Recover a deadline anchor by subtraction, with the same latest-date fallback
/// as [`deadline_after`]. In particular, negating `Duration::MIN` is unnecessary.
pub fn deadline_before(anchor: OffsetDateTime, duration: Duration) -> OffsetDateTime {
    anchor
        .checked_sub(duration)
        .unwrap_or(time::PrimitiveDateTime::MAX.assume_utc())
}

#[path = "reset.rs"]
mod reset;
pub use reset::{ReappliedEvent, ResetFork};

/// Pinned schedule-to-start timeout for a SPECULATIVE workflow task dispatched
/// on the normal task queue — v1.31.0's `SpeculativeWorkflowTaskScheduleToStart
/// Timeout = 5 * time.Second` (chosen to match the sticky queue's 5s default so
/// a lost speculative task reschedules a normal attempt-1 task,
/// service/history/tasks/workflow_task_timer.go:14-19 @ v1.31.0).
const SPECULATIVE_WFT_SCHEDULE_TO_START_TIMEOUT: Duration = Duration::seconds(5);

/// SQL stores task identity as a signed BIGINT. Reserve exhaustion before any
/// mutation, including the counter advance, so no wrapped or truncated offer can
/// name an earlier generation. The persisted allocator layout stays unchanged.
fn allocate_workflow_task_seq(state: &mut WorkflowState) -> Result<LogicalTaskSeq, Reject> {
    let sequence = state.next_workflow_task_seq;
    if sequence.0 == 0 || sequence.0 > i64::MAX as u64 {
        return Err(Reject::WorkflowTaskSequenceExhausted);
    }
    if state
        .pending_workflow_task
        .as_ref()
        .is_some_and(|pending| pending.logical_seq >= sequence)
    {
        return Err(Reject::WorkflowTaskStateInconsistent);
    }
    state.next_workflow_task_seq = LogicalTaskSeq(sequence.0 + 1);
    Ok(sequence)
}

/// Retained retries keep their observable task metadata; only their internal
/// delivery generation changes. Old offers must not start the retained retry.
fn renew_pending_workflow_task_incarnation(
    state: &mut WorkflowState,
) -> Result<LogicalTaskSeq, Reject> {
    if state.pending_workflow_task.is_none() {
        return Err(Reject::NoPendingWorkflowTask);
    }
    let sequence = allocate_workflow_task_seq(state)?;
    state
        .pending_workflow_task
        .as_mut()
        .expect("pending task checked before allocation")
        .logical_seq = sequence;
    Ok(sequence)
}

/// Derive the completion-callback outcome from a run's terminal event.
///
/// Mirrors v1.31.0's `GetNexusCompletion`, which switches on the workflow
/// completion event type to build the Nexus completion
/// (`service/history/workflow/mutable_state_impl.go @ v1.31.0`): completed → the
/// first result payload; failed → the failure; canceled → cancellation details;
/// terminated/timed-out → a synthesized failure (synthesis happens in the runtime,
/// so the kernel only marks the variant). A continuation close yields `None`:
/// continue-as-new and retry-in-progress failure/timeout carry callbacks into the
/// successor instead of completing them. This is the split enforced by
/// `ApplyWorkflowExecutionContinuedAsNewEvent`, `ApplyWorkflowExecutionFailedEvent`,
/// and `ApplyWorkflowExecutionTimedoutEvent`
/// (`service/history/workflow/mutable_state_impl.go @ v1.31.0`). Any other
/// non-terminal event also yields `None`.
///
/// Public so the runtime's completion-callback retry scanner re-derives a re-fired
/// callback's outcome from the *same* terminal event (read back from history) and the
/// *same* function the close path used — keeping a retry byte-identical to the first
/// attempt (incl. canceled details) without duplicating this mapping or persisting it.
pub fn callback_completion_outcome(kind: &HistoryEventKind) -> Option<CallbackCompletionOutcome> {
    match kind {
        HistoryEventKind::WorkflowExecutionCompleted { result, .. } => {
            Some(CallbackCompletionOutcome::Success {
                result: result.0.first().cloned(),
            })
        }
        HistoryEventKind::WorkflowExecutionFailed {
            retry_state: RetryState::InProgress,
            ..
        } => None,
        HistoryEventKind::WorkflowExecutionFailed { failure, .. } => {
            Some(CallbackCompletionOutcome::Failed {
                failure: failure.clone(),
            })
        }
        HistoryEventKind::WorkflowExecutionCanceled { details, .. } => {
            Some(CallbackCompletionOutcome::Canceled {
                details: details.clone(),
            })
        }
        HistoryEventKind::WorkflowExecutionTerminated { .. } => {
            Some(CallbackCompletionOutcome::Terminated)
        }
        HistoryEventKind::WorkflowExecutionTimedOut {
            retry_state: RetryState::InProgress,
            ..
        } => None,
        HistoryEventKind::WorkflowExecutionTimedOut { .. } => {
            Some(CallbackCompletionOutcome::TimedOut)
        }
        HistoryEventKind::WorkflowExecutionContinuedAsNew { .. } => None,
        _ => None,
    }
}

fn stamp_callback_registration_times(
    callbacks: &mut [crate::state::CompletionCallback],
    registration_time: OffsetDateTime,
) {
    for callback in callbacks {
        if callback.registration_time.is_none() {
            callback.registration_time = Some(registration_time);
        }
    }
}

pub const WORKFLOW_START_DELAY_TIMER_ID: &str = "__tokeira_workflow_start_delay";

// Start history preserves a sent zero. State is the source for live and
// recovered timers, so only positive durations may enter it, even on replay
// (common/util.go:585-588 and service/history/workflow/mutable_state_impl.go:3070-3084 @ v1.32.0).
fn workflow_limit(timeout: Option<Duration>) -> Option<Duration> {
    timeout.filter(|limit| limit.is_positive())
}

/// The first start and recovery round the sum to milliseconds, ties up.
/// Only a positive limit creates a deadline. First-task delay affects only
/// the run. A child uses its own transfer clock and timeout
/// (common/util.go:585-597 and service/history/transfer_queue_active_task_executor.go:1704-1706,1722-1738 @ v1.32.0).
pub fn initial_execution_expiration(
    start: OffsetDateTime,
    timeout: Option<Duration>,
) -> Option<OffsetDateTime> {
    let end = deadline_after(start, workflow_limit(timeout)?);
    let remainder = i64::from(end.nanosecond() % 1_000_000);
    let adjustment = if remainder >= 500_000 {
        1_000_000 - remainder
    } else {
        -remainder
    };
    Some(deadline_after(end, Duration::nanoseconds(adjustment)))
}

// Keep one field list per start path so the two forms cannot drift.
// Writing V3 for an absent deadline would give the batch of an ordinary start
// a section that it doesn't need, and a snapshot a version that 0.9.1 can't
// read.
macro_rules! workflow_started {
    ($expiration:expr, $($fields:tt)*) => {
        match $expiration {
            Some(deadline) => HistoryEventKind::WorkflowExecutionStartedV3 {
                workflow_execution_expiration_time: Some(deadline),
                $($fields)*
            },
            None => HistoryEventKind::WorkflowExecutionStartedV2 { $($fields)* },
        }
    };
}

impl WorkflowState {
    /// True only on the run a reset created. Refresh the live windows from
    /// that run's clock even when it coincides with the copied start. A
    /// successor inherits the execution deadline without refreshing it
    /// (service/history/workflow/mutable_state_impl.go:9081-9097,2800-2802
    /// and service/history/workflow/retry.go:305-307 @ v1.32.0).
    pub fn has_reset_deadlines(&self) -> bool {
        self.outbound
            .as_ref()
            .is_some_and(|o| o.reset_request_id.is_some())
    }

    /// The live chain deadline for Describe and the next run. Pass the
    /// recorded expiration for a successor, since it can descend from a
    /// reset whose deadline has sub-millisecond precision. Earlier formats
    /// retain the chain anchor even when the original run has been purged.
    pub fn execution_expiration(&self, recorded: Option<OffsetDateTime>) -> Option<OffsetDateTime> {
        let timeout = workflow_limit(self.workflow_execution_timeout)?;
        if self.has_reset_deadlines() {
            // Refresh starts a new window without rounding the reset clock
            // (service/history/workflow/mutable_state_impl.go:9085-9097 @ v1.32.0).
            return Some(deadline_after(self.started_at, timeout));
        }
        recorded.or_else(|| {
            initial_execution_expiration(
                self.first_run_started_at.unwrap_or(self.started_at),
                Some(timeout),
            )
        })
    }
}

fn positive_start_delay(delay: Option<time::Duration>) -> Option<time::Duration> {
    delay.filter(|delay| *delay > time::Duration::ZERO)
}

/// Minimal interval between continue-as-new generations, the v1.31.0
/// `WorkflowIdReuseMinimalInterval` default (1s). Not an override — the DEFAULT.
const CONTINUE_AS_NEW_MIN_INTERVAL: time::Duration = time::Duration::seconds(1);

/// `ContinueAsNewMinBackoff`
/// (`service/history/workflow/mutable_state_impl.go:2868-2894 @ v1.32.0`): throttle
/// a rapid continue-as-new so each generation lives at least
/// `WorkflowIdReuseMinimalInterval`, preventing tight CaN loops. When the
/// predecessor's lifetime plus the command's own backoff is under that minimum,
/// the successor's first workflow task is delayed by `min_interval - lifetime`, so
/// it fires ~`min_interval` after the moment the lifetime is measured from. A
/// generation terminated during that window shows only `WorkflowExecutionStarted`
/// — the WFT is pending on the delay timer, not yet scheduled
/// (`TestChildWorkflowWithContinueAsNewParentTerminate`,
/// `TestContinueAsNewRunExecutionTimeout`). Callers measure lifetime with
/// [`continue_as_new_lifetime`]; negative ages clamp to zero. An absent backoff
/// stays absent when no minimum delay is needed.
pub fn continue_as_new_min_backoff(
    command_backoff: Option<time::Duration>,
    lifetime: time::Duration,
) -> Option<time::Duration> {
    let lifetime = lifetime.max(time::Duration::ZERO);
    let backoff = command_backoff.unwrap_or(time::Duration::ZERO);
    if lifetime.saturating_add(backoff) < CONTINUE_AS_NEW_MIN_INTERVAL {
        Some(CONTINUE_AS_NEW_MIN_INTERVAL.saturating_sub(lifetime))
    } else {
        command_backoff
    }
}

/// The closing run's lifetime for [`continue_as_new_min_backoff`], measured as
/// `1.32.0` measures it at `now`: from the execution time (the start plus the
/// first workflow task's delay) once that has passed, and otherwise from the
/// run's start, never negative (`ContinueAsNewMinBackoff`,
/// `service/history/workflow/mutable_state_impl.go:2868-2878 @ v1.32.0`).
///
/// The fallback matters for a run that closes while its first workflow task is
/// still delayed: measuring from the future execution time would give zero and
/// hold the successor for the whole minimum interval, where `1.32.0` credits
/// the time the run has already existed.
pub fn continue_as_new_lifetime(
    now: OffsetDateTime,
    started_at: OffsetDateTime,
    execution_time: OffsetDateTime,
) -> time::Duration {
    let execution_lifetime = now - execution_time;
    if execution_lifetime >= time::Duration::ZERO {
        execution_lifetime
    } else {
        (now - started_at).max(time::Duration::ZERO)
    }
}

/// The successor's first-task delay for `state` closing at `now`: the minimum
/// interval between runs applied to `command_backoff`, with the run's lifetime
/// per [`continue_as_new_lifetime`]. The execution time is the run's start plus
/// its recorded first-task delay, as the runtime scheduled it.
pub fn continue_as_new_successor_backoff(
    state: &WorkflowState,
    now: OffsetDateTime,
    command_backoff: Option<time::Duration>,
) -> Option<time::Duration> {
    let execution_time = deadline_after(
        state.started_at,
        state.workflow_start_delay.unwrap_or(time::Duration::ZERO),
    );
    continue_as_new_min_backoff(
        command_backoff,
        continue_as_new_lifetime(now, state.started_at, execution_time),
    )
}

/// Pure transition engine.
///
/// Given a loaded run state and one validated command, the
/// kernel computes the exact transition that should happen
/// next — with no hidden I/O and no side effects.
///
/// See `docs/architecture/020-kernel.md` for the full design
/// rationale.
pub trait Kernel {
    /// Apply a single command to a loaded run and return the
    /// authoritative transition, or reject the command.
    fn apply(&self, loaded: LoadedRun, command: Command) -> Result<Transition, Reject>;

    /// Start a continuation with the predecessor's live deadline. Keep this
    /// input separate from the positional start request in reserved intents.
    /// The request alone cannot distinguish a refreshed reset deadline from
    /// a rounded first start (service/history/workflow/mutable_state_impl.go:2800-2803
    /// and service/history/workflow/retry.go:305-316 @ v1.32.0).
    fn start_successor(
        &self,
        request: StartRequest,
        expiration: Option<OffsetDateTime>,
    ) -> Result<Transition, Reject> {
        // The request and the inherited deadline come from the same chain.
        // The start builder selects the variant from the request's limit.
        debug_assert_eq!(
            expiration.is_some(),
            workflow_limit(request.workflow_execution_timeout).is_some(),
            "a successor must carry a deadline exactly when its execution timeout is positive",
        );
        let mut transition = self.apply(LoadedRun::Absent, Command::Start(request))?;
        if let Some(deadline) = expiration
            && let Some(HistoryEvent {
                kind:
                    HistoryEventKind::WorkflowExecutionStartedV3 {
                        workflow_execution_expiration_time,
                        ..
                    },
                ..
            }) = transition.history_events.first_mut()
        {
            *workflow_execution_expiration_time = Some(deadline);
        }
        Ok(transition)
    }
}

/// Default kernel implementation.
///
/// Stateless — all inputs arrive via `apply` arguments and
/// all outputs leave via the returned `Transition`. This
/// makes the kernel trivially testable with golden-file and
/// property-based tests.
#[derive(Default, Debug)]
pub struct BasicKernel;

/// Additional durable identity/config needed to replay a history prefix.
///
/// History is authoritative for semantic state transitions, but some envelope
/// fields live outside individual history events and must be supplied by the
/// caller when reconstructing state.
#[derive(Clone, Debug, PartialEq)]
pub struct ReplayContext {
    pub run_key: RunKey,
    pub namespace_id: NamespaceId,
    pub workflow_id: WorkflowId,
    pub run_id: RunId,
    pub deployment: Option<DeploymentId>,
    pub build_id: Option<BuildId>,
    pub parent_run_key: Option<RunKey>,
    pub parent_workflow_id: Option<WorkflowId>,
    pub first_run_started_at: Option<OffsetDateTime>,
}

impl Kernel for BasicKernel {
    fn apply(&self, loaded: LoadedRun, command: Command) -> Result<Transition, Reject> {
        // Captured before the state moves into the handler: the transition
        // check compares the result against what it was computed from.
        let prior = match &loaded {
            LoadedRun::Existing(state) => PriorRun::of(state),
            LoadedRun::Absent => PriorRun::ABSENT,
        };
        let transition = self.dispatch(loaded, command)?;
        check_transition(&prior, &transition)?;
        Ok(transition)
    }
}

impl BasicKernel {
    fn dispatch(&self, loaded: LoadedRun, command: Command) -> Result<Transition, Reject> {
        match command {
            Command::Start(req) => self.apply_start(loaded, req),
            Command::SignalWithStart(req) => self.apply_signal_with_start(loaded, req),
            Command::StartAndUpdate(req) => self.apply_start_and_update(loaded, req),
            Command::Update(req) => self.apply_update(loaded, req),
            Command::AttachUpdateCallbacks {
                options,
                sent,
                now,
                principal,
            } => {
                let LoadedRun::Existing(state) = loaded else {
                    return Err(Reject::MissingRun);
                };
                let mut builder = TransitionBuilder::new(state, now, principal);
                let id = &options.update_id;
                // Completion may have won since the runtime looked up this id.
                // Recheck under the same fence as the write. The initial request
                // already travels with acceptance and is never replaced here
                // (service/history/workflow/update/update.go:384-447 @ v1.32.0).
                if !builder.state.is_open() || options.attached_completion_callbacks.is_empty() {
                    return Ok(builder.finish_noop());
                }
                check_update_state(&builder.state)?;
                if options.attached_request_id.is_empty() {
                    return Err(Reject::UpdateCallbacksWithoutRequestId);
                }
                if builder.state.pending_updates.contains_key(id) {
                    if !builder.attach_update_callbacks(options, true) {
                        return Ok(builder.finish_noop());
                    }
                } else if sent && builder.state.admitted_updates.contains(id) {
                    let held = builder
                        .state
                        .held_update_callbacks
                        .entry(id.clone())
                        .or_default();
                    if held
                        .iter()
                        .any(|r| r.attached_request_id == options.attached_request_id)
                    {
                        return Ok(builder.finish_noop());
                    }
                    held.push(options);
                } else {
                    return Ok(builder.finish_noop());
                }
                builder.finish()
            }
            Command::Signal(req) => self.apply_signal(loaded, req),
            Command::Cancel(req) => self.apply_cancel(loaded, req),
            Command::Terminate(req) => self.apply_terminate(loaded, req),
            Command::Reset(req) => self.apply_reset(loaded, req),
            Command::PauseWorkflow(req) => self.apply_pause_workflow(loaded, req),
            Command::UnpauseWorkflow(req) => self.apply_unpause_workflow(loaded, req),
            Command::UpdateActivityOptions(req) => self.apply_update_activity_options(loaded, req),
            Command::PauseActivity(req) => self.apply_pause_activity(loaded, req),
            Command::UnpauseActivity(req) => self.apply_unpause_activity(loaded, req),
            Command::ResetActivity(req) => self.apply_reset_activity(loaded, req),
            Command::UpdateExecutionOptions(req) => {
                self.apply_update_execution_options(loaded, req)
            }
            Command::WorkflowExecutionTimedOut(req) => {
                self.apply_workflow_execution_timed_out(loaded, req)
            }
            Command::WorkflowTaskStarted(req) => self.apply_workflow_task_started(loaded, req),
            Command::StartDeploymentTransition(req) => {
                self.apply_start_deployment_transition(loaded, req)
            }
            Command::WorkflowTaskCompleted(req) => {
                self.apply_workflow_task_completed(loaded, req, None, None)
            }
            Command::WorkflowTaskCompletedWithCron {
                request,
                cron_continuation,
            } => self.apply_workflow_task_completed(loaded, request, Some(cron_continuation), None),
            Command::WorkflowTaskCompletedWithRetry {
                request,
                retry_continuation,
            } => {
                self.apply_workflow_task_completed(loaded, request, None, Some(retry_continuation))
            }
            Command::WorkflowTaskFailed(req) => {
                self.apply_workflow_task_failure(loaded, req, None, false)
            }
            Command::WorkflowTaskCompletionFailed(req) => {
                self.apply_workflow_task_failure(loaded, req, None, true)
            }
            Command::TerminateOnWorkflowTaskFailed(req) => {
                self.apply_terminate_on_workflow_task_failed(loaded, req)
            }
            Command::WorkflowTaskTimedOut(req) => self.apply_workflow_task_timed_out(loaded, req),
            Command::ResetSticky(req) => self.apply_reset_sticky(loaded, req),
            Command::ActivityResolved(req) => self.apply_activity_resolved(loaded, req),
            Command::ActivityCompletedById(req) => self.apply_activity_completed_by_id(loaded, req),
            Command::ChildStartConfirmed(req) => self.apply_child_start_confirmed(loaded, req),
            Command::ExternalSignalResolvedV2 { request, metadata } => {
                self.apply_external_signal_resolved(loaded, request, Some(metadata))
            }
            Command::ExternalCancelResolvedV2 { request, metadata } => {
                self.apply_external_cancel_resolved(loaded, request, Some(metadata))
            }
            Command::ParentChildStartRecorded(req) => {
                self.apply_parent_child_start_recorded(loaded, req)
            }
            Command::ChildResolved(req) => self.apply_child_resolved(loaded, req, None),
            Command::ChildResolvedV2 { request, metadata } => {
                self.apply_child_resolved(loaded, request, Some(metadata))
            }
            Command::ExternalSignalResolved(req) => {
                self.apply_external_signal_resolved(loaded, req, None)
            }
            Command::ExternalCancelResolved(req) => {
                self.apply_external_cancel_resolved(loaded, req, None)
            }
            Command::NexusOperationResolved(req) => {
                self.apply_nexus_operation_resolved(loaded, req)
            }
            Command::NexusDeliveryStopped {
                operation_id,
                incarnation,
                now,
            } => self.apply_nexus_delivery_stopped(loaded, operation_id, incarnation, now),
            Command::ForgetLostWorkflowTask { token, now } => {
                self.apply_forget_lost_workflow_task(loaded, &token, now)
            }
            Command::NexusOperationRetry(req) => self.apply_nexus_operation_retry(loaded, req),
            Command::NexusCancellationAttempted(req) => {
                self.apply_nexus_cancellation_attempted(loaded, req)
            }
            Command::NexusCancellationRetry(req) => {
                self.apply_nexus_cancellation_retry(loaded, req)
            }
            Command::TimerDue(req) => self.apply_timer_due(loaded, req),
            Command::WorkflowStartDelayElapsed(req) => {
                self.apply_workflow_start_delay_elapsed(loaded, req)
            }
            Command::ScheduleQueryTask(req) => self.apply_schedule_query_task(loaded, req),
            Command::CompletionCallbackAttempted(req) => {
                self.apply_completion_callback_attempted(loaded, req)
            }
        }
    }
}

impl BasicKernel {
    /// Reconstruct mutable workflow state from a committed history prefix.
    ///
    /// This is intentionally narrower than a full replay engine: it rebuilds
    /// durable kernel state from already-recorded history events, plus the
    /// non-historical envelope fields supplied by [`ReplayContext`].
    /// The used-versions list starts empty and ready, and gains each replayed
    /// completion's version, untrimmed, as v1.31.0's reset rebuild does
    /// (`used-deployment-versions` criterion 2.4).
    pub fn replay_history_prefix(
        &self,
        ctx: ReplayContext,
        events: &[HistoryEvent],
    ) -> Result<WorkflowState, Reject> {
        let first = events.first().ok_or(Reject::InvalidReplayHistory)?;
        let (HistoryEventKind::WorkflowExecutionStarted {
            workflow_type,
            task_queue,
            memo,
            search_attributes,
            retry_policy,
            attempt,
            first_execution_run_id,
            original_execution_run_id,
            workflow_execution_timeout,
            workflow_run_timeout,
            workflow_task_timeout,
            parent_run_id,
            parent_namespace_id,
            parent_namespace_name,
            parent_initiated_event_id,
            root_workflow_id,
            root_run_id,
            last_completion_result,
            workflow_start_delay,
            completion_callbacks,
            user_metadata,
            links,
            priority,
            versioning_info,
            continued_execution_run_id,
            worker_deployment_name,
            request_id,
            ..
        }
        | HistoryEventKind::WorkflowExecutionStartedV2 {
            workflow_type,
            task_queue,
            memo,
            search_attributes,
            retry_policy,
            attempt,
            first_execution_run_id,
            original_execution_run_id,
            workflow_execution_timeout,
            workflow_run_timeout,
            workflow_task_timeout,
            parent_run_id,
            parent_namespace_id,
            parent_namespace_name,
            parent_initiated_event_id,
            root_workflow_id,
            root_run_id,
            last_completion_result,
            workflow_start_delay,
            completion_callbacks,
            user_metadata,
            links,
            priority,
            versioning_info,
            continued_execution_run_id,
            worker_deployment_name,
            request_id,
            ..
        }
        | HistoryEventKind::WorkflowExecutionStartedV3 {
            workflow_type,
            task_queue,
            memo,
            search_attributes,
            retry_policy,
            attempt,
            first_execution_run_id,
            original_execution_run_id,
            workflow_execution_timeout,
            workflow_run_timeout,
            workflow_task_timeout,
            parent_run_id,
            parent_namespace_id,
            parent_namespace_name,
            parent_initiated_event_id,
            root_workflow_id,
            root_run_id,
            last_completion_result,
            workflow_start_delay,
            completion_callbacks,
            user_metadata,
            links,
            priority,
            versioning_info,
            continued_execution_run_id,
            worker_deployment_name,
            request_id,
            ..
        }) = &first.kind
        else {
            return Err(Reject::InvalidReplayHistory);
        };

        let canonical_root_workflow_id = root_workflow_id
            .clone()
            .unwrap_or_else(|| ctx.workflow_id.clone());
        let canonical_root_run_id = root_run_id.unwrap_or(ctx.run_id);
        let mut state = WorkflowState {
            activity_start_receipts: std::collections::BTreeMap::new(),
            inherited_build_id: None,
            used_worker_deployment_versions: Some(Vec::new()),
            completed_update_count: 0,
            signal_count: 0,
            outbound: Some(Default::default()),
            run_key: ctx.run_key,
            namespace_id: ctx.namespace_id,
            workflow_id: ctx.workflow_id,
            run_id: ctx.run_id,
            workflow_type: workflow_type.clone(),
            task_queue: task_queue.clone(),
            // A bare assignment on the base may postdate the fork. Replay
            // derives it from the start and accepted polls in the prefix.
            build_id: ctx.build_id.filter(|_| ctx.deployment.is_some()),
            deployment: ctx.deployment,
            versioning_info: initial_state_versioning(
                versioning_info.clone(),
                *continued_execution_run_id,
            ),
            worker_deployment_name: worker_deployment_name.clone(),
            status: ExecutionStatus::Running,
            transition_seq: TransitionSeq::ZERO,
            last_event_id: first.event_id,
            external_payload_count: 0,
            external_payload_size_bytes: 0,
            next_workflow_task_seq: LogicalTaskSeq::ONE,
            pending_workflow_task: None,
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
            memo: memo.clone(),
            search_attributes: search_attributes.clone(),
            workflow_execution_timeout: workflow_limit(*workflow_execution_timeout),
            workflow_run_timeout: workflow_limit(*workflow_run_timeout),
            workflow_task_timeout: *workflow_task_timeout,
            retry_policy: retry_policy.clone(),
            attempt: *attempt,
            first_execution_run_id: *first_execution_run_id,
            original_execution_run_id: *original_execution_run_id,
            reset_run_id: None,
            parent_run_key: ctx.parent_run_key,
            parent_workflow_id: ctx.parent_workflow_id,
            parent_run_id: *parent_run_id,
            parent_namespace_id: *parent_namespace_id,
            parent_namespace_name: parent_namespace_name.clone(),
            parent_initiated_event_id: *parent_initiated_event_id,
            root_workflow_id: Some(canonical_root_workflow_id),
            root_run_id: Some(canonical_root_run_id),
            last_completion_result: last_completion_result.clone(),
            activities: BTreeMap::new(),
            timers: BTreeMap::new(),
            children: BTreeMap::new(),
            closed_children_for_describe: None,
            pending_external_signals: BTreeMap::new(),
            pending_external_cancels: BTreeMap::new(),
            pending_updates: BTreeMap::new(),
            admitted_updates: std::collections::HashSet::new(),
            history_admitted_updates: std::collections::BTreeSet::new(),
            held_update_callbacks: Default::default(),
            completed_updates: std::collections::BTreeSet::new(),
            pending_nexus_operations: BTreeMap::new(),
            completion_callbacks: completion_callbacks.clone(),
            user_metadata: user_metadata.clone(),
            links: links.clone(),
            workflow_start_delay: *workflow_start_delay,
            priority: priority.clone(),
            started_at: first.happened_at,
            first_run_started_at: ctx.first_run_started_at,
            closed_at: None,
            close_result: None,
            close_failure: None,
            request_id_infos: BTreeMap::new(),
            buffered_events: Vec::new(),
            auto_reset_points: Vec::new(),
        };
        state.apply_start_build(&first.kind);
        // Rebuild the start request id → WorkflowExecutionStarted mapping on cold
        // replay (the hot-state path records it in `apply_start`); kept in sync so
        // a reconstructed run reports the same request_id_infos.
        state.request_id_infos.insert(
            request_id.clone(),
            RequestIdInfo {
                event_id: first.event_id,
                event_type: EVENT_TYPE_WORKFLOW_EXECUTION_STARTED,
                buffered: false,
            },
        );
        if let Some(delay) = positive_start_delay(*workflow_start_delay) {
            let timer = TimerState {
                timer_id: WORKFLOW_START_DELAY_TIMER_ID.to_string(),
                started_event_id: 0,
                fire_at: deadline_after(first.happened_at, delay),
            };
            state.timers.insert(timer.timer_id.clone(), timer);
        }

        for event in events {
            state.last_event_id = event.event_id;
            let (count, size) = crate::event::external_payload_stats_for_event(event);
            state.external_payload_count += count;
            state.external_payload_size_bytes += size;
            self.apply_replayed_event(&mut state, event);
        }
        // A later event in the prefix may have accepted, rejected or
        // completed a history-admitted update.
        keep_history_admitted_within_admitted(&mut state);

        Ok(state)
    }

    /// Bootstrap a brand-new workflow run from a `StartWorkflowExecution` request.
    /// Requires `LoadedRun::Absent` — the run must not already exist in storage.
    fn apply_start(&self, loaded: LoadedRun, req: StartRequest) -> Result<Transition, Reject> {
        if !matches!(loaded, LoadedRun::Absent) {
            return Err(Reject::RunAlreadyExists);
        }
        // Captured before the started-event emit below moves the request id.
        let start_request_id = req.request.request_id.0.clone();
        // The runtime owns the positive admission decision, but the kernel
        // refuses to persist it unless this exact transition can atomically
        // start the first WFT for an inline worker. This is intentionally a
        // one-way clamp: a rejected candidate can never become accepted here
        // (`startworkflow/api.go:144-157` and `create_workflow_util.go`
        // @ v1.31.0).
        let eager_execution_accepted = req.eager_execution_accepted
            && !(req.parent_run_key.is_some() && req.continued_execution_run_id.is_none())
            && positive_start_delay(req.workflow_start_delay).is_none()
            && req.reserved_poller_identity.is_some();

        let canonical_root_workflow_id = req
            .root_workflow_id
            .clone()
            .unwrap_or_else(|| req.workflow_id.clone());
        let canonical_root_run_id = req.root_run_id.unwrap_or(req.run_id);
        let event_root_workflow_id = req.root_workflow_id.clone();
        let event_root_run_id = req.root_run_id;
        // The frozen successor recipe has a slot for a worker stamp. Move
        // it to its own event field so it never implies deployment behavior.
        let mut inherited = req.inherited_versioning_info;
        let source_version_stamp = inherited
            .as_mut()
            .and_then(|info| info.most_recent_worker_version_stamp.take());
        if source_version_stamp.is_some()
            && inherited.as_ref() == Some(&WorkflowVersioningInfo::default())
        {
            inherited = None;
        }
        let inherited_build_id = req.build_id.clone().filter(|build| {
            req.deployment.is_none()
                && !build.0.is_empty()
                && (req.parent_run_key.is_some() || req.continued_execution_run_id.is_some())
        });
        let initial_versioning_info =
            combined_initial_versioning_info(inherited, req.versioning_override.clone());
        let initial_worker_deployment_name =
            initial_worker_deployment_name_from_info(initial_versioning_info.as_ref());
        let mut completion_callbacks = req.completion_callbacks.clone();
        stamp_callback_registration_times(&mut completion_callbacks, req.now);
        let initial = WorkflowState {
            activity_start_receipts: std::collections::BTreeMap::new(),
            inherited_build_id: None,
            used_worker_deployment_versions: Some(Vec::new()),
            completed_update_count: 0,
            signal_count: 0,
            outbound: Some(Default::default()),
            run_key: req.run_key,
            namespace_id: req.namespace_id,
            workflow_id: req.workflow_id,
            run_id: req.run_id,
            workflow_type: req.workflow_type.clone(),
            task_queue: req.task_queue.clone(),
            deployment: req.deployment.clone(),
            // A client start can only supply a deployment pair. Like replay,
            // take bare assignments solely from the recorded inherited ID
            // (service/history/workflow/mutable_state_impl.go:3176-3182 @ v1.32.0).
            build_id: req.build_id.filter(|_| req.deployment.is_some()),
            versioning_info: initial_state_versioning(
                initial_versioning_info.clone(),
                req.continued_execution_run_id,
            ),
            worker_deployment_name: initial_worker_deployment_name.clone(),
            status: ExecutionStatus::Running,
            transition_seq: TransitionSeq::ZERO,
            last_event_id: 0,
            external_payload_count: 0,
            external_payload_size_bytes: 0,
            next_workflow_task_seq: LogicalTaskSeq::ONE,
            pending_workflow_task: None,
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
            memo: req.memo.clone(),
            search_attributes: req.search_attributes.clone(),
            workflow_execution_timeout: workflow_limit(req.workflow_execution_timeout),
            workflow_run_timeout: workflow_limit(req.workflow_run_timeout),
            workflow_task_timeout: req.workflow_task_timeout,
            retry_policy: req.retry_policy.clone(),
            attempt: req.attempt,
            first_execution_run_id: req.first_execution_run_id,
            original_execution_run_id: req.original_execution_run_id.or(Some(req.run_id)),
            reset_run_id: None,
            parent_run_key: req.parent_run_key,
            parent_workflow_id: req.parent_workflow_id.clone(),
            parent_run_id: req.parent_run_id,
            parent_namespace_id: req.parent_namespace_id,
            parent_namespace_name: req.parent_namespace_name.clone(),
            parent_initiated_event_id: req.parent_initiated_event_id,
            root_workflow_id: Some(canonical_root_workflow_id),
            root_run_id: Some(canonical_root_run_id),
            last_completion_result: req.last_completion_result.clone(),
            activities: BTreeMap::new(),
            timers: BTreeMap::new(),
            children: BTreeMap::new(),
            closed_children_for_describe: None,
            pending_external_signals: BTreeMap::new(),
            pending_external_cancels: BTreeMap::new(),
            pending_updates: BTreeMap::new(),
            admitted_updates: std::collections::HashSet::new(),
            history_admitted_updates: std::collections::BTreeSet::new(),
            held_update_callbacks: Default::default(),
            completed_updates: std::collections::BTreeSet::new(),
            pending_nexus_operations: BTreeMap::new(),
            completion_callbacks: completion_callbacks.clone(),
            user_metadata: req.user_metadata.clone(),
            links: req.links.clone(),
            workflow_start_delay: req.workflow_start_delay,
            priority: req.priority.clone(),
            started_at: req.now,
            first_run_started_at: req.first_run_started_at,
            closed_at: None,
            close_result: None,
            close_failure: None,
            request_id_infos: BTreeMap::new(),
            buffered_events: Vec::new(),
            auto_reset_points: Vec::new(),
        };

        let mut builder = TransitionBuilder::new(initial, req.now, req.request.principal.clone());
        // Transfer confirms Started in the parent before creating the child's
        // first task (processStartChildExecution,
        // service/history/transfer_queue_active_task_executor.go @ v1.31.0).
        // Successors already belong to a confirmed chain and need no new gate.
        if let Some(parent_run_key) = req.parent_run_key
            && req.continued_execution_run_id.is_none()
        {
            builder
                .state
                .outbound
                .as_mut()
                .expect("new state has outbound metadata")
                .child_gate = Some(crate::ChildStartGate {
                parent_run_key,
                initiating_event: req.parent_initiated_event_id,
                first_child_run_id: req.run_id,
                released: false,
            });
        }
        builder.request_dedupe_ops.push(RequestDedupeOp {
            request_id: req.request.request_id.clone(),
        });
        builder.emit(workflow_started!(
            initial_execution_expiration(
                req.first_run_started_at.unwrap_or(req.now),
                req.workflow_execution_timeout,
            ),
            inherited_build_id,
            source_version_stamp,
            workflow_type: req.workflow_type,
            task_queue: req.task_queue,
            input: req.input,
            header: req.header,
            memo: req.memo.clone(),
            search_attributes: req.search_attributes.clone(),
            request_id: req.request.request_id.0,
            identity: req.request.caller_identity.unwrap_or_default(),
            continued_execution_run_id: req.continued_execution_run_id,
            first_execution_run_id: req.first_execution_run_id,
            retry_policy: req.retry_policy,
            initiator: req.initiator,
            attempt: req.attempt,
            workflow_execution_timeout: req.workflow_execution_timeout,
            workflow_run_timeout: req.workflow_run_timeout,
            workflow_task_timeout: req.workflow_task_timeout,
            parent_workflow_id: req.parent_workflow_id.clone(),
            parent_run_id: req.parent_run_id,
            parent_namespace_id: req.parent_namespace_id,
            parent_namespace_name: req.parent_namespace_name.clone(),
            parent_initiated_event_id: req.parent_initiated_event_id,
            root_workflow_id: event_root_workflow_id,
            root_run_id: event_root_run_id,
            original_execution_run_id: req.original_execution_run_id.or(Some(req.run_id)),
            continued_failure: req.continued_failure,
            last_completion_result: req.last_completion_result,
            cron_schedule: req.cron_schedule,
            workflow_start_delay: req.workflow_start_delay,
            completion_callbacks,
            user_metadata: req.user_metadata,
            links: req.links,
            priority: req.priority,
            versioning_info: initial_versioning_info,
            worker_deployment_name: initial_worker_deployment_name,
            eager_execution_accepted,
        ));
        builder
            .state
            .apply_start_build(&builder.history_events[0].kind);
        // The starting request id authors the WorkflowExecutionStarted event
        // (just emitted, so it is `last_event_id`). Recorded for
        // DescribeWorkflowExecution.WorkflowExtendedInfo.request_id_infos and for
        // the already-started error detail on a later conflicting start
        // (`WorkflowExecutionInfo.request_ids @ v1.31.0`). The request id was
        // moved into the started event above, so reuse the captured copy.
        builder.state.request_id_infos.insert(
            start_request_id,
            RequestIdInfo {
                event_id: builder.state.last_event_id,
                event_type: EVENT_TYPE_WORKFLOW_EXECUTION_STARTED,
                buffered: false,
            },
        );
        if let Some(delay) = positive_start_delay(req.workflow_start_delay) {
            let timer = TimerState {
                timer_id: WORKFLOW_START_DELAY_TIMER_ID.to_string(),
                started_event_id: 0,
                fire_at: deadline_after(req.now, delay),
            };
            builder
                .state
                .timers
                .insert(timer.timer_id.clone(), timer.clone());
            builder.timer_ops.push(TimerOp::Upsert(timer));
        } else {
            builder.schedule_workflow_task();
            if let Some(identity) = req.reserved_poller_identity
                && builder.state.pending_workflow_task.is_some()
            {
                builder.start_pending_workflow_task(identity, req.advice_policy)?;
            }
        }
        builder.finish()
    }

    /// Atomically create a run and deliver a signal in one transition,
    /// so the signal is never lost to a race with a separate start.
    fn apply_signal_with_start(
        &self,
        loaded: LoadedRun,
        req: SignalWithStartRequest,
    ) -> Result<Transition, Reject> {
        if !matches!(loaded, LoadedRun::Absent) {
            return Err(Reject::RunAlreadyExists);
        }

        let canonical_root_workflow_id = req
            .root_workflow_id
            .clone()
            .unwrap_or_else(|| req.workflow_id.clone());
        let canonical_root_run_id = req.root_run_id.unwrap_or(req.run_id);
        let event_root_workflow_id = req.root_workflow_id.clone();
        let event_root_run_id = req.root_run_id;
        let initial_versioning_info = initial_versioning_info(req.versioning_override.clone());
        let initial_worker_deployment_name =
            initial_worker_deployment_name(req.versioning_override.as_ref());
        let initial = WorkflowState {
            activity_start_receipts: std::collections::BTreeMap::new(),
            inherited_build_id: None,
            used_worker_deployment_versions: Some(Vec::new()),
            completed_update_count: 0,
            signal_count: 0,
            outbound: Some(Default::default()),
            run_key: req.run_key,
            namespace_id: req.namespace_id,
            workflow_id: req.workflow_id,
            run_id: req.run_id,
            workflow_type: req.workflow_type.clone(),
            task_queue: req.task_queue.clone(),
            build_id: req.build_id.filter(|_| req.deployment.is_some()),
            deployment: req.deployment,
            versioning_info: initial_versioning_info.clone(),
            worker_deployment_name: initial_worker_deployment_name.clone(),
            status: ExecutionStatus::Running,
            transition_seq: TransitionSeq::ZERO,
            last_event_id: 0,
            external_payload_count: 0,
            external_payload_size_bytes: 0,
            next_workflow_task_seq: LogicalTaskSeq::ONE,
            pending_workflow_task: None,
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
            memo: req.memo.clone(),
            search_attributes: req.search_attributes.clone(),
            workflow_execution_timeout: workflow_limit(req.workflow_execution_timeout),
            workflow_run_timeout: workflow_limit(req.workflow_run_timeout),
            workflow_task_timeout: req.workflow_task_timeout,
            retry_policy: req.retry_policy.clone(),
            attempt: req.attempt,
            first_execution_run_id: req.first_execution_run_id,
            original_execution_run_id: req.original_execution_run_id.or(Some(req.run_id)),
            reset_run_id: None,
            parent_run_key: req.parent_run_key,
            parent_workflow_id: req.parent_workflow_id.clone(),
            parent_run_id: req.parent_run_id,
            parent_namespace_id: req.parent_namespace_id,
            parent_namespace_name: req.parent_namespace_name.clone(),
            parent_initiated_event_id: req.parent_initiated_event_id,
            root_workflow_id: Some(canonical_root_workflow_id),
            root_run_id: Some(canonical_root_run_id),
            last_completion_result: req.last_completion_result.clone(),
            activities: BTreeMap::new(),
            timers: BTreeMap::new(),
            children: BTreeMap::new(),
            closed_children_for_describe: None,
            pending_external_signals: BTreeMap::new(),
            pending_external_cancels: BTreeMap::new(),
            pending_updates: BTreeMap::new(),
            admitted_updates: std::collections::HashSet::new(),
            history_admitted_updates: std::collections::BTreeSet::new(),
            held_update_callbacks: Default::default(),
            completed_updates: std::collections::BTreeSet::new(),
            pending_nexus_operations: BTreeMap::new(),
            completion_callbacks: Vec::new(),
            user_metadata: req.user_metadata.clone(),
            links: req.links.clone(),
            workflow_start_delay: req.workflow_start_delay,
            priority: req.priority.clone(),
            started_at: req.now,
            first_run_started_at: req.first_run_started_at,
            closed_at: None,
            close_result: None,
            close_failure: None,
            request_id_infos: BTreeMap::new(),
            buffered_events: Vec::new(),
            auto_reset_points: Vec::new(),
        };

        let mut builder = TransitionBuilder::new(initial, req.now, req.request.principal.clone());
        builder.request_dedupe_ops.push(RequestDedupeOp {
            request_id: req.request.request_id.clone(),
        });
        builder.emit(workflow_started!(
            initial_execution_expiration(
                req.first_run_started_at.unwrap_or(req.now),
                req.workflow_execution_timeout,
            ),
            inherited_build_id: None,
            source_version_stamp: None,
            workflow_type: req.workflow_type,
            task_queue: req.task_queue,
            input: req.input,
            header: req.header.clone(),
            memo: req.memo.clone(),
            search_attributes: req.search_attributes.clone(),
            request_id: req.request.request_id.0.clone(),
            identity: req.request.caller_identity.clone().unwrap_or_default(),
            continued_execution_run_id: req.continued_execution_run_id,
            first_execution_run_id: req.first_execution_run_id,
            retry_policy: req.retry_policy,
            initiator: req.initiator,
            attempt: req.attempt,
            workflow_execution_timeout: req.workflow_execution_timeout,
            workflow_run_timeout: req.workflow_run_timeout,
            workflow_task_timeout: req.workflow_task_timeout,
            parent_workflow_id: req.parent_workflow_id,
            parent_run_id: req.parent_run_id,
            parent_namespace_id: req.parent_namespace_id,
            parent_namespace_name: req.parent_namespace_name.clone(),
            parent_initiated_event_id: req.parent_initiated_event_id,
            root_workflow_id: event_root_workflow_id,
            root_run_id: event_root_run_id,
            original_execution_run_id: req.original_execution_run_id.or(Some(req.run_id)),
            continued_failure: req.continued_failure,
            last_completion_result: req.last_completion_result,
            cron_schedule: req.cron_schedule,
            workflow_start_delay: req.workflow_start_delay,
            completion_callbacks: Vec::new(),
            user_metadata: req.user_metadata,
            links: req.links.clone(),
            priority: req.priority,
            versioning_info: initial_versioning_info,
            worker_deployment_name: initial_worker_deployment_name,
            // Signal-with-start has no eager-execution request field and does
            // not reserve an inline first-WFT worker.
            eager_execution_accepted: false,
        ));
        // Every started event records its request for Describe and subsequent
        // start deduplication (service/history/workflow/mutable_state_impl.go:2795-2796 @ v1.31.0).
        builder.state.request_id_infos.insert(
            req.request.request_id.0.clone(),
            RequestIdInfo {
                event_id: builder.state.last_event_id,
                event_type: EVENT_TYPE_WORKFLOW_EXECUTION_STARTED,
                buffered: false,
            },
        );
        builder.emit(HistoryEventKind::WorkflowExecutionSignaled {
            signal_name: req.signal_name,
            input: req.signal_input,
            header: req.header,
            links: req.links,
            request_id: req.request.request_id.0,
            identity: req.request.caller_identity,
        });
        // The new run's count starts at its own signal, which v1.31.0 records
        // before it checks the count, so a signal-with-start that starts a run
        // is never refused at the fixed limit (`create_workflow_util.go:76-88`;
        // `signal_with_start_workflow.go:85-94 @ v1.31.0`).
        builder.state.signal_count = 1;
        if let Some(delay) = positive_start_delay(req.workflow_start_delay) {
            let timer = TimerState {
                timer_id: WORKFLOW_START_DELAY_TIMER_ID.to_string(),
                started_event_id: 0,
                fire_at: deadline_after(req.now, delay),
            };
            builder
                .state
                .timers
                .insert(timer.timer_id.clone(), timer.clone());
            builder.timer_ops.push(TimerOp::Upsert(timer));
        } else {
            builder.schedule_workflow_task();
        }
        builder.finish()
    }

    /// Create a workflow with an update admitted in the SAME transition —
    /// Update-with-Start's fresh-start leg (`Command::StartAndUpdate`,
    /// raised + accepted in `.kiro/specs/api-conformance-multi-operation`;
    /// the `SignalWithStart` atomicity precedent). The start applies exactly
    /// as a standalone start (same events, same first WFT); the admission is
    /// pure state — v1.31.0 writes no update event here, and the first
    /// workflow task delivers the update
    /// (`workflowLeaseCallback` admission before the persistence write,
    /// multioperation/api.go @ v1.31.0).
    fn apply_start_and_update(
        &self,
        loaded: LoadedRun,
        req: StartAndUpdateRequest,
    ) -> Result<Transition, Reject> {
        let mut transition = self.apply_start(loaded, req.start)?;
        transition.next_state.admitted_updates.insert(req.update_id);
        Ok(transition)
    }

    /// Deliver an external signal to a running workflow.
    /// Only schedules a new WFT if none is already pending — see the
    /// "at most one outstanding WFT" invariant comment below.
    fn apply_signal(&self, loaded: LoadedRun, req: SignalRequest) -> Result<Transition, Reject> {
        let state = expect_open(loaded)?;
        // v1.31.0 refuses a signal once the run has recorded the limit's worth
        // (`ValidateSignal`, `signal_workflow_util.go:53-61 @ v1.31.0`). A
        // duplicate of a request the run already applied is answered before
        // this by the caller, which looks the request id up after the refusal,
        // since Tokeira's store checks request ids only at commit
        // (`signal-update-limits` criterion 2.2).
        if state.signal_count >= crate::limits::MAXIMUM_SIGNALS_PER_EXECUTION {
            return Err(Reject::SignalLimitExceeded);
        }
        let mut builder = TransitionBuilder::new(state, req.now, req.request.principal.clone());
        // Counted on admission, buffered or not: v1.31.0 applies the count when
        // it adds the event, not when it flushes a buffered one
        // (`AddWorkflowExecutionSignaledEvent`, `mutable_state_impl.go:5635-5668
        // @ v1.31.0`).
        builder.state.signal_count = builder.state.signal_count.saturating_add(1);
        // The dedupe op is emitted at *admission* even when the event is
        // buffered below: idempotency of `SignalWorkflowExecution` is anchored
        // to the request id at durable acceptance, not to the signal's
        // eventual history position (spec: kernel-event-buffering Req 2.1.3).
        // v1.32.0 keeps no ID for a signal without one, so none is a repeat
        // (`service/history/api/signalworkflow/api.go:45, 87-89 @ v1.32.0`).
        if !req.request.request_id.0.is_empty() {
            builder.request_dedupe_ops.push(RequestDedupeOp {
                request_id: req.request.request_id.clone(),
            });
        }

        let kind = HistoryEventKind::WorkflowExecutionSignaled {
            signal_name: req.signal_name,
            input: req.input,
            header: req.header,
            links: req.links,
            request_id: req.request.request_id.0,
            identity: req.request.caller_identity,
        };
        // While a worker holds a started WFT the signal is held on state and
        // flushed when the WFT closes; no new WFT is scheduled — a started WFT
        // is by definition pending, and the flush-on-close path schedules the
        // follow-up delivery. Otherwise a scheduled speculative task converts
        // first: Scheduled(5), Signaled(6), Started(7) in the corpus.
        if builder.append_external(kind) == BUFFERED_EVENT_ID {
            // A signal flood that pushes the buffer over a limit force-closes
            // the started WFT when the transition finishes.
            return builder.finish();
        }

        // Insight: Tokeira keeps the "at most one outstanding workflow task"
        // invariant because it dramatically reduces wakeup amplification during
        // signal floods without weakening per-run correctness.
        //
        // A run still inside its first-WFT backoff window (client start delay
        // or cron initial interval — the start-delay timer is armed and no WFT
        // has ever existed) records the signal but does NOT create a workflow
        // task; the backoff timer schedules the first WFT when it fires
        // (`CreateWorkflowTask := !IsWorkflowPendingOnWorkflowTaskBackoff`,
        // signalworkflow/api.go:70-74 + mutable_state_impl.go:2368-2374
        // @ v1.31.0).
        if builder.state.pending_workflow_task.is_none()
            && !builder
                .state
                .timers
                .contains_key(WORKFLOW_START_DELAY_TIMER_ID)
        {
            builder.schedule_workflow_task();
        }

        builder.finish()
    }

    /// Admit a workflow update request. Updates go through a two-phase
    /// lifecycle (admitted → accepted/rejected) because the worker must
    /// validate the update before it becomes durable.
    fn apply_update(&self, loaded: LoadedRun, req: UpdateRequest) -> Result<Transition, Reject> {
        let state = expect_open(loaded)?;
        check_update_state(&state)?;
        // Reject duplicate update IDs — check both pending_updates
        // (already accepted) and admitted_updates (awaiting worker acceptance).
        if state.pending_updates.contains_key(&req.update_id) {
            return Err(Reject::DuplicateUpdateId(req.update_id));
        }
        // A client's retry of an update whose request a restart lost is a new
        // update: v1.31.0 finds no update for the id after its reload and
        // creates one (`FindOrCreate`, `update/registry.go:226-236, 461-480 @
        // v1.31.0`). Only the runtime knows the request was lost, so it says
        // so with `readmit`; by now the retry's own request is held, and the
        // id is still admitted. An update its event delivers is never lost.
        let readmitted = req.readmit
            && state.admitted_updates.contains(&req.update_id)
            && !state.history_admitted_updates.contains(&req.update_id);
        if state.admitted_updates.contains(&req.update_id) && !readmitted {
            return Err(Reject::DuplicateUpdateId(req.update_id));
        }
        // A new id meets v1.31.0's update limits, in its order: in flight,
        // total, then payload (`FindOrCreate` then `Admit`,
        // `update/registry.go:226-236`, `update/update.go:301-311 @ v1.31.0`).
        // In flight are the run's accepted and admitted updates. The runtime
        // forgot its lost updates before this command, so the admitted ones are
        // those whose requests the owner holds and those an event delivers:
        // v1.31.0's `len(r.updates)` after a reload (`update/registry.go:189-204,
        // 367-369 @ v1.31.0`). A re-admitted update is the one being admitted,
        // so it is left out.
        let in_flight =
            state.admitted_updates.len() - usize::from(readmitted) + state.pending_updates.len();
        crate::limits::check_update_admission(
            &req.limits,
            in_flight,
            state.completed_update_count as usize,
            req.in_flight_request_bytes,
            req.request_bytes,
        )
        .map_err(Reject::UpdateLimitExceeded)?;
        // A new update's own request checks run once the limits pass, and the
        // callback check is the last of them (`Admit`,
        // `update/update.go:327-334`; `validateRequestMsgPrefix`,
        // `update/validation.go:56-69 @ v1.32.0`). A known id never reaches
        // this point: the runtime refuses it where v1.32.0 attaches callbacks
        // (`AttachCallbacks`, `update/update.go:384-395 @ v1.32.0`).
        if req.callbacks_without_request_id {
            return Err(Reject::UpdateCallbacksWithoutRequestId);
        }

        let mut builder = TransitionBuilder::new(state, req.now, req.request.principal.clone());
        builder.request_dedupe_ops.push(RequestDedupeOp {
            request_id: req.request.request_id.clone(),
        });

        // Track that this update has been admitted but not yet accepted
        // by the worker. The UpdateAccepted event is written later when
        // the worker sends an Acceptance protocol message.
        builder.state.admitted_updates.insert(req.update_id.clone());

        if builder.state.pending_workflow_task.is_none() {
            // Owner amendment F3 (spec speculative-wft K2): buffered events
            // with NO pending WFT at the update call site is an
            // INCONSISTENCY, not a downgrade case — v1.31.0 treats a
            // non-speculative schedule result here as
            // `ErrWorkflowTaskStateInconsistent`
            // (updateworkflow/api.go:180-186).
            if !builder.state.buffered_events.is_empty() {
                return Err(Reject::WorkflowTaskStateInconsistent);
            }
            // An update with no pending WFT creates a SPECULATIVE task: no
            // persisted events, direct-to-matching dispatch; the completion
            // decides drop vs late materialization
            // (updateworkflow/api.go:171-186 @ v1.31.0).
            builder.schedule_speculative_workflow_task();
        }

        builder.finish()
    }

    /// Record a cancellation request. This does not close the workflow —
    /// the worker decides how to honour the request during its next WFT.
    fn apply_cancel(&self, loaded: LoadedRun, req: CancelRequest) -> Result<Transition, Reject> {
        let state = match loaded {
            LoadedRun::Absent => return Err(Reject::MissingRun),
            LoadedRun::Existing(state) => state,
        };
        // A cancel of a closed run is a success NO-OP — no event, no WFT:
        // "the request to cancel this workflow is a success even if the
        // target workflow has already finished". Only an open run checks the
        // caller's first execution run ID, and only then does a repeat
        // request short-circuit on `IsCancelRequested`, so a mismatch is
        // refused even after an earlier cancel
        // (service/history/api/requestcancelworkflow/api.go:44-81 @ v1.32.0).
        // The closed no-op is also what turns a cancel-external against a
        // finished target into the source's
        // ExternalWorkflowExecutionCancelRequested SUCCESS event.
        if !state.is_open() {
            return TransitionBuilder::new(state, req.now, req.request.principal.clone()).finish();
        }
        reject_first_execution_run_mismatch(&state, req.first_execution_run_id.as_deref())?;
        if state.cancel_requested {
            return TransitionBuilder::new(state, req.now, req.request.principal.clone()).finish();
        }
        let mut builder = TransitionBuilder::new(state, req.now, req.request.principal.clone());
        // `cancel_requested` answers a repeat, so a client's cancellation needs no
        // request record. With one, a cancellation whose ID an earlier signal used
        // would be answered as a repeat and never asked of the run. Another run's
        // cancellation carries the ID of its own delivery, and the record proves
        // to the sender that this run took it (`external_provenance`,
        // `crates/tokeira-runtime/src/publisher/outbound/external.rs`).
        if req.external_initiator.is_some() {
            builder.request_dedupe_ops.push(RequestDedupeOp {
                request_id: req.request.request_id.clone(),
            });
        }
        let kind = HistoryEventKind::WorkflowExecutionCancelRequested {
            reason: req.reason,
            external_workflow_execution: req.external_initiator,
            external_initiated_event_id: req.external_initiated_event_id,
            identity: req.request.caller_identity.clone().unwrap_or_default(),
            request_id: req.request.request_id.0,
            links: req.links,
        };
        // `cancel_requested` flips at admission even when the event buffers:
        // v1.31.0 mutates the execution info immediately while the event sits
        // in the buffer (`ReplicateWorkflowExecutionCancelRequestedEvent`,
        // mutable_state_impl.go @ v1.31.0).
        builder.state.cancel_requested = true;
        // Buffered while a WFT is started; otherwise appended after a
        // scheduled speculative task converts, like a signal.
        builder.append_external(kind);

        if builder.state.pending_workflow_task.is_none()
            && builder.state.status != ExecutionStatus::Paused
        {
            // Cancellation can create the first task before parent confirmation:
            // service/history/api/requestcancelworkflow/api.go:82-86 and
            // service/history/api/update_workflow_util.go:80-90 @ v1.31.0.
            // A later first-task release is then a no-op, as in
            // service/history/api/scheduleworkflowtask/api.go:40-44 @ v1.31.0.
            // Keep the original delay timer, just as for a non-child cancellation.
            if let Some(gate) = builder
                .state
                .outbound
                .as_mut()
                .and_then(|outbound| outbound.child_gate.as_mut())
            {
                gate.released = true;
            }
            builder.schedule_workflow_task();
        }

        builder.finish()
    }

    /// Forcefully close the workflow. Unlike cancel, terminate is
    /// immediate — the worker gets no say. All pending activities and
    /// timers are deleted because they can never resolve.
    ///
    /// When a WFT is started, it is force-failed first (cause
    /// `ForceCloseCommand`) and buffered events flush before the terminated
    /// event, matching `TerminateWorkflow`
    /// (`service/history/workflow/util.go:115 @ v1.31.0`).
    fn apply_terminate(
        &self,
        loaded: LoadedRun,
        req: TerminateRequest,
    ) -> Result<Transition, Reject> {
        // A closed run answers first, then the caller's first execution run
        // ID (service/history/api/terminateworkflow/api.go:46-57 @ v1.32.0).
        let state = expect_open(loaded)?;
        reject_first_execution_run_mismatch(&state, req.first_execution_run_id.as_deref())?;
        let mut builder = TransitionBuilder::new(state, req.now, req.request.principal.clone());
        builder.request_dedupe_ops.push(RequestDedupeOp {
            request_id: req.request.request_id.clone(),
        });
        builder.terminate_run(req.reason, req.details, req.identity, req.links);
        builder.finish()
    }

    /// Force-close-then-terminate driven by `RespondWorkflowTaskFailed` with
    /// cause `GRPC_MESSAGE_TOO_LARGE`
    /// (`respondworkflowtaskfailed/api.go:88 @ v1.31.0`): instead of the WFT
    /// retry path, the started WFT is failed with `ForceCloseCommand`,
    /// buffered events flush, and the run terminates. Fencing matches the
    /// WFT-failed path so a stale task token is rejected (spec:
    /// kernel-event-buffering Req 4.2, 5.1).
    fn apply_terminate_on_workflow_task_failed(
        &self,
        loaded: LoadedRun,
        req: TerminateOnWorkflowTaskFailedRequest,
    ) -> Result<Transition, Reject> {
        let state = expect_open(loaded)?;
        let pending = state
            .pending_workflow_task
            .clone()
            .ok_or(Reject::NoPendingWorkflowTask)?;
        let started_event_id = pending
            .started_event_id
            .ok_or(Reject::WorkflowTaskNotStarted {
                logical_seq: pending.logical_seq.0,
            })?;
        if pending.logical_seq != req.logical_seq {
            return Err(Reject::WorkflowTaskSeqMismatch {
                expected: pending.logical_seq.0,
                got: req.logical_seq.0,
            });
        }
        if started_event_id != req.started_event_id {
            return Err(Reject::WorkflowTaskTokenMismatch);
        }

        let mut builder = TransitionBuilder::new(state, req.now, req.request.principal.clone());
        builder.request_dedupe_ops.push(RequestDedupeOp {
            request_id: req.request.request_id.clone(),
        });
        builder.terminate_run(req.reason, None, req.identity, Vec::new());
        builder.finish()
    }

    /// Freeze the workflow so no new WFTs are dispatched. Bumps the
    /// `wft_stamp` and activity stamps to invalidate any in-flight
    /// task tokens, preventing stale completions from landing.
    fn apply_pause_workflow(
        &self,
        loaded: LoadedRun,
        req: PauseWorkflowRequest,
    ) -> Result<Transition, Reject> {
        let state = expect_open(loaded)?;

        if state.status == ExecutionStatus::Paused {
            if let Some(info) = &state.pause_info
                && info.request_id == req.request.request_id.0
            {
                return TransitionBuilder::new(state, req.now, req.request.principal.clone())
                    .finish();
            }
            return Err(Reject::AlreadyPaused);
        }

        // No request record: the status and the pause's own ID, above, answer a
        // repeat. A client can use one ID for a pause, for the next one, or for a
        // signal before it, and each pause of a running workflow counts
        // (service/history/api/pauseworkflow/api.go:59-69 @ v1.32.0).
        let mut builder = TransitionBuilder::new(state, req.now, req.request.principal.clone());
        builder.append_external(HistoryEventKind::WorkflowExecutionPaused {
            identity: req.identity.clone(),
            reason: req.reason.clone(),
            request_id: req.request.request_id.0.clone(),
        });
        builder.state.status = ExecutionStatus::Paused;
        builder.state.pause_info = Some(PauseInfo {
            pause_time: req.now,
            identity: req.identity,
            reason: req.reason,
            request_id: req.request.request_id.0,
        });
        builder.state.wft_stamp += 1;

        let activity_ids: Vec<_> = builder.state.activities.keys().cloned().collect();
        for activity_id in activity_ids {
            if let Some(activity) = builder.state.activities.get_mut(&activity_id) {
                activity.invalidate_offer();
                builder
                    .activity_ops
                    .push(ActivityOp::Upsert(activity.clone()));
            }
        }

        builder.finish()
    }

    /// Resume a paused workflow. Re-enqueues every pending activity
    /// because their dispatch ops were suppressed while paused.
    fn apply_unpause_workflow(
        &self,
        loaded: LoadedRun,
        req: UnpauseWorkflowRequest,
    ) -> Result<Transition, Reject> {
        let state = expect_open(loaded)?;
        if state.status != ExecutionStatus::Paused {
            return Err(Reject::NotPaused);
        }

        // No request record, as for a pause: only the status decides
        // (service/history/api/unpauseworkflow/api.go:59-61 @ v1.32.0).
        let mut builder = TransitionBuilder::new(state, req.now, req.request.principal.clone());
        builder.append_external(HistoryEventKind::WorkflowExecutionUnpaused {
            identity: req.identity,
            reason: req.reason,
            request_id: req.request.request_id.0,
        });
        builder.state.status = ExecutionStatus::Running;
        builder.state.pause_info = None;
        builder.state.wft_stamp += 1;

        let activity_ids: Vec<_> = builder.state.activities.keys().cloned().collect();
        for activity_id in activity_ids {
            let snapshot = {
                let activity = builder
                    .state
                    .activities
                    .get_mut(&activity_id)
                    .expect("activity must exist");
                // Only scheduled activities had their dispatch suppressed by the
                // workflow pause. A running attempt keeps executing, and an
                // individually-paused activity must stay paused, so re-enqueuing
                // either one recreates a durable dispatch row that no worker can
                // ever start — the poll seam just re-consumes and drops the offer
                // on every sweep. Leave them untouched.
                if activity.started_event_id.is_some() || activity.pause_info.is_some() {
                    continue;
                }
                activity.invalidate_offer();
                activity.clone()
            };
            builder
                .activity_ops
                .push(ActivityOp::Upsert(snapshot.clone()));
            enqueue_activity_dispatch(&mut builder, &snapshot);
        }

        if builder.state.pending_workflow_task.is_none() {
            builder.schedule_workflow_task();
        } else if builder
            .state
            .pending_workflow_task
            .as_ref()
            .is_some_and(|pending| {
                pending.started_event_id.is_none() && pending.task_type == WorkflowTaskType::Normal
            })
        {
            let logical_seq = renew_pending_workflow_task_incarnation(&mut builder.state)?;
            let pending = builder
                .state
                .pending_workflow_task
                .as_ref()
                .expect("pending task exists");
            let sticky = builder.state.sticky.as_ref().filter(|affinity| {
                !affinity.sticky_queue.0.is_empty() && pending.schedule_to_start_deadline.is_some()
            });
            builder.dispatch_ops.push(DispatchOp::EnqueueWorkflowTask {
                queue: QueueKey {
                    namespace_id: builder.state.namespace_id,
                    task_queue: sticky.map_or_else(
                        || builder.state.task_queue.clone(),
                        |affinity| affinity.sticky_queue.clone(),
                    ),
                    task_kind: tokeira_types::TaskKind::Workflow,
                    deployment: builder.state.deployment.clone(),
                    build_id: builder.state.build_id.clone(),
                },
                logical_seq,
                sticky_preferred: sticky.map(|affinity| affinity.worker_identity.clone()),
                normal_task_queue: Some(builder.state.task_queue.clone()),
                speculative: false,
                priority: builder.state.priority.clone(),
            });
        }
        builder.finish()
    }

    /// Hot-patch activity options (timeouts, task queue) without
    /// cancelling and re-scheduling the activity.
    fn apply_update_activity_options(
        &self,
        loaded: LoadedRun,
        req: UpdateActivityOptionsRequest,
    ) -> Result<Transition, Reject> {
        let state = expect_open(loaded)?;
        let mut builder = TransitionBuilder::new(state, req.now, req.request.principal.clone());
        let activity_ids = matching_activity_ids(&builder.state, &req.target);
        if activity_ids.is_empty() {
            return Err(Reject::UnknownActivity(req.target.label()));
        }
        // The call leaves no record of its request id, because v1.32.0 applies every
        // options update of a workflow's activity. A record would drop a second call
        // that reuses the id, and a signal that shares it
        // (service/history/api/updateactivityoptions/api.go:56-90,
        // chasm/lib/activity/handler.go:494-510 @ v1.32.0).
        let run_task_queue = builder.state.task_queue.clone();

        for activity_id in activity_ids {
            let activity = builder
                .state
                .activities
                .get_mut(&activity_id)
                .expect("activity must exist");
            activity.keep_retry_expiration();
            if req.restore_original_options {
                let original = req.original_options.get(&activity_id).ok_or_else(|| {
                    Reject::InvalidActivityOptions(format!(
                        "original options missing for activity `{activity_id}`"
                    ))
                })?;
                activity.task_queue = original.task_queue.clone();
                activity.schedule_to_close_timeout = original.schedule_to_close_timeout;
                activity.schedule_to_start_timeout = original.schedule_to_start_timeout;
                activity.start_to_close_timeout = original.start_to_close_timeout;
                activity.heartbeat_timeout = original.heartbeat_timeout;
                update_retry_numbers(&mut activity.retry_policy, original.retry_policy.as_ref());
                activity.priority = original.priority.clone();
            } else {
                match &req.task_queue {
                    FieldChange::Set(task_queue) => activity.task_queue = task_queue.clone(),
                    FieldChange::Clear | FieldChange::Unchanged => {}
                }
                apply_optional_duration_change(
                    &mut activity.schedule_to_close_timeout,
                    &req.schedule_to_close_timeout,
                );
                apply_optional_duration_change(
                    &mut activity.schedule_to_start_timeout,
                    &req.schedule_to_start_timeout,
                );
                apply_optional_duration_change(
                    &mut activity.start_to_close_timeout,
                    &req.start_to_close_timeout,
                );
                apply_optional_duration_change(
                    &mut activity.heartbeat_timeout,
                    &req.heartbeat_timeout,
                );
                let mut merged = activity.retry_policy.clone();
                req.retry_policy
                    .apply_to(&mut merged)
                    .map_err(|reason| Reject::InvalidActivityOptions(reason.to_string()))?;
                // Only the transition sees the policy in lane order. The runtime's
                // backoff calculation can precede another update. Rejecting here
                // also discards every earlier target and its dispatch effects
                // (service/history/api/updateactivityoptions/api.go:157-168,204-212,
                // service/history/api/update_workflow_util.go:70-74,112-114 @ v1.32.0).
                if req.retry_policy.has_subpath()
                    && let Some(policy) = &merged
                {
                    validate_merged_activity_retry_policy(policy, &req.retry_policy)?;
                }
                update_retry_numbers(&mut activity.retry_policy, merged.as_ref());
                req.priority.apply_to(&mut activity.priority);
            }
            // The merged options are validated as a schedule command's are, with
            // the run's queue as the parent, so an update may not move an activity
            // onto a reserved queue that its schedule could not have named
            // (`adjustActivityOptions`,
            // service/history/api/updateactivityoptions/api.go:215, 223-241 @
            // v1.32.0). A refusal leaves the run unchanged, as the transition is
            // abandoned whole.
            if is_internal_per_ns_task_queue(&activity.task_queue.0)
                && !is_internal_per_ns_task_queue(&run_task_queue.0)
            {
                return Err(Reject::InvalidActivityOptions(
                    internal_per_ns_task_queue_refusal(&activity.task_queue.0, &run_task_queue.0),
                ));
            }
            activity.invalidate_offer();
            if activity.started_at.is_none()
                && let Some(reschedule_at) = req.reschedule_at.get(&activity_id)
            {
                activity.current_attempt_scheduled_at = Some(*reschedule_at);
            }
            builder
                .activity_ops
                .push(ActivityOp::Upsert(activity.clone()));
            let redispatch = activity.started_at.is_none()
                && activity.pause_info.is_none()
                && builder.state.status != ExecutionStatus::Paused;
            let activity = activity.clone();
            if redispatch {
                enqueue_activity_dispatch(&mut builder, &activity);
            }
        }
        builder.finish()
    }

    /// Pause all activities selected from one authoritative state image.
    fn apply_pause_activity(
        &self,
        loaded: LoadedRun,
        req: PauseActivityRequest,
    ) -> Result<Transition, Reject> {
        let state = expect_open(loaded)?;
        let mut builder = TransitionBuilder::new(state, req.now, req.request.principal.clone());
        let activity_ids = matching_activity_ids(&builder.state, &req.target);
        if activity_ids.is_empty() {
            return Err(Reject::UnknownActivity(req.target.label()));
        }
        // Only a live pause can identify its own retry. A run-wide dedupe
        // entry would suppress a fresh pause after unpause. Rules have no id
        // (service/history/workflow/mutable_state_impl.go:9949-9958 @ v1.32.0).
        let pause_id = if req.rule_id.is_some() {
            ""
        } else {
            &req.pause_request_id
        };
        for activity_id in activity_ids {
            let activity = builder
                .state
                .activities
                .get_mut(&activity_id)
                .expect("activity must exist");
            // Rejecting discards the entire builder, including any earlier
            // matches. A retry keeps the original metadata and delivery fence
            // (service/history/workflow/activity.go:260-275 @ v1.32.0).
            if activity.pause_info.is_some() {
                if activity.pause_request_id != pause_id {
                    return Err(Reject::ActivityAlreadyPaused);
                }
                continue;
            }
            pause_id.clone_into(&mut activity.pause_request_id);
            // A running worker must still be able to complete.
            if activity.started_event_id.is_none() {
                activity.invalidate_offer();
            }
            activity.pause_info = Some(ActivityPauseInfo {
                pause_time: req.now,
                identity: req.identity.clone(),
                reason: req.reason.clone(),
                rule_id: req.rule_id.clone(),
            });
            builder
                .activity_ops
                .push(ActivityOp::Upsert(activity.clone()));
        }
        builder.finish()
    }

    /// Resume all selected paused activities and re-enqueue scheduled matches.
    fn apply_unpause_activity(
        &self,
        loaded: LoadedRun,
        req: UnpauseActivityRequest,
    ) -> Result<Transition, Reject> {
        let state = expect_open(loaded)?;
        let mut builder = TransitionBuilder::new(state, req.now, req.request.principal.clone());
        let activity_ids = matching_activity_ids(&builder.state, &req.target);
        if activity_ids.is_empty() {
            return Err(Reject::UnknownActivity(req.target.label()));
        }
        // No record, as for an options update: an activity that is paused again takes a
        // second unpause with the same id (service/history/api/unpauseactivity/api.go:26-46,
        // 103-124 @ v1.32.0).
        for activity_id in activity_ids {
            let snapshot = {
                let activity = builder
                    .state
                    .activities
                    .get_mut(&activity_id)
                    .expect("selected activity must exist");
                // v1.31.0 skips already-unpaused matches rather than failing
                // the whole type-targeted request
                // (`processUnpauseActivityRequest`, unpauseactivity/api.go).
                if activity.pause_info.is_none() {
                    continue;
                }
                activity.pause_info = None;
                activity.pause_request_id.clear();
                // Fence the old delivery even for running attempts
                // (service/history/workflow/activity.go:380-389 @ v1.32.0).
                activity.invalidate_offer();
                if req.reset_attempts {
                    activity.attempt = 1;
                }
                if req.reset_heartbeat {
                    // Details and their time clear together
                    // (`UnpauseActivity`, activity.go:401-404 @ v1.31.0).
                    activity.heartbeat_details = None;
                    activity.last_heartbeat_at = None;
                }
                if activity.started_event_id.is_none() {
                    activity.current_attempt_scheduled_at = Some(req.dispatch_at);
                }
                activity.clone()
            };
            if builder.state.status != ExecutionStatus::Paused
                && snapshot.started_event_id.is_none()
            {
                enqueue_activity_dispatch(&mut builder, &snapshot);
            }
            builder.activity_ops.push(ActivityOp::Upsert(snapshot));
        }
        builder.finish()
    }

    /// Reset all selected activities while keeping the current running attempt
    /// eligible to heartbeat or complete when its token still matches.
    fn apply_reset_activity(
        &self,
        loaded: LoadedRun,
        req: ResetActivityRequest,
    ) -> Result<Transition, Reject> {
        let state = expect_open(loaded)?;
        let mut builder = TransitionBuilder::new(state, req.now, req.request.principal.clone());
        let activity_ids = matching_activity_ids(&builder.state, &req.target);
        if activity_ids.is_empty() {
            return Err(Reject::UnknownActivity(req.target.label()));
        }
        if req.restore_original_options
            && activity_ids
                .iter()
                .any(|activity_id| !req.original_options.contains_key(activity_id))
        {
            return Err(Reject::ResetConstraintViolation {
                reason: "original activity options are missing from schedule history".to_string(),
            });
        }
        // No record, as for an options update: every call resets the activity
        // (service/history/api/resetactivity/api.go:31-81 @ v1.32.0).
        for activity_id in activity_ids {
            let snapshot = {
                let activity = builder
                    .state
                    .activities
                    .get_mut(&activity_id)
                    .expect("selected activity must exist");
                let was_started = activity.started_event_id.is_some();
                let was_paused = activity.pause_info.is_some();

                activity.attempt = 1;
                activity.activity_reset = true;
                if req.reset_heartbeat {
                    // The current running instance may continue heartbeating;
                    // retry preparation consumes this flag and clears details
                    // for the next instance (activity.go:63-97,286-379 @
                    // v1.31.0).
                    activity.reset_heartbeats = true;
                }

                if let Some(original) = req.original_options.get(&activity_id) {
                    activity.keep_retry_expiration();
                    activity.task_queue = original.task_queue.clone();
                    activity.schedule_to_close_timeout = original.schedule_to_close_timeout;
                    activity.schedule_to_start_timeout = original.schedule_to_start_timeout;
                    activity.start_to_close_timeout = original.start_to_close_timeout;
                    activity.heartbeat_timeout = original.heartbeat_timeout;
                    update_retry_numbers(
                        &mut activity.retry_policy,
                        original.retry_policy.as_ref(),
                    );
                    // Restoring options invalidates their timers separately
                    // from any scheduled-reset regeneration
                    // (`ResetActivity`, activity.go:326-343 @ v1.31.0).
                    activity.invalidate_offer();
                }

                // Clear the pause even when an attempt owns the activity.
                // An unpause already fences the previous delivery, so a
                // scheduled reset needs exactly one stamp increment
                // (service/history/workflow/activity.go:344-359 @ v1.32.0).
                if was_paused && !req.keep_paused {
                    activity.pause_info = None;
                    activity.pause_request_id.clear();
                    activity.invalidate_offer();
                }
                if !was_started && activity.pause_info.is_none() {
                    if !was_paused {
                        activity.invalidate_offer();
                    }
                    if req.reset_heartbeat {
                        // No worker owns a scheduled activity, so there is no
                        // current-instance heartbeat stream to preserve; the
                        // details and their time clear together
                        // (`ResetActivity`, activity.go:361-365 @ v1.31.0).
                        activity.heartbeat_details = None;
                        activity.last_heartbeat_at = None;
                    }
                    activity.current_attempt_scheduled_at = Some(req.dispatch_at);
                }
                activity.clone()
            };

            if builder.state.status != ExecutionStatus::Paused
                && snapshot.started_event_id.is_none()
                && snapshot.pause_info.is_none()
            {
                enqueue_activity_dispatch(&mut builder, &snapshot);
            }
            builder.activity_ops.push(ActivityOp::Upsert(snapshot));
        }
        builder.finish()
    }

    /// Fork the workflow history at a prior event, closing this run
    /// and pointing to a new run that will replay from the fork point.
    fn apply_reset(&self, loaded: LoadedRun, req: ResetRequest) -> Result<Transition, Reject> {
        // Reset forks a run regardless of its status — v1.31.0 routinely resets a
        // CLOSED run to an earlier point (workflow_resetter.go replays the base
        // branch with no open-check). Only the fork matters here; terminating the
        // current run (if it is running) is handled below and is skipped when the
        // base is already closed.
        let state = match loaded {
            LoadedRun::Existing(state) => state,
            LoadedRun::Absent => return Err(Reject::MissingRun),
        };
        let was_open = state.is_open();

        if req.fork_event_id <= 0 {
            return Err(Reject::ResetConstraintViolation {
                reason: format!("fork_event_id must be positive, got {}", req.fork_event_id),
            });
        }
        if req.fork_event_id > state.last_event_id {
            return Err(Reject::ResetConstraintViolation {
                reason: format!(
                    "fork_event_id {} exceeds last_event_id {}",
                    req.fork_event_id, state.last_event_id
                ),
            });
        }

        let (scheduled_event_id, started_event_id) = match &state.pending_workflow_task {
            Some(pending) => (
                pending.scheduled_event_id,
                pending.started_event_id.unwrap_or(0),
            ),
            None => (0, 0),
        };

        let logical_seq = state.next_workflow_task_seq;
        let base_run_id = state.run_id;

        let mut builder = TransitionBuilder::new(state, req.now, req.request.principal.clone());
        // The base run of a reset records the run it was reset INTO
        // (`ExecutionInfo.ResetRunId`, mutable_state_impl.go:1010 @ v1.31.0),
        // surfaced via DescribeMutableState. This holds whether the base is the
        // run being terminated (base == current, running) or a closed base.
        builder.state.reset_run_id = Some(req.new_run_id);
        builder.request_dedupe_ops.push(RequestDedupeOp {
            request_id: req.request.request_id.clone(),
        });
        builder.emit(HistoryEventKind::WorkflowTaskFailed {
            logical_seq,
            scheduled_event_id,
            started_event_id,
            failure_cause: crate::command::WorkflowTaskFailedCause::ResetWorkflow,
            failure_details: None,
            identity: tokeira_types::WorkerIdentity("reset".into()),
            base_run_id: Some(base_run_id),
            new_run_id: Some(req.new_run_id),
            fork_event_version: None,
            fork_event_id: Some(req.fork_event_id),
        });
        // Events buffered while the base's WFT was started flush onto the BASE
        // right after its reset marker ("failWorkflowTask fails then flushes",
        // service/history/workflow/util.go:26 @ v1.31.0). They land post-fork,
        // which is exactly what makes a buffered signal visible to the reapply
        // scan (TestBufferedSignalIsReappliedOnReset) — or droppable under the
        // exclude bits — instead of dying with the terminated base.
        builder.flush_buffered();
        // A RUNNING base (base == current, running) is terminated by the reset;
        // a base that is already closed keeps its terminal status — only the
        // `ResetRunId` link (set above) is recorded. Child parent-close-policy is
        // NOT applied on reset: v1.31.0 reconnects the base's children onto the new
        // run rather than terminating them. The terminated base keeps its pending
        // activities, as on any terminate: v1.31.0 closes it through
        // `TerminateWorkflow` (workflow_resetter.go:629-642 @ v1.31.0).
        if was_open {
            builder.close(ExecutionStatus::Terminated);
            take_children_at_close(&mut builder.state);
        }

        builder.finish()
    }

    /// Mutate versioning override and completion callbacks on a live run.
    fn apply_update_execution_options(
        &self,
        loaded: LoadedRun,
        req: UpdateExecutionOptionsRequest,
    ) -> Result<Transition, Reject> {
        let state = expect_open(loaded)?;
        // Two copies of a start can both choose to attach before either has. The
        // run's own map tells the second that its ID is there, for a start or an
        // update (service/history/api/startworkflow/api.go:338-359 @ v1.32.0). The
        // workflow's request record can't, because a signal that used the ID holds
        // the same record, and the start would be answered without attaching. This
        // comes before the limit, whose last place the first copy may have taken.
        if req
            .attached_request_id
            .as_ref()
            .is_some_and(|id| holds_start_or_update_id(&state, id))
        {
            return Ok(TransitionBuilder::new(state, req.now, None).finish_noop());
        }
        if let Some(limit) = req.completion_callback_limit {
            let existing = state.completion_callbacks.len();
            // The total must be checked against the state loaded inside the
            // lane's OCC loop. A preflight count would race another attachment
            // and could admit more callbacks than the configured maximum
            // (`addCompletionCallbacksHsm`, mutable_state_impl.go:3154-3161
            // @ v1.31.0).
            if !req.attached_completion_callbacks.is_empty()
                && req.attached_completion_callbacks.len() > limit.saturating_sub(existing)
            {
                return Err(Reject::CompletionCallbackLimitExceeded { limit, existing });
            }
        }
        let mut versioning_override =
            resolve_versioning_override_change(&state, req.versioning_override)?;
        let mut priority = resolve_priority_change(&state, req.priority);
        let priority_changed = !matches!(priority, FieldChange::Unchanged);
        let options_changed =
            priority_changed || !matches!(versioning_override, FieldChange::Unchanged);
        if options_changed {
            // An event that changes one option names the other too, with the value that the
            // run keeps. Without an override it says so, and without a priority it names
            // none. An event that only attaches a start to the run names neither
            // (service/history/api/updateworkflowoptions/api.go:163-167 and
            // service/history/api/startworkflow/api.go:731-741 @ v1.32.0).
            if matches!(versioning_override, FieldChange::Unchanged) {
                versioning_override = match state.versioning_override() {
                    Some(current) => FieldChange::Set(current.clone()),
                    None => FieldChange::Clear,
                };
            }
            if let (FieldChange::Unchanged, Some(current)) = (&priority, &state.priority) {
                priority = FieldChange::Set(current.clone());
            }
        }
        let mut completion_callbacks = req.completion_callbacks;
        if let FieldChange::Set(callbacks) = &mut completion_callbacks {
            stamp_callback_registration_times(callbacks, req.now);
        }
        let mut attached_completion_callbacks = req.attached_completion_callbacks;
        stamp_callback_registration_times(&mut attached_completion_callbacks, req.now);

        // `MergeAndApply` returns Noop and authors no event when the merged
        // options equal current state (`updateworkflowoptions/api.go @
        // v1.31.0`). Attached conflict-policy data shares this command, so the
        // fast path is valid only when every other mutation channel is empty.
        if !options_changed
            && matches!(completion_callbacks, FieldChange::Unchanged)
            && attached_completion_callbacks.is_empty()
            && req.attached_links.is_empty()
            && req.attached_request_id.is_none()
        {
            return Ok(TransitionBuilder::new(state, req.now, None).finish_noop());
        }
        let mut builder = TransitionBuilder::new(state, req.now, req.request.principal.clone());
        // Captured before the emit moves it; an attached request id (set when a
        // UseExisting start attaches to this run) authors this options-updated
        // event and must appear in request_id_infos (Req 5.3).
        let attached_request_id_for_map = req.attached_request_id.clone();
        // Buffers to BUFFERED_EVENT_ID when a WFT is started; the RequestIdInfo
        // then reports `buffered:true, event_id:0` until the flush wires the
        // real id and clears the flag (Describe assertion in TestBufferedEvents:
        // {Buffered:true, EventId:0} → {Buffered:false, EventId:14}).
        let options_event_id =
            builder.append_external(HistoryEventKind::WorkflowExecutionOptionsUpdated {
                identity: req.request.caller_identity.clone().unwrap_or_default(),
                versioning_override: versioning_override.clone(),
                completion_callbacks: completion_callbacks.clone(),
                attached_completion_callbacks: attached_completion_callbacks.clone(),
                attached_links: req.attached_links.clone(),
                attached_request_id: req.attached_request_id,
                priority: priority.clone(),
            });
        if let Some(attached_request_id) = attached_request_id_for_map {
            record_attachment_id(&mut builder.state, attached_request_id, options_event_id);
        }

        // The run takes what the event names, as replay does. An equal override
        // changes no route, so the waiting workflow task stays where it is, but
        // the waiting activities are always dispatched again
        // (service/history/workflow/mutable_state_impl.go:5885-5892,6038-6086 @ v1.32.0).
        let routing_changed = match versioning_override {
            FieldChange::Set(value) => builder.state.set_versioning_override(Some(value)),
            FieldChange::Clear => builder.state.set_versioning_override(None),
            FieldChange::Unchanged => false,
        };
        match priority {
            FieldChange::Set(priority) => builder.state.priority = Some(priority),
            FieldChange::Clear => builder.state.priority = None,
            FieldChange::Unchanged => {}
        }
        if priority_changed || routing_changed {
            builder.redispatch_pending_workflow_task_for_options(routing_changed);
        }
        if options_changed {
            builder.redispatch_pending_activities(Duration::ZERO);
        }

        match completion_callbacks {
            FieldChange::Set(callbacks) => {
                builder.state.completion_callbacks = callbacks;
            }
            FieldChange::Clear => {
                builder.state.completion_callbacks.clear();
            }
            FieldChange::Unchanged => {}
        }
        builder
            .state
            .completion_callbacks
            .extend(attached_completion_callbacks);
        builder.state.links.extend(req.attached_links);

        builder.finish()
    }

    /// Close the workflow because a server-enforced timeout fired.
    /// This is not a worker decision — the runtime drives it.
    fn apply_workflow_execution_timed_out(
        &self,
        loaded: LoadedRun,
        req: WorkflowExecutionTimedOutRequest,
    ) -> Result<Transition, Reject> {
        let state = expect_open(loaded)?;
        let mut builder = TransitionBuilder::new(state, req.now, None);
        // A workflow-level timeout is a forced close like terminate: a started
        // WFT is failed first (ForceCloseCommand) and buffered events flush
        // before the timed-out event (`TimeoutWorkflow`,
        // `service/history/workflow/util.go:71 @ v1.31.0`).
        builder.force_close_started_workflow_task();
        builder.flush_buffered();
        builder.emit(HistoryEventKind::WorkflowExecutionTimedOut {
            timeout_type: req.timeout_type,
            retry_state: req.retry_state,
            new_execution_run_id: req.new_execution_run_id,
        });
        builder.close(ExecutionStatus::TimedOut);
        builder.apply_parent_close_policy();

        builder.finish()
    }

    /// Mark a pending WFT as started. Validates the logical sequence
    /// to prevent stale dispatches from mutating state.
    fn apply_workflow_task_started(
        &self,
        loaded: LoadedRun,
        mut req: StartWorkflowTaskRequest,
    ) -> Result<Transition, Reject> {
        let state = expect_open(loaded)?;
        // Matching uses the partition kind. Here the current sticky queue
        // identifies that partition. If affinity was reset after an offer,
        // the name alone no longer identifies a sticky poll.
        // A normal-queue fallback and an opted-out worker still report theirs
        // (service/matching/task_queue_partition_manager.go:769-798,
        // service/matching/matching_engine.go:775-783 and
        // common/worker_versioning/worker_versioning.go:546-561 @ v1.32.0).
        if state.sticky.as_ref().is_some_and(|sticky| {
            !sticky.sticky_queue.0.is_empty() && sticky.sticky_queue == req.polled_task_queue
        }) {
            req.worker_version = req.worker_version.filter(|stamp| !stamp.use_versioning);
        }
        // Only matching can supply a new assignment. A completion-owned
        // inline start has no redirect and cannot reassign the run from
        // the completing worker’s stamp (service/history/workflow/mutable_state_impl.go:3658-3669
        // and service/history/workflow/workflow_task_state_machine.go:224-243 @ v1.32.0).
        let build = req
            .worker_version
            .as_ref()
            .and_then(crate::WorkerVersionStamp::assigned_build);
        let mut builder = TransitionBuilder::new(state, req.now, None);
        builder.start_workflow_task(req)?;
        if let Some(build) = build {
            // Once a workflow task has completed, only redirect info from a
            // redirect rule lets a start move the assignment, and Tokeira
            // refuses those rules. A start on any other build is refused,
            // whether or not the run has an assignment; matching drops it and
            // keeps polling (service/history/workflow/mutable_state_impl.go:3658-3669,9077-9079
            // and service/matching/matching_engine.go:809-819 @ v1.32.0).
            // An assigned run's task goes only to its build, so the case that
            // arises is a run without an assignment whose task went to its
            // stamp's current build (common/worker_versioning/worker_versioning.go:286-295 @ v1.32.0).
            // Before the first completion the run has no activities, so a
            // reassignment moves nothing else
            // (service/history/workflow/workflow_task_state_machine.go:224-241 @ v1.32.0).
            if builder.state.previous_started_event_id != 0
                && builder.state.assigned_build_id() != Some(&build)
            {
                return Err(Reject::ObsoleteDispatchBuildId);
            }
            builder.state.assign_build(&build);
        }

        builder.finish()
    }

    /// Start a Worker Deployment transition and ensure a WFT exists to observe it.
    ///
    /// A redirect rejects the activity. Without a replacement workflow task
    /// the transition could then wait forever for a completion.
    /// service/history/api/recordactivitytaskstarted/api.go:71-91 and
    /// service/history/workflow/mutable_state_impl.go:9770-9778,9861-9892 @ v1.32.0
    fn apply_start_deployment_transition(
        &self,
        loaded: LoadedRun,
        req: crate::command::StartDeploymentTransitionRequest,
    ) -> Result<Transition, Reject> {
        let state = expect_open(loaded)?;
        let mut builder = TransitionBuilder::new(state, req.now, None);
        builder
            .state
            .start_version_transition(req.target, req.revision_number)?;
        if builder.state.pending_workflow_task.is_none() {
            builder.schedule_workflow_task();
        } else {
            builder.redispatch_pending_workflow_task_for_transition();
        }
        builder.finish()
    }

    /// Complete a workflow task and apply the worker's command batch.
    ///
    /// This is the most complex transition because it bridges the
    /// worker's view of history (frozen at `started_event_id`) with
    /// events that may have arrived concurrently (signals, updates).
    /// Two independent conditions can trigger a follow-up WFT:
    ///
    /// 1. `force_new_workflow_task` — the worker explicitly asks for
    ///    another turn (e.g., local-activity heartbeat keep-alive).
    ///    This is checked first because the worker knows it needs
    ///    more work regardless of buffered events.
    ///
    /// 2. Buffered events — `pre_completion_last_event_id > started_event_id`
    ///    means events landed while the WFT was in flight. The worker
    ///    never saw them, so a fresh WFT is needed for correctness.
    ///    This is the mechanism that preserves the query consistency
    ///    model: queries piggyback on WFTs, so any state a query
    ///    might observe must have been processed by a WFT first.
    ///
    /// These are separate checks because `force_new_workflow_task`
    /// can be true even when no events were buffered (heartbeat
    /// keep-alive), and buffered events can exist even when the
    /// worker didn't request a new task.
    fn apply_workflow_task_completed(
        &self,
        loaded: LoadedRun,
        req: WorkflowTaskCompletedRequest,
        cron_continuation: Option<CronContinuation>,
        retry_continuation: Option<RetryContinuation>,
    ) -> Result<Transition, Reject> {
        let state = expect_open(loaded)?;
        let inline_identity = req.identity.clone();
        let inline_worker_version = req.worker_version.clone();
        let pending = state
            .pending_workflow_task
            .clone()
            .ok_or(Reject::NoPendingWorkflowTask)?;
        let started_event_id = pending
            .started_event_id
            .ok_or(Reject::WorkflowTaskNotStarted {
                logical_seq: pending.logical_seq.0,
            })?;

        if pending.logical_seq != req.token.logical_seq {
            return Err(Reject::WorkflowTaskSeqMismatch {
                expected: pending.logical_seq.0,
                got: req.token.logical_seq.0,
            });
        }
        if pending.attempt != req.token.attempt || started_event_id != req.token.started_event_id {
            return Err(Reject::WorkflowTaskTokenMismatch);
        }

        // Refuse after token validation, without mutating paused state
        // (respondworkflowtaskcompleted/api.go:209-214 @ v1.31.0).
        if state.status == ExecutionStatus::Paused && req.force_new_workflow_task {
            return Err(Reject::ForcedWorkflowTaskWhilePaused);
        }
        // Only the original wire request decides progress: translation can drop
        // messages. Equality is still inside the heartbeat window
        // (respondworkflowtaskcompleted/api.go:304-343 @ v1.32.0).
        let heartbeat = req.force_new_workflow_task && req.heartbeat.wire_empty;
        let expired = heartbeat
            && pending.original_scheduled_at.is_some_and(|original| {
                original > OffsetDateTime::UNIX_EPOCH
                    && original
                        .checked_add(req.heartbeat.timeout)
                        .is_some_and(|deadline| req.now > deadline)
            });
        // The runtime made the version checks before this transition. A
        // refusal found on receipt answers now, before a dropped speculative
        // task or the completed event can record a field the refusal
        // protects, and before any command
        // (service/history/api/respondworkflowtaskcompleted/api.go:221-283,
        // workflow_task_completed_handler.go:168-175 @ v1.32.0). An expired
        // heartbeat records no completed event, so only its own part of the
        // refusal can apply, once the timeout below shows what it records.
        let timeout_refusal = match req.commands.first() {
            Some(WorkflowCommand::RefusedOnReceipt { message, .. }) if !expired => {
                return Err(Reject::RefusedOnReceipt(message.clone()));
            }
            Some(WorkflowCommand::RefusedOnReceipt { on_timeout, .. }) => on_timeout.clone(),
            _ => None,
        };
        let completion_deployment_version = req.deployment_version.clone();
        // Apply affinity only after materialization or timeout has used the old
        // queue. Even a discarded speculative completion can otherwise send
        // the next task back to a worker displaced by an activity start.
        // service/history/api/respondworkflowtaskcompleted/api.go:221-232,337-365 @ v1.32.0
        let apply_sticky = |state: &mut WorkflowState| {
            let Some(spec) = req.sticky.filter(|spec| !spec.queue.0.is_empty()) else {
                state.sticky = None;
                return;
            };
            let stamp = inline_worker_version
                .as_ref()
                .and_then(|worker| worker.stamp.as_ref());
            let transition = state
                .versioning_info
                .as_ref()
                .and_then(|info| info.version_transition.as_ref());
            if state
                .assigned_build_id()
                .is_none_or(|id| stamp.is_some_and(|s| s.build_id == id.0))
                && transition.is_none_or(|target| {
                    // Only versioned options contribute here. History still accepts
                    // a legacy deployment (service/history/workflow/workflow_task_state_machine.go:826
                    // and common/worker_versioning/worker_versioning.go:234-242 @ v1.32.0).
                    target.deployment()
                        == completion_deployment_version
                            .as_ref()
                            .filter(|_| !spec.legacy_deployment)
                })
            {
                state.sticky = Some(StickyAffinity {
                    worker_identity: inline_identity.clone(),
                    sticky_queue: spec.queue,
                    schedule_to_start_timeout: spec.schedule_to_start_timeout,
                });
            }
        };

        if expired {
            let mut builder = TransitionBuilder::new(state, req.now, req.request.principal.clone());
            builder.timeout_started_workflow_task(&pending, started_event_id, false);
            let before = builder.state.sticky.clone();
            apply_sticky(&mut builder.state);
            // v1.32.0 stores the request's sticky queue even as it times the
            // task out (api.go:347-365 @ v1.32.0), and Tokeira binds the
            // worker's identity to it. When that text is refused, nothing is
            // recorded; when the affinity is not taken, the timeout answers.
            if let Some(message) = timeout_refusal
                && builder.state.sticky.is_some()
                && builder.state.sticky != before
            {
                return Err(Reject::RefusedOnReceipt(message));
            }
            builder.schedule_workflow_task();
            builder.start_completion_workflow_task(
                req.inline_workflow_task.as_ref(),
                &inline_identity,
                inline_worker_version.as_ref(),
            )?;
            let mut transition = builder.finish()?;
            transition.workflow_task_heartbeat_timed_out = true;
            return Ok(transition);
        }

        // K3 (spec speculative-wft): a SPECULATIVE completion that is not a
        // heartbeat and carries ONLY update rejections (an empty command set
        // counts — nothing processed ≡ all-rejections) DROPS without trace:
        // no events persist, the pending task clears, and the SDK rewinds via
        // ResetHistoryEventId (`skipWorkflowTaskCompletedEvent`,
        // workflow_task_state_machine.go:676-748 @ v1.31.0). The rejection
        // messages arrive as kernel-owned `UpdateProtocolBody` values decoded
        // at the edge (owner amendment F1) so "rejection-only" is classified
        // without any proto dependency. The events-window guards the rewind:
        // interleaved events appended since the last completed workflow task
        // block the drop — none allowed without the client capability, up to
        // 10 (`DiscardSpeculativeWorkflowTaskMaximumEventsCount`, pinned
        // v1.31.0 default) with `discard_speculative_workflow_task_with_events`
        // (`:725`, constants.go:2447 @ v1.31.0).
        // Buffered events also block the drop (K4/Req 4.2): in v1.31.0 the
        // buffering transaction's close already CONVERTED the speculative
        // task to normal (`closeTransactionHandleSpeculativeWorkflowTask`,
        // mutable_state_impl.go:7238-7251 @ v1.31.0), so its completion can
        // never skip. Tokeira buffers without an intermediate transaction, so
        // the equivalent check lands here: a rejection-only completion with a
        // buffered signal materializes Scheduled/Started/Completed and the
        // buffer flushes after — corpus shape 5 WTScheduled, 6 WTStarted,
        // 7 WTCompleted, 8 Signaled
        // (`TestStartedSpeculativeWorkflowTask_ConvertToNormalBecauseOf`
        // `BufferedSignal`).
        if pending.task_type == WorkflowTaskType::Speculative
            && !req.force_new_workflow_task
            && state.buffered_events.is_empty()
            && req.commands.iter().all(|command| {
                matches!(
                    command,
                    WorkflowCommand::ProtocolMessage {
                        body: UpdateProtocolBody::Rejected { .. },
                        ..
                    }
                )
            })
        {
            let last_completed_event_id = state.previous_started_event_id + 1;
            let interleaved_events = state.last_event_id - last_completed_event_id;
            let window = if req.client_discards_speculative_with_events {
                10
            } else {
                0
            };
            if interleaved_events <= window {
                let mut builder =
                    TransitionBuilder::new(state, req.now, req.request.principal.clone());
                builder.request_dedupe_ops.push(RequestDedupeOp {
                    request_id: tokeira_types::RequestId(format!(
                        "wft-completed-{}-{}",
                        req.token.logical_seq.0, req.token.attempt
                    )),
                });
                // The rejections still resolve: each rejected update leaves
                // the admitted set (no event — rejections are traceless) and
                // the runtime notifies its waiters post-commit. A rejection of
                // an update the run doesn't hold counts against the total limit,
                // and is refused unless it carries its request (`reject_update`).
                builder.resurrection = UpdateSlots::at_completion(&builder.state);
                for command in req.commands {
                    if let WorkflowCommand::ProtocolMessage {
                        body:
                            UpdateProtocolBody::Rejected {
                                update_id,
                                has_request,
                                ..
                            },
                        ..
                    } = command
                    {
                        reject_update(
                            &mut builder,
                            &update_id,
                            has_request,
                            req.limits.total_updates,
                        )?;
                    }
                }
                // R.4 (Req 9): a dropped speculative task still reject-processes
                // — every DELIVERED update the worker neither accepted nor
                // rejected is removed from the admitted set (the runtime resolves
                // its waiter with `unprocessedUpdateFailure` post-commit). Only
                // updates admitted while the task ran (absent from the delivered
                // set) remain to drive the follow-up task.
                for update_id in &req.delivered_update_ids {
                    builder.state.admitted_updates.remove(update_id);
                }
                builder.state.pending_workflow_task = None;
                builder.state.workflow_task_attempt = 1;
                builder.state.workflow_task_build = None;
                builder.state.workflow_task_redirect_counter = 0;
                // M.1: the speculative task was discarded without a trace —
                // count a rollback (SpeculativeWorkflowTaskRollbacks @ v1.31.0).
                builder
                    .dispatch_ops
                    .push(DispatchOp::RecordSpeculativeOutcome {
                        namespace_id: builder.state.namespace_id,
                        committed: false,
                    });
                apply_sticky(&mut builder.state);
                // K7: updates admitted while this task ran still need a
                // delivery vehicle — schedule a follow-up task. An
                // update its event delivers needs none: it reaches the worker
                // in history (`needToSend`, `update/update.go:404-437 @
                // v1.31.0`).
                if builder
                    .state
                    .versioning_info
                    .as_ref()
                    .is_some_and(|info| info.version_transition.is_some())
                {
                    builder.schedule_workflow_task();
                } else if builder.state.has_admitted_update_to_send() {
                    if req.inline_workflow_task.is_some() {
                        builder.schedule_speculative_workflow_task();
                    } else {
                        builder.schedule_workflow_task();
                    }
                }
                builder.start_completion_workflow_task(
                    req.inline_workflow_task.as_ref(),
                    &inline_identity,
                    inline_worker_version.as_ref(),
                )?;
                return builder.finish();
            }
        }

        let mut builder = TransitionBuilder::new(state, req.now, req.request.principal.clone());

        // Capture last_event_id before emitting the completion event.
        // Events between started_event_id and this value arrived while
        // the WFT was in progress (e.g., signals) and need a fresh WFT.
        let pre_completion_last_event_id = builder.state.last_event_id;

        // Late materialization (Req B.6): a TRANSIENT (attempt>1) task's
        // Scheduled/Started events were never persisted; the whole retry chain
        // materializes exactly once — real WorkflowTaskScheduled +
        // WorkflowTaskStarted immediately before WorkflowTaskCompleted, with
        // contiguous ids (workflow_task_state_machine.go:750-800 @ v1.31.0).
        // With signals buffered during the started task the real ids equal the
        // virtual ones; if other events advanced history, fresh real ids are
        // assigned (v1.31.0 re-wires ids the same way at flush).
        let (scheduled_event_id, started_event_id) =
            if pending.attempt > 1 || pending.task_type == WorkflowTaskType::Speculative {
                // The materialized pair carries the task's ACTUAL schedule/start
                // times, not the completion time — the worker already observed
                // these timestamps on its poll response's synthesized transient
                // events, and the corpus asserts the persisted WorkflowTaskStarted
                // time equals what the worker saw (`workflowTask.ScheduledTime` /
                // `workflowTask.StartedTime` in `AddWorkflowTaskCompletedEvent`,
                // workflow_task_state_machine.go:768-800 @ v1.31.0).
                let scheduled = builder.emit_at(
                    pending.scheduled_at,
                    HistoryEventKind::WorkflowTaskScheduled {
                        logical_seq: pending.logical_seq,
                        task_queue: builder.state.current_workflow_task_queue().clone(),
                        workflow_task_timeout: builder.state.workflow_task_timeout,
                        attempt: pending.attempt,
                    },
                );
                let started = builder.emit_at(
                    pending.started_at.unwrap_or(req.now),
                    HistoryEventKind::WorkflowTaskStarted {
                        worker_version: builder.state.response_start_stamp(
                            inline_worker_version
                                .as_ref()
                                .and_then(|w| w.stamp.as_ref()),
                        ),
                        build_id_redirect_counter: builder.state.workflow_task_redirect_counter,
                        logical_seq: pending.logical_seq,
                        scheduled_event_id: scheduled,
                        attempt: pending.attempt,
                        identity: req.identity.clone(),
                        request_id: format!("transient-materialize-{}", pending.logical_seq.0),
                        // Materialization copies the Advice decided at the
                        // attempt's start; it never recomputes it against the
                        // thresholds in force now (stored task info,
                        // workflow_task_state_machine.go:790-794, 881-885, 954-958
                        // @ v1.31.0).
                        history_size_bytes: pending.advice.history_size_bytes,
                        suggest_continue_as_new: pending.advice.suggest_continue_as_new,
                        suggest_continue_as_new_reasons: pending
                            .advice
                            .suggest_continue_as_new_reasons
                            .clone(),
                        target_worker_deployment_version_changed: pending
                            .target_worker_deployment_version_changed,
                        target_version_changed_enabled: pending.target_version_changed_enabled,
                        target_revision_number: pending.target_revision_number,
                        target_deployment_version: pending.target_deployment_version.clone(),
                    },
                );
                (scheduled, started)
            } else {
                (pending.scheduled_event_id, started_event_id)
            };

        let worker_version = req.worker_version.clone();
        let wft_completed_event_id = builder.emit(HistoryEventKind::WorkflowTaskCompleted {
            logical_seq: req.token.logical_seq,
            scheduled_event_id,
            started_event_id,
            identity: req.identity.clone(),
            sdk_metadata: req.sdk_metadata,
            metering_metadata: req.metering_metadata,
            worker_version: req.worker_version,
            versioning_behavior: req.versioning_behavior,
            deployment_version: req.deployment_version.clone(),
            worker_deployment_name: req.worker_deployment_name.clone(),
        });
        evolve_auto_reset_points(
            &mut builder.state,
            worker_version.as_ref(),
            completion_deployment_version.as_ref(),
            wft_completed_event_id,
            req.now,
        );
        // The recorded completion adds its version to the used-versions list,
        // trimmed to the value limit; a dropped speculative completion returned
        // above, and a completion whose command fails its task is discarded whole
        // (`used-deployment-versions` criteria 2.1-2.3).
        builder.state.add_used_deployment_version(
            completion_deployment_version.as_ref(),
            Some(req.limits.search_attribute_value_size_limit),
        );
        builder.state.previous_started_event_id = started_event_id;
        builder.state.workflow_task_attempt = 1;
        // A completed task leaves no build to compare a retry with
        // (service/history/workflow/workflow_task_state_machine.go:1098-1123 @ v1.32.0).
        builder.state.workflow_task_build = None;
        builder.state.workflow_task_redirect_counter = 0;
        // A successful completion clears the consecutive-problem accumulator
        // and the recorded problem identity — v1.31.0's
        // `afterAddWorkflowTaskCompletedEvent` zeroes
        // `AttemptsSinceLastSuccess` and removes the reported-problems SA
        // plus its stored cause (`workflow_task_state_machine.go:838-846`,
        // `mutable_state_impl.go:6530-6541 @ v1.31.0`).
        builder.state.workflow_task_attempts_since_last_success = 0;
        builder.state.last_workflow_task_problem = None;
        builder.state.pending_workflow_task = None;
        builder
            .state
            .apply_wft_worker_version(worker_version.as_ref(), req.versioning_behavior);
        if builder.state.apply_wft_versioning(
            req.versioning_behavior,
            req.deployment_version,
            req.worker_deployment_name,
        ) {
            // Only activities already pending at completion need a new
            // delivery. Commands below schedule directly on the new route
            // (service/history/workflow/workflow_task_state_machine.go:850-851,1382-1405 @ v1.32.0).
            builder.redispatch_pending_activities(req.now - pending.scheduled_at);
        }
        // The completed event can finish a named move using the deprecated
        // deployment. Only a remaining move must match the deployment options
        // (service/history/workflow/workflow_task_state_machine.go:826-838,1336-1352
        // and service/history/api/respondworkflowtaskcompleted/api.go:222,337-365 @ v1.32.0).
        apply_sticky(&mut builder.state);

        let limits = req.limits;
        let command_sizes = req.command_sizes;
        let mut annotations = req.command_annotations;
        builder.resurrection = UpdateSlots::at_completion(&builder.state);
        let mut eager = Vec::new();
        let mut closed = false;
        for (index, command) in req.commands.into_iter().enumerate() {
            // Only messages that no command names follow a close. One that names no
            // protocol refuses the call there too
            // (workflow_task_completed_handler.go:202-207,395-398 @ v1.32.0).
            if closed
                && !matches!(
                    command,
                    WorkflowCommand::ProtocolMessage { .. }
                        | WorkflowCommand::RefusedOnReceipt { .. }
                )
            {
                return Err(Reject::CommandsAfterClose { index });
            }
            // An invalid command REJECTS the completion; the runtime then
            // fails the WORKFLOW TASK with the carried cause and surfaces
            // InvalidArgument to the worker — mirroring v1.31.0's split
            // between the command handler (collects `wtFailedCause`) and the
            // API layer (`failWorkflowTask` + error return,
            // respondworkflowtaskcompleted/api.go:455-485,739-742).
            if let WorkflowCommand::ScheduleActivity {
                activity_id,
                request_eager_execution,
                use_workflow_build_id,
                ..
            } = command.semantic_command()
            {
                // Completed has already recorded the worker stamp. Deployment
                // versioning alone does not disable eager starts
                // (workflow_task_completed_handler.go:489-502 @ v1.31.0).
                let old_versioned = builder.state.effective_behavior()
                    == crate::state::VersioningBehavior::Unspecified
                    && builder
                        .state
                        .versioning_info
                        .as_ref()
                        .and_then(|info| info.most_recent_worker_version_stamp.as_ref())
                        .is_some_and(|stamp| stamp.use_versioning);
                let assigned = builder.state.assigned_build_id().is_some();
                if *request_eager_execution
                    && req.eager_activities.enabled
                    && (!(old_versioned || assigned) || *use_workflow_build_id)
                    && let Some(request_id) = req.eager_activities.request_ids.get(activity_id)
                {
                    eager.push((activity_id.clone(), *request_id));
                }
            }
            // Only the handler's recording event receives the annotations. Protocol
            // messages bypass this step and an immediate activity cancellation can
            // emit a second event
            // (service/history/api/respondworkflowtaskcompleted/workflow_task_completed_handler.go:290-388,689-761 @ v1.32.0 and
            // components/nexusoperations/workflow/commands.go:220-238,299-307 @ v1.32.0).
            builder.command_annotations = annotations.remove(&index).filter(|_| {
                matches!(
                    command.semantic_command(),
                    WorkflowCommand::ScheduleActivity { .. }
                        | WorkflowCommand::StartTimer { .. }
                        | WorkflowCommand::StartTimerWithTimeout { .. }
                        | WorkflowCommand::RequestCancelActivity { .. }
                        | WorkflowCommand::CancelTimer { .. }
                        | WorkflowCommand::RecordMarker { .. }
                        | WorkflowCommand::CompleteWorkflow { .. }
                        | WorkflowCommand::FailWorkflow { .. }
                        | WorkflowCommand::CancelWorkflow { .. }
                        | WorkflowCommand::ContinueAsNew { .. }
                        | WorkflowCommand::RequestCancelExternalWorkflowExecution { .. }
                        | WorkflowCommand::SignalExternalWorkflowExecution { .. }
                        | WorkflowCommand::StartChildWorkflow { .. }
                        | WorkflowCommand::UpsertSearchAttributesPatch(_)
                        | WorkflowCommand::UpsertMemoPatch(_)
                        | WorkflowCommand::ScheduleNexusOperation { .. }
                        | WorkflowCommand::CancelNexusOperation { .. }
                )
            });
            closed = apply_workflow_command(
                &mut builder,
                command,
                command_sizes.get(index),
                wft_completed_event_id,
                cron_continuation.as_ref(),
                retry_continuation.as_ref(),
                &limits,
            )?;
        }

        // A command with no recording event must never annotate an eager start.
        builder.command_annotations = None;
        for (activity_id, request_id) in eager {
            builder.start_completion_activity(
                &activity_id,
                request_id,
                &inline_identity,
                req.eager_activities.scope.as_ref(),
            )?;
        }

        // Flush buffered events after the completion's command events and
        // before any follow-up WFT is scheduled: v1.31.0 flushes at the next
        // `AddWorkflowTaskScheduledEvent` / transaction close, so buffered
        // events land after command events and before the follow-up
        // WorkflowTaskScheduled (`AddWorkflowTaskScheduledEventAsHeartbeat`
        // flushes first, workflow_task_state_machine.go @ v1.31.0). If a close
        // command finished the run, `close()` already dropped the buffer —
        // v1.31.0 discards buffered events once the workflow finished
        // (`FlushBufferToCurrentBatch`, event_store.go:139 @ v1.31.0).
        let flushed = builder.flush_buffered();

        // R.4 (spec speculative-wft Req 9): server-side RejectUnprocessed. On a
        // non-heartbeat completion that left the run open, every update the
        // worker was DELIVERED but neither accepted nor rejected is removed from
        // the admitted set — the runtime resolves each waiter with the
        // `unprocessedUpdateFailure` server outcome post-commit. Pruned BEFORE
        // the follow-up-task decisions below so a task that only carried
        // now-rejected updates schedules no zero-message successor; updates
        // admitted while this task ran (absent from the delivered set) survive
        // to drive the K7 follow-up. Heartbeat completions never re-sent the
        // already-sent updates, so they are exempt
        // (`rejectUnprocessedUpdates` guards, workflow_task_completed_handler.go
        // :224-238 @ v1.31.0).
        if !req.force_new_workflow_task && builder.state.is_open() {
            for update_id in &req.delivered_update_ids {
                builder.state.admitted_updates.remove(update_id);
            }
        }

        // Schedule a new WFT when the worker explicitly requests one
        // (heartbeat / local-activity keep-alive).
        if (req.force_new_workflow_task
            || builder
                .state
                .versioning_info
                .as_ref()
                .is_some_and(|info| info.version_transition.is_some()))
            && builder.state.is_open()
            && builder.state.pending_workflow_task.is_none()
        {
            builder.schedule_workflow_task();
        }

        // The worker saw history only through started_event_id. Flushed
        // external events therefore need another task. The numeric guard also
        // catches an input state with already-appended history beyond that
        // window; it no longer stands in for unbuffered activity/child/Nexus
        // resolutions (kernel-event-buffering Req 3.1.6).
        if builder.state.is_open()
            && builder.state.pending_workflow_task.is_none()
            && (flushed > 0 || pre_completion_last_event_id > started_event_id)
        {
            builder.schedule_workflow_task();
        }

        // K7 (spec speculative-wft): updates admitted while this task ran
        // still need a delivery vehicle — v1.31.0 creates a SPECULATIVE task
        // once the running task completes when admitted updates remain
        // unsent, or a NORMAL one when the worker did not ask for the next
        // task in its response; buffered-event/heartbeat triggers above
        // already produced a NORMAL task instead
        // (respondworkflowtaskcompleted/api.go:512-541 @ v1.31.0). An update
        // its event delivers is never sent as a message (`needToSend`,
        // `update/update.go:404-437 @ v1.31.0`), so it causes none.
        if builder.state.is_open()
            && builder.state.pending_workflow_task.is_none()
            && builder.state.has_admitted_update_to_send()
        {
            if req.inline_workflow_task.is_some() {
                builder.schedule_speculative_workflow_task();
            } else {
                builder.schedule_workflow_task();
            }
        }
        if heartbeat && let Some(next) = &mut builder.state.pending_workflow_task {
            next.original_scheduled_at = pending.original_scheduled_at;
        }
        builder.start_completion_workflow_task(
            req.inline_workflow_task.as_ref(),
            &inline_identity,
            inline_worker_version.as_ref(),
        )?;

        // M.1: a speculative task that reached the materialize path (rather than
        // the rejection-only drop at the top) committed into history — count a
        // commit (SpeculativeWorkflowTaskCommits @ v1.31.0). Keyed off the
        // ORIGINAL task type, which the completion's late materialization has
        // already converted to Normal in state.
        if pending.task_type == WorkflowTaskType::Speculative {
            builder
                .dispatch_ops
                .push(DispatchOp::RecordSpeculativeOutcome {
                    namespace_id: builder.state.namespace_id,
                    committed: true,
                });
        }

        builder.finish()
    }

    /// Record an activity start, either for a worker poll or as the first
    /// computation in a by-ID completion.
    ///
    /// The runtime commits worker starts outside the run's lane; by-ID completion
    /// joins this transition with its result before committing. The kernel computes the
    /// transition: the started event goes through the append rule — buffered
    /// while a workflow task is started, appended after a scheduled speculative
    /// task converts — and the transition check covers it as it covers every
    /// command. The caller has already checked the offer is current and the
    /// activity not yet started.
    pub fn apply_activity_started(
        &self,
        loaded: LoadedRun,
        req: ActivityStartRequest,
    ) -> Result<Transition, Reject> {
        let state = expect_open(loaded)?;
        let prior = PriorRun::of(&state);
        let mut builder = TransitionBuilder::new(state, req.now, req.principal.clone());
        builder.start_activity(req)?;

        let transition = builder.finish_without_buffered_limits();
        check_transition(&prior, &transition)?;
        Ok(transition)
    }

    fn apply_activity_completed_by_id(
        &self,
        loaded: LoadedRun,
        req: crate::command::ActivityCompletedByIdRequest,
    ) -> Result<Transition, Reject> {
        let state = expect_open(loaded)?;
        let activity = state
            .activities
            .get(&req.activity_id)
            .ok_or_else(|| Reject::UnknownActivity(req.activity_id.clone()))?;
        let fabricated = activity.started_event_id.is_none();
        let resolution = ActivityResolvedRequest {
            worker_version: None,
            activity_id: req.activity_id.clone(),
            resolution: ActivityResolution::Completed { result: req.result },
            worker_identity: req.worker_identity.clone(),
            request: req.request.clone(),
            now: req.now,
        };
        let mut transition = if fabricated {
            // A stale lane image may lose to a real worker start. OCC reruns this
            // choice on the new image, preserving that worker's start instead of
            // fabricating a second one (service/history/api/respondactivitytaskcompleted/api.go:90-128
            // @ v1.31.0). Neither intermediate state escapes the kernel.
            let mut start = self.apply_activity_started(
                LoadedRun::Existing(state),
                ActivityStartRequest {
                    request_id: None,
                    activity_id: req.activity_id,
                    identity: req
                        .worker_identity
                        .unwrap_or_else(|| WorkerIdentity(String::new())),
                    principal: req.request.principal.clone(),
                    deployment: None,
                    worker_version: None,
                    mode: ActivityStartMode::CompletedById,
                    now: req.now,
                },
            )?;
            let completion = self.apply_activity_resolved(
                LoadedRun::Existing(start.next_state.clone()),
                resolution,
            )?;
            reset::append_transition(&mut start, completion);
            start.next_state.transition_seq = start.expected_seq.next();
            start
        } else {
            self.apply_activity_resolved(LoadedRun::Existing(state), resolution)?
        };
        transition.request_dedupe_ops.push(RequestDedupeOp {
            request_id: req.request.request_id,
        });
        Ok(transition)
    }

    /// Remove a resolved activity from the pending set and wake the
    /// workflow so it can observe the result.
    fn apply_activity_resolved(
        &self,
        loaded: LoadedRun,
        req: ActivityResolvedRequest,
    ) -> Result<Transition, Reject> {
        let state = expect_open(loaded)?;
        let activity = state
            .activities
            .get(&req.activity_id)
            .cloned()
            .ok_or_else(|| Reject::UnknownActivity(req.activity_id.clone()))?;

        // Check the cancel bit on the transition's fenced base, before even
        // materializing a transient start. A stale runtime read cannot authorize
        // an unsolicited response (service/history/api/respondactivitytaskcanceled/api.go:81-88
        // @ v1.31.0).
        if matches!(req.resolution, ActivityResolution::Canceled { .. })
            && !activity.cancel_requested
        {
            return Err(Reject::ActivityCancelNotRequested);
        }

        let mut builder = TransitionBuilder::new(state, req.now, req.request.principal.clone());
        // Activities carrying a retry policy do not persist Started at poll time:
        // v1.31.0 keeps a transient start in mutable activity info and materializes
        // it only when a terminal activity event is authored
        // (`addStartedEventForTransientActivity`,
        // mutable_state_impl.go:4039-4079 @ v1.31.0). A retryable failure never
        // enters this terminal transition, so its transient start consumes no
        // history event. If a WFT is currently running, ordinary event buffering
        // still applies and `flush_buffered` wires the eventual real event ID.
        let started_event_id =
            if activity.started_event_id == Some(TRANSIENT_ACTIVITY_STARTED_EVENT_ID) {
                // Late materialization keeps the original event time, including
                // through a running WFT's buffer (mutable_state_impl.go,
                // addStartedEventForTransientActivity @ v1.31.0).
                builder.append_external_at(
                    activity.started_at.unwrap_or(req.now),
                    activity.start_event(
                        activity
                            .started_identity
                            .clone()
                            .unwrap_or_else(|| WorkerIdentity(String::new())),
                        builder
                            .state
                            .activity_start_receipts
                            .get(&activity.activity_id)
                            .map(|receipt| receipt.request_id),
                        req.worker_version
                            .or_else(|| activity.transient_stamp(&builder.state)),
                    ),
                )
            } else if let Some(started_event_id) = activity.started_event_id {
                started_event_id
            } else if matches!(req.resolution, ActivityResolution::TimedOut { .. }) {
                // Only a timeout ends an attempt no worker started, and its
                // event carries the empty started event ID
                // (service/history/timer_queue_active_task_executor.go:350-356
                // @ v1.31.0).
                0
            } else {
                // A worker's response reaches this transition only after the
                // check that its attempt started, made against this same state
                // (service/history/api/activity_util.go:58-67 @ v1.31.0). An
                // unstarted attempt here is a caller's fault, never an event
                // with an empty started event ID.
                return Err(Reject::ActivityResponseBeforeStart(
                    activity.activity_id.clone(),
                ));
            };
        match req.resolution {
            ActivityResolution::Completed { result } => {
                builder.append_external(HistoryEventKind::ActivityTaskCompleted {
                    activity_id: activity.activity_id.clone(),
                    scheduled_event_id: activity.schedule_event_id,
                    started_event_id,
                    identity: req.worker_identity.clone(),
                    result,
                });
            }
            ActivityResolution::Failed {
                failure,
                retry_state,
            } => {
                builder.append_external(HistoryEventKind::ActivityTaskFailed {
                    activity_id: activity.activity_id.clone(),
                    scheduled_event_id: activity.schedule_event_id,
                    started_event_id,
                    identity: req.worker_identity.clone(),
                    // Carried from the caller's retry evaluation — the kernel
                    // does not re-derive it (`AddActivityTaskFailedEvent(...,
                    // retryState)` @ v1.31.0; kernel raise K1).
                    retry_state,
                    failure,
                });
            }
            ActivityResolution::TimedOut {
                timeout_type,
                retry_state,
                failure,
            } => {
                builder.append_external(HistoryEventKind::ActivityTaskTimedOut {
                    activity_id: activity.activity_id.clone(),
                    scheduled_event_id: activity.schedule_event_id,
                    started_event_id,
                    timeout_type,
                    retry_state,
                    failure,
                });
            }
            ActivityResolution::Canceled { details } => {
                builder.append_external(HistoryEventKind::ActivityTaskCanceled {
                    activity_id: activity.activity_id.clone(),
                    scheduled_event_id: activity.schedule_event_id,
                    started_event_id,
                    identity: req.worker_identity.clone(),
                    details,
                });
            }
        }

        builder.state.activities.remove(&activity.activity_id);
        builder.activity_ops.push(ActivityOp::Delete {
            activity_id: activity.activity_id,
        });

        if builder.state.pending_workflow_task.is_none() {
            builder.schedule_workflow_task();
        }

        builder.finish()
    }

    /// Record whether a child workflow started or failed to start.
    /// Validates `initiated_event_id` to guard against stale callbacks
    /// from a previous reset cycle.
    fn apply_child_start_confirmed(
        &self,
        loaded: LoadedRun,
        req: ChildStartConfirmedRequest,
    ) -> Result<Transition, Reject> {
        let state = expect_open(loaded)?;
        let mut builder = TransitionBuilder::new(state, req.now, None);
        let child = pending_child(
            &builder.state,
            req.initiated_event_id,
            &req.child_workflow_id,
        )
        .cloned()
        .ok_or_else(|| {
            // Preserve the stale-confirmation diagnostic only when a single
            // remaining initiation can supply the expected ID.
            match unique_child(&builder.state, &req.child_workflow_id) {
                Ok(child) => Reject::StaleChildConfirmation {
                    child_workflow_id: req.child_workflow_id.clone(),
                    expected_initiated_event_id: child.initiated_event_id,
                },
                Err(_) => Reject::UnknownChild(req.child_workflow_id.clone()),
            }
        })?;

        if let Some(confirmed_run) = child.child_run_id {
            // A retried transfer may still owe first-task release, but only
            // an unanswered initiation can record a start or failure
            // (service/history/transfer_queue_active_task_executor.go:1374-1431 @ v1.32.0).
            return match req.result {
                ChildStartResult::Started { child_run_id, .. }
                | ChildStartResult::Reconnected { child_run_id, .. }
                    if child_run_id == confirmed_run =>
                {
                    Ok(builder.finish_noop())
                }
                _ => Err(Reject::ChildStartAlreadyConfirmed(child.child_workflow_id)),
            };
        }

        let reconnected = matches!(req.result, ChildStartResult::Reconnected { .. });
        let release = !matches!(
            req.result,
            ChildStartResult::Reconnected { release: false, .. }
        );
        match req.result {
            ChildStartResult::Started { child_run_id, .. }
            | ChildStartResult::Reconnected { child_run_id, .. } => {
                let started_event_id =
                    builder.append_external(HistoryEventKind::ChildWorkflowExecutionStarted {
                        child_workflow_id: child.child_workflow_id.clone(),
                        child_run_id,
                        workflow_type: child.workflow_type.clone(),
                        initiated_event_id: child.initiated_event_id,
                        namespace_id: Some(child.namespace_id),
                        namespace: child.namespace.clone(),
                        header: child.header.clone(),
                    });
                if let Some(current) = builder.state.children.get_mut(&child.initiated_event_id) {
                    current.child_run_id = Some(child_run_id);
                    current.started_event_id = Some(started_event_id);
                }
                // A different first run supersedes an unused reservation. Remove
                // it with Started so a later result cannot see conflicting proof.
                if let Some(outbound) = &mut builder.state.outbound
                    && reconnected
                {
                    outbound.child_seeds.remove(&child.initiated_event_id);
                }
                if let Some(outbound) = &mut builder.state.outbound
                    && release
                {
                    outbound.child_releases.insert(
                        child.initiated_event_id,
                        crate::ChildReleaseState {
                            namespace_id: child.namespace_id,
                            workflow_id: child.child_workflow_id.clone(),
                            initiating_event: child.initiated_event_id,
                            child_run_id,
                            parent_started_event_id: (started_event_id > 0)
                                .then_some(started_event_id),
                            parent_close_policy: child.parent_close_policy,
                        },
                    );
                }
            }
            ChildStartResult::Failed { cause } => {
                builder.append_external(HistoryEventKind::StartChildWorkflowExecutionFailed {
                    child_workflow_id: child.child_workflow_id.clone(),
                    initiated_event_id: child.initiated_event_id,
                    namespace_id: child.namespace_id,
                    namespace: child.namespace.clone(),
                    workflow_type: child.workflow_type.clone(),
                    cause,
                });
                builder.state.children.remove(&child.initiated_event_id);
            }
        }

        if builder.state.pending_workflow_task.is_none() {
            builder.schedule_workflow_task();
        }

        builder.finish()
    }

    /// Record the terminal outcome of a child workflow and remove it
    /// from the pending set.
    fn apply_child_resolved(
        &self,
        loaded: LoadedRun,
        req: ChildResolvedRequest,
        metadata: Option<crate::ChildOutcomeMetadata>,
    ) -> Result<Transition, Reject> {
        let state = expect_open(loaded)?;
        let mut builder = TransitionBuilder::new(state, req.now, None);
        let mut child = match &metadata {
            Some(proof) => pending_child(
                &builder.state,
                proof.identity.parent_initiated_event,
                &req.child_workflow_id,
            )
            .ok_or(Reject::StaleChildResult)?,
            None => unique_child(&builder.state, &req.child_workflow_id)?,
        }
        .clone();

        if let Some(metadata) = &metadata {
            let identity = metadata.identity;
            let prepared = builder
                .state
                .outbound
                .as_ref()
                .and_then(|outbound| outbound.child_seeds.get(&child.initiated_event_id));
            if child
                .child_run_id
                .is_some_and(|run| run != identity.child_first_run)
                || prepared.is_some_and(|seed| seed.child_run_id != identity.child_first_run)
                || req.resolved_run_id != Some(identity.child_final_run)
            {
                return Err(Reject::StaleChildResult);
            }
            // Completion can outrun start confirmation, including after parent
            // reset. Record Started first using the original first run, then the
            // actual terminal run (service/history/api/recordchildworkflowcompleted/api.go:113-152,175-202 @ v1.32.0).
            if child.child_run_id.is_none() {
                child.started_event_id = Some(builder.append_external(
                    HistoryEventKind::ChildWorkflowExecutionStarted {
                        child_workflow_id: child.child_workflow_id.clone(),
                        child_run_id: identity.child_first_run,
                        workflow_type: child.workflow_type.clone(),
                        initiated_event_id: child.initiated_event_id,
                        namespace_id: Some(child.namespace_id),
                        namespace: child.namespace.clone(),
                        header: child.header.clone(),
                    },
                ));
                child.child_run_id = Some(identity.child_first_run);
            }
        }

        // The run that actually resolved — the final run of a continue-as-new
        // chain when the child continued before closing, else the started run.
        let resolved_run_id = req.resolved_run_id.or(child.child_run_id);

        match req.resolution {
            ChildResolution::Completed { result } => {
                builder.append_external(HistoryEventKind::ChildWorkflowExecutionCompleted {
                    child_workflow_id: child.child_workflow_id.clone(),
                    namespace_id: child.namespace_id,
                    namespace: child.namespace.clone(),
                    child_run_id: resolved_run_id,
                    workflow_type: child.workflow_type.clone(),
                    result,
                    initiated_event_id: child.initiated_event_id,
                    started_event_id: child.started_event_id.unwrap_or(0),
                });
            }
            ChildResolution::Failed { failure } => {
                builder.append_external(HistoryEventKind::ChildWorkflowExecutionFailed {
                    child_workflow_id: child.child_workflow_id.clone(),
                    namespace_id: child.namespace_id,
                    namespace: child.namespace.clone(),
                    child_run_id: resolved_run_id,
                    workflow_type: child.workflow_type.clone(),
                    retry_state: metadata
                        .as_ref()
                        .and_then(|meta| meta.retry_state.clone())
                        .unwrap_or(RetryState::RetryPolicyNotSet),
                    failure,
                    initiated_event_id: child.initiated_event_id,
                    started_event_id: child.started_event_id.unwrap_or(0),
                });
            }
            ChildResolution::Canceled => {
                builder.append_external(HistoryEventKind::ChildWorkflowExecutionCanceled {
                    child_workflow_id: child.child_workflow_id.clone(),
                    namespace_id: child.namespace_id,
                    namespace: child.namespace.clone(),
                    child_run_id: resolved_run_id,
                    workflow_type: child.workflow_type.clone(),
                    details: metadata
                        .as_ref()
                        .and_then(|meta| meta.cancellation_details.clone()),
                    initiated_event_id: child.initiated_event_id,
                    started_event_id: child.started_event_id.unwrap_or(0),
                });
            }
            ChildResolution::Terminated => {
                if metadata.is_some() {
                    builder.append_external(HistoryEventKind::ChildWorkflowExecutionTerminatedV2 {
                        child_workflow_id: child.child_workflow_id.clone(),
                        namespace_id: child.namespace_id,
                        namespace: child.namespace.clone(),
                        child_run_id: resolved_run_id,
                        workflow_type: child.workflow_type.clone(),
                        initiated_event_id: child.initiated_event_id,
                        started_event_id: child.started_event_id.unwrap_or(0),
                    });
                } else {
                    builder.append_external(HistoryEventKind::ChildWorkflowExecutionTerminated {
                        child_workflow_id: child.child_workflow_id.clone(),
                        namespace_id: child.namespace_id,
                        namespace: child.namespace.clone(),
                        workflow_type: child.workflow_type.clone(),
                        initiated_event_id: child.initiated_event_id,
                        started_event_id: child.started_event_id.unwrap_or(0),
                    });
                }
            }
            ChildResolution::TimedOut => {
                if metadata.is_some() {
                    builder.append_external(HistoryEventKind::ChildWorkflowExecutionTimedOutV2 {
                        child_workflow_id: child.child_workflow_id.clone(),
                        namespace_id: child.namespace_id,
                        namespace: child.namespace.clone(),
                        child_run_id: resolved_run_id,
                        workflow_type: child.workflow_type.clone(),
                        retry_state: metadata
                            .as_ref()
                            .and_then(|meta| meta.retry_state.clone())
                            .unwrap_or(RetryState::Timeout),
                        initiated_event_id: child.initiated_event_id,
                        started_event_id: child.started_event_id.unwrap_or(0),
                    });
                } else {
                    builder.append_external(HistoryEventKind::ChildWorkflowExecutionTimedOut {
                        child_workflow_id: child.child_workflow_id.clone(),
                        namespace_id: child.namespace_id,
                        namespace: child.namespace.clone(),
                        workflow_type: child.workflow_type.clone(),
                        retry_state: RetryState::Timeout,
                        initiated_event_id: child.initiated_event_id,
                        started_event_id: child.started_event_id.unwrap_or(0),
                    });
                }
            }
        }

        builder.state.children.remove(&child.initiated_event_id);
        if let Some(outbound) = &mut builder.state.outbound {
            outbound.child_releases.remove(&child.initiated_event_id);
        }

        if builder.state.pending_workflow_task.is_none() {
            builder.schedule_workflow_task();
        }

        builder.finish()
    }

    /// Record the outcome of a cross-workflow signal request.
    fn apply_external_signal_resolved(
        &self,
        loaded: LoadedRun,
        req: ExternalSignalResolvedRequest,
        metadata: Option<crate::ExternalResolutionMetadata>,
    ) -> Result<Transition, Reject> {
        let state = expect_open(loaded)?;
        let mut builder = TransitionBuilder::new(state, req.now, None);
        let pending = builder
            .state
            .pending_external_signals
            .get(&req.initiated_event_id)
            .cloned()
            .ok_or(Reject::UnknownExternalSignal(req.initiated_event_id))?;

        // The command's namespace name when it gave one; otherwise the name the
        // runtime looked up for the target namespace id, as v1.31.0 records the
        // name of the namespace it looks up from the initiated event's id
        // (`processSignalExecution`, transfer_queue_active_task_executor.go:610-700
        // @ v1.31.0).
        let namespace = pending.target_namespace.clone().or(req.target_namespace);
        match req.result {
            ExternalSignalResult::Signaled => {
                builder.append_external(if let Some(metadata) = metadata {
                    HistoryEventKind::ExternalWorkflowExecutionSignaledV2 {
                        initiated_event_id: pending.initiated_event_id,
                        namespace_id: pending.target_namespace_id,
                        namespace,
                        target_workflow_id: pending.target_workflow_id,
                        target_run_id: pending.target_run_id,
                        metadata,
                    }
                } else {
                    HistoryEventKind::ExternalWorkflowExecutionSignaled {
                        initiated_event_id: pending.initiated_event_id,
                        namespace_id: pending.target_namespace_id,
                        namespace,
                        target_workflow_id: pending.target_workflow_id,
                        target_run_id: pending.target_run_id,
                    }
                });
            }
            ExternalSignalResult::Failed { cause } => {
                builder.append_external(if let Some(metadata) = metadata {
                    HistoryEventKind::SignalExternalWorkflowExecutionFailedV2 {
                        initiated_event_id: pending.initiated_event_id,
                        namespace_id: pending.target_namespace_id,
                        namespace,
                        target_workflow_id: pending.target_workflow_id,
                        target_run_id: pending.target_run_id,
                        cause,
                        metadata,
                    }
                } else {
                    HistoryEventKind::SignalExternalWorkflowExecutionFailed {
                        initiated_event_id: pending.initiated_event_id,
                        namespace_id: pending.target_namespace_id,
                        namespace,
                        target_workflow_id: pending.target_workflow_id,
                        target_run_id: pending.target_run_id,
                        cause,
                    }
                });
            }
        }

        builder
            .state
            .pending_external_signals
            .remove(&req.initiated_event_id);

        if builder.state.pending_workflow_task.is_none() {
            builder.schedule_workflow_task();
        }

        builder.finish()
    }

    /// Record the outcome of a cross-workflow cancel request.
    fn apply_external_cancel_resolved(
        &self,
        loaded: LoadedRun,
        req: ExternalCancelResolvedRequest,
        metadata: Option<crate::ExternalResolutionMetadata>,
    ) -> Result<Transition, Reject> {
        let state = expect_open(loaded)?;
        let mut builder = TransitionBuilder::new(state, req.now, None);
        let pending = builder
            .state
            .pending_external_cancels
            .get(&req.initiated_event_id)
            .cloned()
            .ok_or(Reject::UnknownExternalCancel(req.initiated_event_id))?;

        // As for a signal (`processCancelExecution`,
        // transfer_queue_active_task_executor.go:484-560 @ v1.31.0).
        let namespace = pending.target_namespace.clone().or(req.target_namespace);
        match req.result {
            ExternalCancelResult::CancelRequested => {
                builder.append_external(
                    HistoryEventKind::ExternalWorkflowExecutionCancelRequested {
                        initiated_event_id: pending.initiated_event_id,
                        namespace_id: pending.target_namespace_id,
                        namespace,
                        target_workflow_id: pending.target_workflow_id,
                        target_run_id: pending.target_run_id,
                    },
                );
            }
            ExternalCancelResult::Failed { cause } => {
                builder.append_external(if let Some(metadata) = metadata {
                    HistoryEventKind::RequestCancelExternalWorkflowExecutionFailedV2 {
                        initiated_event_id: pending.initiated_event_id,
                        namespace_id: pending.target_namespace_id,
                        namespace,
                        target_workflow_id: pending.target_workflow_id,
                        target_run_id: pending.target_run_id,
                        cause,
                        metadata,
                    }
                } else {
                    HistoryEventKind::RequestCancelExternalWorkflowExecutionFailed {
                        initiated_event_id: pending.initiated_event_id,
                        namespace_id: pending.target_namespace_id,
                        namespace,
                        target_workflow_id: pending.target_workflow_id,
                        target_run_id: pending.target_run_id,
                        cause,
                    }
                });
            }
        }

        builder
            .state
            .pending_external_cancels
            .remove(&req.initiated_event_id);

        if builder.state.pending_workflow_task.is_none() {
            builder.schedule_workflow_task();
        }

        builder.finish()
    }

    fn apply_nexus_delivery_stopped(
        &self,
        loaded: LoadedRun,
        operation_id: String,
        incarnation: crate::OperationIncarnation,
        now: OffsetDateTime,
    ) -> Result<Transition, Reject> {
        let state = expect_open(loaded)?;
        let mut builder = TransitionBuilder::new(state, now, None);
        let op = builder
            .state
            .pending_nexus_operations
            .get_mut(&operation_id)
            .ok_or_else(|| Reject::UnknownNexusOperation(operation_id.clone()))?;
        if incarnation.key.source_run != builder.state.run_key
            || incarnation.key.initiating_event != op.scheduled_event_id
        {
            return Err(Reject::StaleNexusResolution {
                operation_id,
                expected_scheduled_event_id: op.scheduled_event_id,
            });
        }
        // A start reply can race acceptance and the first cancellation.
        // Both may have attempt zero, so fence the phase and request too.
        let (kind, request, attempt) = if op.started {
            let cancel = op
                .cancellation
                .as_ref()
                .filter(|c| c.state == NexusOperationCancellationState::Scheduled)
                .ok_or_else(|| Reject::NexusCancellationNotScheduled(operation_id.clone()))?;
            (
                crate::OperationKind::NexusCancel,
                cancel.requested_event_id,
                cancel.attempt,
            )
        } else {
            (crate::OperationKind::NexusStart, 0, op.attempt)
        };
        if op.delivery_stopped
            || op.next_attempt_at.is_some()
            || incarnation.key.kind != kind
            || incarnation.requested_event != request
            || incarnation.attempt != attempt
        {
            return Err(Reject::StaleNexusAttempt {
                operation_id,
                expected_attempt: attempt,
            });
        }
        // DLQ disposition belongs to the delivery. No start attempt
        // completed and no workflow event is due
        // (service/history/queues/executable.go:367-384,402-421 @ v1.32.0).
        op.delivery_stopped = true;
        builder.finish()
    }

    /// Record a Nexus operation lifecycle event (started, completed,
    /// failed, canceled, timed out). Only terminal resolutions remove
    /// the operation from the pending set and wake the workflow.
    fn apply_nexus_operation_resolved(
        &self,
        loaded: LoadedRun,
        req: NexusOperationResolvedRequest,
    ) -> Result<Transition, Reject> {
        let state = expect_open(loaded)?;
        let pending = state
            .pending_nexus_operations
            .get(&req.operation_id)
            .cloned()
            .ok_or_else(|| Reject::UnknownNexusOperation(req.operation_id.clone()))?;

        if pending.scheduled_event_id != req.scheduled_event_id {
            return Err(Reject::StaleNexusResolution {
                operation_id: req.operation_id,
                expected_scheduled_event_id: pending.scheduled_event_id,
            });
        }

        // A stopped delivery may still race a callback or timer. Neither
        // uses the invocation generation (components/nexusoperations/tasks.go:50-63,98-103
        // and components/nexusoperations/completion.go:199-223 @ v1.32.0).
        let invalid_delivery = match req.expected_attempt {
            Some(attempt) => {
                pending.delivery_stopped
                    || attempt != pending.attempt
                    || pending.next_attempt_at.is_some()
                    || pending.started
            }
            None => {
                pending.delivery_stopped
                    && !matches!(
                        req.resolution,
                        NexusResolution::CompletionReceived { .. }
                            | NexusResolution::TimedOut { .. }
                    )
            }
        };
        if invalid_delivery {
            return Err(Reject::StaleNexusAttempt {
                operation_id: req.operation_id,
                expected_attempt: pending.attempt,
            });
        }

        let mut builder = TransitionBuilder::new(state, req.now, None);
        match req.resolution {
            NexusResolution::Started {
                operation_token,
                links,
            } => {
                if pending.started {
                    return Err(Reject::NexusOperationAlreadyStarted(
                        pending.operation_id.clone(),
                    ));
                }
                builder.append_external(HistoryEventKind::NexusOperationStarted {
                    operation_id: pending.operation_id.clone(),
                    scheduled_event_id: pending.scheduled_event_id,
                    operation_token: operation_token.clone(),
                    links,
                });
                let accepted_at = builder.now;
                let cancellation_to_dispatch = builder
                    .state
                    .pending_nexus_operations
                    .get_mut(&pending.operation_id)
                    .and_then(|current| accept_nexus_start(current, &operation_token, accepted_at));
                if let Some(requested_event_id) = cancellation_to_dispatch {
                    builder.dispatch_ops.push(DispatchOp::CancelNexusOperation {
                        scheduled_event_id: pending.scheduled_event_id,
                        requested_event_id,
                        originator_run_key: builder.state.run_key,
                        operation_id: pending.operation_id.clone(),
                        endpoint: pending.endpoint.clone(),
                        service: pending.service.clone(),
                    });
                }
                // NexusOperationStarted is a workflow-task trigger
                // (`StartedEventDefinition.IsWorkflowTaskTrigger() -> true`,
                // components/nexusoperations/events.go @ v1.31.0): the async-started
                // transition must deliver a task so the worker observes the started
                // event, exactly like the terminal resolutions below.
                if builder.state.pending_workflow_task.is_none() {
                    builder.schedule_workflow_task_on_close();
                }
            }
            NexusResolution::Completed { result, links } => {
                builder.append_external(HistoryEventKind::NexusOperationCompleted {
                    operation_id: pending.operation_id.clone(),
                    scheduled_event_id: pending.scheduled_event_id,
                    result,
                    links,
                });
                builder
                    .state
                    .pending_nexus_operations
                    .remove(&pending.operation_id);
                if builder.state.pending_workflow_task.is_none() {
                    builder.schedule_workflow_task_on_close();
                }
            }
            NexusResolution::Failed { failure } => {
                builder.append_external(HistoryEventKind::NexusOperationFailed {
                    operation_id: pending.operation_id.clone(),
                    scheduled_event_id: pending.scheduled_event_id,
                    failure,
                });
                builder
                    .state
                    .pending_nexus_operations
                    .remove(&pending.operation_id);
                if builder.state.pending_workflow_task.is_none() {
                    builder.schedule_workflow_task_on_close();
                }
            }
            NexusResolution::AttemptFailed {
                failure,
                completed_at,
                next_attempt_at,
            } => {
                // Retryable attempt failure: the operation stays pending and backs
                // off (v1.31.0 `SCHEDULED -> BACKING_OFF`, `statemachine.go:268-289`).
                // Record the handler failure + next-attempt time and bump the attempt
                // count, but emit NO history event and schedule NO workflow task — this
                // is internal backoff state the retry scanner reads, not a caller-visible
                // outcome (Invariant 1). `last_attempt_failure` is the handler's own
                // failure for Describe, NOT the terminal NexusOperationFailureInfo wrap.
                if let Some(current) = builder
                    .state
                    .pending_nexus_operations
                    .get_mut(&pending.operation_id)
                {
                    current.attempt = current.attempt.saturating_add(1);
                    // Jitter means the retry time cannot recover this observation
                    // (components/nexusoperations/statemachine.go:276-287 @ v1.32.0).
                    current.last_attempt_complete_time = Some(completed_at);
                    current.last_attempt_failure = Some(failure);
                    current.next_attempt_at = Some(next_attempt_at);
                }
            }
            NexusResolution::Canceled | NexusResolution::CanceledWithFailure { .. } => {
                let event = if let NexusResolution::CanceledWithFailure { failure } = req.resolution
                {
                    HistoryEventKind::NexusOperationCanceledWithFailure {
                        operation_id: pending.operation_id.clone(),
                        scheduled_event_id: pending.scheduled_event_id,
                        failure,
                    }
                } else {
                    HistoryEventKind::NexusOperationCanceled {
                        operation_id: pending.operation_id.clone(),
                        scheduled_event_id: pending.scheduled_event_id,
                        // Without a recorded failure the edge needs the identity
                        // to wrap the canceled cause as a Nexus operation failure
                        // (components/nexusoperations/completion.go:90-114 and
                        // components/nexusoperations/executors.go:944-960 @ v1.32.0).
                        endpoint: pending.endpoint.clone(),
                        service: pending.service.clone(),
                        operation: pending.operation.clone(),
                        operation_token: pending.operation_token.clone(),
                    }
                };
                builder.append_external(event);
                builder
                    .state
                    .pending_nexus_operations
                    .remove(&pending.operation_id);
                if builder.state.pending_workflow_task.is_none() {
                    builder.schedule_workflow_task_on_close();
                }
            }
            NexusResolution::CompletionReceived {
                operation_token,
                start_links,
                start_time,
                outcome,
                ..
            } => {
                // A backing workflow can close before its StartOperation response is
                // committed. Temporal records the missing Started event and the terminal
                // event under one write access so an SDK never observes a terminal Nexus
                // operation without first learning its token
                // (components/nexusoperations/completion.go:138-163,211-223 @ v1.32.0).
                if !pending.started {
                    builder.append_external_at(
                        start_time.unwrap_or(builder.now),
                        HistoryEventKind::NexusOperationStarted {
                            operation_id: pending.operation_id.clone(),
                            scheduled_event_id: pending.scheduled_event_id,
                            operation_token: operation_token.clone(),
                            links: start_links,
                        },
                    );
                }

                match outcome {
                    NexusCompletionOutcome::Succeeded { result } => {
                        builder.append_external(HistoryEventKind::NexusOperationCompleted {
                            operation_id: pending.operation_id.clone(),
                            scheduled_event_id: pending.scheduled_event_id,
                            result,
                            // Callback links belong only to a missing start.
                            links: Vec::new(),
                        });
                    }
                    NexusCompletionOutcome::Failed { failure } => {
                        builder.append_external(HistoryEventKind::NexusOperationFailed {
                            operation_id: pending.operation_id.clone(),
                            scheduled_event_id: pending.scheduled_event_id,
                            failure,
                        });
                    }
                    NexusCompletionOutcome::Canceled { failure } => {
                        builder.append_external(
                            HistoryEventKind::NexusOperationCanceledWithFailure {
                                operation_id: pending.operation_id.clone(),
                                scheduled_event_id: pending.scheduled_event_id,
                                failure,
                            },
                        );
                    }
                }

                builder
                    .state
                    .pending_nexus_operations
                    .remove(&pending.operation_id);
                if builder.state.pending_workflow_task.is_none() {
                    builder.schedule_workflow_task_on_close();
                }
            }
            NexusResolution::TimedOut { timeout_type } => {
                builder.append_external(HistoryEventKind::NexusOperationTimedOut {
                    operation_id: pending.operation_id.clone(),
                    scheduled_event_id: pending.scheduled_event_id,
                    endpoint: pending.endpoint.clone(),
                    service: pending.service.clone(),
                    operation: pending.operation.clone(),
                    // The handler's own token, empty before a start is accepted
                    // (components/nexusoperations/executors.go:944-960 @ v1.32.0).
                    operation_token: pending.operation_token.clone(),
                    timeout_type,
                });
                builder
                    .state
                    .pending_nexus_operations
                    .remove(&pending.operation_id);
                if builder.state.pending_workflow_task.is_none() {
                    builder.schedule_workflow_task_on_close();
                }
            }
        }

        builder.finish()
    }

    /// Retry the original schedule without another history event. The event id
    /// fences a replacement operation and consuming the deadline prevents two
    /// scanner ticks from dispatching the same retry
    /// (components/nexusoperations/statemachine.go:259-266 @ v1.32.0).
    fn apply_nexus_operation_retry(
        &self,
        loaded: LoadedRun,
        req: NexusOperationRetryRequest,
    ) -> Result<Transition, Reject> {
        let state = expect_open(loaded)?;
        let pending = state
            .pending_nexus_operations
            .get(&req.operation_id)
            .cloned()
            .ok_or_else(|| Reject::UnknownNexusOperation(req.operation_id.clone()))?;
        if pending.scheduled_event_id != req.scheduled_event_id {
            return Err(Reject::StaleNexusResolution {
                operation_id: req.operation_id,
                expected_scheduled_event_id: pending.scheduled_event_id,
            });
        }
        if pending.next_attempt_at.is_none() {
            return Err(Reject::NexusOperationNotBackingOff(req.operation_id));
        }

        let run_key = state.run_key;
        let mut builder = TransitionBuilder::new(state, req.now, None);
        // Describe still reports the last completed attempt while this one
        // is in flight. Only the next result changes its count, time and failure
        // (components/nexusoperations/statemachine.go:91-95,259-288,364-368 @ v1.32.0).
        if let Some(current) = builder
            .state
            .pending_nexus_operations
            .get_mut(&pending.operation_id)
        {
            current.next_attempt_at = None;
        }
        builder
            .dispatch_ops
            .push(DispatchOp::ScheduleNexusOperation {
                operation_id: pending.operation_id.clone(),
                endpoint: pending.endpoint.clone(),
                service: pending.service.clone(),
                operation: pending.operation.clone(),
                input: pending.input.clone(),
                schedule_to_close_timeout: pending.schedule_to_close_timeout,
                schedule_to_start_timeout: pending.schedule_to_start_timeout,
                start_to_close_timeout: pending.start_to_close_timeout,
                originator_run_key: run_key,
                scheduled_event_id: pending.scheduled_event_id,
                scheduled_at: pending.scheduled_at,
            });
        builder.finish()
    }

    /// Advance the durable cancellation child after one runtime-owned delivery
    /// attempt. Retryable failures mutate only cancellation state; successful and
    /// non-retryable outcomes additionally emit the v1.31.0 history event that
    /// wakes workflow code. The operation itself remains pending in every case.
    fn apply_nexus_cancellation_attempted(
        &self,
        loaded: LoadedRun,
        req: NexusCancellationAttemptedRequest,
    ) -> Result<Transition, Reject> {
        let state = expect_open(loaded)?;
        let pending = state
            .pending_nexus_operations
            .get(&req.operation_id)
            .cloned()
            .ok_or_else(|| Reject::UnknownNexusOperation(req.operation_id.clone()))?;
        if pending.scheduled_event_id != req.scheduled_event_id {
            return Err(Reject::StaleNexusResolution {
                operation_id: req.operation_id,
                expected_scheduled_event_id: pending.scheduled_event_id,
            });
        }
        let cancellation = pending
            .cancellation
            .as_ref()
            .ok_or_else(|| Reject::UnknownNexusCancellation(req.operation_id.clone()))?;
        if cancellation.requested_event_id != req.requested_event_id {
            return Err(Reject::StaleNexusCancellation {
                operation_id: req.operation_id,
                expected_requested_event_id: cancellation.requested_event_id,
            });
        }
        if pending.delivery_stopped
            || cancellation.state != NexusOperationCancellationState::Scheduled
        {
            return Err(Reject::NexusCancellationNotScheduled(req.operation_id));
        }
        if cancellation.attempt != req.expected_attempt {
            return Err(Reject::StaleNexusAttempt {
                operation_id: req.operation_id,
                expected_attempt: cancellation.attempt,
            });
        }

        let mut builder = TransitionBuilder::new(state, req.now, None);
        let mut history_kind = None;
        if let Some(current) = builder
            .state
            .pending_nexus_operations
            .get_mut(&pending.operation_id)
            .and_then(|operation| operation.cancellation.as_mut())
        {
            current.attempt = current.attempt.saturating_add(1);
            current.last_attempt_complete_time = Some(match &req.outcome {
                NexusCancellationAttemptOutcome::RetryableFailure { completed_at, .. } => {
                    *completed_at
                }
                _ => builder.now,
            });
            current.last_attempt_failure = None;
            current.next_attempt_at = None;
            match req.outcome {
                NexusCancellationAttemptOutcome::Succeeded => {
                    current.state = NexusOperationCancellationState::Succeeded;
                    history_kind = Some(HistoryEventKind::NexusOperationCancelRequestCompleted {
                        requested_event_id: current.requested_event_id,
                        scheduled_event_id: pending.scheduled_event_id,
                    });
                }
                NexusCancellationAttemptOutcome::RetryableFailure {
                    failure,
                    next_attempt_at,
                    ..
                } => {
                    current.state = NexusOperationCancellationState::BackingOff;
                    current.last_attempt_failure = Some(failure);
                    current.next_attempt_at = Some(next_attempt_at);
                }
                NexusCancellationAttemptOutcome::NonRetryableFailure { failure } => {
                    current.state = NexusOperationCancellationState::Failed;
                    current.last_attempt_failure = Some(failure.clone());
                    history_kind = Some(HistoryEventKind::NexusOperationCancelRequestFailed {
                        requested_event_id: current.requested_event_id,
                        scheduled_event_id: pending.scheduled_event_id,
                        failure,
                    });
                }
            }
        }

        if let Some(kind) = history_kind {
            builder.append_external(kind);
            if builder.state.pending_workflow_task.is_none() {
                builder.schedule_workflow_task_on_close();
            }
        }
        builder.finish()
    }

    /// Re-dispatch a cancellation whose retry deadline was selected by the runtime.
    /// The scheduled/requested IDs fence concurrent scanner ticks and late outcomes;
    /// no history event is emitted because v1.31.0's reschedule is internal HSM state.
    fn apply_nexus_cancellation_retry(
        &self,
        loaded: LoadedRun,
        req: NexusCancellationRetryRequest,
    ) -> Result<Transition, Reject> {
        let state = expect_open(loaded)?;
        let pending = state
            .pending_nexus_operations
            .get(&req.operation_id)
            .cloned()
            .ok_or_else(|| Reject::UnknownNexusOperation(req.operation_id.clone()))?;
        if pending.scheduled_event_id != req.scheduled_event_id {
            return Err(Reject::StaleNexusResolution {
                operation_id: req.operation_id,
                expected_scheduled_event_id: pending.scheduled_event_id,
            });
        }
        let cancellation = pending
            .cancellation
            .as_ref()
            .ok_or_else(|| Reject::UnknownNexusCancellation(req.operation_id.clone()))?;
        if cancellation.requested_event_id != req.requested_event_id {
            return Err(Reject::StaleNexusCancellation {
                operation_id: req.operation_id,
                expected_requested_event_id: cancellation.requested_event_id,
            });
        }
        if cancellation.state != NexusOperationCancellationState::BackingOff {
            return Err(Reject::NexusCancellationNotBackingOff(req.operation_id));
        }

        let mut builder = TransitionBuilder::new(state, req.now, None);
        if let Some(current) = builder
            .state
            .pending_nexus_operations
            .get_mut(&pending.operation_id)
            .and_then(|operation| operation.cancellation.as_mut())
        {
            current.state = NexusOperationCancellationState::Scheduled;
            current.next_attempt_at = None;
        }
        builder.dispatch_ops.push(DispatchOp::CancelNexusOperation {
            scheduled_event_id: pending.scheduled_event_id,
            requested_event_id: cancellation.requested_event_id,
            originator_run_key: builder.state.run_key,
            operation_id: pending.operation_id,
            endpoint: pending.endpoint,
            service: pending.service,
        });
        builder.finish()
    }

    /// Record a WFT failure and prepare its retry. A paused run keeps only
    /// the retry attempt; unpause schedules the replacement task.
    fn apply_workflow_task_failure(
        &self,
        loaded: LoadedRun,
        req: WorkflowTaskFailedRequest,
        reset: Option<&ResetFork>,
        server_failure: bool,
    ) -> Result<Transition, Reject> {
        let state = expect_open(loaded)?;
        let pending = state
            .pending_workflow_task
            .clone()
            .ok_or(Reject::NoPendingWorkflowTask)?;
        let is_reset = req.failure_cause == WorkflowTaskFailedCause::ResetWorkflow;
        // A reset boundary can fail a fork-point WFT that is scheduled-not-started
        // (the copied prefix ends at its `WorkflowTaskScheduled`): v1.31.0
        // synthesizes its `WorkflowTaskStarted` first (`AddWorkflowTaskStartedEvent`,
        // workflow_resetter.go:532 @ v1.31.0). Every other caller requires an
        // already-started task.
        let reset_synthesize_started = is_reset && pending.started_event_id.is_none();
        let started_event_id = match pending.started_event_id {
            Some(id) => id,
            None if reset_synthesize_started => 0,
            None => {
                return Err(Reject::WorkflowTaskNotStarted {
                    logical_seq: pending.logical_seq.0,
                });
            }
        };

        if pending.logical_seq != req.logical_seq {
            return Err(Reject::WorkflowTaskSeqMismatch {
                expected: pending.logical_seq.0,
                got: req.logical_seq.0,
            });
        }
        if !reset_synthesize_started && started_event_id != req.started_event_id {
            return Err(Reject::WorkflowTaskTokenMismatch);
        }

        let reported_cause = req.failure_cause.clone();
        let mut builder = TransitionBuilder::new(state, req.now, req.request.principal.clone());
        if server_failure {
            // Every hold belongs to a sent update. Abort precedes the transient
            // drop decision, so even a task left to time out must lose its holds
            // (service/history/api/respondworkflowtaskcompleted/api.go:486-515,
            // service/history/workflow/update/update.go:258-271 @ v1.32.0).
            // The original durable admissions remain available for redelivery.
            let had_holds = !builder.state.held_update_callbacks.is_empty();
            builder.state.held_update_callbacks.clear();
            if pending.attempt > 1 && reported_cause != WorkflowTaskFailedCause::UnhandledCommand {
                return if had_holds {
                    builder.finish()
                } else {
                    Ok(builder.finish_noop())
                };
            }
        }
        // v1.31.0's sticky rule in `failWorkflowTask`: a failure while the
        // run's REAL sticky queue is set (raise S1 — the poll-side hint's
        // empty queue name does not qualify) clears the affinity and retries
        // a fresh attempt-1 task on the normal queue WITHOUT counting:
        // neither the attempt nor the attempts-since-last-success accumulator
        // advances ("clear sticky task queue first and try again before
        // creating transient workflow task",
        // workflow_task_state_machine.go:1010-1027 @ v1.31.0; sticky raise
        // S4). Captured before any mutation below.
        let sticky_was_set = builder
            .state
            .sticky
            .as_ref()
            .is_some_and(|sticky| !sticky.sticky_queue.0.is_empty());
        let (scheduled_event_id, started_event_id) = if pending.task_type
            == WorkflowTaskType::Speculative
        {
            // Failed needs real event IDs, so Temporal materializes Scheduled
            // and Started first. Once the attempt increments, the retry is
            // an ordinary transient task.
            // service/history/workflow/workflow_task_state_machine.go:903-943,1048-1078 @ v1.32.0.
            // Only a speculative failure writes its stamp into the start event.
            // Reset replay assigns a retained versioned build and indexes it in
            // BuildIds, so refuse NUL after matching the task and filtering the
            // stamp. An opted-out build stays in encoded history only.
            // service/history/api/respondworkflowtaskfailed/api.go:58-121 and
            // service/history/workflow/workflow_task_state_machine.go:224-241,903-928 @ v1.32.0.
            let worker_version = builder
                .state
                .response_start_stamp(req.worker_version.as_ref());
            if worker_version
                .as_ref()
                .is_some_and(|stamp| stamp.use_versioning && stamp.build_id.contains('\0'))
            {
                return Err(Reject::RefusedOnReceipt(
                    "BuildId must not contain the NUL character (U+0000).".into(),
                ));
            }
            let scheduled = builder.emit_at(
                pending.scheduled_at,
                HistoryEventKind::WorkflowTaskScheduled {
                    logical_seq: pending.logical_seq,
                    task_queue: builder.state.task_queue.clone(),
                    workflow_task_timeout: builder.state.workflow_task_timeout,
                    attempt: pending.attempt,
                },
            );
            let started = builder.emit_at(
                pending.started_at.unwrap_or(req.now),
                HistoryEventKind::WorkflowTaskStarted {
                    worker_version,
                    build_id_redirect_counter: builder.state.workflow_task_redirect_counter,
                    logical_seq: pending.logical_seq,
                    scheduled_event_id: scheduled,
                    attempt: pending.attempt,
                    identity: req.worker_identity.clone(),
                    request_id: format!("transient-materialize-{}", pending.logical_seq.0),
                    // Materialization copies the Advice decided at the
                    // attempt's start; it never recomputes it against the
                    // thresholds in force now (stored task info,
                    // workflow_task_state_machine.go:790-794, 881-885, 954-958
                    // @ v1.31.0).
                    history_size_bytes: pending.advice.history_size_bytes,
                    suggest_continue_as_new: pending.advice.suggest_continue_as_new,
                    suggest_continue_as_new_reasons: pending
                        .advice
                        .suggest_continue_as_new_reasons
                        .clone(),
                    target_worker_deployment_version_changed: pending
                        .target_worker_deployment_version_changed,
                    target_version_changed_enabled: pending.target_version_changed_enabled,
                    target_revision_number: pending.target_revision_number,
                    target_deployment_version: pending.target_deployment_version.clone(),
                },
            );
            let current = builder
                .state
                .pending_workflow_task
                .as_mut()
                .expect("validated pending workflow task must still exist");
            current.task_type = WorkflowTaskType::Normal;
            current.scheduled_event_id = scheduled;
            current.started_event_id = Some(started);
            (scheduled, started)
        } else if reset_synthesize_started {
            // The fork-point WFT's Scheduled event lives in the replayed prefix;
            // synthesize only its Started, then the failed event below fails it.
            // This start is real, not a materialization, so its Advice is
            // derived afresh from the successor's History Size and the
            // thresholds in force (`workflow_resetter.go:533-550 @ v1.31.0`).
            let in_flight_updates =
                builder.state.admitted_updates.len() + builder.state.pending_updates.len();
            let advice = crate::advice::continue_as_new_advice(
                req.history_size_bytes,
                builder.state.last_event_id + 1,
                in_flight_updates,
                builder.state.completed_update_count,
                req.advice_policy,
            );
            // The fork can inherit a notification even though the synthetic
            // start bypasses matching (service/history/ndc/workflow_resetter.go:601-613 @ v1.32.0).
            let enabled = req.advice_policy.target_version_changed_enabled;
            let (changed, target_revision_number) =
                builder.state.apply_start_target(enabled, None, -1);
            let started = builder.emit_at(
                req.now,
                HistoryEventKind::WorkflowTaskStarted {
                    worker_version: None,
                    build_id_redirect_counter: 0,
                    logical_seq: pending.logical_seq,
                    scheduled_event_id: pending.scheduled_event_id,
                    attempt: pending.attempt,
                    identity: req.worker_identity.clone(),
                    request_id: format!("reset-materialize-{}", pending.logical_seq.0),
                    history_size_bytes: advice.history_size_bytes,
                    suggest_continue_as_new: advice.suggest_continue_as_new,
                    suggest_continue_as_new_reasons: advice.suggest_continue_as_new_reasons.clone(),
                    target_worker_deployment_version_changed: changed,
                    target_version_changed_enabled: enabled,
                    target_revision_number,
                    target_deployment_version: None,
                },
            );
            let current = builder
                .state
                .pending_workflow_task
                .as_mut()
                .expect("validated pending workflow task must still exist");
            current.started_event_id = Some(started);
            current.advice = advice;
            (pending.scheduled_event_id, started)
        } else {
            (pending.scheduled_event_id, started_event_id)
        };
        // Only the attempt-1 failure persists a WorkflowTaskFailed event; a
        // transient (attempt>1) failure writes nothing — the retry chain lives
        // off-history ("Only emit WorkflowTaskFailedEvent if workflow task is
        // not transient", workflow_task_state_machine.go:892-895 @ v1.31.0;
        // spec transient-wft Req B.3).
        if pending.attempt == 1 {
            builder.emit(HistoryEventKind::WorkflowTaskFailed {
                logical_seq: pending.logical_seq,
                scheduled_event_id,
                started_event_id,
                failure_cause: req.failure_cause,
                failure_details: req.failure_details,
                identity: req.worker_identity,
                base_run_id: reset.map(|fork| fork.base_run_id),
                new_run_id: reset.map(|fork| fork.request.new_run_id),
                fork_event_version: reset.map(|_| 0),
                fork_event_id: reset.map(|fork| fork.request.fork_event_id),
            });
            // The persisted (non-transient) failure records the problem
            // identity — v1.31.0 sets `LastWorkflowTaskFailure` only when the
            // event is actually emitted (`workflow_task_state_machine.go:
            // 907-911 @ v1.31.0`), so transient retries keep reporting this
            // cause while only the counter below advances.
            builder.state.last_workflow_task_problem =
                Some(WorkflowTaskProblem::Failed(reported_cause));
        }
        // The consecutive-problem accumulator advances under the same guard
        // as v1.31.0's attempt counter: every non-sticky failure counts,
        // transient or not, independent of event emission; a sticky-dispatched
        // failure counts nothing and drops the affinity instead
        // (`failWorkflowTask`, workflow_task_state_machine.go:1010-1027
        // @ v1.31.0).
        if sticky_was_set {
            builder.state.sticky = None;
        } else {
            builder.state.workflow_task_attempts_since_last_success = builder
                .state
                .workflow_task_attempts_since_last_success
                .saturating_add(1);
        }
        // The new task must see the reset's eligible child events, options
        // changes, signals and re-admitted updates in order, including events
        // flushed by termination of the last run visited
        // (service/history/ndc/workflow_resetter.go:179-203,949-1013,1038-1102 @ v1.32.0).
        if let Some(reset) = reset {
            // The fork task has failed. Activity failures and post-reset options
            // must be real events before the fresh task is scheduled, never
            // buffered behind that old task (workflow_resetter.go @ v1.31.0).
            builder.state.pending_workflow_task = None;
            builder.state.workflow_task_redirect_counter = 0;
            reset.fail_inflight_activities(&mut builder)?;
        }
        if is_reset {
            // A fork gives each event with its own time.
            let reapply: Vec<_> = match reset {
                Some(fork) => fork
                    .reapply
                    .iter()
                    .map(|event| (event.kind.clone(), event.happened_at))
                    .collect(),
                None => req
                    .reset_reapply
                    .into_iter()
                    .map(|kind| (kind, req.now))
                    .collect(),
            };
            for (mut kind, original_time) in reapply {
                // Event numbers restart in each run. Also require the workflow
                // ID so a later run cannot answer an unrelated copied start
                // (service/history/ndc/workflow_resetter.go:1252-1346 @ v1.32.0).
                if !reapply_child_event(&mut builder.state, &mut kind)? {
                    continue;
                }
                if !reapply_nexus_event(&mut builder.state, &mut kind, original_time) {
                    continue;
                }
                match &kind {
                    HistoryEventKind::WorkflowExecutionUpdateAdmitted { update_id, .. }
                    | HistoryEventKind::WorkflowExecutionUpdateAdmittedV2 {
                        request: AdmittedUpdateRequest { update_id, .. },
                        ..
                    } => {
                        builder.state.admitted_updates.insert(update_id.clone());
                        builder
                            .state
                            .history_admitted_updates
                            .insert(update_id.clone());
                    }
                    // A reapplied signal counts, and is never refused for the
                    // count: v1.31.0's reapply adds it without `ValidateSignal`
                    // (`reapplyEvents`, `ndc/workflow_resetter.go:865-878 @
                    // v1.31.0`; `signal-update-limits` criterion 2.7).
                    HistoryEventKind::WorkflowExecutionSignaled { .. } => {
                        builder.state.signal_count = builder.state.signal_count.saturating_add(1);
                    }
                    HistoryEventKind::WorkflowExecutionOptionsUpdated {
                        identity: _,
                        versioning_override,
                        completion_callbacks,
                        attached_completion_callbacks,
                        attached_links,
                        attached_request_id: _,
                        priority,
                    } => {
                        if !matches!(versioning_override, FieldChange::Unchanged)
                            || !matches!(priority, FieldChange::Unchanged)
                        {
                            refresh_pending_activities(&mut builder.state, Duration::ZERO);
                        }
                        match versioning_override {
                            FieldChange::Set(value) => {
                                builder.state.set_versioning_override(Some(value.clone()));
                            }
                            FieldChange::Clear => {
                                builder.state.set_versioning_override(None);
                            }
                            FieldChange::Unchanged => {}
                        }
                        match priority {
                            FieldChange::Set(value) => {
                                builder.state.priority = Some(value.clone());
                            }
                            FieldChange::Clear => {
                                builder.state.priority = None;
                            }
                            FieldChange::Unchanged => {}
                        }
                        match completion_callbacks {
                            FieldChange::Set(value) => {
                                builder.state.completion_callbacks = value.clone();
                            }
                            FieldChange::Clear => {
                                builder.state.completion_callbacks.clear();
                            }
                            FieldChange::Unchanged => {}
                        }
                        builder
                            .state
                            .completion_callbacks
                            .extend(attached_completion_callbacks.clone());
                        builder.state.links.extend(attached_links.clone());
                    }
                    _ => {}
                }
                // Reset copies the nested options unchanged, even when the
                // original update is excluded (service/history/ndc/workflow_resetter.go:1038-1065 @ v1.32.0).
                if let HistoryEventKind::WorkflowUpdateCallbacksAttached {
                    workflow_update_options,
                } = &kind
                {
                    let event_id = builder.state.last_event_id + 1;
                    for options in workflow_update_options {
                        record_attachment_id(
                            &mut builder.state,
                            options.attached_request_id.clone(),
                            event_id,
                        );
                    }
                }
                let attached_request_id = match &kind {
                    HistoryEventKind::WorkflowExecutionOptionsUpdated {
                        attached_request_id,
                        ..
                    } => attached_request_id.clone(),
                    _ => None,
                };
                // A reapplied update's admitted event carries its request, whose
                // id is attached to the new run once the event has its id.
                let admitted_request = match &kind {
                    HistoryEventKind::WorkflowExecutionUpdateAdmittedV2 { request, .. } => {
                        Some(request.clone())
                    }
                    _ => None,
                };
                // A reapplied Started stamps the pending child with the child's
                // run id and the REAPPLIED event's id (the replay arm anchors
                // started_event_id the same way) — captured before the emit
                // moves `kind`, applied after it yields the new event id.
                let started_child = match &kind {
                    HistoryEventKind::ChildWorkflowExecutionStarted {
                        initiated_event_id,
                        child_run_id,
                        ..
                    } => Some((*initiated_event_id, *child_run_id)),
                    _ => None,
                };
                let event_id = builder.emit(kind);
                if let Some(request) = &admitted_request {
                    attach_update_request_id(
                        &mut builder.state,
                        request,
                        event_id,
                        EVENT_TYPE_WORKFLOW_EXECUTION_UPDATE_ADMITTED,
                    );
                }
                if let Some((initiated, child_run_id)) = started_child
                    && let Some(child) = builder.state.children.get_mut(&initiated)
                {
                    child.child_run_id = Some(child_run_id);
                    child.started_event_id = Some(event_id);
                }
                // Request ids attached to mutable state follow the reset in
                // v1.31.0, so the new run answers a retry of the start that
                // attached this one, and the start doesn't attach again.
                if let Some(attached_request_id) = attached_request_id {
                    builder.state.request_id_infos.insert(
                        attached_request_id,
                        RequestIdInfo {
                            event_id,
                            event_type: EVENT_TYPE_WORKFLOW_EXECUTION_OPTIONS_UPDATED,
                            buffered: false,
                        },
                    );
                }
            }
        }
        // A reset-cause WFT failure re-drives the run from the fork point. The
        // reset successor was replayed from the copied prefix, which reconstructs
        // each pending activity's STATE but not its dispatch; re-enqueue every
        // not-started pending activity so it is pollable on the reset run —
        // v1.31.0's post-reset `taskRefresher.Refresh` regenerates exactly these
        // activity transfer tasks (state_rebuilder.go:141 @ v1.31.0).
        if is_reset {
            let pending_activities: Vec<_> = builder
                .state
                .activities
                .values()
                .filter(|activity| activity.started_at.is_none())
                .cloned()
                .collect();
            for activity in pending_activities {
                enqueue_activity_dispatch(&mut builder, &activity);
            }
        }
        // Buffered events flush immediately after the WFT-failed event, before
        // the retry re-dispatch (`failWorkflowTask` fails then flushes,
        // `service/history/workflow/util.go:26 @ v1.31.0`).
        let flushed = builder.flush_buffered();
        // A command over a size limit terminates the workflow after the
        // failure and the buffered events, and schedules no workflow task
        // (respondworkflowtaskcompleted/api.go:489-510 @ v1.31.0;
        // `workflow-task-command-limits` criterion 2.8). The failed task is no
        // longer pending, so the terminate tail writes no force-close event.
        if let Some(reason) = req.terminate_reason {
            builder.state.pending_workflow_task = None;
            builder.terminate_run(reason, None, "history-service".to_string(), Vec::new());
            return builder.finish();
        }
        if reset.is_some() {
            // The atomic reset constructor applies options before scheduling.
            // No intermediate transition from this helper is published.
            return builder.finish();
        }
        let paused = builder.state.status == ExecutionStatus::Paused;
        // A reset re-drives from the fork point on a FRESH normal attempt-1 task
        // with a real `WorkflowTaskScheduled` (v1.31.0 `ScheduleWorkflowTask` after
        // the reset failure, workflow_resetter.go:243) — never the transient
        // attempt-2 retry the ordinary WFT-failure path takes. A
        // sticky-dispatched failure takes the same fresh-task path: v1.31.0
        // resets the attempt to 1 and, with the affinity cleared above, the
        // retry lands on the NORMAL queue as a real scheduled task
        // (workflow_task_state_machine.go:1011-1018 @ v1.31.0; raise S4).
        if paused {
            // Closing a failed task flushes its buffer even while paused, but
            // only scheduling with buffered events resets the attempt. There is
            // no replacement task until unpause (service/history/workflow/
            // workflow_task_state_machine.go:329-335,1003-1028 and
            // service/history/workflow/util.go:52-69 @ v1.31.0).
            builder.state.workflow_task_attempt = if sticky_was_set || is_reset {
                1
            } else {
                builder.state.workflow_task_attempt + 1
            };
            builder.state.pending_workflow_task = None;
            builder.state.workflow_task_redirect_counter = 0;
        } else if flushed > 0 || is_reset || sticky_was_set {
            // Events buffered during the WFT invalidate any continuously-failing
            // (transient) suffix: v1.31.0 resets the next task to a NORMAL,
            // attempt-1 task with a REAL WorkflowTaskScheduled — the flushed events
            // must be delivered on a fresh, persisted task, not re-dispatched onto
            // the failed one (`workflow_task_state_machine.go:329-334 @ v1.31.0`;
            // spec transient-wft Req A.1, generalized by B.4 rule (i)).
            // `schedule_workflow_task` reads `workflow_task_attempt` for the emitted
            // event, so reset it to 1 first.
            builder.state.workflow_task_attempt = 1;
            builder.state.pending_workflow_task = None;
            builder.schedule_workflow_task();
        } else {
            // No new events: preserve transient event suppression
            // and virtual IDs, but fence delayed offers from the failed attempt.
            // The new internal generation does not change Temporal's attempts
            // (service/history/workflow/workflow_task_state_machine.go @ v1.31.0).
            let logical_seq = renew_pending_workflow_task_incarnation(&mut builder.state)?;
            let sticky_preferred = builder
                .state
                .sticky
                .as_ref()
                .map(|sticky| sticky.worker_identity.clone());
            let virtual_scheduled_event_id = builder.state.last_event_id + 1;
            let current = builder
                .state
                .pending_workflow_task
                .as_mut()
                .expect("validated pending workflow task must still exist");
            current.started_event_id = None;
            current.started_at = None;
            current.clear_start_target();
            // The retry keeps the failed attempt's build to compare with its
            // own start (service/history/workflow/workflow_task_state_machine.go:1081-1085 @ v1.32.0).
            builder.state.workflow_task_redirect_counter = 0;
            // A failed attempt starts a fresh scheduling/heartbeat window even
            // when its Scheduled event is suppressed
            // (workflow_task_state_machine.go:357-391 @ v1.31.0).
            current.scheduled_at = req.now;
            current.original_scheduled_at = Some(req.now);
            // A retained transient retry is a fresh schedule for advice
            // purposes: the next start recomputes it (Requirement 2.7;
            // workflow_task_state_machine.go:98-99, 158-159 @ v1.31.0).
            current.advice = RecordedAdvice::default();
            builder.state.workflow_task_attempt += 1;
            current.attempt = builder.state.workflow_task_attempt;
            // The retry is transient: its Scheduled event is never persisted, so
            // its scheduled id becomes the VIRTUAL next-event id. This is what
            // lets `apply_workflow_task_started`'s transient branch fire (and its
            // conversion rule detect genuinely-new events) — keeping the stale
            // attempt-1 real id would misread every retry as "new events landed"
            // (`scheduledEventID = m.ms.GetNextEventID()`,
            // workflow_task_state_machine.go:376-379 @ v1.31.0; Req B.1/B.3).
            current.scheduled_event_id = virtual_scheduled_event_id;
            builder.dispatch_ops.push(DispatchOp::EnqueueWorkflowTask {
                speculative: false,
                queue: QueueKey {
                    namespace_id: builder.state.namespace_id,
                    task_queue: builder.state.task_queue.clone(),
                    task_kind: tokeira_types::TaskKind::Workflow,
                    deployment: builder.state.deployment.clone(),
                    build_id: builder.state.build_id.clone(),
                },
                logical_seq,
                sticky_preferred,
                normal_task_queue: Some(builder.state.task_queue.clone()),
                priority: builder.state.priority.clone(),
            });
        }
        builder.finish()
    }

    /// Record a WFT timeout. Clears sticky affinity so the retry
    /// goes to the normal queue — the sticky worker is presumed dead.
    /// Clear the run's sticky affinity (`ResetStickyTaskQueue` →
    /// `ClearStickyTaskQueue` @ v1.31.0; sticky raise S5). Deliberately does
    /// NOT touch a pending sticky-dispatched WFT or its schedule-to-start
    /// deadline: the v1.31.0 timer keeps ticking after a reset and still
    /// fires (stickytq leaf 2). No history events.
    fn apply_reset_sticky(
        &self,
        loaded: LoadedRun,
        req: ResetStickyRequest,
    ) -> Result<Transition, Reject> {
        let state = expect_open(loaded)?;
        let mut builder = TransitionBuilder::new(state, req.now, None);
        builder.state.sticky = None;
        builder.finish()
    }

    /// Apply [`Command::ForgetLostWorkflowTask`]: the task leaves the state as an
    /// unstarted one does in [`forget_lost_updates`].
    ///
    /// A run that buffers events, or that is moving to another version, keeps the task.
    /// v1.32.0 makes a speculative task a normal one in every write of the run that it
    /// stores, so its next owner still knows the task
    /// (`service/history/workflow/mutable_state_impl.go:7832-7844 @ v1.32.0`). A move
    /// comes from such a write, because the start of a speculative task begins none
    /// (`service/history/api/recordworkflowtaskstarted/api.go:180-191 @ v1.32.0`).
    fn apply_forget_lost_workflow_task(
        &self,
        loaded: LoadedRun,
        token: &WorkflowTaskToken,
        now: OffsetDateTime,
    ) -> Result<Transition, Reject> {
        let state = expect_open(loaded)?;
        let pending = state
            .pending_workflow_task
            .as_ref()
            .ok_or(Reject::NoPendingWorkflowTask)?;
        if pending.logical_seq != token.logical_seq
            || pending.attempt != token.attempt
            || pending.started_event_id != Some(token.started_event_id)
            || pending.task_type != WorkflowTaskType::Speculative
            || !state.buffered_events.is_empty()
            || state
                .versioning_info
                .as_ref()
                .is_some_and(|info| info.version_transition.is_some())
        {
            return Err(Reject::WorkflowTaskTokenMismatch);
        }
        let mut builder = TransitionBuilder::new(state, now, None);
        builder.state.pending_workflow_task = None;
        // An update that this owner admitted while the task was still in the state has
        // waited for it to end, and needs a task of its own now.
        if builder.state.has_admitted_update_to_send() {
            builder.schedule_speculative_workflow_task();
        }
        builder.finish()
    }

    fn apply_workflow_task_timed_out(
        &self,
        loaded: LoadedRun,
        req: WorkflowTaskTimedOutRequest,
    ) -> Result<Transition, Reject> {
        let state = expect_open(loaded)?;
        let pending = state
            .pending_workflow_task
            .clone()
            .ok_or(Reject::NoPendingWorkflowTask)?;

        // Sticky raise S3: schedule-to-start fires only on an UNSTARTED
        // sticky dispatch (the v1.31.0 timer guard no-ops once started,
        // timer_queue_active_task_executor.go:439-457) — a started or
        // superseded task makes the firing stale, surfaced as a reject the
        // scanner drops.
        if req.timeout_type == WorkflowTaskTimeoutType::ScheduleToStart {
            if pending.logical_seq != req.logical_seq {
                return Err(Reject::WorkflowTaskSeqMismatch {
                    expected: pending.logical_seq.0,
                    got: req.logical_seq.0,
                });
            }
            if pending.started_event_id.is_some() {
                return Err(Reject::WorkflowTaskTokenMismatch);
            }
            let mut builder = TransitionBuilder::new(state, req.now, None);
            // A SPECULATIVE scheduled task persists its Scheduled event NOW,
            // immediately before the timed-out event — v1.31.0's
            // `AddWorkflowTaskScheduleToStartTimeoutEvent` creates "the
            // corresponding WorkflowTaskScheduled event for speculative WT"
            // first (workflow_task_state_machine.go:270-305 @ v1.31.0; spec
            // speculative-wft K4, Req 5.2/5.3). Fires for both the sticky
            // deadline and the runtime's in-memory 5s normal-queue timer
            // (`SpeculativeWorkflowTaskScheduleToStartTimeout`,
            // workflow_task_timer.go:15-19 @ v1.31.0). No-op for a normal
            // sticky task, whose Scheduled event is already real.
            builder.materialize_scheduled_speculative();
            let scheduled_event_id = builder
                .state
                .pending_workflow_task
                .as_ref()
                .map(|current| current.scheduled_event_id)
                .unwrap_or(pending.scheduled_event_id);
            // Always a REAL event
            // (`AddWorkflowTaskScheduleToStartTimeoutEvent` emits
            // WorkflowTaskTimedOut(scheduled, EmptyEventID, SCHEDULE_TO_START),
            // workflow_task_state_machine.go:270-305 @ v1.31.0).
            builder.emit(HistoryEventKind::WorkflowTaskTimedOut {
                logical_seq: pending.logical_seq,
                scheduled_event_id,
                started_event_id: 0,
                timeout_type: WorkflowTaskTimeoutType::ScheduleToStart,
            });
            // `failWorkflowTask(incrementAttempt=false)`: clear sticky and do
            // NOT increment the attempt ("Do not increment workflow task
            // attempt in the case of sticky timeout to prevent creating next
            // workflow task as transient",
            // workflow_task_state_machine.go:263-268 @ v1.31.0) — the
            // reschedule is a real attempt-1 task routed to the NORMAL queue
            // now that the affinity is gone.
            builder.state.sticky = None;
            builder.state.workflow_task_attempt = 1;
            let _ = builder.flush_buffered();
            builder.state.pending_workflow_task = None;
            builder.schedule_workflow_task();
            // M.1: a speculative schedule-to-start timeout counts one timer-task
            // request (no start-to-close counter) with the operation tag.
            if pending.task_type == WorkflowTaskType::Speculative {
                builder
                    .dispatch_ops
                    .push(DispatchOp::RecordSpeculativeTimeout {
                        namespace_id: builder.state.namespace_id,
                        start_to_close: false,
                    });
            }
            return builder.finish();
        }

        let started_event_id = pending
            .started_event_id
            .ok_or(Reject::WorkflowTaskNotStarted {
                logical_seq: pending.logical_seq.0,
            })?;

        if pending.logical_seq != req.logical_seq {
            return Err(Reject::WorkflowTaskSeqMismatch {
                expected: pending.logical_seq.0,
                got: req.logical_seq.0,
            });
        }
        if started_event_id != req.started_event_id {
            return Err(Reject::WorkflowTaskTokenMismatch);
        }

        let mut builder = TransitionBuilder::new(state, req.now, None);
        builder.timeout_started_workflow_task(&pending, started_event_id, true);
        builder.finish()
    }

    /// Fire a timer and wake the workflow. The timer is removed from
    /// the pending set because it is a one-shot construct.
    fn apply_timer_due(
        &self,
        loaded: LoadedRun,
        req: TimerDueRequest,
    ) -> Result<Transition, Reject> {
        let state = expect_open(loaded)?;
        let timer = state
            .timers
            .get(&req.timer_id)
            .cloned()
            .ok_or_else(|| Reject::UnknownTimer(req.timer_id.clone()))?;
        // A listing can outlive cancellation and replacement under the same id.
        // Compare floored milliseconds like IsTimeExpired in
        // service/history/queues/queue_scheduled.go:286-301, with the precision in
        // common/constants.go:46, used by the user timer executor in
        // service/history/timer_queue_active_task_executor.go:163-175 @ v1.31.0.
        // DSQL rows keep microseconds while state keeps nanoseconds; since the
        // scanner submits only rows at or before fired_at, this comparison accepts
        // current timers despite storage truncation. Euclidean division floors
        // timestamps before 1970 too, rather than rounding them toward zero.
        if timer.fire_at.unix_timestamp_nanos().div_euclid(1_000_000)
            > req.fired_at.unix_timestamp_nanos().div_euclid(1_000_000)
        {
            return Err(Reject::UnknownTimer(req.timer_id));
        }

        let mut builder = TransitionBuilder::new(state, req.fired_at, None);
        let fired = HistoryEventKind::TimerFired {
            timer_id: timer.timer_id.clone(),
            started_event_id: timer.started_event_id,
        };
        // A fire during a started WFT buffers and the WFT-close flush delivers
        // it; a fire while a speculative task is merely scheduled converts the
        // task first (a follow-up speculative task can coexist with running
        // timers).
        builder.append_external(fired);
        builder.state.timers.remove(&timer.timer_id);
        builder.timer_ops.push(TimerOp::Delete {
            timer_id: timer.timer_id,
        });

        if builder.state.pending_workflow_task.is_none() {
            builder.schedule_workflow_task();
        }

        builder.finish()
    }

    fn apply_parent_child_start_recorded(
        &self,
        loaded: LoadedRun,
        req: crate::ParentChildStartRecordedRequest,
    ) -> Result<Transition, Reject> {
        let LoadedRun::Existing(state) = loaded else {
            return Err(Reject::MissingRun);
        };
        let mut builder = TransitionBuilder::new(state, req.now, None);
        let gate = builder
            .state
            .outbound
            .as_mut()
            .and_then(|outbound| outbound.child_gate.as_mut())
            .ok_or(Reject::StaleChildRelease)?;
        if gate.parent_run_key != req.parent_run_key
            || gate.initiating_event != req.initiating_event
            || gate.first_child_run_id != req.first_child_run_id
            || req.parent_started_event_id <= 0
        {
            return Err(Reject::StaleChildRelease);
        }
        if gate.released {
            return Ok(builder.finish_noop());
        }
        gate.released = true;
        if builder.state.is_open() && builder.state.pending_workflow_task.is_none() {
            let delay = builder.state.timers.get(WORKFLOW_START_DELAY_TIMER_ID);
            if delay.is_none_or(|timer| timer.fire_at <= req.now) {
                if builder
                    .state
                    .timers
                    .remove(WORKFLOW_START_DELAY_TIMER_ID)
                    .is_some()
                {
                    builder.timer_ops.push(TimerOp::Delete {
                        timer_id: WORKFLOW_START_DELAY_TIMER_ID.to_string(),
                    });
                }
                builder.schedule_workflow_task();
            }
        }
        builder.finish()
    }

    fn apply_workflow_start_delay_elapsed(
        &self,
        loaded: LoadedRun,
        req: WorkflowStartDelayElapsedRequest,
    ) -> Result<Transition, Reject> {
        let state = expect_open(loaded)?;
        let mut builder = TransitionBuilder::new(state, req.fired_at, None);
        if builder
            .state
            .timers
            .remove(WORKFLOW_START_DELAY_TIMER_ID)
            .is_none()
        {
            return builder.finish();
        }
        builder.timer_ops.push(TimerOp::Delete {
            timer_id: WORKFLOW_START_DELAY_TIMER_ID.to_string(),
        });

        if builder.state.pending_workflow_task.is_none() {
            builder.schedule_workflow_task();
        }

        builder.finish()
    }

    /// Ensure a WFT is pending so that an incoming query has a task
    /// to piggyback on. If a WFT is already in flight, the query will
    /// be delivered alongside it — no extra scheduling needed.
    fn apply_schedule_query_task(
        &self,
        loaded: LoadedRun,
        req: ScheduleQueryTaskRequest,
    ) -> Result<Transition, Reject> {
        let state = expect_open(loaded)?;

        // If a WFT is already pending, no-op — the query will be
        // piggybacked on the existing WFT when the worker polls.
        if state.pending_workflow_task.is_some() {
            let builder = TransitionBuilder::new(state, req.now, None);
            return builder.finish();
        }

        let mut builder = TransitionBuilder::new(state, req.now, None);
        builder.schedule_workflow_task();
        builder.finish()
    }

    /// Record the outcome of a completion-callback delivery attempt, advancing the
    /// callback's durable lifecycle.
    ///
    /// Unlike most apply methods this **accepts a closed run**: completion callbacks
    /// fire only after the workflow reaches a terminal state, so the lifecycle
    /// advance is a state-only commit on an already-closed run (only an absent run is
    /// rejected). It emits no history event — callback lifecycle is mutable state, not
    /// history — and no dispatch op; re-firing a `BackingOff` callback is the runtime
    /// scanner's job. The transition still bumps `transition_seq` so the durable
    /// callback state is fenced like any other commit. Mirrors the lifecycle the
    /// v1.31.0 callbacks component drives
    /// (`components/callbacks/statemachine.go @ v1.31.0`).
    fn apply_completion_callback_attempted(
        &self,
        loaded: LoadedRun,
        req: CompletionCallbackAttemptedRequest,
    ) -> Result<Transition, Reject> {
        let state = match loaded {
            LoadedRun::Absent => return Err(Reject::MissingRun),
            LoadedRun::Existing(state) => state,
        };

        // Fence: the callback must exist and must not already be terminal. A
        // terminal callback (`Succeeded`/`Failed`) is never re-attempted, so a late
        // attempt against one is rejected rather than silently overwriting it.
        if req.callback_index >= state.completion_callbacks.len() {
            return Err(Reject::UnknownCompletionCallback(req.callback_index));
        }
        if matches!(
            state.completion_callbacks[req.callback_index].state,
            crate::state::CallbackState::Succeeded | crate::state::CallbackState::Failed
        ) {
            return Err(Reject::CompletionCallbackAlreadyTerminal(
                req.callback_index,
            ));
        }

        let mut builder = TransitionBuilder::new(state, req.now, None);
        let callback = &mut builder.state.completion_callbacks[req.callback_index];
        // Attempt counts and completion time advance for every executor result,
        // including success. Temporal's callback state machine increments the
        // attempt before recording the result, and Describe exposes both values
        // (`components/callbacks/statemachine.go @ v1.31.0`).
        callback.attempt += 1;
        callback.last_attempt_complete_time = Some(req.now);
        match req.outcome {
            CallbackAttemptOutcome::Succeeded => {
                callback.state = crate::state::CallbackState::Succeeded;
                callback.last_attempt_failure = None;
                callback.next_attempt_at = None;
            }
            CallbackAttemptOutcome::RetryableFailure {
                failure,
                next_attempt_at,
            } => {
                callback.state = crate::state::CallbackState::BackingOff;
                callback.last_attempt_failure = Some(failure);
                callback.next_attempt_at = Some(next_attempt_at);
            }
            CallbackAttemptOutcome::NonRetryableFailure { failure } => {
                callback.state = crate::state::CallbackState::Failed;
                callback.last_attempt_failure = Some(failure);
                callback.next_attempt_at = None;
            }
        }
        builder.finish()
    }

    fn apply_replayed_event(&self, state: &mut WorkflowState, event: &HistoryEvent) {
        match &event.kind {
            HistoryEventKind::WorkflowExecutionStarted { .. }
            | HistoryEventKind::WorkflowExecutionStartedV2 { .. }
            | HistoryEventKind::WorkflowExecutionStartedV3 { .. } => {}
            // A reset run counts the copied history's signals, as v1.31.0's
            // rebuild applies each one (`mutable_state_rebuilder.go:511-516 @
            // v1.31.0`; `signal-update-limits` criterion 2.7).
            HistoryEventKind::WorkflowExecutionSignaled { .. } => {
                state.signal_count = state.signal_count.saturating_add(1);
            }
            HistoryEventKind::WorkflowExecutionCancelRequested { .. } => {
                state.cancel_requested = true;
            }
            HistoryEventKind::WorkflowExecutionPaused {
                identity,
                reason,
                request_id,
            } => {
                state.status = ExecutionStatus::Paused;
                state.pause_info = Some(PauseInfo {
                    pause_time: event.happened_at,
                    identity: identity.clone(),
                    reason: reason.clone(),
                    request_id: request_id.clone(),
                });
            }
            HistoryEventKind::WorkflowExecutionUnpaused { .. } => {
                state.status = ExecutionStatus::Running;
                state.pause_info = None;
            }
            HistoryEventKind::WorkflowExecutionTerminated { .. } => {
                close_replayed_run(state, ExecutionStatus::Terminated, event.happened_at);
            }
            HistoryEventKind::WorkflowExecutionTimedOut { .. } => {
                close_replayed_run(state, ExecutionStatus::TimedOut, event.happened_at);
            }
            HistoryEventKind::WorkflowTaskScheduled {
                logical_seq,
                attempt,
                ..
            } => {
                state.timers.remove(WORKFLOW_START_DELAY_TIMER_ID);
                if *attempt <= 1 {
                    state.workflow_task_build = None;
                }
                state.workflow_task_redirect_counter = 0;
                state.pending_workflow_task = Some(PendingWorkflowTask {
                    original_scheduled_at: Some(event.happened_at),
                    task_type: WorkflowTaskType::Normal,
                    schedule_to_start_deadline: None,
                    target_worker_deployment_version_changed: false,
                    target_version_changed_enabled: false,
                    target_revision_number: 0,
                    target_deployment_version: None,
                    advice: RecordedAdvice::default(),
                    logical_seq: *logical_seq,
                    scheduled_event_id: event.event_id,
                    scheduled_at: event.happened_at,
                    started_event_id: None,
                    started_at: None,
                    attempt: *attempt,
                });
                state.workflow_task_attempt = *attempt;
                if logical_seq.0 >= state.next_workflow_task_seq.0 {
                    state.next_workflow_task_seq = logical_seq.next();
                }
            }
            HistoryEventKind::WorkflowTaskStarted {
                logical_seq,
                scheduled_event_id,
                attempt,
                history_size_bytes,
                suggest_continue_as_new,
                suggest_continue_as_new_reasons,
                target_worker_deployment_version_changed,
                target_version_changed_enabled,
                target_revision_number,
                target_deployment_version,
                worker_version,
                build_id_redirect_counter,
                ..
            } => {
                let started_build = worker_version
                    .as_ref()
                    .and_then(crate::WorkerVersionStamp::assigned_build);
                if let Some(build) = &started_build {
                    state.assign_build(build);
                }
                // A retry converted for a new build records its earlier
                // attempts on the Scheduled event, and starts as attempt 1
                // (service/history/workflow/workflow_task_state_machine.go:183-202,664-683 @ v1.32.0).
                // Every other Started event repeats its Scheduled attempt.
                state.workflow_task_attempt = *attempt;
                state.workflow_task_build = started_build;
                state.workflow_task_redirect_counter = *build_id_redirect_counter;
                // A legacy start could notify a different target at revision
                // zero despite a decline at zero. The recorded flag is
                // authoritative for that history, even after the rule changed.
                if *target_worker_deployment_version_changed
                    && *target_revision_number == 0
                    && let Some(info) = state.versioning_info.as_mut()
                    && info.declined_revision == 0
                    && info.last_notified_target_version.is_none()
                {
                    info.declined_target_version_upgrade = None;
                }
                let replayed_decision = state.apply_target_version_observation(
                    *target_version_changed_enabled,
                    target_deployment_version.clone(),
                    *target_revision_number,
                );
                debug_assert_eq!(
                    replayed_decision, *target_worker_deployment_version_changed,
                    "stored WFT target-change result must match its replay operands"
                );
                state.pending_workflow_task = Some(PendingWorkflowTask {
                    original_scheduled_at: state
                        .pending_workflow_task
                        .as_ref()
                        .and_then(|pending| pending.original_scheduled_at),
                    task_type: WorkflowTaskType::Normal,
                    schedule_to_start_deadline: None,
                    target_worker_deployment_version_changed:
                        *target_worker_deployment_version_changed,
                    target_version_changed_enabled: *target_version_changed_enabled,
                    target_revision_number: *target_revision_number,
                    target_deployment_version: target_deployment_version.clone(),
                    // Rebuild copies the recorded Advice; it never recomputes it
                    // and reads no thresholds (`mutable_state_rebuilder.go:235-239
                    // @ v1.31.0`; Requirements 6.1, 6.2).
                    advice: RecordedAdvice {
                        history_size_bytes: *history_size_bytes,
                        suggest_continue_as_new: *suggest_continue_as_new,
                        suggest_continue_as_new_reasons: suggest_continue_as_new_reasons.clone(),
                    },
                    logical_seq: *logical_seq,
                    scheduled_event_id: *scheduled_event_id,
                    scheduled_at: state
                        .pending_workflow_task
                        .as_ref()
                        .map(|pending| pending.scheduled_at)
                        .unwrap_or(event.happened_at),
                    started_event_id: Some(event.event_id),
                    started_at: Some(event.happened_at),
                    attempt: *attempt,
                });
                if logical_seq.0 >= state.next_workflow_task_seq.0 {
                    state.next_workflow_task_seq = logical_seq.next();
                }
            }
            HistoryEventKind::WorkflowTaskCompleted {
                started_event_id,
                worker_version,
                versioning_behavior,
                deployment_version,
                worker_deployment_name,
                ..
            } => {
                evolve_auto_reset_points(
                    state,
                    worker_version.as_ref(),
                    deployment_version.as_ref(),
                    event.event_id,
                    event.happened_at,
                );
                // Replay adds each completion's version untrimmed, as v1.31.0's
                // rebuild does (`used-deployment-versions` criterion 2.4).
                state.add_used_deployment_version(deployment_version.as_ref(), None);
                state.previous_started_event_id = *started_event_id;
                state.workflow_task_attempt = 1;
                state.workflow_task_build = None;
                state.workflow_task_redirect_counter = 0;
                // Mirror the hot-path completion reset: success zeroes the
                // consecutive-problem accumulator and the recorded problem
                // (v1.31.0's rebuilder funnels the same
                // `afterAddWorkflowTaskCompletedEvent` bookkeeping).
                state.workflow_task_attempts_since_last_success = 0;
                state.last_workflow_task_problem = None;
                state.pending_workflow_task = None;
                state.apply_wft_worker_version(worker_version.as_ref(), *versioning_behavior);
                if state.apply_wft_versioning(
                    *versioning_behavior,
                    deployment_version.clone(),
                    worker_deployment_name.clone(),
                ) {
                    // Rebuilding history has no live wait to discount
                    // (service/history/workflow/workflow_task_state_machine.go:251-253 @ v1.32.0).
                    refresh_pending_activities(state, Duration::ZERO);
                }
            }
            HistoryEventKind::WorkflowTaskFailed {
                logical_seq,
                scheduled_event_id,
                failure_cause,
                fork_event_version,
                ..
            } => {
                // A reset successor fails its fork task and stays open. The
                // marker may be copied again by a later reset. Only the
                // legacy base close lacks a fork version (service/history/workflow/mutable_state_rebuilder.go:289-300 @ v1.32.0).
                if *failure_cause == WorkflowTaskFailedCause::ResetWorkflow
                    && fork_event_version.is_none()
                {
                    close_replayed_run(state, ExecutionStatus::Terminated, event.happened_at);
                } else {
                    // A persisted failure is non-transient by construction:
                    // count it and record its cause, as v1.31.0's rebuilder
                    // does via `ApplyWorkflowTaskFailedEvent` →
                    // `failWorkflowTask(true)` (mutable_state_rebuilder.go:284
                    // @ v1.31.0). Transient problems left no event, so a
                    // replay-reconstructed count undercounts them exactly as
                    // v1.31.0's rebuild does.
                    state.workflow_task_attempts_since_last_success = state
                        .workflow_task_attempts_since_last_success
                        .saturating_add(1);
                    state.last_workflow_task_problem =
                        Some(WorkflowTaskProblem::Failed(failure_cause.clone()));
                    // The retry keeps the failed attempt's build but not its
                    // count, as on the live failure path.
                    state.workflow_task_redirect_counter = 0;
                    let attempt = state
                        .pending_workflow_task
                        .as_ref()
                        .map(|pending| pending.attempt)
                        .unwrap_or(0);
                    state.pending_workflow_task = Some(PendingWorkflowTask {
                        // No Scheduled event exists for this reconstructed transient retry.
                        // ApplyTransientWorkflowTaskScheduled leaves its origin absent
                        // (workflow_task_state_machine.go:141-163 @ v1.31.0).
                        original_scheduled_at: None,
                        advice: Default::default(),
                        task_type: WorkflowTaskType::Normal,
                        schedule_to_start_deadline: None,
                        target_worker_deployment_version_changed: false,
                        target_version_changed_enabled: false,
                        target_revision_number: 0,
                        target_deployment_version: None,
                        logical_seq: *logical_seq,
                        scheduled_event_id: *scheduled_event_id,
                        scheduled_at: state
                            .pending_workflow_task
                            .as_ref()
                            .map(|pending| pending.scheduled_at)
                            .unwrap_or(event.happened_at),
                        started_event_id: None,
                        started_at: None,
                        attempt,
                    });
                    state.workflow_task_attempt = attempt;
                    if logical_seq.0 >= state.next_workflow_task_seq.0 {
                        state.next_workflow_task_seq = logical_seq.next();
                    }
                }
            }
            HistoryEventKind::WorkflowTaskTimedOut {
                logical_seq,
                scheduled_event_id,
                timeout_type,
                ..
            } => {
                // Only a start-to-close timeout counts as a problem; a
                // schedule-to-start timeout maps to v1.31.0's
                // `failWorkflowTask(false)` and never sets the stored cause
                // (`ApplyWorkflowTaskTimedOutEvent`,
                // workflow_task_state_machine.go:263-268 @ v1.31.0).
                if *timeout_type == WorkflowTaskTimeoutType::StartToClose {
                    state.workflow_task_attempts_since_last_success = state
                        .workflow_task_attempts_since_last_success
                        .saturating_add(1);
                    state.last_workflow_task_problem =
                        Some(WorkflowTaskProblem::TimedOutStartToClose);
                }
                // As on the live timeout path, the retry keeps the timed-out
                // attempt's build but not its count.
                state.workflow_task_redirect_counter = 0;
                let attempt = state
                    .pending_workflow_task
                    .as_ref()
                    .map(|pending| pending.attempt)
                    .unwrap_or(0);
                state.pending_workflow_task = Some(PendingWorkflowTask {
                    // No Scheduled event exists for this reconstructed transient retry.
                    // ApplyTransientWorkflowTaskScheduled leaves its origin absent
                    // (workflow_task_state_machine.go:141-163 @ v1.31.0).
                    original_scheduled_at: None,
                    advice: Default::default(),
                    task_type: WorkflowTaskType::Normal,
                    schedule_to_start_deadline: None,
                    target_worker_deployment_version_changed: false,
                    target_version_changed_enabled: false,
                    target_revision_number: 0,
                    target_deployment_version: None,
                    logical_seq: *logical_seq,
                    scheduled_event_id: *scheduled_event_id,
                    scheduled_at: state
                        .pending_workflow_task
                        .as_ref()
                        .map(|pending| pending.scheduled_at)
                        .unwrap_or(event.happened_at),
                    started_event_id: None,
                    started_at: None,
                    attempt,
                });
                state.workflow_task_attempt = attempt;
                state.sticky = None;
                if logical_seq.0 >= state.next_workflow_task_seq.0 {
                    state.next_workflow_task_seq = logical_seq.next();
                }
            }
            HistoryEventKind::ActivityTaskScheduled {
                use_workflow_build_id,
                activity_id,
                activity_type,
                task_queue,
                retry_policy,
                schedule_to_close_timeout,
                schedule_to_start_timeout,
                start_to_close_timeout,
                heartbeat_timeout,
                priority,
                ..
            } => {
                state.activities.insert(
                    activity_id.clone(),
                    ActivityState {
                        last_attempt_complete_time: None,
                        cancel_requested: false,
                        pause_request_id: String::new(),
                        activity_reset: false,
                        reset_heartbeats: false,
                        started_identity: None,
                        worker_versioning: crate::ActivityVersioning::scheduled(
                            *use_workflow_build_id,
                            state.assigned_build_id().is_some(),
                        ),
                        retry_last_worker_identity: None,
                        activity_id: activity_id.clone(),
                        activity_type: activity_type.clone(),
                        schedule_event_id: event.event_id,
                        task_queue: task_queue.clone(),
                        deployment: state.deployment.clone(),
                        build_id: state.scheduled_activity_build_id(*use_workflow_build_id),
                        // The input and header stay in this event, which a start
                        // reads (`activity-inputs-from-history`).
                        retired_input: RetiredField::default(),
                        retired_header: RetiredField::default(),
                        attempt: 1,
                        retry_policy: retry_policy.clone(),
                        schedule_to_close_timeout: *schedule_to_close_timeout,
                        schedule_to_start_timeout: *schedule_to_start_timeout,
                        start_to_close_timeout: *start_to_close_timeout,
                        heartbeat_timeout: *heartbeat_timeout,
                        scheduled_at: event.happened_at,
                        kept_retry_expiration: None,
                        current_attempt_scheduled_at: Some(event.happened_at),
                        started_at: None,
                        started_event_id: None,
                        last_failure: None,
                        heartbeat_details: None,
                        pause_info: None,
                        stamp: 0,
                        priority: priority.clone(),
                        last_heartbeat_at: None,
                    },
                );
            }
            HistoryEventKind::ActivityTaskStartedWithVersion {
                activity_id,
                attempt,
                ..
            }
            | HistoryEventKind::ActivityTaskStarted {
                activity_id,
                attempt,
                ..
            } => {
                if let Some(activity) = state.activities.get_mut(activity_id) {
                    // Only a versioned independent start can replace a build.
                    // A workflow assignment remains attached across redirects
                    // (service/history/workflow/mutable_state_impl.go:4451-4472 @ v1.32.0).
                    if let HistoryEventKind::ActivityTaskStartedWithVersion {
                        worker_version, ..
                    } = &event.kind
                    {
                        activity
                            .worker_versioning
                            .started(None, worker_version.assigned_build());
                    }
                    activity.attempt = *attempt;
                    activity.started_at = Some(event.happened_at);
                    activity.started_event_id = Some(event.event_id);
                }
            }
            HistoryEventKind::ActivityTaskCompleted { activity_id, .. }
            | HistoryEventKind::ActivityTaskFailed { activity_id, .. }
            | HistoryEventKind::ActivityTaskTimedOut { activity_id, .. }
            | HistoryEventKind::ActivityTaskCanceled { activity_id, .. } => {
                state.activities.remove(activity_id);
            }
            HistoryEventKind::ActivityTaskCancelRequested { .. } => {}
            HistoryEventKind::TimerStarted {
                timer_id, fire_at, ..
            } => {
                state.timers.insert(
                    timer_id.clone(),
                    TimerState {
                        timer_id: timer_id.clone(),
                        started_event_id: event.event_id,
                        fire_at: *fire_at,
                    },
                );
            }
            HistoryEventKind::MarkerRecorded { .. } => {}
            HistoryEventKind::TimerCanceled { timer_id, .. }
            | HistoryEventKind::TimerFired { timer_id, .. } => {
                state.timers.remove(timer_id);
            }
            HistoryEventKind::StartChildWorkflowExecutionInitiated {
                child_workflow_id,
                namespace_id,
                namespace,
                workflow_type,
                header,
                parent_close_policy,
                ..
            }
            | HistoryEventKind::StartChildWorkflowExecutionInitiatedV2 {
                child_workflow_id,
                namespace_id,
                namespace,
                workflow_type,
                header,
                parent_close_policy,
                ..
            } => {
                let child = ChildWorkflowState {
                    child_workflow_id: child_workflow_id.clone(),
                    namespace_id: *namespace_id,
                    namespace: namespace.clone(),
                    workflow_type: workflow_type.clone(),
                    header: header.clone(),
                    child_run_id: None,
                    initiated_event_id: event.event_id,
                    started_event_id: None,
                    parent_close_policy: *parent_close_policy,
                };
                state.children.insert(event.event_id, child);
            }
            HistoryEventKind::ChildWorkflowExecutionStarted {
                child_workflow_id,
                child_run_id,
                initiated_event_id,
                ..
            } => {
                if let Some(child) = state
                    .children
                    .get_mut(initiated_event_id)
                    .filter(|child| child.child_workflow_id == *child_workflow_id)
                {
                    child.child_run_id = Some(*child_run_id);
                    child.started_event_id = Some(event.event_id);
                }
            }
            HistoryEventKind::StartChildWorkflowExecutionFailed {
                child_workflow_id,
                initiated_event_id,
                ..
            }
            | HistoryEventKind::ChildWorkflowExecutionCompleted {
                child_workflow_id,
                initiated_event_id,
                ..
            }
            | HistoryEventKind::ChildWorkflowExecutionFailed {
                child_workflow_id,
                initiated_event_id,
                ..
            }
            | HistoryEventKind::ChildWorkflowExecutionCanceled {
                child_workflow_id,
                initiated_event_id,
                ..
            }
            | HistoryEventKind::ChildWorkflowExecutionTerminated {
                child_workflow_id,
                initiated_event_id,
                ..
            }
            | HistoryEventKind::ChildWorkflowExecutionTerminatedV2 {
                child_workflow_id,
                initiated_event_id,
                ..
            }
            | HistoryEventKind::ChildWorkflowExecutionTimedOut {
                child_workflow_id,
                initiated_event_id,
                ..
            }
            | HistoryEventKind::ChildWorkflowExecutionTimedOutV2 {
                child_workflow_id,
                initiated_event_id,
                ..
            } => {
                if pending_child(state, *initiated_event_id, child_workflow_id).is_some() {
                    state.children.remove(initiated_event_id);
                }
            }
            HistoryEventKind::SignalExternalWorkflowExecutionInitiated {
                target_workflow_id,
                target_run_id,
                signal_name,
                namespace_id,
                namespace,
                ..
            }
            | HistoryEventKind::SignalExternalWorkflowExecutionInitiatedChildOnly {
                target_workflow_id,
                target_run_id,
                signal_name,
                namespace_id,
                namespace,
                ..
            } => {
                state.pending_external_signals.insert(
                    event.event_id,
                    PendingExternalSignal {
                        initiated_event_id: event.event_id,
                        target_namespace_id: *namespace_id,
                        target_namespace: namespace.clone(),
                        target_workflow_id: target_workflow_id.clone(),
                        target_run_id: *target_run_id,
                        signal_name: signal_name.clone(),
                    },
                );
            }
            HistoryEventKind::ExternalWorkflowExecutionSignaled {
                initiated_event_id, ..
            }
            | HistoryEventKind::ExternalWorkflowExecutionSignaledV2 {
                initiated_event_id, ..
            }
            | HistoryEventKind::SignalExternalWorkflowExecutionFailed {
                initiated_event_id, ..
            }
            | HistoryEventKind::SignalExternalWorkflowExecutionFailedV2 {
                initiated_event_id,
                ..
            } => {
                state.pending_external_signals.remove(initiated_event_id);
            }
            HistoryEventKind::RequestCancelExternalWorkflowExecutionInitiated {
                target_workflow_id,
                target_run_id,
                namespace_id,
                namespace,
                ..
            }
            | HistoryEventKind::RequestCancelExternalWorkflowExecutionInitiatedChildOnly {
                target_workflow_id,
                target_run_id,
                namespace_id,
                namespace,
                ..
            }
            | HistoryEventKind::RequestCancelExternalWorkflowExecutionInitiatedWithReason {
                target_workflow_id,
                target_run_id,
                namespace_id,
                namespace,
                ..
            } => {
                state.pending_external_cancels.insert(
                    event.event_id,
                    PendingExternalCancel {
                        initiated_event_id: event.event_id,
                        target_namespace_id: *namespace_id,
                        target_namespace: namespace.clone(),
                        target_workflow_id: target_workflow_id.clone(),
                        target_run_id: *target_run_id,
                    },
                );
            }
            HistoryEventKind::ExternalWorkflowExecutionCancelRequested {
                initiated_event_id,
                ..
            }
            | HistoryEventKind::RequestCancelExternalWorkflowExecutionFailed {
                initiated_event_id,
                ..
            }
            | HistoryEventKind::RequestCancelExternalWorkflowExecutionFailedV2 {
                initiated_event_id,
                ..
            } => {
                state.pending_external_cancels.remove(initiated_event_id);
            }
            HistoryEventKind::NexusOperationScheduled {
                operation_id,
                endpoint,
                service,
                operation,
                input,
                schedule_to_close_timeout,
                schedule_to_start_timeout,
                start_to_close_timeout,
                ..
            } => {
                state.pending_nexus_operations.insert(
                    operation_id.clone(),
                    PendingNexusOperation {
                        delivery_stopped: false,
                        operation_id: operation_id.clone(),
                        scheduled_event_id: event.event_id,
                        endpoint: endpoint.clone(),
                        service: service.clone(),
                        operation: operation.clone(),
                        schedule_to_close_timeout: *schedule_to_close_timeout,
                        schedule_to_start_timeout: *schedule_to_start_timeout,
                        start_to_close_timeout: *start_to_close_timeout,
                        scheduled_at: event.happened_at,
                        started: false,
                        started_at: None,
                        // Backoff state is not carried on any history event
                        // (v1.31.0 records none for an attempt failure), so a
                        // replay-from-history op starts un-backed-off; the live
                        // persisted projection is the authority while running.
                        attempt: 0,
                        last_attempt_complete_time: None,
                        last_attempt_failure: None,
                        next_attempt_at: None,
                        operation_token: String::new(),
                        // Rebuilt from the scheduled event so a replayed op can still
                        // be re-dispatched on retry.
                        input: input.clone(),
                        cancellation: None,
                    },
                );
            }
            HistoryEventKind::NexusOperationStarted {
                operation_id,
                operation_token,
                ..
            } => {
                if let Some(operation) = state.pending_nexus_operations.get_mut(operation_id) {
                    // The event's time gives a replay the deadlines the live
                    // path set. The cancellation, if any, is dispatched from
                    // the rebuilt state.
                    accept_nexus_start(operation, operation_token, event.happened_at);
                }
            }
            HistoryEventKind::NexusOperationCompleted { operation_id, .. }
            | HistoryEventKind::NexusOperationFailed { operation_id, .. }
            | HistoryEventKind::NexusOperationCanceledWithFailure { operation_id, .. }
            | HistoryEventKind::NexusOperationCanceled { operation_id, .. }
            | HistoryEventKind::NexusOperationTimedOut { operation_id, .. } => {
                state.pending_nexus_operations.remove(operation_id);
            }
            HistoryEventKind::NexusOperationCancelRequested {
                scheduled_event_id, ..
            } => {
                if let Some(operation) = state
                    .pending_nexus_operations
                    .values_mut()
                    .find(|operation| operation.scheduled_event_id == *scheduled_event_id)
                {
                    let scheduled = operation.started;
                    operation.cancellation = Some(NexusOperationCancellation {
                        requested_event_id: event.event_id,
                        requested_time: scheduled.then_some(event.happened_at),
                        state: if scheduled {
                            NexusOperationCancellationState::Scheduled
                        } else {
                            NexusOperationCancellationState::Unspecified
                        },
                        attempt: 0,
                        last_attempt_complete_time: None,
                        last_attempt_failure: None,
                        next_attempt_at: None,
                    });
                }
            }
            HistoryEventKind::NexusOperationCancelRequestCompleted {
                scheduled_event_id,
                requested_event_id,
            } => {
                if let Some(cancellation) = state
                    .pending_nexus_operations
                    .values_mut()
                    .find(|operation| operation.scheduled_event_id == *scheduled_event_id)
                    .and_then(|operation| operation.cancellation.as_mut())
                    .filter(|cancellation| cancellation.requested_event_id == *requested_event_id)
                {
                    cancellation.state = NexusOperationCancellationState::Succeeded;
                    cancellation.attempt = cancellation.attempt.saturating_add(1);
                    cancellation.last_attempt_complete_time = Some(event.happened_at);
                    cancellation.last_attempt_failure = None;
                    cancellation.next_attempt_at = None;
                }
            }
            HistoryEventKind::NexusOperationCancelRequestFailed {
                scheduled_event_id,
                requested_event_id,
                failure,
            } => {
                if let Some(cancellation) = state
                    .pending_nexus_operations
                    .values_mut()
                    .find(|operation| operation.scheduled_event_id == *scheduled_event_id)
                    .and_then(|operation| operation.cancellation.as_mut())
                    .filter(|cancellation| cancellation.requested_event_id == *requested_event_id)
                {
                    cancellation.state = NexusOperationCancellationState::Failed;
                    cancellation.attempt = cancellation.attempt.saturating_add(1);
                    cancellation.last_attempt_complete_time = Some(event.happened_at);
                    cancellation.last_attempt_failure = Some(failure.clone());
                    cancellation.next_attempt_at = None;
                }
            }
            HistoryEventKind::WorkflowExecutionUpdateAccepted {
                update_id,
                update_name,
                ..
            }
            | HistoryEventKind::WorkflowExecutionUpdateAcceptedV2 {
                update_id,
                update_name,
                ..
            } => {
                if let HistoryEventKind::WorkflowExecutionUpdateAcceptedV2 {
                    accepted_request: Some(request),
                    ..
                } = &event.kind
                {
                    attach_update_request_id(
                        state,
                        request,
                        event.event_id,
                        EVENT_TYPE_WORKFLOW_EXECUTION_UPDATE_ACCEPTED,
                    );
                }
                state.pending_updates.insert(
                    update_id.clone(),
                    PendingUpdate {
                        update_id: update_id.clone(),
                        accepted_event_id: event.event_id,
                        name: update_name.clone(),
                    },
                );
                // Acceptance moves the update out of ADMITTED (mirrors the hot
                // path at apply-time); without this a replayed
                // UpdateAdmitted→UpdateAccepted pair leaves the id in both
                // registries and the K7 gate schedules spurious speculative
                // WFTs forever.
                state.admitted_updates.remove(update_id);
            }
            HistoryEventKind::WorkflowExecutionUpdateAdmitted { update_id, .. }
            | HistoryEventKind::WorkflowExecutionUpdateAdmittedV2 {
                request: AdmittedUpdateRequest { update_id, .. },
                ..
            } => {
                // A reset-reapplied update re-enters the successor as ADMITTED
                // (awaiting re-acceptance by the successor's worker), not accepted
                // — reconstruct that registry entry on cold replay so recovery
                // re-delivers it (mirrors the accepted arm above for pending).
                // Its event delivers it, so it stays in flight with no request
                // held for it, as v1.31.0's rebuilt registry keeps it
                // (`update/registry.go:189-204 @ v1.31.0`).
                state.admitted_updates.insert(update_id.clone());
                state.history_admitted_updates.insert(update_id.clone());
                if let HistoryEventKind::WorkflowExecutionUpdateAdmittedV2 { request, .. } =
                    &event.kind
                {
                    attach_update_request_id(
                        state,
                        request,
                        event.event_id,
                        EVENT_TYPE_WORKFLOW_EXECUTION_UPDATE_ADMITTED,
                    );
                }
            }
            HistoryEventKind::WorkflowPropertiesModified { patch, .. } => {
                apply_memo_patch(&mut state.memo, patch);
            }
            HistoryEventKind::UpsertWorkflowSearchAttributes { patch, .. } => {
                apply_search_attributes_patch(&mut state.search_attributes, patch);
            }
            // A completion counts toward the total and the continue-as-new
            // advice, as v1.31.0's rebuilt registry counts each completed
            // `UpdateInfo` (`mutable_state_rebuilder.go:654-657`;
            // `update/registry.go:219-221 @ v1.31.0`; `signal-update-limits`
            // criterion 2.7). A rejection never does.
            HistoryEventKind::WorkflowExecutionUpdateCompleted { update_id, .. }
            | HistoryEventKind::WorkflowExecutionUpdateCompletedV2 { update_id, .. }
            | HistoryEventKind::WorkflowExecutionUpdateCompletedV3 { update_id, .. } => {
                state.pending_updates.remove(update_id);
                state.admitted_updates.remove(update_id);
                state.completed_update_count = state.completed_update_count.saturating_add(1);
                state.completed_updates.insert(update_id.clone());
            }
            HistoryEventKind::WorkflowExecutionUpdateRejected { update_id, .. } => {
                state.pending_updates.remove(update_id);
                state.admitted_updates.remove(update_id);
            }
            HistoryEventKind::WorkflowUpdateCallbacksAttached {
                workflow_update_options,
            } => {
                for options in workflow_update_options {
                    record_attachment_id(
                        state,
                        options.attached_request_id.clone(),
                        event.event_id,
                    );
                }
            }
            HistoryEventKind::WorkflowExecutionOptionsUpdated {
                identity: _,
                versioning_override,
                completion_callbacks,
                attached_completion_callbacks,
                attached_links,
                attached_request_id,
                priority,
            } => {
                if let Some(attached_request_id) = attached_request_id {
                    // Reconstruct the attached request id → options-updated mapping
                    // on cold replay, matching the hot path in
                    // apply_update_execution_options (Req 5.3).
                    state.request_id_infos.insert(
                        attached_request_id.clone(),
                        RequestIdInfo {
                            event_id: event.event_id,
                            event_type: EVENT_TYPE_WORKFLOW_EXECUTION_OPTIONS_UPDATED,
                            buffered: false,
                        },
                    );
                }
                if !matches!(versioning_override, FieldChange::Unchanged)
                    || !matches!(priority, FieldChange::Unchanged)
                {
                    refresh_pending_activities(state, Duration::ZERO);
                }
                match versioning_override {
                    FieldChange::Set(value) => {
                        state.set_versioning_override(Some(value.clone()));
                    }
                    FieldChange::Clear => {
                        state.set_versioning_override(None);
                    }
                    FieldChange::Unchanged => {}
                }
                match priority {
                    FieldChange::Set(value) => state.priority = Some(value.clone()),
                    FieldChange::Clear => state.priority = None,
                    FieldChange::Unchanged => {}
                }
                match completion_callbacks {
                    FieldChange::Set(value) => {
                        state.completion_callbacks = value.clone();
                    }
                    FieldChange::Clear => {
                        state.completion_callbacks.clear();
                    }
                    FieldChange::Unchanged => {}
                }
                state
                    .completion_callbacks
                    .extend(attached_completion_callbacks.clone());
                state.links.extend(attached_links.clone());
            }
            HistoryEventKind::WorkflowExecutionCompleted { result, .. } => {
                close_replayed_run(state, ExecutionStatus::Completed, event.happened_at);
                state.close_result = Some(result.clone());
            }
            HistoryEventKind::WorkflowExecutionFailed { failure, .. } => {
                close_replayed_run(state, ExecutionStatus::Failed, event.happened_at);
                state.close_failure = Some(failure.clone());
            }
            HistoryEventKind::WorkflowExecutionContinuedAsNew { .. } => {
                close_replayed_run(state, ExecutionStatus::ContinuedAsNew, event.happened_at);
            }
            HistoryEventKind::WorkflowExecutionCanceled { .. } => {
                close_replayed_run(state, ExecutionStatus::Cancelled, event.happened_at);
            }
        }
    }
}

// Describe includes pending children even after close. Capture the same
// ordered projection on live close and replay before consuming any policies
// (service/history/api/describeworkflow/api.go:191-224 @ v1.32.0).
fn take_children_at_close(state: &mut WorkflowState) -> BTreeMap<i64, ChildWorkflowState> {
    let children = std::mem::take(&mut state.children);
    state.closed_children_for_describe = Some(
        children
            .values()
            .map(|child| crate::ChildAtClose {
                workflow_id: child.child_workflow_id.clone(),
                run_id: child.child_run_id,
                workflow_type: child.workflow_type.clone(),
                initiated_event_id: child.initiated_event_id,
                parent_close_policy: child.parent_close_policy,
            })
            .collect(),
    );
    children
}

fn close_replayed_run(
    state: &mut WorkflowState,
    status: ExecutionStatus,
    closed_at: OffsetDateTime,
) {
    state.status = status;
    state.closed_at = Some(closed_at);
    state.pending_workflow_task = None;
    state.workflow_task_build = None;
    state.workflow_task_redirect_counter = 0;
    state.sticky = None;
    state.pause_info = None;
    // Pending activities stay, as in a live close (`TransitionBuilder::close`):
    // v1.31.0's rebuilder applies a close event (mutable_state_rebuilder.go:538,
    // 570, 602 @ v1.31.0) without deleting the run's activity infos.
    state.timers.clear();
    take_children_at_close(state);
    state.pending_external_signals.clear();
    state.pending_external_cancels.clear();
    state.pending_updates.clear();
    state.pending_nexus_operations.clear();
}

/// Extract an open `WorkflowState` from a `LoadedRun`,
/// rejecting absent or closed runs.
fn initial_versioning_info(
    versioning_override: Option<VersioningOverride>,
) -> Option<WorkflowVersioningInfo> {
    versioning_override.map(|versioning_override| WorkflowVersioningInfo {
        versioning_override: Some(versioning_override),
        ..WorkflowVersioningInfo::default()
    })
}

fn combined_initial_versioning_info(
    inherited: Option<WorkflowVersioningInfo>,
    versioning_override: Option<VersioningOverride>,
) -> Option<WorkflowVersioningInfo> {
    if inherited.is_none() && versioning_override.is_none() {
        return None;
    }

    let mut info = inherited.unwrap_or_default();
    if let Some(versioning_override) = versioning_override {
        // The runtime has already checked cross-task-queue membership. The
        // explicit override takes precedence without replacing the inherited
        // fields on the started event (service/history/historybuilder/event_factory.go:80-86 @ v1.32.0).
        info.versioning_override = Some(versioning_override);
    }
    Some(info)
}

// Both retry and cron publish the original decline, but only a continued
// execution with an inherited pin may suppress future notifications. Apply
// the same gate during replay so repinning cannot revive an old decline.
// service/history/workflow/retry.go:215-243,298-301 and
// service/history/workflow/mutable_state_impl.go:3148-3161 @ v1.32.0
fn initial_state_versioning(
    info: Option<WorkflowVersioningInfo>,
    continued_execution_run_id: Option<RunId>,
) -> Option<WorkflowVersioningInfo> {
    let mut info = info?;
    if info.declined_target_version_upgrade.is_some()
        && (continued_execution_run_id.is_none()
            || info.behavior != VersioningBehavior::Pinned
            || info.deployment_version.is_none())
    {
        info.declined_target_version_upgrade = None;
        info.declined_revision = 0;
        if info == WorkflowVersioningInfo::default() {
            return None;
        }
    }
    Some(info)
}

fn initial_worker_deployment_name_from_info(
    versioning_info: Option<&WorkflowVersioningInfo>,
) -> Option<String> {
    let info = versioning_info?;
    initial_worker_deployment_name(info.versioning_override.as_ref()).or_else(|| {
        info.deployment_version
            .as_ref()
            .map(|version| version.deployment_name.clone())
    })
}

fn initial_worker_deployment_name(
    versioning_override: Option<&VersioningOverride>,
) -> Option<String> {
    versioning_override
        .and_then(VersioningOverride::target)
        .map(|v| v.deployment_name.clone())
}

fn expect_open(loaded: LoadedRun) -> Result<WorkflowState, Reject> {
    let state = match loaded {
        LoadedRun::Absent => return Err(Reject::MissingRun),
        LoadedRun::Existing(state) => state,
    };

    if !state.is_open() {
        return Err(Reject::RunClosed(state.status));
    }

    Ok(state)
}

/// Refuse a terminate or cancel whose `first_execution_run_id` names another
/// chain. v1.32.0 compares the text as sent with the stored ID, which is in
/// the standard form, so another form of the same UUID does not match. An
/// empty ID is no constraint.
fn reject_first_execution_run_mismatch(
    state: &WorkflowState,
    sent: Option<&str>,
) -> Result<(), Reject> {
    let Some(sent) = sent.filter(|sent| !sent.is_empty()) else {
        return Ok(());
    };
    if state.first_run().0.to_string() == sent {
        Ok(())
    } else {
        Err(Reject::FirstExecutionRunMismatch)
    }
}

/// A workflow task start's effect on legacy build bookkeeping.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct LegacyStartRedirect {
    /// Redirect counter the Started event records.
    counter: i64,
    /// The transient retry becomes a normal task with its own Scheduled event.
    converts: bool,
}

// Tokeira uses the default with rule writes disabled, so no start carries
// redirect info and the run's own counter stays zero. The only increment
// left is a start away from the run's assignment before the first
// completion: an unversioned worker taking the retry of a task whose first
// attempt assigned the run, since such a retry is not routed to that build.
// Activities start only after a completion, where a start away from the
// assignment is refused, so their counter stays zero. A deployment
// revision or retry attempt is never a substitute
// (common/dynamicconfig/constants.go:1169-1173, service/frontend/workflow_handler.go:5604-5606,
// common/worker_versioning/worker_versioning.go:286-292,
// service/history/workflow/mutable_state_impl.go:3645-3680,4363-4377 and
// service/history/workflow/workflow_task_state_machine.go:644-685 @ v1.32.0).
// Unversioned and sticky starts on a run without an assignment skip the
// check. Before any check v1.32.0 refuses an unversioned start on an
// assigned run after a completion; Tokeira never offers such a task to an
// unversioned worker, and a sticky start is exempt there too.
fn legacy_start_redirect(
    state: &WorkflowState,
    stamp: Option<&crate::WorkerVersionStamp>,
    sticky_poll: bool,
    attempt: u32,
) -> LegacyStartRedirect {
    let started_build = stamp.and_then(crate::WorkerVersionStamp::assigned_build);
    let assigned = state.assigned_build_id();
    if started_build.is_none() && (assigned.is_none() || sticky_poll) {
        return LegacyStartRedirect::default();
    }
    // The comparison uses whatever build the worker reports, even an
    // opted-out one, while the retry check below uses only a versioned build.
    let reported = stamp.map_or("", |stamp| stamp.build_id.as_str());
    LegacyStartRedirect {
        counter: i64::from(
            state.previous_started_event_id == 0
                && assigned.is_some_and(|assigned| assigned.0 != reported),
        ),
        converts: attempt > 1 && state.workflow_task_build != started_build,
    }
}

impl ActivityState {
    /// The scheduled event fixes the retry limit for both Describe and backoff,
    /// even when a later edit changes the schedule-to-close timer
    /// (service/history/workflow/mutable_state_impl.go:4274-4286,6831-6841
    /// and service/history/workflow/activity.go:147-153 @ v1.32.0).
    pub fn retry_expiration(&self) -> Option<OffsetDateTime> {
        self.kept_retry_expiration.unwrap_or_else(|| {
            self.retry_policy.as_ref()?;
            self.schedule_to_close_timeout
                .filter(|timeout| timeout.is_positive())
                .map(|timeout| deadline_after(self.scheduled_at, timeout))
        })
    }

    // Capture before any edit or restore can replace the original inputs.
    // A saved absence is final too: neither options path rewrites the limit
    // (service/history/api/updateactivityoptions/api.go:280-298 and
    // service/history/workflow/activity.go:315-342 @ v1.32.0).
    fn keep_retry_expiration(&mut self) {
        if self.kept_retry_expiration.is_none() {
            self.kept_retry_expiration = Some(self.retry_expiration());
        }
    }

    // Control edits fence the old delivery. Its backlog build must not
    // leak into the replacement, even if the attempt number is unchanged:
    // v1.32.0's regenerated task reads a fresh directive
    // (service/history/transfer_queue_active_task_executor.go:276 @ v1.32.0).
    fn invalidate_offer(&mut self) {
        self.stamp += 1;
        self.worker_versioning.offered_build = None;
    }

    // A missing terminal stamp falls back to the last versioned build, never
    // to an opted-out poll or a deployment. The receipt fixes the actual
    // attempt, even when the pending queue has since changed. v1.32.0 reads
    // this from durable activity info on a timeout or cancellation, so every
    // input here is positional run state or the required receipt section,
    // never the discardable Describe observations
    // (service/history/workflow/mutable_state_impl.go:4303-4338,4455-4472,4598,4809 @ v1.32.0).
    fn transient_stamp(&self, state: &WorkflowState) -> Option<WorkerVersionStamp> {
        let build = match self.worker_versioning.assignment.as_ref()? {
            crate::ActivityBuildAssignment::Independent(build) => build,
            crate::ActivityBuildAssignment::Workflow => {
                let queue = &state
                    .activity_start_receipts
                    .get(&self.activity_id)?
                    .selected_queue;
                if queue.deployment.is_some() {
                    // A deployment poll supplies no legacy stamp. An eager
                    // start on that same queue instead reports the workflow
                    // build and no deployment (service/history/api/respondworkflowtaskcompleted/workflow_task_completed_handler.go:591-611
                    // and common/worker_versioning/worker_versioning.go:546-561 @ v1.32.0).
                    if self.worker_versioning.deployment_seen {
                        return None;
                    }
                    state.assigned_build_id()?
                } else {
                    queue.build_id.as_ref()?
                }
            }
        };
        Some(WorkerVersionStamp::versioned(build))
    }

    fn start_event(
        &self,
        identity: WorkerIdentity,
        request: Option<tokeira_types::Uuid>,
        stamp: Option<WorkerVersionStamp>,
    ) -> HistoryEventKind {
        let request_id = request.map_or_else(
            || format!("activity-start-{}-{}", self.activity_id, self.attempt),
            |id| id.to_string(),
        );
        if let Some(worker_version) = stamp {
            HistoryEventKind::ActivityTaskStartedWithVersion {
                activity_id: self.activity_id.clone(),
                scheduled_event_id: self.schedule_event_id,
                attempt: self.attempt,
                identity,
                request_id,
                last_failure: self.last_failure.clone(),
                worker_version,
                build_id_redirect_counter: 0,
            }
        } else {
            HistoryEventKind::ActivityTaskStarted {
                activity_id: self.activity_id.clone(),
                scheduled_event_id: self.schedule_event_id,
                attempt: self.attempt,
                identity,
                request_id,
                last_failure: self.last_failure.clone(),
            }
        }
    }
}

// Reapply renumbers Started. A terminal event must link to the ID in the
// new parent, and only an unanswered initiation can fail to start
// (service/history/workflow/mutable_state_impl.go:6488-6507,6533-6549 @ v1.32.0).
fn reapply_child_event(
    state: &mut WorkflowState,
    kind: &mut HistoryEventKind,
) -> Result<bool, Reject> {
    let initiated = match kind {
        HistoryEventKind::ChildWorkflowExecutionStarted {
            child_workflow_id,
            initiated_event_id,
            ..
        } => {
            // The resetter filters missing and repeated starts before mutable
            // state sees them (service/history/ndc/workflow_resetter.go:1269-1283 @ v1.32.0).
            return Ok(pending_child(state, *initiated_event_id, child_workflow_id)
                .is_some_and(|child| child.started_event_id.is_none()));
        }
        HistoryEventKind::StartChildWorkflowExecutionFailed {
            child_workflow_id,
            initiated_event_id,
            ..
        } => {
            let Some(child) = pending_child(state, *initiated_event_id, child_workflow_id) else {
                return Ok(false);
            };
            if child.started_event_id.is_some() {
                return Err(Reject::InconsistentResetChild("initiation-failed"));
            }
            *initiated_event_id
        }
        HistoryEventKind::ChildWorkflowExecutionCompleted {
            child_workflow_id,
            initiated_event_id,
            started_event_id,
            ..
        }
        | HistoryEventKind::ChildWorkflowExecutionFailed {
            child_workflow_id,
            initiated_event_id,
            started_event_id,
            ..
        }
        | HistoryEventKind::ChildWorkflowExecutionCanceled {
            child_workflow_id,
            initiated_event_id,
            started_event_id,
            ..
        }
        | HistoryEventKind::ChildWorkflowExecutionTerminated {
            child_workflow_id,
            initiated_event_id,
            started_event_id,
            ..
        }
        | HistoryEventKind::ChildWorkflowExecutionTerminatedV2 {
            child_workflow_id,
            initiated_event_id,
            started_event_id,
            ..
        }
        | HistoryEventKind::ChildWorkflowExecutionTimedOut {
            child_workflow_id,
            initiated_event_id,
            started_event_id,
            ..
        }
        | HistoryEventKind::ChildWorkflowExecutionTimedOutV2 {
            child_workflow_id,
            initiated_event_id,
            started_event_id,
            ..
        } => {
            let Some(child) = pending_child(state, *initiated_event_id, child_workflow_id) else {
                return Ok(false);
            };
            let Some(started) = child.started_event_id else {
                // Excluding the committed tail can leave just a buffered outcome.
                // Refuse before publishing any participant, using the action
                // that failed (service/history/workflow/mutable_state_impl.go:6533-6541,6581-6589,6630-6638,6677-6685,6724-6732,9046-9050
                // and common/log/tag/values.go:60-65 @ v1.32.0).
                return Err(Reject::InconsistentResetChild(match kind {
                    HistoryEventKind::ChildWorkflowExecutionCompleted { .. } => "completed",
                    HistoryEventKind::ChildWorkflowExecutionFailed { .. } => "failed",
                    HistoryEventKind::ChildWorkflowExecutionCanceled { .. } => "canceled",
                    HistoryEventKind::ChildWorkflowExecutionTerminated { .. }
                    | HistoryEventKind::ChildWorkflowExecutionTerminatedV2 { .. } => "terminated",
                    _ => "timedout",
                }));
            };
            *started_event_id = started;
            *initiated_event_id
        }
        _ => return Ok(true),
    };
    state.children.remove(&initiated);
    Ok(true)
}

/// Apply a reapplied Nexus event to the operation it names, and report whether
/// the reset run records it. Other events pass through.
///
/// The scheduled event ID finds the operation, and the request ID keeps a later
/// run of the chain from answering a copied operation at the same position. An
/// event for any other operation, or a second start, is skipped and the reset
/// goes on (`findOperationNode`, components/nexusoperations/events.go:327-359,
/// and `cherryPickHSMEvent`, service/history/ndc/workflow_resetter.go:1153-1183
/// @ v1.32.0).
///
/// `happened_at` is the original event's time, which the operation keeps. The
/// event itself is written at the reset's time, so the two differ on purpose: a
/// start-to-close timeout counts from the real start, and one that has passed
/// fires at once.
fn reapply_nexus_event(
    state: &mut WorkflowState,
    kind: &mut HistoryEventKind,
    happened_at: OffsetDateTime,
) -> bool {
    let (operation_id, scheduled_event_id) = match kind {
        HistoryEventKind::NexusOperationStarted {
            operation_id,
            scheduled_event_id,
            operation_token,
            links,
        } => {
            let Some(operation) =
                state
                    .pending_nexus_operations
                    .get_mut(operation_id)
                    .filter(|operation| {
                        operation.scheduled_event_id == *scheduled_event_id && !operation.started
                    })
            else {
                return false;
            };
            accept_nexus_start(operation, operation_token, happened_at);
            // Only the attributes are copied, and links sit outside them
            // (service/history/ndc/workflow_resetter.go:1125-1127 @ v1.32.0).
            links.clear();
            return true;
        }
        HistoryEventKind::NexusOperationCompleted {
            operation_id,
            scheduled_event_id,
            links,
            ..
        } => {
            links.clear();
            (operation_id, scheduled_event_id)
        }
        HistoryEventKind::NexusOperationFailed {
            operation_id,
            scheduled_event_id,
            ..
        }
        | HistoryEventKind::NexusOperationCanceled {
            operation_id,
            scheduled_event_id,
            ..
        }
        | HistoryEventKind::NexusOperationCanceledWithFailure {
            operation_id,
            scheduled_event_id,
            ..
        }
        | HistoryEventKind::NexusOperationTimedOut {
            operation_id,
            scheduled_event_id,
            ..
        } => (operation_id, scheduled_event_id),
        _ => return true,
    };
    // An outcome is valid with or without a start before it, and takes the
    // operation's cancellation with it
    // (components/nexusoperations/statemachine.go:298-354,409-421 @ v1.32.0).
    let pending = state
        .pending_nexus_operations
        .get(operation_id)
        .is_some_and(|operation| operation.scheduled_event_id == *scheduled_event_id);
    if pending {
        state.pending_nexus_operations.remove(operation_id);
    }
    pending
}

/// Record that the handler accepted an asynchronous start at `at`. A
/// cancellation requested before the start becomes due at the same time, and
/// its requested event ID is returned
/// (`TransitionStarted`, components/nexusoperations/statemachine.go:364-402
/// @ v1.32.0).
fn accept_nexus_start(
    operation: &mut PendingNexusOperation,
    operation_token: &str,
    at: OffsetDateTime,
) -> Option<i64> {
    operation.started = true;
    // Start-to-close runs from here (statemachine.go:161-170 @ v1.32.0).
    operation.started_at = Some(at);
    // Async acceptance completes an attempt even when the prior failure is
    // still visible (statemachine.go:91-95 @ v1.32.0).
    operation.attempt = operation.attempt.saturating_add(1);
    operation.last_attempt_complete_time = Some(at);
    operation.last_attempt_failure = None;
    operation.next_attempt_at = None;
    // The cancel path sends the handler's token back and reads no history. A
    // start without one leaves the token that is there
    // (statemachine.go:369-374 @ v1.32.0).
    if !operation_token.is_empty() {
        operation.operation_token = operation_token.to_owned();
    }
    // A cancellation requested before the start waited, unsent, for this
    // transition. Making it due here is what stops it from being lost.
    let cancellation = operation.cancellation.as_mut().filter(|cancellation| {
        cancellation.state == NexusOperationCancellationState::Unspecified
    })?;
    cancellation.state = NexusOperationCancellationState::Scheduled;
    cancellation.requested_time = Some(at);
    Some(cancellation.requested_event_id)
}

fn pending_child<'a>(
    state: &'a WorkflowState,
    id: i64,
    workflow: &WorkflowId,
) -> Option<&'a ChildWorkflowState> {
    state
        .children
        .get(&id)
        .filter(|child| child.child_workflow_id == *workflow)
}

// The legacy internal resolution carries no initiation. Never guess which
// child it means, even when only one of the matching starts is confirmed.
fn unique_child<'a>(
    state: &'a WorkflowState,
    workflow: &WorkflowId,
) -> Result<&'a ChildWorkflowState, Reject> {
    let mut matches = state
        .children
        .values()
        .filter(|child| child.child_workflow_id == *workflow);
    let child = matches
        .next()
        .ok_or_else(|| Reject::UnknownChild(workflow.clone()))?;
    if matches.next().is_some() {
        return Err(Reject::StaleChildResult);
    }
    Ok(child)
}

/// Resolve an activity-control selector against one deterministic state image.
/// `activities` is a `BTreeMap`, so type/all targeting produces stable effect
/// order without an additional sort.
fn matching_activity_ids(state: &WorkflowState, target: &ActivityControlTarget) -> Vec<String> {
    // Keyed lookup for the common single-id path; the type/all paths reuse the
    // shared `ActivityControlTarget::matches` predicate so kernel, runtime, and
    // edge all resolve the same set.
    if let ActivityControlTarget::Id(activity_id) = target {
        return if state.activities.contains_key(activity_id) {
            vec![activity_id.clone()]
        } else {
            Vec::new()
        };
    }
    state
        .activities
        .values()
        .filter(|activity| target.matches(activity))
        .map(|activity| activity.activity_id.clone())
        .collect()
}

// Both APIs write only the four numeric fields. A replacement can supply
// exclusions for validation and the response, but cannot change the activity's
// exclusions or enable retries. Internal schedules can lack a source policy
// (service/history/api/updateactivityoptions/api.go:186-212,288-291,359-373,
// service/history/workflow/activity.go:325-335 and
// service/history/workflow/mutable_state_impl.go:6770-6772 @ v1.32.0).
fn update_retry_numbers(
    current: &mut Option<tokeira_types::RetryPolicy>,
    source: Option<&tokeira_types::RetryPolicy>,
) {
    if let (Some(current), Some(source)) = (current, source) {
        current.initial_interval = source.initial_interval;
        current.maximum_interval = source.maximum_interval;
        current.backoff_coefficient = source.backoff_coefficient;
        current.maximum_attempts = source.maximum_attempts;
    }
}

// Preserve the first failure and the single-attempt exemption in
// common/retrypolicy/retry_policy.go:103-128 @ v1.32.0. History builds the
// policy from just these four fields (service/history/api/updateactivityoptions/api.go:195-200
// @ v1.32.0). A zero maximum leaves the interval uncapped.
fn validate_merged_activity_retry_policy(
    policy: &tokeira_types::RetryPolicy,
    patch: &crate::ActivityRetryPolicyPatch,
) -> Result<(), Reject> {
    if policy.maximum_attempts == 1 {
        return Ok(());
    }
    let checks = patch.interval_checks.unwrap_or_default();
    let reason = if checks.initial_mixed_signs {
        "invalid InitialInterval set on retry policy: duration has seconds and nanos with different signs"
    } else if policy.initial_interval.is_negative() {
        "invalid InitialInterval set on retry policy: negative duration"
    } else if policy.backoff_coefficient < 1.0 {
        "BackoffCoefficient cannot be less than 1 on retry policy."
    } else if checks.maximum_mixed_signs {
        "invalid MaximumInterval set on retry policy: duration has seconds and nanos with different signs"
    } else if policy.maximum_interval.is_some_and(Duration::is_negative) {
        "invalid MaximumInterval set on retry policy: negative duration"
    } else if policy
        .maximum_interval
        .is_some_and(|maximum| maximum.is_positive() && maximum < policy.initial_interval)
    {
        "MaximumInterval cannot be less than InitialInterval on retry policy."
    } else if policy.maximum_attempts > i32::MAX as u32 {
        // Options carry the original int32 bits until the merged check.
        "MaximumAttempts cannot be negative on retry policy."
    } else {
        // Only a whole replacement contributes error types to this check.
        // The base used for a field patch omits them (service/history/api/updateactivityoptions/api.go:186-212,
        // common/activityoptions/merge.go:77-122 @ v1.32.0).
        if matches!(patch.replacement, FieldChange::Set(Some(_))) {
            validate_retry_timeout_types(&policy.non_retryable_error_types)
                .map_err(Reject::InvalidActivityRetryPolicy)?;
        }
        return Ok(());
    };
    Err(Reject::InvalidActivityRetryPolicy(reason.into()))
}

/// Validate the timeout names in an enabled retry policy. Both the execution
/// validator and the workflow merge accept the canonical and shorthand names
/// except Unspecified (common/retrypolicy/retry_policy.go:130-138 @ v1.32.0,
/// enums/v1/workflow.go-helpers.pb.go:198-217 @ go.temporal.io/api v1.63.5).
pub fn validate_retry_timeout_types(excluded: &[String]) -> Result<(), String> {
    for error_type in excluded {
        if let Some(name) = error_type.strip_prefix("TemporalTimeout:")
            && !matches!(
                name,
                "StartToClose"
                    | "ScheduleToStart"
                    | "ScheduleToClose"
                    | "Heartbeat"
                    | "TIMEOUT_TYPE_START_TO_CLOSE"
                    | "TIMEOUT_TYPE_SCHEDULE_TO_START"
                    | "TIMEOUT_TYPE_SCHEDULE_TO_CLOSE"
                    | "TIMEOUT_TYPE_HEARTBEAT"
            )
        {
            return Err(format!("Invalid timeout type value: {name}."));
        }
    }
    Ok(())
}

fn apply_optional_duration_change(
    target: &mut Option<Duration>,
    change: &FieldChange<Option<Duration>>,
) {
    match change {
        FieldChange::Set(value) => *target = *value,
        FieldChange::Clear => *target = None,
        FieldChange::Unchanged => {}
    }
}

// A pending offer may already be in matching. Its stamp must fail at
// start even when only the behavior changed. Discount the workflow task's
// wait from schedule-to-start without moving the original close deadline
// (service/history/workflow/mutable_state_impl.go:9825-9856 and
// service/history/workflow/timer_sequence.go:317,351-354 @ v1.32.0).
fn refresh_pending_activities(state: &mut WorkflowState, elapsed: Duration) {
    for activity in state
        .activities
        .values_mut()
        .filter(|a| a.started_at.is_none())
    {
        activity.invalidate_offer();
        if let Some(scheduled) = &mut activity.current_attempt_scheduled_at {
            *scheduled = deadline_after(*scheduled, elapsed);
        }
    }
}

fn enqueue_activity_dispatch(builder: &mut TransitionBuilder, activity: &ActivityState) {
    builder
        .dispatch_ops
        .push(activity_dispatch(&builder.state, activity));
}

fn activity_dispatch(state: &WorkflowState, activity: &ActivityState) -> DispatchOp {
    DispatchOp::EnqueueActivityTask {
        queue: state.activity_dispatch_queue(activity),
        activity_id: activity.activity_id.clone(),
        schedule_event_id: activity.schedule_event_id,
        attempt: activity.attempt,
        dispatch_revision: state
            .versioning_info
            .as_ref()
            .map(|info| info.revision_number)
            .unwrap_or_default(),
        stamp: activity.stamp,
        // Eligibility time. Unpause/reset set `current_attempt_scheduled_at` to
        // the runtime-chosen (possibly jittered) time; anything already past
        // means immediate delivery.
        dispatch_at: activity
            .current_attempt_scheduled_at
            .unwrap_or(OffsetDateTime::UNIX_EPOCH),
        schedule_to_close_timeout: activity.schedule_to_close_timeout,
        schedule_to_start_timeout: activity.schedule_to_start_timeout,
        start_to_close_timeout: activity.start_to_close_timeout,
        heartbeat_timeout: activity.heartbeat_timeout,
        priority: merge_priority(state.priority.as_ref(), activity.priority.as_ref()),
    }
}

/// Merge a memo patch using Temporal's null-means-delete semantics.
///
/// This helper is shared by the live transition and history replay so recovery
/// cannot reconstruct a different authoritative memo from the same event log.
fn apply_memo_patch(memo: &mut Memo, patch: &MemoPatch) {
    for (key, change) in &patch.0 {
        match change {
            FieldChange::Unchanged => {}
            FieldChange::Set(value) => {
                memo.0.insert(key.clone(), value.clone());
            }
            FieldChange::Clear => {
                memo.0.remove(key);
            }
        }
    }
}

/// Merge a search-attribute patch identically on the hot and replay paths.
fn apply_search_attributes_patch(
    search_attributes: &mut SearchAttributes,
    patch: &SearchAttributesPatch,
) {
    for (key, change) in &patch.0 {
        match change {
            FieldChange::Unchanged => {}
            FieldChange::Set(value) => {
                search_attributes.0.insert(key.clone(), value.clone());
            }
            FieldChange::Clear => {
                search_attributes.0.remove(key);
            }
        }
    }
}

fn reject_if_pending_limit_reached(
    limit: Option<usize>,
    count: usize,
    cause: WorkflowTaskFailedCause,
    resource: &str,
) -> Result<(), Reject> {
    if limit.is_some_and(|limit| count >= limit) {
        let limit = limit.expect("guard establishes an enabled limit");
        return Err(Reject::InvalidCommandAttributes {
            cause,
            // Temporal reports the count before the rejected insertion.
            // Keeping that value tied to the provisional builder state makes
            // commands earlier in this same completion count, while a later
            // rejection still discards the entire candidate transition
            // (`workflow_size_checker.go` and
            // `workflow_task_completed_handler.go @ v1.31.0`).
            message: Some(format!(
                "the number of pending {resource}, {count}, has reached the per-workflow limit of \
                 {limit}"
            )),
        });
    }
    Ok(())
}

/// A command's field over its size limit terminates the workflow
/// (`checkIfPayloadSizeExceedsLimit` and `terminateWorkflow`,
/// workflow_size_checker.go:54-105 and workflow_task_completed_handler.go:
/// 1477-1491 @ v1.31.0; `workflow-task-command-limits` criteria 2.1-2.6).
/// An unmeasured field is not checked.
fn reject_if_over_limit(
    size: Option<usize>,
    limit: usize,
    cause: WorkflowTaskFailedCause,
    message: &str,
) -> Result<(), Reject> {
    if size.is_some_and(|size| size > limit) {
        return Err(Reject::CommandExceedsLimit {
            cause,
            message: message.to_owned(),
        });
    }
    Ok(())
}

/// Search attributes over the value or total limit terminate the workflow
/// with `cause` and `ValidateSize`'s messages, values in key order
/// (`common/searchattribute/validator.go:148-177 @ v1.31.0`).
fn reject_if_search_attributes_too_large(
    value_sizes: &BTreeMap<String, usize>,
    total: usize,
    limits: &WorkflowTaskCompletionLimits,
    cause: WorkflowTaskFailedCause,
) -> Result<(), Reject> {
    let value_limit = limits.search_attribute_value_size_limit;
    if let Some((name, size)) = value_sizes.iter().find(|(_, size)| **size > value_limit) {
        return Err(Reject::CommandExceedsLimit {
            cause,
            message: format!(
                "search attribute {name} value size {size} exceeds size limit {value_limit}"
            ),
        });
    }
    let total_limit = limits.search_attributes_total_size_limit;
    if total > total_limit {
        return Err(Reject::CommandExceedsLimit {
            cause,
            message: format!(
                "total size of search attributes {total} exceeds size limit {total_limit}"
            ),
        });
    }
    Ok(())
}

/// The key count is the first search attribute check v1.32.0's validator
/// makes (common/searchattribute/validator.go:79-91 @ v1.32.0). Its name and
/// type checks need the namespace registry, so the edge makes them. The
/// caller supplies the context after name inheritance.
fn reject_search_attribute_count(
    sizes: Option<&SearchAttributeSizes>,
    limits: &WorkflowTaskCompletionLimits,
    wrap: impl FnOnce(String) -> String,
) -> Result<(), Reject> {
    let limit = limits.search_attributes_keys_limit;
    match sizes {
        Some(sizes) if sizes.keys > limit => Err(Reject::InvalidCommandAttributes {
            cause: WorkflowTaskFailedCause::BadSearchAttributes,
            message: Some(wrap(format!(
                "number of search attributes {} exceeds limit {limit}",
                sizes.keys
            ))),
        }),
        _ => Ok(()),
    }
}

/// ContinueAsNew's and StartChild's input, memo and search attribute sizes, in
/// that order (workflow_task_completed_handler.go:983-1006, 1106-1129 @
/// v1.31.0).
fn reject_if_start_payloads_too_large(
    sizes: Option<&CommandPayloadSizes>,
    limits: &WorkflowTaskCompletionLimits,
    cause: WorkflowTaskFailedCause,
    input_message: &str,
    memo_message: &str,
) -> Result<(), Reject> {
    let Some(sizes) = sizes else {
        return Ok(());
    };
    reject_if_over_limit(
        sizes.payload,
        limits.blob_size_limit,
        cause.clone(),
        input_message,
    )?;
    reject_if_over_limit(
        sizes.memo,
        limits.memo_size_limit,
        cause.clone(),
        memo_message,
    )?;
    if let Some(search_attributes) = &sizes.search_attributes {
        reject_if_search_attributes_too_large(
            &search_attributes.value_sizes,
            search_attributes.total,
            limits,
            cause,
        )?;
    }
    Ok(())
}

fn evolve_auto_reset_points(
    state: &mut WorkflowState,
    worker_version: Option<&WorkflowTaskWorkerVersion>,
    deployment_version: Option<&crate::state::WorkerDeploymentVersionRef>,
    completed_event_id: i64,
    completed_at: OffsetDateTime,
) {
    let binary_checksum = worker_version
        .map(|version| version.binary_checksum.clone())
        .unwrap_or_default();
    // Worker Deployment metadata has precedence over the deprecated worker
    // stamp for this completion (`afterAddWorkflowTaskCompletedEvent`,
    // workflow_task_state_machine.go:1369-1378 @ v1.31.0).
    let build_id = deployment_version
        .map(|deployment| deployment.build_id.clone())
        .or_else(|| {
            worker_version
                .and_then(|version| version.stamp.as_ref())
                .map(|stamp| stamp.build_id.clone())
        })
        .unwrap_or_default();

    if state
        .auto_reset_points
        .iter()
        .any(|point| point.binary_checksum == binary_checksum && point.build_id == build_id)
    {
        return;
    }

    let resettable = state.children.is_empty()
        && state.pending_external_signals.is_empty()
        && state.pending_external_cancels.is_empty();
    state.auto_reset_points.push(AutoResetPoint {
        binary_checksum,
        build_id,
        run_id: state.run_id,
        first_workflow_task_completed_id: completed_event_id,
        create_time: completed_at,
        expire_time: None,
        resettable,
    });
    let overflow = state
        .auto_reset_points
        .len()
        .saturating_sub(DEFAULT_HISTORY_MAX_AUTO_RESET_POINTS);
    if overflow > 0 {
        state.auto_reset_points.drain(..overflow);
    }
}

struct NormalizedActivityCommand {
    task_queue: tokeira_types::TaskQueueName,
    schedule_to_close_timeout: Option<Duration>,
    schedule_to_start_timeout: Option<Duration>,
    start_to_close_timeout: Option<Duration>,
    heartbeat_timeout: Option<Duration>,
}

// The raw command fields stay explicit here so the single normalization seam
// cannot accidentally omit a timeout from history, state, or dispatch.
#[allow(clippy::too_many_arguments)]
fn normalize_activity_command(
    state: &WorkflowState,
    activity_id: &str,
    activity_type: &str,
    task_queue: tokeira_types::TaskQueueName,
    schedule_to_close_timeout: Option<Duration>,
    schedule_to_start_timeout: Option<Duration>,
    start_to_close_timeout: Option<Duration>,
    heartbeat_timeout: Option<Duration>,
) -> Result<NormalizedActivityCommand, Reject> {
    let run_timeout = state
        .workflow_run_timeout
        .filter(|timeout| timeout.is_positive());
    let mut schedule_to_close_timeout =
        schedule_to_close_timeout.filter(|timeout| timeout.is_positive());
    let mut schedule_to_start_timeout =
        schedule_to_start_timeout.filter(|timeout| timeout.is_positive());
    let mut start_to_close_timeout = start_to_close_timeout.filter(|timeout| timeout.is_positive());
    let mut heartbeat_timeout = heartbeat_timeout.filter(|timeout| timeout.is_positive());

    if let Some(schedule_to_close) = schedule_to_close_timeout {
        schedule_to_start_timeout = Some(
            schedule_to_start_timeout
                .map_or(schedule_to_close, |timeout| timeout.min(schedule_to_close)),
        );
        start_to_close_timeout = Some(
            start_to_close_timeout
                .map_or(schedule_to_close, |timeout| timeout.min(schedule_to_close)),
        );
    } else if start_to_close_timeout.is_some() {
        schedule_to_close_timeout = run_timeout;
        if schedule_to_start_timeout.is_none() {
            schedule_to_start_timeout = run_timeout;
        }
    } else {
        return Err(Reject::InvalidCommandAttributes {
            cause: WorkflowTaskFailedCause::BadScheduleActivityAttributes,
            message: Some(format!(
                // Embedded and standalone activities share this error (chasm/lib/activity/validator.go:192-196 @ v1.32.0).
                "a valid StartToCloseTimeout or ScheduleToCloseTimeout must be set on the activity. ActivityId={activity_id} \
                 ActivityType={activity_type}"
            )),
        });
    }

    // Temporal caps every activity window by the current run timeout after
    // deriving omitted values, then caps heartbeat by start-to-close
    // (`validateAndNormalizeTimeouts`, chasm/lib/activity/validator.go
    // @ v1.31.0). Doing it once here makes history, durable pending state,
    // dispatch, and timeout scans agree on the authoritative values.
    if let Some(run_timeout) = run_timeout {
        schedule_to_close_timeout =
            schedule_to_close_timeout.map(|timeout| timeout.min(run_timeout));
        schedule_to_start_timeout =
            schedule_to_start_timeout.map(|timeout| timeout.min(run_timeout));
        start_to_close_timeout = start_to_close_timeout.map(|timeout| timeout.min(run_timeout));
        heartbeat_timeout = heartbeat_timeout.map(|timeout| timeout.min(run_timeout));
    }
    if let Some(start_to_close) = start_to_close_timeout {
        heartbeat_timeout = heartbeat_timeout.map(|timeout| timeout.min(start_to_close));
    }

    Ok(NormalizedActivityCommand {
        // Decision: an activity built through the Rust API that names no
        // queue runs on the workflow's queue. A wire activity never reaches
        // this default, because the edge refuses a missing or empty queue as
        // v1.32.0 does (`taskQueue is not set`, `missing task queue name`;
        // chasm/lib/activity/validator.go:64-66,
        // common/tqid/task_queue_validator.go:73-147 @ v1.32.0). No Temporal
        // SDK reaches the Rust API, so the default changes no wire answer.
        task_queue: if task_queue.0.is_empty() {
            state.task_queue.clone()
        } else {
            task_queue
        },
        schedule_to_close_timeout,
        schedule_to_start_timeout,
        start_to_close_timeout,
        heartbeat_timeout,
    })
}

// Anchor timer timeouts in the same transition that records TimerStarted, so
// translation latency cannot shorten the recorded timeout
// (service/history/api/command_attr_validator.go:149-154
// and service/history/workflow/mutable_state_impl.go:5037-5056 @ v1.31.0).
fn apply_start_timer(
    builder: &mut TransitionBuilder,
    timer_id: String,
    fire_at: OffsetDateTime,
    workflow_task_completed_event_id: i64,
) -> Result<bool, Reject> {
    // A running timer's ID fails the task with the mutable state's caller
    // error. It is the last check v1.32.0 makes on the command
    // (service/history/api/respondworkflowtaskcompleted/workflow_task_completed_handler.go:778-794;
    // service/history/workflow/mutable_state_impl.go:85-86,5388-5405 @ v1.32.0).
    if builder.state.timers.contains_key(&timer_id) {
        return Err(Reject::InvalidCommandAttributes {
            cause: WorkflowTaskFailedCause::Reported(START_TIMER_DUPLICATE_ID),
            message: Some(invalid_history_action(
                "add-timer-started-event",
                &format!("TimerID: {timer_id}"),
            )),
        });
    }
    reject_nul_text(
        WorkflowTaskFailedCause::BadStartTimerAttributes,
        [("TimerId", timer_id.as_str())],
    )?;
    let started_event_id = builder.emit(HistoryEventKind::TimerStarted {
        workflow_task_completed_event_id,
        timer_id: timer_id.clone(),
        fire_at,
    });
    let timer = TimerState {
        timer_id: timer_id.clone(),
        started_event_id,
        fire_at,
    };
    builder.state.timers.insert(timer_id, timer.clone());
    builder.timer_ops.push(TimerOp::Upsert(timer));
    Ok(false)
}

/// `WORKFLOW_TASK_FAILED_CAUSE_START_TIMER_DUPLICATE_ID`, which has no named
/// variant (proto/upstream/temporal/api/enums/v1/failed_cause.proto:30).
const START_TIMER_DUPLICATE_ID: i32 = 12;

/// `WORKFLOW_TASK_FAILED_CAUSE_SCHEDULE_ACTIVITY_DUPLICATE_ID`, which has no
/// named variant (proto/upstream/temporal/api/enums/v1/failed_cause.proto:42).
const SCHEDULE_ACTIVITY_DUPLICATE_ID: i32 = 22;

/// `WORKFLOW_TASK_FAILED_CAUSE_BAD_REQUEST_CANCEL_NEXUS_OPERATION_ATTRIBUTES`,
/// which has no named variant (proto/upstream/temporal/api/enums/v1/failed_cause.proto:77).
const BAD_REQUEST_CANCEL_NEXUS_OPERATION_ATTRIBUTES: i32 = 34;

/// The mutable state's caller error: the action's log tag, then the detail
/// naming what it could not act on
/// (`createCallerError`, service/history/workflow/mutable_state_impl.go:85-86;
/// common/log/tag/values.go:41,47,52,54 @ v1.32.0).
fn invalid_history_action(action: &str, detail: &str) -> String {
    format!("invalid history builder state for action: {action}, {detail}")
}

/// A cancel request for an activity that is neither pending nor finished in
/// this task's buffered events, or whose cancel is already requested
/// (service/history/api/respondworkflowtaskcompleted/workflow_task_completed_handler.go:689-697;
/// service/history/workflow/mutable_state_impl.go:4623-4656 @ v1.32.0).
fn reject_activity_cancel_request(scheduled_event_id: i64) -> Reject {
    Reject::InvalidCommandAttributes {
        cause: WorkflowTaskFailedCause::BadRequestCancelActivityAttributes,
        message: Some(invalid_history_action(
            "add-activitytask-cancel-requested-event",
            &format!("ScheduledEventID: {scheduled_event_id}"),
        )),
    }
}

/// The causes of the four close commands. Complete and cancel have no named
/// variant, so they travel as their wire numbers (7 and 9).
fn is_close_cause(cause: &WorkflowTaskFailedCause) -> bool {
    matches!(
        cause,
        WorkflowTaskFailedCause::BadFailWorkflowExecutionAttributes
            | WorkflowTaskFailedCause::BadContinueAsNewAttributes
            | WorkflowTaskFailedCause::Reported(7 | 9)
    )
}

/// A close command with buffered events fails the task with
/// `UnhandledCommand` before its attributes are read, so the workflow sees
/// those events first. The cause has no error text
/// (service/history/api/respondworkflowtaskcompleted/workflow_task_completed_handler.go:801-803,856-858,952-954,1047-1049 @ v1.32.0).
fn reject_close_with_buffered_events(builder: &TransitionBuilder) -> Result<(), Reject> {
    if builder.state.buffered_events.is_empty() {
        return Ok(());
    }
    Err(Reject::InvalidCommandAttributes {
        cause: WorkflowTaskFailedCause::UnhandledCommand,
        message: None,
    })
}

fn apply_workflow_command(
    builder: &mut TransitionBuilder,
    command: WorkflowCommand,
    sizes: Option<&CommandPayloadSizes>,
    workflow_task_completed_event_id: i64,
    cron_continuation: Option<&CronContinuation>,
    retry_continuation: Option<&RetryContinuation>,
    limits: &WorkflowTaskCompletionLimits,
) -> Result<bool, Reject> {
    let (command, requested_backoff) = match command {
        WorkflowCommand::ContinueAsNewWithBackoff { command, backoff } => (*command, Some(backoff)),
        command => (command, None),
    };
    match command {
        WorkflowCommand::ScheduleActivity {
            activity_id,
            activity_type,
            task_queue,
            input,
            header,
            request_eager_execution: _,
            use_workflow_build_id,
            retry_policy,
            deployment,
            build_id,
            schedule_to_close_timeout,
            schedule_to_start_timeout,
            start_to_close_timeout,
            heartbeat_timeout,
            priority,
        } => {
            // Attribute validation checks the queue first
            // (`ValidateActivityScheduleAttributes`,
            // service/history/api/command_attr_validator.go:117-127 @ v1.32.0).
            reject_reserved_activity_task_queue(&builder.state, &task_queue.0)?;
            let normalized = normalize_activity_command(
                &builder.state,
                &activity_id,
                &activity_type,
                task_queue,
                schedule_to_close_timeout,
                schedule_to_start_timeout,
                start_to_close_timeout,
                heartbeat_timeout,
            )?;
            let task_queue = normalized.task_queue;
            let schedule_to_close_timeout = normalized.schedule_to_close_timeout;
            let schedule_to_start_timeout = normalized.schedule_to_start_timeout;
            let start_to_close_timeout = normalized.start_to_close_timeout;
            let heartbeat_timeout = normalized.heartbeat_timeout;
            // The input after attribute validation, before the pending count
            // (workflow_task_completed_handler.go:472-481 @ v1.31.0).
            reject_if_over_limit(
                sizes.and_then(|sizes| sizes.payload),
                limits.blob_size_limit,
                WorkflowTaskFailedCause::BadScheduleActivityAttributes,
                "ScheduleActivityTaskCommandAttributes.Input exceeds size limit.",
            )?;
            reject_if_pending_limit_reached(
                limits.pending_activities,
                builder.state.activities.len(),
                WorkflowTaskFailedCause::PendingActivitiesLimitExceeded,
                "activities",
            )?;
            // v1.32.0 finds a duplicate ID only when it adds the scheduled
            // event, after the input size and the pending limit, and fails
            // the task with the mutable state's caller error
            // (service/history/api/respondworkflowtaskcompleted/workflow_task_completed_handler.go:513-559;
            // service/history/workflow/mutable_state_impl.go:85-86,4195-4211 @ v1.32.0).
            if builder.state.activities.contains_key(&activity_id) {
                return Err(Reject::InvalidCommandAttributes {
                    cause: WorkflowTaskFailedCause::Reported(SCHEDULE_ACTIVITY_DUPLICATE_ID),
                    message: Some(invalid_history_action(
                        "add-activitytask-scheduled-event",
                        &format!("ActivityID: {activity_id}"),
                    )),
                });
            }
            // Adding the event is the last check v1.32.0 makes on the command.
            reject_nul_text(
                WorkflowTaskFailedCause::BadScheduleActivityAttributes,
                [
                    ("TaskQueue", task_queue.0.as_str()),
                    ("ActivityId", activity_id.as_str()),
                    ("ActivityType", activity_type.as_str()),
                ],
            )?;

            let schedule_event_id = builder.emit(HistoryEventKind::ActivityTaskScheduled {
                use_workflow_build_id,
                workflow_task_completed_event_id,
                activity_id: activity_id.clone(),
                activity_type: activity_type.clone(),
                task_queue: task_queue.clone(),
                input,
                header,
                retry_policy: retry_policy.clone(),
                schedule_to_close_timeout,
                schedule_to_start_timeout,
                start_to_close_timeout,
                heartbeat_timeout,
                priority: priority.clone(),
            });

            let activity = ActivityState {
                last_attempt_complete_time: None,
                cancel_requested: false,
                pause_request_id: String::new(),
                activity_reset: false,
                reset_heartbeats: false,
                started_identity: None,
                worker_versioning: crate::state::ActivityVersioning::scheduled(
                    use_workflow_build_id,
                    builder.state.assigned_build_id().is_some(),
                ),
                retry_last_worker_identity: None,
                activity_id: activity_id.clone(),
                activity_type,
                schedule_event_id,
                task_queue,
                deployment: deployment.or_else(|| builder.state.deployment.clone()),
                build_id: build_id.or_else(|| {
                    builder
                        .state
                        .scheduled_activity_build_id(use_workflow_build_id)
                }),
                // The scheduled event above is the input's and header's only
                // store, as in v1.31.0 (`activity-inputs-from-history`).
                retired_input: RetiredField::default(),
                retired_header: RetiredField::default(),
                attempt: 1,
                retry_policy: retry_policy.clone(),
                schedule_to_close_timeout,
                schedule_to_start_timeout,
                start_to_close_timeout,
                heartbeat_timeout,
                scheduled_at: builder.now,
                kept_retry_expiration: None,
                current_attempt_scheduled_at: Some(builder.now),
                started_at: None,
                started_event_id: None,
                last_failure: None,
                heartbeat_details: None,
                pause_info: None,
                stamp: 0,
                priority,
                last_heartbeat_at: None,
            };
            builder
                .state
                .activities
                .insert(activity_id.clone(), activity.clone());
            builder
                .activity_ops
                .push(ActivityOp::Upsert(activity.clone()));
            // Paused runs suppress generation; unpause re-enqueues pending work
            // (workflow_task_completed_handler.go:504-509 @ v1.31.0).
            if builder.state.status != ExecutionStatus::Paused {
                enqueue_activity_dispatch(builder, &activity);
            }
            Ok(false)
        }
        WorkflowCommand::StartTimer { timer_id, fire_at } => {
            apply_start_timer(builder, timer_id, fire_at, workflow_task_completed_event_id)
        }
        WorkflowCommand::StartTimerWithTimeout { timer_id, timeout } => apply_start_timer(
            builder,
            timer_id,
            deadline_after(builder.now, timeout),
            workflow_task_completed_event_id,
        ),
        WorkflowCommand::UpsertMemo(memo) => {
            builder.state.memo = memo;
            Ok(false)
        }
        WorkflowCommand::UpsertSearchAttributes(search_attributes) => {
            builder.state.search_attributes = search_attributes;
            Ok(false)
        }
        WorkflowCommand::UpsertMemoPatch(patch) => {
            // The upserted fields, then the merged memo
            // (workflow_task_completed_handler.go:1292-1311 @ v1.31.0).
            if let Some(upserted) = sizes.and_then(|sizes| sizes.upserted_fields.as_ref()) {
                reject_if_over_limit(
                    Some(upserted.fields_size),
                    limits.blob_size_limit,
                    WorkflowTaskFailedCause::BadModifyWorkflowPropertiesAttributes,
                    "ModifyWorkflowPropertiesCommandAttributes exceeds size limit.",
                )?;
                reject_if_over_limit(
                    Some(crate::payload_size::merged_memo_encoded_len(
                        &builder.state.memo,
                        &patch,
                        &upserted.set_fields,
                    )),
                    limits.memo_size_limit,
                    WorkflowTaskFailedCause::BadModifyWorkflowPropertiesAttributes,
                    "ModifyWorkflowPropertiesCommandAttributes. Memo exceeds size limit.",
                )?;
            }
            builder.emit(HistoryEventKind::WorkflowPropertiesModified {
                workflow_task_completed_event_id,
                patch: patch.clone(),
            });
            apply_memo_patch(&mut builder.state.memo, &patch);
            Ok(false)
        }
        WorkflowCommand::UpsertSearchAttributesPatch(patch) => {
            // A missing mapping fails the task before the key count is checked.
            // The edge resolves both before a size error here can terminate the run
            // (service/history/api/respondworkflowtaskcompleted/workflow_task_completed_handler.go:1328-1376
            // and common/searchattribute/mapper.go:186-215 @ v1.32.0).
            if let Some(upserted) = sizes.and_then(|sizes| sizes.upserted_fields.as_ref()) {
                reject_if_over_limit(
                    Some(upserted.fields_size),
                    limits.blob_size_limit,
                    WorkflowTaskFailedCause::BadSearchAttributes,
                    "UpsertWorkflowSearchAttributesCommandAttributes exceeds size limit.",
                )?;
                let (value_sizes, total) = crate::payload_size::merged_search_attribute_sizes(
                    &builder.state.search_attributes,
                    &patch,
                    &upserted.set_fields,
                );
                reject_if_search_attributes_too_large(
                    &value_sizes,
                    total,
                    limits,
                    WorkflowTaskFailedCause::BadSearchAttributes,
                )?;
            }
            // The size checks are the last v1.32.0 makes before the upsert
            // event. Upsert gives the validator's message without a wrapper
            // (service/history/api/command_attr_validator.go:355-366 and
            // workflow_task_completed_handler.go:1354-1376 @ v1.32.0).
            reject_nul_search_values(
                patch.0.iter().filter_map(|(name, change)| match change {
                    FieldChange::Set(value) => Some((name, value)),
                    FieldChange::Clear | FieldChange::Unchanged => None,
                }),
                std::convert::identity,
            )?;
            builder.emit(HistoryEventKind::UpsertWorkflowSearchAttributes {
                workflow_task_completed_event_id,
                patch: patch.clone(),
            });
            apply_search_attributes_patch(&mut builder.state.search_attributes, &patch);
            Ok(false)
        }
        WorkflowCommand::InvalidDuration {
            cause,
            mut message,
            workflow_type,
            task_queue,
        } => {
            // The task queue comes first in `1.32.0`'s activity validation, ahead
            // of the retry policy and the timeouts this command reports
            // (`ValidateAndNormalizeEmbeddedActivity`,
            // chasm/lib/activity/validator.go:54-79 @ v1.32.0).
            if cause == WorkflowTaskFailedCause::BadScheduleActivityAttributes {
                reject_reserved_activity_task_queue(&builder.state, &task_queue)?;
            }
            if cause == WorkflowTaskFailedCause::BadContinueAsNewAttributes {
                reject_close_with_buffered_events(builder)?;
                let workflow_type = if workflow_type.is_empty() {
                    &builder.state.workflow_type.0
                } else {
                    &workflow_type
                };
                let task_queue = if task_queue.is_empty() {
                    &builder.state.task_queue.0
                } else {
                    &task_queue
                };
                // The wrapper supplies its own punctuation after the fault
                // (service/history/api/command_attr_validator.go:402-432 @ v1.32.0).
                if message.ends_with('.') {
                    message.pop();
                }
                message.push_str(&format!(
                    ". WorkflowType={workflow_type} TaskQueue={}",
                    task_queue_message_text(task_queue)
                ));
            }
            Err(Reject::InvalidCommandAttributes {
                cause,
                message: Some(message),
            })
        }
        WorkflowCommand::ContinueAsNewWithBackoff { .. } => Err(Reject::InvalidCommandAttributes {
            cause: WorkflowTaskFailedCause::BadContinueAsNewAttributes,
            message: Some("nested continue-as-new timing envelope".to_owned()),
        }),
        // Nothing is committed: the edge maps this to the registry's answer,
        // as history returns the lookup error before persisting anything
        // (service/history/api/respondworkflowtaskcompleted/api.go:442-451 @ v1.32.0).
        WorkflowCommand::UnresolvedTargetNamespace { refusal } => {
            Err(Reject::TargetNamespaceRefused(refusal))
        }
        WorkflowCommand::MissingAttributes { cause, message } => {
            if is_close_cause(&cause) {
                reject_close_with_buffered_events(builder)?;
            }
            Err(Reject::InvalidCommandAttributes {
                cause,
                message: Some(message),
            })
        }
        // The transition refuses this before any command. Later in the list it
        // stands for a message, and the commands before it may refuse first.
        WorkflowCommand::RefusedOnReceipt { message, .. } => Err(Reject::RefusedOnReceipt(message)),
        WorkflowCommand::InvalidNexusOperation { refusal } => {
            let message = match refusal {
                crate::NexusCommandRefusal::Disabled(message) => {
                    return Err(Reject::NexusOperationDisabled(message));
                }
                crate::NexusCommandRefusal::Attributes(message) => message,
                crate::NexusCommandRefusal::Header(message) => {
                    // Only ordinary headers follow the input limit. A system header
                    // fails before decoding (components/nexusoperations/workflow/commands.go:55-62,154-181 @ v1.32.0).
                    reject_if_over_limit(
                        sizes.and_then(|sizes| sizes.payload),
                        limits.blob_size_limit,
                        WorkflowTaskFailedCause::BadScheduleNexusOperationAttributes,
                        "ScheduleNexusOperationCommandAttributes.Input exceeds size limit",
                    )?;
                    message
                }
            };
            Err(Reject::InvalidCommandAttributes {
                cause: WorkflowTaskFailedCause::BadScheduleNexusOperationAttributes,
                message: Some(message),
            })
        }
        WorkflowCommand::InvalidSearchAttributes { message } => {
            Err(Reject::InvalidCommandAttributes {
                cause: WorkflowTaskFailedCause::BadSearchAttributes,
                message: Some(message),
            })
        }
        WorkflowCommand::RecordMarker {
            marker_name,
            details,
            failure,
            header,
        } => {
            // An empty marker name FAILS THE WORKFLOW TASK with
            // BadRecordMarkerAttributes (`ValidateRecordMarkerAttributes`,
            // command_attr_validator.go:194-211 @ v1.31.0); the corpus asserts
            // the rendered wire message verbatim
            // (tests/workflow_failures_test.go:373 @ v1.31.0).
            if marker_name.is_empty() {
                return Err(Reject::InvalidCommandAttributes {
                    cause: WorkflowTaskFailedCause::BadRecordMarkerAttributes,
                    message: Some("MarkerName is not set on RecordMarkerCommand.".to_string()),
                });
            }
            reject_if_over_limit(
                sizes.and_then(|sizes| sizes.payload),
                limits.blob_size_limit,
                WorkflowTaskFailedCause::BadRecordMarkerAttributes,
                "RecordMarkerCommandAttributes.Details exceeds size limit.",
            )?;
            builder.emit(HistoryEventKind::MarkerRecorded {
                workflow_task_completed_event_id,
                marker_name,
                details,
                failure,
                header,
            });
            Ok(false)
        }
        WorkflowCommand::CompleteWorkflow { result } => {
            // A close command with buffered events is an UnhandledCommand:
            // the workflow must observe the buffered events before closing
            // (`hasBufferedEventsOrMessages` guards in the close handlers,
            // workflow_task_completed_handler.go @ v1.31.0). No causeErr —
            // the API layer renders the bare cause name, and the corpus
            // asserts err.Error() == "UnhandledCommand".
            if !builder.state.buffered_events.is_empty() {
                return Err(Reject::InvalidCommandAttributes {
                    cause: WorkflowTaskFailedCause::UnhandledCommand,
                    message: None,
                });
            }
            // v1.31.0 reports an oversized result with
            // BAD_SCHEDULE_ACTIVITY_ATTRIBUTES
            // (workflow_task_completed_handler.go:705-711 @ v1.31.0).
            reject_if_over_limit(
                sizes.and_then(|sizes| sizes.payload),
                limits.blob_size_limit,
                WorkflowTaskFailedCause::BadScheduleActivityAttributes,
                "CompleteWorkflowExecutionCommandAttributes.Result exceeds size limit.",
            )?;
            // A cron run closes with its REAL outcome carrying the successor
            // run id (`WorkflowExecutionCompleted.NewExecutionRunId`), NOT a
            // ContinueAsNew — the successor is a separate run the runtime starts
            // post-commit (workflow_task_completed_handler.go:730-738 @ v1.31.0).
            builder.state.close_result = Some(result.clone());
            builder.emit(HistoryEventKind::WorkflowExecutionCompleted {
                workflow_task_completed_event_id,
                result,
                new_execution_run_id: cron_continuation.map(|cron| cron.new_run_id),
            });
            builder.close(ExecutionStatus::Completed);
            builder.apply_parent_close_policy();
            Ok(true)
        }
        WorkflowCommand::FailWorkflow { failure } => {
            // A close command with buffered events is an UnhandledCommand:
            // the workflow must observe the buffered events before closing
            // (`hasBufferedEventsOrMessages` guards in the close handlers,
            // workflow_task_completed_handler.go @ v1.31.0). No causeErr —
            // the API layer renders the bare cause name, and the corpus
            // asserts err.Error() == "UnhandledCommand".
            if !builder.state.buffered_events.is_empty() {
                return Err(Reject::InvalidCommandAttributes {
                    cause: WorkflowTaskFailedCause::UnhandledCommand,
                    message: None,
                });
            }
            reject_if_over_limit(
                sizes.and_then(|sizes| sizes.payload),
                limits.blob_size_limit,
                WorkflowTaskFailedCause::BadFailWorkflowExecutionAttributes,
                "FailWorkflowExecutionCommandAttributes.Failure exceeds size limit.",
            )?;
            builder.state.close_failure = Some(failure.clone());
            let attempt = builder.state.attempt;
            // Precedence is resolved in the runtime, which supplies at most one
            // of {retry_continuation, cron_continuation} for a FailWorkflow —
            // retry is evaluated before cron (`retry.go @ v1.31.0`). A declined
            // retry can still select cron, retaining that retry state. The kernel
            // only records the already-decided outcome so replay reconstructs the
            // same close deterministically (retry evaluation is wall-clock- and
            // policy-dependent, hence a runtime concern, not pure kernel logic).
            if let Some(retry) = retry_continuation {
                // Binding new_execution_run_id to the retry outcome is what makes
                // a Failed close chase its successor: FixFollowEvents and the
                // runtime successor-start both key off this field (Req 1.2/2.2).
                let (retry_state, new_execution_run_id) = match retry {
                    RetryContinuation::Retry { new_run_id } => {
                        (RetryState::InProgress, Some(*new_run_id))
                    }
                    RetryContinuation::Terminal { retry_state } => (retry_state.clone(), None),
                };
                builder.emit(HistoryEventKind::WorkflowExecutionFailed {
                    workflow_task_completed_event_id,
                    failure,
                    retry_state,
                    attempt,
                    new_execution_run_id,
                });
                builder.close(ExecutionStatus::Failed);
            } else if let Some(cron) = cron_continuation {
                // A failed cron run closes as WorkflowExecutionFailed carrying the
                // successor run id (NOT ContinueAsNew); the runtime prepares a paired
                // successor carrying this failure as its
                // continued_failure + the last SUCCESSFUL completion result
                // (workflow_task_completed_handler.go:788,handleCron @ v1.31.0;
                // TestCronWorkflowCompletionStates case 3 reads both).
                builder.state.close_failure = Some(failure.clone());
                builder.emit(HistoryEventKind::WorkflowExecutionFailed {
                    workflow_task_completed_event_id,
                    failure,
                    retry_state: cron.failure_retry_state.clone(),
                    attempt,
                    new_execution_run_id: Some(cron.new_run_id),
                });
                builder.close(ExecutionStatus::Failed);
            } else {
                // Terminal failure with neither retry nor cron. A run with a
                // retry policy but no runtime-supplied continuation is
                // unreachable once the runtime wires retry evaluation; the
                // conservative InProgress mapping is preserved for any caller
                // that omits the continuation rather than silently dropping it.
                let retry_state = if builder.state.retry_policy.is_some() {
                    RetryState::InProgress
                } else {
                    RetryState::RetryPolicyNotSet
                };
                builder.emit(HistoryEventKind::WorkflowExecutionFailed {
                    workflow_task_completed_event_id,
                    failure,
                    retry_state,
                    attempt,
                    new_execution_run_id: None,
                });
                builder.close(ExecutionStatus::Failed);
            }
            builder.apply_parent_close_policy();
            Ok(true)
        }
        WorkflowCommand::ContinueAsNew {
            inherit_build_id,
            new_run_id,
            workflow_type,
            task_queue,
            input,
            memo,
            search_attributes,
            // The execution timeout is always inherited from the chain, never
            // taken from the command (v1.31.0's ContinueAsNew has no such field).
            workflow_execution_timeout: _,
            workflow_run_timeout,
            workflow_task_timeout,
            retry_policy,
            header,
            initial_versioning_behavior,
            successor_versioning_info,
        } => {
            // A close command with buffered events is an UnhandledCommand:
            // the workflow must observe the buffered events before closing
            // (`hasBufferedEventsOrMessages` guards in the close handlers,
            // workflow_task_completed_handler.go @ v1.31.0). No causeErr —
            // the API layer renders the bare cause name, and the corpus
            // asserts err.Error() == "UnhandledCommand".
            if !builder.state.buffered_events.is_empty() {
                return Err(Reject::InvalidCommandAttributes {
                    cause: WorkflowTaskFailedCause::UnhandledCommand,
                    message: None,
                });
            }
            // Inherit task queue / workflow type from the current run when the
            // command omits them (v1.31.0 ValidateContinueAsNewWorkflow
            // ExecutionAttributes, command_attr_validator.go:397-430).
            let task_queue = if task_queue.0.is_empty() {
                builder.state.task_queue.clone()
            } else {
                task_queue
            };
            let workflow_type = if workflow_type.0.is_empty() {
                builder.state.workflow_type.clone()
            } else {
                workflow_type
            };
            // The workflow EXECUTION timeout is fixed at the chain's first run
            // and always inherited — v1.31.0's ContinueAsNew command carries no
            // execution-timeout field, so the deadline spans the whole
            // continue-as-new chain (anchored on first_run_started_at). Without
            // this the successor loses the deadline and the chain never times
            // out (TestContinueAsNewRunExecutionTimeout).
            let workflow_execution_timeout = builder.state.workflow_execution_timeout;
            // A CaN successor may not target a queue reserved for a per-namespace
            // system worker, unless the run's own queue is reserved too: v1.32.0
            // passes the run's queue as the parent, and a reserved parent may name
            // a reserved target (`NormalizeAndValidateUserDefined`,
            // service/history/api/command_attr_validator.go:418-421;
            // `CheckInternalPerNsTaskQueueAllowed`,
            // common/primitives/task_queues.go:57-72 @ v1.32.0;
            // TestContinueAsNewWithInternalTaskQueue_Blocked). Without the
            // exemption a run on a reserved queue, which inherits that queue when
            // the command names none, could never continue. The refusal fails the
            // WFT with BAD_CONTINUE_AS_NEW_ATTRIBUTES and v1.32.0's text, which
            // prints the task queue as protobuf text.
            if is_internal_per_ns_task_queue(&task_queue.0)
                && !is_internal_per_ns_task_queue(&builder.state.task_queue.0)
            {
                return Err(Reject::InvalidCommandAttributes {
                    cause: WorkflowTaskFailedCause::BadContinueAsNewAttributes,
                    message: Some(format!(
                        "error validating ContinueAsNewWorkflowExecutionCommand TaskQueue: {}. \
                         WorkflowType={} TaskQueue={}",
                        internal_per_ns_task_queue_refusal(
                            &task_queue.0,
                            &builder.state.task_queue.0
                        ),
                        workflow_type.0,
                        task_queue_message_text(&task_queue.0)
                    )),
                });
            }
            // The wrapper names the normalized queue and inherited type
            // (service/history/api/command_attr_validator.go:402-452 @ v1.32.0).
            let search_context = |message: String| {
                format!(
                    "invalid SearchAttributes on ContinueAsNewWorkflowExecutionCommand: \
                     {}. WorkflowType={} TaskQueue={}",
                    message.trim_end_matches('.'),
                    workflow_type.0,
                    task_queue_message_text(&task_queue.0)
                )
            };
            reject_search_attribute_count(
                sizes.and_then(|sizes| sizes.search_attributes.as_ref()),
                limits,
                search_context,
            )?;
            // Validation follows queue defaulting and precedes payload limits,
            // even when an override would suppress the requested inheritance
            // (service/history/api/respondworkflowtaskcompleted/workflow_task_completed_handler.go:1081-1087,1203-1214 @ v1.32.0).
            if inherit_build_id
                && builder.state.assigned_build_id().is_none()
                && !task_queue.0.is_empty()
                && task_queue != builder.state.task_queue
            {
                return Err(Reject::InvalidCommandAttributes {
                    cause: WorkflowTaskFailedCause::BadContinueAsNewAttributes,
                    message: Some("ContinueAsNew with UseCompatibleVersion cannot run on different task queue.".into()),
                });
            }
            reject_if_start_payloads_too_large(
                sizes,
                limits,
                WorkflowTaskFailedCause::BadContinueAsNewAttributes,
                "ContinueAsNewWorkflowExecutionCommandAttributes. Input exceeds size limit.",
                "ContinueAsNewWorkflowExecutionCommandAttributes. Memo exceeds size limit.",
            )?;
            // The size checks are the last v1.32.0 makes before the
            // continued-as-new event (workflow_task_completed_handler.go:1091-1114 @ v1.32.0).
            reject_nul_search_values(&search_attributes.0, search_context)?;
            reject_nul_text(
                WorkflowTaskFailedCause::BadContinueAsNewAttributes,
                [
                    ("WorkflowType", workflow_type.0.as_str()),
                    ("TaskQueue", task_queue.0.as_str()),
                ],
            )?;
            // The close event records the requested delay verbatim. The runtime
            // applies continue_as_new_successor_backoff when it constructs the successor,
            // keeping public history distinct from throttled task dispatch
            // (service/history/historybuilder/event_factory.go:491 and
            // service/history/workflow/mutable_state_impl.go:2786 @ v1.32.0).
            let backoff_start_interval = requested_backoff;
            builder.emit(HistoryEventKind::WorkflowExecutionContinuedAsNew {
                inherit_build_id,
                workflow_task_completed_event_id,
                new_run_id,
                workflow_type,
                task_queue,
                input,
                memo,
                search_attributes,
                workflow_execution_timeout,
                workflow_run_timeout,
                workflow_task_timeout,
                retry_policy: retry_policy
                    .clone()
                    .or_else(|| builder.state.retry_policy.clone()),
                initiator: ContinueAsNewInitiator::Workflow,
                failure: None,
                last_completion_result: None,
                backoff_start_interval,
                cron_schedule: None,
                header,
                initial_versioning_behavior,
                successor_versioning_info,
            });
            builder.close(ExecutionStatus::ContinuedAsNew);
            builder.apply_parent_close_policy();
            Ok(true)
        }
        WorkflowCommand::CancelWorkflow { details } => {
            // A close command with buffered events is an UnhandledCommand:
            // the workflow must observe the buffered events before closing
            // (`hasBufferedEventsOrMessages` guards in the close handlers,
            // workflow_task_completed_handler.go @ v1.31.0). No causeErr —
            // the API layer renders the bare cause name, and the corpus
            // asserts err.Error() == "UnhandledCommand".
            if !builder.state.buffered_events.is_empty() {
                return Err(Reject::InvalidCommandAttributes {
                    cause: WorkflowTaskFailedCause::UnhandledCommand,
                    message: None,
                });
            }
            builder.emit(HistoryEventKind::WorkflowExecutionCanceled {
                workflow_task_completed_event_id,
                details,
            });
            builder.close(ExecutionStatus::Cancelled);
            builder.apply_parent_close_policy();
            Ok(true)
        }
        WorkflowCommand::RequestCancelActivity { scheduled_event_id } => {
            // Keyed by scheduled_event_id — the proto command's only field
            // (kernel raise K4). Invalid requests FAIL THE WORKFLOW TASK
            // (`handleCommandRequestCancelActivity`,
            // workflow_task_completed_handler.go:626-668 @ v1.31.0), never
            // reject the completion.
            let target = builder
                .state
                .activities
                .values()
                .find(|activity| activity.schedule_event_id == scheduled_event_id)
                .cloned();
            let Some(activity) = target else {
                // The activity may have finished while this WFT ran — its
                // terminal event is buffered. v1.31.0 still records the
                // CancelRequested event and takes no further action
                // (`AddActivityTaskCancelRequestedEvent`,
                // mutable_state_impl.go:4364-4376 @ v1.31.0).
                if builder.state.buffered_events.iter().any(|buffered| {
                    activity_finish_scheduled_event_id(&buffered.kind) == Some(scheduled_event_id)
                }) {
                    builder.emit(HistoryEventKind::ActivityTaskCancelRequested {
                        workflow_task_completed_event_id,
                        activity_id: String::new(),
                        scheduled_event_id,
                    });
                    return Ok(false);
                }
                return Err(reject_activity_cancel_request(scheduled_event_id));
            };
            // Duplicate cancellation is a caller error too
            // (service/history/workflow/mutable_state_impl.go:4646-4655 @ v1.32.0).
            if activity.cancel_requested {
                return Err(reject_activity_cancel_request(scheduled_event_id));
            }
            builder.emit(HistoryEventKind::ActivityTaskCancelRequested {
                workflow_task_completed_event_id,
                activity_id: activity.activity_id.clone(),
                scheduled_event_id,
            });
            if activity.started_event_id.is_some() {
                // Started: set the durable cancel bit; the worker learns via
                // its next heartbeat response and resolves cooperatively
                // (`ai.CancelRequested = true` in
                // ApplyActivityTaskCancelRequestedEvent @ v1.31.0).
                let snapshot = {
                    let activity = builder
                        .state
                        .activities
                        .get_mut(&activity.activity_id)
                        .expect("activity present: found by scheduled_event_id above");
                    activity.cancel_requested = true;
                    activity.clone()
                };
                builder.activity_ops.push(ActivityOp::Upsert(snapshot));
            } else {
                // Not started: cancel immediately with the canonical details
                // payload and wake the workflow
                // (workflow_task_completed_handler.go:651-665; the constant
                // `activityCancellationMsgActivityNotStarted` at :48
                // @ v1.31.0). Command-generated inline event — never buffered
                // (the completing WFT already cleared its pending task).
                builder.emit(HistoryEventKind::ActivityTaskCanceled {
                    activity_id: activity.activity_id.clone(),
                    scheduled_event_id,
                    started_event_id: 0,
                    identity: None,
                    details: Some(activity_id_not_started_details()),
                });
                builder.state.activities.remove(&activity.activity_id);
                builder.activity_ops.push(ActivityOp::Delete {
                    activity_id: activity.activity_id.clone(),
                });
                if builder.state.is_open() && builder.state.pending_workflow_task.is_none() {
                    builder.schedule_workflow_task();
                }
            }
            Ok(false)
        }
        WorkflowCommand::CancelTimer { timer_id } => {
            if let Some(timer) = builder.state.timers.get(&timer_id) {
                let started_event_id = timer.started_event_id;
                builder.emit(HistoryEventKind::TimerCanceled {
                    workflow_task_completed_event_id,
                    timer_id: timer_id.clone(),
                    started_event_id,
                });
                builder.state.timers.remove(&timer_id);
                builder.timer_ops.push(TimerOp::Delete { timer_id });
                return Ok(false);
            }
            // The timer may have fired DURING this started WFT — its fired
            // event is buffered. v1.31.0 lets the cancel win: the buffered
            // TimerFired is deleted and only TimerCanceled reaches history
            // (`GetAndRemoveTimerFireEvent` in `AddTimerCanceledEvent`,
            // mutable_state_impl.go @ v1.31.0). The timer itself already left
            // durable state when it fired.
            if let Some(position) = builder.state.buffered_events.iter().position(|buffered| {
                matches!(
                    &buffered.kind,
                    HistoryEventKind::TimerFired { timer_id: fired, .. } if *fired == timer_id
                )
            }) {
                let removed = builder.state.buffered_events.remove(position);
                let HistoryEventKind::TimerFired {
                    started_event_id, ..
                } = removed.kind
                else {
                    unreachable!("position matched a TimerFired event");
                };
                builder.emit(HistoryEventKind::TimerCanceled {
                    workflow_task_completed_event_id,
                    timer_id: timer_id.clone(),
                    started_event_id,
                });
                return Ok(false);
            }
            // Neither running nor fired-and-buffered: v1.32.0 fails the
            // workflow task, not the completion call, with the mutable
            // state's caller error. A timer ID holding NUL always lands here,
            // as no stored timer can hold one
            // (service/history/api/respondworkflowtaskcompleted/workflow_task_completed_handler.go:922-946,
            // service/history/workflow/mutable_state_impl.go:85-86,5477-5501 @ v1.32.0).
            Err(Reject::InvalidCommandAttributes {
                cause: WorkflowTaskFailedCause::BadCancelTimerAttributes,
                message: Some(invalid_history_action(
                    "add-timer-canceled-event",
                    &format!("TimerID: {timer_id}"),
                )),
            })
        }
        WorkflowCommand::RequestNewWorkflowTask => {
            if builder.state.pending_workflow_task.is_none() && builder.state.is_open() {
                builder.schedule_workflow_task();
            }
            Ok(false)
        }
        WorkflowCommand::StartChildWorkflow {
            inherit_build_id,
            child_workflow_id,
            namespace_id,
            namespace,
            workflow_type,
            task_queue,
            input,
            header,
            memo,
            search_attributes,
            workflow_execution_timeout,
            workflow_run_timeout,
            workflow_task_timeout,
            retry_policy,
            cron_schedule,
            parent_close_policy,
            reuse_policy,
            priority,
            versioning_override,
        } => {
            // A child's search attributes precede queue normalization
            // (service/history/api/command_attr_validator.go:529-546 @ v1.32.0).
            let search_context = |message: String| {
                format!(
                    "invalid SearchAttributes on StartChildWorkflowCommand: {}. \
                     WorkflowId={} WorkflowType={} Namespace={}",
                    message.trim_end_matches('.'),
                    child_workflow_id.0,
                    workflow_type.0,
                    namespace.as_deref().unwrap_or_default()
                )
            };
            reject_search_attribute_count(
                sizes.and_then(|sizes| sizes.search_attributes.as_ref()),
                limits,
                search_context,
            )?;
            // Both failures belong to the task. A priority fault precedes
            // even an unrepresentable queue (service/history/api/
            // command_attr_validator.go:529-546 @ v1.32.0).
            if let Some(priority) = &priority
                && let Err(message) = priority.validate()
            {
                return Err(Reject::InvalidCommandAttributes {
                    cause: WorkflowTaskFailedCause::BadStartChildExecutionAttributes,
                    message: Some(message.to_owned()),
                });
            }
            // Inherit parent's task queue when the child's is empty,
            // matching Temporal's NormalizeAndValidateUserDefined behavior.
            let task_queue = if task_queue.0.is_empty() {
                builder.state.task_queue.clone()
            } else {
                task_queue
            };
            // A child may not target a queue reserved for a per-namespace system
            // worker, unless the parent's own queue is reserved too: v1.32.0 passes
            // the parent's queue, and a reserved parent may name a reserved target
            // (`NormalizeAndValidateUserDefined`,
            // service/history/api/command_attr_validator.go:543-546;
            // `CheckInternalPerNsTaskQueueAllowed`,
            // common/primitives/task_queues.go:57-72 @ v1.32.0;
            // TestStartChildWorkflowWithInternalTaskQueue_Blocked). Without the
            // exemption a parent on a reserved queue could start no child that
            // inherits its queue. The refusal fails the WFT with
            // BAD_START_CHILD_EXECUTION_ATTRIBUTES and v1.32.0's text.
            if is_internal_per_ns_task_queue(&task_queue.0)
                && !is_internal_per_ns_task_queue(&builder.state.task_queue.0)
            {
                return Err(Reject::InvalidCommandAttributes {
                    cause: WorkflowTaskFailedCause::BadStartChildExecutionAttributes,
                    message: Some(format!(
                        "invalid TaskQueue on StartChildWorkflowExecutionCommand: {}. \
                         WorkflowId={} WorkflowType={} Namespace={} TaskQueue={}",
                        internal_per_ns_task_queue_refusal(
                            &task_queue.0,
                            &builder.state.task_queue.0
                        ),
                        child_workflow_id.0,
                        workflow_type.0,
                        namespace.as_deref().unwrap_or_default(),
                        task_queue_message_text(&task_queue.0)
                    )),
                });
            }
            // The override follows child attribute validation but precedes
            // payload and pending limits (service/history/api/command_attr_validator.go:458-546
            // and service/history/api/respondworkflowtaskcompleted/workflow_task_completed_handler.go:1188-1222 @ v1.32.0).
            let versioning_override = versioning_override.transpose().map_err(|message| {
                Reject::InvalidCommandAttributes {
                    cause: WorkflowTaskFailedCause::BadStartChildExecutionAttributes,
                    message: Some(message),
                }
            })?;
            // Validation follows queue defaulting and precedes payload limits,
            // even when an override would suppress the requested inheritance
            // (service/history/api/respondworkflowtaskcompleted/workflow_task_completed_handler.go:1081-1087,1203-1214 @ v1.32.0).
            if inherit_build_id
                && builder.state.assigned_build_id().is_none()
                && !task_queue.0.is_empty()
                && task_queue != builder.state.task_queue
            {
                return Err(Reject::InvalidCommandAttributes {
                    cause: WorkflowTaskFailedCause::BadStartChildExecutionAttributes,
                    message: Some("StartChildWorkflowExecution with UseCompatibleVersion cannot run on different task queue.".into()),
                });
            }
            reject_if_start_payloads_too_large(
                sizes,
                limits,
                WorkflowTaskFailedCause::BadStartChildExecutionAttributes,
                "StartChildWorkflowExecutionCommandAttributes. Input exceeds size limit.",
                "StartChildWorkflowExecutionCommandAttributes.Memo exceeds size limit.",
            )?;
            reject_if_pending_limit_reached(
                limits.pending_child_workflows,
                builder.state.children.len(),
                WorkflowTaskFailedCause::PendingChildWorkflowsLimitExceeded,
                "child workflow executions",
            )?;
            reject_nul_search_values(&search_attributes.0, search_context)?;
            reject_nul_text(
                WorkflowTaskFailedCause::BadStartChildExecutionAttributes,
                [
                    ("WorkflowId", child_workflow_id.0.as_str()),
                    ("WorkflowType", workflow_type.0.as_str()),
                    ("TaskQueue", task_queue.0.as_str()),
                ],
            )?;
            // The override's shape was checked where v1.32.0 checks it. Its
            // stored version is text like the rest, so it follows the limits
            // too (common/worker_versioning/worker_versioning.go:751-803,827-839 @ v1.32.0).
            if let Some(version) = versioning_override
                .as_ref()
                .and_then(VersioningOverride::membership_version)
            {
                reject_nul_text(
                    WorkflowTaskFailedCause::BadStartChildExecutionAttributes,
                    [
                        ("DeploymentName", version.deployment_name.as_str()),
                        ("BuildId", version.build_id.as_str()),
                    ],
                )?;
            }
            // Inherit parent's namespace when the child's is nil (empty
            // string from the SDK means "same namespace as parent").
            let namespace_id = if namespace_id.0.is_nil() {
                builder.state.namespace_id
            } else {
                namespace_id
            };
            // Clone the child config so both the durable Initiated event and
            // the dispatch op (which builds the child's StartRequest) carry it.
            let dispatch_header = header.clone();
            let dispatch_memo = memo.clone();
            let dispatch_search_attributes = search_attributes.clone();
            let dispatch_retry_policy = retry_policy.clone();
            let dispatch_cron_schedule = cron_schedule.clone();
            let dispatch_priority =
                merge_priority(builder.state.priority.as_ref(), priority.as_ref());
            let initiated_event_id =
                builder.emit(HistoryEventKind::StartChildWorkflowExecutionInitiatedV2 {
                    inherit_build_id,
                    workflow_task_completed_event_id,
                    child_workflow_id: child_workflow_id.clone(),
                    workflow_type: workflow_type.clone(),
                    task_queue: task_queue.clone(),
                    input: input.clone(),
                    namespace_id,
                    namespace: namespace.clone(),
                    header: header.clone(),
                    memo,
                    search_attributes,
                    workflow_execution_timeout,
                    workflow_run_timeout,
                    workflow_task_timeout,
                    retry_policy,
                    cron_schedule,
                    parent_close_policy,
                    priority,
                    reuse_policy,
                    versioning_override,
                });
            // Only a later cancel in this completion checks the workflow ID.
            // Delivery decides reuse against the target at that time
            // (service/history/api/respondworkflowtaskcompleted/workflow_task_completed_handler.go:1243-1263 @ v1.32.0).
            builder
                .initiated_child_ids
                .insert(child_workflow_id.clone());
            builder.state.children.insert(
                initiated_event_id,
                ChildWorkflowState {
                    child_workflow_id: child_workflow_id.clone(),
                    namespace_id,
                    namespace,
                    workflow_type: workflow_type.clone(),
                    header,
                    child_run_id: None,
                    initiated_event_id,
                    started_event_id: None,
                    parent_close_policy,
                },
            );
            builder.dispatch_ops.push(DispatchOp::StartChildWorkflow {
                child_workflow_id,
                namespace_id,
                workflow_type,
                task_queue,
                input,
                parent_run_key: builder.state.run_key,
                parent_workflow_id: builder.state.workflow_id.clone(),
                parent_run_id: builder.state.run_id,
                parent_namespace_id: builder.state.namespace_id,
                parent_root_workflow_id: builder.state.root_workflow_id.clone(),
                parent_root_run_id: builder.state.root_run_id,
                initiated_event_id,
                header: dispatch_header,
                memo: dispatch_memo,
                search_attributes: dispatch_search_attributes,
                workflow_execution_timeout,
                workflow_run_timeout,
                workflow_task_timeout,
                retry_policy: dispatch_retry_policy,
                cron_schedule: dispatch_cron_schedule,
                reuse_policy,
                priority: dispatch_priority,
            });
            Ok(false)
        }
        WorkflowCommand::SignalExternalWorkflowExecution {
            child_workflow_only,
            target_namespace_id,
            target_namespace,
            target_workflow_id,
            target_run_id,
            signal_name,
            input,
            header,
            control,
        } => {
            // An empty namespace in the command (the edge's nil id) means the
            // workflow's own, as for a cancel request or a child start
            // (`handleCommandSignalExternalWorkflow`,
            // workflow_task_completed_handler.go:1155-1168 @ v1.31.0). The
            // initiated event still records the command's namespace as given.
            let target_namespace_id = if target_namespace_id.0.is_nil() {
                builder.state.namespace_id
            } else {
                target_namespace_id
            };
            reject_if_pending_limit_reached(
                limits.pending_signals,
                builder.state.pending_external_signals.len(),
                WorkflowTaskFailedCause::PendingSignalsLimitExceeded,
                "signals to external workflows",
            )?;
            // The input after the pending count, unlike the other commands
            // (workflow_task_completed_handler.go:1294-1306 @ v1.32.0).
            reject_if_over_limit(
                sizes.and_then(|sizes| sizes.payload),
                limits.blob_size_limit,
                WorkflowTaskFailedCause::BadSignalWorkflowExecutionAttributes,
                "SignalExternalWorkflowExecutionCommandAttributes.Input exceeds size limit.",
            )?;
            // The input size is the last check v1.32.0 makes on the command,
            // so a NUL target at the pending limit answers the limit.
            reject_nul_text(
                WorkflowTaskFailedCause::BadSignalWorkflowExecutionAttributes,
                [("WorkflowId", target_workflow_id.0.as_str())],
            )?;
            let dispatch_header = header.clone();
            let initiated_event_id = builder.emit(if child_workflow_only {
                HistoryEventKind::SignalExternalWorkflowExecutionInitiatedChildOnly {
                    workflow_task_completed_event_id,
                    namespace_id: target_namespace_id,
                    namespace: target_namespace.clone(),
                    target_workflow_id: target_workflow_id.clone(),
                    target_run_id,
                    signal_name: signal_name.clone(),
                    input: input.clone(),
                    header,
                    control: control.clone(),
                }
            } else {
                HistoryEventKind::SignalExternalWorkflowExecutionInitiated {
                    workflow_task_completed_event_id,
                    namespace_id: target_namespace_id,
                    namespace: target_namespace.clone(),
                    target_workflow_id: target_workflow_id.clone(),
                    target_run_id,
                    signal_name: signal_name.clone(),
                    input: input.clone(),
                    header,
                    control: control.clone(),
                }
            });
            builder.state.pending_external_signals.insert(
                initiated_event_id,
                PendingExternalSignal {
                    initiated_event_id,
                    target_namespace_id,
                    target_namespace,
                    target_workflow_id: target_workflow_id.clone(),
                    target_run_id,
                    signal_name: signal_name.clone(),
                },
            );
            builder
                .dispatch_ops
                .push(DispatchOp::SignalExternalWorkflow {
                    originator_run_key: builder.state.run_key,
                    namespace_id: target_namespace_id,
                    initiated_event_id,
                    target_workflow_id,
                    target_run_id,
                    signal_name,
                    input,
                    header: dispatch_header,
                });
            Ok(false)
        }
        WorkflowCommand::RequestCancelExternalWorkflowExecution {
            reason,
            child_workflow_only,
            target_namespace_id,
            target_namespace,
            target_workflow_id,
            target_run_id,
            control,
        } => {
            // Attribute validation fails the workflow task with
            // BadRequestCancelExternalWorkflowExecutionAttributes and the
            // validator's text (command_attr_validator.go:250-298 @ v1.32.0).
            // The namespace is as sent. The run ID is held parsed, so the text
            // gives it in the standard form, as the design's decision on a
            // target run ID in another form states.
            let raw_run_id = target_run_id.map(|r| r.0.to_string()).unwrap_or_default();
            let raw_namespace = target_namespace.clone().unwrap_or_default();
            // Inherit the source namespace when the command's is nil (empty
            // string from the SDK means "same namespace"), matching the
            // handler's default of the source namespace id
            // (`handleCommandRequestCancelExternalWorkflow`,
            // workflow_task_completed_handler.go:870-880 @ v1.31.0). Also
            // keeps the publisher's self-cancel guard honest for
            // namespace-less self-cancels.
            let target_namespace_id = if target_namespace_id.0.is_nil() {
                builder.state.namespace_id
            } else {
                target_namespace_id
            };
            if target_workflow_id.0.is_empty() {
                return Err(Reject::InvalidCommandAttributes {
                    cause:
                        WorkflowTaskFailedCause::BadRequestCancelExternalWorkflowExecutionAttributes,
                    message: Some(format!(
                        "WorkflowId is not set on RequestCancelExternalWorkflowExecutionCommand. \
                         Namespace={raw_namespace} RunId={raw_run_id}"
                    )),
                });
            }
            // A signal has no equivalent check, even for the same target
            // (service/history/api/respondworkflowtaskcompleted/workflow_task_completed_handler.go:993-1008,1282-1296 @ v1.32.0).
            if builder.initiated_child_ids.contains(&target_workflow_id) {
                return Err(Reject::InvalidCommandAttributes {
                    cause:
                        WorkflowTaskFailedCause::BadRequestCancelExternalWorkflowExecutionAttributes,
                    message: Some(format!(
                        "Start and RequestCancel for child workflow is not allowed in same \
                         workflow task. WorkflowId={} RunId={raw_run_id} Namespace={raw_namespace}",
                        target_workflow_id.0
                    )),
                });
            }
            reject_if_pending_limit_reached(
                limits.pending_cancel_requests,
                builder.state.pending_external_cancels.len(),
                WorkflowTaskFailedCause::PendingRequestCancelLimitExceeded,
                "requests to cancel external workflows",
            )?;
            // The pending limit is the last check v1.32.0 makes on the command
            // (workflow_task_completed_handler.go:1006-1008 @ v1.32.0).
            reject_nul_text(
                WorkflowTaskFailedCause::BadRequestCancelExternalWorkflowExecutionAttributes,
                [("WorkflowId", target_workflow_id.0.as_str())],
            )?;
            let initiated_event_id = builder.emit(if !reason.is_empty() {
                HistoryEventKind::RequestCancelExternalWorkflowExecutionInitiatedWithReason {
                    workflow_task_completed_event_id,
                    namespace_id: target_namespace_id,
                    namespace: target_namespace.clone(),
                    target_workflow_id: target_workflow_id.clone(),
                    target_run_id,
                    control,
                    child_workflow_only,
                    reason: reason.clone(),
                }
            } else if child_workflow_only {
                HistoryEventKind::RequestCancelExternalWorkflowExecutionInitiatedChildOnly {
                    workflow_task_completed_event_id,
                    namespace_id: target_namespace_id,
                    namespace: target_namespace.clone(),
                    target_workflow_id: target_workflow_id.clone(),
                    target_run_id,
                    control,
                }
            } else {
                HistoryEventKind::RequestCancelExternalWorkflowExecutionInitiated {
                    workflow_task_completed_event_id,
                    namespace_id: target_namespace_id,
                    namespace: target_namespace.clone(),
                    target_workflow_id: target_workflow_id.clone(),
                    target_run_id,
                    control,
                }
            });
            builder.state.pending_external_cancels.insert(
                initiated_event_id,
                PendingExternalCancel {
                    initiated_event_id,
                    target_namespace_id,
                    target_namespace,
                    target_workflow_id: target_workflow_id.clone(),
                    target_run_id,
                },
            );
            builder
                .dispatch_ops
                .push(DispatchOp::RequestCancelExternalWorkflow {
                    originator_run_key: builder.state.run_key,
                    originator_namespace_id: builder.state.namespace_id,
                    originator_workflow_id: builder.state.workflow_id.clone(),
                    originator_run_id: builder.state.run_id,
                    namespace_id: target_namespace_id,
                    initiated_event_id,
                    reason,
                    target_workflow_id,
                    target_run_id,
                });
            Ok(false)
        }
        WorkflowCommand::ScheduleNexusOperation {
            operation_id,
            endpoint,
            service,
            operation,
            input,
            schedule_to_close_timeout,
            schedule_to_start_timeout,
            start_to_close_timeout,
        } => {
            if builder
                .state
                .pending_nexus_operations
                .contains_key(&operation_id)
            {
                return Err(Reject::DuplicateNexusOperationId(operation_id));
            }
            // The input (the edge leaves it unmeasured for the system
            // endpoint), then the pending count, which earlier operations of
            // this completion are in (components/nexusoperations/workflow/commands.go:154-191 @ v1.32.0).
            reject_if_over_limit(
                sizes.and_then(|sizes| sizes.payload),
                limits.blob_size_limit,
                WorkflowTaskFailedCause::BadScheduleNexusOperationAttributes,
                "ScheduleNexusOperationCommandAttributes.Input exceeds size limit",
            )?;
            let pending_limit = limits.pending_nexus_operations;
            if builder.state.pending_nexus_operations.len() >= pending_limit {
                return Err(Reject::InvalidCommandAttributes {
                    cause: WorkflowTaskFailedCause::PendingNexusOperationsLimitExceeded,
                    message: Some(format!(
                        "workflow has reached the pending nexus operation limit of \
                         {pending_limit} for this namespace"
                    )),
                });
            }
            // Bound the accepted command once. History, the timer projection and
            // dispatch must agree, including when replaying an older event whose
            // durations exceed these bounds (components/nexusoperations/workflow/commands.go:193-234,
            // components/nexusoperations/statemachine.go:46-62 @ v1.32.0).
            // Use the full durations present on this run. The execution limit
            // fills or caps the run limit before Nexus scheduling
            // (service/history/api/create_workflow_util.go:333-338,363-374 @ v1.32.0).
            let run_timeout = [
                builder.state.workflow_run_timeout,
                builder.state.workflow_execution_timeout,
            ]
            .into_iter()
            .flatten()
            .filter(|d| d.is_positive())
            .min();
            let mut schedule_to_close_timeout = schedule_to_close_timeout;
            if let Some(run) = run_timeout
                && schedule_to_close_timeout.is_none_or(|d| d.is_zero() || d > run)
            {
                schedule_to_close_timeout = Some(run);
            }
            // MaxOperationScheduleToCloseTimeout adds no further cap at
            // its zero default (components/nexusoperations/workflow/commands.go:201-204,
            // components/nexusoperations/config.go:106-112 @ v1.32.0).
            let cap_secondary = |timeout: Option<Duration>| match schedule_to_close_timeout
                .filter(|d| d.is_positive())
            {
                Some(close) => timeout.map(|d| d.min(close)),
                None => timeout,
            };
            let schedule_to_start_timeout = cap_secondary(schedule_to_start_timeout);
            let start_to_close_timeout = cap_secondary(start_to_close_timeout);
            let (nexus_header, endpoint_id) = builder
                .command_annotations
                .as_mut()
                .map(|annotations| {
                    (
                        std::mem::take(&mut annotations.nexus_header),
                        std::mem::take(&mut annotations.nexus_endpoint_id),
                    )
                })
                .unwrap_or_default();
            let scheduled_event_id = builder.emit(HistoryEventKind::NexusOperationScheduled {
                workflow_task_completed_event_id,
                operation_id: operation_id.clone(),
                endpoint: endpoint.clone(),
                // No registry record exists for the reserved endpoint
                // (components/nexusoperations/workflow/commands.go:53-55,107 @ v1.32.0).
                endpoint_id: if endpoint == crate::limits::SYSTEM_NEXUS_ENDPOINT {
                    String::new()
                } else if endpoint_id.is_empty() {
                    endpoint.clone()
                } else {
                    endpoint_id
                },
                service: service.clone(),
                operation: operation.clone(),
                input: input.clone(),
                nexus_header,
                schedule_to_close_timeout,
                schedule_to_start_timeout,
                start_to_close_timeout,
            });
            builder.state.pending_nexus_operations.insert(
                operation_id.clone(),
                PendingNexusOperation {
                    delivery_stopped: false,
                    operation_id: operation_id.clone(),
                    scheduled_event_id,
                    endpoint: endpoint.clone(),
                    service: service.clone(),
                    operation: operation.clone(),
                    schedule_to_close_timeout,
                    schedule_to_start_timeout,
                    start_to_close_timeout,
                    scheduled_at: builder.now,
                    started: false,
                    started_at: None,
                    attempt: 0,
                    last_attempt_complete_time: None,
                    last_attempt_failure: None,
                    next_attempt_at: None,
                    operation_token: String::new(),
                    input: input.clone(),
                    cancellation: None,
                },
            );
            builder
                .dispatch_ops
                .push(DispatchOp::ScheduleNexusOperation {
                    operation_id,
                    endpoint,
                    service,
                    operation,
                    input,
                    schedule_to_close_timeout,
                    schedule_to_start_timeout,
                    start_to_close_timeout,
                    originator_run_key: builder.state.run_key,
                    scheduled_event_id,
                    scheduled_at: builder.now,
                });
            Ok(false)
        }
        WorkflowCommand::CancelNexusOperation { scheduled_event_id } => {
            // v1.32.0 fails the task for an operation that is not pending or
            // whose cancel is already requested. An operation that finished
            // while this task ran has its terminal event buffered; the cancel
            // request is still recorded, so the workflow's replay matches, and
            // nothing else happens. Tokeira drops a finished operation from
            // the pending set when its terminal event arrives, so an operation
            // that is not pending is either buffered or unknown
            // (components/nexusoperations/workflow/commands.go:243-323;
            // components/nexusoperations/events.go:175,211,242,272 @ v1.32.0).
            let Some(pending) = builder
                .state
                .pending_nexus_operations
                .values()
                .find(|pending| pending.scheduled_event_id == scheduled_event_id)
                .cloned()
            else {
                if builder.state.buffered_events.iter().any(|buffered| {
                    nexus_terminal_scheduled_event_id(&buffered.kind) == Some(scheduled_event_id)
                }) {
                    builder.emit(HistoryEventKind::NexusOperationCancelRequested {
                        scheduled_event_id,
                        workflow_task_completed_event_id,
                    });
                    return Ok(false);
                }
                return Err(Reject::InvalidCommandAttributes {
                    cause: WorkflowTaskFailedCause::Reported(
                        BAD_REQUEST_CANCEL_NEXUS_OPERATION_ATTRIBUTES,
                    ),
                    message: Some(format!(
                        "requested cancelation for a non-existing or already completed \
                         operation with scheduled event ID of {scheduled_event_id}"
                    )),
                });
            };
            if pending.cancellation.is_some() {
                return Err(Reject::InvalidCommandAttributes {
                    cause: WorkflowTaskFailedCause::Reported(
                        BAD_REQUEST_CANCEL_NEXUS_OPERATION_ATTRIBUTES,
                    ),
                    message: Some(format!(
                        "cancelation was already requested for an operation with scheduled \
                         event ID {scheduled_event_id}"
                    )),
                });
            }
            let requested_event_id =
                builder.emit(HistoryEventKind::NexusOperationCancelRequested {
                    scheduled_event_id,
                    workflow_task_completed_event_id,
                });
            let cancellation_state = if pending.started {
                NexusOperationCancellationState::Scheduled
            } else {
                NexusOperationCancellationState::Unspecified
            };
            if let Some(current) = builder
                .state
                .pending_nexus_operations
                .get_mut(&pending.operation_id)
            {
                current.cancellation = Some(NexusOperationCancellation {
                    requested_event_id,
                    requested_time: pending.started.then_some(builder.now),
                    state: cancellation_state,
                    attempt: 0,
                    last_attempt_complete_time: None,
                    last_attempt_failure: None,
                    next_attempt_at: None,
                });
            }
            // The handler's token does not exist before an async-start response. In
            // that state the durable child waits; the Started transition above emits
            // the first cancel dispatch.
            if pending.started {
                builder.dispatch_ops.push(DispatchOp::CancelNexusOperation {
                    scheduled_event_id,
                    requested_event_id,
                    originator_run_key: builder.state.run_key,
                    operation_id: pending.operation_id,
                    endpoint: pending.endpoint,
                    service: pending.service,
                });
            }
            Ok(false)
        }
        WorkflowCommand::UpdateCompleted { update_id, result } => {
            if !builder.state.pending_updates.contains_key(&update_id) {
                return Err(Reject::UnknownUpdate(update_id));
            }
            let (accepted_event_id, update_name) = builder
                .state
                .pending_updates
                .get(&update_id)
                .map(|update| (update.accepted_event_id, update.name.clone()))
                .unwrap_or_default();
            // This command carries no response meta, so the event's identity
            // is empty.
            builder.emit(HistoryEventKind::WorkflowExecutionUpdateCompletedV3 {
                update_id: update_id.clone(),
                identity: String::new(),
                update_name,
                accepted_event_id,
                outcome: UpdateEventOutcome::Success(result),
            });
            builder.state.pending_updates.remove(&update_id);
            builder.state.completed_updates.insert(update_id);
            Ok(false)
        }
        WorkflowCommand::UpdateRejected { update_id, failure } => {
            // The API has no such command: workers reject in a message
            // (`reject_update`), and the edge never makes one of these. Like a
            // message, it leaves no event (the SDK panics TMPRL1100 replaying
            // one). Unlike a message, it can't say whether it carries its
            // request, so an id that the run doesn't know is let go.
            let _ = failure;
            builder.state.admitted_updates.remove(&update_id);
            builder.state.pending_updates.remove(&update_id);
            Ok(false)
        }
        WorkflowCommand::ProtocolMessage {
            message_id: _,
            body,
        } => {
            // The body before the message is processed
            // (workflow_task_completed_handler.go:358-365 @ v1.31.0).
            if let Some(message) = sizes.and_then(|sizes| sizes.protocol_message.as_ref()) {
                reject_if_over_limit(
                    Some(message.body),
                    limits.blob_size_limit,
                    WorkflowTaskFailedCause::BadUpdateWorkflowExecutionMessage,
                    &format!("Message type {} exceeds size limit.", message.type_name),
                )?;
            }
            if builder.state.closed_at.is_some() {
                apply_message_after_close(builder, body, limits.total_updates)?;
                return Ok(true);
            }
            match body {
                UpdateProtocolBody::Accepted {
                    update_id,
                    accepted_request,
                    sequencing_event_id,
                } => {
                    let update_name = accepted_request
                        .as_ref()
                        .map(|request| request.update_name.clone())
                        .unwrap_or_default();
                    check_update_acceptance(
                        builder,
                        &update_id,
                        accepted_request.is_some(),
                        sequencing_event_id,
                        limits.total_updates,
                    )?;
                    if sequencing_event_id >= workflow_task_completed_event_id {
                        // Owner amendment F5 (spec speculative-wft K6), narrowed:
                        // the value is worker-controlled and lands in a persisted
                        // event, so tokeira refuses forward references beyond the
                        // delivering task's ids (every legal anchor — the
                        // delivering WFTScheduled id at most started_event_id —
                        // precedes this completion's WorkflowTaskCompleted event,
                        // which was already emitted/materialized). NEGATIVE values
                        // pass through recorded verbatim: v1.31.0 does the same
                        // (event_factory.go:424-440 records it unvalidated) and
                        // the reset conformance corpus sends -1 as a deliberate
                        // fake (reset_workflow_test.go:474 @ tokeira/conformance-
                        // v1.31.0). No v1.31.0 analogue message;
                        // invalid-argument flavor.
                        return Err(Reject::BadUpdateMessage {
                            message: format!(
                                "invalid *update.Acceptance: \
                                 accepted_request_sequencing_event_id {sequencing_event_id} \
                                 references an event beyond the delivering workflow task"
                            ),
                            not_found: false,
                        });
                    }
                    // An update that a WorkflowExecutionUpdateAdmitted event of
                    // this run carries is accepted without a request, whatever
                    // the command holds: v1.32.0 rebuilds such an update with
                    // no request and writes none to the accepted event, and
                    // the SDK replays it from the admitted event
                    // (`update/registry.go:189-204`, `update/update.go:625-647
                    // @ v1.32.0`). Read before the id leaves the admitted set,
                    // which ends its history-admitted entry with this
                    // transition.
                    let accepted_request =
                        if builder.state.history_admitted_updates.contains(&update_id) {
                            None
                        } else {
                            accepted_request
                        };
                    // Move from admitted to pending on worker acceptance
                    // (resurrected ids are absent from the set; remove is a
                    // no-op).
                    builder.state.admitted_updates.remove(&update_id);
                    let recorded_request = accepted_request.clone();
                    let accepted_event_id =
                        builder.emit(HistoryEventKind::WorkflowExecutionUpdateAcceptedV2 {
                            update_id: update_id.clone(),
                            update_name: update_name.clone(),
                            // Worker-provided, recorded verbatim
                            // (event_factory.go:432-448 @ v1.32.0; Req 7.1).
                            accepted_request_sequencing_event_id: sequencing_event_id,
                            accepted_request,
                        });
                    // An accepted event that carries the request attaches the
                    // request's id to the run. One written without a request
                    // attaches nothing: the admitted event that carries the
                    // request already did.
                    if let Some(request) = &recorded_request {
                        attach_update_request_id(
                            &mut builder.state,
                            request,
                            accepted_event_id,
                            EVENT_TYPE_WORKFLOW_EXECUTION_UPDATE_ACCEPTED,
                        );
                    }
                    // Acceptance owns the original request id before any
                    // held request can claim it. A response in this same task
                    // must follow all attachments
                    // (service/history/workflow/update/update.go:646-657 @ v1.32.0).
                    if let Some(held) = builder.state.held_update_callbacks.remove(&update_id) {
                        for options in held {
                            builder.attach_update_callbacks(options, false);
                        }
                    }
                    builder.state.pending_updates.insert(
                        update_id.clone(),
                        PendingUpdate {
                            update_id,
                            accepted_event_id,
                            name: update_name,
                        },
                    );
                }
                UpdateProtocolBody::AcceptedWithoutMessageId {
                    update_id,
                    has_request,
                    sequencing_event_id,
                } => {
                    // `validateAcceptanceMsg` checks the message ID last
                    // (update/validation.go:73-79 @ v1.32.0).
                    check_update_acceptance(
                        builder,
                        &update_id,
                        has_request,
                        sequencing_event_id,
                        limits.total_updates,
                    )?;
                    return Err(acceptance_field_not_set("accepted_request_message_id"));
                }
                UpdateProtocolBody::ResponseWithoutOutcome {
                    update_id,
                    meta_update_id,
                } => {
                    // `validateResponseMsg` checks the outcome last, after the
                    // update's state and its meta, and fails the workflow task
                    // the same way (update/validation.go:80-88;
                    // update/update.go:771-784 @ v1.32.0).
                    check_update_response(
                        builder,
                        &update_id,
                        meta_update_id.as_deref(),
                        limits.total_updates,
                    )?;
                    return Err(Reject::BadUpdateMessage {
                        message: "invalid *update.Response: outcome is not set".to_owned(),
                        not_found: false,
                    });
                }
                UpdateProtocolBody::Completed {
                    update_id,
                    result,
                    failure,
                    identity,
                    meta_update_id,
                } => {
                    // Failure-capable outcome (Req 7.2): a Response whose
                    // Outcome is a Failure lands as Completed-with-failure —
                    // the handler failed AFTER acceptance; it is not a
                    // rejection (mutable_state_impl.go:5288-5378 @ v1.31.0).
                    let outcome = match failure {
                        Some(failure) => UpdateEventOutcome::Failure(failure),
                        None => UpdateEventOutcome::Success(result),
                    };
                    complete_update(
                        builder,
                        update_id,
                        identity,
                        meta_update_id.as_deref(),
                        outcome,
                        limits.total_updates,
                    )?;
                }
                UpdateProtocolBody::CompletedWithEmptyOutcome {
                    update_id,
                    identity,
                    meta_update_id,
                } => complete_update(
                    builder,
                    update_id,
                    identity,
                    meta_update_id.as_deref(),
                    UpdateEventOutcome::Empty,
                    limits.total_updates,
                )?,
                UpdateProtocolBody::Rejected {
                    update_id,
                    has_request,
                    ..
                } => reject_update(builder, &update_id, has_request, limits.total_updates)?,
                UpdateProtocolBody::UnresolvedMessage { message_id } => {
                    // A ProtocolMessageCommand referenced a message id absent
                    // from the completion's message set. v1.31.0 fails the WFT
                    // with `BAD_UPDATE_WORKFLOW_EXECUTION_MESSAGE` and the exact
                    // InvalidArgument below; routed through the same seam as the
                    // other bad update messages so the runtime persists the
                    // WFT-failed and aborts the Sent update waiters uniformly
                    // (Req 6.1/6.3; `TestValidateWorkerMessages/`
                    // `command-reference-missed-message`).
                    return Err(Reject::BadUpdateMessage {
                        message: format!(
                            "ProtocolMessageCommand referenced absent message ID {message_id}"
                        ),
                        not_found: false,
                    });
                }
                UpdateProtocolBody::Unreadable { update_id, message } => {
                    // For an update the run doesn't know, `TryResurrect` checks
                    // the total limit before it reads the body
                    // (update/registry.go:238-252 @ v1.32.0).
                    if let Some(id) = &update_id
                        && !builder.knows_update(id)
                    {
                        builder.check_resurrection(limits.total_updates)?;
                    }
                    return Err(Reject::BadUpdateMessage {
                        message,
                        not_found: false,
                    });
                }
                UpdateProtocolBody::Unsupported { update_id, message } => {
                    if !builder.knows_update(&update_id) {
                        builder.check_resurrection(limits.total_updates)?;
                        return Err(update_not_found(&update_id));
                    }
                    return Err(Reject::BadUpdateMessage {
                        message,
                        not_found: false,
                    });
                }
            }
            Ok(false)
        }
    }
}

/// Take a rejection, which leaves no durable trace.
///
/// v1.32.0 writes no history event for one, and an SDK panics when it replays such
/// an event. The update leaves the admitted set, its caller gets the failure from
/// the runtime once the completion is stored, and its id can be admitted again,
/// because a rejected update never counts as completed
/// (`service/history/workflow/mutable_state_impl.go:5786-5807`,
/// `service/history/workflow/update/registry.go:372-389 @ v1.32.0`).
///
/// A rejection of an accepted update fails the workflow task. History records the
/// acceptance, and the update's caller may have been told of it, so all that can
/// follow is a completion. So does a rejection of an update that an earlier message
/// of the same completion has settled.
///
/// A rejection of an update that the run doesn't know has nobody to answer. It
/// passes if it echoes the update's request, which brings the update back for as
/// long as the completion lasts, and fails the workflow task otherwise. The run's
/// total limit comes before that, because v1.32.0 checks it before it looks for the
/// request (`service/history/workflow/update/registry.go:238-265 @ v1.32.0`).
fn reject_update(
    builder: &mut TransitionBuilder,
    update_id: &str,
    has_request: bool,
    total_updates: usize,
) -> Result<(), Reject> {
    builder.check_unsettled(update_id, "Rejection")?;
    // A close takes the updates that the run held out of its state.
    let accepted_at_close = builder.updates_at_close.get(update_id).copied();
    if accepted_at_close == Some(true) || builder.state.pending_updates.contains_key(update_id) {
        return Err(accepted_update_message(builder, update_id, "Rejection"));
    }
    if accepted_at_close.is_none() && !builder.state.admitted_updates.contains(update_id) {
        if builder.state.completed_updates.contains(update_id) {
            return Err(completed_update_message(builder, update_id, "Rejection"));
        }
        builder.resurrect_update(total_updates)?;
        if !has_request {
            return Err(update_not_found(update_id));
        }
    }
    builder.state.admitted_updates.remove(update_id);
    builder
        .settled_updates
        .insert(update_id.to_owned(), SettledUpdate::Rejected);
    Ok(())
}

/// Take a message that follows the command that closed the run.
///
/// Nothing can be recorded any more. An acceptance or a response therefore aborts
/// its update, whose caller gets the answer of any update that the run closed on. A
/// rejection records nothing at any time, so it still counts. A message that can't
/// be read, or for an update that the run doesn't know, or a rejection of an update
/// that is accepted or settled, fails the workflow task as it does before a close, and
/// the close with it (`service/history/workflow/update/update.go:522-546, 711-718`,
/// `service/history/api/respondworkflowtaskcompleted/workflow_task_completed_handler.go:391-436
/// @ v1.32.0`).
fn apply_message_after_close(
    builder: &mut TransitionBuilder,
    body: UpdateProtocolBody,
    total_updates: usize,
) -> Result<(), Reject> {
    // An acceptance's fields aren't read any more, so one without a message ID aborts
    // its update like any other.
    let mut accept = |update_id: String, has_request: bool| {
        if !builder.knows_update(&update_id) {
            builder.resurrect_update(total_updates)?;
            if !has_request {
                return Err(update_not_found(&update_id));
            }
        }
        builder.abort_update(update_id);
        Ok(())
    };
    match body {
        UpdateProtocolBody::Accepted {
            update_id,
            accepted_request,
            ..
        } => accept(update_id, accepted_request.is_some())?,
        UpdateProtocolBody::AcceptedWithoutMessageId {
            update_id,
            has_request,
            ..
        } => accept(update_id, has_request)?,
        UpdateProtocolBody::Completed { update_id, .. }
        | UpdateProtocolBody::CompletedWithEmptyOutcome { update_id, .. }
        | UpdateProtocolBody::ResponseWithoutOutcome { update_id, .. }
        | UpdateProtocolBody::Unsupported { update_id, .. } => {
            if !builder.knows_update(&update_id) {
                builder.check_resurrection(total_updates)?;
                return Err(update_not_found(&update_id));
            }
            builder.abort_update(update_id);
        }
        UpdateProtocolBody::Rejected {
            update_id,
            has_request,
            ..
        } => reject_update(builder, &update_id, has_request, total_updates)?,
        UpdateProtocolBody::Unreadable { update_id, message } => {
            if let Some(id) = &update_id
                && !builder.knows_update(id)
            {
                builder.check_resurrection(total_updates)?;
            }
            return Err(Reject::BadUpdateMessage {
                message,
                not_found: false,
            });
        }
        // A command names this one, and none follows a close.
        UpdateProtocolBody::UnresolvedMessage { .. } => {}
    }
    Ok(())
}

// The run may change between the runtime's read and the lane attempt.
// Admission and attachment share these refusals before looking up the id
// (service/history/api/updateworkflow/api.go:118-143 @ v1.32.0).
fn check_update_state(state: &WorkflowState) -> Result<(), Reject> {
    if state.status == ExecutionStatus::Paused {
        return Err(Reject::WorkflowPaused);
    }
    if state.workflow_task_attempt >= crate::limits::FAIL_UPDATE_WORKFLOW_TASK_ATTEMPT {
        return Err(Reject::UpdateWorkflowTaskFailing);
    }
    Ok(())
}

/// Whether a start or an update of the run has the request ID `id`. A signal's
/// entry doesn't count, because v1.32.0 keeps signal IDs in another map
/// (`HasRequestID`, `service/history/workflow/mutable_state_impl.go:2603-2611
/// @ v1.32.0`).
fn holds_start_or_update_id(state: &WorkflowState, id: &str) -> bool {
    state
        .request_id_infos
        .get(id)
        .is_some_and(|info| info.event_type != EVENT_TYPE_WORKFLOW_EXECUTION_SIGNALED)
}

fn record_attachment_id(state: &mut WorkflowState, id: String, event_id: i64) {
    let buffered = event_id == BUFFERED_EVENT_ID;
    state.request_id_infos.insert(
        id,
        RequestIdInfo {
            event_id: if buffered { 0 } else { event_id },
            event_type: EVENT_TYPE_WORKFLOW_EXECUTION_OPTIONS_UPDATED,
            buffered,
        },
    );
}

/// Record an update's request id against the event that carries the update's
/// request: `event_type` is the accepted event's type, or the admitted event's
/// when a reset reapplied the update. v1.32.0 attaches the id to the run as it
/// applies either event, whether or not the update has callbacks, and attaches
/// nothing for an empty id
/// (`service/history/workflow/mutable_state_impl.go:5640-5643, 5717-5721 @
/// v1.32.0`). A later start that reuses the id is then answered from this run
/// (`service/history/api/startworkflow/api.go:338-359 @ v1.32.0`). An event
/// replayed onto a rebuilt state records the same entry, so a run reports the
/// same ids however its state was built. The stored accepted and admitted forms
/// that hold only an update's id, name and arguments carry no request id, so a
/// state rebuilt from them has no entry for those updates.
fn attach_update_request_id(
    state: &mut WorkflowState,
    request: &AdmittedUpdateRequest,
    event_id: i64,
    event_type: i32,
) {
    if request.request_id.is_empty() {
        return;
    }
    state.request_id_infos.insert(
        request.request_id.clone(),
        RequestIdInfo {
            event_id,
            event_type,
            buffered: false,
        },
    );
}

/// Complete an accepted update with the outcome that the worker's response
/// holds, after the checks `1.32.0` makes on the response. What the outcome
/// holds changes only the event: `1.32.0` handles every outcome alike
/// (`onResponseMsg`, `service/history/workflow/update/update.go:775-816
/// @ v1.32.0`).
fn complete_update(
    builder: &mut TransitionBuilder,
    update_id: String,
    identity: String,
    meta_update_id: Option<&str>,
    outcome: UpdateEventOutcome,
    total_updates: usize,
) -> Result<(), Reject> {
    check_update_response(builder, &update_id, meta_update_id, total_updates)?;
    let (accepted_event_id, update_name) = builder
        .state
        .pending_updates
        .get(&update_id)
        .map(|update| (update.accepted_event_id, update.name.clone()))
        .unwrap_or_default();
    builder.emit(HistoryEventKind::WorkflowExecutionUpdateCompletedV3 {
        update_id: update_id.clone(),
        // The worker's own meta, not the admitted request's
        // (`update/update.go:775-785`,
        // `event_factory.go:450-463 @ v1.32.0`).
        identity,
        update_name,
        accepted_event_id,
        outcome,
    });
    builder.state.pending_updates.remove(&update_id);
    // Every outcome is a completion for the `TOO_MANY_UPDATES` operand; a
    // rejection never is (`registry.go:220, 382, 496-505 @ v1.31.0`).
    builder.state.completed_update_count = builder.state.completed_update_count.saturating_add(1);
    builder.state.completed_updates.insert(update_id);
    Ok(())
}

/// The checks that v1.32.0 makes on a worker's acceptance up to its sequencing event
/// ID, in v1.32.0's order (`handleMessage`, then `onAcceptanceMsg`):
///
/// 1. An update that the run doesn't know is brought back from the request that the
///    acceptance echoes, if the run's total limit allows it. Without a request the
///    answer is not found (workflow_task_completed_handler.go:410-422;
///    update/registry.go:243-247, 263-264 @ v1.32.0).
/// 2. The update's state must allow an acceptance (`checkStateSet`,
///    update/update.go:617-619 @ v1.32.0).
/// 3. The message must have a sequencing event ID (`validateAcceptanceMsg`,
///    update/update.go:620-622, update/validation.go:73-79 @ v1.32.0).
///
/// Each failure but the limit's fails the workflow task.
fn check_update_acceptance(
    builder: &mut TransitionBuilder,
    update_id: &str,
    has_request: bool,
    sequencing_event_id: i64,
    total_updates: usize,
) -> Result<(), Reject> {
    builder.check_unsettled(update_id, "Acceptance")?;
    if !builder.state.pending_updates.contains_key(update_id)
        && !builder.state.admitted_updates.contains(update_id)
    {
        if builder.state.completed_updates.contains(update_id) {
            return Err(completed_update_message(builder, update_id, "Acceptance"));
        }
        // `TryResurrect` rebuilds the update from an echoed request, whatever
        // the request holds, once the total limit allows it
        // (update/registry.go:238-281 @ v1.32.0).
        builder.resurrect_update(total_updates)?;
        if !has_request {
            return Err(update_not_found(update_id));
        }
    }
    if builder.state.pending_updates.contains_key(update_id) {
        // The corpus asserts the "invalid state transition attempted" prefix
        // (TestValidateWorkerMessages "accept-twice").
        return Err(accepted_update_message(builder, update_id, "Acceptance"));
    }
    // An acceptance without a request is recordable only for an update that an
    // admitted event of this run carries, whose request an SDK replays from that
    // event. For any other update the owner supplies the request it holds, so none
    // here means the owner lost it and the worker did not echo it. v1.32.0 holds no
    // such update (`TryResurrect` returns nil without the echoed request,
    // update/registry.go:255-264 @ v1.32.0) and fails the message not-found. An
    // update the run admitted durably is refused the same way: its accepted event
    // would name no handler and carry no request, with no admitted event for an SDK
    // to replay or a reset to reapply.
    if !has_request && !builder.state.history_admitted_updates.contains(update_id) {
        // `TryResurrect` checks the total limit before it looks for the echoed
        // request, so a run at the limit answers the limit's error here, not
        // not-found (update/registry.go:238-247, 438-453 @ v1.32.0).
        builder.check_resurrection_of_admitted(total_updates)?;
        return Err(update_not_found(update_id));
    }
    if sequencing_event_id == 0 {
        return Err(acceptance_field_not_set(
            "accepted_request_sequencing_event_id",
        ));
    }
    Ok(())
}

/// v1.32.0's refusal of an acceptance that lacks a field. Go's `%T` prints
/// `*updatepb.Acceptance` with the proto package's name `update`
/// (`notZero`, update/validation.go:9-16 @ v1.32.0).
fn acceptance_field_not_set(field: &str) -> Reject {
    Reject::BadUpdateMessage {
        message: format!("invalid *update.Acceptance: {field} is not set"),
        not_found: false,
    }
}

/// The checks `1.32.0` makes on a worker's update response before it reads the
/// outcome: the update's state must allow a response, then the response's meta
/// must name the update. Each failure fails the workflow task.
fn check_update_response(
    builder: &TransitionBuilder,
    update_id: &str,
    meta_update_id: Option<&str>,
    total_updates: usize,
) -> Result<(), Reject> {
    builder.check_unsettled(update_id, "Response")?;
    if !builder.state.pending_updates.contains_key(update_id) {
        // v1.31.0 splits the not-accepted cases: an update the
        // task DELIVERED but the worker never accepted is in
        // state Sent — `checkStateSet` renders the
        // invalid-state-transition error (update/update.go:
        // 611-615,648-656; corpus "complete-without-accept");
        // an id the server never admitted is not in the
        // registry and a Response is NOT a resurrect source
        // (`TryResurrect` handles only Acceptance/Rejection,
        // update/registry.go:254-262) → NotFound
        // (workflow_task_completed_handler.go:381 @ v1.31.0).
        if builder.state.admitted_updates.contains(update_id) {
            return Err(invalid_update_transition(update_id, "Response", "Sent"));
        }
        if builder.state.completed_updates.contains(update_id) {
            return Err(completed_update_message(builder, update_id, "Response"));
        }
        // `TryResurrect` still makes its total check before it
        // finds no request in a Response (criterion 2.13).
        builder.check_resurrection(total_updates)?;
        return Err(update_not_found(update_id));
    }
    // The response must name the update it completes. v1.32.0
    // validates the message once the update's state allows a
    // response: `meta` must be present, its `update_id` set,
    // and that id the update's own; a failed check fails the
    // workflow task with `BAD_UPDATE_WORKFLOW_EXECUTION_MESSAGE`
    // and the texts below, where `%T` of `*updatepb.Response`
    // prints `*update.Response` and the last check names the
    // update's id (`validateResponseMsg`,
    // update/validation.go:9-32, 80-88; update/update.go:775-784;
    // workflow_task_completed_handler.go:425-428 @ v1.32.0).
    let invalid_response = |problem: String| Reject::BadUpdateMessage {
        message: format!("invalid *update.Response: {problem}"),
        not_found: false,
    };
    match meta_update_id {
        None => Err(invalid_response("meta is not set".to_string())),
        Some("") => Err(invalid_response("meta.update_id is not set".to_string())),
        Some(named) if named != update_id => {
            Err(invalid_response(format!("meta.update_id != {update_id}")))
        }
        Some(_) => Ok(()),
    }
}

/// The refusal of an update message that names an update the server cannot
/// find or rebuild, with v1.32.0's message
/// (`service/history/api/respondworkflowtaskcompleted/workflow_task_completed_handler.go:418-422
/// @ v1.32.0`).
fn update_not_found(update_id: &str) -> Reject {
    Reject::BadUpdateMessage {
        message: format!(
            "update {update_id} wasn't found on the server. This is most likely a transient error \
             which will be resolved automatically by retries"
        ),
        not_found: true,
    }
}

/// v1.32.0's refusal of a message that the state of its update doesn't allow
/// (`checkStateSet`, `service/history/workflow/update/update.go:818-824 @ v1.32.0`).
/// `message_type` names the message as Go's `%T` prints it, and `state_name` the state
/// (`service/history/workflow/update/state.go:27-54 @ v1.32.0`).
fn invalid_update_transition(update_id: &str, message_type: &str, state_name: &str) -> Reject {
    Reject::BadUpdateMessage {
        message: format!(
            "invalid state transition attempted for Update {update_id}: received \
             *update.{message_type} message while in state {state_name}"
        ),
        not_found: false,
    }
}

/// v1.32.0's answer to an acceptance or a rejection of an update that is accepted
/// already. The workflow task fails, and the update stays as it was
/// (`checkStateSet`, `service/history/workflow/update/update.go:711-718, 818-824
/// @ v1.32.0`). `message_type` names the message as Go's `%T` prints it.
fn accepted_update_message(
    builder: &TransitionBuilder,
    update_id: &str,
    message_type: &str,
) -> Reject {
    // An acceptance takes effect when the completion is stored, so a later message
    // of the same completion still finds the state before that.
    let accepted_this_transition = builder.history_events.iter().any(|event| {
        matches!(
            &event.kind,
            HistoryEventKind::WorkflowExecutionUpdateAcceptedV2 { update_id: id, .. }
                if id == update_id
        )
    });
    let state_name = if accepted_this_transition {
        "ProvisionallyAccepted"
    } else {
        "Accepted"
    };
    invalid_update_transition(update_id, message_type, state_name)
}

/// v1.31.0's answer to an update message for an update that has completed: a
/// completed update's state machine takes no acceptance, rejection or response.
/// v1.31.0's registry finds the completed update, so the message never rebuilds
/// it, and the workflow task fails with `BAD_UPDATE_WORKFLOW_EXECUTION_MESSAGE`
/// (`checkStateSet`, `update/update.go:470, 562, 609, 648-656`;
/// `update/state.go:45-46`; `workflow_task_completed_handler.go:375-386 @
/// v1.31.0`). `message_type` names the message as Go's `%T` prints it,
/// `Acceptance`, `Rejection` or `Response`.
fn completed_update_message(
    builder: &TransitionBuilder,
    update_id: &str,
    message_type: &str,
) -> Reject {
    // Responses take effect only on commit. A later message in this same
    // completion still sees ProvisionallyCompleted; a prior task's response
    // sees Completed (service/history/workflow/update/update.go:619-624 and
    // registry.go:455-459 @ v1.31.0).
    let state_name = if builder.completed_here(update_id) {
        "ProvisionallyCompleted"
    } else {
        "Completed"
    };
    invalid_update_transition(update_id, message_type, state_name)
}

/// The ids of the updates whose WorkflowExecutionUpdateCompleted event, in either
/// form, is among `events`: the completed updates a run's history records. The
/// kernel's replay of a history keeps the same set in the state it rebuilds, and
/// the stores recover it from history for a run whose state an earlier release
/// wrote without it (`update-refusals`).
pub fn completed_update_ids<'a>(
    events: impl IntoIterator<Item = &'a HistoryEvent>,
) -> std::collections::BTreeSet<String> {
    events
        .into_iter()
        .filter_map(|event| match &event.kind {
            HistoryEventKind::WorkflowExecutionUpdateCompleted { update_id, .. }
            | HistoryEventKind::WorkflowExecutionUpdateCompletedV2 { update_id, .. }
            | HistoryEventKind::WorkflowExecutionUpdateCompletedV3 { update_id, .. } => {
                Some(update_id.clone())
            }
            _ => None,
        })
        .collect()
}

/// Internal builder that assembles a [`Transition`] from a
/// sequence of mutations.
///
/// Takes ownership of the current `WorkflowState`, provides
/// helpers for emitting events, scheduling workflow tasks,
/// and closing the run, then produces the final `Transition`
/// on `finish()`.
///
/// Every `apply_*` method creates exactly one builder, so
/// each transition is an atomic unit: either all mutations
/// commit together or none do. The builder also captures
/// `expected_seq` at construction time to serve as the
/// optimistic concurrency fence when the runtime persists
/// the transition.
///
/// See `docs/architecture/020-kernel.md` §Transition builder.
/// Whether `kind` must be held in `buffered_events` rather than appended,
/// given the run's current WFT state. Mirrors the v1.31.0 `bufferEvent`
/// predicate (`service/history/historybuilder/event_store.go:263 @ v1.31.0`):
/// workflow state-change events, workflow-task events, and events generated
/// directly from a worker command or protocol message are never buffered;
/// other externally-originated events buffer while a WFT is *started* (a
/// worker holds it and its history view is frozen). `is_externally_originated`
/// classifies every event kind, including activity, child, and Nexus outcomes,
/// so no new external event can bypass buffering by omission
/// (spec: kernel-event-buffering Req 2.1).
/// Sentinel event id stamped on a bufferable event that has not yet been
/// flushed — mirrors v1.31.0's `common.BufferedEventID` (`-123`). A resolution
/// event whose matching `*Started` also buffered carries this in its
/// `started_event_id` until `TransitionBuilder::flush_buffered` back-patches
/// the real id (`wireEventIDs`, event_store.go:339-406 @ v1.31.0). Public so
/// the runtime's direct-construct activity-start path can buffer with the same
/// sentinel when a WFT is started.
pub const BUFFERED_EVENT_ID: i64 = -123;

/// Durable activity-info marker for a retry-policy activity that a worker has
/// started but whose `ActivityTaskStarted` history event is intentionally
/// deferred until terminal resolution.
///
/// This matches Temporal's `common.TransientEventID` (`common/constants.go:23`
/// and `AddActivityTaskStartedEvent`, mutable_state_impl.go:4082-4152 @
/// v1.31.0). It is distinct from [`BUFFERED_EVENT_ID`]: a transient start may
/// remain off-history across many transactions, whereas a buffered event is
/// waiting for the currently started workflow task to close.
pub const TRANSIENT_ACTIVITY_STARTED_EVENT_ID: i64 = -124;

/// The prefix of every task queue reserved for a per-namespace system worker
/// (`internalTaskQueuePerNSPrefix`, common/primitives/task_queues.go:17 @
/// v1.32.0). `temporal-sys-per-ns-tq` is one such queue.
const INTERNAL_PER_NS_TASK_QUEUE_PREFIX: &str = "temporal-sys-per-ns-";

/// The one reserved per-namespace queue whose name does not carry the prefix
/// (`WorkerControllerPerNSWorkerTaskQueue`, common/primitives/task_queues.go:15
/// @ v1.32.0).
const WORKER_CONTROLLER_PER_NS_TASK_QUEUE: &str = "temporal-sys-worker-controller-per-ns-tq";

/// The text v1.32.0 gives a reserved `target` queue named from a `parent` queue
/// that is not reserved (`CheckInternalPerNsTaskQueueAllowed`,
/// common/primitives/task_queues.go:63-69 @ v1.32.0). A run always has a queue,
/// so the parent is always named.
fn internal_per_ns_task_queue_refusal(target: &str, parent: &str) -> String {
    format!(
        "cannot use internal per-namespace task queue:{target} (in parent component task queue: \
         {parent})"
    )
}

/// History stores and dispatches these names as text that cannot hold NUL.
/// v1.32.0 accepts NUL there, so this Tokeira check follows every check it
/// makes on the command and fails the task like them.
fn reject_nul_text<const N: usize>(
    cause: WorkflowTaskFailedCause,
    fields: [(&str, &str); N],
) -> Result<(), Reject> {
    match fields.into_iter().find(|(_, value)| value.contains('\0')) {
        Some((field, _)) => Err(Reject::InvalidCommandAttributes {
            cause,
            message: Some(format!(
                "{field} must not contain the NUL character (U+0000)."
            )),
        }),
        None => Ok(()),
    }
}

/// Visibility stores Keyword, Text and KeywordList values as text that cannot
/// hold NUL. v1.32.0's validator checks only that they are UTF-8
/// (common/searchattribute/validator.go:154-169,
/// common/searchattribute/sadefs/encode_value.go:61-89 @ v1.32.0), so like
/// [`reject_nul_text`] this Tokeira check follows every check v1.32.0 makes on
/// the command. It keeps the cause and the command context v1.32.0 gives a
/// search attribute it refuses. Only values the command supplies are checked:
/// checking the merged map would refuse a valid update to a run with older
/// data.
fn reject_nul_search_values<'a>(
    values: impl IntoIterator<Item = (&'a String, &'a SearchAttrValue)>,
    wrap: impl FnOnce(String) -> String,
) -> Result<(), Reject> {
    let fault = values.into_iter().find_map(|(name, value)| {
        let kind = match value {
            SearchAttrValue::Keyword(text) if text.contains('\0') => "Keyword",
            SearchAttrValue::Text(text) if text.contains('\0') => "Text",
            SearchAttrValue::KeywordList(items) if items.iter().any(|item| item.contains('\0')) => {
                "KeywordList"
            }
            _ => return None,
        };
        Some(format!(
            "invalid value for search attribute {name} of type {kind}: \
             value must not contain the NUL character (U+0000)."
        ))
    });
    match fault {
        Some(message) => Err(Reject::InvalidCommandAttributes {
            cause: WorkflowTaskFailedCause::BadSearchAttributes,
            message: Some(wrap(message)),
        }),
        None => Ok(()),
    }
}

/// A normal task queue as v1.32.0 prints the `TaskQueue` message with `%s`:
/// protobuf text, which escapes the queue name, so NUL appears as `\x00`
/// (service/history/api/command_attr_validator.go:405-456,543-546 @ v1.32.0;
/// `appendString` in google.golang.org/protobuf internal/encoding/text).
fn task_queue_message_text(name: &str) -> String {
    let mut text = String::with_capacity(name.len() + 40);
    text.push_str("name:\"");
    for c in name.chars() {
        match c {
            '"' => text.push_str("\\\""),
            '\\' => text.push_str("\\\\"),
            '\n' => text.push_str("\\n"),
            '\r' => text.push_str("\\r"),
            '\t' => text.push_str("\\t"),
            c if u32::from(c) < 0x20 || c == '\u{7f}' => {
                text.push_str(&format!("\\x{:02x}", u32::from(c)));
            }
            c if ('\u{80}'..='\u{9f}').contains(&c) => {
                text.push_str(&format!("\\u{:04x}", u32::from(c)));
            }
            c => text.push(c),
        }
    }
    text.push_str("\" kind:TASK_QUEUE_KIND_NORMAL");
    text
}

/// Fail an activity schedule whose `task_queue` is reserved for a per-namespace
/// system worker while the run's own queue is not, with
/// `BAD_SCHEDULE_ACTIVITY_ATTRIBUTES` and `1.32.0`'s text, which here is the
/// refusal alone (`ValidateAndNormalizeEmbeddedActivity` passes the run's queue
/// as the parent, chasm/lib/activity/validator.go:54-67;
/// `CheckInternalPerNsTaskQueueAllowed`, common/primitives/task_queues.go:57-72
/// @ v1.32.0). An empty queue is the run's own, so it is never refused.
fn reject_reserved_activity_task_queue(
    state: &WorkflowState,
    task_queue: &str,
) -> Result<(), Reject> {
    if is_internal_per_ns_task_queue(task_queue)
        && !is_internal_per_ns_task_queue(&state.task_queue.0)
    {
        return Err(Reject::InvalidCommandAttributes {
            cause: WorkflowTaskFailedCause::BadScheduleActivityAttributes,
            message: Some(internal_per_ns_task_queue_refusal(
                task_queue,
                &state.task_queue.0,
            )),
        });
    }
    Ok(())
}

/// Whether `task_queue` is reserved for a per-namespace system worker, which a
/// caller's start, schedule action, child workflow, continue-as-new, activity
/// schedule or activity options update may not name: any name that begins
/// `temporal-sys-per-ns-`, and `temporal-sys-worker-controller-per-ns-tq` exactly
/// (`IsInternalPerNsTaskQueue`, common/primitives/task_queues.go:45-49 @
/// v1.32.0). The comparison is case-sensitive, as v1.32.0's is.
#[must_use]
pub fn is_internal_per_ns_task_queue(task_queue: &str) -> bool {
    task_queue.starts_with(INTERNAL_PER_NS_TASK_QUEUE_PREFIX)
        || task_queue == WORKER_CONTROLLER_PER_NS_TASK_QUEUE
}

/// Whether an event kind records something that happened outside the workflow
/// task — and so buffers while a task is started — following v1.31.0's
/// `bufferEvent` (event_store.go:263-318 @ v1.31.0): every kind buffers except
/// run start and close events, workflow-task events, events written from a
/// worker command, and events written from an update message.
///
/// The match is exhaustive with no wildcard arm, so a new event kind does not
/// compile until it is classified here — a kind left out of an opt-in list
/// would otherwise be appended over a started task's history by omission.
fn is_externally_originated(kind: &HistoryEventKind) -> bool {
    match kind {
        // Run start and close.
        HistoryEventKind::WorkflowExecutionStarted { .. }
        | HistoryEventKind::WorkflowExecutionStartedV2 { .. }
        | HistoryEventKind::WorkflowExecutionStartedV3 { .. }
        | HistoryEventKind::WorkflowExecutionCompleted { .. }
        | HistoryEventKind::WorkflowExecutionFailed { .. }
        | HistoryEventKind::WorkflowExecutionTimedOut { .. }
        | HistoryEventKind::WorkflowExecutionTerminated { .. }
        | HistoryEventKind::WorkflowExecutionContinuedAsNew { .. }
        | HistoryEventKind::WorkflowExecutionCanceled { .. }
        // The workflow task's own events.
        | HistoryEventKind::WorkflowTaskScheduled { .. }
        | HistoryEventKind::WorkflowTaskStarted { .. }
        | HistoryEventKind::WorkflowTaskCompleted { .. }
        | HistoryEventKind::WorkflowTaskFailed { .. }
        | HistoryEventKind::WorkflowTaskTimedOut { .. }
        // Written from a worker command.
        | HistoryEventKind::ActivityTaskScheduled { .. }
        | HistoryEventKind::ActivityTaskCancelRequested { .. }
        | HistoryEventKind::TimerStarted { .. }
        | HistoryEventKind::TimerCanceled { .. }
        | HistoryEventKind::MarkerRecorded { .. }
        | HistoryEventKind::StartChildWorkflowExecutionInitiated { .. }
        | HistoryEventKind::StartChildWorkflowExecutionInitiatedV2 { .. }
        | HistoryEventKind::SignalExternalWorkflowExecutionInitiated { .. }
        | HistoryEventKind::SignalExternalWorkflowExecutionInitiatedChildOnly { .. }
        | HistoryEventKind::RequestCancelExternalWorkflowExecutionInitiated { .. }
        | HistoryEventKind::RequestCancelExternalWorkflowExecutionInitiatedChildOnly { .. }
        | HistoryEventKind::RequestCancelExternalWorkflowExecutionInitiatedWithReason { .. }
        | HistoryEventKind::UpsertWorkflowSearchAttributes { .. }
        | HistoryEventKind::WorkflowPropertiesModified { .. }
        | HistoryEventKind::NexusOperationScheduled { .. }
        | HistoryEventKind::NexusOperationCancelRequested { .. }
        // Written from an update message.
        | HistoryEventKind::WorkflowExecutionUpdateAccepted { .. }
        | HistoryEventKind::WorkflowExecutionUpdateAcceptedV2 { .. }
        | HistoryEventKind::WorkflowExecutionUpdateCompleted { .. }
        | HistoryEventKind::WorkflowExecutionUpdateCompletedV2 { .. }
        | HistoryEventKind::WorkflowExecutionUpdateCompletedV3 { .. } => false,

        // A timer firing buffers, so a CancelTimer in the started task's
        // completion can still win by deleting the buffered fired event
        // (`GetAndRemoveTimerFireEvent` @ v1.31.0;
        // TestCancelTimer_CancelFiredAndBuffered).
        HistoryEventKind::TimerFired { .. }
        | HistoryEventKind::WorkflowExecutionSignaled { .. }
        | HistoryEventKind::WorkflowExecutionCancelRequested { .. }
        | HistoryEventKind::ActivityTaskStartedWithVersion { .. }
        | HistoryEventKind::ActivityTaskStarted { .. }
        | HistoryEventKind::ActivityTaskCompleted { .. }
        | HistoryEventKind::ActivityTaskFailed { .. }
        | HistoryEventKind::ActivityTaskTimedOut { .. }
        | HistoryEventKind::ActivityTaskCanceled { .. }
        | HistoryEventKind::ChildWorkflowExecutionStarted { .. }
        | HistoryEventKind::StartChildWorkflowExecutionFailed { .. }
        | HistoryEventKind::ChildWorkflowExecutionCompleted { .. }
        | HistoryEventKind::ChildWorkflowExecutionFailed { .. }
        | HistoryEventKind::ChildWorkflowExecutionCanceled { .. }
        | HistoryEventKind::ChildWorkflowExecutionTerminated { .. } | HistoryEventKind::ChildWorkflowExecutionTerminatedV2 { .. }
        | HistoryEventKind::ChildWorkflowExecutionTimedOut { .. } | HistoryEventKind::ChildWorkflowExecutionTimedOutV2 { .. }
        | HistoryEventKind::ExternalWorkflowExecutionSignaled { .. }
        | HistoryEventKind::ExternalWorkflowExecutionSignaledV2 { .. }
        | HistoryEventKind::SignalExternalWorkflowExecutionFailed { .. }
        | HistoryEventKind::SignalExternalWorkflowExecutionFailedV2 { .. }
        | HistoryEventKind::ExternalWorkflowExecutionCancelRequested { .. }
        | HistoryEventKind::RequestCancelExternalWorkflowExecutionFailed { .. }
        | HistoryEventKind::RequestCancelExternalWorkflowExecutionFailedV2 { .. }
        | HistoryEventKind::NexusOperationStarted { .. }
        | HistoryEventKind::NexusOperationCompleted { .. }
        | HistoryEventKind::NexusOperationFailed { .. }
        | HistoryEventKind::NexusOperationCanceledWithFailure { .. }
        | HistoryEventKind::NexusOperationCanceled { .. }
        | HistoryEventKind::NexusOperationTimedOut { .. }
        | HistoryEventKind::NexusOperationCancelRequestCompleted { .. }
        | HistoryEventKind::NexusOperationCancelRequestFailed { .. }
        // A pause buffers so a task in flight when the workflow is paused can
        // still complete; the unpause buffers with it to keep their order
        // (named explicitly in `bufferEvent` @ v1.31.0).
        | HistoryEventKind::WorkflowExecutionPaused { .. }
        | HistoryEventKind::WorkflowExecutionUnpaused { .. }
        // Drives the TestBufferedEvents RequestIdInfo {Buffered:true} →
        // {Buffered:false, EventId:14} flip on flush.
        | HistoryEventKind::WorkflowExecutionOptionsUpdated { .. }
        | HistoryEventKind::WorkflowUpdateCallbacksAttached { .. }
        // Written only when a reset reapplies an update onto the new run, where
        // no task is started; v1.31.0's default branch buffers it.
        | HistoryEventKind::WorkflowExecutionUpdateAdmitted { .. }
        | HistoryEventKind::WorkflowExecutionUpdateAdmittedV2 { .. }
        // Decode-only — never written. Classified by v1.31.0's default branch.
        | HistoryEventKind::WorkflowExecutionUpdateRejected { .. } => true,
    }
}

/// Whether `kind` must be held in the buffer rather than appended: a worker
/// holding a started task has a history view frozen at its Started event, and
/// an externally-originated event appended now would land inside that window
/// (or on the ids a speculative or retry task reserved for its own events).
fn should_buffer(state: &WorkflowState, kind: &HistoryEventKind) -> bool {
    let workflow_task_started = state
        .pending_workflow_task
        .as_ref()
        .is_some_and(|pending| pending.started_event_id.is_some());
    workflow_task_started && is_externally_originated(kind)
}

/// A buffered event of the completion class — v1.31.0's `reorderBuffer`
/// bucket that sorts after all other buffered events on flush
/// (event_store.go:413-443 @ v1.31.0), so a completion always lands after its
/// matching `*Started`.
fn is_buffered_resolution_class(kind: &HistoryEventKind) -> bool {
    matches!(
        kind,
        HistoryEventKind::ActivityTaskCompleted { .. }
            | HistoryEventKind::ActivityTaskFailed { .. }
            | HistoryEventKind::ActivityTaskTimedOut { .. }
            | HistoryEventKind::ActivityTaskCanceled { .. }
            | HistoryEventKind::ChildWorkflowExecutionCompleted { .. }
            | HistoryEventKind::ChildWorkflowExecutionFailed { .. }
            | HistoryEventKind::ChildWorkflowExecutionCanceled { .. }
            | HistoryEventKind::ChildWorkflowExecutionTerminated { .. }
            | HistoryEventKind::ChildWorkflowExecutionTerminatedV2 { .. }
            | HistoryEventKind::ChildWorkflowExecutionTimedOut { .. }
            | HistoryEventKind::ChildWorkflowExecutionTimedOutV2 { .. }
            | HistoryEventKind::NexusOperationCompleted { .. }
            | HistoryEventKind::NexusOperationFailed { .. }
            | HistoryEventKind::NexusOperationCanceledWithFailure { .. }
            | HistoryEventKind::NexusOperationCanceled { .. }
            | HistoryEventKind::NexusOperationTimedOut { .. }
    )
}

struct TransitionBuilder {
    /// Mutable working copy of the run state.
    state: WorkflowState,
    /// Wall-clock time for all events in this transition.
    now: OffsetDateTime,
    history_events: SmallVec<[HistoryEvent; 1]>,
    command_annotations: Option<CommandAnnotations>,
    /// Authenticated caller for events authored by this transaction.
    principal: Option<EventPrincipal>,
    /// Attribution aligned one-for-one with `history_events`.
    event_principals: SmallVec<[Option<EventPrincipal>; 8]>,
    request_dedupe_ops: SmallVec<[RequestDedupeOp; 1]>,
    activity_ops: SmallVec<[ActivityOp; 4]>,
    timer_ops: SmallVec<[TimerOp; 4]>,
    dispatch_ops: SmallVec<[DispatchOp; 4]>,
    /// The `TransitionSeq` captured at construction time,
    /// used as the optimistic concurrency fence.
    expected_seq: TransitionSeq,
    /// Where this transition's finishing events begin in `history_events`:
    /// the run of events at its end that v1.31.0 numbers only when it
    /// finishes the write, after its growth checks (`run-growth-limits`
    /// criterion 2.2).
    finishing_from: Option<usize>,
    /// Whether a finishing step is writing events.
    finishing_step: bool,
    /// The run's updates in flight and completed, as a workflow task's
    /// completion found them, against which a worker's message about an
    /// update the run holds neither admitted nor accepted is checked
    /// (`signal-update-limits` criterion 2.13). Zero outside a completion.
    resurrection: UpdateSlots,
    /// The updates that the run held when it closed, and whether each was accepted.
    /// Its state holds none after that, but a message in the same completion may
    /// still name one.
    updates_at_close: std::collections::HashMap<String, bool>,
    /// The updates that a message of this completion has settled without an event. The
    /// run's state doesn't show them, and a later message may still name one.
    settled_updates: std::collections::HashMap<String, SettledUpdate>,
    /// Scheduling also occurs in infallible finishing callbacks. Preserve the
    /// allocation failure until finish, which must never expose a partial copy.
    allocation_error: Option<Reject>,
    /// Attempts in matching whose offer must stay put if this transition
    /// moves the run's legacy build. Captured before any change.
    offers_in_matching: Option<OffersInMatching>,
    /// Only successfully initiated commands in this completion restrict cancellation.
    initiated_child_ids: std::collections::BTreeSet<WorkflowId>,
}

/// How a message settled an update that no event of its completion records. v1.32.0
/// keeps the update in this state until the completion is stored, and takes no other
/// message for it but one that a close turns into an abort
/// (`service/history/workflow/update/update.go:258-278, 747-760 @ v1.32.0`).
#[derive(Clone, Copy, Debug)]
enum SettledUpdate {
    /// A rejection, which no event ever records.
    Rejected,
    /// An acceptance or a response that followed the run's close.
    Aborted,
}

/// The legacy build that offered attempts resolved to when a transition
/// began, and the incarnations that were already due then.
#[derive(Debug)]
struct OffersInMatching {
    /// `None` is the unversioned queue.
    build: Option<BuildId>,
    /// Schedule event, attempt and stamp of each due attempt. A schedule
    /// event names one activity of the run, so no ID is copied.
    attempts: SmallVec<[(i64, u32, u64); 4]>,
}

impl OffersInMatching {
    // An attempt due at or before the transition's time is in matching or
    // is about to be, as v1.32.0's transfer or retry timer task would have
    // pushed it with the directive it read then. An attempt still in
    // backoff records nothing and resolves afresh when its timer fires
    // (service/history/timer_queue_active_task_executor.go:591-610 @ v1.32.0).
    // An unversioned run captures too, because a completion that records an
    // opted-in stamp moves its attempts' resolution from unversioned workers
    // to a build. The build is read only when an attempt is due.
    fn capture(state: &WorkflowState, now: OffsetDateTime) -> Option<Self> {
        let attempts: SmallVec<[(i64, u32, u64); 4]> = state
            .activities
            .values()
            .filter(|activity| {
                state.keeps_offer_on_move(activity)
                    && activity
                        .current_attempt_scheduled_at
                        .is_none_or(|due| due <= now)
            })
            .map(|activity| (activity.schedule_event_id, activity.attempt, activity.stamp))
            .collect();
        (!attempts.is_empty()).then(|| Self {
            build: state.compatible_legacy_build(),
            attempts,
        })
    }
}

/// Forget the run's lost updates before the kernel applies its next command:
/// the admitted, unaccepted updates whose requests `held` says the owner no
/// longer holds, and that no WorkflowExecutionUpdateAdmitted event records.
///
/// A restart, or a move of the run to another node, loses the requests of the
/// updates the run admitted, while their ids stay in this state. v1.31.0 keeps
/// such an update only in memory and forgets it when it reloads the run
/// (`NewRegistry`, `service/history/workflow/update/registry.go:168-224 @
/// v1.31.0`), so a client's retry is admitted as a new update. The runtime
/// calls this on the state it loaded, with its view of the requests it holds,
/// immediately before the kernel applies a command, so the change lands in
/// that command's transition and records no event. A request is held from
/// before its update's admission until the update leaves the admitted set or the
/// run's shard leaves the node, so an owner forgets nothing that it admitted since
/// it took the shard. A reader may call it on its own copy of the state, to see the
/// run as the next command will.
///
/// A speculative workflow task that no worker has started and that has no
/// update left to carry goes too: v1.31.0 keeps speculative tasks only in
/// memory, so a reload drops it (`updateworkflow/api.go:216-251 @ v1.31.0`).
/// A started one stays, so that its worker's completion can still be taken. If it
/// can't, [`Command::ForgetLostWorkflowTask`] drops the task.
pub fn forget_lost_updates(state: &mut WorkflowState, held: impl Fn(&str) -> bool) {
    let history_admitted = &state.history_admitted_updates;
    state
        .admitted_updates
        .retain(|update_id| history_admitted.contains(update_id) || held(update_id));
    let idle_speculative = state.pending_workflow_task.as_ref().is_some_and(|task| {
        task.task_type == WorkflowTaskType::Speculative && task.started_event_id.is_none()
    });
    if idle_speculative && !state.has_admitted_update_to_send() {
        state.pending_workflow_task = None;
    }
}

/// Keep the history-admitted set within the admitted ids, which an update
/// leaves when the worker accepts or rejects it or the run closes.
fn keep_history_admitted_within_admitted(state: &mut WorkflowState) {
    let admitted = &state.admitted_updates;
    // Rejection, ignored delivery and closure all end a hold without
    // producing an attachment (service/history/workflow/update/update.go:729-745 @ v1.32.0).
    state
        .held_update_callbacks
        .retain(|id, _| admitted.contains(id));
    state
        .history_admitted_updates
        .retain(|update_id| admitted.contains(update_id));
}

/// A run's updates in flight, admitted or accepted, and completed, for the
/// total limit's check when a completion re-admits an update.
#[derive(Clone, Copy, Debug, Default)]
struct UpdateSlots {
    in_flight: usize,
    completed: usize,
}

impl UpdateSlots {
    /// The slots a completion starts from. The runtime forgot the run's lost
    /// updates before the completion, so its admitted updates are the ones
    /// v1.31.0 still holds after a reload (`update/registry.go:189-204 @
    /// v1.31.0`).
    fn at_completion(state: &WorkflowState) -> Self {
        Self {
            in_flight: state.admitted_updates.len() + state.pending_updates.len(),
            completed: state.completed_update_count as usize,
        }
    }
}

impl TransitionBuilder {
    /// Create a new builder from the current state and a
    /// wall-clock timestamp.
    fn new(state: WorkflowState, now: OffsetDateTime, principal: Option<EventPrincipal>) -> Self {
        let expected_seq = state.transition_seq;
        // Upstream suppresses only a principal whose type AND name are empty;
        // a half-empty authenticated identity remains attributable
        // (`common/headers/headers.go:148-162 @ v1.31.0`).
        let principal = principal.filter(|principal| !principal.is_empty());
        let offers_in_matching = OffersInMatching::capture(&state, now);
        Self {
            state,
            now,
            history_events: SmallVec::new(),
            command_annotations: None,
            principal,
            event_principals: SmallVec::new(),
            request_dedupe_ops: SmallVec::new(),
            activity_ops: SmallVec::new(),
            timer_ops: SmallVec::new(),
            dispatch_ops: SmallVec::new(),
            expected_seq,
            finishing_from: None,
            finishing_step: false,
            resurrection: UpdateSlots::default(),
            updates_at_close: Default::default(),
            settled_updates: Default::default(),
            allocation_error: None,
            offers_in_matching,
            initiated_child_ids: Default::default(),
        }
    }

    /// The total limit's check for a worker's message about an update the run
    /// holds neither admitted nor accepted. v1.31.0 makes it first, whatever
    /// the message, before it looks for a request to re-admit the update from
    /// (`TryResurrect`, `update/registry.go:238-249`; its error returns from
    /// the completion without failing the task because it isn't an
    /// `InvalidArgument`, `workflow_task_completed_handler.go:367-376,
    /// 1450-1459 @ v1.31.0`).
    fn check_resurrection(&self, total_limit: usize) -> Result<(), Reject> {
        crate::limits::check_update_total(
            total_limit,
            self.resurrection.in_flight,
            self.resurrection.completed,
        )
        .map_err(Reject::UpdateLimitExceeded)
    }

    /// [`Self::check_resurrection`] for a message about an update the run still
    /// counts as admitted but holds no request for. v1.32.0's registry holds no
    /// such update, so its count at the check is one lower than this run's
    /// in-flight count, which includes the update
    /// (`update/registry.go:238-247, 438-453 @ v1.32.0`).
    fn check_resurrection_of_admitted(&self, total_limit: usize) -> Result<(), Reject> {
        crate::limits::check_update_total(
            total_limit,
            self.resurrection.in_flight.saturating_sub(1),
            self.resurrection.completed,
        )
        .map_err(Reject::UpdateLimitExceeded)
    }

    /// [`Self::check_resurrection`], then count the re-admitted update in
    /// flight for the rest of the completion, as v1.31.0's registry holds it
    /// until the completion commits.
    fn resurrect_update(&mut self, total_limit: usize) -> Result<(), Reject> {
        self.check_resurrection(total_limit)?;
        self.resurrection.in_flight = self.resurrection.in_flight.saturating_add(1);
        Ok(())
    }

    /// Whether the run holds the update, held it when it closed, or has completed it, or
    /// an earlier message of this completion has settled it.
    fn knows_update(&self, id: &str) -> bool {
        self.settled_updates.contains_key(id)
            || self.updates_at_close.contains_key(id)
            || self.state.pending_updates.contains_key(id)
            || self.state.admitted_updates.contains(id)
            || self.state.completed_updates.contains(id)
    }

    /// Whether this transition completed the update.
    fn completed_here(&self, update_id: &str) -> bool {
        self.history_events.iter().any(|event| {
            matches!(
                &event.kind,
                HistoryEventKind::WorkflowExecutionUpdateCompleted { update_id: id, .. }
                    | HistoryEventKind::WorkflowExecutionUpdateCompletedV2 { update_id: id, .. }
                    | HistoryEventKind::WorkflowExecutionUpdateCompletedV3 { update_id: id, .. }
                    if id == update_id
            )
        })
    }

    /// Refuse a message for an update that this completion has settled already
    /// (`service/history/workflow/update/update.go:617-619, 716-718, 779-781
    /// @ v1.32.0`). `message_type` names the message as Go's `%T` prints it.
    fn check_unsettled(&self, update_id: &str, message_type: &str) -> Result<(), Reject> {
        let state_name = match self.settled_updates.get(update_id) {
            None => return Ok(()),
            Some(SettledUpdate::Rejected) => "ProvisionallyCompleted",
            Some(SettledUpdate::Aborted) => "ProvisionallyAborted",
        };
        Err(invalid_update_transition(
            update_id,
            message_type,
            state_name,
        ))
    }

    /// Abort an update that a message names after the run's close. One that an earlier
    /// workflow task completed stays completed
    /// (`service/history/workflow/update/abort_reason.go:52-68 @ v1.32.0`).
    fn abort_update(&mut self, update_id: String) {
        let completed_before = self.state.completed_updates.contains(&update_id)
            && !self.updates_at_close.contains_key(&update_id)
            && !self.completed_here(&update_id);
        if !completed_before {
            self.settled_updates
                .insert(update_id, SettledUpdate::Aborted);
        }
    }

    // Each distinct request gets its own event. An external attachment
    // buffers during a started task, whereas held requests belong inside
    // the accepting task, before any subsequent protocol message
    // (service/history/workflow/update/update.go:466-499,653-657 @ v1.32.0).
    fn attach_update_callbacks(
        &mut self,
        options: WorkflowUpdateOptionsUpdate,
        external: bool,
    ) -> bool {
        if holds_start_or_update_id(&self.state, &options.attached_request_id) {
            return false;
        }
        let id = options.attached_request_id.clone();
        let kind = HistoryEventKind::WorkflowUpdateCallbacksAttached {
            workflow_update_options: vec![options],
        };
        let event_id = if external {
            self.append_external(kind)
        } else {
            self.emit(kind)
        };
        record_attachment_id(&mut self.state, id, event_id);
        true
    }

    /// Track where this transition's finishing events begin. v1.31.0 numbers
    /// an externally originated event only when it flushes it
    /// (event_store.go:74-95 @ v1.31.0), and it runs its finishing steps when
    /// it closes the transaction, after the growth checks
    /// (mutable_state_impl.go:7086-7100, 7191-7250 @ v1.31.0). Any other event
    /// was numbered while handling the request, and since v1.31.0 numbers
    /// events in order, so was every event before it.
    fn track_finishing(&mut self, kind: &HistoryEventKind) {
        if self.finishing_step || is_externally_originated(kind) {
            self.finishing_from.get_or_insert(self.history_events.len());
        } else {
            self.finishing_from = None;
        }
    }

    /// Run `step` as a finishing step, whose events v1.31.0 writes when it
    /// closes the transaction.
    fn finishing<T>(&mut self, step: impl FnOnce(&mut Self) -> T) -> T {
        let outer = std::mem::replace(&mut self.finishing_step, true);
        let result = step(self);
        self.finishing_step = outer;
        result
    }

    /// Append a history event and return its assigned event
    /// ID. Event IDs are contiguous within a transition.
    fn emit(&mut self, kind: HistoryEventKind) -> i64 {
        self.emit_at(self.now, kind)
    }

    /// [`Self::emit`] with an explicit timestamp, for events whose recorded
    /// time predates the transition applying them — e.g. a transient WFT's
    /// late-materialized Scheduled/Started pair carries the task's actual
    /// schedule/start times, not the completion time
    /// (`workflowTask.ScheduledTime` / `workflowTask.StartedTime` in
    /// `AddWorkflowTaskCompletedEvent`,
    /// workflow_task_state_machine.go:768-800 @ v1.31.0).
    fn emit_at(&mut self, happened_at: OffsetDateTime, kind: HistoryEventKind) -> i64 {
        self.track_finishing(&kind);
        let event_id = self.state.last_event_id + 1;
        self.state.last_event_id = event_id;
        // Consume once, before counting external payloads in the whole event
        // (service/history/workflow/external_payload_size.go:13-31 @ v1.32.0).
        let annotations = self.command_annotations.take().unwrap_or_default();
        let event = HistoryEvent {
            event_group_markers: annotations.event_group_markers,
            user_metadata: annotations.user_metadata,
            event_id,
            happened_at,
            kind,
        };
        let (count, size) = crate::event::external_payload_stats_for_event(&event);
        self.state.external_payload_count += count;
        self.state.external_payload_size_bytes += size;
        self.history_events.push(event);
        self.event_principals.push(self.principal.clone());
        event_id
    }

    /// Hold an event on durable state instead of appending it: no event id is
    /// consumed and `last_event_id` is untouched until the WFT closes and
    /// [`Self::flush_buffered`] emits it (spec: kernel-event-buffering
    /// Req 2.1, 6.1.1).
    fn buffer(&mut self, happened_at: OffsetDateTime, kind: HistoryEventKind) {
        self.state
            .buffered_events
            .push(crate::state::BufferedEvent {
                admitted_at: happened_at,
                kind,
                principal: self.principal.clone(),
            });
    }

    /// The one way an externally-originated event enters a transition.
    ///
    /// While a workflow task is started the event is buffered and the
    /// [`BUFFERED_EVENT_ID`] sentinel is returned, so a caller that records a
    /// started-event id (`ActivityTaskStarted`, `ChildWorkflowExecutionStarted`)
    /// stores the sentinel and the flush wires the real id in later — v1.31.0's
    /// `EventStore::add` split (event_store.go:74-93 @ v1.31.0). Otherwise a
    /// scheduled speculative task is converted first, so its Scheduled event
    /// takes the id the task reserved and the event follows it; v1.31.0 gets
    /// the same order by converting at transaction close before flushing its
    /// buffer (`closeTransactionHandleSpeculativeWorkflowTask`,
    /// mutable_state_impl.go:7238-7251 @ v1.31.0), while this builder numbers
    /// each event as it is appended, so the conversion has to come first here.
    /// Returns the event's real id when it is appended.
    fn append_external(&mut self, kind: HistoryEventKind) -> i64 {
        self.append_external_at(self.now, kind)
    }

    /// Materialized transient starts retain their original time without changing
    /// the transition clock used for the following terminal event.
    fn append_external_at(&mut self, happened_at: OffsetDateTime, kind: HistoryEventKind) -> i64 {
        debug_assert!(
            is_externally_originated(&kind),
            "append_external is for externally-originated events: {kind:?}"
        );
        if should_buffer(&self.state, &kind) {
            self.buffer(happened_at, kind);
            return BUFFERED_EVENT_ID;
        }
        self.finishing(Self::materialize_scheduled_speculative);
        self.emit_at(happened_at, kind)
    }

    /// Drain `buffered_events` into history in admission order, assigning
    /// contiguous event ids continuing from the last emitted event, and
    /// return how many events were flushed. Called at every WFT-close site
    /// (completed / failed / timed-out / forced close). Flushed events keep
    /// their admission timestamps (v1.31.0 buffered events are fully formed
    /// at admission except the id; `EventStore::add`, event_store.go:74).
    /// The flush applies v1.31.0's `reorderBuffer` (event_store.go:413-443):
    /// a stable partition that moves completion/resolution-class events
    /// ([`is_buffered_resolution_class`]) after all other buffered events, so a
    /// resolution always follows its matching `*Started`. Ids are assigned in
    /// that order (`FlushBufferToCurrentBatch` allocates AFTER reordering,
    /// event_store.go:131-168), then `wireEventIDs` (event_store.go:339-406)
    /// back-patches each resolution's `started_event_id` from the real id its
    /// buffered `*Started` just received (keyed by the activity's scheduled id
    /// or the child's initiated id).
    /// A buffered `WorkflowExecutionOptionsUpdated` flips its `RequestIdInfo`
    /// from `buffered:true, event_id:0` to the real id here (`TestBufferedEvents`).
    /// The runtime relies on the transition that ends the task to write the buffer:
    /// it looks for a signal's event in the first batch from its request record on
    /// (`record_is_a_signals`, `crates/tokeira-runtime/src/signal_limits.rs`).
    fn flush_buffered(&mut self) -> usize {
        let buffered = std::mem::take(&mut self.state.buffered_events);
        let count = buffered.len();
        if count == 0 {
            return 0;
        }
        // reorderBuffer: non-resolution events first (admission order), then
        // resolution events (admission order) — a stable two-way partition.
        let (mut ordered, resolutions): (
            Vec<crate::state::BufferedEvent>,
            Vec<crate::state::BufferedEvent>,
        ) = buffered
            .into_iter()
            .partition(|event| !is_buffered_resolution_class(&event.kind));
        ordered.extend(resolutions);

        // Origin event id (an activity's scheduled id, a child's initiated id)
        // -> real started event id, for completions whose `*Started` also
        // buffered in this batch (the reorder above puts them after it). One
        // map serves both: origin ids are distinct events of the same run.
        let mut started_by_origin: std::collections::HashMap<i64, i64> =
            std::collections::HashMap::new();
        for event in ordered {
            let event_id = self.state.last_event_id + 1;
            self.state.last_event_id = event_id;
            let mut kind = event.kind;
            match &mut kind {
                HistoryEventKind::ActivityTaskStartedWithVersion {
                    activity_id,
                    scheduled_event_id,
                    ..
                }
                | HistoryEventKind::ActivityTaskStarted {
                    activity_id,
                    scheduled_event_id,
                    ..
                } => {
                    started_by_origin.insert(*scheduled_event_id, event_id);
                    // Back-fill the durable activity's started id so a resolution
                    // arriving AFTER this flush (activity still running when the
                    // WFT closed) references the real id, not the sentinel.
                    if let Some(activity) = self.state.activities.get_mut(&*activity_id)
                        && activity.started_event_id == Some(BUFFERED_EVENT_ID)
                    {
                        activity.started_event_id = Some(event_id);
                    }
                }
                // Wire both outcomes in this buffer and outcomes delivered
                // after flush to this initiation's real Started event
                // (service/history/historybuilder/event_store.go:411-439 @ v1.32.0,
                // service/history/workflow/mutable_state_impl.go:8604-8618 @ v1.32.0).
                HistoryEventKind::ChildWorkflowExecutionStarted {
                    child_workflow_id,
                    initiated_event_id,
                    ..
                } => {
                    started_by_origin.insert(*initiated_event_id, event_id);
                    if let Some(child) = self.state.children.get_mut(initiated_event_id)
                        && child.child_workflow_id == *child_workflow_id
                        && child.started_event_id == Some(BUFFERED_EVENT_ID)
                    {
                        child.started_event_id = Some(event_id);
                    }
                    if let Some(release) =
                        self.state.outbound.as_mut().and_then(|outbound| {
                            outbound.child_releases.get_mut(initiated_event_id)
                        })
                    {
                        release.parent_started_event_id = Some(event_id);
                    }
                }
                HistoryEventKind::ChildWorkflowExecutionCompleted {
                    initiated_event_id,
                    started_event_id,
                    ..
                }
                | HistoryEventKind::ChildWorkflowExecutionFailed {
                    initiated_event_id,
                    started_event_id,
                    ..
                }
                | HistoryEventKind::ChildWorkflowExecutionCanceled {
                    initiated_event_id,
                    started_event_id,
                    ..
                }
                | HistoryEventKind::ChildWorkflowExecutionTerminated {
                    initiated_event_id,
                    started_event_id,
                    ..
                }
                | HistoryEventKind::ChildWorkflowExecutionTerminatedV2 {
                    initiated_event_id,
                    started_event_id,
                    ..
                }
                | HistoryEventKind::ChildWorkflowExecutionTimedOut {
                    initiated_event_id,
                    started_event_id,
                    ..
                }
                | HistoryEventKind::ChildWorkflowExecutionTimedOutV2 {
                    initiated_event_id,
                    started_event_id,
                    ..
                } => {
                    if let Some(real_started) = started_by_origin.get(initiated_event_id) {
                        *started_event_id = *real_started;
                    }
                }
                HistoryEventKind::ActivityTaskCompleted {
                    scheduled_event_id,
                    started_event_id,
                    ..
                }
                | HistoryEventKind::ActivityTaskFailed {
                    scheduled_event_id,
                    started_event_id,
                    ..
                }
                | HistoryEventKind::ActivityTaskTimedOut {
                    scheduled_event_id,
                    started_event_id,
                    ..
                }
                | HistoryEventKind::ActivityTaskCanceled {
                    scheduled_event_id,
                    started_event_id,
                    ..
                } => {
                    if let Some(real_started) = started_by_origin.get(scheduled_event_id) {
                        *started_event_id = *real_started;
                    }
                }
                // Only the outer request id is backfilled on flush. An id
                // nested in workflow_update_options stays known and buffered
                // (service/history/historybuilder/event_store.go:441-445 and
                // service/history/workflow/mutable_state_impl.go:8632-8635 @ v1.32.0).
                HistoryEventKind::WorkflowExecutionOptionsUpdated {
                    attached_request_id: Some(request_id),
                    ..
                } => {
                    if let Some(info) = self.state.request_id_infos.get_mut(request_id) {
                        info.event_id = event_id;
                        info.buffered = false;
                    }
                }
                _ => {}
            }
            self.track_finishing(&kind);
            self.history_events.push(HistoryEvent {
                event_group_markers: Vec::new(),
                user_metadata: None,
                event_id,
                happened_at: event.admitted_at,
                kind,
            });
            // The admitting transaction owns attribution. Using the flusher's
            // principal here would let a later workflow-task completion rewrite
            // the audit identity of an earlier signal or cancel.
            self.event_principals.push(event.principal);
        }
        count
    }

    /// v1.31.0's `closeTransactionHandleBufferedEventsLimit`
    /// (mutable_state_impl.go:8191-8231): when the buffered batch exceeds
    /// [`limits::MAXIMUM_BUFFERED_EVENTS_BATCH`] events, or
    /// [`limits::MAXIMUM_BUFFERED_EVENTS_SIZE_IN_BYTES`] of the payloads they
    /// carry (`run-growth-limits` criterion 2.7), while a workflow task is
    /// started, force-fail that
    /// task with `FORCE_CLOSE_COMMAND`, flush the buffered batch, and schedule a
    /// task at the failure's attempt (transient above 1). The workflow SURVIVES
    /// and every buffered event is preserved — distinct from a size-limit terminate
    /// (`TestMaxBufferedEventsLimit` / `TestRateLimitBufferedEvents`: exactly
    /// one `WorkflowTaskFailed(FORCE_CLOSE_COMMAND)`, all 101 signals delivered).
    /// Returns true if it fired. [`Self::finish`] calls it at the end of every
    /// transition, whichever kind of event buffered.
    fn enforce_buffered_event_limit(&mut self) -> bool {
        let buffered_size: usize = self
            .state
            .buffered_events
            .iter()
            .map(|event| crate::payload_size::buffered_event_payload_size(&event.kind))
            .sum();
        if self.state.buffered_events.len() <= limits::MAXIMUM_BUFFERED_EVENTS_BATCH
            && buffered_size <= limits::MAXIMUM_BUFFERED_EVENTS_SIZE_IN_BYTES
        {
            return false;
        }
        let Some(pending) = self.state.pending_workflow_task.clone() else {
            return false;
        };
        let Some(started_event_id) = pending.started_event_id else {
            return false;
        };
        // Only an attempt-1 task persists a WorkflowTaskFailed event (transient
        // retries write none — workflow_task_state_machine.go:892-895 @ v1.31.0).
        if pending.attempt == 1 {
            // A started SPECULATIVE task has written neither its Scheduled nor
            // its Started event: write them at the reserved ids first, so the
            // Failed event names events that exist. v1.31.0 fails the task
            // through `failWorkflowTask` (workflow/util.go:26-48), whose
            // `AddWorkflowTaskFailedEvent` does the same for a speculative task
            // (workflow_task_state_machine.go:865-891 @ v1.31.0).
            let (scheduled_event_id, started_event_id) =
                if pending.task_type == WorkflowTaskType::Speculative {
                    self.write_started_speculative(&pending)
                } else {
                    (pending.scheduled_event_id, started_event_id)
                };
            self.emit(HistoryEventKind::WorkflowTaskFailed {
                logical_seq: pending.logical_seq,
                scheduled_event_id,
                started_event_id,
                failure_cause: WorkflowTaskFailedCause::ForceCloseCommand,
                failure_details: None,
                identity: WorkerIdentity("history-service".to_string()),
                base_run_id: None,
                new_run_id: None,
                fork_event_version: None,
                fork_event_id: None,
            });
            self.state.last_workflow_task_problem = Some(WorkflowTaskProblem::Failed(
                WorkflowTaskFailedCause::ForceCloseCommand,
            ));
        }
        // This force-fail funnels through the same `failWorkflowTask(true)`
        // bookkeeping as an explicit failure in v1.31.0
        // (mutable_state_impl.go:8220 @ v1.31.0): a non-sticky occurrence
        // advances the consecutive-problem accumulator; a sticky one drops
        // the affinity instead.
        let sticky_was_set = self
            .state
            .sticky
            .as_ref()
            .is_some_and(|sticky| !sticky.sticky_queue.0.is_empty());
        if sticky_was_set {
            self.state.sticky = None;
        } else {
            self.state.workflow_task_attempts_since_last_success = self
                .state
                .workflow_task_attempts_since_last_success
                .saturating_add(1);
        }
        // The failure flushes before scheduling, so scheduling sees no buffer
        // that could reset the attempt. This also preserves the failure attempt
        // while paused, until unpause schedules the retry (service/history/workflow/
        // util.go:26-69 and workflow_task_state_machine.go:332-337,1003-1028 @ v1.31.0).
        self.flush_buffered();
        self.state.workflow_task_attempt = if sticky_was_set {
            1
        } else {
            self.state.workflow_task_attempt + 1
        };
        self.state.pending_workflow_task = None;
        self.state.workflow_task_redirect_counter = 0;
        self.schedule_workflow_task();
        true
    }

    /// Convert a SCHEDULED (not yet started) SPECULATIVE workflow task to
    /// NORMAL because non-update history is about to append: materialize its
    /// `WorkflowTaskScheduled` event NOW — at the id the task reserved, with
    /// the original scheduled time and attempt — flip the task mode, and
    /// rewire `scheduled_event_id` to the real id. [`Self::append_external`]
    /// calls this before appending any externally-originated event, and the
    /// schedule-to-start timeout before its timed-out event, so the Scheduled
    /// event comes first: the corpus ordering Scheduled(5), Signaled(6),
    /// Started(7) (`TestScheduledSpeculativeWorkflowTask_ConvertToNormal`
    /// `BecauseOfSignal`), and the same for a child, activity, Nexus or timer
    /// event.
    ///
    /// v1.31.0 equivalent: any transaction close with a pending speculative
    /// WFT converts it, and the conversion's WT events are deliberately
    /// ordered ahead of the flushed buffer ("WT related events (WTScheduled,
    /// in particular) need to go first",
    /// `closeTransactionHandleSpeculativeWorkflowTask`,
    /// mutable_state_impl.go:7238-7251 +
    /// `convertSpeculativeWorkflowTaskToNormal`,
    /// workflow_task_state_machine.go:1466-1530 @ v1.31.0 — the scheduled
    /// event must land at the task's virtual id, hence before any other
    /// append). A STARTED speculative task is untouched here: bufferable
    /// events buffer against it and the completion/timeout paths late-
    /// materialize both events.
    ///
    /// No-op for normal/transient or started tasks, so every pre-append site
    /// can call it unconditionally.
    fn materialize_scheduled_speculative(&mut self) {
        let Some(pending) = self.state.pending_workflow_task.clone() else {
            return;
        };
        if pending.task_type != WorkflowTaskType::Speculative || pending.started_event_id.is_some()
        {
            return;
        }
        let scheduled = self.emit_at(
            pending.scheduled_at,
            HistoryEventKind::WorkflowTaskScheduled {
                logical_seq: pending.logical_seq,
                task_queue: self.state.task_queue.clone(),
                workflow_task_timeout: self.state.workflow_task_timeout,
                attempt: pending.attempt,
            },
        );
        let current = self
            .state
            .pending_workflow_task
            .as_mut()
            .expect("pending workflow task was just observed");
        current.task_type = WorkflowTaskType::Normal;
        current.scheduled_event_id = scheduled;
    }

    /// Write a started SPECULATIVE task's `WorkflowTaskScheduled` and
    /// `WorkflowTaskStarted` at its reserved ids, ahead of an event that
    /// closes it here — the materialization v1.31.0's
    /// `AddWorkflowTaskFailedEvent` performs for a speculative task
    /// (workflow_task_state_machine.go:865-891 @ v1.31.0). Both carry the
    /// task's own schedule and start times. Returns the two ids.
    fn write_started_speculative(&mut self, pending: &PendingWorkflowTask) -> (i64, i64) {
        let scheduled = self.emit_at(
            pending.scheduled_at,
            HistoryEventKind::WorkflowTaskScheduled {
                logical_seq: pending.logical_seq,
                task_queue: self.state.current_workflow_task_queue().clone(),
                workflow_task_timeout: self.state.workflow_task_timeout,
                attempt: pending.attempt,
            },
        );
        let started = self.emit_at(
            pending.started_at.unwrap_or(self.now),
            HistoryEventKind::WorkflowTaskStarted {
                worker_version: None,
                build_id_redirect_counter: self.state.workflow_task_redirect_counter,
                logical_seq: pending.logical_seq,
                scheduled_event_id: scheduled,
                attempt: pending.attempt,
                identity: WorkerIdentity(String::new()),
                request_id: format!("transient-materialize-{}", pending.logical_seq.0),
                // Materialization copies the Advice decided at the attempt's
                // start; it never recomputes it against the thresholds in force
                // now (stored task info, workflow_task_state_machine.go:790-794,
                // 881-885, 954-958 @ v1.31.0).
                history_size_bytes: pending.advice.history_size_bytes,
                suggest_continue_as_new: pending.advice.suggest_continue_as_new,
                suggest_continue_as_new_reasons: pending
                    .advice
                    .suggest_continue_as_new_reasons
                    .clone(),
                target_worker_deployment_version_changed: pending
                    .target_worker_deployment_version_changed,
                target_version_changed_enabled: pending.target_version_changed_enabled,
                target_revision_number: pending.target_revision_number,
                target_deployment_version: pending.target_deployment_version.clone(),
            },
        );
        (scheduled, started)
    }

    /// Fail a started WFT with cause `ForceCloseCommand` as the first step of
    /// a forced workflow close (terminate / workflow timeout), so the close
    /// batch's first event is the resulting `WorkflowTaskFailed`
    /// (`failWorkflowTask` via `TerminateWorkflow`/`TimeoutWorkflow`,
    /// `service/history/workflow/util.go:26,71,115 @ v1.31.0`). No-op when no
    /// WFT is started. The identity is the internal history-service identity
    /// (`consts.IdentityHistoryService`, const.go:13 @ v1.31.0).
    fn force_close_started_workflow_task(&mut self) {
        let Some(pending) = self.state.pending_workflow_task.clone() else {
            return;
        };
        let Some(started_event_id) = pending.started_event_id else {
            return;
        };
        // v1.31.0's terminate tail still runs `failWorkflowTask(true)`
        // bookkeeping for the force-closed task (event or not), so the
        // consecutive-problem accumulator advances under the usual
        // non-sticky rule even though the run closes right after
        // (workflow/util.go:115-130 @ v1.31.0).
        let sticky_was_set = self
            .state
            .sticky
            .as_ref()
            .is_some_and(|sticky| !sticky.sticky_queue.0.is_empty());
        if sticky_was_set {
            self.state.sticky = None;
        } else {
            self.state.workflow_task_attempts_since_last_success = self
                .state
                .workflow_task_attempts_since_last_success
                .saturating_add(1);
        }
        // Force-closing a TRANSIENT (attempt>1) task writes nothing — its
        // Scheduled/Started were never persisted, so there is no event to fail
        // ("Failing transient WT doesn't create any events at all and
        // wtFailedEvent is nil", workflow/util.go:118-120 @ v1.31.0; Req B.5).
        // The close batch's first event is then the terminal event itself.
        if pending.attempt > 1 {
            self.state.pending_workflow_task = None;
            return;
        }
        // A started SPECULATIVE task converts before it is force-failed:
        // Scheduled + Started persist late so the Failed event references
        // real ids. A merely SCHEDULED speculative task never reaches here (no
        // started id) and leaves no trace.
        let (scheduled_event_id, started_event_id) =
            if pending.task_type == WorkflowTaskType::Speculative {
                self.write_started_speculative(&pending)
            } else {
                (pending.scheduled_event_id, started_event_id)
            };
        self.emit(HistoryEventKind::WorkflowTaskFailed {
            logical_seq: pending.logical_seq,
            scheduled_event_id,
            started_event_id,
            failure_cause: WorkflowTaskFailedCause::ForceCloseCommand,
            failure_details: None,
            identity: WorkerIdentity("history-service".to_string()),
            base_run_id: None,
            new_run_id: None,
            fork_event_version: None,
            fork_event_id: None,
        });
        self.state.last_workflow_task_problem = Some(WorkflowTaskProblem::Failed(
            WorkflowTaskFailedCause::ForceCloseCommand,
        ));
        // The force-failed task is not retried — the run is about to close.
        self.state.pending_workflow_task = None;
    }

    /// Shared terminate tail: force-close a started WFT, flush buffered
    /// events, emit `WorkflowExecutionTerminated`, close as `Terminated`
    /// (deleting the timers and keeping the activities), and apply the parent
    /// close policy. Ordering per `TerminateWorkflow` (util.go:115 @ v1.31.0):
    /// WorkflowTaskFailed(ForceCloseCommand) → flushed buffered events →
    /// WorkflowExecutionTerminated.
    fn terminate_run(
        &mut self,
        reason: String,
        details: Option<Payloads>,
        identity: String,
        links: Vec<Link>,
    ) {
        self.force_close_started_workflow_task();
        self.flush_buffered();
        self.emit(HistoryEventKind::WorkflowExecutionTerminated {
            reason,
            details,
            identity,
            links,
        });
        self.close(ExecutionStatus::Terminated);
        self.apply_parent_close_policy();
    }

    fn allocate_workflow_task_seq(&mut self) -> Option<LogicalTaskSeq> {
        if self.allocation_error.is_some() {
            return None;
        }
        match allocate_workflow_task_seq(&mut self.state) {
            Ok(sequence) => Some(sequence),
            Err(error) => {
                self.allocation_error = Some(error);
                None
            }
        }
    }

    /// Schedule a workflow task: emit the scheduled event,
    /// set the pending WFT on state, and push a dispatch op.
    /// No-ops if the workflow is paused.
    fn schedule_workflow_task(&mut self) {
        self.schedule_workflow_task_typed(WorkflowTaskType::Normal);
    }

    /// Schedule a workflow task for a Nexus operation's event. v1.31.0 does it
    /// when it closes the transaction, for every event a state machine marks
    /// as a workflow task trigger (`closeTransactionHandleWorkflowTaskScheduling`,
    /// mutable_state_impl.go:7209-7236;
    /// `components/nexusoperations/events.go @ v1.31.0`).
    fn schedule_workflow_task_on_close(&mut self) {
        self.finishing(Self::schedule_workflow_task);
    }

    /// Fence and regenerate delivery for an unstarted WFT after its deployment target changes.
    ///
    /// Temporal bumps `WorkflowTaskStamp` and regenerates the scheduling task
    /// without changing history (service/history/workflow/mutable_state_impl.go:9861-9892 @ v1.32.0).
    /// Tokeira's broker token is `logical_seq`, so advancing that internal value
    /// makes any already-offered task stale while the replacement effect carries
    /// the same history schedule id and attempt. The effect remains declarative:
    /// only the runtime performs the eventual queue write.
    fn redispatch_pending_workflow_task_for_transition(&mut self) {
        let Some(mut pending) = self.state.pending_workflow_task.clone() else {
            return;
        };
        if pending.started_event_id.is_some() || pending.task_type == WorkflowTaskType::Speculative
        {
            return;
        }

        let Some(logical_seq) = self.allocate_workflow_task_seq() else {
            return;
        };
        self.state.wft_stamp = self.state.wft_stamp.saturating_add(1);
        pending.logical_seq = logical_seq;
        pending.clear_start_target();
        self.state.pending_workflow_task = Some(pending);
        self.dispatch_ops.push(DispatchOp::EnqueueWorkflowTask {
            queue: QueueKey {
                namespace_id: self.state.namespace_id,
                task_queue: self.state.task_queue.clone(),
                task_kind: tokeira_types::TaskKind::Workflow,
                // A transition uses auto-upgrade. Naming a build here would bypass
                // routing if current changed before publication (service/history/workflow/util.go:216-225
                // and service/matching/task_queue_partition_manager.go:2355-2374 @ v1.32.0).
                deployment: None,
                build_id: None,
            },
            logical_seq,
            sticky_preferred: None,
            normal_task_queue: Some(self.state.task_queue.clone()),
            speculative: false,
            priority: self.state.priority.clone(),
        });
    }

    fn redispatch_pending_activities(&mut self, elapsed: Duration) {
        refresh_pending_activities(&mut self.state, elapsed);
        for activity in self
            .state
            .activities
            .values()
            .filter(|a| a.started_at.is_none())
        {
            self.activity_ops.push(ActivityOp::Upsert(activity.clone()));
            // Paused attempts still fence old offers. Unpause derives their
            // replacement from the latest state. Backoff keeps its eligibility
            // time on the dispatch effect, including across recovery
            // (service/history/transfer_queue_active_task_executor.go:254-263 @ v1.32.0).
            if self.state.status != ExecutionStatus::Paused && activity.pause_info.is_none() {
                self.dispatch_ops
                    .push(activity_dispatch(&self.state, activity));
            }
        }
    }

    /// A single fresh delivery fences both priority and routing changes,
    /// preserving the scheduled event and any task already running
    /// (service/history/workflow/mutable_state_impl.go:5963-5965,9861-9892 @ v1.32.0).
    fn redispatch_pending_workflow_task_for_options(&mut self, routing_changed: bool) {
        let Some(mut pending) = self.state.pending_workflow_task.clone() else {
            return;
        };
        if pending.started_event_id.is_some() || pending.task_type == WorkflowTaskType::Speculative
        {
            return;
        }

        let Some(logical_seq) = self.allocate_workflow_task_seq() else {
            return;
        };
        self.state.wft_stamp = self.state.wft_stamp.saturating_add(1);
        pending.logical_seq = logical_seq;
        if routing_changed {
            // The displaced sticky offer's timeout cannot apply to a new
            // normal-queue delivery of the same scheduled event.
            pending.schedule_to_start_deadline = None;
        }
        self.state.pending_workflow_task = Some(pending);

        let sticky = self.state.sticky.as_ref().filter(|sticky| {
            self.state.workflow_task_attempt == 1 && !sticky.sticky_queue.0.is_empty()
        });
        let task_queue = sticky
            .map(|sticky| sticky.sticky_queue.clone())
            .unwrap_or_else(|| self.state.task_queue.clone());
        self.dispatch_ops.push(DispatchOp::EnqueueWorkflowTask {
            queue: QueueKey {
                namespace_id: self.state.namespace_id,
                task_queue,
                task_kind: tokeira_types::TaskKind::Workflow,
                deployment: self.state.deployment.clone(),
                build_id: self.state.build_id.clone(),
            },
            logical_seq,
            sticky_preferred: sticky.map(|sticky| sticky.worker_identity.clone()),
            normal_task_queue: Some(self.state.task_queue.clone()),
            speculative: false,
            priority: self.state.priority.clone(),
        });
    }

    /// Schedule a SPECULATIVE workflow task: nothing persists at
    /// schedule/start — the scheduled id is virtual (last_event_id + 1,
    /// like a transient task) and the completion decides drop vs late
    /// materialization (`AddWorkflowTaskScheduledEvent(false, SPECULATIVE)`,
    /// updateworkflow/api.go:176 + workflow_task_state_machine.go:309-410
    /// @ v1.31.0; spec speculative-wft K2).
    fn schedule_speculative_workflow_task(&mut self) {
        self.schedule_workflow_task_typed(WorkflowTaskType::Speculative);
    }

    fn schedule_workflow_task_typed(&mut self, task_type: WorkflowTaskType) {
        // Signals, queries and elapsed delay timers cannot bypass the child's
        // parent-confirmation barrier. Release later schedules their accumulated
        // history using the original start clock.
        if self
            .state
            .outbound
            .as_ref()
            .and_then(|outbound| outbound.child_gate.as_ref())
            .is_some_and(|gate| !gate.released)
        {
            return;
        }
        if self.state.status == ExecutionStatus::Paused {
            return;
        }
        let Some(logical_seq) = self.allocate_workflow_task_seq() else {
            return;
        };
        // Only a retry compares its start with the failed attempt's build
        // (service/history/workflow/workflow_task_state_machine.go:104,113-118 @ v1.32.0).
        if self.state.workflow_task_attempt <= 1 {
            self.state.workflow_task_build = None;
        }
        self.state.workflow_task_redirect_counter = 0;
        // A continuously-failing workflow task (attempt > 1) is *transient*: v1.31.0
        // does not persist its WorkflowTaskScheduled event. The scheduled id is the
        // virtual next-event id (last_event_id + 1) and `last_event_id` is NOT
        // advanced; the event materializes only if the task later succeeds (see
        // apply_workflow_task_completed) or is converted back to normal at start time
        // when new events arrived (`IsTransientWorkflowTask`, mutable_state_impl.go:2250;
        // `createWorkflowTaskScheduledEvent = !IsTransientWorkflowTask()`,
        // workflow_task_state_machine.go:326,368-379 @ v1.31.0). Buffered events at
        // scheduling reset to a normal attempt-1 task before reaching here (the
        // flush-reset branch in apply_workflow_task_failed / _timed_out).
        // Sticky raise S2: while a sticky affinity (with a queue) holds, the
        // next WFT is scheduled ON the sticky queue with a per-dispatch
        // schedule-to-start deadline (the scheduled event records the sticky
        // queue, mirroring `CurrentTaskQueue()` @ v1.31.0). Guarded to
        // attempt-1: v1.31.0 clears sticky on any WFT failure before a
        // transient retry could exist — implemented by the failed/timed-out
        // transitions (raise S4) — and pre-S1 encodings (empty queue name)
        // degrade to a normal-queue sync-match hint.
        let sticky_dispatch = self
            .state
            .sticky
            .as_ref()
            .filter(|sticky| {
                self.state.workflow_task_attempt == 1 && !sticky.sticky_queue.0.is_empty()
            })
            .cloned();
        let dispatch_task_queue = sticky_dispatch
            .as_ref()
            .map(|sticky| sticky.sticky_queue.clone())
            .unwrap_or_else(|| self.state.task_queue.clone());
        let schedule_to_start_deadline = match sticky_dispatch.as_ref() {
            Some(sticky) => Some(deadline_after(self.now, sticky.schedule_to_start_timeout)),
            // A speculative task dispatched on the NORMAL queue carries the
            // pinned 5s schedule-to-start timeout so a task no worker picks up
            // reschedules a normal attempt-1 task; the timed-out Scheduled event
            // records the normal queue kind (SpeculativeWorkflowTaskSchedule
            // ToStartTimeout = 5s, workflow_task_timer.go:14-19 @ v1.31.0; spec
            // speculative-wft Req 5.3). The runtime arms this as an in-memory
            // timer (no durable timer record).
            None if task_type == WorkflowTaskType::Speculative => {
                Some(self.now + SPECULATIVE_WFT_SCHEDULE_TO_START_TIMEOUT)
            }
            None => None,
        };
        let scheduled_event_id =
            if self.state.workflow_task_attempt > 1 || task_type == WorkflowTaskType::Speculative {
                self.state.last_event_id + 1
            } else {
                self.emit(HistoryEventKind::WorkflowTaskScheduled {
                    logical_seq,
                    task_queue: dispatch_task_queue.clone(),
                    workflow_task_timeout: self.state.workflow_task_timeout,
                    attempt: self.state.workflow_task_attempt,
                })
            };
        self.state.pending_workflow_task = Some(PendingWorkflowTask {
            original_scheduled_at: Some(self.now),
            task_type,
            logical_seq,
            scheduled_event_id,
            scheduled_at: self.now,
            started_event_id: None,
            started_at: None,
            attempt: self.state.workflow_task_attempt,
            schedule_to_start_deadline,
            target_worker_deployment_version_changed: false,
            target_version_changed_enabled: false,
            target_revision_number: 0,
            target_deployment_version: None,
            // Cleared at schedule so the next start recomputes it
            // (workflow_task_state_machine.go:98-99, 158-159 @ v1.31.0).
            advice: RecordedAdvice::default(),
        });
        self.dispatch_ops.push(DispatchOp::EnqueueWorkflowTask {
            queue: QueueKey {
                namespace_id: self.state.namespace_id,
                task_queue: dispatch_task_queue,
                task_kind: tokeira_types::TaskKind::Workflow,
                deployment: self.state.deployment.clone(),
                build_id: self.state.build_id.clone(),
            },
            logical_seq,
            sticky_preferred: self
                .state
                .sticky
                .as_ref()
                .map(|s| s.worker_identity.clone()),
            normal_task_queue: Some(self.state.task_queue.clone()),
            speculative: task_type == WorkflowTaskType::Speculative,
            priority: self.state.priority.clone(),
        });
    }

    /// Shared start semantics keep virtual history, advice and sticky handling
    /// identical for polled tasks and completion-owned starts.
    fn start_workflow_task(&mut self, req: StartWorkflowTaskRequest) -> Result<(), Reject> {
        if self.state.status != ExecutionStatus::Running {
            return Err(Reject::WorkflowPaused);
        }
        let pending = self
            .state
            .pending_workflow_task
            .clone()
            .ok_or(Reject::NoPendingWorkflowTask)?;

        if pending.logical_seq != req.logical_seq {
            return Err(Reject::WorkflowTaskSeqMismatch {
                expected: pending.logical_seq.0,
                got: req.logical_seq.0,
            });
        }
        if pending.started_event_id.is_some() {
            return Err(Reject::WorkflowTaskAlreadyStarted {
                logical_seq: pending.logical_seq.0,
            });
        }

        let target_version_changed_enabled = req.target_version_changed_enabled;
        let target_deployment_version = req.target_deployment_version.clone();
        let (target_worker_deployment_version_changed, target_revision_number) =
            self.state.apply_start_target(
                target_version_changed_enabled,
                target_deployment_version.clone(),
                req.target_revision_number,
            );
        let attempt = pending.attempt.max(1);
        let sticky_poll = self.state.sticky.as_ref().is_some_and(|sticky| {
            !sticky.sticky_queue.0.is_empty() && sticky.sticky_queue == req.polled_task_queue
        });
        let started_build = req
            .worker_version
            .as_ref()
            .and_then(crate::WorkerVersionStamp::assigned_build);
        let redirect = legacy_start_redirect(
            &self.state,
            req.worker_version.as_ref(),
            sticky_poll,
            attempt,
        );
        // The count operand is the id the next event would receive at this
        // moment (`GetNextEventID()`, workflow_task_state_machine.go:1452 @
        // v1.31.0): the started id for a persisted start and the virtual
        // scheduled id for a suppressed one. It is fixed before anything is
        // emitted so the conversion branch below matches v1.31.0, which decides
        // before adding its events. In-flight updates are the admitted set plus
        // the accepted set; acceptance moves an id from one to the other, so
        // the sum never double-counts.
        let in_flight_updates =
            self.state.admitted_updates.len() + self.state.pending_updates.len();
        let advice = crate::advice::continue_as_new_advice(
            req.history_size_bytes,
            self.state.last_event_id + 1,
            in_flight_updates,
            self.state.completed_update_count,
            req.advice_policy,
        );
        // Transient (attempt>1) and SPECULATIVE starts persist no
        // WorkflowTaskStarted event: the started id is virtual
        // (scheduled_event_id + 1) and last_event_id is unchanged — v1.31.0
        // suppresses the pair for both modes with one predicate
        // (`!IsTransientWorkflowTask() && Type != SPECULATIVE`,
        // workflow_task_state_machine.go:556-558 @ v1.31.0; spec
        // speculative-wft, one predicate / three modes per Invariant I.2).
        // Conversion (rule ii): if new events landed after the virtual
        // scheduling — the virtual scheduled id no longer equals
        // last_event_id + 1 — convert back to a NORMAL attempt-1 task with
        // real Scheduled + Started, since the frozen virtual suffix is now
        // invalid (workflow_task_state_machine.go:559-576 @ v1.31.0; the same
        // branch also flips a speculative task's `Type` to NORMAL).
        let suppressed = attempt > 1 || pending.task_type == WorkflowTaskType::Speculative;
        let new_events_since_schedule = !redirect.converts
            && suppressed
            && pending.scheduled_event_id != self.state.last_event_id + 1;
        let converted_scheduled = if redirect.converts {
            // A retry on another build keeps its attempt count and schedule
            // time on the Scheduled event, then starts as attempt 1, before
            // the new-events check can apply
            // (service/history/workflow/workflow_task_state_machine.go:563-571,664-683 @ v1.32.0).
            // Deliberate difference: the Started event, the poll response
            // and the completion name the Scheduled event just written.
            // v1.32.0 captures the id before the conversion and builds the
            // started task from it, so all three keep the retry's provisional
            // id (service/history/workflow/workflow_task_state_machine.go:203-222,477,563,610-622,677-680
            // and service/history/api/recordworkflowtaskstarted/api.go:417 @ v1.32.0).
            // The two ids differ only when events arrived while the retry
            // waited. v1.32.0 cannot rebuild that history: its rebuild looks
            // the task up by the Started event's id and fails
            // (service/history/workflow/mutable_state_rebuilder.go:233-247 and
            // service/history/workflow/workflow_task_state_machine.go:184-188,1217-1224 @ v1.32.0).
            // Copying the id would break Tokeira's replay the same way.
            let scheduled = self.emit_at(
                pending.scheduled_at,
                HistoryEventKind::WorkflowTaskScheduled {
                    logical_seq: pending.logical_seq,
                    task_queue: self.state.current_workflow_task_queue().clone(),
                    workflow_task_timeout: self.state.workflow_task_timeout,
                    attempt: pending.attempt,
                },
            );
            self.state.workflow_task_attempt = 1;
            Some(scheduled)
        } else if new_events_since_schedule {
            self.state.workflow_task_attempt = 1;
            Some(self.emit(HistoryEventKind::WorkflowTaskScheduled {
                logical_seq: pending.logical_seq,
                task_queue: self.state.task_queue.clone(),
                workflow_task_timeout: self.state.workflow_task_timeout,
                attempt: 1,
            }))
        } else {
            None
        };
        let (scheduled_event_id, started_event_id) = if suppressed && converted_scheduled.is_none()
        {
            (pending.scheduled_event_id, pending.scheduled_event_id + 1)
        } else {
            let scheduled_event_id = converted_scheduled.unwrap_or(pending.scheduled_event_id);
            let started = self.emit(HistoryEventKind::WorkflowTaskStarted {
                worker_version: req.worker_version,
                build_id_redirect_counter: redirect.counter,
                logical_seq: pending.logical_seq,
                scheduled_event_id,
                attempt: if converted_scheduled.is_some() {
                    1
                } else {
                    attempt
                },
                identity: req.worker_identity.clone(),
                request_id: req.request_id,
                history_size_bytes: advice.history_size_bytes,
                suggest_continue_as_new: advice.suggest_continue_as_new,
                suggest_continue_as_new_reasons: advice.suggest_continue_as_new_reasons.clone(),
                target_worker_deployment_version_changed,
                target_version_changed_enabled,
                target_revision_number,
                target_deployment_version: target_deployment_version.clone(),
            });
            (scheduled_event_id, started)
        };
        // The started attempt's build and counter replace the failed
        // attempt's, and a late Started event takes this counter
        // (service/history/workflow/workflow_task_state_machine.go:204-243 @ v1.32.0).
        self.state.workflow_task_build = started_build;
        self.state.workflow_task_redirect_counter = redirect.counter;

        let current = self
            .state
            .pending_workflow_task
            .as_mut()
            .expect("validated pending workflow task must still exist");
        current.scheduled_event_id = scheduled_event_id;
        current.started_event_id = Some(started_event_id);
        current.started_at = Some(req.now);
        current.attempt = self.state.workflow_task_attempt;
        current.target_worker_deployment_version_changed = target_worker_deployment_version_changed;
        current.target_version_changed_enabled = target_version_changed_enabled;
        current.target_revision_number = target_revision_number;
        current.target_deployment_version = target_deployment_version;
        // Recorded so a suppressed start's later materialization or synthesis
        // carries exactly this decision (Requirement 2.6).
        current.advice = advice;
        if converted_scheduled.is_some() {
            // The conversion branch persisted real Scheduled/Started — the
            // task is normal from here on (`workflowTask.Type = NORMAL`,
            // workflow_task_state_machine.go:564-566 @ v1.31.0).
            current.task_type = WorkflowTaskType::Normal;
        }

        // Sticky metadata survives an unavailable-worker fallback and clears
        // only when the derived task actually starts outside the sticky queue
        // (`recordworkflowtaskstarted/api.go:115-149 @ v1.31.0`).
        if self.state.sticky.as_ref().is_some_and(|sticky| {
            !sticky.sticky_queue.0.is_empty() && sticky.sticky_queue != req.polled_task_queue
        }) {
            self.state.sticky = None;
        }

        if let Some(target) = req.deployment_transition {
            self.state.start_version_transition(
                target,
                req.deployment_transition_revision_number
                    .unwrap_or_default(),
            )?;
        }

        Ok(())
    }

    // Completion heartbeat expiry and the ordinary timer share materialization,
    // attempt/sticky handling and buffered-event ordering. Completion applies its
    // new sticky attributes before selecting the successor queue.
    fn timeout_started_workflow_task(
        &mut self,
        pending: &PendingWorkflowTask,
        started_event_id: i64,
        schedule_successor: bool,
    ) {
        // Same sticky rule as the failure path (raise S4): a start-to-close
        // timeout while the run's REAL sticky queue is set clears the
        // affinity and retries fresh at attempt 1 without counting —
        // v1.31.0's `failWorkflowTask` applies its sticky override to
        // timeout-driven calls identically
        // (workflow_task_state_machine.go:1010-1027 @ v1.31.0).
        let sticky_was_set = self
            .state
            .sticky
            .as_ref()
            .is_some_and(|sticky| !sticky.sticky_queue.0.is_empty());
        // A started SPECULATIVE task persists Scheduled + Started LATE, at
        // its real schedule/start times, immediately before the timed-out
        // event — v1.31.0's `AddWorkflowTaskTimedOutEvent` creates "the
        // corresponding WorkflowTaskScheduled and WorkflowTaskStarted events
        // for speculative WT" first (workflow_task_state_machine.go:934-960
        // @ v1.31.0; spec speculative-wft K4, Req 5.1). Corpus shape:
        // 5 WorkflowTaskScheduled, 6 WorkflowTaskStarted,
        // 7 WorkflowTaskTimedOut, then the attempt-2 retry stays virtual
        // (`TestSpeculativeWorkflowTask_StartToCloseTimeout`).
        let (scheduled_event_id, started_event_id) =
            if pending.task_type == WorkflowTaskType::Speculative {
                let scheduled = self.emit_at(
                    pending.scheduled_at,
                    HistoryEventKind::WorkflowTaskScheduled {
                        logical_seq: pending.logical_seq,
                        task_queue: self.state.current_workflow_task_queue().clone(),
                        workflow_task_timeout: self.state.workflow_task_timeout,
                        attempt: pending.attempt,
                    },
                );
                let started = self.emit_at(
                    pending.started_at.unwrap_or(self.now),
                    HistoryEventKind::WorkflowTaskStarted {
                        worker_version: None,
                        build_id_redirect_counter: self.state.workflow_task_redirect_counter,
                        logical_seq: pending.logical_seq,
                        scheduled_event_id: scheduled,
                        attempt: pending.attempt,
                        identity: WorkerIdentity(String::new()),
                        request_id: format!("transient-materialize-{}", pending.logical_seq.0),
                        // Materialization copies the Advice decided at the
                        // attempt's start; it never recomputes it against the
                        // thresholds in force now (stored task info,
                        // workflow_task_state_machine.go:790-794, 881-885, 954-958
                        // @ v1.31.0).
                        history_size_bytes: pending.advice.history_size_bytes,
                        suggest_continue_as_new: pending.advice.suggest_continue_as_new,
                        suggest_continue_as_new_reasons: pending
                            .advice
                            .suggest_continue_as_new_reasons
                            .clone(),
                        target_worker_deployment_version_changed: pending
                            .target_worker_deployment_version_changed,
                        target_version_changed_enabled: pending.target_version_changed_enabled,
                        target_revision_number: pending.target_revision_number,
                        target_deployment_version: pending.target_deployment_version.clone(),
                    },
                );
                let current = self
                    .state
                    .pending_workflow_task
                    .as_mut()
                    .expect("validated pending workflow task must still exist");
                current.task_type = WorkflowTaskType::Normal;
                current.scheduled_event_id = scheduled;
                current.started_event_id = Some(started);
                (scheduled, started)
            } else {
                (pending.scheduled_event_id, started_event_id)
            };
        // Only the attempt-1 timeout persists a WorkflowTaskTimedOut event; a
        // transient (attempt>1) timeout writes nothing
        // (workflow_task_state_machine.go:965-967 @ v1.31.0; Req B.3).
        if pending.attempt == 1 {
            self.emit(HistoryEventKind::WorkflowTaskTimedOut {
                logical_seq: pending.logical_seq,
                scheduled_event_id,
                started_event_id,
                timeout_type: WorkflowTaskTimeoutType::StartToClose,
            });
            // The persisted (non-transient) timeout records the problem
            // identity; v1.31.0 stores only the start-to-close type and only
            // when the event is emitted (`workflow_task_state_machine.go:
            // 966-979 @ v1.31.0`), so a transient retry's timeout keeps
            // reporting the earlier attempt-1 cause.
            self.state.last_workflow_task_problem = Some(WorkflowTaskProblem::TimedOutStartToClose);
        }
        // A non-sticky start-to-close timeout advances the
        // consecutive-problem accumulator exactly like a non-sticky explicit
        // failure — both funnel into v1.31.0's `failWorkflowTask(true)`
        // (`ApplyWorkflowTaskTimedOutEvent`,
        // workflow_task_state_machine.go:263-268, 1017-1027 @ v1.31.0). The
        // sticky case counts nothing (the affinity is dropped below either
        // way).
        if !sticky_was_set {
            self.state.workflow_task_attempts_since_last_success = self
                .state
                .workflow_task_attempts_since_last_success
                .saturating_add(1);
        }
        // Flushing at close is not scheduling: while paused it preserves the
        // incremented attempt. Sticky still resets to 1, even without a retry
        // schedule (service/history/workflow/workflow_task_state_machine.go:
        // 329-335,1003-1028 @ v1.31.0).
        let flushed = self.flush_buffered();
        let paused = self.state.status == ExecutionStatus::Paused;
        if sticky_was_set || (flushed > 0 && !paused) {
            self.state.workflow_task_attempt = 1;
        } else {
            self.state.workflow_task_attempt += 1;
        }
        self.state.sticky = None;
        self.state.pending_workflow_task = None;
        self.state.workflow_task_redirect_counter = 0;
        if schedule_successor {
            self.schedule_workflow_task();
        }
        // M.1: a speculative start-to-close timeout counts a timer-task request
        // AND the start-to-close timeout, both with the operation tag
        // (`TestSpeculativeWorkflowTask_StartToCloseTimeout`).
        if pending.task_type == WorkflowTaskType::Speculative {
            self.dispatch_ops
                .push(DispatchOp::RecordSpeculativeTimeout {
                    namespace_id: self.state.namespace_id,
                    start_to_close: true,
                });
        }
    }

    /// A fabricated start and its resolution share one commit. Even there a
    /// retry policy defers the start so resolution can recover an earlier
    /// attempt's build (service/history/api/respondactivitytaskcompleted/api.go:90-111
    /// and service/history/workflow/mutable_state_impl.go:4312-4338,4387-4419,4495 @ v1.32.0).
    fn start_activity(&mut self, req: ActivityStartRequest) -> Result<(), Reject> {
        let activity = self
            .state
            .activities
            .get(&req.activity_id)
            .cloned()
            .ok_or_else(|| Reject::UnknownActivity(req.activity_id.clone()))?;

        let worker_version = match req.mode {
            ActivityStartMode::Poll => req.worker_version,
            ActivityStartMode::CompletedById => None,
        };
        let started_event_id = if activity.retry_policy.is_some() {
            // A retryable failure leaves neither Started nor Failed
            // for that attempt (service/history/workflow/mutable_state_impl.go:4403-4423 @ v1.32.0).
            TRANSIENT_ACTIVITY_STARTED_EVENT_ID
        } else {
            // Buffers to `BUFFERED_EVENT_ID` while a WFT is started; the
            // resolution then carries that sentinel as its
            // `started_event_id` and the flush wires the real id in
            // (TestBufferedEventsOutOfOrder).
            self.append_external(activity.start_event(
                req.identity.clone(),
                req.request_id,
                worker_version.clone(),
            ))
        };

        let started = self
            .state
            .activities
            .get_mut(&req.activity_id)
            .expect("activity was read from this state above");
        // The stamp bump fences any other outstanding offer for this attempt
        // (`ObsoleteMatchingTask`, recordactivitytaskstarted/api.go @ v1.31.0).
        started.stamp += 1;
        started.started_event_id = Some(started_event_id);
        started.started_at = Some(req.now);
        // `ai.StartedIdentity` — Describe's primary `LastWorkerIdentity`
        // source (workflow/activity.go:159 @ v1.31.0). Stored verbatim, even
        // when empty.
        started.started_identity = Some(req.identity);
        started.worker_versioning.started(
            req.deployment,
            worker_version
                .as_ref()
                .and_then(WorkerVersionStamp::assigned_build),
        );
        let snapshot = started.clone();
        self.activity_ops.push(ActivityOp::Upsert(snapshot));

        Ok(())
    }

    fn start_completion_activity(
        &mut self,
        activity_id: &str,
        request_id: tokeira_types::Uuid,
        identity: &WorkerIdentity,
        scope: Option<&crate::command::CompletionWorkflowTaskScope>,
    ) -> Result<(), Reject> {
        if !self.state.is_open() || self.state.status == ExecutionStatus::Paused {
            return Ok(());
        }
        let Some(activity) = self.state.activities.get(activity_id) else {
            return Ok(());
        };
        let schedule_event_id = activity.schedule_event_id;
        let Some((index, mut queue, dispatch_revision)) = self
            .dispatch_ops
            .iter()
            .enumerate()
            .find_map(|(index, op)| match op {
                DispatchOp::EnqueueActivityTask {
                    activity_id: id,
                    schedule_event_id: scheduled,
                    queue,
                    dispatch_revision,
                    ..
                } if id == activity_id && *scheduled == schedule_event_id => {
                    Some((index, queue.clone(), *dispatch_revision))
                }
                _ => None,
            })
        else {
            return Ok(());
        };
        if let Some(version) = self.state.effective_deployment() {
            queue.deployment = Some(tokeira_types::DeploymentId(version.deployment_name.clone()));
            queue.build_id = Some(tokeira_types::BuildId(version.build_id.clone()));
        }
        if scope.is_some_and(|scope| {
            scope.namespace_id != queue.namespace_id
                || !scope.normal_task_queues.contains(&queue.task_queue)
                || queue.deployment.as_ref() != Some(&scope.deployment)
                || queue.build_id.as_ref() != Some(&scope.build_id)
        }) {
            return Ok(());
        }
        // No runtime start gate is involved: workflow rules only match ordinary
        // starts and retries (workflow_task_completed_handler.go:533-565 @ v1.31.0).
        self.start_activity(ActivityStartRequest {
            activity_id: activity_id.to_owned(),
            request_id: Some(request_id),
            identity: identity.clone(),
            principal: None,
            deployment: None,
            // Eager delivery passes only the workflow build as a stamp, even
            // on a named deployment (service/history/api/respondworkflowtaskcompleted/workflow_task_completed_handler.go:591-611 @ v1.32.0).
            worker_version: Some(
                self.state
                    .assigned_build_id()
                    .map(WorkerVersionStamp::versioned)
                    .unwrap_or_default(),
            ),
            mode: ActivityStartMode::Poll,
            now: self.now,
        })?;
        self.state.activity_start_receipts.insert(
            activity_id.to_owned(),
            crate::state::ActivityStartReceipt {
                request_id,
                schedule_event_id,
                attempt: 1,
                offered_stamp: 0,
                worker_identity: identity.clone(),
                selected_queue: queue,
                dispatch_revision,
            },
        );
        // Removing the exact incarnation's effect prevents both durable dispatch
        // and publication. The receipt reports the start in the committed image.
        self.dispatch_ops.remove(index);
        Ok(())
    }

    /// Decide inline admission only after commands have selected the actual
    /// successor and its queue. This runs again against fresh state on OCC retry.
    fn start_completion_workflow_task(
        &mut self,
        inline: Option<&crate::command::CompletionWorkflowTaskStart>,
        identity: &WorkerIdentity,
        worker_version: Option<&crate::command::WorkflowTaskWorkerVersion>,
    ) -> Result<(), Reject> {
        let Some(pending) = self.state.pending_workflow_task.as_ref() else {
            return Ok(());
        };
        let Some(inline) = inline else {
            return Ok(());
        };
        if pending.started_event_id.is_some() {
            return Ok(());
        }
        let logical_seq = pending.logical_seq;
        // The stamp gate is only for Normal successors. An old stamp without
        // an assigned build is deliberately not a start operand; recording it
        // on Completed must not assign a build
        // (service/history/api/respondworkflowtaskcompleted/api.go:547-568,708-713 @ v1.31.0).
        if pending.task_type == WorkflowTaskType::Normal {
            let stamp = worker_version.and_then(|version| version.stamp.as_ref());
            if self
                .state
                .versioning_info
                .as_ref()
                .is_some_and(|info| info.version_transition.is_some())
                || stamp.is_some_and(|stamp| {
                    stamp.use_versioning
                        && self
                            .state
                            .assigned_build_id()
                            .is_some_and(|assigned| assigned.0 != stamp.build_id)
                })
            {
                return Ok(());
            }
        }
        let Some(mut queue) = self.dispatch_ops.iter().find_map(|op| match op {
            DispatchOp::EnqueueWorkflowTask {
                queue,
                logical_seq: seq,
                ..
            } if *seq == logical_seq => Some(queue.clone()),
            _ => None,
        }) else {
            // Every current completion scheduling path calls
            // schedule_workflow_task_typed, which emits the matching enqueue.
            // Without that selected queue, leave the successor unstarted.
            return Ok(());
        };
        // Completion may have changed effective deployment. Ordinary dispatch
        // resolves it later, but inline scope and provenance use this final target.
        if let Some(version) = self.state.effective_deployment() {
            queue.deployment = Some(tokeira_types::DeploymentId(version.deployment_name.clone()));
            queue.build_id = Some(tokeira_types::BuildId(version.build_id.clone()));
        }
        if let Some(scope) = &inline.scope {
            // Authorize the selected sticky queue through its authoritative
            // normal alias, never a request's guessed normal queue. Both the
            // alias and version are from this transition's selected dispatch.
            let normal_queue = if self
                .state
                .sticky
                .as_ref()
                .is_some_and(|sticky| sticky.sticky_queue == queue.task_queue)
            {
                &self.state.task_queue
            } else {
                &queue.task_queue
            };
            if scope.namespace_id != queue.namespace_id
                || !scope.normal_task_queues.contains(normal_queue)
                || queue.deployment.as_ref() != Some(&scope.deployment)
                || queue.build_id.as_ref() != Some(&scope.build_id)
            {
                // A speculative candidate needs ordinary task generation when
                // scope prevents bypass, just like ReturnNewWorkflowTask=false.
                if pending.task_type == WorkflowTaskType::Speculative {
                    let scheduled = self.emit(HistoryEventKind::WorkflowTaskScheduled {
                        logical_seq,
                        task_queue: queue.task_queue.clone(),
                        workflow_task_timeout: self.state.workflow_task_timeout,
                        attempt: 1,
                    });
                    let current = self
                        .state
                        .pending_workflow_task
                        .as_mut()
                        .expect("successor exists");
                    current.task_type = WorkflowTaskType::Normal;
                    current.scheduled_event_id = scheduled;
                    if queue.task_queue == self.state.task_queue {
                        current.schedule_to_start_deadline = None;
                    }
                    for op in &mut self.dispatch_ops {
                        if let DispatchOp::EnqueueWorkflowTask {
                            logical_seq: seq,
                            speculative,
                            ..
                        } = op
                            && *seq == logical_seq
                        {
                            *speculative = false;
                        }
                    }
                }
                return Ok(());
            }
        }
        self.start_workflow_task(StartWorkflowTaskRequest {
            worker_version: self
                .state
                .response_start_stamp(worker_version.and_then(|w| w.stamp.as_ref())),
            logical_seq,
            worker_identity: identity.clone(),
            request_id: "request-from-RespondWorkflowTaskCompleted".into(),
            history_size_bytes: inline.history_size_bytes,
            advice_policy: inline.advice_policy,
            deployment_transition: None,
            deployment_transition_revision_number: None,
            polled_task_queue: queue.task_queue,
            now: self.now,
            // Inline delivery has no matching answer, but a previous
            // notification may still be outstanding (service/history/api/respondworkflowtaskcompleted/api.go:624-635,751-762 @ v1.32.0).
            target_version_changed_enabled: inline.advice_policy.target_version_changed_enabled,
            target_revision_number: -1,
            // Inline starts take their legacy build from the completing
            // worker's versioned stamp (service/history/api/respondworkflowtaskcompleted/api.go:744-762 @ v1.32.0).
            target_deployment_version: worker_version
                .and_then(|worker| worker.stamp.as_ref())
                .filter(|stamp| stamp.use_versioning && self.state.assigned_build_id().is_some())
                .map(|stamp| crate::WorkerDeploymentVersionRef {
                    deployment_name: String::new(),
                    build_id: stamp.build_id.clone(),
                }),
        })?;
        // Publication consumes explicit ops, so final-state row derivation alone
        // cannot prevent the poll race. Remove the only offer-producing effect
        // before this transition can commit
        // (service/history/api/respondworkflowtaskcompleted/api.go:533-604 @ v1.31.0).
        self.dispatch_ops.retain(|op| !matches!(op, DispatchOp::EnqueueWorkflowTask { logical_seq: seq, .. } if *seq == logical_seq));
        Ok(())
    }

    /// Start the just-scheduled WFT in the same transition for runtime-owned
    /// sync-match. The runtime strips the enqueue op and delivers directly to
    /// the reserved poller after the commit succeeds.
    fn start_pending_workflow_task(
        &mut self,
        poller: crate::ReservedPollerIdentity,
        advice_policy: crate::command::ContinueAsNewAdvicePolicy,
    ) -> Result<(), Reject> {
        let Some(pending) = self.state.pending_workflow_task.clone() else {
            return Ok(());
        };
        if pending.started_event_id.is_some() {
            return Ok(());
        }
        let attempt = pending.attempt.max(1);
        // A fresh run has committed no history batch yet, so v1.31.0 records a
        // zero size on an eager first task (`create_workflow_util.go:106`); the
        // count and update reasons still follow the common rule.
        let in_flight_updates =
            self.state.admitted_updates.len() + self.state.pending_updates.len();
        let advice = crate::advice::continue_as_new_advice(
            0,
            self.state.last_event_id + 1,
            in_flight_updates,
            self.state.completed_update_count,
            advice_policy,
        );
        // A reserved poll is still a matching start. Apply the recorded
        // stamp before capturing the attempt's build, just as replay does
        // (service/history/workflow/workflow_task_state_machine.go:224-243 @ v1.32.0).
        let redirect =
            legacy_start_redirect(&self.state, poller.worker_version.as_ref(), false, attempt);
        // Only a new run's first task reaches a reserved poller, so there is
        // no failed attempt whose build a conversion would compare with.
        debug_assert!(
            !redirect.converts,
            "a reserved start takes only a new run's first attempt"
        );
        let started_build = poller
            .worker_version
            .as_ref()
            .and_then(WorkerVersionStamp::assigned_build);
        if let Some(build) = &started_build {
            self.state.assign_build(build);
        }
        self.state.workflow_task_build = started_build;
        self.state.workflow_task_redirect_counter = redirect.counter;
        let (target, revision, transition) = match poller.target {
            Some(routed) => (
                routed.target_deployment_version,
                routed.target_revision_number,
                routed.deployment_transition,
            ),
            // An eager first task bypasses matching (service/history/api/create_workflow_util.go:107-118 @ v1.32.0).
            None => (
                self.state
                    .assigned_build_id()
                    .map(|id| crate::WorkerDeploymentVersionRef {
                        deployment_name: String::new(),
                        build_id: id.0.clone(),
                    }),
                -1,
                None,
            ),
        };
        let enabled = advice_policy.target_version_changed_enabled;
        let (changed, target_revision_number) =
            self.state
                .apply_start_target(enabled, target.clone(), revision);
        let started_event_id = self.emit(HistoryEventKind::WorkflowTaskStarted {
            worker_version: poller.worker_version,
            build_id_redirect_counter: redirect.counter,
            logical_seq: pending.logical_seq,
            scheduled_event_id: pending.scheduled_event_id,
            attempt,
            identity: poller.identity,
            request_id: format!("sync-match-{}", pending.logical_seq.0),
            history_size_bytes: advice.history_size_bytes,
            suggest_continue_as_new: advice.suggest_continue_as_new,
            suggest_continue_as_new_reasons: advice.suggest_continue_as_new_reasons.clone(),
            target_worker_deployment_version_changed: changed,
            target_version_changed_enabled: enabled,
            target_revision_number,
            target_deployment_version: target.clone(),
        });
        let current = self
            .state
            .pending_workflow_task
            .as_mut()
            .expect("pending workflow task was just observed");
        current.started_event_id = Some(started_event_id);
        current.started_at = Some(self.now);
        current.attempt = attempt;
        current.target_worker_deployment_version_changed = changed;
        current.target_version_changed_enabled = enabled;
        current.target_revision_number = target_revision_number;
        current.target_deployment_version = target;
        current.advice = advice;
        // As for a published task, the run moves to the version of the poll
        // that takes it, after the Started event
        // (service/history/api/recordworkflowtaskstarted/api.go:151-205 @ v1.32.0).
        if let Some((target, revision)) = transition {
            self.state.start_version_transition(target, revision)?;
        }
        Ok(())
    }

    /// Transition the run to a terminal status.
    ///
    /// Beyond setting the status, this clears all pending subsystem
    /// state (WFT, sticky, pause, external signals/cancels, updates,
    /// nexus ops, timers) because none of those can ever resolve once the
    /// run is closed. Cleaning them here keeps the persisted state minimal
    /// and prevents stale callbacks from matching.
    ///
    /// Pending activities stay, on every close including the forced ones
    /// (terminate, workflow timeout, reset): v1.31.0 keeps a closed run's
    /// activity infos in mutable state (`DeleteActivity` runs only when an
    /// activity's resolution event is applied, mutable_state_impl.go:2066 @
    /// v1.31.0) and Describe still lists them (describeworkflow/api.go:202 @
    /// v1.31.0). The kernel's activity ops mirror state, so their rows stay
    /// too: refusing to act on a closed run's activities is the runtime's job.
    fn close(&mut self, status: ExecutionStatus) {
        self.state.status = status;
        self.state.closed_at = Some(self.now);
        self.schedule_completion_callbacks();
        self.state.pending_workflow_task = None;
        self.state.workflow_task_build = None;
        self.state.workflow_task_redirect_counter = 0;
        self.state.sticky = None;
        self.state.pause_info = None;
        self.state.pending_external_signals.clear();
        self.state.pending_external_cancels.clear();
        // An accepted update comes last, so that it stays accepted in a run that
        // names it in both sets.
        self.updates_at_close = std::mem::take(&mut self.state.admitted_updates)
            .into_iter()
            .map(|id| (id, false))
            .chain(
                std::mem::take(&mut self.state.pending_updates)
                    .into_keys()
                    .map(|id| (id, true)),
            )
            .collect();
        self.state.pending_nexus_operations.clear();
        // Buffered events that survive to a close are dropped, not flushed:
        // once the workflow finished they can never be delivered, and v1.31.0
        // discards them the same way (`FlushBufferToCurrentBatch`
        // workflowFinished branch, event_store.go:139 @ v1.31.0). Forced
        // closes (terminate / workflow timeout) flush *before* their terminal
        // event, so this only drops events overtaken by a worker close
        // command. Keeps closed runs buffer-free (Req 6.3).
        self.state.buffered_events.clear();
        self.release_timers();
    }

    /// Delete every pending timer of a closing run.
    ///
    /// A closed run's timer can never fire, but its row would still come due:
    /// the scanner would submit it on every pass, the kernel would reject it,
    /// and a shard whose oldest due rows are all stale fires no timer again.
    /// v1.31.0 discards such a task when it runs (the timer executor returns
    /// `ErrWorkflowCompleted`, timer_queue_active_task_executor.go:178-181, and
    /// the queue completes a task that fails NotFound, queues/executable.go:401
    /// @ v1.31.0). Deleting the rows in the closing commit means none come due.
    fn release_timers(&mut self) {
        let timers = std::mem::take(&mut self.state.timers);
        // A timer started earlier in this same transition has only a queued
        // Upsert and no row yet; drop the Upsert rather than write a row that
        // the Delete below removes again.
        self.timer_ops.retain(|op| match op {
            TimerOp::Upsert(timer) => !timers.contains_key(&timer.timer_id),
            TimerOp::Delete { .. } => true,
        });
        self.timer_ops.extend(
            timers
                .into_keys()
                .map(|timer_id| TimerOp::Delete { timer_id }),
        );
    }

    fn schedule_completion_callbacks(&mut self) {
        // The completion event is the last event emitted in this closing transition
        // (close() runs immediately after the terminal event). Derive the outcome
        // once and convey it on every fired callback, mirroring v1.31.0's
        // GetNexusCompletion reading the completion event (mutable_state_impl.go @ v1.31.0).
        let outcome = self
            .history_events
            .last()
            .and_then(|event| callback_completion_outcome(&event.kind));
        for (callback_index, callback) in self.state.completion_callbacks.iter_mut().enumerate() {
            if callback.trigger != crate::state::CallbackTrigger::WorkflowClosed
                || callback.state != crate::state::CallbackState::Standby
            {
                continue;
            }
            // Defensive: a WorkflowClosed callback can only fire from a terminal
            // event we can map. If the close path ever emits an unmapped final
            // event, leave the callback Standby rather than dispatch without an
            // outcome (it cannot be delivered meaningfully).
            let Some(outcome) = outcome.clone() else {
                continue;
            };

            callback.state = crate::state::CallbackState::Scheduled;
            self.dispatch_ops
                .push(DispatchOp::DispatchCompletionCallback {
                    callback_index,
                    callback: callback.clone(),
                    outcome,
                });
        }
    }

    /// Apply parent close policy to all open child workflows.
    /// Emits `TerminateChild` or `CancelChild` dispatch ops
    /// as appropriate; `Abandon` children are left alone.
    fn apply_parent_close_policy(&mut self) {
        if let Some(outbound) = &mut self.state.outbound {
            // First-task release after close requires a committed Started
            // and ABANDON (service/history/transfer_queue_active_task_executor.go:864-916 @ v1.32.0).
            outbound
                .child_releases
                .retain(|_, release| release.parent_close_policy == ParentClosePolicy::Abandon);
        }
        let children = take_children_at_close(&mut self.state);
        for (_, child) in children {
            let Some(child_run_id) = child.child_run_id else {
                continue;
            };
            match child.parent_close_policy {
                ParentClosePolicy::Terminate => {
                    self.dispatch_ops.push(DispatchOp::TerminateChild {
                        namespace_id: child.namespace_id,
                        child_workflow_id: child.child_workflow_id,
                        child_run_id,
                        reason: "parent workflow closed".into(),
                    });
                }
                ParentClosePolicy::RequestCancel => {
                    self.dispatch_ops.push(DispatchOp::CancelChild {
                        namespace_id: child.namespace_id,
                        child_workflow_id: child.child_workflow_id,
                        child_run_id,
                        reason: "parent workflow closed".into(),
                    });
                }
                ParentClosePolicy::Abandon => {}
            }
        }
    }

    // When this transition moves the run's legacy build, an attempt of an
    // activity scheduled without a workflow assignment that was already in
    // matching stays where it was offered. v1.32.0 leaves that task in its
    // backlog and re-resolves it from there: a build's backlog by its build
    // directive, the unversioned backlog by a nil directive
    // (service/history/worker_versioning_util.go:227-236 and
    // service/matching/task_queue_partition_manager.go:889-950,952-973 @ v1.32.0).
    // While such attempts exist, only a completion on an unassigned run moves
    // the build, since it records whatever stamp the worker reports
    // (service/history/api/respondworkflowtaskcompleted/api.go:231-243 @ v1.32.0).
    // The record rides on the transition that moves the build, so neither
    // delivery nor recovery needs a write of its own. A fencing edit in the
    // same transition changes the incarnation, and its replacement resolves
    // afresh.
    fn record_moved_offers(&mut self) {
        let Some(OffersInMatching { build, attempts }) = self.offers_in_matching.take() else {
            return;
        };
        if self.state.compatible_legacy_build() == build {
            return;
        }
        let offered = build.map_or(crate::OfferedBuild::Unversioned, crate::OfferedBuild::Build);
        let ids: Vec<_> = self
            .state
            .activities
            .values()
            .filter(|activity| {
                attempts.contains(&(activity.schedule_event_id, activity.attempt, activity.stamp))
                    && self.state.keeps_offer_on_move(activity)
            })
            .map(|activity| activity.activity_id.clone())
            .collect();
        for id in ids {
            self.state
                .activities
                .get_mut(&id)
                .expect("checked pending activity")
                .worker_versioning
                .offered_build = Some(offered.clone());
        }
    }

    /// Consume the builder and produce the final
    /// [`Transition`]. Increments `transition_seq` exactly
    /// once.
    fn finish(mut self) -> Result<Transition, Reject> {
        self.finishing(Self::enforce_buffered_event_limit);
        if let Some(error) = self.allocation_error.take() {
            return Err(error);
        }
        Ok(self.finish_without_buffered_limits())
    }

    /// [`Self::finish`] for a transition the runtime commits outside the
    /// run's lane, an activity's start, which can't deliver a workflow task
    /// a force-close would schedule. The run's next transition checks the
    /// buffered event limits instead.
    fn finish_without_buffered_limits(mut self) -> Transition {
        debug_assert!(self.allocation_error.is_none());
        // Accepting, rejecting or closing removes an id from the admitted set
        // at many sites; this one step keeps the history-admitted set with it.
        keep_history_admitted_within_admitted(&mut self.state);
        self.state.retain_activity_start_receipts();
        self.record_moved_offers();
        self.state.transition_seq = self.state.transition_seq.next();
        debug_assert_eq!(self.history_events.len(), self.event_principals.len());
        let events_numbered_at_close = self
            .finishing_from
            .map_or(0, |from| self.history_events.len() - from);
        Transition {
            expected_seq: self.expected_seq,
            next_state: self.state,
            history_events: self.history_events,
            event_principals: self.event_principals,
            request_dedupe_ops: self.request_dedupe_ops,
            activity_ops: self.activity_ops,
            timer_ops: self.timer_ops,
            dispatch_ops: self.dispatch_ops,
            events_numbered_at_close: u32::try_from(events_numbered_at_close).unwrap_or(u32::MAX),
            workflow_task_heartbeat_timed_out: false,
            growth_limits: None,
            current_run_seen: None,
        }
    }

    /// Produce an explicit no-op transition without advancing the OCC fence.
    ///
    /// The runtime recognizes this fully empty write set and bypasses storage.
    /// Keeping the marker in the normal transition type avoids introducing a
    /// second kernel result channel while making accidental effect loss
    /// impossible through [`Transition::is_noop`].
    fn finish_noop(self) -> Transition {
        debug_assert!(self.history_events.is_empty());
        debug_assert!(self.event_principals.is_empty());
        debug_assert!(self.request_dedupe_ops.is_empty());
        debug_assert!(self.activity_ops.is_empty());
        debug_assert!(self.timer_ops.is_empty());
        debug_assert!(self.dispatch_ops.is_empty());
        Transition {
            expected_seq: self.expected_seq,
            next_state: self.state,
            history_events: self.history_events,
            event_principals: self.event_principals,
            request_dedupe_ops: self.request_dedupe_ops,
            activity_ops: self.activity_ops,
            timer_ops: self.timer_ops,
            dispatch_ops: self.dispatch_ops,
            events_numbered_at_close: 0,
            workflow_task_heartbeat_timed_out: false,
            growth_limits: None,
            current_run_seen: None,
        }
    }
}

/// Merge the selected Priority fields into the state loaded for this transition,
/// and reduce a value-equivalent change to an event-free no-op.
///
/// `MergeAndApply` authors no options-updated event when the merged value equals
/// mutable state (`service/history/api/updateworkflowoptions/api.go:142-161
/// @ v1.32.0`).
///
/// `Clear` comes from a mask that names `priority` without a value, and removes the
/// priority. That is a deliberate difference. v1.32.0 answers that the run has none, but
/// applies only a priority that is set, so it dispatches with the old one and records the
/// change again each time (`service/history/workflow/mutable_state_impl.go:5939 @ v1.32.0`).
/// The cost is that the event can't say so: its absent priority means "Ignored if nil"
/// (`temporal/api/history/v1/message.proto`), so a reader of the history alone sees no
/// change.
fn resolve_priority_change(
    state: &WorkflowState,
    change: FieldChange<PriorityPatch>,
) -> FieldChange<crate::state::Priority> {
    let current = state.priority.as_ref();
    match change {
        FieldChange::Set(patch) => {
            let merged = patch.applied_to(current);
            if current == Some(&merged) {
                FieldChange::Unchanged
            } else {
                FieldChange::Set(merged)
            }
        }
        FieldChange::Clear if current.is_some() => FieldChange::Clear,
        FieldChange::Clear | FieldChange::Unchanged => FieldChange::Unchanged,
    }
}

/// Resolve a versioning change against the authoritative state loaded for this
/// transition. An equal value is no change, except in the two forms that write an
/// event whatever the run has.
fn resolve_versioning_override_change(
    state: &WorkflowState,
    change: VersioningOverrideChange,
) -> Result<FieldChange<VersioningOverride>, Reject> {
    let implied_pin = || -> Result<VersioningOverride, Reject> {
        let version = implied_pinned_version(state)?
            .cloned()
            .ok_or(Reject::MissingPinnedVersion)?;
        Ok(VersioningOverride::Pinned { version })
    };
    let requested = match change {
        VersioningOverrideChange::Unchanged => return Ok(FieldChange::Unchanged),
        VersioningOverrideChange::SetAndRecord(value) => return Ok(FieldChange::Set(value)),
        VersioningOverrideChange::SetImpliedPinnedAndRecord => {
            return Ok(FieldChange::Set(implied_pin()?));
        }
        VersioningOverrideChange::Set(value) => Some(value),
        VersioningOverrideChange::SetImpliedPinned => Some(implied_pin()?),
        VersioningOverrideChange::Clear => None,
    };

    if state.versioning_override() == requested.as_ref() {
        return Ok(FieldChange::Unchanged);
    }
    Ok(match requested {
        Some(value) => FieldChange::Set(value),
        None => FieldChange::Clear,
    })
}

/// Resolve the implied pin precondition for the loaded transition. A pinned
/// run without a version passes this check. Structural validation then sees
/// an absent version (service/history/api/updateworkflowoptions/api.go:67-85 @ v1.32.0).
pub fn implied_pinned_version(
    state: &WorkflowState,
) -> Result<Option<&crate::WorkerDeploymentVersionRef>, Reject> {
    let behavior = state.effective_behavior();
    if behavior != VersioningBehavior::Pinned {
        return Err(implied_pinned_reject(state, behavior));
    }
    Ok(state.effective_deployment())
}

fn implied_pinned_reject(state: &WorkflowState, behavior: VersioningBehavior) -> Reject {
    // v1.31.0 interpolates the public enum's generated String value, whose
    // user-facing spelling is CamelCase rather than its protobuf constant name
    // (`service/history/api/updateworkflowoptions/api.go @ v1.31.0`).
    let behavior = match behavior {
        VersioningBehavior::Unspecified => "Unspecified",
        VersioningBehavior::Pinned => "Pinned",
        VersioningBehavior::AutoUpgrade => "AutoUpgrade",
    };
    Reject::InvalidVersioningOverride(format!(
        "must specify a specific pinned override version because workflow with id {} has behavior {behavior} and is not yet pinned to any version",
        state.workflow_id.0
    ))
}

/// The `ActivityTaskScheduled` event id a buffered terminal activity event
/// resolves, if `kind` is one (used by the cancel command's already-finished
/// tolerance, `hBuilder.HasActivityFinishEvent` @ v1.31.0).
fn activity_finish_scheduled_event_id(kind: &HistoryEventKind) -> Option<i64> {
    match kind {
        HistoryEventKind::ActivityTaskCompleted {
            scheduled_event_id, ..
        }
        | HistoryEventKind::ActivityTaskFailed {
            scheduled_event_id, ..
        }
        | HistoryEventKind::ActivityTaskTimedOut {
            scheduled_event_id, ..
        }
        | HistoryEventKind::ActivityTaskCanceled {
            scheduled_event_id, ..
        } => Some(*scheduled_event_id),
        _ => None,
    }
}

/// The scheduled event a buffered Nexus terminal event resolves, as v1.32.0's
/// filter matches it: completed, failed, canceled or timed out
/// (`makeNexusOperationTerminalEventFilter`,
/// components/nexusoperations/workflow/commands.go:343-358 @ v1.32.0).
fn nexus_terminal_scheduled_event_id(kind: &HistoryEventKind) -> Option<i64> {
    match kind {
        HistoryEventKind::NexusOperationCompleted {
            scheduled_event_id, ..
        }
        | HistoryEventKind::NexusOperationFailed {
            scheduled_event_id, ..
        }
        | HistoryEventKind::NexusOperationCanceled {
            scheduled_event_id, ..
        }
        | HistoryEventKind::NexusOperationCanceledWithFailure {
            scheduled_event_id, ..
        }
        | HistoryEventKind::NexusOperationTimedOut {
            scheduled_event_id, ..
        } => Some(*scheduled_event_id),
        _ => None,
    }
}

/// The canonical details payload for an immediately-cancelled unstarted
/// activity: `payloads.EncodeString("ACTIVITY_ID_NOT_STARTED")` — a single
/// json/plain payload (`activityCancellationMsgActivityNotStarted`,
/// workflow_task_completed_handler.go:48,659 @ v1.31.0).
fn activity_id_not_started_details() -> Payloads {
    let mut metadata = std::collections::BTreeMap::new();
    metadata.insert("encoding".to_string(), b"json/plain".to_vec());
    Payloads(vec![tokeira_types::Payload {
        data: b"\"ACTIVITY_ID_NOT_STARTED\"".to_vec(),
        metadata,
        external_payloads: Vec::new(),
    }])
}

impl From<VersionTransitionError> for Reject {
    fn from(error: VersionTransitionError) -> Self {
        match error {
            VersionTransitionError::PinnedWorkflowCannotTransition => {
                Self::PinnedWorkflowCannotTransition
            }
            VersionTransitionError::AlreadyEffective => Self::DeploymentAlreadyEffective,
        }
    }
}

/// Reasons the kernel rejects a command.
///
/// Each variant describes a precondition violation or
/// constraint that prevents the transition from proceeding.
/// The runtime translates these into appropriate gRPC status
/// codes or internal retry decisions.
#[derive(Debug, Error, PartialEq)]
pub enum Reject {
    /// A disabled operation refuses the RPC without failing the task.
    #[error("{0}")]
    NexusOperationDisabled(String),

    /// An invalid command sequence or a NUL in a stored request field
    /// is refused after the task matches. The call answers `InvalidArgument`
    /// with this text and commits nothing.
    #[error("{0}")]
    RefusedOnReceipt(String),

    /// A command's target namespace could not be bound. The call fails
    /// without failing the task.
    #[error("{0}")]
    TargetNamespaceRefused(crate::TargetNamespaceRefusal),

    /// A worker acknowledged cancellation without a durable cancellation request.
    #[error("unable to mark activity as canceled without activity being request canceled first")]
    ActivityCancelNotRequested,

    /// A workflow command carried invalid attributes. v1.31.0 FAILS THE
    /// WORKFLOW TASK with `cause` instead of rejecting the completion call
    /// (`failWorkflowTaskOnInvalidArgument`,
    /// respondworkflowtaskcompleted/workflow_task_completed_handler.go @
    /// v1.31.0); the completion applier converts this variant into a
    /// WFT-failed transition, so it never surfaces as a command reject.
    ///
    /// `message` mirrors v1.31.0's nullable `causeErr`: the API layer renders
    /// the wire message as `"{cause}: {message}"`, or the bare cause name when
    /// `None` (`workflowTaskFailedCause.Message()`,
    /// workflow_task_completed_handler.go:1502-1510 @ v1.31.0).
    #[error("invalid command attributes ({cause:?}): {}", message.as_deref().unwrap_or("<none>"))]
    InvalidCommandAttributes {
        cause: WorkflowTaskFailedCause,
        message: Option<String>,
    },
    /// A workflow command's payload, memo or search attributes are over a
    /// size limit. v1.31.0 fails the workflow task with `cause` and
    /// TERMINATES the workflow (`terminateWorkflow`,
    /// workflow_task_completed_handler.go:1477-1491 @ v1.31.0); the runtime
    /// records both through `WorkflowTaskFailedRequest::terminate_reason`
    /// (`workflow-task-command-limits` criterion 2.8). The wire message is
    /// `"{cause}: {message}"`.
    #[error("command exceeds limit ({cause:?}): {message}")]
    CommandExceedsLimit {
        cause: WorkflowTaskFailedCause,
        message: String,
    },
    /// A `Start` command was issued but the run already
    /// exists in durable storage.
    #[error("run already exists")]
    RunAlreadyExists,
    /// The run does not exist (expected `LoadedRun::Existing`).
    #[error("run not found")]
    MissingRun,
    /// History replay requires a non-empty sequence beginning with a start event.
    #[error("invalid replay history")]
    InvalidReplayHistory,
    /// The run has already reached a terminal status.
    #[error("run closed: {0:?}")]
    RunClosed(ExecutionStatus),
    /// A terminate or cancel named a first execution run ID that is not the
    /// one this open run's chain started with. v1.32.0 answers that the
    /// execution was not found and records nothing
    /// (service/history/consts/const.go:55 @ v1.32.0).
    #[error("first execution run ID does not match")]
    FirstExecutionRunMismatch,
    /// A workflow task operation was attempted but no WFT is
    /// currently pending.
    #[error("no pending workflow task")]
    NoPendingWorkflowTask,
    /// The logical task sequence in the request does not match
    /// the pending WFT.
    #[error("workflow task sequence mismatch: expected {expected}, got {got}")]
    WorkflowTaskSeqMismatch { expected: u64, got: u64 },
    /// A `WorkflowTaskStarted` transition attempted to move a pinned workflow.
    #[error("pinned workflow cannot start a deployment-version transition")]
    PinnedWorkflowCannotTransition,
    /// An internal error because both start paths must skip a matching poller
    /// (service/history/workflow/mutable_state_impl.go:9756-9759 @ v1.32.0).
    #[error("{}", VersionTransitionError::AlreadyEffective)]
    DeploymentAlreadyEffective,
    /// An execution-options mutation is structurally valid but incompatible
    /// with authoritative run state. The edge maps this state-dependent reject
    /// to `FAILED_PRECONDITION`, matching updateworkflowoptions at v1.31.0.
    #[error("{0}")]
    InvalidVersioningOverride(String),
    /// A pinned run can lack a deployment. Inference then passes and
    /// structural validation fails (service/history/api/updateworkflowoptions/api.go:67-85
    /// and common/worker_versioning/worker_versioning.go:762-769 @ v1.32.0).
    #[error("must provide version if override is pinned.")]
    MissingPinnedVersion,
    /// Append-only callback attachment would exceed the configured per-run
    /// limit. Temporal evaluates the total against mutable state and returns
    /// `FAILED_PRECONDITION` (`addCompletionCallbacksHsm`,
    /// `service/history/workflow/mutable_state_impl.go:3154-3161 @ v1.31.0`).
    #[error(
        "cannot attach more than {limit} callbacks to a workflow ({existing} callbacks already attached)"
    )]
    CompletionCallbackLimitExceeded { limit: usize, existing: usize },
    /// A start reached the run on a build other than its assignment after a
    /// workflow task had completed. Without redirect rules this arises for a
    /// run with no assignment whose task went to its stamp's current build;
    /// the poll path drops it and keeps polling, as matching does with
    /// v1.32.0's `ObsoleteDispatchBuildId`
    /// (common/worker_versioning/worker_versioning.go:286-288,
    /// service/history/workflow/mutable_state_impl.go:3663-3669 and
    /// service/matching/matching_engine.go:809-819 @ v1.32.0).
    #[error("dispatch build ID is not the workflow's current build ID")]
    ObsoleteDispatchBuildId,
    /// A `WorkflowTaskStarted` was issued but the pending WFT
    /// has already been started.
    #[error("workflow task already started: logical_seq={logical_seq}")]
    WorkflowTaskAlreadyStarted { logical_seq: u64 },
    /// The completion token does not match the pending WFT's
    /// attempt or started event ID.
    #[error("workflow task token mismatch")]
    WorkflowTaskTokenMismatch,
    /// A completion or failure was issued but the pending WFT
    /// has not been started yet.
    #[error("workflow task not started: logical_seq={logical_seq}")]
    WorkflowTaskNotStarted { logical_seq: u64 },
    /// An operation referenced an activity that does not exist
    /// in the open set.
    #[error("unknown activity: {0}")]
    UnknownActivity(String),
    /// A different request owns the current pause.
    #[error("activity is already paused")]
    ActivityAlreadyPaused,
    /// A worker's completion, failure or cancellation was applied to an
    /// attempt that no worker started. The runtime checks the start against
    /// the same state first, so this is an internal fault.
    #[error("activity response applied before the attempt started: {0}")]
    ActivityResponseBeforeStart(String),
    /// A selected retry field makes a target's merged policy invalid.
    /// The reason is the public validation message for the entire update.
    #[error("{0}")]
    InvalidActivityRetryPolicy(String),
    /// A prevalidated activity-options request is internally inconsistent.
    ///
    /// Public field validation belongs at the edge; this protects the pure
    /// transition from applying an incomplete runtime-supplied restore map.
    #[error("invalid activity options: {0}")]
    InvalidActivityOptions(String),
    /// An operation referenced a timer that does not exist in
    /// the open set.
    #[error("unknown timer: {0}")]
    UnknownTimer(String),
    /// An operation referenced a child workflow that does not
    /// exist in the open set.
    #[error("unknown child: {0:?}")]
    UnknownChild(tokeira_types::WorkflowId),
    /// A child start confirmation referenced a stale
    /// initiated event ID.
    #[error(
        "stale child confirmation for {child_workflow_id:?}: expected initiated_event_id {expected_initiated_event_id}"
    )]
    StaleChildConfirmation {
        child_workflow_id: tokeira_types::WorkflowId,
        expected_initiated_event_id: i64,
    },
    /// A later start result attempted to replace an already-confirmed child.
    #[error("child start is already confirmed: {0:?}")]
    ChildStartAlreadyConfirmed(tokeira_types::WorkflowId),
    /// A first-task release did not identify this child's committed relationship.
    #[error("stale child first-task release")]
    StaleChildRelease,
    /// The result names a different initiation or first child run.
    #[error("stale child result identity")]
    StaleChildResult,

    /// An external signal resolution referenced an unknown
    /// initiated event ID.
    #[error("unknown external signal: initiated_event_id={0}")]
    UnknownExternalSignal(i64),
    /// An external cancel resolution referenced an unknown
    /// initiated event ID.
    #[error("unknown external cancel: initiated_event_id={0}")]
    UnknownExternalCancel(i64),
    /// An update completion/rejection referenced an unknown
    /// update ID.
    #[error("unknown update: {0}")]
    UnknownUpdate(String),
    /// An update acceptance used an update ID that is already
    /// in the pending set.
    #[error("duplicate update id: {0}")]
    DuplicateUpdateId(String),
    /// The run has recorded the signal limit's worth of signals
    /// (`consts.ErrSignalsLimitExceeded`, `signal_workflow_util.go:53-61 @
    /// v1.31.0`). The edge answers `InvalidArgument` with
    /// [`crate::limits::SIGNAL_LIMIT_EXCEEDED_MESSAGE`]; a signal from another
    /// workflow fails on its sender with `SIGNAL_COUNT_LIMIT_EXCEEDED`
    /// (`signal-update-limits` criteria 2.1, 2.5).
    #[error("{}", crate::limits::SIGNAL_LIMIT_EXCEEDED_MESSAGE)]
    SignalLimitExceeded,
    /// An update reached one of the run's update limits, at admission or when a
    /// worker's acceptance or rejection would re-admit it
    /// (`signal-update-limits` criteria 2.9-2.13).
    #[error("{0}")]
    UpdateLimitExceeded(crate::limits::UpdateLimitExceeded),
    /// A new update's request carries completion callbacks and no request id
    /// ([`crate::UPDATE_CALLBACKS_WITHOUT_REQUEST_ID`]); refused after the
    /// update limits.
    #[error("{}", crate::UPDATE_CALLBACKS_WITHOUT_REQUEST_ID)]
    UpdateCallbacksWithoutRequestId,
    /// A `ScheduleNexusOperation` command used an operation ID
    /// that is already in the pending set.
    #[error("duplicate nexus operation id: {0}")]
    DuplicateNexusOperationId(String),
    /// An operation referenced a Nexus operation that does not
    /// exist in the pending set.
    #[error("unknown nexus operation: {0}")]
    UnknownNexusOperation(String),
    /// A Nexus resolution referenced a stale scheduled event
    /// ID.
    #[error(
        "stale nexus resolution for {operation_id}: expected scheduled_event_id {expected_scheduled_event_id}"
    )]
    StaleNexusResolution {
        operation_id: String,
        expected_scheduled_event_id: i64,
    },
    /// A delayed transport outcome belongs to an older invocation generation.
    #[error("stale nexus attempt for {operation_id}: current attempt is {expected_attempt}")]
    StaleNexusAttempt {
        operation_id: String,
        expected_attempt: u32,
    },
    /// A Nexus operation was already marked as started.
    #[error("nexus operation already started: {0}")]
    NexusOperationAlreadyStarted(String),
    /// A Nexus retry referenced an operation that is not backing off (already
    /// re-dispatched by a concurrent scanner tick, started, or resolved). The
    /// fence that prevents a double re-dispatch.
    #[error("nexus operation not backing off: {0}")]
    NexusOperationNotBackingOff(String),
    /// An attempt outcome or retry referenced an operation without a cancellation
    /// child.
    #[error("unknown nexus cancellation: {0}")]
    UnknownNexusCancellation(String),
    /// A cancellation attempt referenced a superseded cancel-request event.
    #[error(
        "stale nexus cancellation for {operation_id}: expected requested_event_id {expected_requested_event_id}"
    )]
    StaleNexusCancellation {
        operation_id: String,
        expected_requested_event_id: i64,
    },
    /// An attempt outcome arrived while no cancellation delivery was in flight.
    #[error("nexus cancellation not scheduled: {0}")]
    NexusCancellationNotScheduled(String),
    /// A retry tick referenced cancellation state that is no longer backing off.
    #[error("nexus cancellation not backing off: {0}")]
    NexusCancellationNotBackingOff(String),
    /// A `CompletionCallbackAttempted` referenced a callback index that is not in
    /// the run's `completion_callbacks`.
    #[error("unknown completion callback index: {0}")]
    UnknownCompletionCallback(usize),
    /// A `CompletionCallbackAttempted` targeted a callback already in a terminal
    /// state (`Succeeded`/`Failed`); a terminal callback is never re-attempted.
    #[error("completion callback {0} already terminal")]
    CompletionCallbackAlreadyTerminal(usize),
    /// The command requires the workflow to not be paused, but
    /// it is.
    #[error("workflow is paused")]
    WorkflowPaused,
    /// A paused workflow cannot force a new task from completion.
    #[error("Workflow is paused and force create new workflow task is not allowed.")]
    ForcedWorkflowTaskWhilePaused,
    /// An update request reached a running workflow whose workflow task keeps
    /// failing: its attempt is [`crate::limits::FAIL_UPDATE_WORKFLOW_TASK_ATTEMPT`]
    /// or more. v1.31.0 answers `WorkflowNotReady` at once
    /// (`updateworkflow/api.go:132-143 @ v1.31.0`).
    #[error("workflow task keeps failing")]
    UpdateWorkflowTaskFailing,
    /// A pause was requested but the workflow is already
    /// paused.
    #[error("workflow is already paused")]
    AlreadyPaused,
    /// An unpause was requested but the workflow is not
    /// paused.
    #[error("workflow is not paused")]
    NotPaused,
    /// A reset command violated a structural constraint (e.g.
    /// invalid fork event ID).
    #[error("reset constraint violation: {reason}")]
    ResetConstraintViolation { reason: String },
    /// A matching answer contradicts the copied start. The reset cannot
    /// publish a partial fork or retry the answer as a fresh start.
    #[error("add-childworkflow-{0}-event operation failed")]
    InconsistentResetChild(&'static str),
    /// Workflow commands were issued after a close command
    /// within the same task completion.
    #[error("commands after close at index {index}")]
    CommandsAfterClose { index: usize },
    /// Mutable state is inconsistent at the update call site: buffered
    /// events exist with no pending workflow task — "no pending WFT implies
    /// no buffered events"; v1.31.0 surfaces
    /// `ErrWorkflowTaskStateInconsistent` (Unavailable "Workflow task state
    /// is inconsistent.", updateworkflow/api.go:180-186; spec
    /// speculative-wft owner amendment F3).
    #[error("Workflow task state is inconsistent.")]
    WorkflowTaskStateInconsistent,

    /// The persisted task allocator cannot issue another SQL-representable identity.
    #[error("workflow task sequence exhausted")]
    WorkflowTaskSequenceExhausted,
    /// A worker update protocol message on `RespondWorkflowTaskCompleted`
    /// failed validation (spec speculative-wft K5, Req 6.1/6.2 + owner
    /// amendment F5). Like [`Reject::InvalidCommandAttributes`], this aborts
    /// the completion transition; the runtime then FAILS THE WORKFLOW TASK
    /// with cause `BadUpdateWorkflowExecutionMessage` and errors the
    /// completion call — v1.31.0 routes every bad update message through
    /// `failWorkflowTask(BAD_UPDATE_WORKFLOW_EXECUTION_MESSAGE, causeErr)`
    /// (workflow_task_completed_handler.go:375-425 @ v1.31.0).
    ///
    /// `message` is the v1.31.0 `causeErr` rendering, asserted by the corpus
    /// as substrings: "update {id} wasn't found on the server…"
    /// (workflow_task_completed_handler.go:381), "invalid state transition
    /// attempted for Update {id}: …" (`checkStateSet`,
    /// update/update.go:648-656), or the `validateAcceptanceMsg` shapes
    /// (update/validation.go:62-68). `not_found` marks the unknown-update
    /// case, which the spec (Req 6.2) surfaces as NotFound; the wrong-state
    /// and bad-sequencing cases surface as InvalidArgument.
    #[error("bad update workflow execution message: {message}")]
    BadUpdateMessage { message: String, not_found: bool },
    /// A computed transition broke a history-integrity rule: event ids
    /// continue contiguously, a started workflow task's history stays frozen
    /// until it closes, and no other event takes a workflow task's reserved
    /// ids (the transition check, `integrity.rs`). Nothing is committed. No
    /// correct path reaches it — it marks a kernel defect, and it surfaces as
    /// INTERNAL, as v1.31.0's error for a speculative task whose Scheduled id
    /// disagrees with its reserved one does
    /// (workflow_task_state_machine.go:1501-1503 @ v1.31.0).
    #[error("transition breaks history integrity: {0}")]
    HistoryIntegrity(String),
}
