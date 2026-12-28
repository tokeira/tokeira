//! The activity legal transition table and the stamp-fenced `apply`.
//!
//! A worker token addresses a started attempt. Completion by ID can also
//! supply the result before pickup (chasm/lib/activity/statemachine.go:192-225
//! @ v1.32.0).
//!
//! | event | legal from | to |
//! |-------|-----------|----|
//! | `Scheduled` | `Unspecified` | `Scheduled` |
//! | `Rescheduled` | `Started` | `Scheduled` |
//! | `Started` | `Scheduled` | `Started` |
//! | `Completed` | `Started`, `CancelRequested` | `Completed` |
//! | `CompletedById` | `Scheduled`, `Started`, `CancelRequested` | `Completed` |
//! | `Failed` | `Started`, `CancelRequested` | `Failed` |
//! | `CancelRequested` | `Scheduled`, `Started`, `CancelRequested` | `CancelRequested` |
//! | `Canceled` | `CancelRequested` | `Canceled` |
//! | `Terminated` | `Scheduled`, `Started`, `CancelRequested` | `Terminated` |
//! | `TimedOut` | `Scheduled`, `Started`, `CancelRequested` | `TimedOut` |
//!
//! An illegal `(from, event)` returns [`ChasmError::IllegalTransition`] leaving the
//! state untouched (Requirement 11.5). A [`ActivityEvent::TimedOut`] whose `stamp`
//! does not match the live attempt is **superseded** — applied as a no-op
//! (Requirement 11.6) — because a retry has already moved the attempt on and the
//! validate-then-drop gate would have reaped its timer.

use prost::Message as _;
use tokeira_chasm::{ChasmError, MutableContext, Task, TaskKind, TaskOutcome};
use tokeira_proto::{
    enums::RetryState,
    failure::{Failure, failure::FailureInfo},
};

use crate::{
    callbacks::{self, CallbackAttemptOutcome, CallbackSpec},
    state::{ActivityState, ActivityStatus},
    tasks::{
        DISPATCH_TASK_ID, DispatchTask, HEARTBEAT_TASK_ID, HeartbeatTimer,
        SCHEDULE_TO_CLOSE_TASK_ID, SCHEDULE_TO_START_TASK_ID, START_TO_CLOSE_TASK_ID,
        ScheduleToCloseTimer, ScheduleToStartTimer, StartToCloseTimer,
    },
};

/// Translate the durable activity outcome for an Internal callback. The result
/// and failure remain opaque Temporal bytes; active states have no outcome.
/// Missing or malformed timeout failure metadata yields the Unspecified type (0).
pub fn terminal_outcome(state: &ActivityState) -> Option<TaskOutcome> {
    match state.status() {
        ActivityStatus::Completed => Some(TaskOutcome::Completed {
            payload: state.result.clone(),
        }),
        ActivityStatus::Failed => Some(TaskOutcome::Failed {
            failure: if state.outcome_failure().is_empty() {
                Failure {
                    message: state.failure.clone(),
                    ..Default::default()
                }
                .encode_to_vec()
            } else {
                state.outcome_failure().to_vec()
            },
            retryable: false,
        }),
        ActivityStatus::Canceled => Some(TaskOutcome::Canceled {
            details: state.canceled_details.clone(),
        }),
        ActivityStatus::Terminated => Some(TaskOutcome::Terminated),
        ActivityStatus::TimedOut => {
            let timeout_type = Failure::decode(state.outcome_failure())
                .ok()
                .and_then(|failure| match failure.failure_info {
                    Some(FailureInfo::TimeoutFailureInfo(info)) => Some(info.timeout_type),
                    _ => None,
                })
                .unwrap_or_default();
            Some(TaskOutcome::TimedOut { timeout_type })
        }
        _ => None,
    }
}

/// The kind of timeout a [`ActivityEvent::TimedOut`] records.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TimeoutType {
    /// Not started before the schedule-to-start deadline.
    ScheduleToStart,
    /// Not closed before the schedule-to-close deadline.
    ScheduleToClose,
    /// Not closed before the start-to-close deadline.
    StartToClose,
    /// No heartbeat before the heartbeat deadline.
    Heartbeat,
}

impl TimeoutType {
    /// The canonical timeout-type name, matching the v1.32.0 `enums.TimeoutType`
    /// short string used in the timeout failure message (`createStartToCloseTimeoutFailure`
    /// et al. `@ v1.32.0`). The edge maps this to the proto `TimeoutType` enum value.
    pub fn as_str(self) -> &'static str {
        match self {
            TimeoutType::ScheduleToStart => "ScheduleToStart",
            TimeoutType::ScheduleToClose => "ScheduleToClose",
            TimeoutType::StartToClose => "StartToClose",
            TimeoutType::Heartbeat => "Heartbeat",
        }
    }
}

/// An event applied to an activity. Payloads are the minimum the MVP transition
/// needs; richer provenance (worker identity, deployment) rides later.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ActivityEvent {
    /// Attach callbacks before completion; Internal targets are executor-only at
    /// the edge, since this pure component cannot identify the caller (decision D2).
    CallbacksAttached {
        /// Seeds `<request_id>-<index>` identities for idempotent upsert.
        request_id: String,
        /// Destinations in attach order; the component assigns state and time.
        callbacks: Vec<CallbackSpec>,
        /// Caller-supplied cap, including existing ids before upsert.
        max_callbacks: usize,
    },
    /// Record one delivery result while preserving the activity's terminal status.
    CallbackAttempted {
        /// Attached callback identity.
        id: String,
        /// Classified delivery result with any retry deadline supplied by the executor.
        outcome: CallbackAttemptOutcome,
    },
    /// Finish callback backoff and stage another delivery with the new attempt fence.
    CallbackRetryDue {
        /// Attached callback identity.
        id: String,
    },
    /// Initial scheduling (begins attempt 1).
    Scheduled,
    /// Retry after a failed attempt (begins the next attempt).
    Rescheduled {
        /// Preserve the structured failure for opt-in Describe during backoff.
        failure_payload: Vec<u8>,
        /// Recorded failure message from the prior attempt.
        failure: String,
        /// Identity reported with the failed attempt. This can differ from the
        /// polling identity and therefore replaces `last_worker_identity`.
        identity: String,
        /// Presence counts as a heartbeat even for an empty Payloads message.
        last_heartbeat_details: Option<Vec<u8>>,
        /// The backoff interval before the retry, in nanoseconds. The new attempt is
        /// scheduled at `now + interval_nanos` (`tryReschedule`,
        /// `chasm/lib/activity/activity.go:1416-1454 @ v1.32.0`); the delayed
        /// dispatch and the re-anchored schedule-to-start timer both fire from
        /// there.
        interval_nanos: i64,
    },
    /// A worker picked up the activity.
    Started {
        /// Client headers belong to this pickup, including an absent value on retry.
        sdk_name: Option<String>,
        /// Version reported by the polling worker.
        sdk_version: Option<String>,
        /// Worker pickup time, Unix nanoseconds.
        started_time_nanos: i64,
        /// Identity of the worker that picked up the attempt (recorded as the
        /// activity's `last_worker_identity`).
        identity: String,
    },
    /// Completion by ID may supply a result before any worker picks up this attempt.
    CompletedById {
        /// Encoded worker result.
        result: Vec<u8>,
        /// Identity from the completion request.
        identity: String,
    },
    /// The activity completed successfully.
    Completed {
        /// Serialized result payload.
        result: Vec<u8>,
        /// Identity reported by the worker completing the attempt.
        identity: String,
    },
    /// The activity failed terminally.
    Failed {
        /// Decision made against the live attempt inside the update fence.
        retry_state: RetryState,
        /// Failure message (surfaced as `info.last_failure.message` and the quick
        /// outcome message).
        failure: String,
        /// The full encoded `Failure` proto the worker reported, persisted so the
        /// describe outcome round-trips it exactly (empty when the caller has only a
        /// message).
        failure_payload: Vec<u8>,
        /// Identity reported by the worker failing the attempt.
        identity: String,
        /// Omission preserves the checkpoint recorded by earlier heartbeats.
        last_heartbeat_details: Option<Vec<u8>>,
    },
    /// A cancel was requested.
    CancelRequested {
        /// Requesting identity.
        identity: String,
        /// The cancel request's `request_id`, stored for idempotency/conflict
        /// detection on a repeated cancel
        /// (`chasm/lib/activity/activity.go:947-967 @ v1.32.0`).
        request_id: String,
        /// The cancel reason, echoed on `info.canceled_reason`.
        reason: String,
    },
    /// The cancel took effect: a worker acknowledged it, or no worker held the
    /// activity when it was requested.
    Canceled {
        /// Encoded `Payloads` for the canceled outcome: the worker's, or the
        /// request's reason where no worker held the activity.
        details: Vec<u8>,
    },
    /// An operator terminated the activity.
    Terminated {
        /// Termination reason.
        reason: String,
        /// Identity of the terminating client.
        identity: String,
        /// The terminate request's `request_id`, stored for idempotency/conflict
        /// detection on a repeated terminate (`activity.go:697-708 @ v1.32.0`).
        request_id: String,
    },
    /// A worker heartbeat: records the latest heartbeat details without changing
    /// status (legal only while `Started`/`CancelRequested`). Status-preserving so a
    /// heartbeat neither advances the attempt nor closes the activity
    /// (`RecordActivityTaskHeartbeat` records onto `LastHeartbeat`,
    /// `chasm/lib/activity/activity.go @ v1.32.0`).
    Heartbeat {
        /// Encoded `Payloads` of the worker's heartbeat details.
        details: Vec<u8>,
    },
    /// A timeout fired; carries the firing timer's attempt `stamp` for fencing.
    TimedOut {
        /// Reason no further attempt is scheduled.
        retry_state: RetryState,
        /// The attempt stamp the firing timer was scheduled for.
        stamp: i64,
        /// Which timeout fired.
        timeout_type: TimeoutType,
        /// The fired timeout with heartbeat details and the prior attempt's
        /// failure. A retry prevented by expiration has a separate outcome.
        failure_payload: Vec<u8>,
    },
}

impl ActivityEvent {
    /// A short stable name for the event, used in [`ChasmError::IllegalTransition`].
    fn name(&self) -> &'static str {
        match self {
            ActivityEvent::CallbacksAttached { .. } => "CallbacksAttached",
            ActivityEvent::CallbackAttempted { .. } => "CallbackAttempted",
            ActivityEvent::CallbackRetryDue { .. } => "CallbackRetryDue",
            ActivityEvent::Scheduled => "Scheduled",
            ActivityEvent::Rescheduled { .. } => "Rescheduled",
            ActivityEvent::Started { .. } => "Started",
            ActivityEvent::CompletedById { .. } | ActivityEvent::Completed { .. } => "Completed",
            ActivityEvent::Failed { .. } => "Failed",
            ActivityEvent::CancelRequested { .. } => "CancelRequested",
            ActivityEvent::Canceled { .. } => "Canceled",
            ActivityEvent::Terminated { .. } => "Terminated",
            ActivityEvent::Heartbeat { .. } => "Heartbeat",
            ActivityEvent::TimedOut { .. } => "TimedOut",
        }
    }
}

/// The legal target status for `(from, event)`, or `None` if the transition is
/// illegal. Reproduces the `NewTransition` source lists in `statemachine.go @
/// v1.32.0` exactly (Requirement 11.4, 11.5).
pub fn legal_target(from: ActivityStatus, event: &ActivityEvent) -> Option<ActivityStatus> {
    use ActivityStatus::*;
    let legal =
        |allowed: &[ActivityStatus], to: ActivityStatus| allowed.contains(&from).then_some(to);
    match event {
        ActivityEvent::CallbacksAttached { .. } => {
            legal(&[Unspecified, Scheduled, Started, CancelRequested], from)
        }
        ActivityEvent::CallbackAttempted { .. } | ActivityEvent::CallbackRetryDue { .. } => {
            Some(from)
        }
        ActivityEvent::Scheduled => legal(&[Unspecified], Scheduled),
        ActivityEvent::Rescheduled { .. } => legal(&[Started], Scheduled),
        ActivityEvent::Started { .. } => legal(&[Scheduled], Started),
        ActivityEvent::CompletedById { .. } => {
            legal(&[Scheduled, Started, CancelRequested], Completed)
        }
        ActivityEvent::Completed { .. } => legal(&[Started, CancelRequested], Completed),
        ActivityEvent::Failed { .. } => legal(&[Started, CancelRequested], Failed),
        ActivityEvent::CancelRequested { .. } => {
            legal(&[Scheduled, Started, CancelRequested], CancelRequested)
        }
        ActivityEvent::Canceled { .. } => legal(&[CancelRequested], Canceled),
        ActivityEvent::Terminated { .. } => {
            legal(&[Scheduled, Started, CancelRequested], Terminated)
        }
        // Status-preserving: a heartbeat keeps the activity in its current status
        // (legal only while Started/CancelRequested), so the target is `from`.
        ActivityEvent::Heartbeat { .. } => legal(&[Started, CancelRequested], from),
        ActivityEvent::TimedOut { .. } => legal(&[Scheduled, Started, CancelRequested], TimedOut),
    }
}

/// Apply `event` to `state`, scheduling the resulting tasks via `ctx`
/// (Requirement 11.4–11.7).
///
/// - An illegal `(from, event)` returns [`ChasmError::IllegalTransition`] and
///   leaves `state` unchanged (Requirement 11.5).
/// - A [`ActivityEvent::TimedOut`] with a stale `stamp` is a superseded no-op
///   returning `Ok(())` (Requirement 11.6).
/// - On `Scheduled`/`Rescheduled` the dispatch task and the relevant pure timers
///   are scheduled; on `Started` the start-to-close and heartbeat timers are
///   scheduled. Terminal transitions stage standby callbacks and validate-then-drop
///   reaps the outstanding activity timers. Callback bookkeeping preserves activity status.
pub fn apply(
    state: &mut ActivityState,
    event: ActivityEvent,
    ctx: &mut dyn MutableContext,
) -> Result<(), ChasmError> {
    let from = state.status();

    if let ActivityEvent::CallbacksAttached { callbacks, .. } = &event {
        // Empty attachment precedes the closed check upstream, including on a
        // closed activity (chasm/lib/activity/activity.go:435–441 @ v1.32.0).
        if callbacks.is_empty() {
            return Ok(());
        }
        if from.is_terminal() {
            return Err(ChasmError::FailedPrecondition(
                "cannot attach callbacks to a closed activity".to_owned(),
            ));
        }
    }

    // Stamp fence: a timeout for a superseded attempt is a no-op (Requirement 11.6).
    if let ActivityEvent::TimedOut { stamp, .. } = &event
        && *stamp != state.stamp
    {
        return Ok(());
    }

    let to = legal_target(from, &event).ok_or_else(|| ChasmError::IllegalTransition {
        from: format!("{from:?}"),
        event: event.name().to_owned(),
    })?;

    let now = ctx.now_unix_nanos();
    match &event {
        ActivityEvent::CallbacksAttached {
            request_id,
            callbacks,
            max_callbacks,
        } => {
            callbacks::attach(state, request_id, callbacks, *max_callbacks, now)?;
        }
        ActivityEvent::CallbackAttempted { id, outcome } => {
            callbacks::record_attempt(state, id, outcome, ctx, now)?
        }
        ActivityEvent::CallbackRetryDue { id } => callbacks::retry_due(state, id, ctx)?,
        ActivityEvent::Scheduled => {
            state.attempt += 1;
            state.stamp += 1;
            state.scheduled_time_nanos = now;
            // Both the timer outbox and the timeout evaluator use the same dispatch
            // anchor (chasm/lib/activity/statemachine.go:50-83 @ v1.32.0).
            state.attempt_scheduled_time_nanos = state.first_dispatch_nanos();
            schedule_attempt_timers(state, ctx, state.attempt_scheduled_time_nanos, true)?;
        }
        ActivityEvent::Rescheduled {
            failure_payload,
            failure,
            identity,
            last_heartbeat_details,
            interval_nanos,
        } => {
            state.attempt += 1;
            state.stamp += 1;
            // A retry waits only for backoff. Moving the original schedule would
            // also move the expiration deadline (chasm/lib/activity/activity.go:1606-1614 @ v1.32.0).
            let retry_scheduled = crate::timeouts::deadline_after_nanos(now, *interval_nanos);
            state.attempt_scheduled_time_nanos = retry_scheduled;
            state.last_attempt_complete_time_nanos = now;
            state.current_retry_interval_nanos = *interval_nanos;
            state.failure = failure.clone();
            state.failure_payload.clear();
            state.attempt_failure_payload = Some(failure_payload.clone());
            // Completion/failure request identity is authoritative for the last
            // worker, even when it differs from the poll identity
            // (`chasm/lib/activity/statemachine.go @ v1.32.0`).
            state.last_worker_identity = identity.clone();
            state.started_time_nanos = 0;
            if let Some(details) = last_heartbeat_details {
                record_heartbeat(state, details, now);
            }
            // Re-arm schedule-to-start (anchored at the retry time) and the delayed
            // dispatch; do NOT re-arm schedule-to-close (it spans attempts).
            schedule_attempt_timers(state, ctx, retry_scheduled, false)?;
        }
        ActivityEvent::Started {
            sdk_name,
            sdk_version,
            started_time_nanos,
            identity,
        } => {
            let started = if *started_time_nanos > 0 {
                *started_time_nanos
            } else {
                now
            };
            // Overwrite both fields even on a headerless poll so a retry cannot
            // inherit a previous worker's SDK (chasm/lib/activity/statemachine.go:149-151 @ v1.32.0).
            state.sdk_name.clone_from(sdk_name);
            state.sdk_version.clone_from(sdk_version);
            state.started_time_nanos = started;
            state.last_worker_identity = identity.clone();
            if state.start_to_close_nanos > 0 {
                schedule_pure(
                    ctx,
                    START_TO_CLOSE_TASK_ID,
                    &StartToCloseTimer {
                        stamp: state.stamp,
                        fire_at_nanos: crate::timeouts::deadline_after_nanos(
                            started,
                            state.start_to_close_nanos,
                        ),
                    },
                )?;
            }
            if state.heartbeat_nanos > 0 {
                schedule_pure(
                    ctx,
                    HEARTBEAT_TASK_ID,
                    &HeartbeatTimer {
                        stamp: state.stamp,
                        fire_at_nanos: crate::timeouts::deadline_after_nanos(
                            started,
                            state.heartbeat_nanos,
                        ),
                    },
                )?;
            }
        }
        ActivityEvent::CompletedById { result, identity }
        | ActivityEvent::Completed { result, identity } => {
            // Force completion has no matching pickup or start timers
            // (chasm/lib/activity/statemachine.go:206-217 @ v1.32.0).
            if from == ActivityStatus::Scheduled {
                state.started_time_nanos = now;
            }
            state.last_attempt_complete_time_nanos = now;
            state.result = result.clone();
            state.last_worker_identity = identity.clone();
        }
        ActivityEvent::Failed {
            retry_state,
            failure,
            failure_payload,
            identity,
            last_heartbeat_details,
        } => {
            // Only a closing failure needs a substitute. Synthesizing one before
            // retry admission would change the decision and expose it on retry
            // (chasm/lib/activity/statemachine.go:250-267 @ v1.32.0).
            state.failure = failure.clone();
            state.retry_state = Some(*retry_state as i32);
            state.failure_payload.clear();
            state.attempt_failure_payload = Some(if failure_payload.is_empty() {
                if state.failure.is_empty() {
                    state.failure = "activity task failed without failure details".into();
                }
                Failure {
                    message: state.failure.clone(),
                    ..Default::default()
                }
                .encode_to_vec()
            } else {
                failure_payload.clone()
            });
            state.last_worker_identity = identity.clone();
            if let Some(details) = last_heartbeat_details {
                record_heartbeat(state, details, now);
            }
        }
        ActivityEvent::CancelRequested {
            identity,
            request_id,
            reason,
        } => {
            // Store cancel request_id/reason for idempotency + `info.canceled_reason`.
            // The requester identity is NOT written to last_worker_identity (that
            // names the polling worker, not the canceller) — it rides CancelState in
            // v1.32.0, which tokeira does not yet surface.
            state.cancel_request_id = request_id.clone();
            state.cancel_reason = reason.clone();
            state.cancel_identity = identity.clone();
        }
        ActivityEvent::Canceled { details } => {
            state.failure = "Activity canceled".to_owned();
            state.canceled_details = details.clone();
        }
        ActivityEvent::Terminated {
            reason,
            identity,
            request_id,
        } => {
            state.failure = reason.clone();
            state.terminate_request_id = request_id.clone();
            state.terminate_identity = identity.clone();
        }
        // Persist a replacement deadline so restart recovery needs only the
        // outbox. At close, validation drops timers anchored before this heartbeat
        // (`activity.go:1725-1734`, `activity_tasks.go:255-266 @ v1.32.0`).
        ActivityEvent::Heartbeat { details } => {
            record_heartbeat(state, details, now);
            if state.heartbeat_nanos > 0 {
                schedule_pure(
                    ctx,
                    HEARTBEAT_TASK_ID,
                    &HeartbeatTimer {
                        stamp: state.stamp,
                        fire_at_nanos: crate::timeouts::deadline_after_nanos(
                            now,
                            state.heartbeat_nanos,
                        ),
                    },
                )?;
            }
        }
        ActivityEvent::TimedOut {
            retry_state,
            timeout_type,
            failure_payload,
            ..
        } => {
            state.retry_state = Some(*retry_state as i32);
            // Both timeout failures need the prior message until their causes
            // have been captured, including on a retry begun before tag 45.
            let mut message = format!("activity {} timeout", timeout_type.as_str());
            match timeout_type {
                TimeoutType::ScheduleToStart | TimeoutType::ScheduleToClose => {
                    // A schedule deadline does not fail an attempt. Preserve any
                    // legacy failure before reusing its slot for the outcome
                    // (chasm/lib/activity/statemachine.go:407-417 @ v1.32.0).
                    if state.attempt_failure_payload.is_none() {
                        state.attempt_failure_payload = Some(state.attempt_failure().into_owned());
                    }
                    state.failure_payload.clone_from(failure_payload);
                }
                TimeoutType::Heartbeat | TimeoutType::StartToClose => {
                    // Both failures must refer to the *previous* attempt. Build
                    // the distinct outcome before replacing the attempt failure
                    // (chasm/lib/activity/statemachine.go:418-447 @ v1.32.0).
                    if *retry_state == RetryState::Timeout {
                        message = crate::timeouts::RETRY_EXPIRED_MESSAGE.into();
                        state.failure_payload = crate::timeouts::closing_timeout_failure(
                            state,
                            TimeoutType::ScheduleToClose,
                            message.clone(),
                        );
                    } else {
                        state.failure_payload.clear();
                    }
                    state.attempt_failure_payload = Some(failure_payload.clone());
                    state.last_attempt_complete_time_nanos = now;
                    state.current_retry_interval_nanos = 0;
                }
            }
            state.failure = message;
        }
    }

    state.set_status(to);
    // Every node serves every standalone activity, and one of 0.9.1 answers and
    // calls back from the outcome's field alone. Its next write drops the field
    // of the last attempt, and with it a failure that is only there
    // (`terminal_outcome`, `crates/tokeira-chasm-activity/src/statemachine.rs
    // @ v0.9.1`). When the last attempt's failure is the outcome, move it: that
    // is the form 0.9.1 writes itself, and `attempt_failure` finds it there. A
    // second copy could take the activity over DSQL's 10 MiB a transaction. A
    // transition that has set the outcome's field keeps two different failures.
    if !from.is_terminal()
        && matches!(to, ActivityStatus::Failed | ActivityStatus::TimedOut)
        && state.failure_payload.is_empty()
        && let Some(failure) = state
            .attempt_failure_payload
            .take_if(|failure| !failure.is_empty())
    {
        state.failure_payload = failure;
    }
    if to.is_terminal() {
        callbacks::schedule_standby(state, ctx)?;
    }
    // Record the close time on the first terminal transition (`now` is the
    // transition's logical clock). This persists it on the node so the visibility
    // snapshot's close time is recomputable from state alone — the repair scanner's
    // precondition (Req 10.11).
    // Delivery bookkeeping must not move the activity's close time, even if its
    // original terminal transition used the injected clock's zero value.
    if to.is_terminal() && !from.is_terminal() && state.close_time_nanos == 0 {
        state.close_time_nanos = now;
    }
    Ok(())
}

// A failure checkpoint counts even though it arms no heartbeat timer.
// Absence on failure leaves both the time and the details unchanged
// (chasm/lib/activity/activity.go:629-635,1714-1736 @ v1.32.0).
fn record_heartbeat(state: &mut ActivityState, details: &[u8], now: i64) {
    state.total_heartbeat_count += 1;
    state.last_heartbeat_details = details.to_vec();
    state.last_heartbeat_time_nanos = now;
}

/// The same anchor releases dispatch and starts schedule-to-start. Only the
/// first dispatch arms schedule-to-close because that deadline spans retries
/// (chasm/lib/activity/statemachine.go:50-83,108-121 @ v1.32.0).
fn schedule_attempt_timers(
    state: &ActivityState,
    ctx: &mut dyn MutableContext,
    anchor: i64,
    initial: bool,
) -> Result<(), ChasmError> {
    if state.schedule_to_start_nanos > 0 {
        schedule_pure(
            ctx,
            SCHEDULE_TO_START_TASK_ID,
            &ScheduleToStartTimer {
                stamp: state.stamp,
                fire_at_nanos: crate::timeouts::deadline_after_nanos(
                    anchor,
                    state.schedule_to_start_nanos,
                ),
            },
        )?;
    }
    if initial && state.schedule_to_close_nanos > 0 {
        schedule_pure(
            ctx,
            SCHEDULE_TO_CLOSE_TASK_ID,
            &ScheduleToCloseTimer {
                stamp: state.stamp,
                fire_at_nanos: crate::timeouts::deadline_after_nanos(
                    state.first_dispatch_nanos(),
                    state.schedule_to_close_nanos,
                ),
            },
        )?;
    }
    // Preserve immediate delivery for an undelayed first attempt. Both a
    // delayed start and a retry carry their due time through crash recovery.
    let dispatch = DispatchTask {
        stamp: state.stamp,
        task_queue: state.task_queue.clone(),
    };
    let fire_at = (!initial || anchor > state.scheduled_time_nanos).then_some(anchor);
    ctx.add_task(
        TaskKind::SideEffect,
        DISPATCH_TASK_ID,
        encode_task(&dispatch)?,
        fire_at,
    )
}

/// Schedule one pure timer task into the owning node's outbox.
fn schedule_pure<T: Task>(
    ctx: &mut dyn MutableContext,
    task_type_id: u32,
    task: &T,
) -> Result<(), ChasmError> {
    ctx.add_task(
        TaskKind::Pure,
        task_type_id,
        encode_task(task)?,
        task.fire_at(),
    )
}

/// Serialize a task payload for the node outbox (postcard; internal to the activity
/// library, which also deserializes it in its validators).
fn encode_task<T: serde::Serialize>(task: &T) -> Result<Vec<u8>, ChasmError> {
    postcard::to_allocvec(task)
        .map_err(|e| ChasmError::Internal(format!("encode activity task: {e}")))
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use tokeira_chasm::{Context, ExecutionInfo, ExecutionKey};

    #[test]
    fn terminal_outcomes_preserve_each_durable_result() {
        let failure = Failure {
            message: "failed".into(),
            ..Default::default()
        }
        .encode_to_vec();
        let mut state = ActivityState {
            result: vec![1],
            failure: "fallback".into(),
            failure_payload: failure.clone(),
            canceled_details: vec![2],
            ..Default::default()
        };
        for (status, outcome) in [
            (
                ActivityStatus::Completed,
                TaskOutcome::Completed { payload: vec![1] },
            ),
            (
                ActivityStatus::Failed,
                TaskOutcome::Failed {
                    failure,
                    retryable: false,
                },
            ),
            (
                ActivityStatus::Canceled,
                TaskOutcome::Canceled { details: vec![2] },
            ),
            (ActivityStatus::Terminated, TaskOutcome::Terminated),
        ] {
            state.set_status(status);
            assert_eq!(terminal_outcome(&state), Some(outcome));
        }
        state.set_status(ActivityStatus::TimedOut);
        for timeout_type in 0..=4 {
            state.failure_payload = Failure {
                failure_info: Some(FailureInfo::TimeoutFailureInfo(
                    tokeira_proto::failure::TimeoutFailureInfo {
                        timeout_type,
                        ..Default::default()
                    },
                )),
                ..Default::default()
            }
            .encode_to_vec();
            assert_eq!(
                terminal_outcome(&state),
                Some(TaskOutcome::TimedOut { timeout_type })
            );
        }
        state.set_status(ActivityStatus::Failed);
        state.failure_payload.clear();
        assert_eq!(
            terminal_outcome(&state),
            Some(TaskOutcome::Failed {
                failure: Failure {
                    message: "fallback".into(),
                    ..Default::default()
                }
                .encode_to_vec(),
                retryable: false,
            })
        );
        for status in [
            ActivityStatus::Unspecified,
            ActivityStatus::Scheduled,
            ActivityStatus::Started,
            ActivityStatus::CancelRequested,
        ] {
            state.set_status(status);
            assert_eq!(terminal_outcome(&state), None);
        }
    }

    fn apply(
        state: &mut ActivityState,
        event: ActivityEvent,
        ctx: &mut dyn MutableContext,
    ) -> Result<(), ChasmError> {
        let result = super::apply(state, event, ctx);
        assert!(state.callbacks.is_empty());
        assert_eq!(
            crate::lifecycle_of(state),
            crate::lifecycle_for(state.status())
        );
        result
    }

    /// Decode a scheduled task for assertions without executing its handler.
    fn decode_task<T: serde::de::DeserializeOwned>(bytes: &[u8]) -> Result<T, ChasmError> {
        postcard::from_bytes(bytes).map_err(|e| ChasmError::Validation(format!("decode task: {e}")))
    }

    /// A minimal transition context that records scheduled tasks.
    pub(crate) struct TestCtx {
        key: ExecutionKey,
        pub(crate) now: i64,
        tasks: Vec<(TaskKind, u32, Vec<u8>, Option<i64>)>,
    }

    impl TestCtx {
        pub(crate) fn new(now: i64) -> Self {
            Self {
                key: ExecutionKey::new("ns", "act-1", "run-1"),
                now,
                tasks: Vec::new(),
            }
        }
    }

    impl Context for TestCtx {
        fn execution_key(&self) -> &ExecutionKey {
            &self.key
        }
        fn execution_info(&self) -> ExecutionInfo {
            ExecutionInfo::default()
        }
        fn now_unix_nanos(&self) -> i64 {
            self.now
        }
    }

    impl MutableContext for TestCtx {
        fn resolve_task(&mut self, _id: tokeira_chasm::TaskId) {}
        fn add_task(
            &mut self,
            kind: TaskKind,
            task_type_id: u32,
            payload: Vec<u8>,
            fire_at_unix_nanos: Option<i64>,
        ) -> Result<(), ChasmError> {
            self.tasks
                .push((kind, task_type_id, payload, fire_at_unix_nanos));
            Ok(())
        }
        fn mark_dirty(&mut self) -> Result<(), ChasmError> {
            Ok(())
        }
    }

    const SEC: i64 = 1_000_000_000;

    fn scheduled_state() -> ActivityState {
        // A state already in Scheduled at attempt 1, stamp 1, with timeouts set.
        let mut s = ActivityState {
            attempt: 1,
            stamp: 1,
            start_to_close_nanos: 10 * SEC,
            heartbeat_nanos: 2 * SEC,
            ..ActivityState::default()
        };
        s.set_status(ActivityStatus::Scheduled);
        s
    }

    proptest::proptest! {
        // Feature: v132-standalone-activities, Property 1: start-delay deadlines
        // Timer tasks and recovered deadlines agree, and retries wait only for backoff.
        #[test]
        fn start_delay_deadlines(
            schedule in 1i64..2_000_000_000_000_000_000,
            delay in 0i64..=3_153_600_000_000_000_000,
            queue in 1i64..100_000, close in 1i64..100_000,
            run in 1i64..10_000, heartbeat in 1i64..10_000,
            intervals in proptest::collection::vec(1i64..1_000, 1..5),
        ) {
            let mut state = ActivityState {
                start_delay_nanos: Some(delay),
                schedule_to_start_nanos: queue,
                schedule_to_close_nanos: close,
                start_to_close_nanos: run,
                heartbeat_nanos: heartbeat,
                ..Default::default()
            };
            let mut ctx = TestCtx::new(schedule);
            apply(&mut state, ActivityEvent::Scheduled, &mut ctx).unwrap();
            let first = schedule + delay;
            let deadline = first + close;
            let mut dispatch = first;
            for interval in intervals {
                let due = |id| ctx.tasks.iter().find(|task| task.1 == id).and_then(|task| task.3);
                assert_eq!(due(DISPATCH_TASK_ID).unwrap_or(schedule), dispatch);
                assert_eq!(due(SCHEDULE_TO_START_TASK_ID), Some(dispatch + queue));
                assert_eq!(due(SCHEDULE_TO_CLOSE_TASK_ID), (state.attempt == 1).then_some(deadline));
                assert_eq!(crate::next_timeout_deadline(&state), Some((dispatch + queue).min(deadline)));
                assert_eq!(state.first_dispatch_nanos(), first);
                assert_eq!(state.attempt_scheduled_time_nanos, dispatch);
                ctx.now = dispatch;
                ctx.tasks.clear();
                apply(&mut state, ActivityEvent::Started {
                    started_time_nanos: dispatch, identity: "worker".into(), sdk_name: None, sdk_version: None,
                }, &mut ctx).unwrap();
                assert_eq!(crate::next_timeout_deadline(&state), Some(deadline.min(dispatch + run.min(heartbeat))));
                let decision = crate::retry_decision(&state, dispatch, interval);
                if dispatch + interval >= deadline {
                    assert_eq!(decision, crate::RetryOutcome::Terminal(RetryState::Timeout));
                    break;
                }
                assert_eq!(decision, crate::RetryOutcome::Reschedule(interval));
                ctx.tasks.clear();
                apply(&mut state, ActivityEvent::Rescheduled {
                    failure: "retry".into(), failure_payload: vec![], identity: "worker".into(),
                    last_heartbeat_details: None, interval_nanos: interval,
                }, &mut ctx).unwrap();
                dispatch += interval;
            }
        }
    }

    #[test]
    fn scheduled_from_unspecified_bumps_attempt_and_schedules_dispatch() {
        let mut state = ActivityState {
            schedule_to_start_nanos: 5 * SEC,
            schedule_to_close_nanos: 30 * SEC,
            ..ActivityState::default()
        };
        let mut ctx = TestCtx::new(1_000);
        apply(&mut state, ActivityEvent::Scheduled, &mut ctx).expect("scheduled");
        assert_eq!(state.status(), ActivityStatus::Scheduled);
        assert_eq!(state.attempt, 1);
        assert_eq!(state.stamp, 1);
        // schedule-to-start + schedule-to-close pure timers and the dispatch task.
        assert!(
            ctx.tasks
                .iter()
                .any(|(k, id, _, _)| *k == TaskKind::Pure && *id == SCHEDULE_TO_START_TASK_ID)
        );
        assert!(
            ctx.tasks
                .iter()
                .any(|(k, id, _, _)| *k == TaskKind::Pure && *id == SCHEDULE_TO_CLOSE_TASK_ID)
        );
        assert!(
            ctx.tasks
                .iter()
                .any(|(k, id, _, fire)| *k == TaskKind::SideEffect
                    && *id == DISPATCH_TASK_ID
                    && fire.is_none())
        );
    }

    #[test]
    fn started_schedules_start_to_close_and_heartbeat() {
        let mut state = scheduled_state();
        let mut ctx = TestCtx::new(5_000);
        apply(
            &mut state,
            ActivityEvent::Started {
                sdk_name: None,
                sdk_version: None,
                started_time_nanos: 5_000,
                identity: "worker-1".to_owned(),
            },
            &mut ctx,
        )
        .expect("started");
        assert_eq!(state.status(), ActivityStatus::Started);
        let stc = ctx
            .tasks
            .iter()
            .find(|(k, id, _, _)| *k == TaskKind::Pure && *id == START_TO_CLOSE_TASK_ID)
            .expect("start-to-close timer");
        assert_eq!(stc.3, Some(5_000 + 10 * SEC));
        assert!(
            ctx.tasks
                .iter()
                .any(|(_, id, _, _)| *id == HEARTBEAT_TASK_ID)
        );
    }

    #[test]
    fn illegal_transition_is_rejected_and_leaves_state_unchanged() {
        // Completed is illegal from Scheduled.
        let mut state = scheduled_state();
        let before = state.clone();
        let mut ctx = TestCtx::new(0);
        let err = apply(
            &mut state,
            ActivityEvent::Completed {
                result: vec![1],
                identity: "worker-1".to_owned(),
            },
            &mut ctx,
        )
        .unwrap_err();
        assert!(matches!(err, ChasmError::IllegalTransition { .. }));
        assert_eq!(state, before);
        assert!(ctx.tasks.is_empty());
    }

    #[test]
    fn stale_stamp_timeout_is_superseded_noop() {
        // A timeout carrying an old stamp must not fire (Requirement 11.6).
        let mut state = scheduled_state(); // live stamp = 1
        let before = state.clone();
        let mut ctx = TestCtx::new(0);
        apply(
            &mut state,
            ActivityEvent::TimedOut {
                retry_state: tokeira_proto::enums::RetryState::Timeout,
                stamp: 0, // stale
                timeout_type: TimeoutType::ScheduleToStart,
                failure_payload: Vec::new(),
            },
            &mut ctx,
        )
        .expect("superseded no-op is Ok");
        assert_eq!(state, before);
    }

    #[test]
    fn matching_stamp_timeout_transitions_to_timed_out() {
        let mut state = scheduled_state(); // live stamp = 1
        let mut ctx = TestCtx::new(0);
        apply(
            &mut state,
            ActivityEvent::TimedOut {
                retry_state: tokeira_proto::enums::RetryState::Timeout,
                stamp: 1,
                timeout_type: TimeoutType::ScheduleToStart,
                failure_payload: Vec::new(),
            },
            &mut ctx,
        )
        .expect("timed out");
        assert_eq!(state.status(), ActivityStatus::TimedOut);
    }

    #[test]
    fn dispatch_task_payload_round_trips() {
        let mut state = ActivityState::default();
        let mut ctx = TestCtx::new(0);
        apply(&mut state, ActivityEvent::Scheduled, &mut ctx).expect("scheduled");
        let (_, _, payload, _) = ctx
            .tasks
            .iter()
            .find(|(_, id, _, _)| *id == DISPATCH_TASK_ID)
            .expect("dispatch task");
        let task: crate::tasks::DispatchTask = decode_task(payload).expect("decode");
        assert_eq!(task.stamp, state.stamp);
    }

    #[test]
    fn completed_from_started_sets_result() {
        let mut state = scheduled_state();
        let mut ctx = TestCtx::new(0);
        apply(
            &mut state,
            ActivityEvent::Started {
                sdk_name: None,
                sdk_version: None,
                started_time_nanos: 1,
                identity: "worker-1".to_owned(),
            },
            &mut ctx,
        )
        .expect("started");
        apply(
            &mut state,
            ActivityEvent::Completed {
                result: vec![9, 9],
                identity: "worker-2".to_owned(),
            },
            &mut ctx,
        )
        .expect("completed");
        assert_eq!(state.status(), ActivityStatus::Completed);
        assert_eq!(state.result, vec![9, 9]);
        assert_eq!(state.last_worker_identity, "worker-2");
    }

    #[test]
    fn terminal_transition_records_close_time() {
        // The close time is persisted on the terminal transition so the visibility
        // snapshot is recomputable from node state (the repair scanner precondition,
        // Req 10.11).
        let mut state = scheduled_state();
        let mut ctx = TestCtx::new(5_000);
        apply(
            &mut state,
            ActivityEvent::Started {
                sdk_name: None,
                sdk_version: None,
                started_time_nanos: 1,
                identity: "worker-1".to_owned(),
            },
            &mut ctx,
        )
        .expect("started");
        assert_eq!(
            state.close_time_nanos, 0,
            "an open activity has no close time"
        );

        apply(
            &mut state,
            ActivityEvent::Completed {
                result: vec![],
                identity: "worker-1".to_owned(),
            },
            &mut ctx,
        )
        .expect("completed");
        assert_eq!(
            state.close_time_nanos, 5_000,
            "close time = the terminal transition's clock"
        );
    }
}
