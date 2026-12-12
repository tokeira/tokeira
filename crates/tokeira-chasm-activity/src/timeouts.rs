//! Pure derivation of activity timeout deadlines from [`ActivityState`].
//!
//! The outbox can be rebuilt after loss. Recompute the same deadlines from
//! durable state as the tasks emitted at transition time. The first dispatch
//! anchors schedule-to-close across attempts, each dispatch anchors its own
//! schedule-to-start, and worker pickup starts the other clocks
//! (chasm/lib/activity/statemachine.go:50-83,140-175 @ v1.32.0).
//!
//! Unrepresentable deadlines saturate at the latest date. Admission caps new
//! client durations, but recovered history can still contain earlier uncapped
//! values; those must never panic or wrap into a different deadline.

use prost::Message as _;
use tokeira_proto::{
    enums::{CallbackState, RetryState},
    failure::{Failure, TimeoutFailureInfo, failure::FailureInfo},
};

use crate::{
    retry::{RetryOutcome, retry_decision},
    state::{ActivityState, ActivityStatus},
    statemachine::{ActivityEvent, TimeoutType},
};

/// Match the latest-date overflow policy used for workflow deadlines.
pub(crate) fn deadline_after_nanos(anchor: i64, duration: i64) -> i64 {
    anchor.checked_add(duration).unwrap_or(i64::MAX)
}

/// Earliest callback backoff deadline. The activity evaluator combines this with
/// its activity timeout hint; terminal activity status does not suppress delivery work.
pub fn next_callback_retry_deadline(state: &ActivityState) -> Option<i64> {
    state
        .callbacks
        .iter()
        .filter(|callback| callback.state() == CallbackState::BackingOff)
        .map(|callback| callback.next_attempt_time_nanos)
        .min()
}

/// Due callback ids in persisted attach order. The evaluator applies retry events
/// in this order and close validation drops the superseded timers.
pub fn due_callback_retries(state: &ActivityState, now: i64) -> Vec<String> {
    state
        .callbacks
        .iter()
        .filter(|callback| {
            callback.state() == CallbackState::BackingOff && callback.next_attempt_time_nanos <= now
        })
        .map(|callback| callback.id.clone())
        .collect()
}

/// Resolve the timeout and retry decision together for both timer delivery paths.
/// Schedule timeouts are final. A worker timeout can retry unless the policy
/// excludes its type (chasm/lib/activity/activity_tasks.go:110-116,156-165,194-220,276-302
/// and chasm/lib/activity/activity.go:1430-1441,1474-1481 @ v1.32.0).
pub fn timeout_event(state: &ActivityState, timeout_type: TimeoutType, now: i64) -> ActivityEvent {
    let retry_state = if state.status() == ActivityStatus::CancelRequested {
        RetryState::CancelRequested
    } else if matches!(
        timeout_type,
        TimeoutType::ScheduleToStart | TimeoutType::ScheduleToClose
    ) {
        RetryState::Timeout
    } else if tokeira_proto::common::RetryPolicy::decode(state.retry_policy.as_slice()).is_ok_and(
        |policy| {
            policy
                .non_retryable_error_types
                .iter()
                .any(|name| name.strip_prefix("TemporalTimeout:") == Some(timeout_type.as_str()))
        },
    ) {
        RetryState::NonRetryableFailure
    } else {
        match retry_decision(state, now, 0) {
            RetryOutcome::Reschedule(interval) => {
                return ActivityEvent::Rescheduled {
                    failure_payload: build_timeout_failure(timeout_type),
                    failure: format!("activity {} timeout", timeout_type.as_str()),
                    identity: state.last_worker_identity.clone(),
                    last_heartbeat_details: Vec::new(),
                    interval_nanos: interval,
                };
            }
            RetryOutcome::Terminal(reason) => reason,
        }
    };
    ActivityEvent::TimedOut {
        stamp: state.stamp,
        timeout_type,
        retry_state,
        failure_payload: closing_timeout_failure(
            state,
            timeout_type,
            format!("activity {} timeout", timeout_type.as_str()),
        ),
    }
}

// common/util.go:95-97 @ v1.32.0.
pub(crate) const RETRY_EXPIRED_MESSAGE: &str = "Not enough time to schedule next retry before activity ScheduleToClose timeout, giving up retrying";

/// While another retry is pending the attempt records only the timeout
/// (chasm/lib/activity/activity_tasks.go:195-220,278-302 and
/// chasm/lib/activity/activity.go:1436-1453,1677-1697 @ v1.32.0).
pub(crate) fn build_timeout_failure(kind: TimeoutType) -> Vec<u8> {
    timeout_failure(
        kind,
        format!("activity {} timeout", kind.as_str()),
        None,
        None,
    )
}

/// Both the terminal attempt and any overriding schedule outcome use the same
/// prior failure and heartbeat (chasm/lib/activity/statemachine.go:405-447 and
/// chasm/lib/activity/activity.go:1325-1351 @ v1.32.0).
pub(crate) fn closing_timeout_failure(
    state: &ActivityState,
    kind: TimeoutType,
    message: String,
) -> Vec<u8> {
    // Decoding an empty protobuf produces a present default message, which
    // would invent a cause or heartbeat for an activity that never had one.
    let prior = state.attempt_failure();
    let cause = (!prior.is_empty())
        .then(|| Failure::decode(prior.as_ref()).ok())
        .flatten();
    let details = state.last_heartbeat_details.as_slice();
    let heartbeat = (!details.is_empty())
        .then(|| tokeira_proto::common::Payloads::decode(details).ok())
        .flatten();
    timeout_failure(kind, message, cause, heartbeat)
}

fn timeout_failure(
    kind: TimeoutType,
    message: String,
    cause: Option<Failure>,
    last_heartbeat_details: Option<tokeira_proto::common::Payloads>,
) -> Vec<u8> {
    let timeout_type = match kind {
        TimeoutType::ScheduleToStart => tokeira_proto::enums::TimeoutType::ScheduleToStart,
        TimeoutType::ScheduleToClose => tokeira_proto::enums::TimeoutType::ScheduleToClose,
        TimeoutType::StartToClose => tokeira_proto::enums::TimeoutType::StartToClose,
        TimeoutType::Heartbeat => tokeira_proto::enums::TimeoutType::Heartbeat,
    };
    Failure {
        message,
        cause: cause.map(Box::new),
        failure_info: Some(FailureInfo::TimeoutFailureInfo(TimeoutFailureInfo {
            timeout_type: timeout_type as i32,
            last_heartbeat_details,
        })),
        ..Default::default()
    }
    .encode_to_vec()
}

/// One candidate timeout: its kind and the Unix-nanosecond deadline it fires at.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Candidate {
    timeout_type: TimeoutType,
    deadline: i64,
}

/// The timeout candidates active for `state` (those whose status precondition
/// holds and whose timeout is set). Order is irrelevant; callers pick by deadline.
fn candidates(state: &ActivityState) -> Vec<Candidate> {
    let status = state.status();
    if status.is_terminal() {
        return Vec::new();
    }
    let mut out = Vec::with_capacity(4);

    // schedule-to-close spans attempts and is the only timeout active in every
    // non-terminal status; the first dispatch anchors the shared budget.
    if state.schedule_to_close_nanos > 0 {
        out.push(Candidate {
            timeout_type: TimeoutType::ScheduleToClose,
            deadline: crate::timeouts::deadline_after_nanos(
                state.first_dispatch_nanos(),
                state.schedule_to_close_nanos,
            ),
        });
    }

    if status == ActivityStatus::Scheduled {
        if state.schedule_to_start_nanos > 0 {
            out.push(Candidate {
                timeout_type: TimeoutType::ScheduleToStart,
                deadline: crate::timeouts::deadline_after_nanos(
                    state.attempt_scheduled_time_nanos,
                    state.schedule_to_start_nanos,
                ),
            });
        }
    } else if matches!(
        status,
        ActivityStatus::Started | ActivityStatus::CancelRequested
    ) {
        if state.start_to_close_nanos > 0 {
            out.push(Candidate {
                timeout_type: TimeoutType::StartToClose,
                deadline: crate::timeouts::deadline_after_nanos(
                    state.started_time_nanos,
                    state.start_to_close_nanos,
                ),
            });
        }
        if state.heartbeat_nanos > 0 {
            let anchor = state
                .last_heartbeat_time_nanos
                .max(state.started_time_nanos);
            out.push(Candidate {
                timeout_type: TimeoutType::Heartbeat,
                deadline: crate::timeouts::deadline_after_nanos(anchor, state.heartbeat_nanos),
            });
        }
    }
    out
}

/// The timeout that is due at `now` (deadline `<= now`), or `None` if none is due.
///
/// When several are due simultaneously, schedule-to-close wins
/// (`statemachine.go:343 @ v1.31.0` — "schedule-to-close takes precedence when
/// multiple fire"); otherwise the earliest-deadline timeout fires first, matching
/// the chronological order distinct physical timers would have fired in.
pub fn due_timeout(state: &ActivityState, now: i64) -> Option<TimeoutType> {
    let due: Vec<Candidate> = candidates(state)
        .into_iter()
        .filter(|c| c.deadline <= now)
        .collect();
    if due
        .iter()
        .any(|c| c.timeout_type == TimeoutType::ScheduleToClose)
    {
        return Some(TimeoutType::ScheduleToClose);
    }
    due.into_iter()
        .min_by_key(|c| c.deadline)
        .map(|c| c.timeout_type)
}

/// The earliest timeout deadline for `state` (due or future), or `None` when the
/// activity is terminal or has no timeout armed. The sweeper re-arms the engine's
/// physical timer to this so the next firing is precise rather than busy-polled.
pub fn next_timeout_deadline(state: &ActivityState) -> Option<i64> {
    candidates(state).into_iter().map(|c| c.deadline).min()
}

#[cfg(test)]
mod tests {
    use super::*;

    const SEC: i64 = 1_000_000_000;

    fn scheduled() -> ActivityState {
        let mut s = ActivityState {
            attempt: 1,
            stamp: 1,
            scheduled_time_nanos: 0,
            attempt_scheduled_time_nanos: 0,
            schedule_to_start_nanos: 5 * SEC,
            schedule_to_close_nanos: 30 * SEC,
            ..ActivityState::default()
        };
        s.set_status(ActivityStatus::Scheduled);
        s
    }

    proptest::proptest! {
        // Every stored nanosecond deadline saturates instead of wrapping or panicking.
        #[test]
        fn stored_activity_deadlines_are_total(
            anchor in proptest::prelude::any::<i64>(),
            duration in proptest::prelude::any::<i64>(),
        ) {
            for status in [ActivityStatus::Scheduled, ActivityStatus::Started] {
                let mut state = ActivityState {
                    scheduled_time_nanos: anchor,
                    attempt_scheduled_time_nanos: anchor,
                    started_time_nanos: anchor,
                    last_heartbeat_time_nanos: anchor,
                    schedule_to_close_nanos: duration,
                    schedule_to_start_nanos: duration,
                    start_to_close_nanos: duration,
                    heartbeat_nanos: duration,
                    ..Default::default()
                };
                state.set_status(status);
                let _ = due_timeout(&state, anchor);
                let _ = next_timeout_deadline(&state);
                let _ = retry_decision(&state, anchor, duration);
                if duration > 0 {
                    proptest::prop_assert_eq!(
                        next_timeout_deadline(&state),
                        Some(
                            i64::try_from(i128::from(anchor) + i128::from(duration))
                                .unwrap_or(i64::MAX)
                        ),
                    );
                }
            }
        }
    }

    #[test]
    fn schedule_to_start_due_while_scheduled() {
        let s = scheduled();
        assert_eq!(due_timeout(&s, 4 * SEC), None);
        assert_eq!(due_timeout(&s, 5 * SEC), Some(TimeoutType::ScheduleToStart));
    }

    #[test]
    fn schedule_to_close_takes_precedence_on_simultaneous_due() {
        let mut s = scheduled();
        // Make both schedule-to-start and schedule-to-close due at the same instant.
        s.schedule_to_start_nanos = 30 * SEC;
        assert_eq!(
            due_timeout(&s, 30 * SEC),
            Some(TimeoutType::ScheduleToClose)
        );
    }

    #[test]
    fn start_to_close_and_heartbeat_pick_earliest() {
        let mut s = ActivityState {
            attempt: 1,
            stamp: 1,
            started_time_nanos: 0,
            start_to_close_nanos: 10 * SEC,
            heartbeat_nanos: 2 * SEC,
            ..ActivityState::default()
        };
        s.set_status(ActivityStatus::Started);
        // Heartbeat (2s) is earlier than start-to-close (10s).
        assert_eq!(due_timeout(&s, 2 * SEC), Some(TimeoutType::Heartbeat));
    }

    #[test]
    fn heartbeat_anchor_advances_with_last_heartbeat() {
        let mut s = ActivityState {
            attempt: 1,
            stamp: 1,
            started_time_nanos: 0,
            heartbeat_nanos: 2 * SEC,
            last_heartbeat_time_nanos: 3 * SEC,
            ..ActivityState::default()
        };
        s.set_status(ActivityStatus::Started);
        // Anchored at last heartbeat (3s) + 2s = 5s, not started (0) + 2s = 2s.
        assert_eq!(due_timeout(&s, 4 * SEC), None);
        assert_eq!(due_timeout(&s, 5 * SEC), Some(TimeoutType::Heartbeat));
    }

    #[test]
    fn closing_timeouts_record_why_retries_stopped() {
        let mut state = scheduled();
        let reason = |state: &ActivityState, kind| {
            let ActivityEvent::TimedOut { retry_state, .. } = timeout_event(state, kind, 30 * SEC)
            else {
                panic!("expected a terminal timeout")
            };
            retry_state
        };
        assert_eq!(
            reason(&state, TimeoutType::ScheduleToStart),
            RetryState::Timeout
        );
        assert_eq!(
            reason(&state, TimeoutType::ScheduleToClose),
            RetryState::Timeout
        );
        state.set_status(ActivityStatus::Started);
        assert_eq!(reason(&state, TimeoutType::Heartbeat), RetryState::Timeout);
        state.maximum_attempts = 1;
        assert_eq!(
            reason(&state, TimeoutType::StartToClose),
            RetryState::MaximumAttemptsReached
        );
        state.retry_policy = tokeira_proto::common::RetryPolicy {
            non_retryable_error_types: vec!["TemporalTimeout:Heartbeat".into()],
            ..Default::default()
        }
        .encode_to_vec();
        assert_eq!(
            reason(&state, TimeoutType::Heartbeat),
            RetryState::NonRetryableFailure
        );
        state.set_status(ActivityStatus::CancelRequested);
        for kind in [
            TimeoutType::Heartbeat,
            TimeoutType::StartToClose,
            TimeoutType::ScheduleToClose,
        ] {
            assert_eq!(reason(&state, kind), RetryState::CancelRequested);
        }
    }

    #[test]
    fn terminal_has_no_timeouts() {
        let mut s = scheduled();
        s.set_status(ActivityStatus::Completed);
        assert_eq!(due_timeout(&s, i64::MAX), None);
        assert_eq!(next_timeout_deadline(&s), None);
    }

    #[test]
    fn next_deadline_is_minimum_candidate() {
        let s = scheduled(); // s2s at 5s, s2c at 30s.
        assert_eq!(next_timeout_deadline(&s), Some(5 * SEC));
    }
}
