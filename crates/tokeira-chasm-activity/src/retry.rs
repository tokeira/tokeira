//! The pure activity retry decision.
//!
//! The fenced update records the reason a retry was denied so Describe and Poll
//! can return the same decision even after the deadline has passed
//! (chasm/lib/activity/activity.go:1430-1471,2002-2007 @ v1.32.0).

use crate::{
    backoff::exponential_retry_interval,
    state::{ActivityState, ActivityStatus},
};
use tokeira_proto::enums::RetryState;

/// The outcome of a retry decision.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RetryOutcome {
    /// Reschedule the activity after this backoff interval (in nanoseconds).
    Reschedule(i64),
    /// The terminal reason is part of the failed outcome.
    Terminal(RetryState),
}

/// Decide whether an otherwise retryable attempt fits its policy and deadline.
/// A positive worker override replaces exponential backoff. The attempt limit
/// takes precedence over the deadline (chasm/lib/activity/activity.go:1456-1500 @ v1.32.0).
pub fn retry_decision(state: &ActivityState, now: i64, override_nanos: i64) -> RetryOutcome {
    if state.status() == ActivityStatus::CancelRequested {
        return RetryOutcome::Terminal(RetryState::CancelRequested);
    }
    if state.status() != ActivityStatus::Started {
        return RetryOutcome::Terminal(RetryState::Unspecified);
    }
    let enough_attempts = state.maximum_attempts == 0 || state.attempt < state.maximum_attempts;
    if !enough_attempts {
        return RetryOutcome::Terminal(RetryState::MaximumAttemptsReached);
    }

    // The interval: honour the override (NextRetryDelay) when positive, else the
    // exponential backoff for the current attempt count.
    let interval = if override_nanos > 0 {
        override_nanos
    } else {
        exponential_retry_interval(
            state.retry_initial_interval_nanos,
            state.retry_backoff_coefficient,
            state.retry_maximum_interval_nanos,
            state.attempt,
        )
    };

    // Waiting for initial dispatch does not consume the retry budget.
    if state.schedule_to_close_nanos == 0 {
        return RetryOutcome::Reschedule(interval);
    }
    let deadline = crate::timeouts::deadline_after_nanos(
        state.first_dispatch_nanos(),
        state.schedule_to_close_nanos,
    );
    if crate::timeouts::deadline_after_nanos(now, interval) < deadline {
        RetryOutcome::Reschedule(interval)
    } else {
        RetryOutcome::Terminal(RetryState::Timeout)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const SEC: i64 = 1_000_000_000;

    fn started(attempt: i32) -> ActivityState {
        let mut s = ActivityState {
            attempt,
            stamp: attempt as i64,
            retry_initial_interval_nanos: SEC,
            retry_backoff_coefficient: 2.0,
            retry_maximum_interval_nanos: 100 * SEC,
            scheduled_time_nanos: 0,
            ..ActivityState::default()
        };
        s.set_status(ActivityStatus::Started);
        s
    }

    #[test]
    fn unlimited_attempts_reschedules_with_exponential_interval() {
        // attempt 1, no schedule-to-close → reschedule after the initial interval.
        assert_eq!(
            retry_decision(&started(1), 0, 0),
            RetryOutcome::Reschedule(SEC)
        );
        // attempt 2 → 2s backoff.
        assert_eq!(
            retry_decision(&started(2), 0, 0),
            RetryOutcome::Reschedule(2 * SEC)
        );
    }

    #[test]
    fn exhausted_attempts_is_terminal() {
        let mut s = started(3);
        s.maximum_attempts = 3; // attempt 3 of 3 → no retry.
        assert_eq!(
            retry_decision(&s, 0, 0),
            RetryOutcome::Terminal(RetryState::MaximumAttemptsReached)
        );
    }

    #[test]
    fn attempt_below_max_reschedules() {
        let mut s = started(2);
        s.maximum_attempts = 3; // attempt 2 of 3 → retry.
        assert_eq!(retry_decision(&s, 0, 0), RetryOutcome::Reschedule(2 * SEC));
    }

    #[test]
    fn override_interval_takes_precedence() {
        assert_eq!(
            retry_decision(&started(2), 0, 5 * SEC),
            RetryOutcome::Reschedule(5 * SEC)
        );
    }

    #[test]
    fn insufficient_budget_is_terminal() {
        // schedule_to_close = 10s anchored at scheduled_time 0; now = 9.5s, the 1s
        // backoff would land at 10.5s > 10s deadline → no retry.
        let mut s = started(1);
        s.schedule_to_close_nanos = 10 * SEC;
        let now = 9_500_000_000; // 9.5s
        assert_eq!(
            retry_decision(&s, now, 0),
            RetryOutcome::Terminal(RetryState::Timeout)
        );
    }

    #[test]
    fn sufficient_budget_reschedules() {
        let mut s = started(1);
        s.schedule_to_close_nanos = 10 * SEC;
        let now = 2 * SEC; // 2s + 1s backoff = 3s < 10s deadline.
        assert_eq!(retry_decision(&s, now, 0), RetryOutcome::Reschedule(SEC));
    }

    #[test]
    fn not_started_is_terminal() {
        // A reschedule is impossible from CANCEL_REQUESTED (only STARTED).
        let mut s = started(1);
        s.set_status(ActivityStatus::CancelRequested);
        assert_eq!(
            retry_decision(&s, 0, 0),
            RetryOutcome::Terminal(RetryState::CancelRequested)
        );
    }
}
