//! Retry policy model for workflow and activity executions.
//!
//! Retry decisions are evaluated by the kernel during history replay, not at the
//! edge or in the SDK. This keeps retry semantics deterministic and replayable:
//! the kernel inspects the policy, the current attempt count, and the failure
//! type to decide whether to schedule another attempt or transition to a
//! terminal failure state.

use serde::{Deserialize, Serialize};
use time::Duration;

/// Retry policy attached to a workflow or activity execution.
///
/// The kernel evaluates this policy when deciding whether a
/// failed activity or workflow task should be retried or
/// should transition to a terminal failure state.
///
/// The backoff formula is:
///
/// ```text
/// delay = min(
///     initial_interval * backoff_coefficient ^ (attempt - 1),
///     maximum_interval,
/// )
/// ```
///
/// See `docs/architecture/020-kernel.md` for how the kernel
/// applies retry decisions during history replay.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct RetryPolicy {
    /// Base delay before the first retry.
    pub initial_interval: Duration,
    /// Multiplier applied to the interval after each attempt.
    ///
    /// A coefficient of `1.0` produces fixed-interval retries;
    /// values above `1.0` produce exponential backoff. A client can
    /// send an infinite one, or one that is not a number.
    pub backoff_coefficient: f64,
    /// Upper bound on the computed delay. `None` means no cap.
    pub maximum_interval: Option<Duration>,
    /// Total number of attempts (including the initial one).
    ///
    /// `0` means unlimited retries (subject to execution
    /// timeout).
    pub maximum_attempts: u32,
    /// Error type strings that should not be retried.
    ///
    /// If the failure's type matches any entry in this list
    /// the kernel skips retry and transitions directly to
    /// `Failed`.
    pub non_retryable_error_types: Vec<String>,
}

/// Two coefficients that are not a number are equal. A derived comparison would find such
/// a policy unequal to itself. A start whose answer was lost is answered again only if the
/// activity still equals the one that started, so its worker would never get the task.
impl PartialEq for RetryPolicy {
    fn eq(&self, other: &Self) -> bool {
        // Named one by one, so that a new field can't be left out.
        let Self {
            initial_interval,
            backoff_coefficient,
            maximum_interval,
            maximum_attempts,
            non_retryable_error_types,
        } = self;
        *initial_interval == other.initial_interval
            && (*backoff_coefficient == other.backoff_coefficient
                || backoff_coefficient.is_nan() && other.backoff_coefficient.is_nan())
            && *maximum_interval == other.maximum_interval
            && *maximum_attempts == other.maximum_attempts
            && *non_retryable_error_types == other.non_retryable_error_types
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_policy_equals_itself_and_no_policy_that_differs_in_a_field() {
        for backoff_coefficient in [2.0, f64::INFINITY, f64::NAN] {
            let policy = RetryPolicy {
                initial_interval: Duration::seconds(1),
                backoff_coefficient,
                maximum_interval: Some(Duration::seconds(100)),
                maximum_attempts: 3,
                non_retryable_error_types: vec!["fatal".into()],
            };
            assert_eq!(policy, policy.clone());
            let changes: [fn(&mut RetryPolicy); 5] = [
                |policy| policy.initial_interval = Duration::seconds(2),
                |policy| policy.backoff_coefficient = 1.0,
                |policy| policy.maximum_interval = None,
                |policy| policy.maximum_attempts = 0,
                |policy| policy.non_retryable_error_types.clear(),
            ];
            for change in changes {
                let mut other = policy.clone();
                change(&mut other);
                assert_ne!(policy, other);
                assert_ne!(other, policy);
            }
        }
    }
}
