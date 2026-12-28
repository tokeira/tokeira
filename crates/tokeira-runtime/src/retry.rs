//! Workflow retry-policy defaults and activity retry evaluation.
//!
//! A schedule's start fills in and checks its policy here. The edge does the same for a
//! start that a client sends, and both must decide alike. Activity evaluation decides
//! whether to retry and how long to wait; it does not use the workflow defaulting function.

use time::Duration;
use tokeira_proto::enums::TimeoutType;
use tokeira_types::RetryPolicy;

/// Retry-relevant fields of the outer worker failure, or a server timeout.
///
/// Causes remain in the opaque history payload but never influence this decision
/// (service/history/workflow/retry.go:56-68,115-151 @ v1.31.0). This is request
/// data, not durable state; the edge preserves duration conversion semantics.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub enum ActivityFailure {
    /// Missing failures and unrecognized outer kinds are retryable.
    #[default]
    Other,
    /// Cancellation failures never retry.
    Canceled,
    /// Termination failures never retry.
    Terminated,
    /// Preserve unknown enum values as well as the four named timeout kinds.
    Timeout(i32),
    /// Server failures ignore application-type exclusions.
    Server {
        /// Worker or payload-admission decision to end retries.
        non_retryable: bool,
    },
    /// Application failures match the exact type, including an empty string.
    Application {
        /// Case-sensitive policy exclusion key.
        error_type: String,
        /// Worker decision to end retries before checking the retry budget.
        non_retryable: bool,
        /// Overrides both the interval and maximum, even when zero or negative.
        next_retry_delay: Option<Duration>,
    },
}

impl ActivityFailure {
    /// Whether the outer failure permits retry under the policy's exclusions.
    /// Schedule timeouts additionally carry terminal `RetryState::Timeout` in
    /// the runtime (service/history/workflow/mutable_state_impl.go:6260-6269
    /// @ v1.31.0).
    pub fn is_retryable(&self, excluded: &[String]) -> bool {
        // Only application and eligible timeout kinds consult the type list:
        // service/history/workflow/retry.go:115-151 @ v1.31.0.
        match self {
            Self::Other => true,
            Self::Canceled | Self::Terminated => false,
            Self::Server { non_retryable } => !non_retryable,
            Self::Application {
                error_type,
                non_retryable,
                ..
            } => !non_retryable && !excluded.contains(error_type),
            Self::Timeout(kind) => {
                let name = match TimeoutType::try_from(*kind) {
                    Ok(TimeoutType::StartToClose) => "TemporalTimeout:StartToClose",
                    Ok(TimeoutType::Heartbeat) => "TemporalTimeout:Heartbeat",
                    _ => return false,
                };
                !excluded.iter().any(|candidate| candidate == name)
            }
        }
    }

    pub(crate) fn is_schedule_timeout(&self) -> bool {
        matches!(self, Self::Timeout(kind) if matches!(TimeoutType::try_from(*kind),
            Ok(TimeoutType::ScheduleToStart | TimeoutType::ScheduleToClose)))
    }
}

/// Fill unset fields of a supplied workflow policy before creating a run.
///
/// Callers must preserve `None` policies. Zero attempts remain unlimited, and
/// explicit nonzero fields are retained. Admission validates wire durations;
/// this function does not validate policies or decide whether a failure retries.
/// Defaults follow common/retrypolicy/retry_policy.go:32-56 @ v1.31.0. The default
/// maximum is 100 times the initial interval. It can be negative, or longer than the
/// longest interval. [`scheduled_retry_policy`] then refuses it or cuts it.
///
/// Schedules retain unset fields at create/update and default a copy at firing:
/// service/frontend/workflow_handler.go:3812-3861,4528-4532;
/// service/worker/scheduler/activities.go:67-74 @ v1.31.0.
pub fn workflow_retry_policy_with_defaults(mut policy: RetryPolicy) -> RetryPolicy {
    if policy.initial_interval.is_zero() {
        policy.initial_interval = Duration::seconds(1);
    }
    if policy.backoff_coefficient == 0.0 {
        policy.backoff_coefficient = 2.0;
    }
    if policy
        .maximum_interval
        .is_none_or(|interval| interval.is_zero())
    {
        policy.maximum_interval = Some(default_maximum_interval(policy.initial_interval));
    }
    policy
}

/// The maximum interval of a policy that has none, 100 times its initial one.
///
/// It is a product of signed 64-bit nanoseconds, as in v1.32.0. From an initial interval of
/// about three years on it wraps, and can be negative, zero or positive. It is then checked
/// like a maximum that was sent. So saturating it here would start what a direct start
/// refuses (common/retrypolicy/retry_policy.go:89-95,114-122 @ v1.32.0).
fn default_maximum_interval(initial: Duration) -> Duration {
    let longest = if initial.is_negative() {
        i64::MIN
    } else {
        i64::MAX
    };
    let nanoseconds = i64::try_from(initial.whole_nanoseconds()).unwrap_or(longest);
    Duration::nanoseconds(nanoseconds.wrapping_mul(100))
}

/// The longest interval that admission keeps, 100 years
/// (common/primitives/timestamp/duration.go:10-12,82-85 @ v1.32.0).
const LONGEST_INTERVAL: Duration = Duration::seconds(3_153_600_000);

/// The policy that a schedule's run starts with, or why nothing starts with it.
///
/// Create and update keep a schedule's policy unjudged, so each start fills in what it leaves
/// out and then checks it, in this order. A policy that allows one attempt never retries, and
/// is taken as it is (chasm/lib/workflow/validator.go:87-95 and
/// common/retrypolicy/retry_policy.go:80-140 @ v1.32.0).
///
/// It decides as the edge does for a direct start, whose answer names the exact fault.
///
/// # Errors
///
/// The reason for the log. Nobody waits for the answer to a scheduled start.
pub fn scheduled_retry_policy(policy: RetryPolicy) -> Result<RetryPolicy, String> {
    let mut policy = workflow_retry_policy_with_defaults(policy);
    if policy.maximum_attempts == 1 {
        return Ok(policy);
    }
    // An interval whose parts had different signs comes here as a negative one.
    let checked = |name: &str, interval: Duration| {
        if interval.is_negative() {
            return Err(format!(
                "invalid {name} set on retry policy: it is negative, or its seconds and \
                 nanoseconds have different signs"
            ));
        }
        Ok(interval.min(LONGEST_INTERVAL))
    };
    policy.initial_interval = checked("InitialInterval", policy.initial_interval)?;
    if policy.backoff_coefficient < 1.0 {
        return Err("BackoffCoefficient cannot be less than 1 on retry policy.".into());
    }
    policy.maximum_interval = policy
        .maximum_interval
        .map(|interval| checked("MaximumInterval", interval))
        .transpose()?;
    // Zero is no maximum. The default one is zero if its product wraps exactly to it.
    if policy
        .maximum_interval
        .is_some_and(|maximum| maximum.is_positive() && maximum < policy.initial_interval)
    {
        return Err("MaximumInterval cannot be less than InitialInterval on retry policy.".into());
    }
    // A schedule keeps the 32 bits of a negative count.
    if policy.maximum_attempts > i32::MAX as u32 {
        return Err("MaximumAttempts cannot be negative on retry policy.".into());
    }
    tokeira_kernel::validate_retry_timeout_types(&policy.non_retryable_error_types)?;
    Ok(policy)
}

/// Why a retry chain ended, mirroring the v1.31.0 `RetryState` derivation in
/// `nextBackoffInterval` / `RetryActivity` (`service/history/workflow/retry.go:70-113`,
/// `mutable_state_impl.go:6243-6270`). Carried so terminal resolutions can
/// report the correct `retry_state` instead of a collapsed generic value.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RetryExhaustedReason {
    /// The failure type is in the policy's non-retryable list (or the worker
    /// flagged the failure non-retryable).
    NonRetryableFailure,
    /// `maximum_attempts` was reached (`retry.go:96-98`).
    MaximumAttemptsReached,
    /// The interval is nonpositive without a maximum, or the next attempt begins
    /// strictly after retry expiration (service/history/workflow/retry.go:100-110
    /// @ v1.31.0).
    Timeout,
}

/// Outcome of evaluating an activity retry policy.
#[derive(Clone, Debug, PartialEq)]
pub enum RetryDecision {
    /// The activity should be retried at `next_attempt` after `backoff`.
    Retry {
        next_attempt: u32,
        backoff: Duration,
    },
    /// The retry chain ends; `reason` maps to the terminal `RetryState`.
    Exhausted { reason: RetryExhaustedReason },
}

/// Evaluate whether a failed activity should be retried, mirroring
/// `nextBackoffInterval` (service/history/workflow/retry.go:70-113 @ v1.31.0):
/// classify the outer failure, enforce the attempt limit, then test the interval
/// and exact expiration. An application's requested delay replaces policy timing.
/// The caller owns no-policy, cancel, schedule-timeout and pause precedence.
pub fn evaluate_activity_retry(
    policy: &RetryPolicy,
    current_attempt: u32,
    failure: &ActivityFailure,
    now: time::OffsetDateTime,
    expiration: Option<time::OffsetDateTime>,
) -> RetryDecision {
    if !failure.is_retryable(&policy.non_retryable_error_types) {
        return RetryDecision::Exhausted {
            reason: RetryExhaustedReason::NonRetryableFailure,
        };
    }

    if policy.maximum_attempts > 0 && current_attempt.max(1) >= policy.maximum_attempts {
        return RetryDecision::Exhausted {
            reason: RetryExhaustedReason::MaximumAttemptsReached,
        };
    }

    // A requested delay replaces both interval and maximum after the attempt
    // limit. Negative delays deliberately survive: a nonzero maximum replaces
    // a nonpositive interval with itself (service/history/workflow/mutable_state_impl.go:6300-6317;
    // service/history/workflow/retry.go:96-107 @ v1.31.0).
    let (backoff, maximum) = match failure {
        ActivityFailure::Application {
            next_retry_delay: Some(delay),
            ..
        } => (*delay, *delay),
        _ => (
            compute_retry_backoff(policy, current_attempt),
            policy.maximum_interval.unwrap_or_default(),
        ),
    };
    if maximum.is_zero() && backoff <= Duration::ZERO {
        return RetryDecision::Exhausted {
            reason: RetryExhaustedReason::Timeout,
        };
    }
    // Equality permits retry (service/history/workflow/retry.go:109 @ v1.31.0).
    // Do not saturate this comparison: overflow past the latest stored date
    // is still after expiration, not equality with that date.
    if let Some(expiration) = expiration
        && now
            .checked_add(backoff)
            .is_none_or(|next| next > expiration)
    {
        return RetryDecision::Exhausted {
            reason: RetryExhaustedReason::Timeout,
        };
    }

    RetryDecision::Retry {
        next_attempt: current_attempt.saturating_add(1),
        backoff,
    }
}

/// Compute a nanosecond retry interval; zero maximum means uncapped.
/// A nonzero maximum replaces both nonpositive and over-maximum results.
pub fn compute_retry_backoff(policy: &RetryPolicy, attempt: u32) -> Duration {
    // The interval domain is signed nanoseconds, including conversion of legacy
    // stored inputs. Rust's float cast saturates overflow; this selects the
    // saturating interpretation of the architecture-dependent Go conversion
    // (common/backoff/retry.go:183-185 @ v1.31.0).
    let initial = policy
        .initial_interval
        .whole_nanoseconds()
        .clamp(i128::from(i64::MIN), i128::from(i64::MAX));
    let nanos =
        initial as f64 * integer_retry_power(policy.backoff_coefficient, attempt.saturating_sub(1));
    let mut computed = Duration::nanoseconds((nanos as i64).max(0));
    if let Some(maximum) = policy.maximum_interval.map(|maximum| {
        Duration::nanoseconds(
            maximum
                .whole_nanoseconds()
                .clamp(i128::from(i64::MIN), i128::from(i64::MAX)) as i64,
        )
    }) && !maximum.is_zero()
        && (computed <= Duration::ZERO || computed > maximum)
    {
        computed = maximum;
    }
    computed
}

// Match Go's low-bit multiplication order so platform powf/powi rounding cannot
// change the truncated nanosecond interval (common/backoff/retry.go:183-185
// @ v1.31.0; Go src/math/pow.go:131-156 @ go1.26.2).
fn integer_retry_power(mut factor: f64, mut exponent: u32) -> f64 {
    let mut result = 1.0;
    while exponent != 0 {
        if exponent & 1 == 1 {
            result *= factor;
        }
        factor *= factor;
        exponent >>= 1;
    }
    result
}

#[cfg(test)]
mod duration_tests {
    use super::*;
    use proptest::prelude::*;

    #[test]
    fn retry_backoff_matches_go_integer_power_rounding() {
        // Expected intervals come from Go's math.Pow and the nanosecond conversion
        // in common/backoff/retry.go:183-185 @ v1.31.0, without a maximum masking rounding.
        let actual = [
            (1.01, 4, Duration::seconds(1)),
            (1.2, 4, Duration::seconds(1)),
            (1.2, 6, Duration::seconds(1)),
            (3.0, 35, Duration::nanoseconds(1)),
        ]
        .map(|(backoff_coefficient, attempt, initial_interval)| {
            let policy = RetryPolicy {
                initial_interval,
                backoff_coefficient,
                maximum_interval: None,
                maximum_attempts: 0,
                non_retryable_error_types: Vec::new(),
            };
            let backoff = compute_retry_backoff(&policy, attempt);
            let workflow = crate::runtime::workflow_task::retry_backoff(&policy, attempt, None);
            assert_eq!(workflow, Some(backoff), "a workflow waits the same time");
            backoff.whole_nanoseconds()
        });
        assert_eq!(
            actual,
            [
                1_030_300_999,
                1_728_000_000,
                2_488_320_000,
                16_677_181_699_666_568,
            ]
        );
    }

    // The first retry takes the power of zero, which is one for every factor. Later ones
    // overflow with an infinite factor, and have no interval with one that is not a number
    // (common/backoff/retry.go:178-184 and service/history/workflow/retry.go:100-107 @ v1.32.0).
    #[test]
    fn a_factor_without_a_finite_interval_waits_the_maximum_or_ends_the_retries() {
        let initial = Duration::seconds(2);
        let maximum = Duration::seconds(100);
        let longest = Duration::nanoseconds(i64::MAX);
        for (factor, maximum_interval, second) in [
            (f64::INFINITY, Some(maximum), Some(maximum)),
            (f64::INFINITY, Some(Duration::ZERO), Some(longest)),
            (f64::INFINITY, None, Some(longest)),
            (f64::MAX, Some(maximum), Some(maximum)),
            (f64::MAX, None, Some(longest)),
            (f64::NAN, Some(maximum), Some(maximum)),
            (f64::NAN, Some(Duration::ZERO), None),
            (f64::NAN, None, None),
        ] {
            let policy = RetryPolicy {
                initial_interval: initial,
                backoff_coefficient: factor,
                maximum_interval,
                maximum_attempts: 0,
                non_retryable_error_types: Vec::new(),
            };
            for (attempt, expected) in [(1, Some(initial)), (2, second), (u32::MAX, second)] {
                let case = format!("{factor} up to {maximum_interval:?}, attempt {attempt}");
                let decision = evaluate_activity_retry(
                    &policy,
                    attempt,
                    &ActivityFailure::Other,
                    time::OffsetDateTime::UNIX_EPOCH,
                    None,
                );
                let retry = expected.map_or(
                    RetryDecision::Exhausted {
                        reason: RetryExhaustedReason::Timeout,
                    },
                    |backoff| RetryDecision::Retry {
                        next_attempt: attempt.saturating_add(1),
                        backoff,
                    },
                );
                assert_eq!(decision, retry, "an activity with {case}");
                let workflow = crate::runtime::workflow_task::retry_backoff(&policy, attempt, None);
                assert_eq!(workflow, expected, "a workflow with {case}");
            }
        }
    }

    // common/retrypolicy/retry_policy.go:80-140 @ v1.32.0
    #[test]
    fn a_scheduled_retry_policy_is_filled_in_and_then_checked() {
        let seconds = Duration::seconds;
        let policy =
            |initial, backoff_coefficient, maximum: Option<i64>, attempts: i32| RetryPolicy {
                initial_interval: seconds(initial),
                backoff_coefficient,
                maximum_interval: maximum.map(seconds),
                maximum_attempts: attempts as u32,
                non_retryable_error_types: Vec::new(),
            };
        let century = LONGEST_INTERVAL.whole_seconds();
        for (sent, kept) in [
            (policy(0, 0.0, None, 0), policy(1, 2.0, Some(100), 0)),
            (policy(3, 1.0, Some(3), 5), policy(3, 1.0, Some(3), 5)),
            (
                policy(century + 1, 1.0, Some(century + 2), 0),
                policy(century, 1.0, Some(century), 0),
            ),
            // One attempt never retries, so nothing about it is judged or capped.
            (
                policy(century + 1, -1.0, Some(-1), 1),
                policy(century + 1, -1.0, Some(-1), 1),
            ),
        ] {
            assert_eq!(scheduled_retry_policy(sent), Ok(kept));
        }
        // Each is wrong in this and in everything that is checked after it.
        for (sent, reason) in [
            (policy(-1, 0.5, Some(-2), -1), "InitialInterval"),
            (policy(5, 0.5, Some(-2), -1), "BackoffCoefficient"),
            (policy(5, 1.0, Some(-2), -1), "MaximumInterval set"),
            (policy(5, 1.0, Some(2), -1), "MaximumInterval cannot"),
            (policy(5, 1.0, None, -1), "MaximumAttempts"),
            (policy(5, 1.0, None, i32::MIN), "MaximumAttempts"),
        ] {
            let error = scheduled_retry_policy(sent).unwrap_err();
            assert!(error.contains(reason), "{error}");
        }
        let mut typed = policy(0, 0.0, None, 0);
        typed.non_retryable_error_types = vec!["TemporalTimeout:Never".into()];
        assert!(scheduled_retry_policy(typed.clone()).is_err());
        typed.non_retryable_error_types = vec!["TemporalTimeout:Heartbeat".into()];
        assert!(scheduled_retry_policy(typed).is_ok());
    }

    // common/retrypolicy/retry_policy.go:89-95,109-122 @ v1.32.0
    #[test]
    fn a_scheduled_start_checks_the_default_maximum_as_it_wraps() {
        let policy = |initial_interval, maximum_interval, maximum_attempts| RetryPolicy {
            initial_interval,
            backoff_coefficient: 2.0,
            maximum_interval,
            maximum_attempts,
            non_retryable_error_types: Vec::new(),
        };
        let wrapped = Duration::nanoseconds(553_255_926_290_448_384);
        let negative = Duration::nanoseconds(-8_446_744_073_709_551_616);
        let last = Duration::nanoseconds(i64::MAX / 100);
        for (initial, attempts, kept) in [
            (last, 0, Ok(LONGEST_INTERVAL)),
            (last + Duration::NANOSECOND, 0, Err("MaximumInterval set")),
            (
                Duration::seconds(100_000_000),
                0,
                Err("MaximumInterval set"),
            ),
            // One attempt never retries, so its maximum isn't judged.
            (Duration::seconds(100_000_000), 1, Ok(negative)),
            (Duration::seconds(190_000_000), 0, Ok(wrapped)),
            (
                Duration::seconds(185_000_000),
                0,
                Err("MaximumInterval cannot"),
            ),
            (Duration::nanoseconds(1 << 62), 0, Ok(Duration::ZERO)),
            (Duration::MAX, 0, Err("MaximumInterval set")),
        ] {
            let case = format!("{initial:?}, {attempts} attempts");
            match (
                scheduled_retry_policy(policy(initial, None, attempts)),
                kept,
            ) {
                (Ok(actual), Ok(maximum)) => assert_eq!(
                    actual,
                    policy(initial.min(LONGEST_INTERVAL), Some(maximum), attempts),
                    "{case}"
                ),
                (Err(actual), Err(reason)) => assert!(actual.contains(reason), "{case}: {actual}"),
                (actual, _) => panic!("{case}: {actual:?}"),
            }
        }
    }

    #[test]
    fn activity_retry_expiration_is_inclusive() {
        let now = time::OffsetDateTime::UNIX_EPOCH;
        let backoff = Duration::seconds(1);
        let policy = RetryPolicy {
            initial_interval: Duration::seconds(2),
            backoff_coefficient: 1.0,
            maximum_interval: Some(backoff),
            maximum_attempts: 0,
            non_retryable_error_types: Vec::new(),
        };
        let retry = RetryDecision::Retry {
            next_attempt: 2,
            backoff,
        };
        let exhausted = RetryDecision::Exhausted {
            reason: RetryExhaustedReason::Timeout,
        };
        let latest = time::PrimitiveDateTime::MAX.assume_utc();
        for (case, now, expiration, expected) in [
            // service/history/workflow/retry.go:105-109 @ v1.31.0: cap before comparing; equality retries.
            (
                "exactly at expiration",
                now,
                Some(now + backoff),
                retry.clone(),
            ),
            // service/history/workflow/retry.go:109 @ v1.31.0: one nanosecond after expires.
            (
                "one nanosecond after",
                now,
                Some(now + backoff - Duration::nanoseconds(1)),
                exhausted.clone(),
            ),
            // service/history/workflow/retry.go:109 @ v1.31.0: one nanosecond before retries.
            (
                "one nanosecond before",
                now,
                Some(now + backoff + Duration::nanoseconds(1)),
                retry.clone(),
            ),
            // service/history/workflow/retry.go:109 @ v1.31.0: nil expiration imposes no time limit.
            ("no expiration", now, None, retry.clone()),
            // service/history/workflow/retry.go:109 @ v1.31.0: equality also retries at the latest stored date.
            (
                "exactly at latest date",
                latest - backoff,
                Some(latest),
                retry,
            ),
            // service/history/workflow/retry.go:109 @ v1.31.0: saturation must not turn a later time into equality.
            (
                "beyond latest date",
                latest - backoff + Duration::nanoseconds(1),
                Some(latest),
                exhausted,
            ),
        ] {
            assert_eq!(
                evaluate_activity_retry(
                    &policy,
                    1,
                    &crate::retry::ActivityFailure::Other,
                    now,
                    expiration
                ),
                expected,
                "{case}"
            );
        }
    }

    proptest! {
        // Feature: runtime-activity-timeouts, Property 16: stored retry inputs never overflow.
        #[test]
        fn stored_retry_backoff_is_total(
            seconds in any::<i64>(),
            coefficient in any::<f64>(),
            attempt in any::<u32>(),
        ) {
            let policy = RetryPolicy {
                initial_interval: Duration::seconds(seconds),
                backoff_coefficient: coefficient,
                maximum_interval: None,
                maximum_attempts: 0,
                non_retryable_error_types: Vec::new(),
            };
            let _ = compute_retry_backoff(&policy, attempt);
            let _ = crate::runtime::workflow_task::retry_backoff(&policy, attempt, None);
            let _ = evaluate_activity_retry(
                &policy,
                attempt, &crate::retry::ActivityFailure::Other,
                time::OffsetDateTime::UNIX_EPOCH,
                Some(time::OffsetDateTime::UNIX_EPOCH.saturating_add(Duration::MAX)),
            );
        }
    }
}
