//! Long-poll admission control.
//!
//! Long polls (workflow/activity/Nexus task polls, history waits) are a transport
//! concern: they tie up sockets, memory, and scheduler slots while the caller
//! blocks for work. The danger is letting that pressure reach down into the
//! authoritative planes — a blocked poll must **not** pin durable runtime state or
//! hold a DSQL session open. [`LongPollGate`] enforces that boundary with a
//! semaphore bounding concurrent long polls *before* the request reaches the
//! broker/runtime; admission beyond the bound fails fast with
//! [`EdgeError::LongPollAdmissionTimeout`]
//! rather than queueing unboundedly. The complementary "return empty just before
//! the caller's deadline" budget is computed here (`long_poll_budget`,
//! `task_poll_deadline`) and applied at each poll call site, as is the check that a task
//! poll's caller set a deadline long enough to poll with (`validate_task_poll_timeout`).

use std::{sync::Arc, time::Duration};

use tokio::{
    sync::{OwnedSemaphorePermit, Semaphore},
    time::{Instant, timeout},
};

use crate::errors::{EdgeError, EdgeResult};

/// Longest a task poll waits for work: `matching.longPollExpirationInterval`'s one-minute
/// default (`common/dynamicconfig/constants.go @ v1.31.0`), which bounds the poll context
/// in `pollTask` (`service/matching/matching_engine.go @ v1.31.0`). Tokeira maps no
/// override for that key, so the default is the contract.
pub(crate) const TASK_POLL_TIMEOUT: Duration = Duration::from_secs(60);

/// Time a task poll leaves before the caller's deadline to answer empty instead of letting
/// that deadline fire. v1.31.0 applies the same second twice: the frontend answers empty
/// at once when less than this remains (`longPollTailRoom`,
/// `service/frontend/workflow_handler.go @ v1.31.0`), and matching ends the wait this long
/// before the deadline (`returnEmptyTaskTimeBudget`,
/// `service/matching/physical_task_queue_manager.go @ v1.31.0`).
pub(crate) const TASK_POLL_TAIL_ROOM: Duration = Duration::from_secs(1);

/// Least time a task poll's caller deadline may leave when the poll is admitted:
/// v1.31.0's `MinLongPollTimeout` (`common/constants.go:36 @ v1.31.0`).
pub(crate) const MIN_TASK_POLL_TIMEOUT: Duration = Duration::from_secs(2);

/// Refuse a task poll whose caller set no deadline with v1.31.0's `InvalidArgument`
/// "Context timeout is not set." (`ValidateLongPollContextTimeoutIsSet`,
/// `common/util.go:637-651 @ v1.31.0`), and one whose deadline leaves less than
/// [`MIN_TASK_POLL_TIMEOUT`] with its `FailedPrecondition` "Context timeout is too short."
/// (`ValidateLongPollContextTimeout`, `common/util.go:612-633 @ v1.31.0`).
///
/// v1.31.0's workflow, activity and Nexus poll handlers make this check first
/// (`service/frontend/workflow_handler.go:1017,1287,5943 @ v1.31.0`), once interceptors
/// such as namespace validation and authorization have run. Callers therefore make it
/// straight after authorization, before the poll records its worker, heartbeats or
/// poller. The refusal is an error rather than [`task_poll_deadline`]'s empty answer,
/// so a worker whose timeout is missing or set too short hears about it.
///
/// A gRPC caller sets the deadline with its call timeout, which arrives as the
/// `grpc-timeout` header, and an in-process caller sends that header itself. Temporal's
/// SDKs set one on every poll. The HTTP API serves no task poll.
pub(crate) fn validate_task_poll_timeout(
    caller_deadline: Option<Instant>,
    now: Instant,
) -> EdgeResult<()> {
    let Some(deadline) = caller_deadline else {
        return Err(EdgeError::BadRequest(
            "Context timeout is not set.".to_owned(),
        ));
    };
    if deadline.saturating_duration_since(now) < MIN_TASK_POLL_TIMEOUT {
        return Err(EdgeError::FailedPrecondition(
            "Context timeout is too short.".to_owned(),
        ));
    }
    Ok(())
}

/// A long poll's wait: `Min(caller_remaining - buffer, timeout)`, floored at zero, or the
/// full `timeout` when the caller sent no deadline. This is v1.31.0's
/// `contextutil.WithDeadlineBuffer` (`common/contextutil/deadline.go @ v1.31.0`): with no
/// parent deadline the buffer is not reserved, because nothing will fire after the wait.
pub(crate) fn long_poll_budget(
    caller_remaining: Option<Duration>,
    timeout: Duration,
    buffer: Duration,
) -> Duration {
    match caller_remaining {
        Some(remaining) => remaining.saturating_sub(buffer).min(timeout),
        None => timeout,
    }
}

/// The instant a task poll stops waiting, or `None` when it must answer empty at once.
///
/// With a caller deadline the wait ends [`TASK_POLL_TAIL_ROOM`] before it, capped at
/// `timeout`; with none, after `timeout`. When no more than the tail room remains the
/// poll answers empty without waiting — v1.31.0's frontend returns an empty response
/// once `now + longPollTailRoom` passes the deadline, and matching's buffered wait is zero
/// at exactly one second, so both boundaries answer empty
/// (`service/frontend/workflow_handler.go`, `contextNearDeadline` @ v1.31.0). An empty
/// answer is a success the SDK re-polls at once; an expired deadline is an error it backs
/// off from.
pub(crate) fn task_poll_deadline(
    caller_deadline: Option<Instant>,
    now: Instant,
    timeout: Duration,
) -> Option<Instant> {
    let remaining = caller_deadline.map(|deadline| deadline.saturating_duration_since(now));
    if remaining.is_some_and(|remaining| remaining <= TASK_POLL_TAIL_ROOM) {
        return None;
    }
    Some(now + long_poll_budget(remaining, timeout, TASK_POLL_TAIL_ROOM))
}

/// Admission control for long-poll requests.
///
/// Long polls are primarily an edge concern: they tie up sockets, memory, and
/// scheduler slots. They should *not* cause the runtime to pin durable state or
/// the storage layer to pin DSQL sessions.
///
/// This gate therefore limits concurrency before the request reaches the broker/runtime.
#[derive(Clone, Debug)]
pub struct LongPollConfig {
    pub max_concurrent: usize,
    pub acquire_timeout: Duration,
}

impl Default for LongPollConfig {
    fn default() -> Self {
        Self {
            max_concurrent: 10_000,
            acquire_timeout: Duration::from_millis(250),
        }
    }
}

#[derive(Clone, Debug)]
pub struct LongPollGate {
    sem: Arc<Semaphore>,
    config: LongPollConfig,
}

#[derive(Debug)]
pub struct LongPollPermit {
    _permit: OwnedSemaphorePermit,
}

impl LongPollGate {
    pub fn new(config: LongPollConfig) -> Self {
        Self {
            sem: Arc::new(Semaphore::new(config.max_concurrent)),
            config,
        }
    }

    pub fn available_permits(&self) -> usize {
        self.sem.available_permits()
    }

    pub async fn acquire(&self) -> EdgeResult<LongPollPermit> {
        let sem = self.sem.clone();

        let permit = timeout(self.config.acquire_timeout, sem.acquire_owned())
            .await
            .map_err(|_| EdgeError::LongPollAdmissionTimeout)?
            .map_err(|_| EdgeError::TooManyLongPolls)?;

        Ok(LongPollPermit { _permit: permit })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn deadline_after(now: Instant, millis: u64) -> Option<Instant> {
        Some(now + Duration::from_millis(millis))
    }

    #[test]
    fn far_caller_deadline_is_capped_at_the_long_poll_timeout() {
        let now = Instant::now();
        assert_eq!(
            task_poll_deadline(deadline_after(now, 600_000), now, TASK_POLL_TIMEOUT),
            Some(now + TASK_POLL_TIMEOUT)
        );
    }

    #[test]
    fn near_caller_deadline_waits_until_one_second_before_it() {
        let now = Instant::now();
        assert_eq!(
            task_poll_deadline(deadline_after(now, 5_000), now, TASK_POLL_TIMEOUT),
            Some(now + Duration::from_secs(4))
        );
        assert_eq!(
            task_poll_deadline(deadline_after(now, 1_001), now, TASK_POLL_TIMEOUT),
            Some(now + Duration::from_millis(1))
        );
    }

    #[test]
    fn caller_deadline_within_the_tail_room_answers_empty_at_once() {
        let now = Instant::now();
        for millis in [0, 500, 999, 1_000] {
            assert_eq!(
                task_poll_deadline(deadline_after(now, millis), now, TASK_POLL_TIMEOUT),
                None,
                "{millis} ms left"
            );
        }
        let passed = now.checked_sub(Duration::from_secs(1));
        assert_eq!(task_poll_deadline(passed, now, TASK_POLL_TIMEOUT), None);
    }

    #[test]
    fn caller_deadline_under_two_seconds_is_too_short() {
        let now = Instant::now();
        for millis in [0, 1, 1_000, 1_999] {
            let error = validate_task_poll_timeout(deadline_after(now, millis), now)
                .expect_err("less than two seconds is refused");
            assert!(
                matches!(
                    &error,
                    EdgeError::FailedPrecondition(message)
                        if message == "Context timeout is too short."
                ),
                "{millis} ms left: {error:?}"
            );
        }
        let passed = now.checked_sub(Duration::from_secs(1));
        assert!(validate_task_poll_timeout(passed, now).is_err());
    }

    #[test]
    fn caller_deadline_of_two_seconds_or_more_is_admitted() {
        let now = Instant::now();
        for millis in [2_000, 2_001, 60_000, 600_000] {
            assert!(
                validate_task_poll_timeout(deadline_after(now, millis), now).is_ok(),
                "{millis} ms left"
            );
        }
    }

    #[test]
    fn a_poll_without_a_caller_deadline_is_refused() {
        let error =
            validate_task_poll_timeout(None, Instant::now()).expect_err("a poll needs a deadline");
        assert!(
            matches!(
                &error,
                EdgeError::BadRequest(message) if message == "Context timeout is not set."
            ),
            "{error:?}"
        );
    }

    #[test]
    fn no_caller_deadline_waits_the_full_long_poll_timeout() {
        let now = Instant::now();
        assert_eq!(
            task_poll_deadline(None, now, TASK_POLL_TIMEOUT),
            Some(now + Duration::from_secs(60))
        );
        // An explicit zero wait still polls once rather than answering empty unseen.
        assert_eq!(task_poll_deadline(None, now, Duration::ZERO), Some(now));
    }
}
