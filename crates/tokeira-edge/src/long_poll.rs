//! Task-poll admission and the poll deadline budget.
//!
//! A parked task poll (workflow, activity or Nexus) holds a stream and a waiter at the
//! edge. It pins no durable runtime state and holds no DSQL session, so the number of
//! open polls says little about load, and refusing one leaves tasks the engine has
//! ready unclaimed. The engine sheds load by refusing new-run starts instead
//! (`.kiro/specs/load-driven-admission/`). [`LongPollGate`] therefore admits every
//! task poll unless the operator sets the emergency poll cap, and never makes a poll
//! wait for admission.
//!
//! The "return empty just before the caller's deadline" budget is computed here
//! (`long_poll_budget`, `task_poll_deadline`) and applied at each poll call site, as is
//! the check that a task poll's caller set a deadline long enough to poll with
//! (`validate_task_poll_timeout`).

use std::{num::NonZeroU32, sync::Arc, time::Duration};

use tokio::{
    sync::{OwnedSemaphorePermit, Semaphore},
    time::Instant,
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
/// such as namespace validation, authorization and the concurrent-poll limit have run.
/// Callers therefore make it straight after the poll takes its place under
/// [`LongPollGate`], before the poll records its worker, heartbeats or poller. The refusal is an error rather than [`task_poll_deadline`]'s empty answer,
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

/// Admission for task polls: the operator's emergency poll cap, and nothing else.
///
/// Without a cap the gate admits every poll and counts nothing. With a cap
/// (`emergency.cap_poll_admission`) it holds one place per open poll, counting workflow,
/// activity and Nexus polls in every namespace together, and refuses a poll that arrives
/// while every place is taken. One gate is shared by the three poll handlers; clones share
/// the same places.
///
/// v1.32.0 refuses a poll over its concurrent-poll limit at once, never queueing it
/// (`ConcurrentRequestLimitInterceptor.Allow`,
/// `common/rpc/interceptor/concurrent_request_limit.go @ v1.32.0`, the same at v1.31.0);
/// [`LongPollGate::try_acquire`] does the same. Unlike v1.32.0, which counts per
/// namespace and per method, the cap counts every task poll together, because it bounds
/// what the whole process holds open.
///
/// Each poll handler takes its place straight after namespace validation and
/// authorization, before any check of the poll's own. That is where both releases count
/// a poll: the limiter interceptor runs after the namespace-validation, authorization and
/// namespace-state interceptors and before the handler
/// (`service/frontend/fx.go:265-277 @ v1.31.0`, `:294-306 @ v1.32.0`). A poll over the cap
/// is therefore refused whatever its deadline or task queue, and before it records a
/// heartbeat, a polled deployment or a poller, or claims a task.
#[derive(Clone, Debug)]
pub struct LongPollGate {
    /// The places under the cap, or `None` when no cap is set.
    cap: Option<Arc<Semaphore>>,
}

/// A task poll's place under the cap, released when dropped.
///
/// The poll handler keeps the permit in its own future, so whichever way the poll ends
/// (a task, an empty response, an error, or the caller's disconnect dropping the
/// future) the place is released. Without a cap the permit holds nothing.
#[derive(Debug)]
pub struct LongPollPermit {
    _place: Option<OwnedSemaphorePermit>,
}

impl LongPollGate {
    /// A gate with the emergency poll cap `cap`, or one that admits every poll when `cap`
    /// is `None`. A cap of zero is unrepresentable: configuration refuses
    /// `emergency.cap_poll_admission = 0` before the gate is built.
    pub fn new(cap: Option<NonZeroU32>) -> Self {
        Self {
            cap: cap.map(|cap| {
                // A `u32` cap fits `Semaphore::MAX_PERMITS` on 64-bit targets; clamp rather
                // than panic where it would not.
                let places = usize::try_from(cap.get()).map_or(Semaphore::MAX_PERMITS, |places| {
                    places.min(Semaphore::MAX_PERMITS)
                });
                Arc::new(Semaphore::new(places))
            }),
        }
    }

    /// Take a place for one task poll, without waiting.
    ///
    /// Without a cap this always succeeds. With one, it fails with
    /// [`EdgeError::TooManyLongPolls`] when every place is taken as the poll arrives.
    pub fn try_acquire(&self) -> EdgeResult<LongPollPermit> {
        let place = match &self.cap {
            None => None,
            // The gate never closes its semaphore, so `TryAcquireError::Closed` cannot
            // occur; every failure here is `NoPermits`.
            Some(places) => Some(
                places
                    .clone()
                    .try_acquire_owned()
                    .map_err(|_| EdgeError::TooManyLongPolls)?,
            ),
        };
        Ok(LongPollPermit { _place: place })
    }

    /// The places not taken under the cap, or `None` without a cap.
    #[cfg(test)]
    fn free_places(&self) -> Option<usize> {
        self.cap.as_ref().map(|places| places.available_permits())
    }
}

#[cfg(test)]
mod tests {
    use std::{
        future::Future,
        pin::Pin,
        task::{Context, Poll, Waker},
    };

    use proptest::prelude::*;
    use tokio::sync::oneshot;

    use super::*;

    #[derive(Clone, Copy, Debug, PartialEq, Eq)]
    enum PollKind {
        Workflow,
        Activity,
        Nexus,
    }

    #[derive(Clone, Copy, Debug, PartialEq, Eq)]
    enum PollEnd {
        Task,
        Empty,
        Error,
        Dropped,
    }

    #[derive(Clone, Debug)]
    enum Step {
        Arrive {
            kind: PollKind,
            namespace: u8,
        },
        End {
            which: prop::sample::Index,
            how: PollEnd,
        },
    }

    type PollFuture = Pin<Box<dyn Future<Output = EdgeResult<Option<PollKind>>>>>;

    /// An open poll: its future, the way to end it, and what it was.
    struct OpenPoll {
        future: PollFuture,
        end: oneshot::Sender<PollEnd>,
        kind: PollKind,
    }

    /// A task poll shaped like the three handlers: take a place, keep the permit in the
    /// future, wait for the poll's end.
    fn task_poll(
        gate: LongPollGate,
        kind: PollKind,
        _namespace: u8,
        end: oneshot::Receiver<PollEnd>,
    ) -> PollFuture {
        Box::pin(async move {
            let _permit = gate.try_acquire()?;
            match end.await {
                Ok(PollEnd::Task) => Ok(Some(kind)),
                Ok(PollEnd::Empty) => Ok(None),
                Ok(PollEnd::Error | PollEnd::Dropped) | Err(_) => {
                    Err(EdgeError::Internal("poll failed".to_owned()))
                }
            }
        })
    }

    fn poll_once(future: &mut PollFuture) -> Poll<EdgeResult<Option<PollKind>>> {
        future
            .as_mut()
            .poll(&mut Context::from_waker(Waker::noop()))
    }

    fn arb_step() -> impl Strategy<Value = Step> {
        let kind = prop_oneof![
            Just(PollKind::Workflow),
            Just(PollKind::Activity),
            Just(PollKind::Nexus),
        ];
        let how = prop_oneof![
            Just(PollEnd::Task),
            Just(PollEnd::Empty),
            Just(PollEnd::Error),
            Just(PollEnd::Dropped),
        ];
        prop_oneof![
            3 => (kind, 0u8..3).prop_map(|(kind, namespace)| Step::Arrive { kind, namespace }),
            2 => (any::<prop::sample::Index>(), how)
                .prop_map(|(which, how)| Step::End { which, how }),
        ]
    }

    // Feature: load-driven-admission, Property 11: The poll gate counts open polls exactly
    proptest! {
        #![proptest_config(ProptestConfig::with_cases(256))]

        /// A poll is refused exactly when `cap` polls are open as it arrives, the refusal
        /// comes on the poll's first step, and after every end the places taken equal the
        /// polls not yet ended. Without a cap nothing is refused.
        #[test]
        fn property_the_poll_gate_counts_open_polls_exactly(
            cap in prop::option::of(1u32..=6),
            steps in prop::collection::vec(arb_step(), 0..64),
        ) {
            let cap = cap.and_then(NonZeroU32::new);
            let gate = LongPollGate::new(cap);
            let mut open: Vec<OpenPoll> = Vec::new();
            for step in steps {
                match step {
                    Step::Arrive { kind, namespace } => {
                        let (end, ended) = oneshot::channel();
                        let mut future = task_poll(gate.clone(), kind, namespace, ended);
                        let full = cap.is_some_and(|cap| open.len() == cap.get() as usize);
                        match poll_once(&mut future) {
                            Poll::Ready(Err(EdgeError::TooManyLongPolls)) => {
                                prop_assert!(full, "refused with {} of {cap:?} open", open.len());
                            }
                            Poll::Pending => {
                                prop_assert!(!full, "admitted with {} of {cap:?} open", open.len());
                                open.push(OpenPoll { future, end, kind });
                            }
                            Poll::Ready(other) => {
                                prop_assert!(false, "a poll's first step ended it: {other:?}");
                            }
                        }
                    }
                    Step::End { which, how } => {
                        if open.is_empty() {
                            continue;
                        }
                        let OpenPoll { mut future, end, kind } = open.remove(which.index(open.len()));
                        if how == PollEnd::Dropped {
                            drop(future);
                        } else {
                            prop_assert!(end.send(how).is_ok());
                            let outcome = poll_once(&mut future);
                            match (how, outcome) {
                                (PollEnd::Task, Poll::Ready(Ok(Some(task)))) => {
                                    prop_assert_eq!(task, kind);
                                }
                                (PollEnd::Empty, Poll::Ready(Ok(None)))
                                | (PollEnd::Error, Poll::Ready(Err(EdgeError::Internal(_)))) => {}
                                (how, outcome) => {
                                    prop_assert!(false, "{how:?} ended as {outcome:?}");
                                }
                            }
                            drop(future);
                        }
                    }
                }
                if let Some(cap) = cap {
                    let free = gate.free_places().expect("a capped gate has places");
                    prop_assert_eq!(cap.get() as usize - free, open.len());
                } else {
                    prop_assert_eq!(gate.free_places(), None);
                }
            }
        }
    }

    #[test]
    fn a_dropped_permit_frees_its_place() {
        let gate = LongPollGate::new(NonZeroU32::new(1));
        let permit = gate.try_acquire().expect("the first poll is admitted");
        assert!(matches!(
            gate.try_acquire(),
            Err(EdgeError::TooManyLongPolls)
        ));
        drop(permit);
        assert!(gate.try_acquire().is_ok());
    }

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
