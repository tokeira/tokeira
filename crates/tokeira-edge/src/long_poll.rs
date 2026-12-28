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
//! A node that stops is the one other reason to refuse. The gate carries that signal for
//! every call that waits at the edge, polls or not ([`LongPollGate::stop`]).
//!
//! The "return empty just before the caller's deadline" budget is computed here
//! (`long_poll_budget`, `task_poll_deadline`) and applied at each poll call site, as is
//! the check that a task poll's caller set a deadline long enough to poll with
//! (`validate_task_poll_timeout`).
//!
//! Each task poll's wait cap is cut by a random amount, so polls that began together
//! do not all end, and reconnect, together (`jittered_task_poll_timeout`). The gate
//! draws the cut for each wait a poll makes (`LongPollGate::task_poll_timeout`): once
//! when it is admitted, and again each time a task it was handed is discarded
//! (`LongPollGate::task_poll_wait`). A test pins the draw
//! ([`LongPollGate::with_pinned_poll_jitter`]).

use std::{num::NonZeroU32, sync::Arc, time::Duration};

use tokeira_proto::enums::TaskQueueType;
use tokio::{
    sync::{OwnedSemaphorePermit, Semaphore},
    time::Instant,
};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use crate::errors::{EdgeError, EdgeResult};

/// Production uses the one-minute default for `matching.longPollExpirationInterval`
/// (`common/dynamicconfig/constants.go:1278-1282 @ v1.32.0`). Conformance builds
/// can replace this cap for the polled queue before each jitter draw
/// (`service/matching/matching_engine.go:3036-3050 @ v1.32.0`).
pub(crate) const TASK_POLL_TIMEOUT: Duration = Duration::from_secs(60);

/// Keep the queue identity across discarded tasks so a fresh wait sees a live
/// override even after the request has moved into the runtime. In production
/// the closure captures only the original cap.
pub(crate) fn task_poll_cap(
    default: Duration,
    namespace: &str,
    queue: &str,
    sticky: bool,
    normal_queue: Option<&str>,
    kind: TaskQueueType,
) -> impl Fn() -> Duration + use<> {
    #[cfg(not(feature = "conformance"))]
    {
        let _ = (namespace, queue, sticky, normal_queue, kind);
        move || default
    }
    #[cfg(feature = "conformance")]
    {
        // Matching config belongs to the queue family. A sticky partition's
        // family uses its normal name, even when an older SDK omits that name
        // (common/tqid/task_queue_id.go:179-185, service/matching/matching_engine.go:495,
        // service/matching/config.go:400-402,463-465 @ v1.32.0).
        let namespace = namespace.to_owned();
        let queue = if sticky {
            normal_queue.unwrap_or_default()
        } else {
            queue
        }
        .to_owned();
        move || {
            crate::conformance::overrides::reads()
                .task_poll_interval(&namespace, &queue, kind)
                .unwrap_or(default)
        }
    }
}

/// Standalone and workflow-backed activities share the same task queue and
/// must use the same cap whether the gRPC handler or the edge builds the deadline.
pub(crate) fn activity_poll_cap(
    req: &crate::translate::PollActivityTaskQueueRequest,
) -> impl Fn() -> Duration + use<> {
    task_poll_cap(
        req.timeout,
        &req.namespace,
        &req.task_queue,
        req.is_sticky,
        req.normal_task_queue.as_deref(),
        TaskQueueType::Activity,
    )
}

/// The part of a task poll's wait cap that the jitter may cut, as a divisor: one sixth,
/// v1.32.0's `forwardedPollJitterRatio`, which is ten seconds of the one-minute cap
/// (`service/matching/matching_engine.go:75-78 @ v1.32.0`).
const TASK_POLL_JITTER_DIVISOR: u32 = 6;

/// The wait cap the jitter never cuts below: v1.32.0's `forwardedPollMinInterval`, which
/// is `common.CriticalLongPollTimeout` (`service/matching/matching_engine.go:79-82`;
/// `common/constants.go:45 @ v1.32.0`).
pub(crate) const MIN_JITTERED_TASK_POLL_TIMEOUT: Duration = Duration::from_secs(10);

/// A task poll's wait cap after the jitter: `timeout` less `draw` times the most the
/// jitter may cut.
///
/// v1.32.0's matching service cuts every poll that no other partition forwarded by a
/// uniform draw from zero up to, and never reaching, one sixth of the cap, and lowers
/// that bound so the cap never falls below ten seconds; a cap already at or under ten
/// seconds is left alone (`pollTask`, `service/matching/matching_engine.go:3036-3049`;
/// `backoff.FullJitter`, `common/backoff/jitter.go:5-8 @ v1.32.0`). It then waits until
/// one second before the caller's deadline or for the cut cap, whichever is shorter,
/// which [`task_poll_deadline`] computes from the value returned here. With the
/// one-minute cap an idle poll therefore ends between 50 and 60 seconds after it
/// began. Tokeira forwards no poll between partitions, so every workflow, activity and
/// Nexus poll takes the cut.
///
/// `draw` is the fraction of the bound to cut, in `[0, 1)`. A value outside that range
/// is brought into it, and one that is not a number cuts nothing, so the result is
/// always within `[timeout - bound, timeout]`.
pub(crate) fn jittered_task_poll_timeout(timeout: Duration, draw: f64) -> Duration {
    let mut bound = timeout / TASK_POLL_JITTER_DIVISOR;
    if timeout.saturating_sub(bound) < MIN_JITTERED_TASK_POLL_TIMEOUT {
        bound = timeout.saturating_sub(MIN_JITTERED_TASK_POLL_TIMEOUT);
    }
    let draw = if draw.is_nan() {
        0.0
    } else {
        draw.clamp(0.0, 1.0)
    };
    timeout.saturating_sub(bound.mul_f64(draw))
}

/// Where a task poll's jitter draw comes from.
#[derive(Clone, Copy, Debug)]
enum PollJitter {
    /// A fresh uniform draw for every poll.
    Random,
    /// The same draw for every poll, so a test knows when a poll ends.
    Pinned(f64),
}

impl PollJitter {
    /// One draw in `[0, 1)`.
    fn draw(self) -> f64 {
        match self {
            // The top 53 bits of a random UUID, scaled as Go's `rand.Float64` scales its
            // 53 bits. Only 49 of them are random: the top 48, and the lowest, while
            // the four between are the UUID's fixed version. The fixed bits weigh
            // under 2^-48 of the draw. The edge already depends on `uuid` for its randomness;
            // the draw only spreads poll expiries, so it needs no stronger source.
            Self::Random => (Uuid::new_v4().as_u128() >> 75) as f64 / (1u64 << 53) as f64,
            Self::Pinned(draw) => draw,
        }
    }
}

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
/// [`LongPollGate`], before the poll records its worker, heartbeats or poller. The
/// refusal is an error rather than [`task_poll_deadline`]'s empty answer,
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

/// Admission for task polls: the operator's emergency poll cap, and nothing else. The
/// gate also holds the source of each poll's jitter draw, because the three poll
/// handlers already share it.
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
///
/// The gate also knows whether the node is stopping, which ends a call's wait before its
/// own time: see [`LongPollGate::stop`].
#[derive(Clone, Debug)]
pub struct LongPollGate {
    /// The places under the cap, or `None` when no cap is set.
    cap: Option<Arc<Semaphore>>,
    /// The source of each admitted poll's jitter draw.
    jitter: PollJitter,
    /// Cancelled when the node stops.
    stopping: CancellationToken,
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
            jitter: PollJitter::Random,
            stopping: CancellationToken::new(),
        }
    }

    /// The node is stopping: end the waits that the edge keeps itself, and refuse every
    /// call that would begin one. There is no way back.
    ///
    /// Each open wait answers what it answers at the end of its own time, so its caller
    /// asks again and finds the next node. The refusal is `UNAVAILABLE`: an empty answer
    /// would have a poller ask this node again at once, and again, for as long as its
    /// connection lasts. The task polls themselves end in the brokers, which can tell a
    /// poll that waits from one that was handed a task.
    ///
    /// A call with which another node gives this one a Nexus task ends with `UNAVAILABLE`
    /// too, also while a worker is busy with the task
    /// (`crate::grpc::nexus_dispatch`).
    pub fn stop(&self) {
        self.stopping.cancel();
    }

    /// Completes once the node is stopping. A call races only its own idle wait against
    /// this, never work that it has begun.
    pub(crate) async fn stopped(&self) {
        self.stopping.cancelled().await;
    }

    /// Refuse a call that asks to wait, once the node is stopping (see
    /// [`LongPollGate::stop`]).
    pub(crate) fn admit_wait(&self) -> EdgeResult<()> {
        if self.stopping.is_cancelled() {
            return Err(EdgeError::ServiceUnavailable(
                "this node is stopping".to_owned(),
            ));
        }
        Ok(())
    }

    /// This gate with every poll's jitter draw fixed at `draw`, a fraction in `[0, 1)`
    /// of the most the jitter may cut: `0.0` leaves the wait cap whole. For tests that
    /// assert when a poll ends; a serving engine keeps the random draw.
    #[must_use]
    pub fn with_pinned_poll_jitter(mut self, draw: f64) -> Self {
        self.jitter = PollJitter::Pinned(draw);
        self
    }

    /// The wait cap of one task poll: `timeout` after a fresh jitter draw
    /// ([`jittered_task_poll_timeout`]). Each call draws again, as v1.32.0's
    /// `pollTask` does each time it is called.
    pub(crate) fn task_poll_timeout(&self, timeout: Duration) -> Duration {
        jittered_task_poll_timeout(timeout, self.jitter.draw())
    }

    /// How long a task poll waits again, from now, after the task it was handed is
    /// discarded: the wait cap and its jitter computed afresh, ending
    /// [`TASK_POLL_TAIL_ROOM`] before the caller's deadline, and zero once no more than
    /// that remains. v1.32.0's matching loops back into `pollTask` for a discarded
    /// task, which computes the interval, draws the jitter and bounds the wait by the
    /// caller's deadline each time
    /// (`service/matching/matching_engine.go:3036-3050`;
    /// `contextutil.WithDeadlineBuffer`, `common/contextutil/deadline.go @ v1.32.0`).
    pub(crate) fn task_poll_wait(
        &self,
        caller_deadline: Option<Instant>,
        timeout: Duration,
    ) -> Duration {
        let now = Instant::now();
        task_poll_deadline(caller_deadline, now, self.task_poll_timeout(timeout))
            .map_or(Duration::ZERO, |deadline| {
                deadline.saturating_duration_since(now)
            })
    }

    /// Take a place for one task poll, without waiting.
    ///
    /// With a cap, it fails with [`EdgeError::TooManyLongPolls`] when every place is taken
    /// as the poll arrives. On a node that is stopping it fails with
    /// [`EdgeError::ServiceUnavailable`].
    pub fn try_acquire(&self) -> EdgeResult<LongPollPermit> {
        self.admit_wait()?;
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

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(256))]

        /// The jittered cap is never above the cap, never cut by more than a sixth of
        /// it, never brought below ten seconds, and a cap at or under ten seconds is
        /// left whole (`service/matching/matching_engine.go:75-82, 3036-3049 @ v1.32.0`).
        #[test]
        fn property_the_jittered_poll_cap_stays_within_its_bounds(
            timeout_millis in 0u64..=600_000,
            draw in prop_oneof![
                0.0f64..1.0,
                Just(0.0),
                Just(f64::NAN),
                Just(f64::INFINITY),
                Just(-1.0),
                Just(2.0),
            ],
        ) {
            let timeout = Duration::from_millis(timeout_millis);
            let jittered = jittered_task_poll_timeout(timeout, draw);
            prop_assert!(jittered <= timeout);
            prop_assert!(timeout - jittered <= timeout / 6);
            if timeout <= MIN_JITTERED_TASK_POLL_TIMEOUT {
                prop_assert_eq!(jittered, timeout);
            } else {
                prop_assert!(jittered >= MIN_JITTERED_TASK_POLL_TIMEOUT);
            }
        }

        /// A larger draw never gives a longer wait, and the wait a poll gets is the cap
        /// less the draw's share of the bound.
        #[test]
        fn property_the_jittered_poll_cap_falls_as_the_draw_rises(
            timeout_millis in 0u64..=600_000,
            (low, high) in (0.0f64..1.0, 0.0f64..1.0)
                .prop_map(|(a, b)| if a <= b { (a, b) } else { (b, a) }),
        ) {
            let timeout = Duration::from_millis(timeout_millis);
            prop_assert!(
                jittered_task_poll_timeout(timeout, high)
                    <= jittered_task_poll_timeout(timeout, low)
            );
        }

        /// Every random draw is a fraction in `[0, 1)`.
        #[test]
        fn property_a_random_draw_is_a_fraction(_case in 0u8..=255) {
            let draw = PollJitter::Random.draw();
            prop_assert!((0.0..1.0).contains(&draw), "{}", draw);
        }
    }

    #[test]
    fn the_minute_cap_loses_up_to_ten_seconds() {
        assert_eq!(
            jittered_task_poll_timeout(TASK_POLL_TIMEOUT, 0.0),
            Duration::from_secs(60)
        );
        assert_eq!(
            jittered_task_poll_timeout(TASK_POLL_TIMEOUT, 0.5),
            Duration::from_secs(55)
        );
        assert!(jittered_task_poll_timeout(TASK_POLL_TIMEOUT, 0.999_999) > Duration::from_secs(50));
    }

    #[test]
    fn a_short_cap_is_never_cut_below_ten_seconds() {
        // A sixth of eleven seconds would leave under ten, so only one second may go.
        assert_eq!(
            jittered_task_poll_timeout(Duration::from_secs(11), 0.5),
            Duration::from_millis(10_500)
        );
        for seconds in [0, 1, 10] {
            let timeout = Duration::from_secs(seconds);
            assert_eq!(jittered_task_poll_timeout(timeout, 0.9), timeout);
        }
    }

    #[test]
    #[cfg(feature = "conformance")]
    fn task_poll_cap_resolves_queue_constraints_on_each_wait() {
        crate::conformance::overrides::install_registry_reads();
        let registry = tokeira_conformance::overrides();
        let key = "matching.longPollExpirationInterval";
        let gate = LongPollGate::new(None).with_pinned_poll_jitter(0.5);
        let sticky = task_poll_cap(
            TASK_POLL_TIMEOUT,
            "ns",
            "sticky",
            true,
            Some("q"),
            TaskQueueType::Workflow,
        );
        let wait = || gate.task_poll_wait(None, sticky());
        assert_eq!(wait(), Duration::from_secs(55));
        let scoped = r#"[
            {"Constraints":{"Namespace":"ns"},"Value":9000000000},
            {"Constraints":{"TaskQueueName":"q"},"Value":8000000000},
            {"Constraints":{"Namespace":"ns","TaskQueueName":"q"},"Value":7000000000},
            {"Constraints":{"Namespace":"ns","TaskQueueName":"q","TaskQueueType":1},"Value":6000000000},
            {"Constraints":{"Namespace":"ns","TaskQueueName":"q","TaskQueueType":1},"Value":5000000000},
            {"Constraints":{"ShardID":4},"Value":4000000000}
        ]"#;
        registry
            .set(key, tokeira_conformance::OverrideValue::Json(scoped.into()))
            .unwrap();
        assert_eq!(wait(), Duration::from_secs(6));
        for (namespace, queue, seconds) in [
            ("ns", "q", 7),
            ("other", "q", 8),
            ("ns", "other", 9),
            ("other", "other", 60),
        ] {
            let cap = task_poll_cap(
                TASK_POLL_TIMEOUT,
                namespace,
                queue,
                false,
                None,
                TaskQueueType::Activity,
            );
            assert_eq!(cap(), Duration::from_secs(seconds));
        }
        registry.reset();
        assert_eq!(wait(), Duration::from_secs(55));
    }

    #[test]
    fn a_pinned_gate_gives_every_poll_the_same_cap() {
        let gate = LongPollGate::new(None).with_pinned_poll_jitter(0.25);
        for _ in 0..4 {
            assert_eq!(
                gate.task_poll_timeout(TASK_POLL_TIMEOUT),
                Duration::from_millis(57_500)
            );
        }
        // Clones share the draw's source as they share the places.
        assert_eq!(
            gate.clone().task_poll_timeout(TASK_POLL_TIMEOUT),
            Duration::from_millis(57_500)
        );
    }

    #[test]
    fn an_unpinned_gate_draws_within_the_ten_seconds() {
        let gate = LongPollGate::new(None);
        for _ in 0..64 {
            let cap = gate.task_poll_timeout(TASK_POLL_TIMEOUT);
            assert!(
                cap > Duration::from_secs(50) && cap <= Duration::from_secs(60),
                "{cap:?}"
            );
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

    // After a discarded task the wait is computed afresh from the moment of the
    // discard: the jittered cap, ending a second before the caller's deadline, and
    // nothing once only the tail room is left
    // (service/matching/matching_engine.go:3036-3050 @ v1.32.0).
    #[tokio::test(start_paused = true)]
    async fn a_poll_waits_afresh_after_a_discarded_task() {
        let gate = LongPollGate::new(None).with_pinned_poll_jitter(0.5);
        let caller = Instant::now() + Duration::from_secs(70);
        assert_eq!(
            gate.task_poll_wait(Some(caller), TASK_POLL_TIMEOUT),
            Duration::from_secs(55)
        );
        assert_eq!(
            gate.task_poll_wait(None, TASK_POLL_TIMEOUT),
            Duration::from_secs(55)
        );
        tokio::time::advance(Duration::from_secs(40)).await;
        assert_eq!(
            gate.task_poll_wait(Some(caller), TASK_POLL_TIMEOUT),
            Duration::from_secs(29)
        );
        tokio::time::advance(Duration::from_secs(29)).await;
        assert_eq!(
            gate.task_poll_wait(Some(caller), TASK_POLL_TIMEOUT),
            Duration::ZERO
        );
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
