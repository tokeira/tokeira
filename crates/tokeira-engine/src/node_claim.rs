//! The single-node claim of a listener-backed distributed node without a
//! placement controller (`.kiro/specs/single-node-claim`).
//!
//! Such a node assigns itself every execution home and writes unfenced, which
//! is safe only while it is its cluster's one node. So before it builds
//! anything it takes the `tokeirad-owner` row of `tokeira_control_lease`, as
//! the embedded engine takes `embedded-owner`: a claim held on the database's
//! clock for [`OWNER_LEASE_DURATION`] and renewed every [`OWNER_RENEW_INTERVAL`].
//! While another owner's hold is live, the node tries again for
//! [`ACQUIRE_WINDOW`] and then refuses to start. Once it holds the claim, its
//! DSQL connection director admits work only while the claim is confirmed.
//!
//! The decisions are pure functions over a monotonic clock and the control-lease
//! repository's outcomes, [`after_attempt`] and [`Hold`], so their properties
//! run offline. [`acquire`] and the task [`AcquiredClaim::start`] spawns apply
//! them to the repository and the director's admission gate. The embedded
//! engine renews its `embedded-owner` claim through the same hold and task,
//! from [`AcquiredClaim::for_guard`] (`.kiro/specs/managed-embedded-dsql`).
//!
//! Beside the gate the task keeps [`ConfirmedClaim`]: until when no other
//! process can have taken the store. Answers from memory go by it.

use std::{
    collections::BTreeSet,
    fmt,
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, Ordering},
    },
    time::{Duration as StdDuration, Instant},
};

use anyhow::{Context, Result, anyhow};
use rustix::time::{ClockId, clock_gettime};
use time::OffsetDateTime;
use tokeira_storage::dsql::{
    ClaimsLook, ConnectionControlLeaseRepository, ControlLeaseAcquireOutcome,
    ControlLeaseAcquireRequest, ControlLeaseClusterIdentity, ControlLeaseError, ControlLeaseGuard,
    DsqlConnectionDirector, EMBEDDED_OWNER, OWNER_ADMISSION_MARGIN, OWNER_LEASE_DURATION,
    OWNER_RENEW_INTERVAL, OwnershipAdmissionGate, OwnershipClaim, TOKEIRAD_IDENTITY,
    TOKEIRAD_OWNER,
};
use tokeira_types::IncarnationId;
use tokio::{sync::watch, task::JoinHandle};
use tokio_util::sync::CancellationToken;
use tracing::{debug, error, info, warn};

use crate::{
    alone::{AloneStart, Part, Stage, error_text},
    successor,
};

/// An owner is this prefix and the process's incarnation.
pub(crate) const OWNER_PREFIX: &str = "tokeirad-";
/// How long a node waits before it tries a held claim again.
pub(crate) const ACQUIRE_RETRY_INTERVAL: StdDuration = StdDuration::from_secs(5);
/// How long a node tries a held claim before it refuses to start: one hold
/// and one renewal interval.
pub(crate) const ACQUIRE_WINDOW: StdDuration = StdDuration::from_secs(80);
/// How long a stopping node waits for admitted work before it releases the
/// claim.
pub(crate) const RELEASE_DRAIN_TIMEOUT: StdDuration = StdDuration::from_secs(30);
/// How soon a failed renewal is tried again. The admission deadline still
/// decides when the claim counts as lost.
pub(crate) const RENEW_RETRY_INTERVAL: StdDuration = StdDuration::from_secs(2);
/// How soon a failed release is tried again. It is short because the next node
/// waits for the claim, and a claim left to expire costs it six minutes.
pub(crate) const RELEASE_RETRY_INTERVAL: StdDuration = StdDuration::from_millis(250);
/// The longest one acquisition attempt may take, write-conflict retries
/// included.
const ATTEMPT_DEADLINE: StdDuration = StdDuration::from_secs(30);
/// The longest one renewal or one attempt to release may take, and the further
/// attempt to acquire that a stop can need ([`clear_up_at_stop`]). A renewal
/// never runs past the admission deadline either, so a hung connection can't
/// keep the gate open after it.
const REQUEST_TIMEOUT: StdDuration = StdDuration::from_secs(10);

/// The identity every node without a controller stores in the claim.
pub(crate) fn cluster_identity() -> ControlLeaseClusterIdentity {
    ControlLeaseClusterIdentity {
        cluster_id: TOKEIRAD_IDENTITY.to_owned(),
        cluster_arn: TOKEIRAD_IDENTITY.to_owned(),
    }
}

/// A new owner, for one process.
pub(crate) fn new_owner_id() -> String {
    format!("{OWNER_PREFIX}{}", IncarnationId::new())
}

/// One attempt to acquire the claim, as the repository answered it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum Attempt {
    /// Another owner's hold is live until `expires_at`, on the database's clock.
    Busy {
        owner_id: String,
        expires_at: OffsetDateTime,
    },
    /// The claim is this node's. After an expired hold, it waits until
    /// `quiescence_deadline`.
    Acquired {
        quiescence_deadline: Option<Instant>,
    },
}

/// What a node does after an attempt.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum AcquireStep {
    /// Try again at this time.
    RetryAt(Instant),
    /// Refuse to start: the claim was held at every attempt for
    /// [`ACQUIRE_WINDOW`].
    Refuse {
        owner_id: String,
        expires_at: OffsetDateTime,
    },
    /// Go on at once: the claim had no owner, or its owner released it.
    Serve,
    /// Renew, and go on once the quiescence after an expired hold has passed.
    QuiesceUntil(Instant),
}

/// Decide what follows an attempt made at `attempted_at`, the node's first
/// having been made at `first_attempt` (2.1, 2.2, 2.4).
pub(crate) fn after_attempt(
    first_attempt: Instant,
    attempted_at: Instant,
    attempt: Attempt,
) -> AcquireStep {
    match attempt {
        Attempt::Busy {
            owner_id,
            expires_at,
        } => {
            let next = attempted_at + ACQUIRE_RETRY_INTERVAL;
            if next.saturating_duration_since(first_attempt) <= ACQUIRE_WINDOW {
                AcquireStep::RetryAt(next)
            } else {
                AcquireStep::Refuse {
                    owner_id,
                    expires_at,
                }
            }
        }
        Attempt::Acquired {
            quiescence_deadline: None,
        } => AcquireStep::Serve,
        Attempt::Acquired {
            quiescence_deadline: Some(deadline),
        } => AcquireStep::QuiesceUntil(deadline),
    }
}

/// The error a node refuses to start with while another node holds the claim
/// (2.2).
pub(crate) fn refusal(owner_id: &str, expires_at: OffsetDateTime) -> anyhow::Error {
    anyhow!(
        "tokeirad refuses to start: another process holds this DSQL cluster's single-node \
         claim (owner {owner_id}, held until {expires_at}). A DSQL cluster serves one embedded engine or one tokeirad \
         without a placement controller: stop that node first or shut down the embedded engine. \
         With runtime.successor = true this process would wait for that"
    )
}

/// Where a node's hold on the claim stands.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Phase {
    /// Acquired after an expired hold: renewing, with the gate closed until
    /// the quiescence has passed.
    Quiescing,
    /// Renewing, with the gate open.
    Serving,
    /// Stopping: renewing, with the gate closed while admitted work drains.
    Draining,
    /// The claim is lost: the gate admits nothing again, and the node drains
    /// and exits.
    Lost(Loss),
    /// The claim is released.
    Released,
    /// Renewals stopped, and the claim is left to expire.
    Abandoned,
}

/// How a node came to be without its claim other than by a release. It is also
/// the error with which the node ends (2.6), and by which a successor knows that
/// it only has to take the claim again. An embedded engine's host logs it too, so
/// its texts name no server.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Loss {
    /// Lost: a renewal or the release found another owner.
    Fenced,
    /// Lost: no renewal was confirmed before the admission deadline.
    Unconfirmed,
    /// Not lost, but left to expire. A node that served couldn't drain or
    /// confirm the release before its deadline.
    Unreleased,
}

impl fmt::Display for Loss {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Unreleased => f.write_str(
                "this process couldn't give up its hold on the store in time: some of its work \
                 didn't end, or the store didn't confirm the release; the next process waits \
                 until the claim has expired, and five minutes more",
            ),
            Self::Fenced => f.write_str(
                "this process lost its hold on the store: the DSQL cluster's claim has another \
                 owner, so nothing more is admitted here",
            ),
            Self::Unconfirmed => write!(
                f,
                "this process lost its hold on the store: no renewal of the DSQL cluster's \
                 claim was confirmed within {} s, so nothing more is admitted here",
                (OWNER_LEASE_DURATION - OWNER_ADMISSION_MARGIN).whole_seconds()
            ),
        }
    }
}

impl std::error::Error for Loss {}

/// What the node does to its admission gate.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum GateEffect {
    /// Leave it as it is.
    None,
    /// Open it: the quiescence has passed.
    Open,
    /// Close it: no new work, while admitted work drains.
    Close,
    /// Fence it for good.
    Fence,
}

/// What a stopping node does with its claim.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum StopStep {
    /// Close the gate and let admitted work drain, renewing meanwhile, then
    /// release.
    Drain,
    /// Stop renewing and leave the claim to expire: the quiescence is still
    /// running.
    Abandon,
    /// Nothing to release: the claim is already lost, released or abandoned.
    Nothing,
}

/// What follows the drain.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ReleaseStep {
    /// Release the claim.
    Release,
    /// Stop renewing and leave the claim to expire: admitted work is still out.
    Abandon,
    /// Nothing to release.
    Nothing,
}

/// The attempts to release a claim whose gate is closed and empty.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Releasing {
    /// When to make the next attempt.
    next_attempt: Instant,
    /// The stop allows one full admission window from the first try.
    /// Renewals must never extend the stop itself.
    give_up_at: Instant,
    /// An attempt failed without saying whether it committed, so the claim may
    /// be released already.
    unanswered: bool,
}

/// A node's hold on the claim: when it stops admitting work unless a renewal
/// is confirmed, when an expired takeover's quiescence ends, its phase, and its
/// release once that has begun.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Hold {
    admission_deadline: Instant,
    quiescence_deadline: Option<Instant>,
    phase: Phase,
    releasing: Option<Releasing>,
}

impl Hold {
    /// The hold an acquisition confirmed, with its admission deadline and,
    /// after an expired hold, its quiescence deadline.
    pub(crate) fn acquired(
        admission_deadline: Instant,
        quiescence_deadline: Option<Instant>,
    ) -> Self {
        Self {
            admission_deadline,
            quiescence_deadline,
            phase: if quiescence_deadline.is_some() {
                Phase::Quiescing
            } else {
                Phase::Serving
            },
            releasing: None,
        }
    }

    pub(crate) const fn phase(&self) -> Phase {
        self.phase
    }

    pub(crate) const fn admission_deadline(&self) -> Instant {
        self.admission_deadline
    }

    /// The quiescence deadline while the node waits it out.
    pub(crate) fn pending_quiescence(&self) -> Option<Instant> {
        match self.phase {
            Phase::Quiescing => self.quiescence_deadline,
            _ => None,
        }
    }

    /// When the node next tries to release the claim, once its drain has ended
    /// and until an attempt settles it.
    pub(crate) fn next_release(&self) -> Option<Instant> {
        self.unsettled_release()
            .map(|releasing| releasing.next_attempt)
    }

    /// When the node stops trying to release the claim.
    pub(crate) fn release_deadline(&self) -> Option<Instant> {
        self.unsettled_release().map(|releasing| {
            // The gate is closed and empty. The margin reserved for
            // stopping admissions can now be spent on a fenced release.
            let expiry = self.admission_deadline + OWNER_ADMISSION_MARGIN.unsigned_abs();
            releasing.give_up_at.min(expiry)
        })
    }

    fn unsettled_release(&self) -> Option<Releasing> {
        self.releasing.filter(|_| self.phase == Phase::Draining)
    }

    /// Whether the node renews the claim.
    pub(crate) const fn renewing(&self) -> bool {
        matches!(
            self.phase,
            Phase::Quiescing | Phase::Serving | Phase::Draining
        )
    }

    /// Whether the gate admits work.
    #[cfg(test)]
    pub(crate) const fn gate_open(&self) -> bool {
        matches!(self.phase, Phase::Serving)
    }

    /// Time has reached `now`. The gate closes for good when the admission
    /// deadline has passed without a confirmed renewal (2.6), and opens once
    /// an expired takeover's quiescence has passed (2.4). A release that no
    /// attempt has settled by its deadline is given up, which leaves the claim to
    /// expire. That is no loss: nothing ran under the claim any more.
    pub(crate) fn tick(&mut self, now: Instant) -> GateEffect {
        if !self.renewing() {
            return GateEffect::None;
        }
        if self
            .release_deadline()
            .is_some_and(|give_up_at| now >= give_up_at)
        {
            self.phase = Phase::Abandoned;
            return GateEffect::None;
        }
        if self.releasing.is_none() && now >= self.admission_deadline {
            self.phase = Phase::Lost(Loss::Unconfirmed);
            return GateEffect::Close;
        }
        if self.phase == Phase::Quiescing
            && self
                .quiescence_deadline
                .is_some_and(|deadline| now >= deadline)
        {
            self.phase = Phase::Serving;
            return GateEffect::Open;
        }
        GateEffect::None
    }

    /// A renewal confirmed at `confirmed_at` holds the claim until the new
    /// `admission_deadline` (2.5). A confirmation that arrives after the
    /// deadline has passed is too late: the gate has already closed.
    pub(crate) fn renewed(
        &mut self,
        confirmed_at: Instant,
        admission_deadline: Instant,
    ) -> GateEffect {
        let effect = self.tick(confirmed_at);
        if self.renewing() {
            self.admission_deadline = admission_deadline;
        }
        effect
    }

    /// A renewal found no row that this node still holds (2.6).
    ///
    /// The store answers the same for a claim that has expired but is still this
    /// node's. So while a release is due, a renewal can't tell whether one went
    /// through. Only the next release can, because it leaves the expiry out.
    pub(crate) fn renewal_fenced(&mut self) -> GateEffect {
        if self.unsettled_release().is_some() {
            return GateEffect::None;
        }
        self.fenced()
    }

    /// The row isn't this node's (2.6).
    ///
    /// After an attempt to release whose answer was lost, that is what a release
    /// looks like: the attempt committed, and the row has no holder or already
    /// the next one. The gate is closed and empty by then, so nothing of this
    /// node can meet the next holder's work. Without such an attempt it is a
    /// loss.
    pub(crate) fn fenced(&mut self) -> GateEffect {
        if self
            .unsettled_release()
            .is_some_and(|releasing| releasing.unanswered)
        {
            self.phase = Phase::Released;
            return GateEffect::None;
        }
        match self.phase {
            Phase::Quiescing | Phase::Serving | Phase::Draining => {
                self.phase = Phase::Lost(Loss::Fenced);
                GateEffect::Fence
            }
            Phase::Lost(_) | Phase::Released | Phase::Abandoned => GateEffect::None,
        }
    }

    /// The node stops at `now`, cleanly or after a failed start (2.7, 2.8).
    pub(crate) fn stop(&mut self, now: Instant) -> StopStep {
        if !matches!(self.phase, Phase::Quiescing | Phase::Serving) {
            return StopStep::Nothing;
        }
        if now >= self.admission_deadline {
            self.phase = Phase::Lost(Loss::Unconfirmed);
            return StopStep::Nothing;
        }
        if self.phase == Phase::Quiescing
            && self
                .quiescence_deadline
                .is_some_and(|deadline| now < deadline)
        {
            self.phase = Phase::Abandoned;
            return StopStep::Abandon;
        }
        self.phase = Phase::Draining;
        StopStep::Drain
    }

    /// The drain ended at `now`, with every admitted checkout returned or not
    /// (2.7).
    pub(crate) fn drained(&mut self, now: Instant, all_returned: bool) -> ReleaseStep {
        if self.phase != Phase::Draining {
            return ReleaseStep::Nothing;
        }
        if now >= self.admission_deadline {
            self.phase = Phase::Lost(Loss::Unconfirmed);
            return ReleaseStep::Nothing;
        }
        if all_returned {
            self.releasing.get_or_insert(Releasing {
                next_attempt: now,
                give_up_at: now + (OWNER_LEASE_DURATION - OWNER_ADMISSION_MARGIN).unsigned_abs(),
                unanswered: false,
            });
            ReleaseStep::Release
        } else {
            self.phase = Phase::Abandoned;
            ReleaseStep::Abandon
        }
    }

    /// The release committed.
    pub(crate) fn released(&mut self) {
        if self.phase == Phase::Draining {
            self.phase = Phase::Released;
        }
    }

    /// An attempt to release lost to another transaction at `now`. It committed
    /// nothing, so the next one follows at once.
    pub(crate) fn release_conflicted(&mut self, now: Instant) {
        if let Some(releasing) = self.releasing.as_mut() {
            releasing.next_attempt = now;
        }
    }

    /// An attempt to release failed at `now` in another way, perhaps after it had
    /// committed. The next one follows after [`RELEASE_RETRY_INTERVAL`], and
    /// [`Self::fenced`] reads its answer.
    pub(crate) fn release_unanswered(&mut self, now: Instant) {
        if let Some(releasing) = self.releasing.as_mut() {
            releasing.next_attempt = now + RELEASE_RETRY_INTERVAL;
            releasing.unanswered = true;
        }
    }
}

/// A moment on the clock that also counts the time the machine sleeps, as the time since
/// that clock's start.
///
/// [`Instant`] stands still during a sleep. A server that slept past the end of its claim
/// would wake up believing that the claim still holds.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) struct BootInstant(StdDuration);

impl BootInstant {
    pub(crate) fn now() -> Self {
        // `CLOCK_MONOTONIC` leaves the sleep out on Linux only. On macOS it counts it.
        #[cfg(any(target_os = "linux", target_os = "android"))]
        const CLOCK: ClockId = ClockId::Boottime;
        #[cfg(not(any(target_os = "linux", target_os = "android")))]
        const CLOCK: ClockId = ClockId::Monotonic;
        let since_start = StdDuration::try_from(clock_gettime(CLOCK));
        Self(since_start.expect("a clock that starts at zero is never negative"))
    }
}

/// Until when nobody else can hold the store.
///
/// What this process has in memory is the store's state only while no other process can
/// have taken the store. An answer that rests on memory alone is therefore formed first
/// and checked with [`holds`](Self::holds) right before it leaves.
///
/// The admission gate can't say this. Its deadline counts from a renewal's answer, on a
/// clock that stands still while the machine sleeps.
#[derive(Debug, Default)]
pub(crate) struct ConfirmedClaim {
    /// In nanoseconds since the start of [`BootInstant`]'s clock. Zero while no claim is
    /// confirmed, and [`GIVEN_UP`](Self::GIVEN_UP) for good once this process gave it up.
    /// One value says all of it, so no check can put together two that never were true at
    /// the same time. Nothing else is published with it, so its accesses are relaxed.
    until: AtomicU64,
}

impl ConfirmedClaim {
    /// A nanosecond after the clock's start, which is always past.
    const GIVEN_UP: u64 = 1;

    /// The claim of an acquisition that succeeded and was sent after `sent_at`. It counts
    /// like a renewal. Otherwise memory would answer nothing until the first of those.
    fn acquired(sent_at: BootInstant) -> Arc<Self> {
        let claim = Arc::<Self>::default();
        claim.confirmed(sent_at, OWNER_LEASE_DURATION.unsigned_abs());
        claim
    }

    /// Called when a request that sets the claim's expiry succeeds, with the moment before
    /// it was sent.
    ///
    /// The database counts `lease` from when it carried the request out, which is after
    /// `sent_at`. So nobody else can take the store before `sent_at + lease`. A tenth is
    /// left out, for clocks that run at different speeds.
    fn confirmed(&self, sent_at: BootInstant, lease: StdDuration) {
        self.change(nanos(sent_at.0 + (lease - lease / 10)));
    }

    /// The claim is about to be given up, or is lost.
    fn ended(&self) {
        self.change(0);
    }

    /// This process has given the claim up without a release. Unlike after
    /// [`ended`](Self::ended), no renewal confirms the claim again.
    fn given_up(&self) {
        self.until.store(Self::GIVEN_UP, Ordering::Relaxed);
    }

    /// Set `until`, unless the claim was given up. The claim's task can still be in the
    /// middle of a renewal then.
    fn change(&self, until: u64) {
        let _ = self
            .until
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |now| {
                (now != Self::GIVEN_UP).then_some(until)
            });
    }

    /// Whether the store is still this process's alone.
    pub(crate) fn holds(&self) -> bool {
        self.holds_at(BootInstant::now())
    }

    fn holds_at(&self, now: BootInstant) -> bool {
        nanos(now.0) < self.until.load(Ordering::Relaxed)
    }
}

fn nanos(since_start: StdDuration) -> u64 {
    u64::try_from(since_start.as_nanos()).expect("no machine runs for five hundred years")
}

/// A claim this node acquired, before its renewals start.
pub(crate) struct AcquiredClaim {
    repository: ConnectionControlLeaseRepository,
    guard: ControlLeaseGuard,
    gate: OwnershipAdmissionGate,
    hold: Hold,
    confirmed: Arc<ConfirmedClaim>,
}

impl std::fmt::Debug for AcquiredClaim {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("AcquiredClaim")
            .field("guard", &self.guard)
            .field("hold", &self.hold)
            .finish_non_exhaustive()
    }
}

/// The repository for one whole wait for the claim. It remembers an attempt that
/// got no answer, and takes what that one may have left again at once. A server
/// that comes back after a handover may take only what nobody else has had.
fn repository_of_a_wait(start: &AloneStart) -> ConnectionControlLeaseRepository {
    if start.embedded_successor.is_some() {
        ConnectionControlLeaseRepository::new()
    } else {
        ConnectionControlLeaseRepository::for_listener(
            start.handover.clone(),
            start.returning.is_some(),
        )
    }
}

/// Acquire the claim through one control connection at a time from
/// `director` (2.1, 2.2). A busy claim is tried again every
/// [`ACQUIRE_RETRY_INTERVAL`] for [`ACQUIRE_WINDOW`], then refused. A `successor`
/// waits for it instead, without a limit ([`successor::until_free`]). The schema
/// check has already found V067 applied, so this runs no bootstrap DDL.
///
/// `None` means that the process was told to stop first. What an attempt took all
/// the same is then given back, as far as that can be done
/// ([`clear_up_at_stop`]).
///
/// `start` is told whom the node waits for, and until when it has to wait out
/// the last transactions of a holder that is gone.
pub(crate) async fn acquire(
    director: &Arc<DsqlConnectionDirector>,
    successor: bool,
    start: &AloneStart,
) -> Result<Option<AcquiredClaim>> {
    start.enter(Part::Claim);
    let repository = &repository_of_a_wait(start);
    // Both operations must check the same identity. In particular a look
    // must reject a restored cluster before we ask its holder to stop.
    let (name, identity) = match start.embedded_successor.as_deref() {
        Some(cluster) => (EMBEDDED_OWNER, cluster),
        None => (TOKEIRAD_OWNER, &cluster_identity()),
    };
    let attempt = |attempted_at| async move {
        let attempted =
            attempt_to_acquire(director, repository, start, name, identity, attempted_at).await;
        start.attempted(repository.unanswered_claim());
        attempted
    };
    let give_back = |claim: AcquiredClaim| async move {
        // By the way every node gives up its claim. One taken over from an
        // expired holder is left to expire instead, because its quiescence
        // has only begun and the next node must wait it out as well.
        if let Err(error) = claim.start(director.clone()).shut_down().await {
            warn!(
                error = %format!("{error:#}"),
                "the single-node claim was lost while the stopped start gave it back"
            );
        }
    };
    let acquired = if successor {
        let look = || look_at_claims(director, repository, name, identity);
        let ask = |name, holder: String| async move {
            // The next request is due by then, and it replaces this one.
            let deadline = now() + successor::HANDOVER_REQUEST_INTERVAL;
            let sent = repository
                .request_handover_past_gate(director, name, &holder, start.owner(), deadline)
                .await
                .context(NO_CONNECTION)?;
            // The next scheduled request suffices if a renewal got there first.
            match sent {
                Err(error) if error.is_occ_conflict() => Ok(false),
                result => result.context("failed to ask the holder to hand over"),
            }
        };
        successor::until_free(start, ask, look, attempt, give_back).await?
    } else {
        let attempt = |attempted_at| async move {
            let attempted = attempt(attempted_at).await;
            if let Ok((Attempt::Busy { owner_id, .. }, _)) = &attempted {
                start.waits_for(name, owner_id);
            }
            attempted
        };
        until_acquired(start, attempt, give_back).await?
    };
    if let Some(acquired) = &acquired {
        start.took(name, acquired.quiescence_ends());
    }
    Ok(acquired)
}

/// Try for the claim until `attempt` takes it, the window has passed, or the
/// process is told to stop, which returns `None`. `attempt` gets the time it is
/// made at.
///
/// An attempt under way is never dropped. Its statement may have committed
/// without this process knowing, and the row would then keep every other node
/// waiting until it expires. The attempt has a limit of its own, so a stop
/// waits for it, and [`clear_up_at_stop`] releases what it took.
async fn until_acquired<T, Attempted, GivenBack>(
    start: &AloneStart,
    mut attempt: impl FnMut(Instant) -> Attempted,
    give_back: impl FnOnce(T) -> GivenBack,
) -> Result<Option<T>>
where
    Attempted: Future<Output = Result<(Attempt, Option<T>)>>,
    GivenBack: Future<Output = ()>,
{
    let stop = start.stop();
    let first_attempt = now();
    let mut last = None;
    while !stop.is_cancelled() {
        let attempted_at = now();
        let attempted = attempt(attempted_at).await;
        if stop.is_cancelled() {
            last = Some(attempted);
            break;
        }
        let (answer, claim) = attempted?;
        match (after_attempt(first_attempt, attempted_at, answer), claim) {
            (AcquireStep::RetryAt(at), _) => {
                tokio::select! {
                    () = stop.cancelled() => {}
                    () = tokio::time::sleep_until(tokio::time::Instant::from_std(at)) => {}
                }
            }
            (
                AcquireStep::Refuse {
                    owner_id,
                    expires_at,
                },
                _,
            ) => return Err(refusal(&owner_id, expires_at)),
            (AcquireStep::Serve | AcquireStep::QuiesceUntil(_), Some(claim)) => {
                return Ok(Some(claim));
            }
            (step, None) => {
                return Err(anyhow!(
                    "the single-node claim's acquisition decided {step:?} without the claim"
                ));
            }
        }
    }
    clear_up_at_stop(start, last, attempt, give_back).await;
    Ok(None)
}

/// Leave no claim behind when a stop ends the wait for it, as far as that can
/// be done. `last` is the attempt that was under way, if there was one, and
/// `give_back` releases a claim.
///
/// The claim may be this process's although no attempt got it
/// ([`AloneStart::unanswered`]). It would then keep every other process out
/// until it expires, and the next one would wait five more minutes for writes
/// that this one never made. One further attempt has it at once, and shuts out
/// a commit that is still on its way.
///
/// That attempt gets only the time of a renewal or of one try to release, so a
/// stop takes at most 80 seconds: 30 for the attempt under way, 10 for this one
/// and 40 for the release. It may be dropped then, because no other follows.
///
/// Nothing can be given back if the last such attempt had found an expired hold.
/// The five minutes after that hold would begin again with a further attempt,
/// and a process that stops during them leaves its claim to expire
/// ([`Hold::stop`]). The claim would only expire later. That still happens if
/// another process took the store after that attempt and died: the further one
/// then finds the expired hold, and what it takes is left to expire.
pub(crate) async fn clear_up_at_stop<T, Attempted, GivenBack>(
    start: &AloneStart,
    last: Option<Result<(Attempt, Option<T>)>>,
    attempt: impl FnOnce(Instant) -> Attempted,
    give_back: impl FnOnce(T) -> GivenBack,
) where
    Attempted: Future<Output = Result<(Attempt, Option<T>)>>,
    GivenBack: Future<Output = ()>,
{
    let embedded = start.embedded_successor.is_some();
    let text = |error: &anyhow::Error| {
        if embedded {
            successor::claim_error_text(error)
        } else {
            error_text(error)
        }
    };
    let unanswered = start.unanswered();
    let busy = matches!(last, Some(Ok((_, None))));
    match last {
        Some(Ok((_, Some(claim)))) => return give_back(claim).await,
        Some(Ok((_, None))) | None => {}
        Some(Err(error)) if unanswered.is_some() => warn!(
            error = text(&error),
            "the stopped process's last attempt to take the owner claim failed"
        ),
        Some(Err(error)) if embedded => info!(
            error = text(&error),
            "the stopped process's last attempt to take the owner claim failed; it took nothing"
        ),
        Some(Err(error)) => warn!(
            error = text(&error),
            "the stopped process's last attempt to take the owner claim failed; it took nothing"
        ),
    }
    let error = match unanswered {
        // A further attempt could only take a claim that nobody wants.
        None => return,
        Some(ControlLeaseAcquireOutcome::ExpiredTakeover) => None,
        // Another process has the store, so a further attempt wouldn't get the
        // claim either. This process can have left it behind all the same: an
        // embedded engine of 0.9.1 looks only at its own claim, and can have
        // come in beside this one.
        Some(ControlLeaseAcquireOutcome::Clean) if busy => None,
        Some(ControlLeaseAcquireOutcome::Clean) => {
            match tokio::time::timeout(REQUEST_TIMEOUT, attempt(now())).await {
                Ok(Ok((_, Some(claim)))) => return give_back(claim).await,
                Ok(Ok((_, None))) => None,
                Ok(Err(error)) => Some(text(&error)),
                Err(_) => Some(format!(
                    "the store didn't answer within {REQUEST_TIMEOUT:?}"
                )),
            }
        }
    };
    warn!(
        error,
        "an attempt to take the owner claim got no answer before this process stopped; if it took \
         the claim, the claim has to expire, and the next process then waits five more minutes"
    );
}

/// What it means that a look or an attempt had no connection to ask on.
const NO_CONNECTION: &str = "failed to check out a DSQL connection for the single-node claim";

/// Read once whether this node's claim is worth an attempt. The wait for a
/// connection may take all the time that a look has.
pub(crate) async fn look_at_claims(
    director: &DsqlConnectionDirector,
    repository: &ConnectionControlLeaseRepository,
    name: &str,
    identity: &ControlLeaseClusterIdentity,
) -> Result<ClaimsLook> {
    let deadline = now() + successor::LOOK_LIMIT;
    repository
        .look_past_gate(director, name, identity, deadline)
        .await
        .context(NO_CONNECTION)?
        .context("failed to read the DSQL cluster's claims")
}

/// Try for the claim once, for at most [`ATTEMPT_DEADLINE`], the wait for the
/// connection included.
async fn attempt_to_acquire(
    director: &DsqlConnectionDirector,
    repository: &ConnectionControlLeaseRepository,
    start: &AloneStart,
    name: &str,
    identity: &ControlLeaseClusterIdentity,
    attempted_at: Instant,
) -> Result<(Attempt, Option<AcquiredClaim>)> {
    let claim = ControlLeaseAcquireRequest {
        claim_name: name.to_owned(),
        holder_release: Some(start.release),
        cluster: identity.clone(),
        owner_id: start.owner().to_owned(),
        lease_duration: OWNER_LEASE_DURATION,
        admission_margin: OWNER_ADMISSION_MARGIN,
        acquire_deadline: attempted_at + ATTEMPT_DEADLINE,
    };
    let sent_at = BootInstant::now();
    let attempt = repository.acquire_past_gate(director, &claim);
    let result = tokio::time::timeout(ATTEMPT_DEADLINE, attempt)
        .await
        .map_err(|_| anyhow!("an attempt to take the single-node claim timed out"))?
        .context(NO_CONNECTION)?;
    match result {
        Ok(guard) => {
            info!(
                owner = %guard.owner_id(),
                outcome = ?guard.outcome(),
                fence_token = guard.fence_token(),
                "took the DSQL cluster's single-node claim"
            );
            Ok((
                Attempt::Acquired {
                    quiescence_deadline: guard.quiescence_deadline(),
                },
                Some(AcquiredClaim::for_guard(repository.clone(), guard, sent_at)),
            ))
        }
        Err(ControlLeaseError::Busy {
            owner_id,
            expires_at,
        }) => {
            info!(
                holder = %owner_id,
                %expires_at,
                "the DSQL cluster's single-node claim is held"
            );
            Ok((
                Attempt::Busy {
                    owner_id,
                    expires_at,
                },
                None,
            ))
        }
        Err(error) => Err(anyhow::Error::new(error))
            .context("failed to take the DSQL cluster's single-node claim"),
    }
}

impl AcquiredClaim {
    /// The claim `guard` confirms, before its renewals start: its gate is
    /// closed while an expired takeover's quiescence runs, open otherwise.
    /// `sent_at` is a moment before the acquisition was sent, which was for
    /// [`OWNER_LEASE_DURATION`].
    pub(crate) fn for_guard(
        repository: ConnectionControlLeaseRepository,
        guard: ControlLeaseGuard,
        sent_at: BootInstant,
    ) -> Self {
        let gate = OwnershipAdmissionGate::for_guard(&guard);
        let hold = Hold::acquired(
            guard.local_admission_deadline(),
            guard.quiescence_deadline(),
        );
        Self {
            repository,
            guard,
            gate,
            hold,
            confirmed: ConfirmedClaim::acquired(sent_at),
        }
    }

    /// Capture the evidence of this hold before the task takes its guard.
    pub(crate) fn report(&self) -> crate::OwnershipStartupReport {
        crate::OwnershipStartupReport {
            outcome: self.guard.outcome(),
            fence_token: self.guard.fence_token(),
        }
    }

    /// Keep the fence for recording before moving the guard into its renewal task.
    pub(crate) fn ownership(&self) -> OwnershipClaim {
        OwnershipClaim::from(&self.guard)
    }

    /// Admission stays closed during an expired takeover's quiescence.
    pub(crate) fn gate(&self) -> OwnershipAdmissionGate {
        self.gate.clone()
    }

    /// When that quiescence ends, on this host's clock. `None` if the last
    /// holder released the claim.
    pub(crate) fn quiescence_ends(&self) -> Option<OffsetDateTime> {
        let left = self
            .hold
            .pending_quiescence()?
            .saturating_duration_since(tokio::time::Instant::now().into_std());
        Some(OffsetDateTime::now_utc() + left)
    }

    /// Start renewing from acquisition onwards (2.5), returning the node's
    /// claim. The renewals and the release check out past the gate.
    pub(crate) fn start(self, director: Arc<DsqlConnectionDirector>) -> NodeClaim {
        self.renew(director, None)
    }

    /// A listener may act on requests only after its own first recovery.
    pub(crate) fn start_listener(
        self,
        director: Arc<DsqlConnectionDirector>,
        start: &AloneStart,
    ) -> NodeClaim {
        self.renew(director, Some(start.watch()))
    }

    fn renew(
        self,
        director: Arc<DsqlConnectionDirector>,
        recovery: Option<watch::Receiver<Stage>>,
    ) -> NodeClaim {
        let (phase_tx, phase_rx) = watch::channel(self.hold.phase());
        let (handover_tx, handover) = watch::channel(None);
        let stop = CancellationToken::new();
        let drain_on_loss = Arc::new(Mutex::new(None::<CancellationToken>));
        let gate = self.gate.clone();
        let confirmed = Arc::clone(&self.confirmed);
        let task = tokio::spawn(run_claim(
            ClaimTask {
                row: StoredClaim {
                    director,
                    repository: self.repository,
                    guard: self.guard,
                },
                gate: self.gate,
                hold: self.hold,
                confirmed: self.confirmed,
                stop: stop.clone(),
                phase: phase_tx,
                handover: handover_tx,
                drain_on_loss: drain_on_loss.clone(),
            },
            recovery,
        ));
        NodeClaim {
            gate,
            confirmed,
            phase: phase_rx,
            handover,
            stop,
            drain_on_loss,
            task: Some(task),
        }
    }
}

/// A held claim while its task renews it.
///
/// The task stops and releases the claim when [`NodeClaim::shut_down`] runs or
/// the handle drops, unless [`NodeClaim::abandon`] aborts it without releasing.
/// If the claim is lost, the task cancels the token given to
/// [`NodeClaim::drain_on_loss`], which starts the node's drain.
pub(crate) struct NodeClaim {
    gate: OwnershipAdmissionGate,
    confirmed: Arc<ConfirmedClaim>,
    phase: watch::Receiver<Phase>,
    // A listener publishes only requests eligible at renewal. A request
    // alone never closes the gate or stops the task.
    handover: watch::Receiver<Option<String>>,
    stop: CancellationToken,
    drain_on_loss: Arc<Mutex<Option<CancellationToken>>>,
    task: Option<JoinHandle<Phase>>,
}

impl std::fmt::Debug for NodeClaim {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("NodeClaim")
            .field("phase", &*self.phase.borrow())
            .field("handover_requested", &self.handover.borrow().is_some())
            .field("gate", &self.gate)
            .field("confirmed", &self.confirmed.holds())
            .finish_non_exhaustive()
    }
}

impl NodeClaim {
    /// The claim's phase now.
    pub(crate) fn phase(&self) -> Phase {
        *self.phase.borrow()
    }

    /// Wait until the gate opens: at once after a clean acquisition, after the
    /// quiescence after an expired one (2.4). An error means the claim was lost
    /// or given up during the wait.
    pub(crate) async fn wait_until_serving(&mut self) -> Result<()> {
        let phase = *self
            .phase
            .wait_for(|phase| *phase != Phase::Quiescing)
            .await
            .map_err(|_| anyhow!("the single-node claim's task ended during its quiescence"))?;
        match phase {
            Phase::Serving => Ok(()),
            Phase::Lost(loss) => Err(loss).context(
                "this process lost its hold on the store while it waited out the previous \
                 holder's transactions",
            ),
            other => Err(anyhow!(
                "the single-node claim left its quiescence as {other:?}, not serving"
            )),
        }
    }

    /// Wait for an eligible request. Loss and shutdown have their own signals
    /// and take precedence over a request left in the watch.
    pub(crate) async fn requested(&self) -> String {
        // Each waiter has its own cursor. Dropping one cannot consume the
        // request that a host may come back for.
        let mut handover = self.handover.clone();
        loop {
            let request = handover.borrow_and_update().clone();
            if let Some(owner) = request
                && self.phase() == Phase::Serving
                && !self.stop.is_cancelled()
            {
                return owner;
            }
            if handover.changed().await.is_err() {
                std::future::pending::<()>().await;
            }
        }
    }

    /// Wait until the claim is lost.
    pub(crate) async fn lost(&mut self) -> Loss {
        loop {
            if let Phase::Lost(loss) = *self.phase.borrow_and_update() {
                return loss;
            }
            if self.phase.changed().await.is_err() {
                if let Phase::Lost(loss) = *self.phase.borrow() {
                    return loss;
                }
                std::future::pending::<()>().await;
            }
        }
    }

    /// Cancel `token` when the claim is lost, to start the node's drain (2.6).
    /// The task publishes a loss before it reads the token, so a loss is never
    /// missed between the two.
    pub(crate) fn drain_on_loss(&self, token: CancellationToken) {
        *self
            .drain_on_loss
            .lock()
            .expect("single-node claim drain slot poisoned") = Some(token.clone());
        if matches!(self.phase(), Phase::Lost(_)) {
            token.cancel();
        }
    }

    /// Stop: close the gate, let admitted work drain for up to
    /// [`RELEASE_DRAIN_TIMEOUT`], renewing meanwhile, and release the claim,
    /// trying again while held within the stop limit. It is left to expire while an
    /// expired takeover's quiescence is running, when work is still out, or when
    /// no attempt gets an answer (2.7, 2.8). That is no error here, unlike a
    /// claim that was lost.
    pub(crate) async fn shut_down(mut self) -> Result<()> {
        match self.stop_and_wait().await? {
            Phase::Lost(loss) => Err(loss.into()),
            _ => Ok(()),
        }
    }

    /// Stop through the shared hold and await its final phase. Retain the task
    /// handle across cancellation so an embedded shutdown deadline can abort
    /// it instead of leaving a detached task renewing or releasing the claim.
    pub(crate) async fn stop_and_wait(&mut self) -> Result<Phase> {
        self.stop.cancel();
        let Some(task) = self.task.as_mut() else {
            return Ok(self.phase());
        };
        let phase = task.await.context("the owner claim's task panicked")?;
        self.task = None;
        Ok(phase)
    }

    /// Stop renewal without releasing. Embedded drop is a crash, including
    /// when startup or shutdown is cancelled before cleanup finishes.
    pub(crate) fn abandon(&mut self) {
        // First of all, because aborting the task doesn't wait for it: a renewal that is
        // succeeding right now still confirms the claim afterwards.
        self.confirmed.given_up();
        if let Some(task) = self.task.take() {
            task.abort();
        }
        self.gate.fence();
    }

    /// Simulate the process dying: stop renewing without a release, and admit
    /// nothing more.
    #[cfg(all(test, feature = "dsql-integration"))]
    pub(crate) fn crash(mut self) {
        self.abandon();
    }

    /// A claim that `task` keeps in place of the renewals, for tests without a
    /// database. The task ends once `stop` is cancelled, which is how the claim
    /// asks for its release, and reports its phase through `phase`.
    #[cfg(test)]
    pub(crate) fn kept_by(
        task: JoinHandle<Phase>,
        gate: OwnershipAdmissionGate,
        stop: CancellationToken,
        phase: watch::Receiver<Phase>,
    ) -> Self {
        Self {
            gate,
            confirmed: Arc::default(),
            phase,
            handover: watch::channel(None).1,
            stop,
            drain_on_loss: Arc::new(Mutex::new(None)),
            task: Some(task),
        }
    }
}

impl Drop for NodeClaim {
    fn drop(&mut self) {
        self.stop.cancel();
    }
}

/// Why a renewal or the release failed.
#[derive(Debug)]
enum RequestFailure {
    /// The row isn't this node's any more.
    Fenced,
    /// The request lost to another transaction on the row and committed nothing.
    Conflict(anyhow::Error),
    /// Anything else: the claim's state is unknown.
    Other(anyhow::Error),
}

impl From<ControlLeaseError> for RequestFailure {
    fn from(error: ControlLeaseError) -> Self {
        match error {
            ControlLeaseError::Fenced => Self::Fenced,
            conflict if conflict.is_occ_conflict() => Self::Conflict(conflict.into()),
            other => Self::Other(other.into()),
        }
    }
}

impl From<anyhow::Error> for RequestFailure {
    fn from(error: anyhow::Error) -> Self {
        Self::Other(error)
    }
}

/// What the claim's task asks of the claim's row. The task sets the limits, so
/// a test can answer in the database's place on a clock of its own.
trait ClaimRow: Send + 'static {
    /// The claim's name, for the logs.
    fn claim_name(&self) -> &str;

    /// Open `gate` at the end of an expired takeover's quiescence. `false` means
    /// that a request found another owner meanwhile.
    fn open(&self, gate: &OwnershipAdmissionGate, now: Instant) -> bool;

    /// Renew the claim, returning its new admission deadline and who asks for it.
    /// Both must come from the same renewal. Waiting for a connection may take
    /// until `limit`, when the task drops the request.
    fn renew(
        &mut self,
        gate: &OwnershipAdmissionGate,
        limit: Instant,
    ) -> impl Future<Output = Result<(Instant, Option<String>), RequestFailure>> + Send;

    /// Release the claim, with the same `limit`.
    fn release(
        &mut self,
        gate: &OwnershipAdmissionGate,
        limit: Instant,
    ) -> impl Future<Output = Result<(), RequestFailure>> + Send;
}

/// The claim's row in the cluster. Each request takes a control connection past
/// the gate.
struct StoredClaim {
    director: Arc<DsqlConnectionDirector>,
    repository: ConnectionControlLeaseRepository,
    guard: ControlLeaseGuard,
}

impl ClaimRow for StoredClaim {
    fn claim_name(&self) -> &str {
        self.guard.claim_name()
    }

    fn open(&self, gate: &OwnershipAdmissionGate, now: Instant) -> bool {
        gate.finish_quiescence(&self.guard, now).is_ok()
    }

    async fn renew(
        &mut self,
        gate: &OwnershipAdmissionGate,
        limit: Instant,
    ) -> Result<(Instant, Option<String>), RequestFailure> {
        let requested_by = self
            .repository
            .renew_past_gate(
                &self.director,
                &mut self.guard,
                OWNER_LEASE_DURATION,
                OWNER_ADMISSION_MARGIN,
                gate,
                limit,
            )
            .await??;
        Ok((self.guard.local_admission_deadline(), requested_by))
    }

    async fn release(
        &mut self,
        gate: &OwnershipAdmissionGate,
        limit: Instant,
    ) -> Result<(), RequestFailure> {
        self.repository
            .release_past_gate(&self.director, &self.guard, gate, limit)
            .await??;
        Ok(())
    }
}

/// What the renewal task owns.
struct ClaimTask<Row> {
    row: Row,
    gate: OwnershipAdmissionGate,
    hold: Hold,
    confirmed: Arc<ConfirmedClaim>,
    stop: CancellationToken,
    phase: watch::Sender<Phase>,
    handover: watch::Sender<Option<String>>,
    drain_on_loss: Arc<Mutex<Option<CancellationToken>>>,
}

impl<Row: ClaimRow> ClaimTask<Row> {
    /// Apply a gate effect the hold decided.
    fn apply(&mut self, effect: GateEffect) {
        match effect {
            GateEffect::None => {}
            GateEffect::Open => {
                if !self.row.open(&self.gate, now()) {
                    // The gate was fenced meanwhile: the repository found
                    // another owner.
                    let _ = self.hold.fenced();
                    self.gate.fence();
                }
            }
            GateEffect::Close => self.gate.begin_closing(),
            GateEffect::Fence => self.gate.fence(),
        }
        self.publish();
    }

    /// Tell the phase that the hold is in. However the hold ended, nothing may be answered
    /// from memory any more, and whoever hears of the end must find it so.
    fn publish(&self) {
        if !self.hold.renewing() {
            self.confirmed.ended();
        }
        self.phase.send_replace(self.hold.phase());
    }

    /// A renewal during release must fit within the remaining stop time,
    /// even if a connection never becomes available.
    async fn renew(&mut self) -> Result<(Instant, Option<String>), RequestFailure> {
        let limit = self
            .hold
            .release_deadline()
            .unwrap_or(self.hold.admission_deadline())
            .min(now() + REQUEST_TIMEOUT);
        let sent_at = BootInstant::now();
        let answer = tokio::time::timeout_at(limit.into(), self.row.renew(&self.gate, limit))
            .await
            .unwrap_or_else(|_| Err(RequestFailure::Other(anyhow!("the renewal timed out"))));
        // An attempt to release whose answer was lost can still go through after this
        // renewal, so the renewal says nothing about who has the store next.
        if answer.is_ok() && self.hold.next_release().is_none() {
            self.confirmed
                .confirmed(sent_at, OWNER_LEASE_DURATION.unsigned_abs());
        }
        answer
    }

    /// Try once to release the claim, giving up at `give_up_at` or after
    /// [`REQUEST_TIMEOUT`], the wait for the connection included, and let the
    /// hold decide what follows.
    async fn release(&mut self, give_up_at: Instant) {
        // The next process may take the store before this one has the answer.
        self.confirmed.ended();
        let limit = give_up_at.min(now() + REQUEST_TIMEOUT);
        let answer = tokio::time::timeout_at(limit.into(), self.row.release(&self.gate, limit))
            .await
            .unwrap_or_else(|_| Err(RequestFailure::Other(anyhow!("the release timed out"))));
        match answer {
            Ok(()) => {
                self.hold.released();
                self.publish();
            }
            Err(RequestFailure::Fenced) => {
                let effect = self.hold.fenced();
                self.apply(effect);
            }
            Err(RequestFailure::Conflict(error)) => {
                debug!(
                    error = %format!("{error:#}"),
                    "the release of the owner claim met another transaction; trying again"
                );
                self.hold.release_conflicted(now());
            }
            Err(RequestFailure::Other(error)) => {
                warn!(
                    error = %format!("{error:#}"),
                    "failed to release the owner claim; trying again"
                );
                self.hold.release_unanswered(now());
            }
        }
    }

    fn start_drain_on_loss(&self) {
        if let Some(token) = self
            .drain_on_loss
            .lock()
            .expect("single-node claim drain slot poisoned")
            .as_ref()
        {
            token.cancel();
        }
    }
}

/// The runtime's clock, by which the waits below sleep too.
fn now() -> Instant {
    tokio::time::Instant::now().into_std()
}

/// Wait until `at`, without a timer's rounding when it has come already. `None`
/// never comes.
async fn until(at: Option<Instant>) {
    match at {
        Some(at) if at <= now() => {}
        Some(at) => tokio::time::sleep_until(tokio::time::Instant::from_std(at)).await,
        None => std::future::pending().await,
    }
}

/// Renew the claim every [`OWNER_RENEW_INTERVAL`] from acquisition onwards,
/// open the gate after an expired takeover's quiescence, close it for good
/// when the claim is lost, and release the claim when the node stops.
async fn run_claim(
    mut task: ClaimTask<impl ClaimRow>,
    recovery: Option<watch::Receiver<Stage>>,
) -> Phase {
    let renew_interval =
        StdDuration::try_from(OWNER_RENEW_INTERVAL).expect("positive owner renewal interval");
    let mut next_renewal = now() + renew_interval;
    let mut drain_started = None::<Instant>;
    let mut announced = BTreeSet::new();
    loop {
        let release_deadline = task.hold.release_deadline();
        let effect = task.hold.tick(now());
        task.apply(effect);
        match task.hold.phase() {
            Phase::Lost(loss) => {
                error!(
                    claim = task.row.claim_name(),
                    ?loss,
                    "owner claim lost; draining"
                );
                task.start_drain_on_loss();
                return task.hold.phase();
            }
            Phase::Released => {
                info!("released the DSQL owner claim");
                return task.hold.phase();
            }
            Phase::Abandoned => {
                if release_deadline.is_some() {
                    warn!("no attempt to release the owner claim succeeded; leaving it to expire");
                }
                return task.hold.phase();
            }
            Phase::Quiescing | Phase::Serving | Phase::Draining => {}
        }
        let next_release = task.hold.next_release();
        // Once the drain has ended, it can't run out of time any more.
        let drain_ends = drain_started
            .filter(|_| next_release.is_none())
            .map(|started| started + RELEASE_DRAIN_TIMEOUT);
        let wake = [
            Some(next_renewal),
            Some(release_deadline.unwrap_or(task.hold.admission_deadline())),
            task.hold.pending_quiescence(),
            drain_ends,
        ]
        .into_iter()
        .flatten()
        .min()
        .unwrap_or(next_renewal);
        let draining = task.hold.phase() == Phase::Draining;
        let gate = task.gate.clone();
        tokio::select! {
            biased;
            () = task.stop.cancelled(), if drain_started.is_none() => {
                match task.hold.stop(now()) {
                    StopStep::Drain => {
                        task.apply(GateEffect::Close);
                        drain_started = Some(now());
                    }
                    StopStep::Abandon => {
                        warn!(
                            "owner stopped during claim quiescence; leaving the claim to expire"
                        );
                        task.publish();
                    }
                    StopStep::Nothing => task.publish(),
                }
            }
            () = gate.wait_for_drain(), if draining && next_release.is_none() => {
                // The release that this decides is due at once.
                let _ = task.hold.drained(now(), true);
                task.publish();
            }
            // Before the renewals: once the claim is released, none is needed. The
            // release's deadline counts from the last renewal's answer, so the store
            // can let the claim expire a little earlier. A release goes through
            // even then, as long as nobody else has taken the claim.
            () = until(next_release) => {
                // An attempt due at the deadline itself is too late, and the hold
                // gives up next.
                if let Some(give_up_at) = release_deadline.filter(|at| now() < *at) {
                    task.release(give_up_at).await;
                }
            }
            () = until(Some(wake)) => {
                let now = now();
                if drain_ends.is_some_and(|ends| now >= ends) {
                    if task.hold.drained(now, false) == ReleaseStep::Abandon {
                        warn!(
                            in_flight = task.gate.in_flight(),
                            "admitted DSQL work outlasted the drain; leaving the owner claim to expire"
                        );
                    }
                    task.publish();
                } else if now >= next_renewal && task.hold.renewing() {
                    match task.renew().await {
                        Ok((deadline, requested_by)) => {
                            let confirmed_at = self::now();
                            let effect = task.hold.renewed(confirmed_at, deadline);
                            task.apply(effect);
                            // Decide at renewal. A watch keeps its last value, so checking
                            // recovery only when the server reads it could revive an early
                            // request, even one whose writer has since died.
                            let eligible = recovery.as_ref().is_none_or(|stage| {
                                task.hold.phase() == Phase::Serving
                                    && matches!(&*stage.borrow(), Stage::Taking(takes) if takes.each_tried())
                            });
                            let request = requested_by.filter(|_| eligible);
                            // A host need not be listening. Log here, once per
                            // asker even if a renewal misses a refresh.
                            if task.row.claim_name() == EMBEDDED_OWNER
                                && let Some(owner) = &request
                                && announced.insert(owner.clone())
                            {
                                info!("{owner} asks this engine to hand over; call shutdown to let it");
                            }
                            task.handover.send_replace(request);
                            next_renewal = confirmed_at + renew_interval;
                        }
                        Err(RequestFailure::Fenced) => {
                            let effect = task.hold.renewal_fenced();
                            task.apply(effect);
                            next_renewal = self::now() + RENEW_RETRY_INTERVAL;
                        }
                        Err(RequestFailure::Conflict(error) | RequestFailure::Other(error)) => {
                            warn!(
                                error = %format!("{error:#}"),
                                "failed to renew the owner claim; trying again"
                            );
                            next_renewal = self::now() + RENEW_RETRY_INTERVAL;
                        }
                    }
                }
            }
        }
    }
}

#[cfg(test)]
mod confirmed_tests;

#[cfg(test)]
pub(crate) mod deadline_tests;

#[cfg(test)]
mod one_at_a_time_tests;

/// A claim that is kept as a real one is, on a row that a test answers for.
#[cfg(test)]
pub(crate) mod test_row {
    use std::collections::VecDeque;

    use super::*;

    /// How an attempt to release the claim fails.
    #[derive(Clone, Copy, Debug, PartialEq, Eq)]
    pub(crate) enum Failure {
        /// It lost to another transaction.
        Conflict,
        /// It committed, and the answer was lost.
        AnswerLost,
        /// It didn't reach the store.
        Unreachable,
    }

    #[derive(Debug, Default)]
    struct State {
        failures: VecDeque<Failure>,
        unreachable: bool,
        /// The row belongs to nobody, or to the next owner.
        gone: bool,
        /// The row is still this node's, but the store counts it as expired.
        expired: bool,
        attempts: Vec<Instant>,
        renewals: Vec<Instant>,
        /// When each of those reached the row, on the clock of [`ConfirmedClaim`].
        renewals_sent: Vec<BootInstant>,
        renewals_lost: bool,
        requested_by: Option<String>,
        events: Vec<&'static str>,
        confirmed: Option<Arc<ConfirmedClaim>>,
        held_at_release: Vec<bool>,
    }

    #[derive(Clone, Debug, Default)]
    pub(crate) struct TestRow(Arc<Mutex<State>>);

    impl TestRow {
        /// A row on which the first attempts to release it fail this way.
        pub(crate) fn failing(failures: impl IntoIterator<Item = Failure>) -> Self {
            let row = Self::default();
            row.state().failures.extend(failures);
            row
        }

        /// A row that no attempt to release it reaches.
        pub(crate) fn unreachable() -> Self {
            let row = Self::default();
            row.state().unreachable = true;
            row
        }

        /// The next renewal answers with this requester.
        pub(crate) fn request(&self, requester: Option<&str>) {
            self.state().requested_by = requester.map(str::to_owned);
        }

        /// Another owner takes the row.
        pub(crate) fn give_away(&self) {
            self.state().gone = true;
        }

        /// The store finds the claim expired, and nobody has taken it.
        pub(crate) fn expire(&self) {
            self.state().expired = true;
        }

        /// No renewal gets an answer from now on.
        pub(super) fn lose_renewals(&self) {
            self.state().renewals_lost = true;
        }

        pub(super) fn renewals_sent(&self) -> Vec<BootInstant> {
            self.state().renewals_sent.clone()
        }

        /// Look at `confirmed` whenever a release is tried.
        pub(super) fn watch(&self, confirmed: &Arc<ConfirmedClaim>) {
            self.state().confirmed = Some(Arc::clone(confirmed));
        }

        /// Whether the watched claim held at each attempt to release it.
        pub(super) fn held_at_release(&self) -> Vec<bool> {
            self.state().held_at_release.clone()
        }

        fn state(&self) -> std::sync::MutexGuard<'_, State> {
            self.0.lock().expect("no test panics with the lock")
        }

        /// Claim the row now, and admit statements through `gate`.
        pub(crate) fn claim(&self, gate: &OwnershipAdmissionGate) -> NodeClaim {
            self.for_start(gate, None, None)
        }

        /// A renewing listener tied to this recovery and optional quiescence.
        pub(crate) fn for_start(
            &self,
            gate: &OwnershipAdmissionGate,
            start: Option<&AloneStart>,
            quiescence: Option<Instant>,
        ) -> NodeClaim {
            let hold = Hold::acquired(now() + Self::admission(), quiescence);
            let confirmed = ConfirmedClaim::acquired(BootInstant::now());
            let (phase_tx, phase) = watch::channel(hold.phase());
            let (handover_tx, handover) = watch::channel(None);
            let stop = CancellationToken::new();
            let drain_on_loss = Arc::new(Mutex::new(None));
            let task = tokio::spawn(run_claim(
                ClaimTask {
                    row: self.clone(),
                    gate: gate.clone(),
                    hold,
                    confirmed: Arc::clone(&confirmed),
                    stop: stop.clone(),
                    phase: phase_tx,
                    handover: handover_tx,
                    drain_on_loss: Arc::clone(&drain_on_loss),
                },
                start.map(AloneStart::watch),
            ));
            NodeClaim {
                gate: gate.clone(),
                confirmed,
                phase,
                handover,
                stop,
                drain_on_loss,
                task: Some(task),
            }
        }

        fn admission() -> StdDuration {
            StdDuration::try_from(OWNER_LEASE_DURATION - OWNER_ADMISSION_MARGIN)
                .expect("a positive admission window")
        }

        /// Note something beside the release, to tell in which order they came.
        pub(crate) fn note(&self, event: &'static str) {
            self.state().events.push(event);
        }

        /// What was noted, with a `release` where the row was given back.
        pub(crate) fn events(&self) -> Vec<&'static str> {
            self.state().events.clone()
        }

        /// When the release was tried, seen from `began`.
        pub(crate) fn attempts_since(&self, began: tokio::time::Instant) -> Vec<StdDuration> {
            let attempts = self.state().attempts.clone();
            attempts
                .into_iter()
                .map(|at| at.duration_since(began.into_std()))
                .collect()
        }

        /// When the claim was renewed, seen from `began`.
        pub(crate) fn renewals_since(&self, began: tokio::time::Instant) -> Vec<StdDuration> {
            let renewals = self.state().renewals.clone();
            renewals
                .into_iter()
                .map(|at| at.duration_since(began.into_std()))
                .collect()
        }
    }

    impl ClaimRow for TestRow {
        fn claim_name(&self) -> &str {
            EMBEDDED_OWNER
        }

        fn open(&self, _: &OwnershipAdmissionGate, _: Instant) -> bool {
            true
        }

        async fn renew(
            &mut self,
            _: &OwnershipAdmissionGate,
            _: Instant,
        ) -> Result<(Instant, Option<String>), RequestFailure> {
            let mut state = self.state();
            state.renewals.push(now());
            state.renewals_sent.push(BootInstant::now());
            if state.renewals_lost {
                return Err(RequestFailure::Other(anyhow!("the connection was reset")));
            }
            if state.gone || state.expired {
                return Err(RequestFailure::Fenced);
            }
            Ok((now() + Self::admission(), state.requested_by.clone()))
        }

        async fn release(
            &mut self,
            _: &OwnershipAdmissionGate,
            _: Instant,
        ) -> Result<(), RequestFailure> {
            let mut state = self.state();
            state.attempts.push(now());
            let held = state.confirmed.as_ref().map(|claim| claim.holds());
            state.held_at_release.extend(held);
            let failure = if state.unreachable {
                Some(Failure::Unreachable)
            } else {
                state.failures.pop_front()
            };
            if failure == Some(Failure::Conflict) {
                return Err(RequestFailure::Conflict(anyhow!("the change conflicts")));
            }
            if failure == Some(Failure::Unreachable) {
                return Err(RequestFailure::Other(anyhow!("no connection")));
            }
            if state.gone {
                return Err(RequestFailure::Fenced);
            }
            state.gone = true;
            state.events.push("release");
            if failure == Some(Failure::AnswerLost) {
                return Err(RequestFailure::Other(anyhow!("the connection was reset")));
            }
            Ok(())
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use proptest::prelude::*;
    use tokeira_storage::dsql::OwnershipAdmissionState;
    use tokio::sync::oneshot;

    use super::{
        test_row::{Failure, TestRow},
        *,
    };
    use crate::alone::tests::Log;

    const HOLD: StdDuration = StdDuration::from_secs(60);
    const ADMISSION: StdDuration = StdDuration::from_secs(40);
    const QUIESCENCE: StdDuration = StdDuration::from_secs(300);

    fn at(base: Instant, millis: u64) -> Instant {
        base + StdDuration::from_millis(millis)
    }

    fn held_task(task: JoinHandle<Phase>, stop: CancellationToken, phase: Phase) -> NodeClaim {
        let (_, phase) = watch::channel(phase);
        let gate = OwnershipAdmissionGate::new(OwnershipAdmissionState::Open);
        NodeClaim::kept_by(task, gate, stop, phase)
    }

    #[tokio::test(start_paused = true)]
    async fn renewals_publish_and_forget_a_request_without_stopping() {
        let row = TestRow::default();
        let gate = OwnershipAdmissionGate::new(OwnershipAdmissionState::Open);
        let mut claim = row.claim(&gate);
        for requester in [Some("successor"), None] {
            row.request(requester);
            claim.handover.changed().await.unwrap();
            assert_eq!(claim.handover.borrow().as_deref(), requester);
            assert_eq!(claim.phase(), Phase::Serving);
            assert_eq!(gate.state(), OwnershipAdmissionState::Open);
        }
        claim.shut_down().await.unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn a_request_is_ignored_until_each_shard_was_tried() {
        let (row, start) = (TestRow::default(), AloneStart::default());
        start.recorded(1);
        let mut claim = row.for_start(&open_gate(), Some(&start), None);
        tokio::task::yield_now().await;
        tokio::time::advance(StdDuration::from_secs(1)).await;
        row.request(Some("later"));
        claim.handover.changed().await.unwrap();
        let mut takes = crate::alone::ShardTakes::all_waiting(1);
        takes.set(crate::ShardId(0), crate::alone::ShardTake::Recovered);
        start.publish(takes);
        assert!(claim.handover.borrow().is_none());
        claim.handover.changed().await.unwrap();
        assert_eq!(claim.handover.borrow().as_deref(), Some("later"));
        claim.shut_down().await.unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn a_failing_shard_doesnt_block_a_handover() {
        let (row, start) = (TestRow::default(), AloneStart::default());
        let mut takes = crate::alone::ShardTakes::all_waiting(32);
        for shard in 0..31 {
            takes.set(crate::ShardId(shard), crate::alone::ShardTake::Recovered);
        }
        start.publish(takes.clone());
        let mut claim = row.for_start(&open_gate(), Some(&start), None);
        row.request(Some("later"));
        claim.handover.changed().await.unwrap();
        assert!(claim.handover.borrow().is_none());
        takes.set(
            crate::ShardId(31),
            crate::alone::ShardTake::Failed {
                since: tokio::time::Instant::now(),
                error: "unrecoverable".into(),
            },
        );
        start.publish(takes);
        claim.handover.changed().await.unwrap();
        assert_eq!(claim.handover.borrow().as_deref(), Some("later"));
        claim.shut_down().await.unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn a_request_in_the_five_minutes_is_ignored() {
        let (row, start) = (TestRow::default(), AloneStart::default());
        start.recorded(0);
        let mut claim = row.for_start(&open_gate(), Some(&start), Some(now() + QUIESCENCE));
        row.request(Some("later"));
        claim.handover.changed().await.unwrap();
        assert_eq!(claim.phase(), Phase::Quiescing);
        assert!(claim.handover.borrow().is_none());
        claim.shut_down().await.unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn a_stop_ends_the_wait_for_a_held_claim() {
        let start = AloneStart::default();
        let attempts = AtomicUsize::new(0);
        let began = tokio::time::Instant::now();
        let acquiring = until_acquired(
            &start,
            |_| {
                attempts.fetch_add(1, Ordering::SeqCst);
                std::future::ready(Ok((
                    Attempt::Busy {
                        owner_id: "tokeirad-holder".to_owned(),
                        expires_at: OffsetDateTime::UNIX_EPOCH,
                    },
                    None::<()>,
                )))
            },
            |()| async { unreachable!("nothing was taken") },
        );
        let stopping = async {
            tokio::time::sleep(StdDuration::from_secs(7)).await;
            start.stop().cancel();
        };
        let (acquired, ()) = tokio::join!(acquiring, stopping);
        assert_eq!(acquired.expect("a stop is no error"), None);
        assert_eq!(began.elapsed(), StdDuration::from_secs(7));
        assert_eq!(attempts.load(Ordering::SeqCst), 2);
    }

    #[tokio::test(start_paused = true)]
    async fn without_the_setting_a_held_claim_refuses_after_80_seconds() {
        let attempts = AtomicUsize::new(0);
        let began = tokio::time::Instant::now();
        let refused = until_acquired(
            &AloneStart::default(),
            |_| {
                attempts.fetch_add(1, Ordering::SeqCst);
                std::future::ready(Ok((
                    Attempt::Busy {
                        owner_id: "tokeirad-holder".to_owned(),
                        expires_at: OffsetDateTime::UNIX_EPOCH,
                    },
                    None::<()>,
                )))
            },
            |()| async { unreachable!("nothing was taken") },
        )
        .await
        .expect_err("the claim stays held")
        .to_string();
        assert_eq!(began.elapsed(), StdDuration::from_secs(80));
        assert_eq!(attempts.load(Ordering::SeqCst), 17);
        assert!(refused.contains("tokeirad-holder"), "{refused}");
    }

    #[tokio::test(start_paused = true)]
    async fn a_stop_during_an_attempt_gives_the_claim_back() {
        for taken in [true, false] {
            let start = AloneStart::default();
            let attempts = AtomicUsize::new(0);
            let returned = Mutex::new(Vec::new());
            let (asked_tx, asked) = oneshot::channel();
            let (mut answer, answered) = oneshot::channel();
            let mut asking = Some((asked_tx, answered));
            let acquiring = until_acquired(
                &start,
                |_| {
                    attempts.fetch_add(1, Ordering::SeqCst);
                    let (asked, answered) = asking.take().expect("one attempt");
                    async move {
                        asked.send(()).expect("the test waits");
                        Ok(answered.await.expect("the test answers"))
                    }
                },
                |claim| {
                    returned.lock().expect("no panic").push(claim);
                    std::future::ready(())
                },
            );
            let stopping = async {
                asked.await.expect("the claim is asked for");
                start.stop().cancel();
                let dropped =
                    tokio::time::timeout(StdDuration::from_secs(20), answer.closed()).await;
                assert!(dropped.is_err(), "the attempt was dropped");
                assert!(returned.lock().expect("no panic").is_empty());
                let result = if taken {
                    (
                        Attempt::Acquired {
                            quiescence_deadline: None,
                        },
                        Some("the claim"),
                    )
                } else {
                    let busy = Attempt::Busy {
                        owner_id: "tokeirad-holder".to_owned(),
                        expires_at: OffsetDateTime::UNIX_EPOCH,
                    };
                    (busy, None)
                };
                answer.send(result).expect("the attempt goes on");
            };
            let (acquired, ()) = tokio::join!(acquiring, stopping);
            assert_eq!(acquired.expect("a stop is no error"), None);
            assert_eq!(attempts.load(Ordering::SeqCst), 1);
            let expected = if taken { vec!["the claim"] } else { Vec::new() };
            assert_eq!(*returned.lock().expect("no panic"), expected);
        }
    }

    /// How `start` ends if none of its attempts at a free claim gets it. As a
    /// successor it `waits`.
    async fn end_of<Attempted>(
        start: &AloneStart,
        waits: bool,
        attempt: impl FnMut(Instant) -> Attempted,
    ) -> Result<Option<()>>
    where
        Attempted: Future<Output = Result<(Attempt, Option<()>)>>,
    {
        async fn give_back((): ()) {
            unreachable!("no attempt got it")
        }

        if waits {
            let ask = |_, _| std::future::ready(Ok(false));
            let look = || std::future::ready(Ok(ClaimsLook::Free));
            let listen = || std::future::ready(Ok(()));
            successor::wait_for_claim(start, ask, look, attempt, give_back, listen).await
        } else {
            until_acquired(start, attempt, give_back).await
        }
    }

    /// The next process would wait six minutes for that claim. But the store may
    /// go on not answering, and the stop has to end all the same.
    #[tokio::test(start_paused = true)]
    async fn a_claim_taken_without_an_answer_is_given_back_at_a_stop() {
        for answers in [true, false] {
            let start = AloneStart::default();
            let attempts = AtomicUsize::new(0);
            let returned = Mutex::new(None);
            let began = tokio::time::Instant::now();
            let acquired = until_acquired(
                &start,
                |_| async {
                    if attempts.fetch_add(1, Ordering::SeqCst) == 0 {
                        start.stop().cancel();
                        tokio::time::sleep(ATTEMPT_DEADLINE).await;
                        start.attempted(Some(ControlLeaseAcquireOutcome::Clean));
                        return Err(anyhow!("no answer"));
                    }
                    if !answers {
                        std::future::pending::<()>().await;
                    }
                    let acquired = Attempt::Acquired {
                        quiescence_deadline: None,
                    };
                    Ok((acquired, Some("the claim")))
                },
                |claim| {
                    *returned.lock().expect("no panic") = Some(claim);
                    std::future::ready(())
                },
            )
            .await;
            assert_eq!(acquired.expect("a stop is no error"), None);
            assert_eq!(attempts.load(Ordering::SeqCst), 2);
            let given_back = *returned.lock().expect("no panic");
            assert_eq!(given_back, answers.then_some("the claim"));
            let tried_for = if answers {
                StdDuration::ZERO
            } else {
                REQUEST_TIMEOUT
            };
            assert_eq!(began.elapsed(), ATTEMPT_DEADLINE + tried_for);
        }
    }

    /// The next start of a server meets the same answer and fails with it. This
    /// one was told to stop and ends as it was told, so the log has to say it,
    /// with the cause.
    #[tokio::test(start_paused = true)]
    async fn a_stopped_server_logs_why_its_last_attempt_failed() {
        let newer = || ControlLeaseError::NewerDataVersion {
            claim_name: TOKEIRAD_OWNER,
            version: 9,
        };
        for waits in [false, true] {
            for (cause, says) in [
                (anyhow!("connection refused"), "connection refused"),
                (anyhow!(newer()), "requires data version 9"),
            ] {
                let log = Log::start();
                let start = AloneStart::default();
                let mut answer = Some(cause.context("the last attempt"));
                let attempt = |_| {
                    start.stop().cancel();
                    std::future::ready(Err(answer.take().expect("one attempt")))
                };
                let ended = end_of(&start, waits, attempt).await;
                assert_eq!(ended.expect("a stop is no error"), None);
                let warned = log.lines_with(" WARN ");
                assert_eq!(warned.len(), 1, "{warned:?}");
                assert!(warned[0].contains(says), "{}", warned[0]);
                assert!(warned[0].contains("it took nothing"), "{}", warned[0]);
            }
        }
    }

    /// A further attempt would begin the five minutes after the expired hold
    /// again. A process that stops during them can't give its claim back, so the
    /// claim would only expire later.
    #[tokio::test(start_paused = true)]
    async fn a_stopped_process_doesnt_put_off_the_next_one() {
        let embedded = AloneStart::embedded_successor(CancellationToken::new(), cluster_identity());
        for (start, waits) in [
            (AloneStart::default(), false),
            (AloneStart::default(), true),
            (embedded, true),
        ] {
            let began = tokio::time::Instant::now();
            let expires_at = Mutex::new(None);
            let attempt = |_| async {
                start.stop().cancel();
                // The commit arrives at once, and its answer never does.
                let hold = tokio::time::Instant::now() + HOLD;
                *expires_at.lock().expect("no panic") = Some(hold);
                tokio::time::sleep(ATTEMPT_DEADLINE).await;
                start.attempted(Some(ControlLeaseAcquireOutcome::ExpiredTakeover));
                Err(anyhow!("no answer"))
            };
            let ended = end_of(&start, waits, attempt).await;
            assert_eq!(ended.expect("a stop is no error"), None);
            let expires_at = *expires_at.lock().expect("no panic");
            assert_eq!(expires_at, Some(began + HOLD));
        }
    }

    #[tokio::test(start_paused = true)]
    async fn embedded_drop_aborts_without_requesting_release() {
        let stop = CancellationToken::new();
        let stopping = stop.clone();
        let (finished, completion) = tokio::sync::oneshot::channel();
        let task = tokio::spawn(async move {
            stopping.cancelled().await;
            let _ = finished.send(());
            Phase::Released
        });
        let claim = held_task(task, stop, Phase::Serving);
        let gate = claim.gate.clone();
        let ownership = crate::EmbeddedOwnership {
            claim,
            gate: gate.clone(),
        };
        tokio::task::yield_now().await;
        drop(ownership);
        assert!(completion.await.is_err());
        assert_eq!(gate.state(), OwnershipAdmissionState::Fenced);
    }

    #[tokio::test(start_paused = true)]
    async fn cancelled_embedded_stop_retains_the_task_for_abort() {
        let stop = CancellationToken::new();
        let stopping = stop.clone();
        let (finished, completion) = tokio::sync::oneshot::channel::<()>();
        let task = tokio::spawn(async move {
            let _finished = finished;
            stopping.cancelled().await;
            std::future::pending::<Phase>().await
        });
        let claim = held_task(task, stop, Phase::Serving);
        let gate = claim.gate.clone();
        let mut ownership = crate::EmbeddedOwnership { claim, gate };
        assert!(
            tokio::time::timeout(StdDuration::from_secs(1), ownership.claim.stop_and_wait())
                .await
                .is_err()
        );
        assert!(ownership.claim.task.is_some());
        drop(ownership);
        assert!(completion.await.is_err());
    }

    #[tokio::test(start_paused = true)]
    async fn stopping_reports_the_shared_tasks_final_phase() {
        for phase in [Phase::Released, Phase::Abandoned, Phase::Lost(Loss::Fenced)] {
            let stop = CancellationToken::new();
            let stopping = stop.clone();
            let task = tokio::spawn(async move {
                stopping.cancelled().await;
                phase
            });
            let mut claim = held_task(task, stop, Phase::Serving);
            assert_eq!(claim.stop_and_wait().await.unwrap(), phase);
            assert!(claim.task.is_none());
        }
    }

    fn open_gate() -> OwnershipAdmissionGate {
        OwnershipAdmissionGate::new(OwnershipAdmissionState::Open)
    }

    #[tokio::test(start_paused = true)]
    async fn a_statement_in_flight_holds_the_claim() {
        let (row, gate) = (TestRow::default(), open_gate());
        let mut claim = row.claim(&gate);
        let statement = gate.admit().expect("the node is serving");
        let began = tokio::time::Instant::now();
        let ending = async {
            tokio::time::sleep(StdDuration::from_secs(20)).await;
            assert!(gate.admit().is_err(), "a stopping node begins no statement");
            assert!(row.attempts_since(began).is_empty());
            drop(statement);
        };
        let (phase, ()) = tokio::join!(claim.stop_and_wait(), ending);

        assert_eq!(phase.expect("the task ends"), Phase::Released);
        assert_eq!(row.attempts_since(began), [StdDuration::from_secs(20)]);
    }

    #[tokio::test(start_paused = true)]
    async fn a_statement_that_never_ends_leaves_the_claim() {
        let (row, gate) = (TestRow::default(), open_gate());
        let mut claim = row.claim(&gate);
        let _statement = gate.admit().expect("the node is serving");
        let began = tokio::time::Instant::now();

        let phase = claim.stop_and_wait().await.expect("the task ends");
        assert_eq!(phase, Phase::Abandoned);
        assert_eq!(began.elapsed(), RELEASE_DRAIN_TIMEOUT);
        assert!(row.attempts_since(began).is_empty());
    }

    #[tokio::test(start_paused = true)]
    async fn a_release_is_repeated_after_a_conflict() {
        let row = TestRow::failing([Failure::Conflict; 3]);
        let mut claim = row.claim(&open_gate());
        let began = tokio::time::Instant::now();

        let phase = claim.stop_and_wait().await.expect("the task ends");
        assert_eq!(phase, Phase::Released);
        assert_eq!(row.attempts_since(began), [StdDuration::ZERO; 4]);
        assert_eq!(row.events(), ["release"]);
    }

    #[tokio::test(start_paused = true)]
    async fn a_release_with_an_unknown_answer_counts() {
        let row = TestRow::failing([Failure::AnswerLost]);
        let mut claim = row.claim(&open_gate());
        let lost = CancellationToken::new();
        claim.drain_on_loss(lost.clone());
        let began = tokio::time::Instant::now();

        let phase = claim.stop_and_wait().await.expect("the task ends");
        assert_eq!(phase, Phase::Released);
        assert!(!lost.is_cancelled());
        assert_eq!(
            row.attempts_since(began),
            [StdDuration::ZERO, RELEASE_RETRY_INTERVAL]
        );
    }

    /// An attempt that lost to another transaction committed nothing, so it
    /// doesn't explain why the row is gone.
    #[tokio::test(start_paused = true)]
    async fn a_release_after_a_conflict_still_finds_a_loss() {
        let row = TestRow::failing([Failure::Conflict]);
        let mut claim = row.claim(&open_gate());
        row.give_away();

        let phase = claim.stop_and_wait().await.expect("the task ends");
        assert_eq!(phase, Phase::Lost(Loss::Fenced));
    }

    #[tokio::test(start_paused = true)]
    async fn a_renewal_during_release_allows_a_try_after_the_old_deadline() {
        let row = TestRow::failing([Failure::Unreachable; 128]);
        let mut claim = row.claim(&open_gate());
        let began = tokio::time::Instant::now();
        tokio::time::advance(StdDuration::from_secs(10)).await;
        assert_eq!(claim.stop_and_wait().await.unwrap(), Phase::Released);
        assert_eq!(began.elapsed(), StdDuration::from_secs(42));
        assert!(row.renewals_since(began).iter().any(|at| *at < ADMISSION));
        assert!(row.attempts_since(began).last().unwrap() > &ADMISSION);
    }

    #[tokio::test(start_paused = true)]
    async fn a_release_gives_up_at_the_deadline() {
        let row = TestRow::unreachable();
        let mut claim = row.claim(&open_gate());
        let began = tokio::time::Instant::now();

        let phase = claim.stop_and_wait().await.expect("the task ends");
        assert_eq!(phase, Phase::Abandoned);
        assert_eq!(began.elapsed(), ADMISSION);
        let attempts = row.attempts_since(began);
        assert_eq!(attempts.len(), 160, "{attempts:?}");
        assert!(
            attempts
                .windows(2)
                .all(|two| two[1] - two[0] == RELEASE_RETRY_INTERVAL)
        );
        // The claim is still held meanwhile, and the renewal doesn't add time.
        assert_eq!(row.renewals_since(began), [StdDuration::from_secs(20)]);
    }

    /// A renewal finds no row once the claim has expired, also when no release
    /// has reached the store.
    #[tokio::test(start_paused = true)]
    async fn a_renewal_doesnt_settle_a_release() {
        let rows = [
            (TestRow::unreachable(), Phase::Abandoned, &[][..]),
            // The first release that gets through comes after the renewal.
            (
                TestRow::failing([Failure::Unreachable; 100]),
                Phase::Released,
                &["release"][..],
            ),
        ];
        for (row, expected, events) in rows {
            row.expire();
            let mut claim = row.claim(&open_gate());
            let began = tokio::time::Instant::now();
            let phase = claim.stop_and_wait().await.expect("the task ends");
            assert_eq!(phase, expected);
            assert_eq!(row.events(), events);
            assert_eq!(
                row.renewals_since(began)[..2],
                [20, 22].map(StdDuration::from_secs)
            );
        }
    }

    #[tokio::test(start_paused = true)]
    async fn loss_before_stack_wiring_is_observed() {
        let task = tokio::spawn(std::future::pending());
        let mut claim = held_task(
            task,
            CancellationToken::new(),
            Phase::Lost(Loss::Unconfirmed),
        );
        let stack = CancellationToken::new();
        claim.drain_on_loss(stack.clone());
        assert!(stack.is_cancelled());
        assert_eq!(claim.lost().await, Loss::Unconfirmed);
        claim.abandon();
    }

    #[test]
    fn the_claim_is_named_and_owned_as_the_design_gives() {
        assert_eq!(TOKEIRAD_OWNER, "tokeirad-owner");
        assert_eq!(
            cluster_identity(),
            ControlLeaseClusterIdentity {
                cluster_id: "tokeirad".to_owned(),
                cluster_arn: "tokeirad".to_owned(),
            }
        );
        let owner = new_owner_id();
        assert!(owner.starts_with("tokeirad-"), "{owner}");
        assert_ne!(owner, new_owner_id(), "each process is its own owner");
        assert_eq!(
            StdDuration::try_from(OWNER_LEASE_DURATION + OWNER_RENEW_INTERVAL).unwrap(),
            ACQUIRE_WINDOW,
            "a node tries for one hold and one renewal interval"
        );
        assert_eq!(
            StdDuration::try_from(OWNER_LEASE_DURATION).unwrap(),
            HOLD,
            "the embedded engine's hold"
        );
        assert_eq!(
            StdDuration::try_from(OWNER_LEASE_DURATION - OWNER_ADMISSION_MARGIN).unwrap(),
            ADMISSION
        );
        assert_eq!(
            StdDuration::try_from(tokeira_storage::dsql::EXPIRED_TAKEOVER_QUIESCENCE).unwrap(),
            QUIESCENCE
        );
    }

    #[test]
    fn the_refusal_names_the_holder_the_expiry_and_what_to_do() {
        let expires_at = time::macros::datetime!(2030-01-02 03:04:05 UTC);
        let message = format!("{:#}", refusal("tokeirad-holder", expires_at));
        assert!(message.contains("tokeirad refuses to start"), "{message}");
        assert!(message.contains("tokeirad-holder"), "{message}");
        assert!(message.contains(&expires_at.to_string()), "{message}");
        assert!(message.contains("stop that node first"), "{message}");
        assert!(message.contains("runtime.successor = true"), "{message}");
    }

    /// A claim's state when a node starts, on one clock shared with the
    /// database's: `expires_at` is the hold's expiry in milliseconds.
    #[derive(Clone, Debug)]
    enum ClaimState {
        NoRow,
        Released,
        Live { expires_at: u64, renewed: bool },
        Expired,
    }

    fn claim_state() -> impl Strategy<Value = ClaimState> {
        prop_oneof![
            Just(ClaimState::NoRow),
            Just(ClaimState::Released),
            (1u64..=200_000, any::<bool>()).prop_map(|(expires_at, renewed)| ClaimState::Live {
                expires_at,
                renewed
            }),
            Just(ClaimState::Expired),
        ]
    }

    /// One attempt against the fake claim at `now` milliseconds, confirmed
    /// `reply` milliseconds later.
    fn attempt(state: &ClaimState, base: Instant, now: u64, reply: u64) -> Attempt {
        let holder_expiry = match state {
            ClaimState::Live { renewed: true, .. } => Some(u64::MAX),
            ClaimState::Live {
                expires_at,
                renewed: false,
            } => Some(*expires_at),
            ClaimState::NoRow | ClaimState::Released | ClaimState::Expired => None,
        };
        match holder_expiry {
            Some(expires_at) if expires_at > now => Attempt::Busy {
                owner_id: "tokeirad-holder".to_owned(),
                expires_at: OffsetDateTime::UNIX_EPOCH,
            },
            _ => {
                let expired = matches!(state, ClaimState::Expired | ClaimState::Live { .. });
                Attempt::Acquired {
                    quiescence_deadline: expired.then(|| at(base, now + reply) + QUIESCENCE),
                }
            }
        }
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(256))]

        // Feature: single-node-claim, Property 1: A start follows the claim
        #[test]
        fn a_start_follows_the_claim(
            state in claim_state(),
            reply in 0u64..=2_000,
            work in 0u64..=500,
        ) {
            let base = Instant::now();
            let mut now = 0u64;
            let mut attempts = Vec::new();
            let step = loop {
                attempts.push(now);
                let step = after_attempt(at(base, 0), at(base, now), attempt(&state, base, now, reply));
                match step {
                    AcquireStep::RetryAt(next) => {
                        let next = u64::try_from(next.duration_since(base).as_millis()).unwrap();
                        prop_assert_eq!(next, now + 5_000, "a busy claim is tried again 5 s later");
                        // An attempt takes `work`, which never moves the next one later.
                        prop_assert!(next >= now + work.min(5_000));
                        now = next;
                    }
                    step => break step,
                }
            };
            // The hold an acquisition starts with admits work only once any
            // quiescence has passed.
            let quiescence = match &step {
                AcquireStep::QuiesceUntil(deadline) => Some(*deadline),
                _ => None,
            };
            if matches!(step, AcquireStep::Serve | AcquireStep::QuiesceUntil(_)) {
                let taken_at = attempts.last().copied().unwrap() + reply;
                let hold = Hold::acquired(at(base, taken_at) + ADMISSION, quiescence);
                prop_assert_eq!(hold.gate_open(), quiescence.is_none());
            }
            match &state {
                ClaimState::NoRow | ClaimState::Released => {
                    prop_assert_eq!(step, AcquireStep::Serve);
                    prop_assert_eq!(attempts.len(), 1, "a free claim is taken at once");
                }
                ClaimState::Expired => {
                    prop_assert_eq!(step, AcquireStep::QuiesceUntil(at(base, reply) + QUIESCENCE));
                }
                ClaimState::Live { renewed: true, .. } => {
                    prop_assert!(matches!(step, AcquireStep::Refuse { .. }), "{:?}", step);
                    prop_assert_eq!(*attempts.last().unwrap(), 80_000, "the node tries for 80 s");
                    prop_assert_eq!(attempts.len(), 17);
                }
                ClaimState::Live { expires_at, renewed: false } => {
                    if *expires_at <= 80_000 {
                        let taken_at = attempts.last().copied().unwrap();
                        prop_assert!(taken_at >= *expires_at, "taken only once the hold expired");
                        prop_assert!(taken_at < expires_at + 5_000, "taken at the first attempt after");
                        prop_assert_eq!(
                            step,
                            AcquireStep::QuiesceUntil(at(base, taken_at + reply) + QUIESCENCE),
                            "an expired hold is waited out"
                        );
                    } else {
                        prop_assert!(matches!(step, AcquireStep::Refuse { .. }), "{:?}", step);
                        prop_assert_eq!(*attempts.last().unwrap(), 80_000);
                    }
                }
            }
        }
    }

    /// One renewal's outcome in a generated history.
    #[derive(Clone, Copy, Debug)]
    enum Renewal {
        Confirmed { after: u64, round_trip: u64 },
        Failed { after: u64 },
        Fenced { after: u64 },
    }

    fn renewal() -> impl Strategy<Value = Renewal> {
        prop_oneof![
            6 => (1u64..=25_000, 0u64..=15_000)
                .prop_map(|(after, round_trip)| Renewal::Confirmed { after, round_trip }),
            3 => (1u64..=25_000).prop_map(|after| Renewal::Failed { after }),
            1 => (1u64..=25_000).prop_map(|after| Renewal::Fenced { after }),
        ]
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(512))]

        // Feature: single-node-claim, Property 3: A lost claim stops the node
        #[test]
        fn a_lost_claim_stops_the_node(
            quiescing in any::<bool>(),
            renewals in proptest::collection::vec(renewal(), 0..40),
        ) {
            let base = Instant::now();
            let mut hold = Hold::acquired(
                at(base, 40_000),
                quiescing.then(|| at(base, 300_000)),
            );
            let mut gate_open = hold.gate_open();
            let mut last_confirmed = 0u64;
            let mut lost_at = None::<u64>;
            let mut now = 0u64;
            for renewal in renewals {
                let (after, outcome) = match renewal {
                    Renewal::Confirmed { after, round_trip } => (after, Some(Ok(round_trip))),
                    Renewal::Failed { after } => (after, None),
                    Renewal::Fenced { after } => (after, Some(Err(()))),
                };
                // Time passes in ticks of a second, as the task wakes.
                let target = now + after;
                while now < target {
                    now = (now + 1_000).min(target);
                    match hold.tick(at(base, now)) {
                        GateEffect::Open => gate_open = true,
                        GateEffect::Close | GateEffect::Fence => gate_open = false,
                        GateEffect::None => {}
                    }
                    if lost_at.is_none() && now >= last_confirmed + 40_000 {
                        lost_at = Some(now);
                    }
                }
                if !hold.renewing() {
                    continue;
                }
                match outcome {
                    Some(Ok(round_trip)) => {
                        let confirmed = now + round_trip;
                        let effect = hold.renewed(at(base, confirmed), at(base, confirmed + 40_000));
                        now = confirmed;
                        match effect {
                            GateEffect::Open => gate_open = true,
                            GateEffect::Close | GateEffect::Fence => gate_open = false,
                            GateEffect::None => {}
                        }
                        if lost_at.is_none() && confirmed >= last_confirmed + 40_000 {
                            lost_at = Some(confirmed);
                        } else if lost_at.is_none() {
                            last_confirmed = confirmed;
                        }
                    }
                    Some(Err(())) => {
                        if hold.renewal_fenced() == GateEffect::Fence {
                            gate_open = false;
                        }
                        lost_at.get_or_insert(now);
                    }
                    None => {}
                }
                if let Some(lost) = lost_at {
                    prop_assert!(!gate_open, "the gate admits nothing once the claim is lost at {lost}");
                    prop_assert!(matches!(hold.phase(), Phase::Lost(_)), "{:?}", hold.phase());
                    prop_assert!(!hold.renewing(), "a lost claim is not renewed again");
                    prop_assert_eq!(hold.stop(at(base, now)), StopStep::Nothing, "and never released");
                } else {
                    prop_assert!(hold.renewing());
                    let quiescence_passed = !quiescing || now >= 300_000;
                    if quiescence_passed {
                        let _ = hold.tick(at(base, now));
                        prop_assert!(hold.gate_open(), "a confirmed claim keeps the gate open");
                    } else {
                        prop_assert!(!hold.gate_open(), "the gate stays shut during the quiescence");
                    }
                }
            }
        }
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(512))]

        // Feature: single-node-claim, Property 4: A release never shortens a wait
        #[test]
        fn a_release_never_shortens_a_wait(
            quiescing in any::<bool>(),
            stop_at in 0u64..=600_000,
            drain in 0u64..=40_000,
            returned in any::<bool>(),
        ) {
            let base = Instant::now();
            let mut hold = Hold::acquired(
                at(base, 40_000),
                quiescing.then(|| at(base, 300_000)),
            );
            // Renewals confirm every 20 s until the node stops.
            let mut now = 0;
            let mut gate_opened = !quiescing;
            while now + 20_000 <= stop_at {
                now += 20_000;
                if hold.renewed(at(base, now), at(base, now + 40_000)) == GateEffect::Open {
                    gate_opened = true;
                }
            }
            if hold.tick(at(base, stop_at)) == GateEffect::Open {
                gate_opened = true;
            }
            let step = hold.stop(at(base, stop_at));
            let quiescence_running = quiescing && stop_at < 300_000;
            if quiescence_running {
                prop_assert_eq!(step, StopStep::Abandon, "a running quiescence leaves the claim to expire");
                prop_assert_eq!(hold.phase(), Phase::Abandoned);
                prop_assert!(!gate_opened);
                prop_assert_eq!(hold.drained(at(base, stop_at + drain), returned), ReleaseStep::Nothing);
                return Ok(());
            }
            prop_assert_eq!(step, StopStep::Drain);
            prop_assert!(!hold.gate_open(), "the gate closes before the drain");
            // The drain ends at its timeout unless everything returned sooner,
            // with renewals continuing meanwhile.
            let ended = stop_at + drain.min(30_000);
            let mut renewed_until = now;
            while renewed_until + 20_000 <= ended {
                renewed_until += 20_000;
                let _ = hold.renewed(at(base, renewed_until), at(base, renewed_until + 40_000));
            }
            let all_returned = returned && drain <= 30_000;
            let release = hold.drained(at(base, ended), all_returned);
            if all_returned {
                prop_assert_eq!(release, ReleaseStep::Release, "a drained node releases");
            } else {
                prop_assert_eq!(release, ReleaseStep::Abandon, "work still out leaves the claim to expire");
                prop_assert_eq!(hold.phase(), Phase::Abandoned);
            }
        }
    }

    /// A node's run in the two-node schedule.
    #[derive(Clone, Copy, Debug)]
    struct Run {
        start: u64,
        end: RunEnd,
    }

    #[derive(Clone, Copy, Debug)]
    enum RunEnd {
        Crash(u64),
        Shutdown(u64),
        Never,
    }

    /// What one node does in the two-node schedule, in milliseconds of true
    /// time. Its requests take up to `outbound` to reach the database and up
    /// to `inbound` to come back, and its clock runs `drift_ppm` fast or slow.
    #[derive(Clone, Debug)]
    struct NodeScript {
        runs: Vec<Run>,
        partitions: Vec<(u64, u64)>,
        outbound: u64,
        inbound: u64,
        drift_ppm: i64,
        seed: u64,
    }

    fn node_script(
        first_start: std::ops::RangeInclusive<u64>,
    ) -> impl Strategy<Value = NodeScript> {
        let run_end = prop_oneof![
            (1_000u64..=600_000).prop_map(RunEnd::Crash),
            (1_000u64..=600_000).prop_map(RunEnd::Shutdown),
            Just(RunEnd::Never),
        ];
        (
            first_start,
            run_end.clone(),
            proptest::option::of((0u64..=400_000, run_end)),
            proptest::collection::vec((0u64..=1_200_000, 1_000u64..=90_000), 0..=2),
            1u64..=70,
            1u64..=70,
            -5_000i64..=5_000,
            any::<u64>(),
        )
            .prop_map(
                |(start, end, second, partitions, outbound, inbound, drift_ppm, seed)| {
                    let mut runs = vec![Run { start, end }];
                    if let Some((gap, second_end)) = second {
                        match end {
                            RunEnd::Crash(after) | RunEnd::Shutdown(after) => runs.push(Run {
                                start: start + after + gap,
                                end: second_end,
                            }),
                            RunEnd::Never => {}
                        }
                    }
                    NodeScript {
                        runs,
                        partitions: partitions
                            .into_iter()
                            .map(|(from, length)| (from, from + length))
                            .collect(),
                        // From a tenth of a second to 7 s each way, so that a
                        // round trip and the drift stay within the margin.
                        outbound: outbound * 100,
                        inbound: inbound * 100,
                        drift_ppm,
                        seed,
                    }
                },
            )
    }

    #[derive(Clone, Copy, Debug, PartialEq, Eq)]
    enum Request {
        Acquire,
        Renew,
        Release,
    }

    #[derive(Clone, Copy, Debug)]
    enum Answer {
        Busy,
        Acquired { clean: bool, fence: u64 },
        Renewed,
        Released,
        Fenced,
    }

    #[derive(Clone, Copy, Debug)]
    struct InFlight {
        request: Request,
        arrives: Option<u64>,
        replies: u64,
        answer: Option<Answer>,
    }

    #[derive(Debug, Default)]
    enum NodeState {
        #[default]
        Idle,
        Acquiring {
            first: u64,
            next: u64,
        },
        Holding {
            hold: Hold,
            fence: u64,
            next_renewal: u64,
            takeover_at: Option<u64>,
            stopped: bool,
        },
        Done,
    }

    #[derive(Debug)]
    struct SimNode {
        script: NodeScript,
        run: usize,
        state: NodeState,
        in_flight: Option<InFlight>,
        open_since: Option<u64>,
        rng: u64,
    }

    /// Two nodes on one claim, with the database's semantics of
    /// `ConnectionControlLeaseRepository` on one true clock.
    #[derive(Debug)]
    struct Sim {
        base: Instant,
        owner: Option<(usize, usize)>,
        fence: u64,
        expires_at: u64,
        nodes: Vec<SimNode>,
        /// When any gate last closed, in true time.
        last_closed: Option<u64>,
    }

    impl Sim {
        fn new(a: NodeScript, b: NodeScript) -> Self {
            Self {
                base: Instant::now(),
                owner: None,
                fence: 0,
                expires_at: 0,
                nodes: [a, b]
                    .into_iter()
                    .map(|script| SimNode {
                        rng: script.seed,
                        script,
                        run: 0,
                        state: NodeState::Idle,
                        in_flight: None,
                        open_since: None,
                    })
                    .collect(),
                last_closed: None,
            }
        }

        /// Run 25 minutes of true time in steps of 100 ms, with at most one gate
        /// open at every step.
        fn run(&mut self) -> Result<(), TestCaseError> {
            let mut now = 0u64;
            while now <= 1_500_000 {
                self.step_node(0, now)?;
                self.step_node(1, now)?;
                prop_assert!(
                    !(self.nodes[0].open_since.is_some() && self.nodes[1].open_since.is_some()),
                    "both gates are open at {}",
                    now
                );
                now += 100;
            }
            Ok(())
        }

        fn local(&self, index: usize, now: u64) -> u64 {
            let drift =
                i128::from(now) * i128::from(self.nodes[index].script.drift_ppm) / 1_000_000;
            u64::try_from(i128::from(now) + drift).unwrap()
        }

        fn local_instant(&self, index: usize, now: u64) -> Instant {
            at(self.base, self.local(index, now))
        }

        fn partitioned(&self, index: usize, now: u64) -> bool {
            self.nodes[index]
                .script
                .partitions
                .iter()
                .any(|(from, to)| (*from..*to).contains(&now))
        }

        /// A delay from one step to `bound`, so that a request sent on one step
        /// arrives on a later one.
        fn delay(&mut self, index: usize, bound: u64) -> u64 {
            let node = &mut self.nodes[index];
            node.rng = node
                .rng
                .wrapping_mul(6_364_136_223_846_793_005)
                .wrapping_add(1_442_695_040_888_963_407);
            (node.rng >> 33) % (bound / 100) * 100 + 100
        }

        fn close_gate(&mut self, index: usize, now: u64) {
            if self.nodes[index].open_since.take().is_some() {
                self.last_closed = Some(now);
            }
        }

        fn open_gate(
            &mut self,
            index: usize,
            now: u64,
            takeover_at: Option<u64>,
        ) -> Result<(), TestCaseError> {
            // Every close counts, one after the takeover included: a holder whose local
            // deadline outlives the database's expiry closes late, and that is the
            // close the quiescence guards against.
            if let (Some(acquired_at), Some(closed)) = (takeover_at, self.last_closed) {
                prop_assert!(
                    now >= closed + 300_000,
                    "after an expired takeover at {}, a gate opened at {}, within 5 minutes of a close at {}",
                    acquired_at,
                    now,
                    closed
                );
            }
            self.nodes[index].open_since = Some(now);
            Ok(())
        }

        fn apply(
            &mut self,
            index: usize,
            now: u64,
            effect: GateEffect,
            takeover_at: Option<u64>,
        ) -> Result<(), TestCaseError> {
            match effect {
                GateEffect::None => Ok(()),
                GateEffect::Open => self.open_gate(index, now, takeover_at),
                GateEffect::Close | GateEffect::Fence => {
                    self.close_gate(index, now);
                    Ok(())
                }
            }
        }

        fn database(&mut self, index: usize, request: Request, now: u64) -> Answer {
            let me = (index, self.nodes[index].run);
            let fence = match self.nodes[index].state {
                NodeState::Holding { fence, .. } => Some(fence),
                _ => None,
            };
            match request {
                Request::Acquire => {
                    if self.owner.is_some() && self.expires_at > now {
                        Answer::Busy
                    } else {
                        let clean = self.owner.is_none();
                        self.fence += 1;
                        self.owner = Some(me);
                        self.expires_at = now + 60_000;
                        Answer::Acquired {
                            clean,
                            fence: self.fence,
                        }
                    }
                }
                Request::Renew => {
                    if self.owner == Some(me) && fence == Some(self.fence) && self.expires_at > now
                    {
                        self.expires_at = now + 60_000;
                        Answer::Renewed
                    } else {
                        Answer::Fenced
                    }
                }
                Request::Release => {
                    if self.owner == Some(me) && fence == Some(self.fence) {
                        self.owner = None;
                        self.expires_at = now;
                        Answer::Released
                    } else {
                        Answer::Fenced
                    }
                }
            }
        }

        fn reply(
            &mut self,
            index: usize,
            now: u64,
            request: Request,
            answer: Option<Answer>,
        ) -> Result<(), TestCaseError> {
            let local_now = self.local_instant(index, now);
            let local_ms = self.local(index, now);
            let mut state = std::mem::take(&mut self.nodes[index].state);
            match (&mut state, request) {
                (NodeState::Acquiring { first, next }, Request::Acquire) => {
                    let attempt = match answer {
                        Some(Answer::Acquired { clean, .. }) => Attempt::Acquired {
                            quiescence_deadline: (!clean).then(|| local_now + QUIESCENCE),
                        },
                        _ => Attempt::Busy {
                            owner_id: String::new(),
                            expires_at: OffsetDateTime::UNIX_EPOCH,
                        },
                    };
                    match after_attempt(at(self.base, *first), at(self.base, *next), attempt) {
                        AcquireStep::RetryAt(retry) => {
                            *next =
                                u64::try_from(retry.duration_since(self.base).as_millis()).unwrap();
                        }
                        AcquireStep::Refuse { .. } => state = NodeState::Done,
                        step @ (AcquireStep::Serve | AcquireStep::QuiesceUntil(_)) => {
                            let Some(Answer::Acquired { clean, fence }) = answer else {
                                return Err(TestCaseError::fail("acquired without an acquisition"));
                            };
                            // As `acquire` does, the hold follows the decision.
                            let quiescence = match step {
                                AcquireStep::QuiesceUntil(deadline) => Some(deadline),
                                _ => None,
                            };
                            let hold = Hold::acquired(local_now + ADMISSION, quiescence);
                            let takeover_at = (!clean).then_some(now);
                            if hold.gate_open() {
                                self.open_gate(index, now, takeover_at)?;
                            }
                            state = NodeState::Holding {
                                hold,
                                fence,
                                next_renewal: local_ms + 20_000,
                                takeover_at,
                                stopped: false,
                            };
                        }
                    }
                }
                (
                    NodeState::Holding {
                        hold,
                        next_renewal,
                        takeover_at,
                        ..
                    },
                    Request::Renew,
                ) => {
                    let effect = match answer {
                        Some(Answer::Renewed) => {
                            *next_renewal = local_ms + 20_000;
                            hold.renewed(local_now, local_now + ADMISSION)
                        }
                        answer => {
                            *next_renewal = local_ms + 2_000;
                            match answer {
                                Some(Answer::Fenced) => hold.renewal_fenced(),
                                _ => GateEffect::None,
                            }
                        }
                    };
                    let takeover_at = *takeover_at;
                    self.apply(index, now, effect, takeover_at)?;
                }
                (NodeState::Holding { hold, .. }, Request::Release) => match answer {
                    Some(Answer::Released) => hold.released(),
                    Some(Answer::Fenced) => {
                        let _ = hold.fenced();
                    }
                    _ => hold.release_unanswered(local_now),
                },
                _ => {}
            }
            // However a node learns it, by its release's answer or by finding its
            // row gone after an answer that was lost, it says so only of a claim
            // that isn't its own any more.
            if let NodeState::Holding { hold, .. } = &state
                && hold.phase() == Phase::Released
            {
                prop_assert_ne!(self.owner, Some((index, self.nodes[index].run)));
            }
            self.nodes[index].state = state;
            Ok(())
        }

        fn step_node(&mut self, index: usize, now: u64) -> Result<(), TestCaseError> {
            let Some(run) = self.nodes[index]
                .script
                .runs
                .get(self.nodes[index].run)
                .copied()
            else {
                return Ok(());
            };
            if matches!(self.nodes[index].state, NodeState::Idle) {
                if now < run.start {
                    return Ok(());
                }
                let first = self.local(index, now);
                self.nodes[index].state = NodeState::Acquiring { first, next: first };
            }
            let crashed = matches!(run.end, RunEnd::Crash(after) if now >= run.start + after);
            let stopping = matches!(run.end, RunEnd::Shutdown(after) if now >= run.start + after);
            if crashed && !matches!(self.nodes[index].state, NodeState::Done) {
                // A crashed process admits nothing more and releases nothing.
                self.close_gate(index, now);
                self.nodes[index].state = NodeState::Done;
                self.nodes[index].in_flight = None;
            }
            if let Some(flight) = self.nodes[index].in_flight
                && flight.arrives == Some(now)
            {
                let answer = self.database(index, flight.request, now);
                if let Some(flight) = self.nodes[index].in_flight.as_mut() {
                    flight.answer = Some(answer);
                }
            }
            if let Some(flight) = self.nodes[index].in_flight
                && flight.replies == now
            {
                self.nodes[index].in_flight = None;
                let answer = if self.partitioned(index, now) {
                    None
                } else {
                    flight.answer
                };
                self.reply(index, now, flight.request, answer)?;
            }
            self.advance(index, now, stopping)?;
            if matches!(self.nodes[index].state, NodeState::Done)
                && self.nodes[index].in_flight.is_none()
            {
                self.close_gate(index, now);
                self.nodes[index].run += 1;
                self.nodes[index].state = NodeState::Idle;
            }
            Ok(())
        }

        /// Tick, stop when scripted, and send the next request.
        fn advance(&mut self, index: usize, now: u64, stopping: bool) -> Result<(), TestCaseError> {
            let local_now = self.local_instant(index, now);
            let local_ms = self.local(index, now);
            let idle = self.nodes[index].in_flight.is_none();
            let mut state = std::mem::take(&mut self.nodes[index].state);
            let mut request = None;
            match &mut state {
                NodeState::Acquiring { next, .. } => {
                    if stopping {
                        state = NodeState::Done;
                    } else if idle && local_ms >= *next {
                        request = Some(Request::Acquire);
                    }
                }
                NodeState::Holding {
                    hold,
                    next_renewal,
                    takeover_at,
                    stopped,
                    ..
                } => {
                    let effect = hold.tick(local_now);
                    let takeover = *takeover_at;
                    self.apply(index, now, effect, takeover)?;
                    if stopping && !*stopped {
                        *stopped = true;
                        if hold.stop(local_now) == StopStep::Drain {
                            self.close_gate(index, now);
                        }
                    }
                    if hold.phase() == Phase::Draining && idle && hold.next_release().is_none() {
                        // Admitted work drains at once; the release follows.
                        let _ = hold.drained(local_now, true);
                    }
                    if idle && hold.next_release().is_some_and(|at| at <= local_now) {
                        request = Some(Request::Release);
                    } else if hold.renewing() && idle && local_ms >= *next_renewal {
                        request = Some(Request::Renew);
                    }
                    if !hold.renewing() && idle && request.is_none() {
                        self.close_gate(index, now);
                        state = NodeState::Done;
                    }
                }
                NodeState::Idle | NodeState::Done => {}
            }
            self.nodes[index].state = state;
            if let Some(request) = request {
                let partitioned = self.partitioned(index, now);
                let outbound = self.nodes[index].script.outbound;
                let inbound = self.nodes[index].script.inbound;
                let there = self.delay(index, outbound);
                let back = self.delay(index, inbound);
                self.nodes[index].in_flight = Some(InFlight {
                    request,
                    arrives: (!partitioned).then_some(now + there),
                    // A lost request fails after five seconds.
                    replies: if partitioned {
                        now + 5_000
                    } else {
                        now + there + back
                    },
                    answer: None,
                });
            }
            Ok(())
        }
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(96))]

        // Feature: single-node-claim, Property 2: One node admits work at a time
        #[test]
        fn one_node_admits_work_at_a_time(
            a in node_script(0..=30_000),
            b in node_script(0..=600_000),
        ) {
            Sim::new(a, b).run()?;
        }
    }

    /// Property 2's quiescence check on a schedule the generator reaches only
    /// now and then: the holder is cut off from the database but keeps running,
    /// and the other node is retrying when the hold expires. The holder closes
    /// its gate at its admission deadline, before the hold expires, so the
    /// taker's quiescence outlasts that close.
    #[test]
    fn a_cut_off_holder_closes_before_its_claim_is_taken() {
        let script = |start, partitions| NodeScript {
            runs: vec![Run {
                start,
                end: RunEnd::Never,
            }],
            partitions,
            outbound: 100,
            inbound: 100,
            drift_ppm: 0,
            seed: 0,
        };
        let mut sim = Sim::new(
            script(0, vec![(100_000, 190_000)]),
            script(120_000, Vec::new()),
        );
        sim.run().unwrap();
        assert!(
            matches!(
                sim.nodes[1].state,
                NodeState::Holding {
                    takeover_at: Some(_),
                    ..
                }
            ) && sim.nodes[1].open_since.is_some(),
            "the second node takes the expired claim and opens its gate: {:?}",
            sim.nodes[1]
        );
    }
}
