//! A process that waits until the one before it has stopped.
//!
//! An operator who replaces a process that runs alone wants the new one ready
//! before the old one stops, because nothing answers in between. A process that
//! is started as a successor (`[runtime] successor`) connects and prepares the
//! schema while the old one serves. Then it waits, for as long as it takes, and
//! takes the cluster's claim as soon as nobody holds it. It can ask the
//! older holder it found when prepared to hand over. The request is only a
//! signal. It grants no right to serve.
//!
//! It watches with a look, which is one read without a lock and decides nothing
//! ([`until_free`]). Only an attempt takes the claim. An attempt writes to the
//! claim's row, so four a second would run into the holder's own renewals.
//!
//! An embedded engine of 0.9.1 looks only at its own claim, and can take it while
//! this process builds. This process then can't record its migrations. Holding on
//! to its own claim meanwhile would lock out whoever comes next, so it ends what
//! it has built, gives its claim back, and waits again ([`build_in_turn`]).
//!
//! It does the same when it loses its claim, or the store fails, before it
//! serves. The operator has stopped the old process by then, on this one's word.
//! If this one ended as well, nothing would be left that serves the cluster as
//! soon as the store is back.
//!
//! Its address answers all the while ([`crate::stand_in`]), and it reports itself
//! ready: many platforms stop the old process only then.

use std::{
    collections::BTreeSet,
    pin::Pin,
    time::{Duration, Instant as StdInstant},
};

use anyhow::{Context, Result, anyhow};
use tokeira_storage::dsql::{
    ClaimsLook, ControlLeaseError, EXPIRED_TAKEOVER_QUIESCENCE, SchemaCompatibilityError,
    is_store_fault,
};
use tokio::time::Instant;
use tracing::{info, warn};

use crate::{
    EmbeddedEngineStartError,
    alone::{AloneStart, error_text, tell_once},
    node_claim::{Attempt, Loss, NodeClaim, Phase, clear_up_at_stop},
    release_node_claim_after_failed_start,
    start_stop::{StoppedDuringStart, before_stop},
};

/// Allow the prepared successor ten seconds after release to take either
/// claim. With no holder then the process restores service itself.
pub(crate) const TAKE_BACK_AFTER: Duration = Duration::from_secs(10);

/// How often a successor looks whether the claim is free. The gap of an upgrade
/// is longer by up to this much, and one read costs the store next to nothing.
pub(crate) const SUCCESSOR_LOOK_INTERVAL: Duration = Duration::from_millis(250);

/// How long one look may take, its wait for a connection included. A connection
/// can fall silent without an error, and a look that waited on it for ever would
/// never see the old process stop.
pub(crate) const LOOK_LIMIT: Duration = Duration::from_secs(5);

// Three opportunities to refresh a request within the store's 15 second
// freshness window. One can conflict with the holder's renewal.
pub(crate) const HANDOVER_REQUEST_INTERVAL: Duration = Duration::from_secs(5);

/// How often the log names the process that is waited for.
const HOLDER_LOG_INTERVAL: Duration = Duration::from_secs(10);

/// How often the log says again that the store fails. The cause can be one that
/// only an operator can end, such as refused credentials.
const FAILURE_LOG_INTERVAL: Duration = Duration::from_secs(60);

/// Look until the claim is worth an attempt, make it, and go on until one takes
/// the claim. Returns `None` if the process is told to stop first.
///
/// Call only after preparation, including the stand-in listener for a server.
/// Otherwise the holder could stop while the successor is still unable to
/// take the claim. `ask` is conditional on the owner read without a lock.
///
/// Neither the time nor the number of attempts has a limit, and an error of the
/// store ends nothing: the old process may serve for days yet, and the store may
/// be away for a while in that time. Two answers can't change by waiting, and end
/// the wait: a later release has written to the store, and the claim belongs to
/// another cluster.
///
/// For an embedded host a second failed take in a row also ends the wait, and
/// the host decides whether to restart the earlier release. The second one is
/// for a take whose answer alone was lost. If the store answers neither, the
/// claim may be this process's and has to expire. That takes up to a minute, and
/// the next owner waits five more.
///
/// The holder can be this process itself: it lost the claim in an earlier turn,
/// or gave it up without an answer to the release. Nobody can stop that holder,
/// and its last transactions may still commit. So this waits as after any holder
/// that is gone, and says until when. An attempt whose answer was lost leaves no
/// such hold: `look` and `attempt` go by one repository, which knows it.
///
/// A look is dropped when the process is told to stop. An attempt isn't, because
/// it may have taken the claim. After either, [`clear_up_at_stop`] gives back what
/// the attempts of this wait took, as far as that can be done, with `give_back`.
/// Then the wait ends as a stop, also if the last attempt's answer would have
/// ended it with an error. The log has that answer, and the next start meets it
/// again.
pub(crate) async fn until_free<T, Asking, Looking, Attempted, GivenBack>(
    start: &AloneStart,
    ask: impl FnMut(&'static str, String) -> Asking,
    look: impl FnMut() -> Looking,
    attempt: impl FnMut(StdInstant) -> Attempted,
    give_back: impl FnOnce(T) -> GivenBack,
) -> Result<Option<T>>
where
    Asking: Future<Output = Result<bool>>,
    Looking: Future<Output = Result<ClaimsLook>>,
    Attempted: Future<Output = Result<(Attempt, Option<T>)>>,
    GivenBack: Future<Output = ()>,
{
    wait_for_claim(start, ask, look, attempt, give_back, || {
        let back = start
            .returning
            .expect("only a returning holder binds during the wait");
        start.listen(back.addr, back.shards)
    })
    .await
}

/// Ends the build like a stop during startup, but leaves the process alive.
/// The observed owner may have beaten the requester to the claim.
#[derive(Debug)]
pub(crate) struct TakenOver(pub(crate) String);

impl std::fmt::Display for TakenOver {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{} has taken over", self.0)
    }
}

impl std::error::Error for TakenOver {}

impl TakenOver {
    /// Once the connections are closed there is no further look, even if
    /// the new holder stops. The supervisor can remove this process safely.
    pub(crate) async fn idle(&self, stop: &tokio_util::sync::CancellationToken) {
        info!("{} has taken over; this process can be removed", self.0);
        stop.cancelled().await;
    }
}

/// The same look and conditional take for a successor and a returning holder.
/// Only the latter delays its listener and retires on seeing another holder.
pub(crate) async fn wait_for_claim<T, Asking, Looking, Attempted, GivenBack, Listening>(
    start: &AloneStart,
    mut ask: impl FnMut(&'static str, String) -> Asking,
    mut look: impl FnMut() -> Looking,
    mut attempt: impl FnMut(StdInstant) -> Attempted,
    give_back: impl FnOnce(T) -> GivenBack,
    mut listen: impl FnMut() -> Listening,
) -> Result<Option<T>>
where
    Asking: Future<Output = Result<bool>>,
    Looking: Future<Output = Result<ClaimsLook>>,
    Attempted: Future<Output = Result<(Attempt, Option<T>)>>,
    GivenBack: Future<Output = ()>,
    Listening: Future<Output = Result<()>>,
{
    let stop = start.stop();
    let mut told = Told::default();
    let mut last_held = None;
    // Only the first successful look of this wait chooses whom to ask. A
    // failed build returns here after giving up its claim and chooses anew.
    // A returning holder never asks anyone to stop. Even the first look
    // can find the process that should serve from now on.
    let mut first_look = start.returning.is_none();
    let mut listening = start.stand_in().is_some();
    let mut handover = None;
    let mut pending = None;
    let mut next_look = Instant::now();
    // Only a stop breaks off, with the attempt that was under way.
    let last = loop {
        let looking = async {
            if next_look > Instant::now() {
                tokio::time::sleep_until(next_look).await;
            }
            let at = Instant::now();
            let result = tokio::time::timeout(LOOK_LIMIT, look())
                .await
                .unwrap_or_else(|_| Err(anyhow!("the store didn't answer within {LOOK_LIMIT:?}")));
            (at, result)
        };
        let (looked_at, looked) = tokio::select! {
            biased;
            () = stop.cancelled() => break None,
            looked = while_asking(&mut pending, looking) => looked,
        };
        next_look = looked_at + SUCCESSOR_LOOK_INTERVAL;
        if first_look && let Ok(look) = &looked {
            first_look = false;
            handover = Handover::for_holder(look, start.owner(), start.release);
        }
        let active = match (&mut handover, &looked) {
            (Some(target), Ok(look)) if target.still_held(look) => Some(target),
            (Some(target), Ok(_)) => {
                // Retain the identity. The same process may take the claim back
                // if no successor follows, and then it needs a fresh request.
                pending = None;
                target.next = Instant::now();
                None
            }
            _ => None,
        };
        let failed = match looked {
            Ok(ClaimsLook::Held {
                claim_name: claim,
                owner_id: owner,
                expires_at,
                ..
            }) => {
                if start.returning.is_some() && owner != start.owner() {
                    return Err(TakenOver(owner).into());
                }
                if owner == start.owner() {
                    // It serves nobody, so its end is no part of the gap.
                    last_held = None;
                    let until = expires_at + EXPIRED_TAKEOVER_QUIESCENCE;
                    start.waits_out_own(claim, until);
                    if told.holder_is_due(claim, &owner) {
                        info!(
                            claim,
                            %until,
                            "this process's own last hold ended without a release; waiting \
                             until its last transactions must have ended"
                        );
                    }
                } else {
                    last_held = Some(Instant::now());
                    start.waits_for(claim, &owner);
                    if let Some(target) = active {
                        let now = Instant::now();
                        if now >= target.next {
                            target.next = now + HANDOVER_REQUEST_INTERVAL;
                            let to_say = told.holder_is_due(claim, &owner);
                            let request = ask(claim, owner.clone());
                            let release = target.release.clone();
                            pending = Some(Box::pin(report_request(
                                request, claim, owner, release, to_say,
                            )));
                        }
                    } else if told.holder_is_due(claim, &owner) {
                        info!(claim, %expires_at, "waiting for {owner} to stop");
                    }
                }
                None
            }
            Ok(ClaimsLook::Free) => {
                if let Some(back) = start.returning {
                    // A look begun before the deadline can be out of date
                    // by the time it answers. Look again before competing.
                    if looked_at < back.released + TAKE_BACK_AFTER {
                        next_look = next_look.min(back.released + TAKE_BACK_AFTER);
                        continue;
                    }
                    if !listening {
                        // Never hold the store without an address. Keep looking
                        // between bind attempts in case a successor has won.
                        let bound = tokio::select! {
                            biased;
                            () = stop.cancelled() => break None,
                            bound = listen() => bound,
                        };
                        match bound {
                            Ok(()) => listening = true,
                            Err(error)
                                if error
                                    .downcast_ref::<std::io::Error>()
                                    .is_some_and(|e| e.kind() == std::io::ErrorKind::AddrInUse) =>
                            {
                                if told.failures.is_due(&error_text(&error)) {
                                    warn!(%error, "the listener address is still in use; checking the claims before trying again");
                                }
                                continue;
                            }
                            Err(error) => return Err(error),
                        }
                    }
                }
                if stop.is_cancelled() {
                    break None;
                }
                let attempted_at = Instant::now();
                let mut attempted = attempt(attempted_at.into_std()).await;
                // The take may have been committed and only its answer lost. An
                // embedded host is told of the failure, and with that the one
                // repository which could take the claim again at once is gone.
                // So ask once more. A server needs no second attempt here. It
                // has the claim again after its next look, or a stop during
                // that look clears up below.
                if start.embedded_successor.is_some()
                    && !stop.is_cancelled()
                    && let Err(error) = &attempted
                    && !is_final(error)
                {
                    warn!(
                        error = claim_error_text(error),
                        "an attempt to take the owner claim failed; trying once more"
                    );
                    attempted = attempt(Instant::now().into_std()).await;
                }
                if stop.is_cancelled() {
                    break Some(attempted);
                }
                match attempted {
                    Ok((_, Some(claim))) => {
                        if let Some(last_held) = last_held {
                            start.noticed_after(attempted_at.saturating_duration_since(last_held));
                        }
                        return Ok(Some(claim));
                    }
                    Ok((Attempt::Busy { owner_id, .. }, None))
                        if start.returning.is_some() && owner_id != start.owner() =>
                    {
                        // This locked answer is sufficient even if the next
                        // look would find the other owner gone again.
                        return Err(TakenOver(owner_id).into());
                    }
                    // Another process was quicker. The next look says which.
                    Ok((_, None)) => None,
                    // An embedded host decides what to do after a failed
                    // take. A failed look above still says nothing about
                    // whether the previous engine is serving.
                    Err(error) if start.embedded_successor.is_some() => {
                        if !is_final(&error) {
                            let left_behind = if start.unanswered().is_some() {
                                "; if one of them took it, the claim has to expire, and the next \
                                 process then waits five more minutes"
                            } else {
                                ""
                            };
                            warn!(
                                error = claim_error_text(&error),
                                "two attempts to take the owner claim failed{left_behind}"
                            );
                        }
                        return Err(error);
                    }
                    Err(error) => Some(error),
                }
            }
            Err(error) => Some(error),
        };
        if let Some(error) = failed {
            if start.returning.is_some()
                && matches!(
                    error.downcast_ref(),
                    Some(ControlLeaseError::TakenSinceRelease)
                )
            {
                info!("another process took the store between looks; this process stays idle");
                return Err(TakenOver("another process".to_owned()).into());
            }
            // A fast successor can already have recorded a later data
            // version. The store then refuses a look before naming the
            // owner. It is just as final for us as observing its hold.
            if start.returning.is_some()
                && matches!(
                    error.downcast_ref(),
                    Some(ControlLeaseError::NewerDataVersion { .. })
                )
            {
                return Err(TakenOver("a newer release".to_owned()).into());
            }
            if is_final(&error) {
                return Err(error);
            }
            let error = error_text(&error);
            if told.failures.is_due(&error) {
                warn!(
                    error,
                    "it can't be seen whether the cluster's claim is free; looking again"
                );
            }
            start.store_away(error);
        }
    };
    // A request under way may have the only free connection.
    drop(pending);
    clear_up_at_stop(start, last, attempt, give_back).await;
    Ok(None)
}

fn older_release(holder: &str, successor: &str) -> bool {
    fn numbers(release: &str) -> Option<[u64; 3]> {
        let mut parts = release.split('.');
        let mut numbers = [0; 3];
        for number in &mut numbers {
            let part = parts.next()?;
            if !part.bytes().all(|b| b.is_ascii_digit()) {
                return None;
            }
            *number = part.parse().ok()?;
        }
        parts.next().is_none().then_some(numbers)
    }
    matches!((numbers(holder), numbers(successor)), (Some(old), Some(new)) if old < new)
}

/// The only process this wait may ask. A different holder could be a faster
/// successor or a restarted process, even when it reports the same release.
struct Handover {
    claim: &'static str,
    owner: String,
    release: String,
    next: Instant,
}

impl Handover {
    fn for_holder(look: &ClaimsLook, successor: &str, version: &str) -> Option<Self> {
        let ClaimsLook::Held {
            claim_name,
            owner_id,
            holder_release: Some(release),
            ..
        } = look
        else {
            return None;
        };
        // After a withdrawal, 0.9.1 can take a row that still names a later
        // release. It ignores our request. We keep waiting, and the next
        // take by a release that understands requests clears it.
        (owner_id != successor && older_release(release, version)).then(|| Self {
            claim: claim_name,
            owner: owner_id.clone(),
            release: release.clone(),
            next: Instant::now(),
        })
    }

    fn still_held(&self, look: &ClaimsLook) -> bool {
        matches!(look, ClaimsLook::Held { claim_name, owner_id, .. }
            if *claim_name == self.claim && *owner_id == self.owner)
    }
}

// Poll the write alongside the timer *and* the read. They share the director,
// so suspending the write during a look could strand the only free connection.
// Neither a stop nor a change of holder leaves a detached request running.
async fn while_asking<F: Future<Output = ()>, T>(
    pending: &mut Option<Pin<Box<F>>>,
    looking: impl Future<Output = T>,
) -> T {
    let Some(request) = pending else {
        return looking.await;
    };
    tokio::pin!(looking);
    tokio::select! {
        biased;
        () = request => {
            *pending = None;
            looking.await
        }
        answer = &mut looking => answer,
    }
}

async fn report_request(
    request: impl Future<Output = Result<bool>>,
    claim: &'static str,
    owner: String,
    release: String,
    to_say: bool,
) {
    // A request that outlasts its next refresh has no further use. Dropping
    // it retires the unanswered connection.
    let result = tokio::time::timeout(HANDOVER_REQUEST_INTERVAL, request).await;
    if to_say {
        match result {
            Ok(Ok(true)) => info!(claim, "asked {owner} of release {release} to hand over"),
            Ok(Err(error)) => {
                warn!(claim, %error, "could not ask for a handover, waiting for {owner} to stop")
            }
            _ => info!(claim, "waiting for {owner} to stop"),
        }
    }
}

/// Whether waiting can't change this answer.
fn is_final(error: &anyhow::Error) -> bool {
    matches!(
        error.downcast_ref(),
        Some(
            ControlLeaseError::NewerDataVersion { .. } | ControlLeaseError::ClusterIdentityMismatch
        )
    )
}

/// A failure of an embedded start for the log: its outer message, and the claim's
/// error if that message hides it.
///
/// After a failed take the host's log gets none of the database's own words,
/// which can hold stored data. The claim's error gives only the SQLSTATE of the
/// error below it, which the alternate form of `error` would repeat in full.
pub(crate) fn claim_error_text(error: &anyhow::Error) -> String {
    let outer = error.to_string();
    match error
        .downcast_ref::<ControlLeaseError>()
        .map(ToString::to_string)
    {
        Some(claim) if claim != outer => format!("{outer}: {claim}"),
        _ => outer,
    }
}

/// What the log has said about a wait. It can last for days.
#[derive(Default)]
struct Told {
    holder: Option<(&'static str, String, Instant)>,
    failures: Failures,
}

impl Told {
    /// Whether the log is to name the holder now: at once, when it changes, and
    /// every [`HOLDER_LOG_INTERVAL`].
    fn holder_is_due(&mut self, claim: &'static str, owner: &str) -> bool {
        let now = Instant::now();
        if let Some((told_claim, told_owner, at)) = &self.holder
            && (*told_claim, told_owner.as_str()) == (claim, owner)
            && now.saturating_duration_since(*at) < HOLDER_LOG_INTERVAL
        {
            return false;
        }
        self.holder = Some((claim, owner.to_owned(), now));
        true
    }
}

/// The failures that the log has named, and when it named one last.
#[derive(Default)]
struct Failures {
    told: BTreeSet<String>,
    last: Option<Instant>,
}

impl Failures {
    /// Whether the log is to name `error` now: at once if it is new, and
    /// otherwise if it has named none for [`FAILURE_LOG_INTERVAL`].
    fn is_due(&mut self, error: &str) -> bool {
        let now = Instant::now();
        let long_ago = |last: Instant| now.saturating_duration_since(last) >= FAILURE_LOG_INTERVAL;
        let due = tell_once(&mut self.told, error) || self.last.is_none_or(long_ago);
        if due {
            self.last = Some(now);
        }
        due
    }
}

/// Take the claim with `take` and build with `build` under it. Returns what was
/// built, with the claim.
///
/// An initial server successor calls `listen` first, once. A returning holder
/// does so inside the wait, after the grace period. Neither can take a
/// claim before its address answers.
///
/// If `take` or `build` fails with an error that only asks for the claim again
/// ([`asks_for_the_claim_again`]), a successor releases its claim and goes back
/// to `take`, as often as that happens. Before the release it ends the work of
/// the build and waits for it: the next build uses the same connections, and what
/// was left would write under the next claim, or beside another holder. For any
/// other process, and after any other error, this returns the error once the
/// claim is released.
///
/// An embedded successor goes back only if the recording found the other claim
/// held, and only once the store has confirmed its own release. Without that it
/// would wait six minutes for a hold of its own, and its host can do better.
pub(crate) async fn build_in_turn<S, T, Listening, Taking, Building>(
    successor: Option<&AloneStart>,
    listen: impl FnOnce() -> Listening,
    mut take: impl FnMut() -> Taking,
    mut build: impl FnMut(NodeClaim, S) -> Building,
) -> Result<(NodeClaim, T)>
where
    Listening: Future<Output = Result<()>>,
    Taking: Future<Output = Result<(NodeClaim, S)>>,
    Building: Future<Output = (NodeClaim, Result<T>)>,
{
    // A returning holder binds in the wait, only when the ten seconds
    // are up. Binding earlier would compete with the intended successor.
    if successor
        .is_some_and(|start| start.returning.is_none() && start.embedded_successor.is_none())
    {
        listen().await?;
    }
    let mut failures = Failures::default();
    loop {
        let (claim, error) = match take().await {
            Ok((claim, store)) => match build(claim, store).await {
                (claim, Ok(built)) => return Ok((claim, built)),
                (claim, Err(error)) => (Some(claim), error),
            },
            Err(error) => (None, error),
        };
        // Without its claim a build can fail in ways that don't say so.
        let loss = match claim.as_ref().map(NodeClaim::phase) {
            Some(Phase::Lost(loss)) => Some(loss),
            _ => error.downcast_ref::<Loss>().copied(),
        };
        let store_failed = match loss {
            Some(loss) => loss == Loss::Unconfirmed,
            None => is_store_fault(&error),
        };
        // A stopped process may have lost its claim as well. That isn't news.
        let stopped = error.is::<StoppedDuringStart>();
        let embedded = successor.is_some_and(|start| start.embedded_successor.is_some());
        // The host can restart the previous release. Only a holder found
        // at recording sends an embedded engine back to the wait, and even
        // a terminal failure has to join the build before returning.
        let again = !stopped
            && if embedded {
                loss.is_none() && other_holder(&error).is_some()
            } else {
                loss.is_some() || asks_for_the_claim_again(&error)
            };
        let Some(start) = successor.filter(|_| again || embedded) else {
            release_node_claim_after_failed_start(claim).await;
            return Err(error);
        };
        // A process that handed over doesn't wait for whoever has the cluster's
        // other claim: that one has taken over. It could be gone by the next look,
        // so what the recording found counts.
        let taken_over = start
            .returning
            .and_then(|_| other_holder(&error).map(str::to_owned));
        // This comes first. With a store that is silent the rest can take more
        // than a minute, and the process can be stopped before it is over.
        if !again || taken_over.is_some() {
            // The caller tells about the end: who has taken over, or why an
            // embedded engine doesn't start.
        } else if let Some(owner) = other_holder(&error) {
            let holder = if embedded {
                "a server"
            } else {
                "an embedded engine"
            };
            info!(
                owner,
                "{holder} took the cluster before this process could record its \
                 migrations; waiting for it to stop"
            );
        } else {
            let error = error_text(&error);
            if failures.is_due(&error) {
                warn!(
                    error,
                    "this process lost its claim or the store before it could serve; it takes \
                     the claim and builds again as soon as it can"
                );
            }
            // A store that names another holder does answer.
            if store_failed {
                start.store_away(error);
            }
        }
        let ended = start.end_build().await;
        let released = release_node_claim_after_failed_start(claim).await;
        if released {
            start.released();
        }
        ended.with_context(|| format!("the start failed ({error:#})"))?;
        if !again || (embedded && !released) {
            return Err(error);
        }
        if let Some(owner) = taken_over {
            return Err(TakenOver(owner).into());
        }
        // Whoever else waits for the claim gets a chance, and a store that fails
        // each build at once doesn't get them without a pause.
        before_stop(start.stop(), "waiting to take its claim again", async {
            tokio::time::sleep(SUCCESSOR_LOOK_INTERVAL).await;
            Ok(())
        })
        .await?;
    }
}

/// Whether what ended a start is over as soon as this process can take the claim
/// again: another process has the other claim, this process has lost its own, or
/// the store couldn't be reached or was too busy. Any other error comes again in
/// the next build, such as a wrong setting or the data of a later release.
fn asks_for_the_claim_again(error: &anyhow::Error) -> bool {
    other_holder(error).is_some()
        || error.is::<Loss>()
        // The recording found the claim's row changed.
        || matches!(error.downcast_ref(), Some(SchemaCompatibilityError::Fenced))
        || is_store_fault(error)
}

/// Who holds the other claim, if `error` says that the recording found it held.
pub(crate) fn other_holder(error: &anyhow::Error) -> Option<&str> {
    match error.downcast_ref() {
        Some(EmbeddedEngineStartError::OwnerLeaseHeld { owner_id, .. }) => Some(owner_id),
        _ => None,
    }
}

#[cfg(test)]
mod tests;

#[cfg(test)]
mod embedded_tests;
