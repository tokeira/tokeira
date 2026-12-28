//! Stopping a process that is still starting.
//!
//! A start can last for minutes: another process may hold the cluster's claim,
//! or the last transactions of one that died may still be running. The process
//! can be told to stop at any moment of that, and it can lose its own claim.
//! It then ends the start at once where nothing is at stake, and where
//! something is, as soon as that is safe. It gives its claim back, so the next
//! process starts without waiting for the claim to expire.
//!
//! What is safe depends on the claim. A start that has none may drop what it is
//! doing ([`before_stop`]), with two exceptions. Its attempt to connect must come
//! back, so that the node can leave the connection ledger ([`connect_store`]).
//! And the next start would wait for the lease on its preparation of the schema
//! ([`end_at_stop`]). A start that has the claim must first be sure that none of
//! its statements can still commit ([`build_under_claim`]). Whatever it had, it
//! closes its store last ([`close_store`]).
//!
//! A process has one signal for its stop, from before the start until its end
//! ([`stop_on_signal`]). A start that it ends isn't a failure
//! ([`StoppedDuringStart`]).

use std::{fmt, pin::pin, time::Duration};

use anyhow::Result;
use tokeira_storage::dsql::{DsqlConnectionDirector, DsqlStore};
use tokio_util::sync::CancellationToken;
use tracing::{info, warn};

use crate::{
    node_claim::{NodeClaim, RELEASE_DRAIN_TIMEOUT},
    observability::TokeiradReadiness,
};

/// How long a stopped start waits for its attempt to connect. The attempt only
/// asks the connection ledger then, and that client has no limit of its own.
pub(crate) const CONNECT_END_TIMEOUT: Duration = Duration::from_secs(5);

/// The step of a build that doesn't say where it was.
pub(crate) const BUILDING: &str = "building the engine";

/// A start that ended because its process was told to stop.
///
/// It is an error on its way up only so that it ends every step above it.
/// Whoever told the process to stop has what they asked for, so the process
/// ends with success.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct StoppedDuringStart {
    /// What the start was doing.
    pub(crate) step: &'static str,
}

impl fmt::Display for StoppedDuringStart {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "stopped during the start, while {}", self.step)
    }
}

impl std::error::Error for StoppedDuringStart {}

/// The token that the process's first SIGTERM or SIGINT cancels.
///
/// From here on neither signal ends the process by itself, not even after this
/// token has gone: tokio never gives a signal its default action back. So
/// everything the process does until its end must obey the token. A blocking
/// call can't, such as a read from a disk that hangs. Its future obeys, and the
/// process must not wait for the call when it shuts its runtime down. A signal
/// that can't be listened for keeps its default action. The process starts
/// all the same, and it only can't be stopped cleanly by that signal.
pub(crate) fn stop_on_signal() -> CancellationToken {
    let stop = CancellationToken::new();
    #[cfg(unix)]
    {
        use tokio::signal::unix::{SignalKind, signal};

        for (kind, name) in [
            (SignalKind::terminate(), "SIGTERM"),
            (SignalKind::interrupt(), "SIGINT"),
        ] {
            match signal(kind) {
                Ok(mut received) => {
                    let stop = stop.clone();
                    tokio::spawn(async move {
                        if received.recv().await.is_some() {
                            stop_for(name, &stop);
                        }
                    });
                }
                Err(error) => warn!(
                    signal = name,
                    ?error,
                    "signal handling failed; this signal ends tokeirad without a clean stop"
                ),
            }
        }
    }
    #[cfg(not(unix))]
    {
        let stop = stop.clone();
        tokio::spawn(async move {
            match tokio::signal::ctrl_c().await {
                Ok(()) => stop_for("ctrl-c", &stop),
                Err(error) => warn!(
                    ?error,
                    "signal handling failed; ctrl-c ends tokeirad without a clean stop"
                ),
            }
        });
    }
    stop
}

fn stop_for(signal: &'static str, stop: &CancellationToken) {
    if !stop.is_cancelled() {
        info!(signal, "shutdown signal received; stopping tokeirad");
        stop.cancel();
    }
}

/// Run a process's `start` to its end, and have `readiness` say that the
/// process is stopping from the moment `stop` is cancelled.
///
/// A start that holds the cluster's claim can need 80 seconds after that to give
/// it back: 30 for the statement under way, 10 for another request about the
/// claim and 40 for a store that doesn't answer the release. Whoever asks
/// meanwhile learns that this node won't become ready.
pub(crate) async fn telling_a_stop<T>(
    readiness: &TokeiradReadiness,
    stop: &CancellationToken,
    start: impl Future<Output = T>,
) -> T {
    let mut start = pin!(start);
    tokio::select! {
        biased;
        () = stop.cancelled() => {
            readiness.mark_stopping();
            start.await
        }
        ended = &mut start => ended,
    }
}

/// Do `work`, or drop it as soon as `stop` is cancelled and end at `step`.
///
/// Dropping it is safe for a process without a claim, if nobody waits for what
/// the work leaves behind. [`end_at_stop`] is for work that somebody does wait
/// for.
pub(crate) async fn before_stop<T>(
    stop: &CancellationToken,
    step: &'static str,
    work: impl Future<Output = Result<T>>,
) -> Result<T> {
    tokio::select! {
        biased;
        () = stop.cancelled() => Err(StoppedDuringStart { step }.into()),
        result = work => result,
    }
}

/// Do `work`, which looks at `stop` itself and gives back what it holds before
/// it ends. Once `stop` is cancelled this returns the stop, however the work
/// ends, and drops the work after [`RELEASE_DRAIN_TIMEOUT`].
pub(crate) async fn end_at_stop<T>(
    stop: &CancellationToken,
    step: &'static str,
    work: impl Future<Output = Result<T>>,
) -> Result<T> {
    let mut work = pin!(work);
    tokio::select! {
        biased;
        result = &mut work => return result,
        () = stop.cancelled() => {}
    }
    match tokio::time::timeout(RELEASE_DRAIN_TIMEOUT, work).await {
        Ok(Ok(_)) => {}
        // Most often another process has the lease that this one asked for. A
        // failed release is told where it happens, with what stays held.
        Ok(Err(error)) => info!(
            step,
            error = %format!("{error:#}"),
            "the last step of the stopped start ended with an error"
        ),
        Err(_) => warn!(
            step,
            limit = ?RELEASE_DRAIN_TIMEOUT,
            "the stopped start didn't end in time; what it still holds expires by itself"
        ),
    }
    Err(StoppedDuringStart { step }.into())
}

/// Connect to the store with `connecting`, which ends its wait for connections
/// once `stop` is cancelled ([`DsqlStore::connect_until`]).
///
/// The store of a start that is stopped meanwhile is closed. Dropping the attempt
/// at once would leave its entry in the connection ledger, so it gets
/// [`CONNECT_END_TIMEOUT`] to come back. The ledger is what it can still be
/// waiting for then, and one that doesn't answer takes no entry out either. The
/// log says so, because nothing else tells why the fleet's other nodes get fewer
/// connections for a while.
pub(crate) async fn connect_store(
    stop: &CancellationToken,
    connecting: impl Future<Output = Result<DsqlStore>>,
) -> Result<DsqlStore> {
    let mut connecting = pin!(connecting);
    let connected = tokio::select! {
        biased;
        () = stop.cancelled() => {
            tokio::time::timeout(CONNECT_END_TIMEOUT, connecting).await.ok()
        }
        connected = &mut connecting => Some(connected),
    };
    if !stop.is_cancelled()
        && let Some(connected) = connected
    {
        return connected;
    }
    let step = "connecting to DSQL";
    match connected {
        Some(Ok(store)) => close_store(store.connection_director()).await,
        Some(Err(error)) => info!(
            step,
            error = %format!("{error:#}"),
            "the last step of the stopped start ended with an error"
        ),
        None => warn!(
            step,
            limit = ?CONNECT_END_TIMEOUT,
            "the stopped start didn't end in time; if this node has an entry in the DSQL \
             connection ledger, it stays until it lapses, and the other nodes can use its \
             allocation only then"
        ),
    }
    Err(StoppedDuringStart { step }.into())
}

/// Close the store of a process that uses it no more: the last step of every
/// stop, and of every start that ends. The process has given its claim back by
/// then, which takes a connection.
///
/// That ends every wait for a connection, closes the connections, and removes
/// this node's entry from the ledger in DynamoDB that shares the cluster's
/// connections out. Dropping the store would leave the entry until it lapses,
/// and with it the connections that it allocates to this node. The ledger has
/// five seconds for that. How the process ended matters more than how this does,
/// so a failure is only logged.
pub(crate) async fn close_store(director: &DsqlConnectionDirector) {
    if let Err(error) = director.shutdown().await {
        warn!(
            error = %format!("{error:#}"),
            "failed to shut the node's DSQL connections down"
        );
    }
}

/// Run `build` while `claim` is held. It ends early when `stop` is cancelled,
/// with a [`StoppedDuringStart`], and when the claim is lost, with that error.
///
/// The claim ends first then, and the build goes on beside it until it has.
/// Dropping the build first would be wrong. A statement gives its place in the
/// claim's gate back when its future is dropped, although the database may
/// still be running it. The claim would take that for the statement's end and
/// be released, and the statement could commit under the next owner. This way
/// the gate admits no further statement, those under way end, and the claim is
/// released, or left to expire if one outlasts the drain. Only what is still
/// left of the build then is dropped.
///
/// `build` gets a token that is cancelled at that moment, for what it does
/// without a statement: a wait for another process, or its next step. The task
/// that cancels the token is the one that polls the build, so a build that has
/// looked at the token goes on undisturbed until it next waits. One that
/// completes all the same is returned. The process stops it as any other, and
/// its claim has already ended.
pub(crate) async fn build_under_claim<T, Building>(
    claim: &mut NodeClaim,
    stop: &CancellationToken,
    build: impl FnOnce(CancellationToken) -> Building,
) -> Result<T>
where
    Building: Future<Output = Result<T>>,
{
    let ending = CancellationToken::new();
    // On the heap: the whole construction of an engine is inside it.
    let mut build = Box::pin(build(ending.clone()));
    let (end, stopped): (anyhow::Error, bool) = tokio::select! {
        biased;
        built = &mut build => return built,
        () = stop.cancelled() => (StoppedDuringStart { step: BUILDING }.into(), true),
        loss = claim.lost() => (loss.into(), false),
    };
    ending.cancel();

    let mut built = None;
    let mut claim_ended = pin!(claim.stop_and_wait());
    let released = loop {
        tokio::select! {
            biased;
            result = &mut build, if built.is_none() => built = Some(result),
            released = &mut claim_ended => break released,
        }
    };
    if let Err(error) = released {
        warn!(
            error = %format!("{error:#}"),
            "the single-node claim wasn't released after the start ended; it expires by itself"
        );
    }
    match built {
        Some(Ok(built)) => Ok(built),
        // It knows its step.
        Some(Err(error)) if stopped && error.is::<StoppedDuringStart>() => Err(error),
        // Most often a statement that the ended claim no longer admits, but it
        // can be a fault that the next start meets too.
        Some(Err(error)) => {
            info!(
                error = %format!("{error:#}"),
                "the ended start's last step ended with an error"
            );
            Err(end)
        }
        None => Err(end),
    }
}
