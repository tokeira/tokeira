//! How a node that serves a listener stops.
//!
//! Its parts stop one after another, so that each still has what it needs:
//!
//! 1. The server finishes the requests it has admitted. Their storage
//!    operations take connections, and wait for them, as they always do.
//! 2. Background work is cancelled.
//! 3. A node without a placement controller releases its single-node claim,
//!    over one of its connections, so that the next node starts at once.
//! 4. A DSQL node shuts its connections down. That ends every operation still
//!    waiting for one, and takes the node out of the fleet's connection
//!    ledger, so the other nodes needn't wait for its entry to lapse.
//!
//! However the server ended, the rest follows: at a signal, by itself, or
//! because the claim was lost.

use std::sync::Arc;

use anyhow::{Context, Result};
use tokeira_storage::dsql::DsqlConnectionDirector;
use tokio::{sync::oneshot, task::JoinHandle};
use tokio_util::sync::CancellationToken;
use tracing::{info, warn};

use crate::node_claim::NodeClaim;

/// What a listener-backed DSQL node gives back when it stops.
#[derive(Debug)]
pub(crate) struct NodeStorage {
    pub(crate) director: Arc<DsqlConnectionDirector>,
    /// The cluster's single-node claim, which only a node without a placement
    /// controller holds.
    pub(crate) claim: Option<NodeClaim>,
}

impl NodeStorage {
    /// Release the claim, then shut the connections down. An error means that
    /// the claim was lost; the connections are shut down all the same.
    pub(crate) async fn shut_down(self) -> Result<()> {
        let claim = match self.claim {
            Some(claim) => claim.shut_down().await,
            None => Ok(()),
        };
        if let Err(error) = self.director.shutdown().await {
            warn!(
                error = %format!("{error:#}"),
                "failed to shut the node's DSQL connections down"
            );
        }
        claim
    }
}

/// Serve until the server ends by itself or `stop_signal` answers, then stop
/// the node's other parts in this module's order. Returns how the server
/// ended, and an error if the node had lost its claim.
pub(crate) async fn serve_until_stopped(
    mut server_task: JoinHandle<Result<()>>,
    shutdown_tx: oneshot::Sender<()>,
    background_cancel: CancellationToken,
    storage: Option<NodeStorage>,
    stop_signal: impl Future<Output = Result<&'static str>>,
) -> (Result<()>, Result<()>) {
    let ended = tokio::select! {
        ended = &mut server_task => ended,
        signal = stop_signal => {
            match signal {
                Ok(signal) => info!(signal, "shutdown signal received; draining tokeirad"),
                // Signal delivery is broken; a blunt stop is the only honest
                // option left, but say why.
                Err(error) => warn!(?error, "signal handling failed; shutting down"),
            }
            let _ = shutdown_tx.send(());
            (&mut server_task).await
        }
    };
    // Not returned early: a server that failed leaves the same claim and
    // connections behind as one that drained, and so does one that panicked in
    // a build that unwinds. The release profile aborts, so there a panic ends
    // the process before this point.
    let served = ended
        .context("tokeirad server task panicked")
        .and_then(|served| served.context("tokeirad server task returned an error"));
    background_cancel.cancel();
    let storage = match storage {
        Some(storage) => storage.shut_down().await,
        None => Ok(()),
    };
    (served, storage)
}

/// Wait for the signal that asks the process to stop, and name it.
pub(crate) async fn stop_signal() -> Result<&'static str> {
    #[cfg(unix)]
    {
        let mut sigterm = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
            .context("failed to install the SIGTERM handler")?;
        tokio::select! {
            result = tokio::signal::ctrl_c() => result
                .context("failed to listen for ctrl-c")
                .map(|()| "SIGINT"),
            _ = sigterm.recv() => Ok("SIGTERM"),
        }
    }
    #[cfg(not(unix))]
    {
        tokio::signal::ctrl_c()
            .await
            .context("failed to listen for ctrl-c")
            .map(|()| "ctrl-c")
    }
}

#[cfg(test)]
mod tests;
