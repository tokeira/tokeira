//! What a DSQL node with a listener holds of the store, and gives back.
//!
//! A node without a placement controller has the cluster's claim, and every node
//! has its connections. The claim goes first, because its release takes one of
//! the connections. The connections go last of all that a node stops
//! ([`ServerStop`](crate::server_stop::ServerStop)): the server's last calls, the
//! release of the node's shards and the end of its background work may each
//! still need one.
//!
//! The connections are shut down however the rest ended: also when the claim was
//! lost, when the server failed, and when the node never came to serve.

use std::sync::Arc;

use anyhow::Result;
use tokeira_storage::dsql::DsqlConnectionDirector;

use crate::{
    node_claim::{Loss, NodeClaim, Phase},
    start_stop,
};

/// What a listener-backed DSQL node gives back when it stops.
#[derive(Debug)]
pub(crate) struct NodeStorage {
    pub(crate) director: Arc<DsqlConnectionDirector>,
    /// The cluster's single-node claim, which only a node without a placement
    /// controller holds.
    pub(crate) claim: Option<NodeClaim>,
}

impl NodeStorage {
    /// Whether the claim still keeps every other process off the store.
    pub(crate) fn is_claimed(&self) -> bool {
        self.claim
            .as_ref()
            .is_some_and(|claim| claim.phase() == Phase::Serving)
    }

    /// Give the claim back once none of this process's statements can still
    /// commit. An error means that it wasn't given back: it was lost, or is left
    /// to expire ([`Loss::Unreleased`]).
    pub(crate) async fn release_claim(&mut self) -> Result<()> {
        match self.claim.take() {
            // A start stopped in quiescence deliberately leaves its hold.
            // A node that served must positively confirm its release before
            // it can stand aside or install another gate on this director.
            Some(mut claim) => match claim.stop_and_wait().await? {
                Phase::Released => Ok(()),
                Phase::Lost(loss) => Err(loss.into()),
                _ => Err(Loss::Unreleased.into()),
            },
            None => Ok(()),
        }
    }

    /// Shut the connections down, after [`Self::release_claim`].
    pub(crate) async fn close(self) {
        start_stop::close_store(&self.director).await;
    }
}

#[cfg(test)]
mod tests;
