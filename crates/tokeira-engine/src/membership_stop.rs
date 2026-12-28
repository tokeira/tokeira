//! Giving up a node's shards before its process ends.
//!
//! A lease that a node leaves behind keeps its shard silent until the lease
//! lapses, which takes 30 seconds. A stopping node therefore releases its
//! leases, and starts as soon as it knows that it is going to stop: its open
//! calls can last five seconds more, and the shards don't have to wait for them.
//!
//! The runtime's membership client does the work. It lives in a background task
//! of the engine, and [`MembershipStop`] is what the owner of the process holds
//! of it. A node that finds out by itself that it must not go on ends with a
//! [`ForcedStop`].

use std::{fmt, sync::Arc, time::Duration};

use tokeira_runtime::{
    MembershipEnd, MembershipShardLifecycle, RuntimeDrain, RuntimeShutdownHandle,
};
use tokio::task::{JoinError, JoinHandle};
use tokio_util::sync::CancellationToken;

/// How long a stop waits when the store's leases have no duration, as those of
/// an in-memory store may not: as long as a lease lasts in DSQL.
const WAIT_WITHOUT_LEASE_DURATION: Duration = Duration::from_secs(30);

/// How long a stop waits for a node to give up its shards: as long as a lease
/// of its store lasts.
///
/// Waiting longer gains nothing. Another node could have taken the shard by
/// then if this one had simply gone.
pub(crate) fn longest_wait(lease_duration: Option<time::Duration>) -> Duration {
    lease_duration
        .and_then(|duration| duration.try_into().ok())
        .unwrap_or(WAIT_WITHOUT_LEASE_DURATION)
}

/// The stop of a node's membership in its cluster.
///
/// A node without a controller has no membership client, and an empty stop: it
/// does nothing and doesn't wait.
#[derive(Debug, Default)]
pub(crate) struct MembershipStop {
    client: Option<Client>,
}

struct Client {
    stop: CancellationToken,
    running: JoinHandle<Result<MembershipEnd, JoinError>>,
    longest_wait: Duration,
    lifecycle: Arc<dyn MembershipShardLifecycle>,
}

impl fmt::Debug for Client {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Client")
            .field("stopping", &self.stop.is_cancelled())
            .field("longest_wait", &self.longest_wait)
            .finish_non_exhaustive()
    }
}

impl MembershipStop {
    /// The stop of the client that `running` runs and `stop` tells to stop. See
    /// [`longest_wait`] for its limit.
    pub(crate) fn new(
        stop: CancellationToken,
        running: JoinHandle<Result<MembershipEnd, JoinError>>,
        longest_wait: Duration,
        lifecycle: Arc<dyn MembershipShardLifecycle>,
    ) -> Self {
        Self {
            client: Some(Client {
                stop,
                running,
                longest_wait,
                lifecycle,
            }),
        }
    }

    /// Begin to give up the node's shards. It takes no further ones.
    pub(crate) fn begin(&self) {
        if let Some(client) = &self.client {
            client.stop.cancel();
        }
    }

    /// Fires when the stop begins, also when a [`ForcedStop`] begins it. Never
    /// for a node without a controller.
    pub(crate) fn begun(&self) -> CancellationToken {
        self.client
            .as_ref()
            .map_or_else(CancellationToken::new, |client| client.stop.clone())
    }

    /// What the controller hears of the node's shards, for a test to ask.
    #[cfg(test)]
    pub(crate) fn lifecycle(&self) -> Option<Arc<dyn MembershipShardLifecycle>> {
        Some(Arc::clone(&self.client.as_ref()?.lifecycle))
    }

    /// Wait until the node has given up its shards, at most as long as a lease
    /// lasts. Begins the stop if nobody has.
    ///
    /// The background tasks must go on until this returns: they are what gives
    /// the shards up.
    pub(crate) async fn finish(self) {
        self.begin();
        let Some(client) = self.client else {
            return;
        };
        match tokio::time::timeout(client.longest_wait, client.running).await {
            Ok(Ok(Ok(MembershipEnd::GaveUp))) => {
                tracing::info!("this node has given up its shards");
            }
            // Which shards is unknown: a runtime that shuts down forgets them
            // and leaves their leases.
            Ok(ended) => {
                tracing::warn!(
                    ?ended,
                    "the membership client ended before this node had given up its shards; \
                     leases that it still holds lapse by themselves"
                );
            }
            Err(_) => {
                let left = client.lifecycle.heartbeat_inputs(0, 0.0).owned_bundles;
                tracing::warn!(
                    shards = ?left,
                    waited = ?client.longest_wait,
                    "this node ends with shards that it couldn't give up; their leases lapse \
                     by themselves"
                );
            }
        }
    }
}

/// The stop of a node that must not go on.
///
/// Its controller places executions differently than the node does, so the node
/// may look for them in the wrong shards. Ending its runtime at once would be
/// the quickest stop, but the runtime then forgets its shards and leaves their
/// leases, and nobody serves them until those lapse. So the node takes no new
/// work from outside, gives up its shards, and only then ends its runtime.
///
/// What the runtime has already begun goes on in a shard until its lease is
/// released. The release raises the lease's epoch, which fences whatever is
/// still on its way.
#[derive(Debug)]
pub(crate) struct ForcedStop {
    /// Refuses commands from outside.
    pub(crate) drain: Arc<RuntimeDrain>,
    /// Ends the acceptance of connections.
    pub(crate) server: CancellationToken,
    /// Tells the membership client to give up the shards.
    pub(crate) membership: CancellationToken,
    /// Fires when the client has ended, or when there will be none.
    pub(crate) membership_ended: CancellationToken,
    pub(crate) longest_wait: Duration,
    pub(crate) runtime: RuntimeShutdownHandle,
    pub(crate) background: CancellationToken,
}

impl ForcedStop {
    /// Stop the node. How far it got is what [`MembershipStop::finish`] logs.
    pub(crate) async fn run(self) {
        self.drain.begin();
        self.server.cancel();
        self.membership.cancel();
        // A store that doesn't answer must not keep the node at work. A lease
        // that it couldn't release is renewed until the runtime ends, and then
        // lapses by itself.
        let _ = tokio::time::timeout(self.longest_wait, self.membership_ended.cancelled()).await;
        self.runtime.begin_shutdown();
        self.background.cancel();
    }
}

#[cfg(test)]
mod tests {
    use std::future::pending;

    use anyhow::Result;
    use async_trait::async_trait;
    use tokeira_observability::ReadinessStatus;
    use tokeira_runtime::{HeartbeatInputs, TakeEnd};
    use tokeira_types::ShardId;
    use tokio::time::{Instant, timeout};

    use super::*;
    use crate::observability::TokeiradReadiness;

    /// A node whose shards nobody asks for.
    #[derive(Debug)]
    struct Unasked;

    #[async_trait]
    impl MembershipShardLifecycle for Unasked {
        async fn take_shard(&self, _: ShardId, _: CancellationToken) -> TakeEnd {
            unreachable!()
        }

        async fn relinquish_shard(&self, _: ShardId) -> Result<()> {
            unreachable!()
        }

        fn heartbeat_inputs(&self, _: u32, _: f32) -> HeartbeatInputs {
            unreachable!()
        }
    }

    /// Also while its shards can't be released, and without a controller.
    #[tokio::test(start_paused = true)]
    async fn a_node_that_must_not_go_on_is_not_ready() {
        let membership = CancellationToken::new();
        let releasing = MembershipStop::new(
            membership.clone(),
            tokio::spawn(pending()),
            WAIT_WITHOUT_LEASE_DURATION,
            Arc::new(Unasked),
        );
        let background = CancellationToken::new();
        for (stop, begins) in [
            (releasing, membership),
            (MembershipStop::default(), background.clone()),
        ] {
            let readiness = TokeiradReadiness::new();
            readiness.mark_started(None, background.clone());
            let following = readiness.follow_stop(&stop, background.clone());
            begins.cancel();
            let followed = timeout(Duration::from_secs(1), following).await;
            followed.expect("either is enough").unwrap();
            let checks = readiness.registry.check_all().await;
            let not_ready = checks
                .iter()
                .filter(|check| check.status == ReadinessStatus::NotReady)
                .map(|check| (check.name.as_str(), check.message.as_deref()));
            assert_eq!(
                not_ready.collect::<Vec<_>>(),
                [("runtime", Some("this node is stopping"))]
            );
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_forced_stop_keeps_the_runtime_for_the_releases_and_no_longer() {
        let longest_wait = Duration::from_secs(30);
        for (gives_up, waits) in [(true, Duration::from_secs(3)), (false, longest_wait)] {
            let drain = Arc::new(RuntimeDrain::default());
            let server = CancellationToken::new();
            let membership = CancellationToken::new();
            let membership_ended = CancellationToken::new();
            let runtime = RuntimeShutdownHandle::new();
            let background = CancellationToken::new();
            let began = Instant::now();
            let stop = tokio::spawn(
                ForcedStop {
                    drain: Arc::clone(&drain),
                    server: server.clone(),
                    membership: membership.clone(),
                    membership_ended: membership_ended.clone(),
                    longest_wait,
                    runtime: runtime.clone(),
                    background: background.clone(),
                }
                .run(),
            );

            membership.cancelled().await;
            assert!(drain.is_draining());
            assert!(server.is_cancelled());
            assert_eq!(began.elapsed(), Duration::ZERO);
            tokio::time::advance(waits - Duration::from_millis(1)).await;
            assert!(!runtime.cancellation_token().is_cancelled());
            assert!(!background.is_cancelled());

            tokio::time::advance(Duration::from_millis(1)).await;
            if gives_up {
                membership_ended.cancel();
            }
            stop.await.expect("the stop doesn't panic");
            assert_eq!(began.elapsed(), waits);
            assert!(runtime.cancellation_token().is_cancelled());
            assert!(background.is_cancelled());
        }
    }
}
