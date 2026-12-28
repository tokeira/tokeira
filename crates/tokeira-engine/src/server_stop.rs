//! How a process that serves calls stops serving them.
//!
//! The next process can start only once this one has given back what it holds of
//! the store, so nothing may hold that up for long. A worker's poll could: it
//! waits for up to a minute for a task that may never come. A stop therefore
//! tells three kinds of open calls apart:
//!
//! - A call that only waits is answered at once, with the answer that it gives
//!   at the end of its own time ([`CallWaits`]). Its caller asks again and finds
//!   the next process.
//! - A call with which another node gave this one a Nexus task ends at once with
//!   `UNAVAILABLE`, whether a worker has the task or not. The other node has a
//!   few seconds for the task, and takes it to the queue's next home in them.
//! - A call that is at work, or that waits for something with no empty answer,
//!   such as a query for its worker, gets [`REQUEST_DRAIN_TIMEOUT`]. What is
//!   left of it then is dropped ([`OpenCalls`]).
//!
//! A statement that the store is still working on isn't bound by that limit.
//! The claim on the store waits for it by itself, for longer (`node_claim`).
//!
//! [`ServerStop`] has the order in which a node with a listener stops. An
//! embedded engine ends its calls in the same way, but has an order of its own
//! after that (`Engine::shutdown`): all its background work, what drives
//! schedules and batches included, ends before it gives back its shards and its
//! claim.
//!
//! Polls, the claim and background work never restart in this stack. A process
//! that takes its claim back builds a fresh stack over the same connections.

use std::{
    fmt,
    future::Future,
    pin::Pin,
    sync::Arc,
    task::{Context, Poll},
    time::Duration,
};

use anyhow::{Context as _, Result};
use http::{Request, Response, StatusCode, header::CONTENT_TYPE};
use tokeira_edge::LongPollGate;
use tokeira_runtime::{RuntimeShutdownHandle, TokeiraRuntime};
use tokeira_storage::RunRepository;
use tokio::task::{JoinError, JoinHandle};
use tokio_util::{sync::CancellationToken, task::TaskTracker};
use tonic::{Status, body::Body};
use tower::{Layer, Service};
use tracing::{info, warn};

use crate::{alone::OwnShardsStop, membership_stop::MembershipStop, node_stop::NodeStorage};

/// How long a stop waits for the calls that are still open once the waiting
/// ones have been answered. A node with a listener gives up its schedules and
/// batches in the same time, and one on its own the leases of its shards.
pub(crate) const REQUEST_DRAIN_TIMEOUT: Duration = Duration::from_secs(5);

/// How long a server may take to end once its last calls have been dropped. It
/// only has their connections to close then, and a client that has gone silent
/// can keep one open.
const SERVER_CLOSE_TIMEOUT: Duration = Duration::from_secs(1);

type Ending = Pin<Box<dyn Future<Output = ()> + Send>>;

/// The waits of a node's open calls, which its stop ends.
#[derive(Clone)]
pub(crate) struct CallWaits {
    edge: LongPollGate,
    /// [`TokeiraRuntime::stop_polls`] of a runtime over any store.
    end_polls: Arc<dyn Fn() -> Ending + Send + Sync>,
}

impl fmt::Debug for CallWaits {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CallWaits")
            .field("edge", &self.edge)
            .finish_non_exhaustive()
    }
}

impl CallWaits {
    /// The waits of the calls that `edge` admits and `runtime` serves.
    pub(crate) fn new<R>(edge: LongPollGate, runtime: Arc<TokeiraRuntime<R>>) -> Self
    where
        R: RunRepository + 'static,
    {
        Self {
            edge,
            end_polls: Arc::new(move || {
                let runtime = Arc::clone(&runtime);
                Box::pin(async move { runtime.stop_polls().await })
            }),
        }
    }

    /// Answer every call that only waits, and refuse those that would begin to.
    /// The Nexus tasks of other nodes go back to them.
    ///
    /// The edge goes first. From then on it refuses a poll, so none can come
    /// that the brokers would answer empty at once, again and again.
    pub(crate) async fn end(&self) {
        self.edge.stop();
        (self.end_polls)().await;
    }
}

/// The calls that a listener is serving: a tower layer that counts them and can
/// drop them.
///
/// Dropping a call is what a server does when the client resets its stream: the
/// handler's future goes, with everything it holds, and the client gets
/// `UNAVAILABLE`, or status 503 if it doesn't speak gRPC. Whatever the handler
/// had begun is fenced and deduplicated by the runtime, as if the client had
/// died in the middle of its call.
#[derive(Clone, Debug)]
pub(crate) struct OpenCalls {
    open: TaskTracker,
    dropped: CancellationToken,
    /// What the client of a dropped call is told.
    reason: &'static str,
}

impl OpenCalls {
    /// No calls yet. They are dropped, and later ones refused with `reason`,
    /// once `dropped` is cancelled.
    pub(crate) fn new(dropped: CancellationToken, reason: &'static str) -> Self {
        Self {
            open: TaskTracker::new(),
            dropped,
            reason,
        }
    }

    /// How many calls are being served now.
    pub(crate) fn count(&self) -> usize {
        self.open.len()
    }

    /// Drop the calls that are being served, and refuse any other.
    pub(crate) fn drop_all(&self) {
        self.dropped.cancel();
    }
}

impl<S> Layer<S> for OpenCalls {
    type Service = CountedCalls<S>;

    fn layer(&self, inner: S) -> Self::Service {
        CountedCalls {
            inner,
            calls: self.clone(),
        }
    }
}

/// The service that [`OpenCalls`] makes of another.
#[derive(Clone, Debug)]
pub(crate) struct CountedCalls<S> {
    inner: S,
    calls: OpenCalls,
}

impl<S> Service<Request<Body>> for CountedCalls<S>
where
    S: Service<Request<Body>, Response = Response<Body>>,
    S::Future: Send + 'static,
    S::Error: Send + 'static,
{
    type Response = Response<Body>;
    type Error = S::Error;
    type Future = Pin<Box<dyn Future<Output = Result<Self::Response, Self::Error>> + Send>>;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.inner.poll_ready(cx)
    }

    fn call(&mut self, request: Request<Body>) -> Self::Future {
        let speaks_grpc = request
            .headers()
            .get(CONTENT_TYPE)
            .is_some_and(|value| value.as_bytes().starts_with(b"application/grpc"));
        let reason = self.calls.reason;
        let refused = move || {
            if speaks_grpc {
                Status::unavailable(reason).into_http::<Body>()
            } else {
                let mut refused = Response::new(Body::new(reason.to_owned()));
                *refused.status_mut() = StatusCode::SERVICE_UNAVAILABLE;
                refused
            }
        };
        let dropped = self.calls.dropped.clone();
        if dropped.is_cancelled() {
            return Box::pin(std::future::ready(Ok(refused())));
        }
        let open = self.calls.open.token();
        let response = self.inner.call(request);
        Box::pin(async move {
            let _open = open;
            tokio::select! {
                // A call that is answered as it would be dropped keeps its answer.
                biased;
                response = response => response,
                () = dropped.cancelled() => Ok(refused()),
            }
        })
    }
}

/// The stop of a node with a listener.
///
/// Dropping it instead stops the listener and nothing else: open calls go on
/// for as long as they like.
#[derive(Debug)]
pub(crate) struct ServerStop {
    accepting: CancellationToken,
    waits: CallWaits,
    calls: OpenCalls,
    /// The tasks that drive schedules and work batches, a part of the node's
    /// background work.
    drivers: RuntimeShutdownHandle,
    /// The shards of a server that runs alone.
    own_shards: Option<OwnShardsStop>,
}

/// How the parts of a node ended whose failure is the process's.
#[derive(Debug)]
pub(crate) struct Stopped {
    /// The server's end. One that had to be cut off isn't a failure.
    pub(crate) server: Result<()>,
    /// The end of the claim on the store, which is an error unless it was
    /// released.
    pub(crate) claim: Result<()>,
}

impl ServerStop {
    /// The stop of the listener that takes connections until `accepting` is
    /// cancelled, whose calls wait at `waits` and are counted by `calls`. The
    /// node's schedules and batches are worked by `drivers`, which can end before
    /// its other work. A server that runs alone has its `own_shards` too.
    pub(crate) fn new(
        accepting: CancellationToken,
        waits: CallWaits,
        calls: OpenCalls,
        drivers: RuntimeShutdownHandle,
        own_shards: Option<OwnShardsStop>,
    ) -> Self {
        Self {
            accepting,
            waits,
            calls,
            drivers,
            own_shards,
        }
    }

    /// The stop of a node that no client calls.
    #[cfg(test)]
    pub(crate) fn without_calls(accepting: CancellationToken) -> Self {
        let waits = CallWaits {
            edge: LongPollGate::new(None),
            end_polls: Arc::new(|| Box::pin(std::future::ready(()))),
        };
        let calls = OpenCalls::new(CancellationToken::new(), "stopping");
        Self::new(accepting, waits, calls, RuntimeShutdownHandle::new(), None)
    }

    /// Fires when the listener takes no more connections, whatever the reason:
    /// this stop, the end of the node's background work, a node that finds that
    /// it must not go on, or a server that failed. The rest of the stop is due
    /// then.
    pub(crate) fn begun(&self) -> CancellationToken {
        self.accepting.clone()
    }

    /// Stop the node: `server` with its calls, `membership`, what it holds of a
    /// DSQL `storage`, and the work that `background` ends. This is the order, and
    /// why it is so:
    ///
    /// 1. The listener takes no more connections. A node of a cluster begins to
    ///    give up its shards, since those needn't wait for its calls. Nor need its
    ///    schedules and batches: their drivers begin nothing more and give up
    ///    their leases, so that another process can go on with them at once. A
    ///    node on its own takes no further shard.
    /// 2. The calls that only wait are answered.
    /// 3. The others get [`REQUEST_DRAIN_TIMEOUT`]. A node on its own reads
    ///    meanwhile which leases it has to give back. While a call is open, that
    ///    adds nothing to the stop of a node that has none. Without an open call
    ///    the stop waits for this one read, for four seconds at most if the store
    ///    is silent, and for up to one second before it if a take is under way.
    /// 4. The node has given up its shards. The client that does it is
    ///    background work, so that goes on until here. The drivers have given up
    ///    their leases, those of what a call has only just created included. They
    ///    get no time of their own, only what the calls have left. If the store
    ///    doesn't answer within it, the leases lapse. Even with no call open, a
    ///    batch's slow attempt or a silent store can so hold up the stop for the
    ///    whole of [`REQUEST_DRAIN_TIMEOUT`].
    /// 5. A node on its own gives those leases back, in what is left of the same
    ///    limit. The lanes still work in the shards. That does no harm, because
    ///    the claim keeps the next process from them until the last statement has
    ///    ended. The runtime isn't told to leave the shards: that would cancel
    ///    this work, which mustn't happen yet, as the next step says.
    /// 6. A node on its own stops its claim: the store admits no further
    ///    statement of this process, those under way end, and the claim is
    ///    released. After this no lease could be given up. The other background
    ///    work ends later still. A task that is cancelled may be in the middle of
    ///    a commit, and dropping it gives its place in the claim's gate back at
    ///    once, while the database still runs the commit. The claim would be
    ///    released, and the commit could land under the next owner. The drivers'
    ///    own writes are safe from that: each names the lease or the version it
    ///    was decided on, so one that lands late does no harm. A claim names
    ///    neither, but takes only a free lease, and one that lands late lapses.
    ///
    ///    The version alone doesn't shut a write out once another node has the
    ///    record, because a claim leaves it as it is. Three kinds of write name
    ///    nothing else: the removal of a schedule that has ended, the deletion of
    ///    a batch that is old or has no namespace, and the request to look again
    ///    at the workflows of a schedule. They are right whoever has the record.
    ///    Any other has to name the lease.
    ///
    ///    The lanes, which end last, commit what the drivers do to workflows.
    /// 7. The background work ends, and what is left of the server with it.
    ///
    /// The caller closes the connections last, or keeps them for a possible
    /// return. The ten seconds count from the release itself, including time
    /// spent closing a silent client's connection.
    pub(crate) async fn drain(
        self,
        mut server: JoinHandle<Result<()>>,
        membership: MembershipStop,
        storage: Option<&mut NodeStorage>,
        background: &CancellationToken,
    ) -> (Stopped, tokio::time::Instant) {
        self.accepting.cancel();
        membership.begin();
        self.drivers.begin_shutdown();
        if let Some(own_shards) = &self.own_shards {
            own_shards.begin();
        }
        let is_claimed = |storage: &Option<&mut NodeStorage>| {
            let storage = storage.as_deref();
            storage.is_some_and(NodeStorage::is_claimed)
        };
        let own_shards = self.own_shards.as_ref().filter(|_| is_claimed(&storage));
        let limit = tokio::time::Instant::now() + REQUEST_DRAIN_TIMEOUT;
        let calls_ended = async {
            self.waits.end().await;
            (&mut server).await
        };
        let held = async {
            match own_shards {
                Some(own_shards) => own_shards.held(limit).await,
                None => Vec::new(),
            }
        };
        let (ended, held) = tokio::join!(tokio::time::timeout_at(limit, calls_ended), held);
        let ended = ended.ok();
        if ended.is_none() {
            let open_calls = self.calls.count();
            if open_calls > 0 {
                // Once, with the number: whoever wonders why a client saw its
                // call fail finds out here how many did.
                warn!(
                    open_calls,
                    waited = ?REQUEST_DRAIN_TIMEOUT,
                    "calls were still open at the end of the stop's wait for them; going on without them"
                );
            } else {
                // The server waits for its connections too, and a client that
                // has gone silent keeps its own.
                info!(
                    waited = ?REQUEST_DRAIN_TIMEOUT,
                    "no call is open any more, but a client's connection is; going on without it"
                );
            }
        }
        // Only now, since a call can create a schedule or a batch until it ends.
        tokio::join!(membership.finish(), self.drivers_ended(limit));
        // The claim may have been lost since the read.
        if let Some(own_shards) = own_shards.filter(|_| is_claimed(&storage)) {
            own_shards.give_back(held, limit).await;
        }
        let claim = match storage {
            Some(storage) => storage.release_claim().await,
            None => Ok(()),
        };
        let released = tokio::time::Instant::now();
        background.cancel();
        let server = match ended {
            Some(ended) => server_result(ended),
            None => {
                self.calls.drop_all();
                match tokio::time::timeout(SERVER_CLOSE_TIMEOUT, &mut server).await {
                    Ok(ended) => server_result(ended),
                    Err(_) => {
                        info!("a client's connection didn't close; leaving it");
                        server.abort();
                        let _ = server.await;
                        Ok(())
                    }
                }
            }
        };
        (Stopped { server, claim }, released)
    }

    /// Wait until the drivers have given up their schedules and batches, or `limit`.
    async fn drivers_ended(&self, limit: tokio::time::Instant) {
        let left = limit.saturating_duration_since(tokio::time::Instant::now());
        let ended = self.drivers.wait(std::time::Instant::now() + left).await;
        // A wait with no time left fails even if there was nothing to wait for.
        let tasks = self.drivers.remaining_tasks();
        if ended.is_err() && tasks > 0 {
            warn!(
                tasks,
                "schedules and batches weren't given up in time; another process goes on with \
                 them once their leases have lapsed"
            );
        }
    }

    /// Stop a stack whose connections have no further use. Even a failed
    /// release must give their places back to other nodes.
    pub(crate) async fn run(
        self,
        server: JoinHandle<Result<()>>,
        membership: MembershipStop,
        mut storage: Option<NodeStorage>,
        background: &CancellationToken,
    ) -> Stopped {
        let (stopped, _) = self
            .drain(server, membership, storage.as_mut(), background)
            .await;
        if let Some(storage) = storage {
            storage.close().await;
        }
        stopped
    }
}

impl Drop for ServerStop {
    fn drop(&mut self) {
        self.accepting.cancel();
    }
}

fn server_result(ended: Result<Result<()>, JoinError>) -> Result<()> {
    ended
        .context("tokeirad server task panicked")?
        .context("tokeirad server task returned an error")
}

#[cfg(test)]
mod tests;
