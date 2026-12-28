//! Nexus tasks on their way to the node where their queue's workers poll.
//!
//! The node that waits for a worker's answer calls the queue's home and keeps the call
//! open until the answer has come, as v1.32.0's history and frontend call matching
//! (`service/matching/matching_engine.go:2645-2718 @ v1.32.0`). The runtime decides when
//! to call and when to give up. This module knows the way to the other node, on both
//! sides.
//!
//! The home treats the task like a request that came to it over HTTP. It puts the task
//! before its workers under a waiter of its own, and takes it away when the call ends,
//! whoever ends it. It asks no other node, so a call goes no further than one hop.
//!
//! A home that stops ends these calls with `UNAVAILABLE` as soon as its stop begins, and
//! the sender takes each task to the queue's next home. A handler that is busy then runs a
//! second time there. At v1.32.0 a matching host that stops ends the calls of the tasks
//! that wait, and drops those of busy workers after two seconds at most
//! (`service/matching/service.go:87-131`, `service/matching/matching_engine.go:355-372,
//! 2689-2718 @ v1.32.0`). The worker's answer already goes to the queue's new host, which
//! doesn't know the task (`client/matching/client_gen.go:504-541`,
//! `service/matching/matching_engine.go:2803-2827 @ v1.32.0`), so there too the handler
//! runs again.

use std::{
    error::Error as _,
    fmt,
    future::pending,
    sync::{Arc, Weak},
    time::Duration,
};

use anyhow::{Context as _, Result, bail};
use async_trait::async_trait;
use tokeira_kernel::WorkerDeploymentVersionRef;
use tokeira_proto::{
    internal::runtime::{
        self as wire,
        dispatch_nexus_task_response::Result as Outcome,
        nexus_task_dispatch_client::NexusTaskDispatchClient,
        nexus_task_dispatch_server::{NexusTaskDispatch, NexusTaskDispatchServer},
    },
    public::temporal::api::deployment::v1::WorkerDeploymentVersion,
};
use tokeira_runtime::{
    NexusCallEnd, NexusHomeRefusal, NexusQueueHold, NexusTask, NexusTaskBroker, NexusTaskHome,
    NexusTaskPeers, NexusWorkerAnswer, RelayedNexusTask, TokeiraRuntime,
};
use tokeira_storage::RunRepository;
use tokeira_types::{IncarnationId, NamespaceId, ShardId, TaskQueueName};
use tokio::{
    sync::oneshot::error::RecvError,
    time::{Instant, sleep_until, timeout},
};
use tonic::{Code, Request, Response, Status, metadata::MetadataMap};
use uuid::Uuid;

use super::{
    peer_line::Departure,
    peer_transport::{PeerChannel, PeerChannels, PeerConnector},
    workflow_offer::{OfferGate, OfferResponseLimit, PeerOfferEndpoint},
};
use crate::{
    LongPollGate, RoutingCache, WorkflowService, nexus_http::NexusHttpWaiterRegistry,
    translate::nexus::nexus_task_to_proto_request,
};

mod query;
pub use query::QueryDispatchGrpc;
pub(super) const QUERY_PATH: &str =
    "/tokeira.internal.runtime.v1.QueryTaskDispatch/DispatchQueryTask";

pub(super) const PATH: &str = "/tokeira.internal.runtime.v1.NexusTaskDispatch/DispatchNexusTask";

/// Each method has this many handlers before decoding. Queries cannot occupy
/// the half of the Nexus handlers reserved for tasks a waiting worker takes.
/// The home can retain 256 MiB of each kind of request at the same time.
pub(super) const DISPATCHES_AT_ONCE: usize = 8192;

/// A home of another version has nothing to say about the task, like one without the call.
const PROTOCOL_VERSION: u32 = 1;

/// The longest time to answer that a sender asks for, which is that of an attempt to
/// start compute.
const LONGEST_WAIT: Duration = Duration::from_secs(120);

/// How much later than the time to answer a call ends if the home says nothing. The
/// home's own end comes first, unless the connection hangs.
const LAST_SECOND: Duration = Duration::from_secs(1);

pub(super) const LONGEST_CALL: Duration = LONGEST_WAIT.saturating_add(LAST_SECOND);

/// How long a call that ends waits for an answer that has taken the task already. Such an
/// answer waits for nothing on its way, so only a thread that gets no time comes near this.
///
/// It stays far below [`LAST_SECOND`]: a task whose own time is over may be gone without an
/// answer, and the sender must still hear that before it takes this home for silent.
const LAST_STEP: Duration = Duration::from_millis(100);

/// What one server of v1.32.0 takes from another (`common/rpc/grpc.go:42-43,96 @ v1.32.0`).
/// Whatever came in over the public API fits, with all that the nodes add.
pub(super) const MAX_MESSAGE: usize = 128 * 1024 * 1024;

#[cfg(test)]
#[path = "nexus_dispatch_tests.rs"]
mod tests;

/// Takes this node's Nexus tasks to other nodes, by the routes that it subscribes to.
#[derive(Debug)]
pub struct PeerNexusTasks {
    node: IncarnationId,
    routing: Arc<RoutingCache>,
    peer: Arc<PeerOfferEndpoint>,
    channels: PeerChannels,
    /// The service owns the runtime, which owns this. A strong reference would keep all
    /// three alive for ever.
    callers: Weak<WorkflowService>,
}

impl PeerNexusTasks {
    /// Call on behalf of `node`, with its credential as a peer. The workers' answers go
    /// to `callers`, the service of this node.
    pub fn new(
        node: IncarnationId,
        routing: Arc<RoutingCache>,
        peer: Arc<PeerOfferEndpoint>,
        callers: &Arc<WorkflowService>,
    ) -> Self {
        Self {
            node,
            routing,
            peer,
            channels: PeerChannels::default(),
            callers: Arc::downgrade(callers),
        }
    }

    /// Reach the other nodes through `connector` instead of a TCP dial.
    pub fn with_peer_connector(mut self, connector: PeerConnector) -> Self {
        self.channels = PeerChannels::with_connector(connector);
        self
    }

    async fn call(
        &self,
        home: NexusTaskHome,
        task: NexusTask,
        counted_as: Option<WorkerDeploymentVersionRef>,
        remaining: Duration,
    ) -> Result<NexusCallEnd, FailedCall> {
        let request =
            dispatch_request(home, task, counted_as, remaining).map_err(FailedCall::for_good)?;
        let mut request = Request::new(request);
        let limit = remaining + LAST_SECOND;
        request.set_timeout(limit);
        let departure = Departure::default();
        request.extensions_mut().insert(departure.clone());
        let channel = self
            .channel(home, request.metadata_mut())
            .map_err(FailedCall::on_the_way)?;
        // The runtime makes a new call a second after each one that failed, so a home
        // that doesn't answer may fail all its calls together.
        let line = channel.line();
        let mut client = NexusTaskDispatchClient::new(OfferResponseLimit::new(channel))
            .max_decoding_message_size(MAX_MESSAGE)
            .max_encoding_message_size(MAX_MESSAGE);
        let call = line.run(&departure, client.dispatch_nexus_task(request));
        tokio::select! {
            biased;
            () = self.passed_over(home, &departure) => Ok(NexusCallEnd::Moved),
            result = timeout(limit, call) => match result {
                Ok(Ok(answer)) => call_end(answer.into_inner()).map_err(FailedCall::for_good),
                Ok(Err(status)) => refused_call(status),
                Err(_) => Ok(NexusCallEnd::TimedOut),
            },
        }
    }

    fn channel(&self, home: NexusTaskHome, metadata: &mut MetadataMap) -> Result<PeerChannel> {
        let endpoint = self
            .routing
            .lookup_node_endpoint(home.node)
            .context("the queue's home has no address")?;
        let channel = self.channels.get(&endpoint.as_authority())?;
        let now = self.peer.unix_seconds()?;
        let credential = self.peer.signer().nexus_dispatch_token_at(now)?;
        metadata.insert("authorization", credential.authorization().parse()?);
        Ok(channel)
    }

    /// Resolves when the routes no longer name `home` and the call still waits for a
    /// connection to it. The call is taken back then, so nobody else can have the task.
    ///
    /// Of a call that has left, this node can't tell whether a worker has the task. The
    /// home ends such a call itself when it loses the queue with the task still waiting.
    async fn passed_over(&self, home: NexusTaskHome, departure: &Departure) {
        let mut changes = self.routing.changes();
        loop {
            // Mark the routes as seen before the look, so that a change after it ends the
            // wait below. (Shuttle's receiver has no `mark_unchanged`.)
            drop(changes.borrow_and_update());
            if self.home(home.bundle) != Some(home) {
                break;
            }
            if changes.changed().await.is_err() {
                // The cache owns the sender and outlives this borrow.
                pending::<()>().await;
            }
        }
        if !departure.take_back() {
            pending::<()>().await;
        }
    }
}

/// A call that ended without a word from the home that it could go by.
struct FailedCall {
    end: NexusCallEnd,
    error: anyhow::Error,
}

impl FailedCall {
    /// The home didn't get the call, or the connection broke. The next call may succeed.
    fn on_the_way(error: anyhow::Error) -> Self {
        Self {
            end: NexusCallEnd::Unreachable,
            error,
        }
    }

    /// The home failed with the task, or can't be understood. A worker may have had it.
    fn for_good(error: anyhow::Error) -> Self {
        Self {
            end: NexusCallEnd::Failed,
            error,
        }
    }
}

fn refused_call(status: Status) -> Result<NexusCallEnd, FailedCall> {
    match status.code() {
        Code::Unimplemented => Ok(NexusCallEnd::Unsupported),
        Code::ResourceExhausted => Ok(NexusCallEnd::NoRoom),
        // The transport names its error behind the status, whatever the code. A status
        // that the home sent has nothing behind it.
        _ if status.source().is_some() => Err(FailedCall::on_the_way(status.into())),
        Code::DeadlineExceeded => Ok(NexusCallEnd::TimedOut),
        Code::Unavailable => Err(FailedCall::on_the_way(status.into())),
        _ => Err(FailedCall::for_good(status.into())),
    }
}

#[async_trait]
impl NexusTaskPeers for PeerNexusTasks {
    fn home(&self, bundle: ShardId) -> Option<NexusTaskHome> {
        let owner = *self.routing.snapshot().lookup_bundle_owner(bundle)?;
        (owner.node_id != self.node).then_some(NexusTaskHome {
            node: owner.node_id,
            bundle,
            epoch: owner.epoch,
        })
    }

    async fn dispatch(
        &self,
        home: NexusTaskHome,
        task: NexusTask,
        counted_as: Option<WorkerDeploymentVersionRef>,
        remaining: Duration,
    ) -> NexusCallEnd {
        let end = self
            .call(home, task, counted_as, remaining)
            .await
            .unwrap_or_else(|FailedCall { end, error }| {
                let error = format!("{error:#}");
                if matches!(end, NexusCallEnd::Failed) {
                    tracing::warn!(
                        bundle = home.bundle.0,
                        error,
                        "the home of a Nexus task's queue failed with the task"
                    );
                } else {
                    // Each waiting task tries again every second, so this is no warning.
                    tracing::debug!(
                        bundle = home.bundle.0,
                        error,
                        "the home of a Nexus task's queue wasn't reached"
                    );
                }
                end
            });
        tokeira_runtime::metrics::record_nexus_dispatch_call(outcome_label(&end));
        end
    }

    async fn dispatch_query(
        &self,
        home: NexusTaskHome,
        query: &tokeira_runtime::RelayedQuery,
        remaining: Duration,
    ) -> tokeira_runtime::QueryCallEnd {
        self.send_query(home, query, remaining).await
    }

    async fn settle(&self, task_id: &str, answer: NexusWorkerAnswer) {
        // Without the service the node has stopped, and the next owner of the caller's
        // shard sends the task again.
        let Some(callers) = self.callers.upgrade() else {
            return;
        };
        if let Err(error) = callers.settle_nexus_task(task_id, answer).await {
            tracing::warn!(
                ?error,
                "a worker's answer to a Nexus task wasn't recorded. The task is sent again."
            );
        }
    }
}

fn outcome_label(end: &NexusCallEnd) -> &'static str {
    match end {
        NexusCallEnd::Answered(_) => "answered",
        NexusCallEnd::TimedOut => "timed_out",
        NexusCallEnd::Moved => "moved",
        NexusCallEnd::NoRoom => "no_room",
        NexusCallEnd::Unsupported => "unsupported",
        NexusCallEnd::Unreachable => "unreachable",
        NexusCallEnd::Failed => "failed",
    }
}

fn dispatch_request(
    home: NexusTaskHome,
    task: NexusTask,
    counted_as: Option<WorkerDeploymentVersionRef>,
    remaining: Duration,
) -> Result<wire::DispatchNexusTaskRequest> {
    let mut request = nexus_task_to_proto_request(&task.request)?;
    request.header.extend(task.header);
    Ok(wire::DispatchNexusTaskRequest {
        protocol_version: PROTOCOL_VERSION,
        namespace_id: task.origin.namespace_id.0.as_bytes().to_vec(),
        task_queue: task.token.task_queue,
        bundle_id: home.bundle.0,
        epoch: home.epoch.0,
        remaining: Some(remaining.try_into()?),
        request: Some(request),
        counted_as: counted_as.map(|version| WorkerDeploymentVersion {
            deployment_name: version.deployment_name,
            build_id: version.build_id,
        }),
    })
}

fn call_end(answer: wire::DispatchNexusTaskResponse) -> Result<NexusCallEnd> {
    Ok(match answer.result.context("the home's answer is empty")? {
        Outcome::Completed(response) => {
            NexusCallEnd::Answered(NexusWorkerAnswer::Completed(response))
        }
        Outcome::Failed(wire::NexusTaskFailure {
            error: None,
            failure: None,
        }) => bail!("the home's answer names no failure"),
        Outcome::Failed(wire::NexusTaskFailure { error, failure }) => {
            NexusCallEnd::Answered(NexusWorkerAnswer::Failed { error, failure })
        }
        Outcome::Unanswered(reason) => match wire::NexusTaskUnanswered::try_from(reason) {
            Ok(wire::NexusTaskUnanswered::TimedOut) => NexusCallEnd::TimedOut,
            Ok(wire::NexusTaskUnanswered::NotHome | wire::NexusTaskUnanswered::Moved) => {
                NexusCallEnd::Moved
            }
            Ok(wire::NexusTaskUnanswered::Unspecified) | Err(_) => {
                bail!("the home gave no known reason")
            }
        },
    })
}

type FindHold = dyn Fn(NamespaceId, &TaskQueueName) -> Option<NexusQueueHold> + Send + Sync;

/// Takes the Nexus tasks of other nodes for the queues that this node holds.
pub struct NexusDispatchGrpc {
    broker: NexusTaskBroker,
    hold: Arc<FindHold>,
    waiters: NexusHttpWaiterRegistry,
    long_polls: LongPollGate,
    peer: Option<Arc<PeerOfferEndpoint>>,
}

impl fmt::Debug for NexusDispatchGrpc {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("NexusDispatchGrpc").finish_non_exhaustive()
    }
}

impl NexusDispatchGrpc {
    /// Serve from `runtime`. `waiters` are those of this node's `WorkflowService`, which
    /// brings the workers' answers, and `long_polls` is the gate of its polls. Every call
    /// ends when that gate stops. Without a `peer` the node has no fleet, and the service
    /// answers as if it didn't exist.
    pub fn new<R: RunRepository + 'static>(
        runtime: Arc<TokeiraRuntime<R>>,
        waiters: NexusHttpWaiterRegistry,
        long_polls: LongPollGate,
        peer: Option<Arc<PeerOfferEndpoint>>,
    ) -> Self {
        Self {
            broker: runtime.nexus_task_broker(),
            hold: Arc::new(move |namespace_id, task_queue| {
                runtime.nexus_queue_hold(namespace_id, task_queue)
            }),
            waiters,
            long_polls,
            peer,
        }
    }

    /// Admit peers only, and take a call's place before its body is read.
    pub fn into_service(self) -> OfferGate<NexusTaskDispatchServer<Self>> {
        let peer = self.peer.clone();
        OfferGate::new(
            NexusTaskDispatchServer::new(self)
                .max_decoding_message_size(MAX_MESSAGE)
                .max_encoding_message_size(MAX_MESSAGE),
            peer,
        )
    }
}

fn malformed<E>(_: E) -> Status {
    Status::invalid_argument("malformed Nexus task")
}

fn relayed_task(call: wire::DispatchNexusTaskRequest) -> Result<RelayedNexusTask, Status> {
    let remaining = call.remaining.ok_or_else(|| malformed(()))?;
    let remaining = Duration::try_from(remaining).map_err(malformed)?;
    let request = call.request.ok_or_else(|| malformed(()))?;
    if call.task_queue.is_empty() || remaining.is_zero() || request.variant.is_none() {
        return Err(malformed(()));
    }
    Ok(RelayedNexusTask {
        namespace_id: NamespaceId(Uuid::from_slice(&call.namespace_id).map_err(malformed)?),
        task_queue: TaskQueueName(call.task_queue),
        request,
        remaining: remaining.min(LONGEST_WAIT),
        counted_as: call.counted_as.map(|version| WorkerDeploymentVersionRef {
            deployment_name: version.deployment_name,
            build_id: version.build_id,
        }),
    })
}

#[tonic::async_trait]
impl NexusTaskDispatch for NexusDispatchGrpc {
    async fn dispatch_nexus_task(
        &self,
        request: Request<wire::DispatchNexusTaskRequest>,
    ) -> Result<Response<wire::DispatchNexusTaskResponse>, Status> {
        let call = request.into_inner();
        if call.protocol_version != PROTOCOL_VERSION {
            return Err(Status::unimplemented("unknown version of the call"));
        }
        let (bundle, epoch) = (call.bundle_id, call.epoch);
        let task = relayed_task(call)?;
        let hold = (self.hold)(task.namespace_id, &task.task_queue)
            .filter(|hold| hold.bundle.0 == bundle && hold.epoch.0 == epoch);
        let Some(hold) = hold else {
            return Ok(unanswered(wire::NexusTaskUnanswered::NotHome));
        };
        // The call would end below as well. But until then a poll that is still open could
        // take the task on another thread, and its handler would run for nobody. This
        // comes after the look for the queue, because a sender that hears that the queue
        // has moved can follow it at once.
        self.long_polls.admit_wait()?;
        let ends = Instant::now() + task.remaining;
        let mut waiter = self.waiters.register();
        // The sender can end the call at any await, and dropping the lease then takes the
        // task from the workers.
        let published = tokio::select! {
            biased;
            published = self.broker.publish_relayed(task, waiter.id().to_owned()) => published,
            // It can wait for the namespace's versions for as long as the window lasts.
            () = self.long_polls.stopped() => return Err(stopping()),
        };
        let lease = match published {
            Ok(lease) => lease,
            Err(NexusHomeRefusal::NoRoom) => {
                return Err(Status::resource_exhausted(
                    "too many Nexus tasks wait at this node",
                ));
            }
            Err(NexusHomeRefusal::TimedOut) => {
                return Ok(unanswered(wire::NexusTaskUnanswered::TimedOut));
            }
        };
        let end = tokio::select! {
            biased;
            answer = waiter.outcome() => {
                lease.end().await;
                return answered(answer);
            }
            () = sleep_until(ends) => Ok(unanswered(wire::NexusTaskUnanswered::TimedOut)),
            () = lease.moved(&hold) => Ok(unanswered(wire::NexusTaskUnanswered::Moved)),
            // At once, also while a worker is busy with the task. The worker's answer is a
            // new call, which this node no longer accepts, and the sender's window runs on
            // meanwhile. A window that ends without an answer counts towards the pause of
            // the endpoint, and one whose home was unavailable doesn't. To wait for an
            // answer that may come would cost the sender just that time, because it counts
            // its pause before the next call from this end.
            () = self.long_polls.stopped() => Err(stopping()),
        };
        if lease.end().await {
            return end;
        }
        // On another thread a worker's answer has just taken the task and is about to get
        // here. That worker hears OK, so this answer counts and not the end above.
        timeout(LAST_STEP, waiter.outcome())
            .await
            .map_or(end, answered)
    }
}

/// What the sender hears once a worker's answer has got to the waiter.
fn answered(
    answer: Result<NexusWorkerAnswer, RecvError>,
) -> Result<Response<wire::DispatchNexusTaskResponse>, Status> {
    let outcome = match answer {
        Ok(NexusWorkerAnswer::Completed(response)) => Outcome::Completed(response),
        Ok(NexusWorkerAnswer::Failed { error, failure }) => {
            Outcome::Failed(wire::NexusTaskFailure { error, failure })
        }
        Err(_) => return Err(Status::unavailable("nobody waits for the answer")),
    };
    Ok(dispatch_response(outcome))
}

/// The sender takes this for a home that can't be reached. It looks for the queue's next
/// home a second later, and gives the task to that.
fn stopping() -> Status {
    Status::unavailable("this node is stopping")
}

fn unanswered(reason: wire::NexusTaskUnanswered) -> Response<wire::DispatchNexusTaskResponse> {
    dispatch_response(Outcome::Unanswered(reason.into()))
}

fn dispatch_response(outcome: Outcome) -> Response<wire::DispatchNexusTaskResponse> {
    Response::new(wire::DispatchNexusTaskResponse {
        result: Some(outcome),
    })
}
