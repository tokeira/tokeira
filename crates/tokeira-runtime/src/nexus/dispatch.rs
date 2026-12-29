//! Takes a Nexus task to the node where its queue's workers poll.
//!
//! The node that waits for a worker's answer need not be the home of the task's queue.
//! It keeps the task's route in its broker, as for a task of one of its own queues, and
//! a carrier takes the task to the home and brings the answer back. Temporal's history
//! service keeps the same call open to its matching service
//! (`service/matching/matching_engine.go:2645-2718 @ v1.32.0`).
//!
//! The route owns the carrier. The route goes when the answer has come, the caller has
//! gone away or its shard has left the node. The carrier then ends its call, and the home
//! takes the task back from its workers. Only the home's broker decides which worker gets
//! the task, so two nodes never have to agree on it.
//!
//! The home puts such a task before its own workers and never sends it on. A node without
//! other nodes has no carriers. Its tasks go straight to its own workers.

use std::{
    collections::{HashSet, VecDeque},
    fmt,
    future::pending,
    sync::{Arc, Mutex, MutexGuard},
    time::Duration,
};

use async_trait::async_trait;
use prost::Message;
use time::OffsetDateTime;
use tokeira_kernel::WorkerDeploymentVersionRef;
use tokeira_proto::{
    failure as failure_proto,
    public::temporal::api::nexus::v1::{HandlerError, Request, Response},
};
use tokeira_storage::OperationRow;
use tokeira_types::{IncarnationId, NamespaceId, ShardEpoch, ShardId, TaskQueueName};
use tokio::{
    sync::{OwnedSemaphorePermit, Semaphore},
    time::{Instant, error::Elapsed, sleep, sleep_until},
};
use tokio_util::sync::{CancellationToken, DropGuard};

use super::{
    NexusBrokerState, NexusDeliveryAuthority, NexusDispatch, NexusHttpDispatchLease, NexusQueueKey,
    NexusTask, NexusTaskBroker, NexusTaskCorrelation, NexusTaskRequest, NexusTaskToken,
    WaitingNexusTask, timeout_headers, worker_headers,
};
use crate::{
    discovery::{PlacementQueueHomes, QueueHome},
    shard::ShardAcquisition,
};

#[cfg(test)]
#[path = "dispatch_tests.rs"]
mod tests;

/// How long a carrier waits before it looks for the queue's home again.
///
/// It goes on until the window ends, where v1.32.0's client gives up after one more try
/// (`common/util.go:49-50 @ v1.32.0`). There a lost host's queues have a new host at
/// once. Here nobody owns them until the lost node's lease has run out, and attempts that
/// failed in the meantime would only grow the backoff before the next one.
pub(crate) const SEND_AGAIN: Duration = Duration::from_secs(1);

/// Nexus can queue about forty endpoints at their limit of one hundred
/// each. Queries use the same bound for a separate pool of open relays
/// because their arguments and reply channels live until the call ends.
const RELAYED_AT_ONCE: usize = 4096;

/// Each pool bounds retained request bytes independently. A Nexus
/// worker takes the bytes at claim. A query keeps its charge through
/// reply, even with a waiting worker, because it can change routes.
const RELAYED_BYTES: usize = 256 * 1024 * 1024;

/// The node that holds a task queue, as this node's routes name it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct NexusTaskHome {
    /// The node to ask.
    pub node: IncarnationId,
    /// The bundle that the queue belongs to.
    pub bundle: ShardId,
    /// The epoch at which the node holds the bundle.
    pub epoch: ShardEpoch,
}

/// What a worker answered to a Nexus task, before anyone has judged it.
#[derive(Clone, Debug, PartialEq)]
pub enum NexusWorkerAnswer {
    /// `RespondNexusTaskCompleted`.
    Completed(Response),
    /// `RespondNexusTaskFailed`. Older workers send a handler error, newer ones a failure.
    Failed {
        /// The handler error of an older worker.
        error: Option<HandlerError>,
        /// The failure of a newer worker.
        failure: Option<failure_proto::Failure>,
    },
}

/// How a call to a queue's home ended.
#[derive(Clone, Debug, PartialEq)]
pub enum NexusCallEnd {
    /// A worker answered.
    Answered(NexusWorkerAnswer),
    /// No answer came in time, by the clock of the home or of the connection.
    TimedOut,
    /// The node isn't the queue's home, or gave the queue up before a worker had the task,
    /// or the routes named another home before the call had left this node.
    Moved,
    /// The home has no room for another call.
    NoRoom,
    /// The node runs a release that lacks the call.
    Unsupported,
    /// The node couldn't be reached, or the connection broke, or the node is stopping.
    Unreachable,
    /// The home answered with an error of its own, or with something that can't be read.
    /// The worker may have had the task, so it isn't sent again.
    Failed,
}

/// Reaches the other nodes of a fleet, and gives their workers' answers to the callers
/// that wait at this node.
#[async_trait]
pub trait NexusTaskPeers: fmt::Debug + Send + Sync {
    /// The other node that holds `bundle` by the routes of this moment. `None` while
    /// nobody holds it, or when the routes name this node, which knows better itself.
    fn home(&self, bundle: ShardId) -> Option<NexusTaskHome>;

    /// Give `task` to its queue's home and wait for up to `remaining` for the end of the
    /// call. Dropping the future ends the call, and the home takes the task back.
    ///
    /// `counted_as` is the version under which this node reports the task as demand for
    /// workers. The home reports it for every other version.
    async fn dispatch(
        &self,
        home: NexusTaskHome,
        task: NexusTask,
        counted_as: Option<WorkerDeploymentVersionRef>,
        remaining: Duration,
    ) -> NexusCallEnd;

    /// A peer without this method triggers immediate sticky fallback or
    /// a retry at the normal home within the original budget.
    async fn dispatch_query(
        &self,
        _home: NexusTaskHome,
        _query: &crate::RelayedQuery,
        _remaining: Duration,
    ) -> crate::QueryCallEnd {
        crate::QueryCallEnd::Retry
    }

    /// Give `answer` to whoever waits for the task `task_id` at this node. It does what a
    /// worker's own answer to this node does, and may find that nobody waits any more.
    async fn settle(&self, task_id: &str, answer: NexusWorkerAnswer);
}

/// How the time to answer a Nexus task ended without an answer.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum NexusWindowEnd {
    /// The task was with its queue's home. No worker took it, or the one that did kept
    /// silent. The caller can't tell, as in v1.32.0.
    #[default]
    Unanswered,
    /// The queue had no home, or the home couldn't be reached.
    Unreachable,
    /// The home had no room.
    NoRoom,
    /// The home answered with an error of its own.
    Failed,
    /// The home runs a release that lacks the call, so the task was never sent.
    Unsupported,
}

impl NexusWindowEnd {
    /// The type and the message of the handler error that the caller gets, as v1.32.0's
    /// frontend gives it for a timeout and for a failed call to matching
    /// (`service/frontend/nexus_handler.go:450-455,483-486` and
    /// `common/nexus/failure.go:348-355,366-373,398-405 @ v1.32.0`). `None` if the attempt
    /// doesn't count.
    #[must_use]
    pub fn handler_error(self) -> Option<(&'static str, &'static str)> {
        match self {
            Self::Unanswered => Some(("UPSTREAM_TIMEOUT", "upstream timeout")),
            Self::Unreachable => Some(("UNAVAILABLE", "service unavailable")),
            Self::NoRoom => Some(("RESOURCE_EXHAUSTED", "resource exhausted")),
            Self::Failed => Some(("INTERNAL", "internal error")),
            Self::Unsupported => None,
        }
    }

    /// Whether the failure is laid at the endpoint's door. Six of them in a row pause the
    /// endpoint for a minute. The task must have got to a home of the queue for that: a
    /// home that is missing or full says nothing about the workers, and the pause would
    /// go on long after the queue has a home again. v1.32.0 counts a failed call to
    /// matching as well (`components/nexusoperations/executors.go:1023-1047 @ v1.32.0`).
    pub(crate) fn counts_against_endpoint(self) -> bool {
        matches!(self, Self::Unanswered | Self::Failed)
    }

    /// Count the end of a wait for which no call to the queue's home was open.
    pub fn record(self) {
        crate::metrics::record_nexus_unsent_task(match self {
            Self::Unanswered => return,
            Self::Unreachable => "unreachable",
            Self::NoRoom => "no_room",
            Self::Failed => "failed",
            Self::Unsupported => "unsupported",
        });
    }
}

/// What this node knows about the delivery of a workflow's Nexus task.
#[derive(Debug)]
pub(crate) enum NexusDeliveryState {
    /// Nothing. It was never sent, or its answer has come, or it belongs to an earlier
    /// hold on the shard.
    Unknown,
    /// A worker still has time to answer.
    Open,
    /// The time to answer is over, and this is how it ended.
    Over(NexusDeliveryAuthority, NexusWindowEnd),
}

/// This node's hold on a task queue's bundle, under one acquisition.
#[derive(Clone, Debug)]
pub struct NexusQueueHold {
    /// The bundle that the queue belongs to.
    pub bundle: ShardId,
    /// The epoch at which this node holds it.
    pub epoch: ShardEpoch,
    home: QueueHome,
}

/// A task that another node gives to this one, the home of its queue.
#[derive(Clone, Debug)]
pub struct RelayedNexusTask {
    /// The queue's namespace.
    pub namespace_id: NamespaceId,
    /// The queue.
    pub task_queue: TaskQueueName,
    /// What the worker gets.
    pub request: Request,
    /// What is left of the time to answer.
    pub remaining: Duration,
    /// The version under which the sender reports the task as demand for workers itself.
    pub counted_as: Option<WorkerDeploymentVersionRef>,
}

/// Why the home of a queue didn't take a task.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum NexusHomeRefusal {
    /// It keeps as many tasks of other nodes as it may, and no worker waits for this one.
    NoRoom,
    /// The namespace's versions weren't known before the time to answer was over.
    TimedOut,
}

/// A task that this node keeps for another one. Dropping it takes the task away from the
/// workers, and an answer to it is then unknown.
#[derive(Debug)]
pub struct RelayedNexusLease {
    queue: NexusQueueKey,
    lease: NexusHttpDispatchLease,
    _place: Option<OwnedSemaphorePermit>,
}

/// What a carrier needs to find a queue's home: the queues that this node holds, and the
/// other nodes.
#[derive(Clone, Debug)]
pub(crate) struct Fleet {
    pub(crate) homes: Arc<PlacementQueueHomes>,
    pub(crate) peers: Arc<dyn NexusTaskPeers>,
}

/// The room for tasks of other nodes.
#[derive(Debug)]
pub(super) struct RelayedLimits {
    calls: Arc<Semaphore>,
    bytes: Arc<Semaphore>,
}

impl Default for RelayedLimits {
    fn default() -> Self {
        Self {
            calls: Arc::new(Semaphore::new(RELAYED_AT_ONCE)),
            bytes: Arc::new(Semaphore::new(RELAYED_BYTES)),
        }
    }
}

/// Kept with a waiting task of another node.
#[derive(Debug)]
pub(super) struct Relayed {
    counted_as: Option<WorkerDeploymentVersionRef>,
    /// Its share of [`RELAYED_BYTES`]. A worker that takes the task takes the bytes away
    /// from this node.
    _bytes: Option<OwnedSemaphorePermit>,
}

impl Relayed {
    /// Whether the sender reports the task as demand for the version that `key` waits
    /// for. It knows the version of the run that sent the task, and this node may have
    /// chosen another one for the queue. Then only this node can report it.
    pub(super) fn is_counted_elsewhere(&self, key: &NexusQueueKey) -> bool {
        self.counted_as.as_ref().is_some_and(|version| {
            let queue = (key.deployment.as_ref(), key.build_id.as_ref());
            matches!(queue, (Some(deployment), Some(build_id))
                if deployment.0 == version.deployment_name && build_id.0 == version.build_id)
        })
    }
}

/// When the wait for a worker's answer began and when it ends.
#[derive(Clone, Copy, Debug)]
pub(super) struct Window {
    pub(super) began: Instant,
    pub(super) ends: Instant,
}

impl Window {
    fn of(length: Duration) -> Self {
        let began = Instant::now();
        Self {
            began,
            ends: began + length,
        }
    }

    /// The window of a call with `budget` for the whole request, as
    /// [`NexusDeliveryAuthority::new`] takes it.
    pub(super) fn of_call(budget: Duration) -> Self {
        Self::of(budget.saturating_sub(Duration::from_secs(1)))
    }

    pub(super) fn of_delivery(delivery: &NexusDeliveryAuthority) -> Self {
        Self {
            began: delivery.dispatched_at,
            ends: delivery.expires_at,
        }
    }

    /// Write what is left of the caller's time into the headers that the worker gets.
    pub(super) fn write_headers(&self, task: &mut NexusTask) {
        let now = Instant::now();
        let waited = now - self.began;
        let remaining = self.ends.saturating_duration_since(now);
        match &mut task.request {
            NexusTaskRequest::Http(request) => {
                timeout_headers(&mut request.header, waited, remaining);
            }
            // The sender has reduced the times by the task's stay there.
            NexusTaskRequest::Relayed { request, .. } => {
                timeout_headers(&mut request.header, waited, remaining);
            }
            request => worker_headers(&mut task.header, request, waited, remaining),
        }
    }
}

/// Kept with the route of a task that a carrier has. Dropping it ends the carrier.
#[derive(Debug)]
pub(super) struct Carried {
    progress: Arc<Mutex<Progress>>,
    _gone: DropGuard,
}

/// What a carrier tells the owner of the route, and the other way round.
#[derive(Debug)]
struct Progress {
    /// How the window would end at this moment. Once the window is over it doesn't change
    /// any more, so whoever records the end can read it more than once.
    end: NexusWindowEnd,
    /// A call to another node is open.
    calling: bool,
    /// The operation has ended during that call. A worker may have the task, and its
    /// answer has to succeed although nobody needs it any more
    /// (`tests/nexus_workflow_test.go:1457-1474 @ v1.32.0`).
    answer_unneeded: bool,
}

impl Default for Progress {
    fn default() -> Self {
        Self {
            // Before the first call the queue has no home as far as this node knows.
            end: NexusWindowEnd::Unreachable,
            calling: false,
            answer_unneeded: false,
        }
    }
}

struct Carrier {
    broker: NexusTaskBroker,
    fleet: Fleet,
    task_id: String,
    namespace_id: NamespaceId,
    task_queue: TaskQueueName,
    window: Window,
    counted_as: Option<WorkerDeploymentVersionRef>,
    /// It outlives the carrier with the route.
    progress: Arc<Mutex<Progress>>,
}

/// Where a carrier's task is.
enum At {
    /// Before this node's own workers, while it holds the queue.
    Home(NexusQueueHold),
    Hand(NexusTask),
}

impl NexusQueueHold {
    // A poll can reach the offer before the loss wakes its sender.
    pub(crate) fn valid(&self) -> bool {
        self.home.valid()
    }

    /// Resolves when the node has lost the queue.
    pub(crate) async fn lost(&self) {
        self.home.retired().await;
    }
}

impl PlacementQueueHomes {
    /// The bundle of a queue, and this node's hold on it if it has one. Nexus tasks have
    /// the same home as the workflow tasks of a queue with that name.
    pub(crate) fn nexus_home(
        &self,
        namespace_id: NamespaceId,
        task_queue: &TaskQueueName,
    ) -> (ShardId, Option<NexusQueueHold>) {
        let (partitions, bundles) = *self.counts.read().expect("queue placement lock poisoned");
        let partition =
            tokeira_types::workflow_queue_partition(namespace_id, &task_queue.0, partitions);
        let bundle = tokeira_types::bundle_for_partition(partition, bundles);
        let owner = self.owner.read().expect("shard owner lock poisoned");
        let hold = owner
            .acquisition(bundle)
            .filter(|acquisition| owner.acquisition_active(acquisition))
            .map(|acquisition| NexusQueueHold {
                bundle,
                epoch: acquisition.epoch,
                home: hold_on(acquisition),
            });
        (bundle, hold)
    }
}

fn hold_on(acquisition: ShardAcquisition) -> QueueHome {
    QueueHome {
        id: acquisition.shard_id,
        generation: acquisition.generation,
        cancel: acquisition.cancel,
        deadline: acquisition.deadline,
    }
}

impl NexusBrokerState {
    /// How the wait for `task_id` would end now. It is [`NexusWindowEnd::Unanswered`] for
    /// a task that never leaves this node.
    pub(super) fn window_end(&self, task_id: &str) -> NexusWindowEnd {
        self.carried
            .get(task_id)
            .map(|carried| progress(&carried.progress).end)
            .unwrap_or_default()
    }

    /// The operation of the task `task_id` has ended. Whether the task stays all the same,
    /// because another node may have given it to a worker already.
    pub(super) fn outlives_operation(&self, task_id: &str) -> bool {
        self.carried.get(task_id).is_some_and(|carried| {
            let mut progress = progress(&carried.progress);
            progress.answer_unneeded = progress.calling;
            progress.calling
        })
    }
}

fn progress(shared: &Mutex<Progress>) -> MutexGuard<'_, Progress> {
    shared.lock().expect("carrier progress lock poisoned")
}

impl NexusTaskBroker {
    pub(crate) fn query_fleet(&self) -> Option<Fleet> {
        self.fleet.get().cloned()
    }

    pub(crate) fn query_permits(
        &self,
        bytes: usize,
    ) -> Option<(OwnedSemaphorePermit, OwnedSemaphorePermit)> {
        Some((
            self.relayed_queries
                .calls
                .clone()
                .try_acquire_owned()
                .ok()?,
            self.relayed_queries
                .bytes
                .clone()
                .try_acquire_many_owned(bytes.try_into().ok()?)
                .ok()?,
        ))
    }

    /// Take tasks to other nodes from now on when their queues are at home there.
    pub(crate) fn join_fleet(&self, fleet: Fleet) {
        if self.fleet.set(fleet).is_err() {
            tracing::error!("the Nexus broker already belongs to a fleet");
        }
    }

    /// Where the delivery of `row` is. The lock and the clock are the ones by which a
    /// worker's answer is taken or refused, so an answer and the end never both count.
    pub(crate) async fn delivery_state(&self, row: &OperationRow) -> NexusDeliveryState {
        let inner = self.inner.lock().await;
        match inner.delivery(&row.incarnation) {
            Some((_, delivery)) if !delivery.attempt.acquisition.valid() => {
                NexusDeliveryState::Unknown
            }
            Some((_, delivery)) if Instant::now() < delivery.expires_at => NexusDeliveryState::Open,
            Some((task_id, delivery)) => {
                NexusDeliveryState::Over(delivery.clone(), inner.window_end(task_id))
            }
            None => NexusDeliveryState::Unknown,
        }
    }

    /// The time that the caller of an HTTP request, or a compute attempt, still has.
    pub(super) fn http_window(&self, request: &NexusTaskRequest) -> Window {
        Window::of(match request {
            NexusTaskRequest::Http(request) => (request.dispatch_deadline - self.wall_now())
                .max(time::Duration::ZERO)
                .unsigned_abs(),
            _ => crate::MATCHING_CALL_TIMEOUT,
        })
    }

    fn wall_now(&self) -> OffsetDateTime {
        self.registry
            .read()
            .expect("deployment registry lock poisoned")
            .as_ref()
            .map_or_else(OffsetDateTime::now_utc, crate::DeploymentRegistry::now)
    }

    /// Give `task`, whose route is in place, to a carrier. A workflow's task has a
    /// `caller`, and the loss of its shard ends the delivery.
    pub(super) fn carry(
        &self,
        inner: &mut NexusBrokerState,
        queue: NexusQueueKey,
        task: NexusTask,
        window: Window,
        caller: Option<NexusDeliveryAuthority>,
    ) {
        let (caller, counted_as) = caller
            .map(|delivery| (hold_on(delivery.attempt.acquisition), delivery.counted_as))
            .unzip();
        let gone = CancellationToken::new();
        let shared = Arc::<Mutex<Progress>>::default();
        let task_id = task.token.task_id.clone();
        // So that the end of the run or of the operation finds the task wherever it is.
        inner.index_offer(&queue, &task_id);
        inner.carried.insert(
            task_id.clone(),
            Carried {
                progress: shared.clone(),
                _gone: gone.clone().drop_guard(),
            },
        );
        let carrier = Carrier {
            broker: self.clone(),
            fleet: self
                .fleet
                .get()
                .expect("only a node of a fleet carries tasks")
                .clone(),
            task_id,
            namespace_id: queue.namespace_id,
            task_queue: queue.task_queue,
            window,
            counted_as: counted_as.flatten(),
            progress: shared,
        };
        let shutdown = self
            .shutdown
            .as_ref()
            .expect("a fleet's broker belongs to a runtime stack");
        let stopping = shutdown.cancellation_token();
        let _carrier = shutdown.spawn(async move {
            // Nothing in here changes what a caller or a run knows, so it may stop
            // anywhere. The answer is applied afterwards, because taking the route for it
            // cancels `gone`.
            let answer = tokio::select! {
                biased;
                () = gone.cancelled() => None,
                () = stopping.cancelled() => None,
                () = sleep_until(window.ends) => None,
                () = lost(caller.as_ref()) => {
                    carrier.broker.forget(&carrier.task_id).await;
                    None
                }
                answer = carrier.carry(task) => answer,
            };
            if let Some(answer) = answer {
                carrier.fleet.peers.settle(&carrier.task_id, answer).await;
                return;
            }
            // The peers count the calls that end by themselves. This one was cut off,
            // because the home measures the time from the call's arrival and is always a
            // little late with its own word on the end. The waiter's clock may have come
            // first above, so the time decides here and not the branch.
            if window.ends <= Instant::now() && progress(&carrier.progress).calling {
                crate::metrics::record_nexus_dispatch_call("timed_out");
            }
            if carrier.call_ended() {
                carrier.broker.forget(&carrier.task_id).await;
            }
        });
    }

    /// Put a carried task before this node's own workers. It comes back if its version
    /// can't be chosen yet, and `None` means that it stays here.
    async fn place_here(&self, mut task: NexusTask, carrier: &Carrier) -> Option<NexusTask> {
        let dispatch = match self
            .own_queue(carrier.namespace_id, carrier.task_queue.clone())
            .await
        {
            Ok(dispatch) => dispatch,
            Err(error) => {
                tracing::debug!(%error, "no version for a Nexus task yet");
                return Some(task);
            }
        };
        let mut inner = self.inner.lock().await;
        let Some(
            NexusTaskCorrelation::Workflow { origin, .. }
            | NexusTaskCorrelation::Http { origin, .. }
            | NexusTaskCorrelation::WorkerCompute { origin, .. },
        ) = inner.outstanding.get_mut(&task.token.task_id)
        else {
            // The route went during the read, and the carrier ends with it.
            return None;
        };
        // The answer of a scoped worker is authorized against the version that got it.
        task.origin = dispatch.key.worker_task_origin();
        origin.clone_from(&task.origin);
        let (key, wake, recent_poll) = self.enqueue(
            &mut inner,
            dispatch.key,
            WaitingNexusTask::new(task, dispatch.snapshot).within(Some(carrier.window)),
        );
        drop(inner);
        self.record_publication(&key, recent_poll);
        wake.notify_waiters();
        None
    }

    /// Take a task back from this node's waiting ones. `None` if a worker already has it.
    /// The route stays.
    async fn take_back(
        &self,
        namespace_id: NamespaceId,
        task_queue: &TaskQueueName,
        task_id: &str,
    ) -> Option<NexusTask> {
        let mut inner = self.inner.lock().await;
        // A new routing may have moved it to another version of the same queue.
        let (key, at) = inner
            .ready
            .iter()
            .filter(|(key, _)| key.namespace_id == namespace_id && key.task_queue == *task_queue)
            .find_map(|(key, ready)| {
                ready
                    .iter()
                    .position(|waiting| waiting.task.token.task_id == task_id)
                    .map(|at| (key.clone(), at))
            })?;
        let ready = inner.ready.get_mut(&key)?;
        let waiting = ready.remove(at)?;
        if ready.is_empty() {
            inner.ready.remove(&key);
        }
        drop(inner);
        self.record_removal(&key);
        Some(waiting.task)
    }

    /// Drop the route of an operation's task, and the task if it still waits here.
    async fn forget(&self, task_id: &str) {
        let mut inner = self.inner.lock().await;
        self.remove_routes(&mut inner, &HashSet::from([task_id.to_owned()]));
    }

    /// Put a task of another node before this node's workers. The answer goes to the
    /// waiter `waiter_id`, like the answer to a request over HTTP. The caller has checked
    /// that this node holds the queue.
    ///
    /// Beyond 4,096 tasks or 256 MiB of requests it takes a task only while more workers
    /// wait for its queue than tasks do, because such a task is gone at once. Callers of
    /// queues without workers can't use up the room of the others in this way.
    pub async fn publish_relayed(
        &self,
        task: RelayedNexusTask,
        waiter_id: String,
    ) -> Result<RelayedNexusLease, NexusHomeRefusal> {
        let place = self.relayed.calls.clone().try_acquire_owned().ok();
        let bytes = u32::try_from(task.request.encoded_len())
            .ok()
            .and_then(|size| self.relayed.bytes.clone().try_acquire_many_owned(size).ok());
        let window = Window::of(task.remaining);
        let NexusDispatch { key, snapshot, .. } = self
            .own_queue_within(task.namespace_id, task.task_queue.clone(), task.remaining)
            .await
            .map_err(|_| NexusHomeRefusal::TimedOut)?;
        let within_limits = place.is_some() && bytes.is_some();
        let task_id = self.identities.next_uuid().to_string();
        let origin = key.worker_task_origin();
        let deadline = self.wall_now() + task.remaining;
        let mut waiting = WaitingNexusTask::new(
            NexusTask {
                token: NexusTaskToken {
                    namespace_id: task.namespace_id.0.to_string(),
                    task_queue: task.task_queue.0,
                    task_id: task_id.clone(),
                },
                request: NexusTaskRequest::Relayed {
                    request: Box::new(task.request),
                    deadline,
                },
                header: Default::default(),
                origin: origin.clone(),
            },
            snapshot,
        )
        .within(Some(window));
        waiting.relayed = Some(Relayed {
            counted_as: task.counted_as,
            _bytes: bytes,
        });
        let mut inner = self.inner.lock().await;
        // Under the lock that also puts the task in. Otherwise a thousand calls that come
        // together would all count on the same worker.
        if !within_limits
            && self.waiting_polls(&key) <= inner.ready.get(&key).map_or(0, VecDeque::len)
        {
            return Err(NexusHomeRefusal::NoRoom);
        }
        inner.outstanding.insert(
            task_id.clone(),
            NexusTaskCorrelation::Http { waiter_id, origin },
        );
        let lease = RelayedNexusLease {
            queue: key.clone(),
            lease: NexusHttpDispatchLease {
                task_id: Some(task_id),
                broker: self.clone(),
            },
            _place: place,
        };
        let (key, wake, recent_poll) = self.enqueue(&mut inner, key, waiting);
        drop(inner);
        self.record_publication(&key, recent_poll);
        wake.notify_waiters();
        Ok(lease)
    }

    /// [`Self::own_queue`] for a caller who waits up to `budget` for a namespace whose
    /// versions this node hasn't read yet.
    pub(super) async fn own_queue_within(
        &self,
        namespace_id: NamespaceId,
        task_queue: TaskQueueName,
        budget: Duration,
    ) -> Result<NexusDispatch, Elapsed> {
        let registry = self
            .registry
            .read()
            .expect("deployment registry lock poisoned")
            .clone();
        let Some(registry) = registry else {
            return Ok(NexusDispatch::fixed(NexusQueueKey::unversioned(
                namespace_id,
                task_queue,
            )));
        };
        let snapshot = registry.wait_for_routing(namespace_id, budget).await?;
        Ok(self.dispatch_from_snapshot(namespace_id, task_queue, snapshot))
    }
}

impl RelayedNexusLease {
    /// Resolves when this node has lost the queue and no worker has the task. A worker
    /// that has it may still answer here, so then it never resolves.
    pub async fn moved(&self, hold: &NexusQueueHold) {
        hold.lost().await;
        let NexusHttpDispatchLease { task_id, broker } = &self.lease;
        let task_id = task_id.as_deref().expect("held until the lease ends");
        if broker
            .take_back(self.queue.namespace_id, &self.queue.task_queue, task_id)
            .await
            .is_none()
        {
            pending().await
        }
    }

    /// Take the task away from the workers now. Dropping the lease does it a little
    /// later, for a call that the other side has ended.
    ///
    /// Returns whether the task was still unanswered. If not, a worker's answer has
    /// taken it and gets to the waiter at any moment, if it isn't there yet. That worker
    /// hears that its answer counts.
    pub async fn end(mut self) -> bool {
        let NexusHttpDispatchLease { task_id, broker } = &self.lease;
        let id = task_id.as_deref().expect("held until the lease ends");
        // The lease keeps the task until the lock is there. A caller that goes away
        // before that drops the lease, which then does the rest.
        let mut inner = broker.inner.lock().await;
        let unanswered = inner.outstanding.contains_key(id);
        if unanswered {
            broker.remove_transient_route(&mut inner, id);
        }
        drop(inner);
        self.lease.task_id = None;
        unanswered
    }
}

/// Resolves when the node has lost the caller's shard. Never without one.
async fn lost(caller: Option<&QueueHome>) {
    match caller {
        Some(shard) => {
            shard.retired().await;
        }
        None => pending().await,
    }
}

impl Carrier {
    /// Keep the task with its queue's home until a worker has answered at another node.
    /// `None` once a worker of this node has the task, whose answer comes by itself, or
    /// when a call has ended and nobody needs its answer any more.
    async fn carry(&self, task: NexusTask) -> Option<NexusWorkerAnswer> {
        let mut at = At::Hand(task);
        // The home that said that it lacks the call. Asking it again is of no use.
        let mut lacks_call = None;
        // Two nodes that each take the other for the home would pass the task to and fro
        // without a pause, so only one call may follow another at once.
        let mut followed = false;
        loop {
            let task = match at {
                At::Home(hold) => {
                    hold.lost().await;
                    self.broker
                        .take_back(self.namespace_id, &self.task_queue, &self.task_id)
                        .await?
                }
                At::Hand(task) => task,
            };
            let (bundle, hold) = self.own_home();
            if let Some(hold) = hold {
                self.ends_as(NexusWindowEnd::Unanswered);
                match self.broker.place_here(task, self).await {
                    None => {
                        at = At::Home(hold);
                        continue;
                    }
                    Some(task) => {
                        self.ends_as(NexusWindowEnd::Unreachable);
                        at = At::Hand(task);
                    }
                }
            } else if let Some(home) = self
                .fleet
                .peers
                .home(bundle)
                .filter(|home| lacks_call != Some(*home))
            {
                let end = self.call(home, &task).await;
                if self.call_ended() {
                    return None;
                }
                at = At::Hand(task);
                match end {
                    NexusCallEnd::Answered(answer) => {
                        // The task waits in no queue here. Without this, its answer would
                        // look through the whole queue under the broker's lock.
                        self.broker.inner.lock().await.unqueue(&self.task_id);
                        return Some(answer);
                    }
                    // Only this node's clock ends the window.
                    NexusCallEnd::TimedOut => pending().await,
                    NexusCallEnd::Failed => {
                        self.ends_as(NexusWindowEnd::Failed);
                        pending().await
                    }
                    NexusCallEnd::Moved => {
                        self.ends_as(NexusWindowEnd::Unreachable);
                        let elsewhere = self.own_home().1.is_some()
                            || self.fleet.peers.home(bundle) != Some(home);
                        if elsewhere && !followed {
                            followed = true;
                            continue;
                        }
                    }
                    NexusCallEnd::NoRoom => self.ends_as(NexusWindowEnd::NoRoom),
                    NexusCallEnd::Unsupported => {
                        self.ends_as(NexusWindowEnd::Unsupported);
                        lacks_call = Some(home);
                    }
                    NexusCallEnd::Unreachable => self.ends_as(NexusWindowEnd::Unreachable),
                }
            } else {
                self.finds_no_home();
                at = At::Hand(task);
            }
            followed = false;
            sleep(SEND_AGAIN).await;
        }
    }

    /// Give the task to `home` and wait for the end of the call.
    async fn call(&self, home: NexusTaskHome, task: &NexusTask) -> NexusCallEnd {
        // The call counts as open while its connection is still being made. Nobody can
        // tell the two apart from here.
        self.ends_as(NexusWindowEnd::Unanswered);
        progress(&self.progress).calling = true;
        let mut outgoing = task.clone();
        self.window.write_headers(&mut outgoing);
        let remaining = self.window.ends.saturating_duration_since(Instant::now());
        self.fleet
            .peers
            .dispatch(home, outgoing, self.counted_as.clone(), remaining)
            .await
    }

    /// Note that no call is open any more. Whether the operation has ended meanwhile, so
    /// that nobody needs the route now.
    fn call_ended(&self) -> bool {
        let mut progress = progress(&self.progress);
        progress.calling = false;
        progress.answer_unneeded
    }

    /// What the last call left stays the reason. Above all, a queue whose node of an
    /// earlier release has just gone must not cost the operation an attempt.
    fn finds_no_home(&self) {
        if progress(&self.progress).end == NexusWindowEnd::Unanswered {
            self.ends_as(NexusWindowEnd::Unreachable);
        }
    }

    fn own_home(&self) -> (ShardId, Option<NexusQueueHold>) {
        self.fleet
            .homes
            .nexus_home(self.namespace_id, &self.task_queue)
    }

    fn ends_as(&self, end: NexusWindowEnd) {
        // The driver reads the result under this lock once the window is over, and again
        // after a failed write. So the clock counts only with the lock held: read before,
        // it would let a carrier change the result between two of those reads.
        let mut progress = progress(&self.progress);
        if Instant::now() < self.window.ends {
            progress.end = end;
        }
    }
}
