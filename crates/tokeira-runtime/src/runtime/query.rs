//! Query and update dispatch methods of [`TokeiraRuntime`].
//!
//! This `impl` continuation owns the two read-adjacent worker interactions that
//! must be ordered against a run's pending workflow task (WFT) rather than
//! simply mutating it: consistent queries and synchronous updates. Both are
//! transport-coordinated — the runtime parks a caller on a `oneshot` and the
//! lane/transport layer resolves it — so the contract here is mostly about
//! *when* a request is allowed to reach a worker and how the caller is woken.
//!
//! Key invariants:
//! - A consistent query never observes stale state. While a WFT is in flight
//!   the query is buffered behind a barrier (the run's `last_event_id` at query
//!   time) and only released once the run advances past it; otherwise it is
//!   dispatched directly because the run is quiescent.
//! - Updates are two-phase (admit, then worker-accept). The wait policy decides
//!   whether the caller returns at admission or blocks for the final
//!   resolution. The caller registration is always cleaned up on every error
//!   and timeout path so a failed update cannot leak a parked waiter.
use std::ops::ControlFlow;

use tokeira_kernel::deadline_after;
use tokeira_proto::enums::QueryRejectCondition;

use super::*;
use crate::{
    QueryCallEnd, RelayedQuery, deployment_registry::RoutingSnapshot, errors::UpdateLifecycleError,
};
use tokeira_observability::{QueryDispatchOutcomeLabel, QueryDispatchPathLabel};
use tokeira_types::StickyAffinity;

mod delivery;

/// Resolve a query, history page, activity task by ID or explicitly named
/// workflow operation (including describe) to a published run. A reservation
/// asks the caller to retry only resolution, keeping any explicit ID fixed.
/// An unknown ID returns `None`.
pub async fn resolve_published_run(
    repo: &dyn RunRepository,
    execution: &ExecutionRef,
) -> Result<Option<RunKey>> {
    // Fill an empty ID once before taking the lease (service/history/workflow/cache/cache.go:473-485,
    // service/history/api/queryworkflow/api.go:52-73, service/history/api/get_workflow_util.go:43-67
    // and service/history/api/activity_util.go:26-40 @ v1.32.0). A committed
    // close can already name a successor that is still awaiting publication.
    let Some(run) = repo
        .lookup_run(
            execution.namespace_id,
            &execution.workflow_id,
            execution.run_id,
        )
        .await?
    else {
        return Ok(None);
    };
    if run.reserved.is_some() {
        return Err(crate::CurrentRunChanged.into());
    }
    Ok(Some(run.published))
}

fn query_sticky_deadline(
    enqueued_at: OffsetDateTime,
    schedule_to_start_timeout: Duration,
) -> OffsetDateTime {
    deadline_after(enqueued_at, schedule_to_start_timeout)
}

/// The workers that a query goes to when no workflow task carries it.
struct QueryRoute {
    /// The queue of the version that serves the run.
    queue: QueueKey,
    /// The worker that has cached the run, which gets the query first.
    sticky: Option<StickyAffinity>,
    listing: Option<Arc<RoutingSnapshot>>,
}

/// Sends queries to a run's workers without a workflow task.
///
/// A new query goes this way if the run has no workflow task open, and one that waited
/// for a task goes this way if none follows. Both take the route that the run has at
/// that moment, as in v1.32.0 (`queryDirectlyThroughMatching`,
/// service/history/api/queryworkflow/api.go:171-183,242-260 @ v1.32.0). It owns what it
/// needs, so that a commit can leave the sending to a task of its own.
#[derive(Clone)]
pub(crate) struct DirectQueries {
    fleet: Option<crate::nexus::Fleet>,
    broker: InMemoryBroker,
    registry: Option<DeploymentRegistry>,
    clock: Arc<dyn Clock>,
    reset: Option<(LaneHandle, RuntimeShutdownHandle)>,
}

impl DirectQueries {
    /// `registry` decides which version serves a run. `None` is a runtime without
    /// worker deployments.
    pub(crate) fn new(
        fleet: Option<crate::nexus::Fleet>,
        broker: InMemoryBroker,
        registry: Option<DeploymentRegistry>,
        clock: Arc<dyn Clock>,
        reset: Option<(LaneHandle, RuntimeShutdownHandle)>,
    ) -> Self {
        Self {
            fleet,
            broker,
            registry,
            clock,
            reset,
        }
    }

    /// The lane has finished its commit. A caller can still receive a
    /// timeout, a drained pin or a peer refusal through the original waiter.
    pub(crate) async fn release(&self, state: WorkflowState, waited: Vec<BufferedQuery>) {
        let state = Arc::new(state);
        for query in waited {
            self.send(state.clone(), query).await;
        }
    }

    async fn send(&self, state: Arc<WorkflowState>, query: BufferedQuery) {
        let mut caller = query.response_tx;
        // A released query belongs to the original caller even though it
        // is sent by the publisher. Cancellation interrupts normal routing.
        // A sticky call that has started keeps its own window.
        tokio::select! {
            biased;
            () = caller.closed() => {},
            result = self.dispatch(state, query.query_type, query.query_args, query.deadline) => {
                let _ = caller.send(result);
            }
        }
    }

    async fn dispatch_local(
        &self,
        state: &WorkflowState,
        query: &RelayedQuery,
        deadline: OffsetDateTime,
        hold: Option<&crate::NexusQueueHold>,
    ) -> Result<QueryCallEnd> {
        // Publish a permanent error before closing the reply channel. If a
        // poll is cancelled or a read lags the barrier, closure alone asks
        // the owner to try again. Keep the token guard until after response_rx
        // drops on every exit, including cancellation during a route read.
        let (outcome, mut claim) = oneshot::channel();
        let mut claimed = |answer: std::result::Result<_, oneshot::error::RecvError>| {
            Ok(match answer {
                Ok(answer) => QueryCallEnd::Answered(answer),
                Err(_) => match claim.try_recv() {
                    Ok(Err(error)) => QueryCallEnd::MatchingFailed(error),
                    _ => QueryCallEnd::Retry,
                },
            })
        };
        let mut route = self.route(state).await?;
        let (response_tx, mut response_rx) = oneshot::channel();
        let check_at = tokio::time::Instant::now()
            + (deadline - self.clock.now() - Duration::SECOND)
                .try_into()
                .unwrap_or(std::time::Duration::ZERO);
        let mut task = QueryTask {
            priority_key: state.priority.as_ref().map_or(0, |p| p.priority_key),
            run_key: state.run_key,
            required_barrier: query.barrier,
            query_type: query.query_type.clone(),
            query_args: query.query_args.clone(),
            queue: route.queue.clone(),
            sticky_preferred: None,
            sticky_queue: None,
            deadline,
            claim: Some(crate::QueryClaim {
                workflow_id: state.workflow_id.clone(),
                run_id: state.run_id,
                outcome,
            }),
            response_tx,
            origin: WorkerTaskOrigin::from_queue_key(
                &route.queue,
                state.task_queue.clone(),
                WorkerTaskClass::Query,
            ),
        };
        loop {
            let QueryRoute {
                queue,
                sticky,
                listing,
            } = route;
            task.origin = WorkerTaskOrigin::from_queue_key(
                &queue,
                state.task_queue.clone(),
                WorkerTaskClass::Query,
            );
            task.queue = queue.clone();
            if query.sticky {
                let Some(cache) = sticky.filter(|a| a.sticky_queue == query.task_queue) else {
                    // A route change alone says nothing about worker health.
                    return Ok(QueryCallEnd::Retry);
                };
                task.sticky_preferred = Some(cache.worker_identity);
                task.sticky_queue = Some(cache.sticky_queue);
            }
            let Some(offer) = self
                .broker
                .offer_query(task, listing.clone(), query.sticky, hold)
                .await
            else {
                return Ok(QueryCallEnd::StickyUnavailable);
            };
            // Even a subsecond query gets an immediate match first. A
            // refresh of the same target neither restarts this timer nor
            // prevents it from firing during a stalled listing read
            // (service/matching/matcher_data.go:281-307, service/matching/pri_matcher.go:452-479,
            // service/matching/physical_task_queue_manager.go:41,242-255,
            // common/tqid/task_queue_id.go:308-310 @ v1.32.0).
            let no_poller = async {
                tokio::time::sleep_until(check_at).await;
                if self.broker.withdraw_unpolled_query(&offer).await {
                    return QueryCallEnd::MatchingFailed(crate::NoRecentQueryPoller.into());
                }
                std::future::pending().await
            };
            tokio::pin!(no_poller);
            let Some(mut previous) = listing else {
                return tokio::select! {
                    answer = &mut response_rx => claimed(answer),
                    failure = &mut no_poller => Ok(failure),
                };
            };
            // A timed refresh is not a new task. A worker can still win
            // while storage reads the listing. Race its answer against the
            // entire refresh, including failed reads and their retry delay.
            loop {
                let refresh = async {
                    previous.changed().await;
                    loop {
                        if let Ok(next) = self.route(state).await
                            && let Some(snapshot) = &next.listing
                            && snapshot.newer_than(&previous)
                        {
                            return next;
                        }
                        // The registry shares a failed read for this long.
                        // An invalidated listing cannot be claimed or used
                        // to redirect the offer in the meantime.
                        tokio::time::sleep(crate::deployment_registry::ROUTING_CACHE_TTL).await;
                    }
                };
                let next = tokio::select! {
                    answer = &mut response_rx => return claimed(answer),
                    failure = &mut no_poller => return Ok(failure),
                    next = refresh => next,
                };
                // The admitted directive stays fixed. Matching reselects
                // on changed routing (service/matching/task_queue_partition_manager.go:1032-1045,1069-1073,2214-2221 @ v1.32.0).
                if next.queue != queue || (query.sticky && next.sticky.is_none()) {
                    let Some(waiting) = offer.withdraw() else {
                        return claimed(response_rx.await);
                    };
                    task = waiting;
                    route = next;
                    break;
                }
                previous = next
                    .listing
                    .expect("a refreshed movable offer has a listing");
                if !self.broker.refresh_query(&offer, previous.clone()).await {
                    return claimed(response_rx.await);
                }
            }
        }
    }

    async fn route(&self, state: &WorkflowState) -> Result<QueryRoute> {
        let mut queue = crate::workflow_delivery::normal_queue(state);
        let mut listing = None;
        let mut routed_version = state.effective_deployment().cloned();
        let has_versioning = state.has_routing_versioning_info();
        if let Some(build) = crate::workflow_delivery::workflow_task_build_id(state) {
            queue.deployment = None;
            queue.build_id = Some(build);
        } else if has_versioning && let Some(registry) = &self.registry {
            let snapshot = registry
                .workflow_task_listing(state.namespace_id, &state.task_queue.0)
                .await?;
            let routing = snapshot.workflow_routing(&state.task_queue.0);
            let target =
                super::workflow_task::resolve_workflow_task_target_version(&routing, state);
            if !target.pinned {
                listing = Some(snapshot);
            }
            routed_version = target.deployment_version;
            queue.deployment = routed_version
                .as_ref()
                .map(|version| DeploymentId(version.deployment_name.clone()));
            queue.build_id = routed_version
                .as_ref()
                .map(|version| BuildId(version.build_id.clone()));
        }
        // A cache of the superseded build must not answer for the new one
        // (service/matching/task_queue_partition_manager.go:2214-2224 @ v1.32.0).
        let sticky_route_eligible =
            !has_versioning || routed_version.as_ref() == state.effective_deployment();
        let sticky = state
            .sticky
            .as_ref()
            .filter(|affinity| sticky_route_eligible && !affinity.sticky_queue.0.is_empty())
            .cloned();
        Ok(QueryRoute {
            queue,
            sticky,
            listing,
        })
    }
}

/// Whether a query with this condition is refused by a run in this status.
///
/// Only the two named conditions opt into a rejection. Unrecognized wire
/// values and the default admit every status except pause
/// (service/history/api/queryworkflow/api.go:88-119 @ v1.32.0).
pub fn rejects_query(status: ExecutionStatus, condition: QueryRejectCondition) -> bool {
    match status {
        ExecutionStatus::Running => false,
        ExecutionStatus::Paused => true,
        _ => {
            condition == QueryRejectCondition::NotOpen
                || (condition == QueryRejectCondition::NotCompletedCleanly
                    && status != ExecutionStatus::Completed)
        }
    }
}

/// A run that takes a query.
struct QueriedRun {
    state: WorkflowState,
    /// Whether the query must wait for a workflow task.
    waits: bool,
}

impl<R> TokeiraRuntime<R>
where
    R: RunRepository + 'static,
{
    /// Read the run for a query with `timeout_after` left, and refuse the query as the
    /// run's state asks. Rejection takes precedence over readiness.
    async fn queried_run(
        &self,
        run_key: RunKey,
        admitted_id: Option<RunId>,
        timeout_after: Duration,
        condition: QueryRejectCondition,
    ) -> Result<ControlFlow<QueryResult, QueriedRun>> {
        let state = match self.repo.load_run(run_key).await? {
            LoadedRun::Existing(state) => state,
            LoadedRun::Absent => {
                if let Some(run_id) = admitted_id {
                    return Err(crate::QueriedRunNotFound(run_id).into());
                }
                return Err(crate::KernelRejected(tokeira_kernel::Reject::MissingRun).into());
            }
        };

        if rejects_query(state.status, condition) {
            runtime_metrics::record_query_dispatch(
                QueryDispatchPathLabel::Direct,
                QueryDispatchOutcomeLabel::Rejected,
            );
            return Ok(ControlFlow::Break(QueryResult::Rejected {
                status: state.status,
            }));
        }

        // Leave out a speculative task that was lost before a worker started it. The
        // start of such a task is refused, so a query that waited for it would wait
        // until its caller's time is up. Only the owner of the run's home holds the
        // requests that tell which updates are lost.
        let mut state = state;
        // Working out the home takes the ownership lock, so do that before asking for it.
        let home = self.execution_home(&state);
        if self.owns_home(home) {
            tokeira_kernel::forget_lost_updates(&mut state, |update_id| {
                self.update_registry
                    .contains_registered_update(run_key, update_id)
            });
        }

        // A direct query in a fleet checks drainage at the queue home.
        // Its workers may never have polled the execution owner. Attached
        // queries stay here and use the registry's peer observations.
        if (self.nexus_task_broker.query_fleet().is_none() || state.pending_workflow_task.is_some())
            && state.effective_behavior() == tokeira_kernel::VersioningBehavior::Pinned
            && let Some(version) = state.effective_deployment()
            && let Some(registry) = self.deployment_registry()
            && registry
                .pinned_query_is_blackholed(
                    state.namespace_id,
                    &state.task_queue,
                    &version.deployment_name,
                    &version.build_id,
                )
                .await?
        {
            return Err(crate::errors::BlackholedQuery {
                version: version.build_id.clone(),
            }
            .into());
        }

        // v1.32.0's pre-dispatch guards (queryworkflow/api.go:116-143): a
        // query can only ever be answered by a worker that has completed at
        // least one workflow task for this run (the SDK cannot evaluate a
        // handler on a run it has never seen — api.go:153).
        let has_completed_any_wft = state.previous_started_event_id > 0;
        tracing::debug!(
            run_key = ?run_key,
            has_completed_any_wft,
            pending = state.pending_workflow_task.is_some(),
            delay_timer = ?state
                .timers
                .get(tokeira_kernel::WORKFLOW_START_DELAY_TIMER_ID)
                .map(|t| t.fire_at),
            ?timeout_after,
            wft_attempt = state.workflow_task_attempt,
            "query admission guards"
        );
        if !has_completed_any_wft {
            // (i) Closed without ever starting a workflow task: nothing can
            // answer, now or ever (`ErrWorkflowClosedBeforeWorkflowTaskStarted`,
            // consts/const.go:114-115).
            if !state.status.is_open() {
                return Err(crate::errors::WorkflowNotReady {
                    message: "Workflow execution closed before WorkflowTaskStarted event",
                }
                .into());
            }
            // (ii) First WFT still pending on start-delay backoff and the
            // query's deadline lands before it would even be scheduled: fail
            // fast so the SDK's retry loop keeps polling until the backoff
            // elapses (`ErrWorkflowTaskNotScheduled` +
            // queryWillTimeoutsBeforeFirstWorkflowTaskStart,
            // queryworkflow/api.go:121-132,288-310; consts/const.go:96-97).
            if let Some(delay_timer) = state
                .timers
                .get(tokeira_kernel::WORKFLOW_START_DELAY_TIMER_ID)
                .filter(|_| state.pending_workflow_task.is_none())
                && deadline_after(self.clock.now(), timeout_after) < delay_timer.fire_at
            {
                return Err(crate::errors::WorkflowNotReady {
                    message: "Workflow task is not scheduled yet.",
                }
                .into());
            }
        }
        // (iii) The workflow task is stuck failing: after 3 attempts the
        // query fails fast instead of buffering behind a task that will not
        // complete (`failQueryWorkflowTaskAttemptCount`,
        // queryworkflow/api.go:31,134-143).
        if state.workflow_task_attempt >= 3 {
            return Err(crate::errors::WorkflowNotReady {
                message: "Unable to query workflow due to Workflow Task in failed state.",
            }
            .into());
        }

        // Direct dispatch requires BOTH a completed workflow task (else no
        // worker can answer) AND a quiescent run — closed, or open with no
        // in-flight WFT (`safeToDispatchDirectly`, queryworkflow/api.go:
        // 147-183 @ v1.32.0). Everything else buffers behind the barrier and
        // rides (or is unblocked by) the next workflow task.
        let safe_to_dispatch_directly = has_completed_any_wft
            && (!state.status.is_open() || state.pending_workflow_task.is_none());
        Ok(ControlFlow::Continue(QueriedRun {
            state,
            waits: !safe_to_dispatch_directly,
        }))
    }

    /// Dispatch a read-only query to a workflow worker and await the response.
    ///
    /// Two delivery paths exist depending on whether the run has a pending
    /// workflow task (WFT). When a WFT is in flight, the query is buffered
    /// behind a *barrier* — the run's `last_event_id` at query time — so the
    /// worker cannot evaluate it against stale state. The next workflow task
    /// carries it. If a commit leaves the run without one, the lane releases the
    /// query for direct delivery
    /// ([`DispatchPublisher::settle_queries`](crate::lane::DispatchPublisher::settle_queries)).
    /// When no WFT is pending the query goes directly to the broker for
    /// immediate dispatch, because the run is quiescent and the worker already
    /// has up-to-date state.
    pub async fn query_workflow(
        &self,
        execution: ExecutionRef,
        query_type: String,
        query_args: Payloads,
        timeout_after: Duration,
    ) -> Result<QueryResult> {
        self.query_workflow_with_condition(
            execution,
            query_type,
            query_args,
            QueryRejectCondition::None,
            timeout_after,
        )
        .await
    }

    /// Apply the caller's rejection condition to the admission snapshot of the
    /// resolved run. A later close cannot turn an admitted query into a rejection.
    pub async fn query_workflow_with_condition(
        &self,
        execution: ExecutionRef,
        query_type: String,
        query_args: Payloads,
        condition: QueryRejectCondition,
        timeout_after: Duration,
    ) -> Result<QueryResult> {
        let began = tokio::time::Instant::now();
        let deadline = self
            .clock
            .now()
            .checked_add(timeout_after)
            .ok_or_else(|| anyhow!("query deadline exceeds the supported time range"))?;
        let run_key = resolve_published_run(self.repo.as_ref(), &execution)
            .await?
            .ok_or(crate::KernelRejected(tokeira_kernel::Reject::MissingRun))?;

        // Taken before the run is read: if the home leaves this node after the
        // read, even if it comes back at once, the workflow task that a buffered
        // query waits for may complete elsewhere.
        let home = self.home_for_identity(execution.namespace_id, &execution.workflow_id);
        let acquisition = self
            .shard_owner
            .read()
            .expect("shard_owner lock poisoned")
            .acquisition(home);
        let QueriedRun { state, waits } = match self
            .queried_run(run_key, None, timeout_after, condition)
            .await?
        {
            ControlFlow::Break(rejected) => return Ok(rejected),
            ControlFlow::Continue(run) => run,
        };

        let (response_tx, response_rx) = oneshot::channel();
        let query_id = self.identities.next_uuid().to_string();
        let query = BufferedQuery {
            query_id: query_id.clone(),
            query_type,
            query_args,
            required_barrier: state.last_event_id,
            enqueued_at: std::time::Instant::now(),
            deadline,
            response_tx,
        };
        // Only the home's owner starts the workflow task that answers a buffered
        // query, so one that waits here ends with this node's hold.
        let hold = match acquisition {
            _ if !waits => None,
            Some(held) if held.valid() => Some(held.cancel),
            lost => {
                let epoch = lost.map_or(ShardEpoch::ZERO, |lost| lost.epoch);
                return Err(NotShardOwner::local(home, epoch).into());
            }
        };
        let cleanup = BufferedQueryCleanup {
            registry: self.buffered_queries.clone(),
            run_key,
            query_id: query_id.clone(),
            enabled: waits,
        };

        let direct = if waits {
            self.buffered_queries.buffer(run_key, query).map_err(|_| {
                runtime_metrics::record_query_dispatch(
                    QueryDispatchPathLabel::Buffered,
                    QueryDispatchOutcomeLabel::Rejected,
                );
                // v1.32.0's `ErrConsistentQueryBufferExceeded` — the edge
                // renders RESOURCE_EXHAUSTED with cause BUSY_WORKFLOW and
                // this exact message (queryworkflow/api.go:191-194
                // @ v1.32.0).
                anyhow::Error::new(crate::errors::ConsistentQueryBufferExceeded)
            })?;
            // The run is read again now that the query is in the buffer. A commit
            // that this read doesn't see settles the query later. One that it does
            // see may have been settled before the query was there, so the query is
            // handled as if it had come after that commit. v1.32.0 needs no second
            // read, since it buffers the query under the workflow's lock
            // (service/history/api/queryworkflow/api.go:190-204 @ v1.32.0).
            // Unblocking goes straight to matching. A close after admission
            // must not reapply the condition (service/history/api/queryworkflow/api.go:211-260 @ v1.32.0).
            match self
                .queried_run(
                    run_key,
                    Some(state.run_id),
                    timeout_after,
                    QueryRejectCondition::None,
                )
                .await
            {
                Ok(ControlFlow::Continue(run)) if run.waits => None,
                // Only the side that takes the entry decides. The lane may
                // already have sent a worker's answer or reported deletion.
                // If deletion missed this entry, our read names the same run
                // that history would retry (service/history/api/queryworkflow/api.go:52-73,
                // service/history/api/retry_util.go:12-18 @ v1.32.0).
                recheck => {
                    if let Some(query) = self.buffered_queries.remove(run_key, &query_id) {
                        match recheck? {
                            ControlFlow::Break(rejected) => return Ok(rejected),
                            ControlFlow::Continue(run) => Some((run.state, query)),
                        }
                    } else {
                        None
                    }
                }
            }
        } else {
            Some((state, query))
        };
        let timeout_after: std::time::Duration = timeout_after
            .try_into()
            .map_err(|_| anyhow!("query timeout must be non-negative"))?;
        let answer = tokio::time::timeout_at(began + timeout_after, async {
            if let Some((state, query)) = direct {
                runtime_metrics::record_query_dispatch(
                    QueryDispatchPathLabel::Direct,
                    QueryDispatchOutcomeLabel::Published,
                );
                DirectQueries::new(
                    self.nexus_task_broker.query_fleet(),
                    self.broker.clone(),
                    self.deployment_registry(),
                    self.clock.clone(),
                    Some((
                        self.pick_lane(run_key).clone(),
                        self.runtime_shutdown.clone(),
                    )),
                )
                .send(Arc::new(state), query)
                .await;
            } else {
                runtime_metrics::record_query_dispatch(
                    QueryDispatchPathLabel::Buffered,
                    QueryDispatchOutcomeLabel::Queued,
                );
            }
            response_rx.await?
        });
        let answer = match hold {
            // v1.32.0 fails the buffered queries of each run when its shard
            // unloads (service/history/workflow/context.go:145-157,
            // service/history/workflow/query_registry.go:154-165 @ v1.32.0).
            // The hold is watched here, not at the registry, because the query
            // may already be with a workflow task that a worker runs.
            Some(hold) => tokio::select! {
                biased;
                answer = answer => answer,
                _ = hold.cancelled() => {
                    return Err(crate::errors::BufferedQueryCleared.into());
                }
            },
            None => answer.await,
        };
        match answer {
            Ok(Ok(result)) => {
                cleanup.disarm();
                Ok(result)
            }
            // A shutdown or a close before the first task can drop a
            // buffered sender without a worker answer. Let the caller retry.
            Ok(Err(error)) if waits && error.is::<oneshot::error::RecvError>() => {
                Err(crate::errors::BufferedQueryCleared.into())
            }
            Ok(Err(error)) => Err(error),
            Err(_) => Err(crate::errors::QueryTimedOut.into()),
        }
    }

    /// Dispatch a synchronous update and optionally wait for completion.
    ///
    /// Updates follow a two-phase lifecycle: the kernel first *admits* the
    /// update (recording it in `admitted_updates`), then the worker *accepts*
    /// it during a subsequent WFT, which promotes it to `pending_updates` and
    /// writes the acceptance event. This split lets the API return quickly for
    /// `Accepted` wait policy (phase 1) while `Completed` callers block on a
    /// oneshot until the lane notifies the `UpdateRegistry` with the final
    /// resolution.
    ///
    /// `update` is the request as the caller sent it. A new update keeps it
    /// whole, as v1.32.0 keeps the request it admitted (`Update.Admit`,
    /// `service/history/workflow/update/update.go:320-352 @ v1.32.0`); the
    /// worker's request and the accepted event carry it. An update the run
    /// already knows keeps the request it was admitted with, and this call
    /// attaches to it.
    ///
    /// `request_bytes` is the request's protobuf-encoded size, which the edge
    /// measured; the in-flight payload limit sums it over a run's held updates
    /// (`signal-update-limits` criterion 2.11).
    ///
    /// `callbacks_without_request_id` says the request carries completion
    /// callbacks and no request id. A running workflow refuses such a request
    /// only after every other refusal it would make, with
    /// [`crate::errors::UpdateCallbacksWithoutRequestId`]; a closed one
    /// answers as it would without callbacks.
    #[allow(clippy::too_many_arguments)]
    pub async fn update_workflow(
        &self,
        execution: ExecutionRef,
        update: AdmittedUpdateRequest,
        request: RequestContext,
        timeout_after: Duration,
        wait_policy: UpdateWaitPolicy,
        request_bytes: u64,
        callbacks_without_request_id: bool,
    ) -> Result<UpdateLifecycleSnapshot> {
        let update_id = update.update_id.clone();
        let run_key = self
            .repo
            .resolve_execution(&execution)
            .await?
            .ok_or(crate::KernelRejected(tokeira_kernel::Reject::MissingRun))?;

        // A running workflow refuses the request first, when it is paused,
        // failing or closing (`refuse_update`). Only then is the id looked up,
        // in the state the refusals read.
        let lookup = match self.repo.load_run(run_key).await? {
            LoadedRun::Existing(state) => {
                self.refuse_update(run_key, &state)?;
                let lookup = self
                    .look_up_update_in(run_key, &state, execution.clone(), &update_id)
                    .await?;
                // An id the running workflow knows, admitted, accepted or
                // completed, is attached to rather than admitted, and attaching
                // refuses callbacks without a request id once the refusals
                // above have passed (`updateworkflow/api.go:161-171`;
                // `update/registry.go:455-481`; `update/update.go:384-395
                // @ v1.32.0`). A closed run answers the known id without this
                // check (`updateworkflow/api.go:118-125 @ v1.32.0`).
                if callbacks_without_request_id
                    && state.status.is_open()
                    && matches!(lookup, UpdateLookup::Found(_))
                {
                    return Err(crate::errors::UpdateCallbacksWithoutRequestId.into());
                }
                lookup
            }
            LoadedRun::Absent => UpdateLookup::Unknown,
        };
        // Preserve the repeat caller's bytes across a registration race. The
        // registry continues to deliver only the first caller's request.
        let attachment = Self::update_attachment(&update);
        // Dedupe by update id BEFORE admitting: an update already known
        // durably (accepted/completed events, kernel-admitted state) attaches
        // to the in-flight update or replays its outcome — repeated requests
        // sharing an id get one update and one result, and never a second
        // WFT (`FindOrCreate` attach + `GetUpdateOutcome` replay,
        // registry.go:398-484 @ v1.32.0). A lost update's retry is admitted
        // anew, taking over the id the run still holds.
        let readmit = match lookup {
            UpdateLookup::Found(snapshot) => {
                let repeated = self
                    .wait_for_repeat_update(
                        run_key,
                        execution.clone(),
                        update_id,
                        wait_policy.clone(),
                        timeout_after,
                        attachment.filter(|_| snapshot.stage != UpdateLifecycleStage::Completed),
                        &request,
                    )
                    .await?;
                let time_left = match repeated {
                    ControlFlow::Break(snapshot) => return Ok(snapshot),
                    ControlFlow::Continue(time_left) => time_left,
                };
                // The run let the update go after the lookup, so this request is
                // handled as if it came now.
                return Box::pin(self.update_workflow(
                    execution,
                    update,
                    request,
                    time_left,
                    wait_policy,
                    request_bytes,
                    callbacks_without_request_id,
                ))
                .await;
            }
            UpdateLookup::Lost => true,
            UpdateLookup::Unknown => false,
        };

        let (wait_tx, wait) = self.update_registry.open_wait(run_key, &update_id);
        let update_name = update.update_name.clone();
        let input = update.input.clone().unwrap_or_default();
        let admission = self.update_registry.register_admission(
            self.home_for_identity(execution.namespace_id, &execution.workflow_id),
            run_key,
            update,
            request_bytes,
            wait_policy.clone(),
            wait_tx,
        );
        let Some(admission) = admission else {
            // Raced another caller registering the same id: our waiter is
            // attached to the shared entry; the other caller admits. The id is
            // known, so callbacks without a request id are refused as for any
            // known id.
            if callbacks_without_request_id {
                return Err(crate::errors::UpdateCallbacksWithoutRequestId.into());
            }
            self.attach_update_callbacks(run_key, attachment, &request)
                .await?;
            return self
                .wait_for_update_stage_with_receiver(
                    run_key,
                    execution,
                    update_id,
                    wait_policy,
                    timeout_after,
                    wait,
                )
                .await;
        };

        // The lane sets the held requests' sizes from the state it loads, just
        // before the kernel checks the update limits.
        let command = UpdateRequest {
            update_id: update_id.clone(),
            update_name,
            input,
            request: request.clone(),
            now: self.clock.now(),
            limits: crate::update::update_limits(),
            request_bytes,
            in_flight_request_bytes: 0,
            readmit,
            callbacks_without_request_id,
        };

        // The registry entry follows the command, not this call: the lane keeps
        // it only if the run has the update.
        let submit_result = self.submit_update(run_key, command, admission).await;
        let commit_result = match submit_result {
            Ok(result) => result,
            Err(error) if crate::update::is_duplicate_update(&error) => {
                // Admission raced an earlier request for the same id that the
                // snapshot pre-check missed. Our waiter is already attached;
                // the earlier admission delivers the update. The id is known,
                // so callbacks without a request id are refused here.
                if callbacks_without_request_id {
                    return Err(crate::errors::UpdateCallbacksWithoutRequestId.into());
                }
                self.attach_update_callbacks(run_key, attachment, &request)
                    .await?;
                return self
                    .wait_for_update_stage_with_receiver(
                        run_key,
                        execution,
                        update_id,
                        wait_policy,
                        timeout_after,
                        wait,
                    )
                    .await;
            }
            Err(error) => return Err(update_refusal(error)),
        };

        // The update has been admitted (tracked in admitted_updates).
        // The accepted_event_id is not yet known — it will be assigned
        // when the worker sends an Acceptance message. For now, use 0
        // as a placeholder for the Accepted wait policy.
        match commit_result {
            CommitResult::Applied { .. } => {}
            CommitResult::Duplicate => {
                return self
                    .wait_for_update_stage(
                        run_key,
                        execution,
                        update_id,
                        wait_policy,
                        timeout_after,
                    )
                    .await;
            }
            CommitResult::Conflict { reason } => {
                return Err(anyhow!("update commit conflicted: {reason}"));
            }
            CommitResult::CurrentExecutionConflict { .. } => {
                // Unreachable for an update (not a zero-seq start).
                return Err(anyhow!(
                    "unexpected current-execution conflict on update commit"
                ));
            }
        };

        self.wait_for_update_stage_with_receiver(
            run_key,
            execution,
            update_id,
            wait_policy,
            timeout_after,
            wait,
        )
        .await
    }

    pub(super) fn update_attachment(
        update: &AdmittedUpdateRequest,
    ) -> Option<tokeira_kernel::WorkflowUpdateOptionsUpdate> {
        (!update.completion_callbacks.is_empty()).then(|| {
            tokeira_kernel::WorkflowUpdateOptionsUpdate {
                update_id: update.update_id.clone(),
                attached_request_id: update.request_id.clone(),
                attached_completion_callbacks: update.completion_callbacks.clone(),
            }
        })
    }

    /// Subscribe before the attachment commit. A following lane turn can
    /// abort the sent update before this caller resumes, and the durable
    /// admission alone cannot tell it that its hold was discarded
    /// (service/history/workflow/update/update.go:258-286,411-433 @ v1.32.0).
    ///
    /// `Continue` means that the run no longer has the update, because the worker
    /// rejected it after the caller's lookup, for example. The caller then admits its
    /// own request, in the time that `Continue` says is left of `timeout_after`.
    /// v1.32.0 looks an update up and joins or creates it under one lock, so no repeat
    /// finds nothing there (`FindOrCreate`,
    /// service/history/workflow/update/registry.go:226-237 @ v1.32.0). A caller whose
    /// time is up gets the error instead.
    #[allow(clippy::too_many_arguments)] // Same wait inputs plus the repeat request and its attribution.
    pub(super) async fn wait_for_repeat_update(
        &self,
        run_key: RunKey,
        execution: ExecutionRef,
        update_id: String,
        wait_policy: UpdateWaitPolicy,
        timeout_after: Duration,
        attachment: Option<tokeira_kernel::WorkflowUpdateOptionsUpdate>,
        request: &RequestContext,
    ) -> Result<ControlFlow<UpdateLifecycleSnapshot, Duration>> {
        let asked = tokio::time::Instant::now();
        let attached = if attachment.is_some()
            && matches!(
                wait_policy,
                UpdateWaitPolicy::Accepted | UpdateWaitPolicy::Completed
            ) {
            let (tx, wait) = self.update_registry.open_wait(run_key, &update_id);
            self.update_registry
                .attach_waiter(run_key, &update_id, wait_policy.clone(), tx)
                .then_some(wait)
        } else {
            None
        };
        self.attach_update_callbacks(run_key, attachment, request)
            .await?;
        let reached = if let Some(wait) = attached {
            self.wait_for_update_stage_with_receiver(
                run_key,
                execution,
                update_id,
                wait_policy,
                timeout_after,
                wait,
            )
            .await
        } else {
            self.wait_for_update_stage(run_key, execution, update_id, wait_policy, timeout_after)
                .await
        };
        let time_left = timeout_after - asked.elapsed();
        match reached {
            Ok(snapshot) => Ok(ControlFlow::Break(snapshot)),
            Err(error)
                if time_left.is_positive()
                    && matches!(
                        error.downcast_ref(),
                        Some(UpdateLifecycleError::UpdateNotFound { .. })
                    ) =>
            {
                Ok(ControlFlow::Continue(time_left))
            }
            Err(error) => Err(error),
        }
    }

    // Commit before answering an already satisfied wait policy. In particular
    // ACCEPTED can return immediately, but the next caller must see this id
    // (service/history/api/updateworkflow/api.go:161-177 @ v1.32.0).
    async fn attach_update_callbacks(
        &self,
        run_key: RunKey,
        options: Option<tokeira_kernel::WorkflowUpdateOptionsUpdate>,
        request: &RequestContext,
    ) -> Result<()> {
        let Some(options) = options else {
            return Ok(());
        };
        let command = Command::AttachUpdateCallbacks {
            options,
            sent: false,
            now: self.clock.now(),
            principal: request.principal.clone(),
        };
        match self
            .submit(run_key, command)
            .await
            .map_err(update_refusal)?
        {
            CommitResult::Applied { .. } | CommitResult::Duplicate => Ok(()),
            CommitResult::Conflict { reason } => {
                Err(anyhow!("update callback commit conflicted: {reason}"))
            }
            CommitResult::CurrentExecutionConflict { .. } => Err(anyhow!(
                "unexpected current execution conflict attaching update callbacks"
            )),
        }
    }

    pub async fn poll_workflow_update(
        &self,
        execution: ExecutionRef,
        update_id: String,
        wait_policy: UpdateWaitPolicy,
        timeout_after: Duration,
    ) -> Result<UpdateLifecycleSnapshot> {
        let run_key = self
            .repo
            .resolve_execution(&execution)
            .await?
            .ok_or(crate::KernelRejected(tokeira_kernel::Reject::MissingRun))?;

        self.wait_for_update_stage(run_key, execution, update_id, wait_policy, timeout_after)
            .await
    }

    /// Answer with the stage of an update that the run already knows, and wait
    /// at its entry while it hasn't reached the stage the caller asks for.
    pub(crate) async fn wait_for_update_stage(
        &self,
        run_key: RunKey,
        execution: ExecutionRef,
        update_id: String,
        wait_policy: UpdateWaitPolicy,
        timeout_after: Duration,
    ) -> Result<UpdateLifecycleSnapshot> {
        let snapshot = self
            .snapshot_or_update_not_found(run_key, execution.clone(), &update_id)
            .await?;
        let requested = requested_stage(wait_policy.clone());
        if requested <= UpdateLifecycleStage::Admitted || snapshot.stage >= requested {
            return Ok(snapshot);
        }

        let (tx, wait) = self.update_registry.open_wait(run_key, &update_id);
        let accepted = snapshot.stage == UpdateLifecycleStage::Accepted;
        self.join_update(
            run_key,
            &execution,
            &update_id,
            accepted,
            wait_policy.clone(),
            tx,
        )?;
        self.wait_for_update_stage_with_receiver(
            run_key,
            execution,
            update_id,
            wait_policy,
            timeout_after,
            wait,
        )
        .await
    }

    /// Attach a caller to the entry of an update that the run's state holds, and
    /// make the entry if a former owner of the run took the update.
    ///
    /// Only the home's owner may: the lane that ends the wait is there. The
    /// owner lock is held until the entry is in, so the home can't leave in
    /// between, and its departure clears the entry with the others.
    pub(super) fn join_update(
        &self,
        run_key: RunKey,
        execution: &ExecutionRef,
        update_id: &str,
        accepted: bool,
        wait_policy: UpdateWaitPolicy,
        tx: oneshot::Sender<UpdateResolution>,
    ) -> Result<()> {
        let home = self.home_for_identity(execution.namespace_id, &execution.workflow_id);
        let owner = self.shard_owner.read().expect("shard_owner lock poisoned");
        match owner.acquisition(home) {
            Some(held) if held.valid() => {
                self.update_registry
                    .join(home, run_key, update_id, accepted, wait_policy, tx);
                Ok(())
            }
            lost => {
                let epoch = lost.map_or(ShardEpoch::ZERO, |lost| lost.epoch);
                Err(NotShardOwner::local(home, epoch).into())
            }
        }
    }

    /// Wait at the update's entry, to which `wait` is attached, until the update
    /// reaches the stage the caller asks for, this node lets go of it, or the
    /// time is up. Nothing is read from the store while nothing happens.
    pub(crate) async fn wait_for_update_stage_with_receiver(
        &self,
        run_key: RunKey,
        execution: ExecutionRef,
        update_id: String,
        wait_policy: UpdateWaitPolicy,
        timeout_after: Duration,
        mut wait: UpdateWait,
    ) -> Result<UpdateLifecycleSnapshot> {
        let requested = requested_stage(wait_policy.clone());
        if requested <= UpdateLifecycleStage::Admitted {
            return self
                .snapshot_or_update_not_found(run_key, execution, &update_id)
                .await;
        }

        // The run is read again now that the caller is attached. Whatever was
        // committed before is in what this reads, and whatever is committed
        // later finds the caller at the entry.
        match self
            .update_lifecycle_snapshot(run_key, execution.clone(), &update_id)
            .await?
        {
            Some(snapshot) if snapshot.stage >= requested => return Ok(snapshot),
            // The lane may have told an acceptance before this entry was made, so
            // the entry learns it here. One that has gone since the read may have
            // been answered as if the update weren't accepted, but what ended it
            // is in the store by now.
            Some(snapshot)
                if snapshot.stage == UpdateLifecycleStage::Accepted
                    && !self.update_registry.mark_accepted(run_key, &update_id) =>
            {
                return self
                    .snapshot_or_update_not_found(run_key, execution, &update_id)
                    .await;
            }
            // The run dropped the update before this entry was made, so nothing
            // would end the wait.
            None if self.update_registry.made_from_state(run_key, &update_id) => {
                return Err(UpdateLifecycleError::UpdateNotFound { run_key, update_id }.into());
            }
            _ => {}
        }

        let timeout_after: std::time::Duration = timeout_after
            .try_into()
            .map_err(|_| anyhow!("update timeout must be non-negative"))?;

        // A stop of the node ends the wait as its timeout does. An answer that is
        // already there comes first: a rejection is told nowhere else.
        let mut stopped = false;
        let mut resolution = tokio::select! {
            biased;
            resolution = tokio::time::timeout(timeout_after, &mut wait.rx) => {
                resolution.map_err(|_elapsed| ())
            }
            () = self.update_waits_stopped.cancelled() => {
                stopped = true;
                Err(())
            }
        };
        if resolution.is_err() {
            if let Some(reached) = self
                .update_lifecycle_snapshot(run_key, execution.clone(), &update_id)
                .await?
            {
                return Ok(reached);
            }
            // The update ended while the run was read. If the node stops, its
            // caller still has time, so it gets what ended the update: the worker's
            // rejection, or that the update went with its shard, which it then asks
            // the next owner for. What comes after the caller's time isn't its
            // answer.
            if stopped {
                resolution = wait.rx.try_recv().map(Ok).map_err(drop);
            }
        }
        match resolution {
            Ok(Ok(UpdateResolution::Accepted { accepted_event_id })) => {
                let _ = accepted_event_id;
                self.snapshot_or_update_not_found(run_key, execution, &update_id)
                    .await
            }
            Ok(Ok(UpdateResolution::Completed { result })) => {
                let _ = result;
                self.snapshot_or_update_not_found(run_key, execution, &update_id)
                    .await
            }
            Ok(Ok(UpdateResolution::Rejected { failure })) => {
                // A rejection leaves NO durable trace (no history event), so
                // the snapshot cannot be re-read — the resolution itself IS
                // the outcome: COMPLETED stage carrying the rejection failure
                // (WaitLifecycleStage rejection handling, update.go:155-253
                // @ v1.32.0).
                Ok(UpdateLifecycleSnapshot {
                    workflow_execution: ExecutionRef {
                        run_id: self.resolve_run_id_for_snapshot(run_key, &execution).await,
                        ..execution
                    },
                    update_id: update_id.clone(),
                    update_name: String::new(),
                    stage: UpdateLifecycleStage::Completed,
                    outcome: Some(UpdateOutcome::Rejected {
                        accepted_event_id: 0,
                        failure,
                    }),
                })
            }
            // Abort taxonomy per v1.32.0 (abort_reason.go:25-121): pre-accepted
            // aborts surface as typed RPC errors (the edge maps them); an
            // accepted update's close is a NON-error COMPLETED outcome with the
            // server-authored completed-before failure.
            Ok(Ok(UpdateResolution::AbortedByClosingWorkflow)) => {
                Err(crate::errors::UpdateAbortedByClosingWorkflow.into())
            }
            Ok(Ok(UpdateResolution::WorkflowContinuing)) => {
                Err(crate::errors::WorkflowClosing.into())
            }
            Ok(Ok(UpdateResolution::AcceptedRunClosed)) => Ok(UpdateLifecycleSnapshot {
                workflow_execution: ExecutionRef {
                    run_id: self.resolve_run_id_for_snapshot(run_key, &execution).await,
                    ..execution
                },
                update_id: update_id.clone(),
                update_name: String::new(),
                stage: UpdateLifecycleStage::Completed,
                outcome: Some(UpdateOutcome::AcceptedRunClosed),
            }),
            // The server failed the workflow task while this update was Sent
            // (bad-message validation, not an explicit RespondWorkflowTaskFailed):
            // v1.32.0 aborts with the non-retryable WorkflowNotReady
            // `workflowTaskFailErr` (abort_reason.go:86-103 @ v1.32.0), which the
            // edge maps to FAILED_PRECONDITION with `response` nil.
            Ok(Ok(UpdateResolution::AbortedByWftFailure)) => Err(crate::errors::WorkflowNotReady {
                message: "Unable to perform workflow execution update due to unexpected \
                              workflow task failure.",
            }
            .into()),
            // The worker completed its workflow task without processing this
            // Sent update: the server auto-rejects it with the
            // `unprocessedUpdateFailure` server outcome (Req 9). Like a normal
            // rejection this is a COMPLETED-stage response with a failure
            // outcome (no RPC error); the edge authors the failure proto.
            Ok(Ok(UpdateResolution::RejectedUnprocessed)) => Ok(UpdateLifecycleSnapshot {
                workflow_execution: ExecutionRef {
                    run_id: self.resolve_run_id_for_snapshot(run_key, &execution).await,
                    ..execution
                },
                update_id: update_id.clone(),
                update_name: String::new(),
                stage: UpdateLifecycleStage::Completed,
                outcome: Some(UpdateOutcome::RejectedUnprocessed),
            }),
            // An accepted update stays in history, so its caller gets the stage
            // it has reached and can ask for the outcome at the next owner. Any
            // other may be lost with this node's hold, or was never admitted, so
            // its caller asks again (`WaitLifecycleStage`,
            // service/history/workflow/update/update.go:210-240 @ v1.32.0).
            Ok(Ok(UpdateResolution::Cleared { accepted: true })) => {
                self.snapshot_or_update_not_found(run_key, execution, &update_id)
                    .await
            }
            // The registry answers every caller that it lets go of. Should one
            // go unanswered all the same, asking again is right for it too.
            Ok(Ok(UpdateResolution::Cleared { accepted: false }) | Err(_)) => {
                Err(crate::errors::UpdateAbortedByServer.into())
            }
            // The time is up, or the node stops, and the read above didn't find the
            // update. A rejection leaves no trace in the run, so the update was
            // still only admitted when the wait ended (`WaitLifecycleStage`,
            // service/history/workflow/update/update.go:244-248 @ v1.32.0). The
            // caller repeats its request, at the next owner if this node stops. A
            // run deleted meanwhile has no update to answer for.
            Err(()) => {
                let LoadedRun::Existing(state) = self.repo.load_run(run_key).await? else {
                    return Err(UpdateLifecycleError::UpdateNotFound { run_key, update_id }.into());
                };
                Ok(UpdateLifecycleSnapshot {
                    workflow_execution: ExecutionRef {
                        run_id: Some(state.run_id),
                        ..execution
                    },
                    update_id,
                    update_name: String::new(),
                    stage: UpdateLifecycleStage::Admitted,
                    outcome: None,
                })
            }
        }
    }

    async fn resolve_run_id_for_snapshot(
        &self,
        run_key: RunKey,
        execution: &ExecutionRef,
    ) -> Option<tokeira_types::RunId> {
        if execution.run_id.is_some() {
            return execution.run_id;
        }
        match self.repo.load_run(run_key).await {
            Ok(LoadedRun::Existing(state)) => Some(state.run_id),
            _ => None,
        }
    }

    async fn snapshot_or_update_not_found(
        &self,
        run_key: RunKey,
        execution: ExecutionRef,
        update_id: &str,
    ) -> Result<UpdateLifecycleSnapshot> {
        self.update_lifecycle_snapshot(run_key, execution, update_id)
            .await?
            .ok_or_else(|| {
                UpdateLifecycleError::UpdateNotFound {
                    run_key,
                    update_id: update_id.to_string(),
                }
                .into()
            })
    }

    pub(crate) async fn update_lifecycle_snapshot(
        &self,
        run_key: RunKey,
        execution: ExecutionRef,
        update_id: &str,
    ) -> Result<Option<UpdateLifecycleSnapshot>> {
        Ok(
            match self.look_up_update(run_key, execution, update_id).await? {
                UpdateLookup::Found(snapshot) => Some(snapshot),
                UpdateLookup::Lost | UpdateLookup::Unknown => None,
            },
        )
    }

    /// Refuse an update request to a running workflow, before its id is looked
    /// up, in v1.32.0's order: a paused workflow, then one whose workflow task
    /// keeps failing, then one that is closing (`updateworkflow/api.go:118-155
    /// @ v1.32.0`). A closed workflow is refused nothing here: its lookup answers
    /// with the update's outcome, and otherwise the kernel refuses the request.
    ///
    /// The kernel repeats the pause and task failure checks when it admits
    /// an update or attaches callbacks, since the run can change before the
    /// lane applies it. Only the runtime holds the volatile closing record
    /// (service/history/api/updateworkflow/api.go:118-155 @ v1.32.0).
    pub(super) fn refuse_update(&self, run_key: RunKey, state: &WorkflowState) -> Result<()> {
        let closing = self.close_attempt_tracking.contains(run_key)
            && state
                .pending_workflow_task
                .as_ref()
                .is_some_and(|pending| pending.started_event_id.is_some());
        match UpdateRefusal::of(state.status, state.workflow_task_attempt, closing) {
            Some(refusal) => Err(refusal.into_error()),
            None => Ok(()),
        }
    }

    /// Find the update `update_id` of `run_key` as a client sees it: in history,
    /// as an update the run holds admitted, or nowhere.
    async fn look_up_update(
        &self,
        run_key: RunKey,
        execution: ExecutionRef,
        update_id: &str,
    ) -> Result<UpdateLookup> {
        match self.repo.load_run(run_key).await? {
            LoadedRun::Existing(state) => {
                self.look_up_update_in(run_key, &state, execution, update_id)
                    .await
            }
            LoadedRun::Absent => Ok(UpdateLookup::Unknown),
        }
    }

    /// [`Self::look_up_update`] in `state`, the run's state as already read.
    async fn look_up_update_in(
        &self,
        run_key: RunKey,
        state: &WorkflowState,
        execution: ExecutionRef,
        update_id: &str,
    ) -> Result<UpdateLookup> {
        let workflow_execution = ExecutionRef {
            run_id: Some(state.run_id),
            ..execution
        };
        let history = self.repo.read_history_to_end(run_key, 0).await?;

        let mut accepted = None;
        for event in history {
            match event.kind {
                HistoryEventKind::WorkflowExecutionUpdateAccepted {
                    update_id: event_update_id,
                    update_name,
                    ..
                }
                | HistoryEventKind::WorkflowExecutionUpdateAcceptedV2 {
                    update_id: event_update_id,
                    update_name,
                    ..
                } if event_update_id == update_id => {
                    accepted = Some((event.event_id, update_name));
                }
                HistoryEventKind::WorkflowExecutionUpdateCompleted {
                    update_id: event_update_id,
                    accepted_event_id,
                    result,
                } if event_update_id == update_id => {
                    return Ok(UpdateLookup::Found(UpdateLifecycleSnapshot {
                        workflow_execution: workflow_execution.clone(),
                        update_id: update_id.to_string(),
                        update_name: accepted
                            .as_ref()
                            .map(|(_, name)| name.clone())
                            .unwrap_or_default(),
                        stage: UpdateLifecycleStage::Completed,
                        outcome: Some(UpdateOutcome::Completed {
                            accepted_event_id,
                            result,
                        }),
                    }));
                }
                // Failure-capable successor of the arm above (spec
                // speculative-wft K6, Req 7.2): a Success outcome reads as
                // Completed; a Failure outcome reads as the failure-shaped
                // outcome — the same caller-visible `Outcome{Failure}` a
                // rejection produces (v1.32.0 renders both identically on
                // the wire).
                HistoryEventKind::WorkflowExecutionUpdateCompletedV2 {
                    update_id: event_update_id,
                    update_name,
                    accepted_event_id,
                    outcome,
                }
                | HistoryEventKind::WorkflowExecutionUpdateCompletedV3 {
                    update_id: event_update_id,
                    update_name,
                    accepted_event_id,
                    outcome,
                    ..
                } if event_update_id == update_id => {
                    let resolved_name = if update_name.is_empty() {
                        accepted
                            .as_ref()
                            .map(|(_, name)| name.clone())
                            .unwrap_or_default()
                    } else {
                        update_name
                    };
                    let outcome = match outcome {
                        tokeira_kernel::UpdateEventOutcome::Success(result) => {
                            UpdateOutcome::Completed {
                                accepted_event_id,
                                result,
                            }
                        }
                        tokeira_kernel::UpdateEventOutcome::Failure(failure) => {
                            UpdateOutcome::Rejected {
                                accepted_event_id,
                                failure,
                            }
                        }
                        tokeira_kernel::UpdateEventOutcome::Empty => {
                            UpdateOutcome::CompletedEmpty { accepted_event_id }
                        }
                    };
                    return Ok(UpdateLookup::Found(UpdateLifecycleSnapshot {
                        workflow_execution: workflow_execution.clone(),
                        update_id: update_id.to_string(),
                        update_name: resolved_name,
                        stage: UpdateLifecycleStage::Completed,
                        outcome: Some(outcome),
                    }));
                }
                HistoryEventKind::WorkflowExecutionUpdateRejected {
                    update_id: event_update_id,
                    failure,
                    rejected_request_sequencing_event_id,
                    ..
                } if event_update_id == update_id => {
                    return Ok(UpdateLookup::Found(UpdateLifecycleSnapshot {
                        workflow_execution: workflow_execution.clone(),
                        update_id: update_id.to_string(),
                        update_name: accepted
                            .as_ref()
                            .map(|(_, name)| name.clone())
                            .unwrap_or_default(),
                        stage: UpdateLifecycleStage::Completed,
                        outcome: Some(UpdateOutcome::Rejected {
                            accepted_event_id: rejected_request_sequencing_event_id,
                            failure,
                        }),
                    }));
                }
                _ => {}
            }
        }

        if let Some((_accepted_event_id, update_name)) = accepted {
            // An accepted-but-never-completed update on a CLOSED run resolves
            // as COMPLETED with the server-authored completed-before failure —
            // v1.32.0's registry rebuild aborts the rehydrated Accepted state
            // with `AcceptedUpdateCompletedWorkflowFailure` when the workflow
            // is no longer running (registry.go:455-484 @ v1.32.0).
            if !state.is_open() {
                return Ok(UpdateLookup::Found(UpdateLifecycleSnapshot {
                    workflow_execution: workflow_execution.clone(),
                    update_id: update_id.to_string(),
                    update_name,
                    stage: UpdateLifecycleStage::Completed,
                    outcome: Some(UpdateOutcome::AcceptedRunClosed),
                }));
            }
            return Ok(UpdateLookup::Found(UpdateLifecycleSnapshot {
                workflow_execution: workflow_execution.clone(),
                update_id: update_id.to_string(),
                update_name,
                stage: UpdateLifecycleStage::Accepted,
                outcome: None,
            }));
        }

        // An admitted update is one whose request this node holds, or one its
        // WorkflowExecutionUpdateAdmitted event delivers. Any other admitted id
        // is lost: a restart took its request, and v1.32.0, having forgotten it
        // on reload, finds no update (`update/registry.go:168-236, 461-480 @
        // v1.32.0`). The id leaves the run's state with the next command.
        if self
            .update_registry
            .contains_registered_update(run_key, update_id)
            || state.history_admitted_updates.contains(update_id)
        {
            let update_name = self
                .update_registry
                .peek_update_info(run_key, update_id)
                .map(|request| request.update_name)
                .unwrap_or_default();
            return Ok(UpdateLookup::Found(UpdateLifecycleSnapshot {
                workflow_execution: workflow_execution.clone(),
                update_id: update_id.to_string(),
                update_name,
                stage: UpdateLifecycleStage::Admitted,
                outcome: None,
            }));
        }
        if state.admitted_updates.contains(update_id) {
            return Ok(UpdateLookup::Lost);
        }

        Ok(UpdateLookup::Unknown)
    }
}

/// One of v1.32.0's refusals of an update request to a running workflow.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum UpdateRefusal {
    /// The workflow is paused.
    Paused,
    /// The workflow's task keeps failing: its attempt is
    /// [`tokeira_kernel::limits::FAIL_UPDATE_WORKFLOW_TASK_ATTEMPT`] or more.
    Failing,
    /// The workflow has tried to close, and a workflow task is started.
    Closing,
}

impl UpdateRefusal {
    /// The refusal that answers an update request to a run with this `status`,
    /// workflow task attempt and closing record: the first of v1.32.0's that
    /// holds, in its order (`updateworkflow/api.go:118-155 @ v1.32.0`), or none.
    /// A closed run gets none, since its lookup answers. Nothing here depends on
    /// the update's id, so a request repeating a known id is refused as a new
    /// one is.
    fn of(status: ExecutionStatus, workflow_task_attempt: u32, closing: bool) -> Option<Self> {
        if !status.is_open() {
            None
        } else if status == ExecutionStatus::Paused {
            Some(Self::Paused)
        } else if workflow_task_attempt >= tokeira_kernel::limits::FAIL_UPDATE_WORKFLOW_TASK_ATTEMPT
        {
            Some(Self::Failing)
        } else if closing {
            Some(Self::Closing)
        } else {
            None
        }
    }

    /// The error a client gets for this refusal.
    fn into_error(self) -> anyhow::Error {
        match self {
            Self::Paused => crate::errors::UpdatePaused.into(),
            Self::Failing => crate::errors::WorkflowNotReady {
                message: crate::errors::UPDATE_WORKFLOW_TASK_FAILING,
            }
            .into(),
            Self::Closing => crate::errors::WorkflowClosing.into(),
        }
    }
}

/// What a client finds for an update id (`look_up_update`).
enum UpdateLookup {
    /// An update in history, or one the run holds admitted.
    Found(UpdateLifecycleSnapshot),
    /// An id the run holds admitted whose request a restart lost and that no
    /// history event delivers: v1.32.0 has forgotten it, so a retry is a new
    /// update.
    Lost,
    /// No update with this id.
    Unknown,
}

fn requested_stage(wait_policy: UpdateWaitPolicy) -> UpdateLifecycleStage {
    match wait_policy {
        UpdateWaitPolicy::Unspecified => UpdateLifecycleStage::Unspecified,
        UpdateWaitPolicy::Admitted => UpdateLifecycleStage::Admitted,
        UpdateWaitPolicy::Accepted => UpdateLifecycleStage::Accepted,
        UpdateWaitPolicy::Completed => UpdateLifecycleStage::Completed,
    }
}

/// The kernel's paused and failing refusals of an update request, which a
/// change between the runtime's read and the lane's apply can still raise,
/// answered as [`TokeiraRuntime::refuse_update`] answers them; any other error as
/// it is.
fn update_refusal(error: anyhow::Error) -> anyhow::Error {
    match error.downcast_ref::<crate::KernelRejected>() {
        Some(crate::KernelRejected(tokeira_kernel::Reject::WorkflowPaused)) => {
            UpdateRefusal::Paused.into_error()
        }
        Some(crate::KernelRejected(tokeira_kernel::Reject::UpdateWorkflowTaskFailing)) => {
            UpdateRefusal::Failing.into_error()
        }
        Some(crate::KernelRejected(tokeira_kernel::Reject::UpdateCallbacksWithoutRequestId)) => {
            crate::errors::UpdateCallbacksWithoutRequestId.into()
        }
        _ => error,
    }
}

#[cfg(test)]
mod tests {
    use proptest::prelude::*;
    use time::{Duration, OffsetDateTime};
    use tokeira_types::ExecutionStatus;

    use super::{UpdateRefusal, query_sticky_deadline, update_refusal};

    fn status() -> impl Strategy<Value = ExecutionStatus> {
        prop_oneof![
            Just(ExecutionStatus::Running),
            Just(ExecutionStatus::Paused),
            Just(ExecutionStatus::Completed),
            Just(ExecutionStatus::Failed),
            Just(ExecutionStatus::Cancelled),
            Just(ExecutionStatus::Terminated),
            Just(ExecutionStatus::ContinuedAsNew),
            Just(ExecutionStatus::TimedOut),
        ]
    }

    proptest! {
        // Feature: update-refusals, Property 1: The refusals come first, in order
        #[test]
        fn the_first_refusal_that_holds_answers(
            status in status(),
            attempt in 0u32..6,
            closing in any::<bool>(),
        ) {
            let refusal = UpdateRefusal::of(status, attempt, closing);
            let holding = [
                (status == ExecutionStatus::Paused, UpdateRefusal::Paused),
                (attempt >= 3, UpdateRefusal::Failing),
                (closing, UpdateRefusal::Closing),
            ];
            let expected = status
                .is_open()
                .then(|| holding.iter().find(|(holds, _)| *holds).map(|(_, refusal)| *refusal))
                .flatten();
            prop_assert_eq!(refusal, expected);
        }
    }

    /// The kernel's refusals, raised when the run changed after the runtime's
    /// read, answer as the runtime's own do; any other error passes through.
    #[test]
    fn the_kernels_update_refusals_answer_as_the_runtimes() {
        let paused =
            update_refusal(crate::KernelRejected(tokeira_kernel::Reject::WorkflowPaused).into());
        assert!(
            paused
                .downcast_ref::<crate::errors::UpdatePaused>()
                .is_some()
        );
        let failing = update_refusal(
            crate::KernelRejected(tokeira_kernel::Reject::UpdateWorkflowTaskFailing).into(),
        );
        assert_eq!(
            failing
                .downcast_ref::<crate::errors::WorkflowNotReady>()
                .map(|not_ready| not_ready.message),
            Some(crate::errors::UPDATE_WORKFLOW_TASK_FAILING)
        );
        let other = update_refusal(
            crate::KernelRejected(tokeira_kernel::Reject::RunClosed(
                ExecutionStatus::Completed,
            ))
            .into(),
        );
        assert!(other.downcast_ref::<crate::KernelRejected>().is_some());
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(100))]

        #[test]
        fn query_deadline_is_derived_from_enqueue_time(
            completion_age_seconds in 0i64..86_400,
            enqueue_seconds in 0i64..86_400,
            timeout_seconds in 1i64..600,
        ) {
            // Feature: api-conformance-client-misc, Property 6: derived dispatch and query deadlines
            let completion_time =
                OffsetDateTime::UNIX_EPOCH + Duration::seconds(enqueue_seconds - completion_age_seconds);
            let enqueued_at = OffsetDateTime::UNIX_EPOCH + Duration::seconds(enqueue_seconds);
            let deadline =
                query_sticky_deadline(enqueued_at, Duration::seconds(timeout_seconds));

            prop_assert_eq!(
                deadline,
                enqueued_at + Duration::seconds(timeout_seconds)
            );
            prop_assert_eq!(
                deadline - completion_time,
                Duration::seconds(timeout_seconds + completion_age_seconds)
            );
        }
    }
}
