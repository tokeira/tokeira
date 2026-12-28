//! What a node does when the routing of a namespace's task queues changes.
//!
//! A task waits only in the memory of its queue's home, under the version that it
//! was routed to. The change itself can be made through any node. That node, and
//! every other one that it tells, reads the routing again and has the tasks that
//! wait there follow it, so a poll that already waits for them is served at once.
//! Temporal pushes the change to each task queue's root partition, whose other
//! partitions wait for it, and each of them picks the version of every waiting task
//! again (service/matching/matching_engine.go:2200-2350,
//! service/matching/user_data_manager.go:211-218 and
//! service/matching/task_queue_partition_manager.go:2460-2487 @ v1.32.0).
//!
//! The nodes don't hear of it at the same moment. For a short time, one can offer
//! or refuse a task by the routing that another has already left behind. The
//! functions below settle that by reading the routing again, never by waiting.
//! None of them has a say in what a run records: a start is still decided from the
//! run's own state, and discovery still finds a task that all of this misses.

use super::*;
use crate::{
    InMemoryActivityBroker, InMemoryBroker,
    activity_offers::incarnation,
    broker::{TimestampedActivityTask, TimestampedWorkflowTask},
    deployment_registry::RoutingSnapshot,
    runtime::{
        activity::activity_dispatch_task,
        workflow_task::{moved_queue, routed_activity_queue},
    },
    workflow_delivery::{normal_queue, routed_queue, workflow_task_source},
};
use tokeira_storage::StoredRoutingConfig;

#[cfg(test)]
#[path = "routing_change_tests.rs"]
mod tests;

impl<R> TokeiraRuntime<R>
where
    R: RunRepository + 'static,
{
    /// Have every task that waits here follow the namespace's routing as it is
    /// stored now. Call this once a change is stored, on this node or on another.
    ///
    /// It returns once it has read the routing, and moves the tasks in the
    /// background. An error means that some tasks may still wait where the old
    /// routing sent them. Calling it again is safe.
    pub async fn follow_new_routing(&self, namespace_id: NamespaceId) -> Result<()> {
        let Some(registry) = self.deployment_registry() else {
            return Ok(());
        };
        // Nexus tasks watch the listing, so for them this is enough.
        registry.invalidate_routing(namespace_id);
        // A node without a waiting task still routes the tasks of the runs that it
        // owns. An activity's route takes the listing at hand while the next one is
        // being read, so without this read the first ones would go by the old routing.
        registry.routing_after_local_writes(namespace_id).await?;
        let queue = |task_queue, task_kind| QueueKey {
            namespace_id,
            task_queue,
            task_kind,
            deployment: None,
            build_id: None,
        };
        for name in self.broker.routed_task_queues(namespace_id).await {
            self.reroute_waiting_workflow_tasks(&queue(name, TaskKind::Workflow))
                .await?;
        }
        // An activity's offer can have expired while no worker of its version
        // polled. Only discovery still knows of it, and it looks where workers poll.
        let mut names = self.activity_broker.routed_task_queues(namespace_id).await;
        names.extend(self.activity_discovery.polled_task_queues(namespace_id));
        for name in names {
            self.reroute_waiting_activities(&queue(name, TaskKind::Activity))
                .await?;
        }
        Ok(())
    }

    /// Have a workflow task that another node just offered here follow the queue's
    /// routing, if that changed so recently that its sender may not have known.
    /// v1.32.0 routes every task by the routing that its queue holds
    /// (service/matching/task_queue_partition_manager.go:2122-2349 @ v1.32.0).
    pub(super) async fn settle_late_workflow_task(&self, task: &DispatchableWorkflowTask) {
        let Some(registry) = self.deployment_registry() else {
            return;
        };
        let key = (task.run_key, task.logical_seq);
        let Some(arrival) = self.broker.late_arrival(&task.queue, key).await else {
            return;
        };
        let queue = task.queue.clone();
        let (repo, broker) = (self.repo.clone(), self.broker.clone());
        self.until_shutdown(async move {
            // Without the routing the task stays where it is until discovery
            // offers it again.
            if let Ok(listing) = registry
                .routing_after_local_writes(queue.namespace_id)
                .await
            {
                let routing = listing.workflow_routing(&queue.task_queue.0);
                settle_workflow_tasks(repo, broker, vec![arrival], routing, listing.sequence())
                    .await;
            }
        });
    }

    /// [`Self::settle_late_workflow_task`] for an activity.
    pub(super) async fn settle_late_activity(&self, task: &DispatchableActivityTask) {
        let Some(registry) = self.deployment_registry() else {
            return;
        };
        let Some(arrival) = self
            .activity_broker
            .late_arrival(&task.queue, &incarnation(task))
            .await
        else {
            return;
        };
        let namespace_id = task.queue.namespace_id;
        let (repo, broker) = (self.repo.clone(), self.activity_broker.clone());
        self.until_shutdown(async move {
            if let Ok(listing) = registry.routing_after_local_writes(namespace_id).await {
                settle_activities(repo, broker, vec![arrival], listing).await;
            }
        });
    }

    /// The routing of the queue of `state`'s workflow tasks, `None` without worker
    /// deployments. If `outdated` says that another node knows better than the
    /// listing held here, this reads it again.
    pub(super) async fn workflow_routing_unless(
        &self,
        state: &WorkflowState,
        outdated: impl Fn(&StoredRoutingConfig) -> bool,
    ) -> Result<Option<StoredRoutingConfig>> {
        let Some(registry) = self.deployment_registry() else {
            return Ok(None);
        };
        let (namespace_id, name) = (state.namespace_id, &state.task_queue.0);
        let listing = registry.workflow_task_listing(namespace_id, name).await?;
        let routing = listing.workflow_routing(name);
        if !outdated(&routing) {
            return Ok(Some(routing));
        }
        let listing = registry.routing_after(namespace_id, &listing).await?;
        Ok(Some(listing.workflow_routing(name)))
    }

    /// Start an offer on the node that owns its run. If that node refuses because
    /// the queue's routing has moved the task, it knows of a change that this node
    /// doesn't yet. The task is then offered to its new version here, and the poll
    /// waits on.
    pub(super) async fn start_on_owner(
        &self,
        starter: &dyn crate::WorkflowTaskStarter,
        home: ShardId,
        offered: DispatchableWorkflowTask,
        worker: WorkerIdentity,
    ) -> Result<StartedWorkflowTask> {
        let result = starter.start(home, offered.clone(), worker).await;
        if result
            .as_ref()
            .is_err_and(|error| error.is::<crate::WorkflowOfferMoved>())
            && let Err(error) = self.offer_to_new_version(home, offered).await
        {
            tracing::warn!(
                ?error,
                "failed to reroute a refused workflow task; discovery will"
            );
        }
        result
    }

    async fn offer_to_new_version(
        &self,
        home: ShardId,
        offered: DispatchableWorkflowTask,
    ) -> Result<()> {
        let prepared = self
            .prepare_workflow_start_scoped(offered.run_key, "queue-home/moved")
            .await?;
        let state = prepared.state();
        let stays = |routing: &StoredRoutingConfig| moved_queue(state, &offered, routing).is_none();
        let routing = self.workflow_routing_unless(state, stays).await?;
        if let Some(queue) = routing.and_then(|routing| moved_queue(state, &offered, &routing)) {
            self.offer_on_moved_queue(state, offered, queue, Some(home))
                .await;
        }
        Ok(())
    }
}

/// Read the run of each task in `waiting` and have the task wait for the version
/// that `routing`, from the listing `sequence`, gives it, until a later listing
/// decides.
pub(super) async fn settle_workflow_tasks<R: RunRepository>(
    repo: Arc<R>,
    broker: InMemoryBroker,
    waiting: Vec<TimestampedWorkflowTask>,
    routing: StoredRoutingConfig,
    sequence: u64,
) {
    for offer in waiting {
        let (queue, source) = match repo.load_run(offer.task.run_key).await {
            Ok(LoadedRun::Existing(state)) => {
                let queue = routed_queue(Some(&routing), &state, normal_queue(&state));
                (queue, workflow_task_source(&state))
            }
            Ok(LoadedRun::Absent) => (offer.task.queue.clone(), offer.source),
            Err(error) => {
                tracing::warn!(
                    ?error,
                    run_key = %offer.task.run_key.0,
                    "failed to reroute a waiting workflow task; its next poll or discovery will"
                );
                (offer.task.queue.clone(), offer.source)
            }
        };
        if !broker
            .settle_waiting_task(&offer, queue, source, sequence)
            .await
        {
            return;
        }
    }
}

/// Read the run of each activity in `waiting` and have it wait for the version
/// that `listing` gives it, until a later listing decides.
pub(super) async fn settle_activities<R: RunRepository>(
    repo: Arc<R>,
    broker: InMemoryActivityBroker,
    waiting: Vec<TimestampedActivityTask>,
    listing: Arc<RoutingSnapshot>,
) {
    for offer in waiting {
        let task = &offer.task;
        let route = match repo.load_run(task.run_key).await {
            // A replaced attempt is dispatched afresh, so its offer stays
            // where it is until a start refuses it or it expires.
            Ok(LoadedRun::Existing(state)) => state
                .activities
                .get(&task.activity_id)
                .map(|activity| activity_dispatch_task(task.run_key, &state, activity))
                .filter(|current| incarnation(current) == incarnation(task))
                .map(|current| routed_activity_queue(&listing, &state, current.queue)),
            Ok(LoadedRun::Absent) => None,
            Err(error) => {
                tracing::warn!(
                    ?error,
                    run_key = %task.run_key.0,
                    "failed to reroute a waiting activity; discovery will"
                );
                None
            }
        };
        let route = route.unwrap_or_else(|| (task.queue.clone(), task.dispatch_revision));
        if !broker
            .settle_waiting_task(&offer, route, listing.sequence())
            .await
        {
            return;
        }
    }
}
