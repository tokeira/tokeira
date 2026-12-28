//! What only the homes of a version's task queues know: whether workers still poll
//! the version, and how fast its tasks arrive and leave.
//!
//! A poll is recorded only in the memory of its task queue's home. A version's
//! queues can have their homes on several nodes, so the node that decides about
//! the version asks the others. Temporal asks matching, which answers from the
//! node that owns each queue (service/worker/workerdeployment/version_activities.go:156-187
//! @ v1.32.0).
//!
//! No answer is not the same as no pollers. A delete is then refused with an
//! error that can be retried, and the server's own eviction leaves the version
//! alone. A node that has just become a queue's home knows of no polls until the
//! queue's workers poll again, as in Temporal, where the history belongs to the
//! loaded queue (service/matching/poller_history.go:30-51 @ v1.32.0).
//!
//! The statistics of a version only inform its reader, so there a queue whose home
//! gives no answer shows its stored backlog without rates.
//!
//! The way to the homes also carries the news that routing changed, for the tasks
//! that wait there.

use std::{
    collections::{BTreeMap, BTreeSet},
    fmt,
    sync::Arc,
};

use async_trait::async_trait;
use time::OffsetDateTime;
use tokeira_storage::{
    BuildId, DeploymentKey, DeploymentName, DeploymentTaskQueueType, StoredVersion,
    StoredWorkerDeployment, VersionTaskQueue, WorkerDeploymentVersionKey,
};
use tokeira_types::{DeploymentId, NamespaceId, WorkerTaskClass};

use super::{
    DeploymentRegistry, RegistryCommit, RegistryError, RegistryMutation, active_poller_window,
};
use crate::HeldQueueStats;

/// How often one update asks the homes. The second time is for a queue that a
/// worker added while they were asked the first time. A third would let workers
/// that keep adding queues hold up the caller for as long as they do.
const MAX_ROUNDS: usize = 2;

/// Reaches the nodes that are home to a version's task queues.
#[async_trait]
pub trait PeerPollRecords: fmt::Debug + Send + Sync {
    /// Find which of `builds` had a worker poll any of `queues` recently, for the
    /// type of task that the queue is given with.
    ///
    /// This leaves out the queues whose home is this node, since the caller reads
    /// its own record. It returns within a short, fixed time and names each queue
    /// that it has no answer for.
    async fn recently_polled(
        &self,
        namespace_id: NamespaceId,
        deployment: &DeploymentName,
        builds: &BTreeSet<BuildId>,
        queues: &BTreeSet<VersionTaskQueue>,
    ) -> PeerPolls;

    /// Read the statistics that the homes of `queues` hold for `version`: for each
    /// queue, those of the work that is bound to no version, then the version's.
    ///
    /// This too leaves out the queues whose home is this node. It returns within a
    /// short, fixed time, without the queues that it has no answer for.
    async fn held_stats(
        &self,
        namespace_id: NamespaceId,
        version: &WorkerDeploymentVersionKey,
        queues: &BTreeSet<VersionTaskQueue>,
    ) -> BTreeMap<VersionTaskQueue, [HeldQueueStats; 2]>;

    /// Tell every other node that a change of the namespace's routing is stored,
    /// and try again for a short, fixed time where that fails. A node that never
    /// hears of it follows by the reads that it makes anyway.
    async fn routing_changed(&self, namespace_id: NamespaceId);
}

/// What the other nodes answered.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct PeerPolls {
    /// Builds with a recent poll on one of the queues.
    pub polled: BTreeSet<BuildId>,
    /// Queues whose home didn't answer, where any build may have been polled.
    pub unanswered: BTreeSet<VersionTaskQueue>,
}

/// What one update knows about recent polls of the deployment's versions.
///
/// An update is validated against the record that its conditional write replaces,
/// and that validation can't wait for another node. When it needs an answer that
/// isn't here, it notes the question and refuses. The update then asks all of its
/// questions at once and is validated again.
pub(super) struct VersionPollers<'a> {
    registry: &'a DeploymentRegistry,
    rounds: usize,
    /// The queues that each build had when its question was asked, with the
    /// answer, which is `None` while a home owes its part. A worker can add a
    /// queue to its version meanwhile, which makes it a new question.
    answers: BTreeMap<BuildId, (BTreeSet<VersionTaskQueue>, Option<bool>)>,
    unasked: BTreeMap<BuildId, BTreeSet<VersionTaskQueue>>,
}

impl VersionPollers<'_> {
    /// Whether a worker polled the version recently. `None` means that a home
    /// hasn't answered, so it may have.
    ///
    /// Only the queues registered for the version count, and only for the types
    /// that it registered. A sticky queue isn't one, and its polls don't hold a
    /// version
    /// (service/worker/workerdeployment/version_workflow.go:665-692 and
    /// service/worker/workerdeployment/version_activities.go:156-187 @ v1.32.0).
    pub(super) fn recent(
        &mut self,
        deployment: &StoredWorkerDeployment,
        version: &StoredVersion,
        now: OffsetDateTime,
    ) -> Option<bool> {
        let (build, queues) = (&version.build_id, &version.polled_task_queues);
        // A poll that this node saw counts even if the queue has moved since.
        let polled_here = self.registry.builds_polled_here(
            deployment.namespace_id,
            &deployment.name,
            &BTreeSet::from([build.clone()]),
            queues,
            now,
        );
        if !polled_here.is_empty() {
            return Some(true);
        }
        if queues.is_empty() || self.registry.peer_poll_records.get().is_none() {
            return Some(false);
        }
        match self.answers.get(build) {
            Some((asked, answer)) if asked == queues => *answer,
            _ => {
                self.unasked.insert(build.clone(), queues.clone());
                None
            }
        }
    }

    /// Whether the last validation needed an answer that nobody has asked for.
    pub(super) fn must_ask(&self) -> bool {
        !self.unasked.is_empty()
    }

    /// Ask what the last validation needed, and once more what a home didn't
    /// answer before. Returns whether it asked, in which case the update must be
    /// validated again.
    pub(super) async fn ask(&mut self, key: &DeploymentKey) -> bool {
        let Some(records) = self
            .registry
            .peer_poll_records
            .get()
            .filter(|_| self.must_ask() && self.rounds < MAX_ROUNDS)
        else {
            return false;
        };
        self.rounds += 1;
        let mut questions = std::mem::take(&mut self.unasked);
        for (build, (queues, answer)) in &self.answers {
            if answer.is_none() {
                questions
                    .entry(build.clone())
                    .or_insert_with(|| queues.clone());
            }
        }
        let builds = questions.keys().cloned().collect();
        let queues = questions.values().flatten().cloned().collect();
        let polls = records
            .recently_polled(key.namespace_id, &key.deployment_name, &builds, &queues)
            .await;
        for (build, queues) in questions {
            let answer = if polls.polled.contains(&build) {
                Some(true)
            } else {
                queues.is_disjoint(&polls.unanswered).then_some(false)
            };
            self.answers.insert(build, (queues, answer));
        }
        true
    }
}

impl DeploymentRegistry {
    /// Install the way to other nodes' poll records before admitting requests.
    /// Without one, as on a single node, this node's own record is complete.
    pub fn set_peer_poll_records(&self, records: Arc<dyn PeerPollRecords>) {
        self.peer_poll_records
            .set(records)
            .expect("peer poll records installed only once");
    }

    /// [`PeerPollRecords::held_stats`], which is empty on a single node, the home of
    /// every queue.
    pub(crate) async fn stats_held_elsewhere(
        &self,
        namespace_id: NamespaceId,
        version: &WorkerDeploymentVersionKey,
        queues: &BTreeSet<VersionTaskQueue>,
    ) -> BTreeMap<VersionTaskQueue, [HeldQueueStats; 2]> {
        match self.peer_poll_records.get() {
            Some(records) => records.held_stats(namespace_id, version, queues).await,
            None => BTreeMap::new(),
        }
    }

    /// [`PeerPollRecords::routing_changed`]. A single node has nobody to tell.
    pub async fn announce_routing(&self, namespace_id: NamespaceId) {
        if let Some(records) = self.peer_poll_records.get() {
            records.routing_changed(namespace_id).await;
        }
    }

    pub(super) fn version_pollers(&self) -> VersionPollers<'_> {
        VersionPollers {
            registry: self,
            rounds: 0,
            answers: BTreeMap::new(),
            unasked: BTreeMap::new(),
        }
    }

    /// Which of `builds` had a worker poll any of `queues` recently, for the type
    /// of task that the queue is given with, as far as this node recorded it.
    pub(crate) fn builds_polled_here(
        &self,
        namespace_id: NamespaceId,
        deployment: &DeploymentName,
        builds: &BTreeSet<BuildId>,
        queues: &BTreeSet<VersionTaskQueue>,
        now: OffsetDateTime,
    ) -> BTreeSet<BuildId> {
        let deployment = DeploymentId(deployment.0.clone());
        self.worker_registry
            .recently_polled(namespace_id, &deployment, now, active_poller_window())
            .into_iter()
            .filter_map(|polled| {
                let queue = VersionTaskQueue {
                    name: polled.task_queue.0,
                    task_queue_type: match polled.task_class {
                        WorkerTaskClass::Workflow => DeploymentTaskQueueType::Workflow,
                        WorkerTaskClass::Activity => DeploymentTaskQueueType::Activity,
                        WorkerTaskClass::Nexus => DeploymentTaskQueueType::Nexus,
                        // A workflow poll takes queries too, and is recorded as one.
                        WorkerTaskClass::Query => return None,
                    },
                };
                let build = BuildId(polled.build_id.0);
                (queues.contains(&queue) && builds.contains(&build)).then_some(build)
            })
            .collect()
    }

    /// [`Self::mutate_deployment`] for an update that depends on whether versions
    /// are still polled.
    ///
    /// `validate` may refuse because an answer is missing. The missing answers are
    /// then fetched and it runs again on a fresh read, so nothing is decided on a
    /// record that changed while the other nodes were asked.
    pub(super) async fn mutate_with_pollers<T>(
        &self,
        key: &DeploymentKey,
        mut validate: impl FnMut(
            Option<&StoredWorkerDeployment>,
            OffsetDateTime,
            &mut VersionPollers<'_>,
        ) -> Result<RegistryMutation<T>, RegistryError>,
    ) -> Result<RegistryCommit<T>, RegistryError> {
        let mut pollers = self.version_pollers();
        loop {
            let result = self
                .mutate_deployment(key, |loaded, now| validate(loaded, now, &mut pollers))
                .await;
            // A committed update is final, whatever its validation left open.
            if result.is_ok() || !pollers.ask(key).await {
                return result;
            }
        }
    }
}
