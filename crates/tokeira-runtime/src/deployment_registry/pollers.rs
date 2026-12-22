//! Whether workers still poll a version, on whichever node they poll.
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

use std::{
    collections::{BTreeMap, BTreeSet},
    fmt,
    sync::Arc,
};

use async_trait::async_trait;
use time::OffsetDateTime;
use tokeira_storage::{
    BuildId, DeploymentKey, DeploymentName, StoredVersion, StoredWorkerDeployment,
};
use tokeira_types::{
    BuildId as RuntimeBuildId, DeploymentId, NamespaceId, TaskQueueName, WorkerTaskClass,
};

use super::{
    DeploymentRegistry, MAX_CAS_ATTEMPTS, RegistryCommit, RegistryError, RegistryMutation,
    active_poller_window,
};

/// Reads the poll records of the nodes that are home to a version's task queues.
#[async_trait]
pub trait PeerPollRecords: fmt::Debug + Send + Sync {
    /// Find which of `builds` had a worker poll any of `queues` recently.
    ///
    /// This leaves out the queues whose home is this node, since the caller reads
    /// its own record. It returns within a short, fixed time and names each queue
    /// that it has no answer for. `workflow_only` leaves out the polls that can't
    /// answer a query.
    async fn recently_polled(
        &self,
        namespace_id: NamespaceId,
        deployment: &DeploymentName,
        builds: &BTreeSet<BuildId>,
        queues: &BTreeSet<String>,
        workflow_only: bool,
    ) -> PeerPolls;
}

/// What the other nodes answered.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct PeerPolls {
    /// Builds with a recent poll on one of the queues.
    pub polled: BTreeSet<BuildId>,
    /// Queues whose home didn't answer, where any build may have been polled.
    pub unanswered: BTreeSet<String>,
}

/// What one update knows about recent polls of the deployment's versions.
///
/// An update is validated against the record that its conditional write replaces,
/// and that validation can't wait for another node. When it needs an answer that
/// isn't here, it notes the question and refuses. The update then asks all of its
/// questions at once and is validated again.
pub(super) struct VersionPollers<'a> {
    registry: &'a DeploymentRegistry,
    /// The queues that each build had when its question was asked. A worker can
    /// add a queue to its version meanwhile, which makes it a new question.
    asked: BTreeMap<BuildId, BTreeSet<String>>,
    unasked: BTreeMap<BuildId, BTreeSet<String>>,
    peers: PeerPolls,
}

impl VersionPollers<'_> {
    /// Whether a worker polled the version recently. `None` means that a home
    /// hasn't answered, so it may have.
    ///
    /// Only the queues registered for the version count. A sticky queue isn't
    /// one, and its polls don't hold a version
    /// (service/worker/workerdeployment/version_workflow.go:665-692 and
    /// service/worker/workerdeployment/version_activities.go:156-187 @ v1.32.0).
    pub(super) fn recent(
        &mut self,
        deployment: &StoredWorkerDeployment,
        version: &StoredVersion,
        now: OffsetDateTime,
    ) -> Option<bool> {
        let build = &version.build_id;
        let queues: BTreeSet<String> = version
            .polled_task_queues
            .iter()
            .map(|queue| queue.name.clone())
            .collect();
        // A poll that this node saw counts even if the queue has moved since.
        if self.registry.polled_here(
            deployment.namespace_id,
            &deployment.name,
            build,
            queues.iter(),
            false,
            now,
        ) {
            return Some(true);
        }
        if queues.is_empty() || self.registry.peer_poll_records.get().is_none() {
            return Some(false);
        }
        if self.asked.get(build) != Some(&queues) {
            self.unasked.insert(build.clone(), queues);
            return None;
        }
        if self.peers.polled.contains(build) {
            Some(true)
        } else if queues.is_disjoint(&self.peers.unanswered) {
            Some(false)
        } else {
            None
        }
    }

    /// Whether the last validation needed an answer that nobody has asked for.
    pub(super) fn must_ask(&self) -> bool {
        !self.unasked.is_empty()
    }

    /// Ask what the last validation needed. Returns whether there was anything to
    /// ask, in which case the update must be validated again.
    pub(super) async fn ask(&mut self, key: &DeploymentKey) -> bool {
        let Some(records) = self
            .registry
            .peer_poll_records
            .get()
            .filter(|_| self.must_ask())
        else {
            return false;
        };
        let builds = self.unasked.keys().cloned().collect();
        let queues = self.unasked.values().flatten().cloned().collect();
        let answer = records
            .recently_polled(
                key.namespace_id,
                &key.deployment_name,
                &builds,
                &queues,
                false,
            )
            .await;
        self.peers.polled.extend(answer.polled);
        self.peers.unanswered.extend(answer.unanswered);
        self.asked.append(&mut self.unasked);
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

    pub(super) fn version_pollers(&self) -> VersionPollers<'_> {
        VersionPollers {
            registry: self,
            asked: BTreeMap::new(),
            unasked: BTreeMap::new(),
            peers: PeerPolls::default(),
        }
    }

    /// Whether this node recorded a recent poll of any of `queues` by a worker
    /// of `build`.
    pub(crate) fn polled_here<'q>(
        &self,
        namespace_id: NamespaceId,
        deployment: &DeploymentName,
        build: &BuildId,
        mut queues: impl Iterator<Item = &'q String>,
        workflow_only: bool,
        now: OffsetDateTime,
    ) -> bool {
        let deployment = DeploymentId(deployment.0.clone());
        let build = RuntimeBuildId(build.0.clone());
        let (records, window) = (&self.worker_registry, active_poller_window());
        let kind = workflow_only.then_some(WorkerTaskClass::Workflow);
        // Each question reads the whole record. A version that nobody polls, the
        // usual one to delete, needs one and not one for each queue.
        records.has_recent_poller_for_deployment_version(
            namespace_id,
            &deployment,
            &build,
            now,
            window,
        ) && queues.any(|queue| {
            records.has_recent_poller_for_deployment_version_on_task_queue(
                namespace_id,
                &deployment,
                &build,
                Some(&TaskQueueName(queue.clone())),
                kind,
                now,
                window,
            )
        })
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
        for _ in 0..MAX_CAS_ATTEMPTS {
            let result = self
                .mutate_deployment(key, |loaded, now| validate(loaded, now, &mut pollers))
                .await;
            // A committed update is final, whatever its validation left open.
            if result.is_ok() || !pollers.ask(key).await {
                return result;
            }
        }
        Err(RegistryError::ResourceExhausted(
            "worker deployment registry resource exhausted".to_string(),
        ))
    }
}
