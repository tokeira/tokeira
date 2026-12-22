//! Recent pollers of each deployment version, by task queue and type.
//!
//! The edge records every poll that names a version here. Two checks read it:
//! a version with a recent poller can't be deleted, and a query pinned to a
//! drained version fails at once when none of the version's workflow pollers
//! can answer it. The history is ephemeral and local to the node, so routing
//! and workflow correctness never depend on it.
//!
//! One worker identity may poll for two versions at the same time, so each
//! version keeps its own history, as each physical queue does in Temporal
//! (service/matching/poller_history.go:30-51 @ v1.32.0).

use std::{
    collections::{HashMap, VecDeque},
    sync::{Arc, Mutex, MutexGuard},
};

use time::{Duration, OffsetDateTime};
use tokeira_types::{
    BuildId, DeploymentId, NamespaceId, TaskQueueName, WorkerIdentity, WorkerTaskClass,
};

use crate::deployment_registry::active_poller_window;

/// The most identities one queue's history holds. The oldest leaves first, so a
/// full history still says that its version has a recent poller, which is all the
/// checks here ask
/// (service/matching/poller_history.go:12-14,34-43 @ v1.32.0).
const MAX_POLLERS: usize = 1_000;

/// One deployment version's queue of one type, as its workers poll it.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct WorkerVersionQueue {
    /// Namespace containing the task queue.
    pub namespace_id: NamespaceId,
    /// Name the worker polled, which is the sticky name for a sticky poll.
    pub task_queue: TaskQueueName,
    /// Kind of task the poll takes.
    pub task_class: WorkerTaskClass,
    /// Worker Deployment the worker belongs to.
    pub deployment: DeploymentId,
    /// Build the worker runs.
    pub build_id: BuildId,
}

#[derive(Debug, Default)]
struct WorkerRegistryState {
    // Oldest observation first.
    pollers: HashMap<WorkerVersionQueue, VecDeque<(WorkerIdentity, OffsetDateTime)>>,
    last_sweep: Option<OffsetDateTime>,
}

/// Shared recent-poller history. Clones read and write the same history.
#[derive(Default, Clone, Debug)]
pub struct WorkerRegistry {
    inner: Arc<Mutex<WorkerRegistryState>>,
}

impl WorkerRegistry {
    fn state(&self) -> MutexGuard<'_, WorkerRegistryState> {
        self.inner.lock().expect("inner lock poisoned")
    }

    /// Record that `worker` polled `queue` at `now`.
    ///
    /// The history stays bounded because no reader looks further back than the
    /// window in which a poller counts as active. Older observations are dropped
    /// from this queue here, and from every other queue once a window, since a
    /// queue whose workers have gone may never be polled again.
    pub fn register(&self, queue: WorkerVersionQueue, worker: WorkerIdentity, now: OffsetDateTime) {
        let window = active_poller_window();
        let recent = |seen: OffsetDateTime| now - seen <= window;
        let mut state = self.state();
        if state.last_sweep.is_none_or(|last| !recent(last)) {
            state.last_sweep = Some(now);
            state.pollers.retain(|_, pollers| {
                pollers.retain(|(_, seen)| recent(*seen));
                !pollers.is_empty()
            });
        }
        let pollers = state.pollers.entry(queue).or_default();
        pollers.retain(|(identity, seen)| recent(*seen) && identity != &worker);
        if pollers.len() == MAX_POLLERS {
            pollers.pop_front();
        }
        pollers.push_back((worker, now));
    }

    /// Remove one worker's liveness observation after an explicit worker-shutdown
    /// request.
    ///
    /// Ordinary client cancellation does not call this method: v1.31.0 retains a
    /// poll admission for `PollerHistoryTTL`, which is observable by deployment
    /// deletion and scavenging. `CancelOutstandingWorkerPolls` is the distinct
    /// eager-removal path (`service/matching/matching_engine.go @ v1.31.0`).
    pub fn remove_worker(
        &self,
        namespace_id: NamespaceId,
        task_queue: &TaskQueueName,
        worker_identity: &WorkerIdentity,
    ) {
        self.state().pollers.retain(|queue, pollers| {
            if queue.namespace_id == namespace_id && &queue.task_queue == task_queue {
                pollers.retain(|(identity, _)| identity != worker_identity);
            }
            !pollers.is_empty()
        });
    }

    /// The queues that workers of any version of `deployment` polled within
    /// `recent_window`. This reads the history once, so a caller that asks about
    /// several versions or queues should pick them from the answer.
    pub(crate) fn recently_polled(
        &self,
        namespace_id: NamespaceId,
        deployment: &DeploymentId,
        now: OffsetDateTime,
        recent_window: Duration,
    ) -> Vec<WorkerVersionQueue> {
        self.state()
            .pollers
            .iter()
            .filter(|(queue, pollers)| {
                queue.namespace_id == namespace_id
                    && &queue.deployment == deployment
                    && pollers.iter().any(|(_, seen)| now - *seen <= recent_window)
            })
            .map(|(queue, _)| queue.clone())
            .collect()
    }

    /// Return whether a deployment version has a recent poll observation for
    /// one task-queue family and kind, with absent filters matching either.
    ///
    /// The kind filter matters for query blackhole detection: an activity or
    /// Nexus poller cannot answer a workflow query even when it shares the same
    /// task queue family and deployment version. v1.32.0 filters by kind too, but
    /// counts the pollers of every version of the workflow queue, and unversioned
    /// ones (service/matching/task_queue_partition_manager.go:1175-1197,2418-2449
    /// @ v1.32.0). Asking about one version fails a query at once when no worker
    /// of its version can answer, instead of at its deadline.
    pub fn has_recent_poller_for_deployment_version_on_task_queue(
        &self,
        namespace_id: NamespaceId,
        deployment: &DeploymentId,
        build_id: &BuildId,
        task_queue: Option<&TaskQueueName>,
        task_class: Option<WorkerTaskClass>,
        now: OffsetDateTime,
        recent_window: Duration,
    ) -> bool {
        self.state().pollers.iter().any(|(queue, pollers)| {
            queue.namespace_id == namespace_id
                && &queue.deployment == deployment
                && &queue.build_id == build_id
                && task_queue.is_none_or(|name| &queue.task_queue == name)
                && task_class.is_none_or(|class| queue.task_class == class)
                && pollers.iter().any(|(_, seen)| now - *seen <= recent_window)
        })
    }
}

#[cfg(test)]
mod tests {
    use proptest::prelude::*;

    use super::*;

    const WINDOW: Duration = Duration::minutes(5);

    fn queue(name: &str, build: &str) -> WorkerVersionQueue {
        WorkerVersionQueue {
            namespace_id: NamespaceId(uuid::Uuid::nil()),
            task_queue: TaskQueueName(name.into()),
            task_class: WorkerTaskClass::Workflow,
            deployment: DeploymentId("deployment".into()),
            build_id: BuildId(build.into()),
        }
    }

    fn is_polled(
        registry: &WorkerRegistry,
        queue: &WorkerVersionQueue,
        now: OffsetDateTime,
    ) -> bool {
        registry.has_recent_poller_for_deployment_version_on_task_queue(
            queue.namespace_id,
            &queue.deployment,
            &queue.build_id,
            Some(&queue.task_queue),
            Some(queue.task_class),
            now,
            WINDOW,
        )
    }

    fn worker(name: impl ToString) -> WorkerIdentity {
        WorkerIdentity(name.to_string())
    }

    #[test]
    fn a_shut_down_worker_leaves_and_the_queue_goes_with_the_last() {
        let registry = WorkerRegistry::default();
        let now = OffsetDateTime::UNIX_EPOCH;
        let queue = queue("queue", "build");
        registry.register(queue.clone(), worker("one"), now);
        registry.register(queue.clone(), worker("two"), now);
        let remove =
            |name| registry.remove_worker(queue.namespace_id, &queue.task_queue, &worker(name));

        remove("one");
        assert!(is_polled(&registry, &queue, now));
        remove("two");
        assert!(!is_polled(&registry, &queue, now));
        assert!(registry.state().pollers.is_empty());
    }

    #[test]
    fn one_worker_identity_retains_observations_on_multiple_physical_versions() {
        let registry = WorkerRegistry::default();
        let now = OffsetDateTime::UNIX_EPOCH;
        for build in ["build-a", "build-b"] {
            registry.register(queue("queue", build), worker("worker"), now);
        }
        for build in ["build-a", "build-b"] {
            assert!(is_polled(&registry, &queue("queue", build), now));
        }
    }

    proptest! {
        // Dropping old observations never changes an answer: it is the one that
        // a history of every poll gives.
        #[test]
        fn bounds_never_change_whether_a_version_is_polled(
            polls in prop::collection::vec((0u8..3, 0u8..3, 0i64..400), 1..40),
        ) {
            let registry = WorkerRegistry::default();
            let mut now = OffsetDateTime::UNIX_EPOCH;
            let mut all = Vec::new();
            for (name, build, gap) in polls {
                now += Duration::seconds(gap);
                registry.register(queue("queue", &build.to_string()), worker(name), now);
                all.push((build, now));
                for build in 0..3 {
                    let polled = all.iter().any(|(b, seen)| *b == build && now - *seen <= WINDOW);
                    prop_assert_eq!(
                        is_polled(&registry, &queue("queue", &build.to_string()), now),
                        polled
                    );
                }
            }
        }
    }

    #[test]
    fn a_queue_holds_the_thousand_most_recent_identities() {
        let registry = WorkerRegistry::default();
        let now = OffsetDateTime::UNIX_EPOCH;
        let queue = queue("queue", "build");
        for i in 0..MAX_POLLERS {
            registry.register(queue.clone(), worker(i), now);
        }
        registry.register(queue.clone(), worker(0), now);
        registry.register(queue.clone(), worker("newest"), now);

        let state = registry.state();
        let held: Vec<_> = state.pollers[&queue].iter().map(|(id, _)| id).collect();
        assert_eq!(held.len(), 1_000);
        assert_eq!(held[0], &worker(2));
        assert_eq!(held[998..], [&worker(0), &worker("newest")]);
    }

    #[test]
    fn observations_leave_after_the_window_on_every_queue() {
        let registry = WorkerRegistry::default();
        let start = OffsetDateTime::UNIX_EPOCH;
        let (idle, busy) = (queue("idle", "build"), queue("busy", "build"));
        registry.register(idle.clone(), worker("idle"), start);

        // The checks count a poll exactly one window old, so it must still be here.
        registry.register(busy.clone(), worker("first"), start + WINDOW);
        assert!(is_polled(&registry, &idle, start + WINDOW));

        let after = start + WINDOW + Duration::NANOSECOND;
        registry.register(busy.clone(), worker("second"), after);
        let state = registry.state();
        assert!(!state.pollers.contains_key(&idle));
        assert_eq!(state.pollers[&busy].len(), 2);
    }
}
