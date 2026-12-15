//! Per-task-queue recent-poller bookkeeping.
//!
//! `DescribeTaskQueue` reports identities observed polling a queue during the
//! preceding few minutes, rather than only requests whose long poll is still
//! open. Temporal v1.32.0 keys this diagnostic history by worker identity and
//! retains it for the five-minute `PollerHistoryTTL` default
//! (`service/matching/poller_history.go:30-43` and
//! `common/dynamicconfig/constants.go:549-552 @ v1.32.0`). [`PollerRegistry`] keeps
//! this ephemeral view for Describe and poller scaling. A restart clears the
//! history without affecting workflow correctness.
//!
//! Temporal eagerly removes a worker when `CancelOutstandingWorkerPolls`
//! reports shutdown (`service/matching/matching_engine.go:1416-1428 @ v1.32.0`).
//! Tokeira applies the same removal when its conformance-wired
//! shutdown-cancellation policy is enabled; with the stock-disabled default,
//! entries retain the ordinary bounded TTL.
//! A cancelled poll deliberately does not refresh its completion timestamp, so
//! cancellation cannot extend that stale window or re-add a future eager
//! removal (`service/matching/task_queue_partition_manager.go:853-857 @ v1.32.0`).

use std::{
    collections::HashMap,
    sync::{Arc, RwLock},
};

use time::{Duration, OffsetDateTime};
use tokeira_runtime::NexusQueueKey;
use tokeira_types::{BuildId, DeploymentId, QueueKey, WorkerIdentity};

const POLLER_HISTORY_TTL: Duration = Duration::minutes(5);

#[cfg(not(feature = "conformance"))]
fn poller_history_ttl() -> Duration {
    POLLER_HISTORY_TTL
}

#[cfg(feature = "conformance")]
fn poller_history_ttl() -> Duration {
    crate::conformance::overrides::reads()
        .get_duration("matching.PollerHistoryTTL")
        .and_then(|value| Duration::try_from(value).ok())
        .unwrap_or(POLLER_HISTORY_TTL)
}

/// One worker identity recently observed polling a task queue.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ActivePoller {
    /// SDK-reported worker identity, used as the registry's deduplication key.
    pub identity: WorkerIdentity,
    /// Latest poll-admission or non-cancelled poll-end observation.
    pub last_accessed_at: OffsetDateTime,
    /// Deployment reported with this physical poll, when the worker is versioned.
    pub deployment: Option<DeploymentId>,
    /// Build ID reported with this physical poll, when the worker is versioned.
    pub build_id: Option<BuildId>,
}

// Nexus uses the same physical-queue history for scaling but must never
// appear among workflow or activity pollers with the same queue name
// (service/matching/matching_engine.go:2742-2755 @ v1.32.0).
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
enum PollerQueue {
    Task(QueueKey),
    Nexus(NexusQueueKey),
}

#[derive(Debug, Default)]
struct PollerRegistryState {
    pollers: RwLock<HashMap<PollerQueue, HashMap<WorkerIdentity, ActivePoller>>>,
}

impl PollerRegistryState {
    fn record(&self, queue: PollerQueue, identity: WorkerIdentity, observed_at: OffsetDateTime) {
        if identity.0.is_empty() {
            // Anonymous polls receive the limiter floor and leave no history
            // (service/matching/task_queue_partition_manager.go:832-835,853-857 @ v1.32.0).
            return;
        }
        let (deployment, build_id) = match &queue {
            PollerQueue::Task(q) => (q.deployment.clone(), q.build_id.clone()),
            PollerQueue::Nexus(q) => (q.deployment.clone(), q.build_id.clone()),
        };
        self.pollers
            .write()
            .expect("poller registry poisoned")
            .entry(queue)
            .or_default()
            .insert(
                identity.clone(),
                ActivePoller {
                    identity,
                    last_accessed_at: observed_at,
                    deployment,
                    build_id,
                },
            );
    }

    /// Identities recorded on exactly `queue` (one physical queue, not the
    /// family) within `history_ttl`. A read lock and no pruning: callers ask on
    /// every matched poll, and [`Self::pollers_at`] prunes on Describe.
    fn count_at(&self, queue: &PollerQueue, now: OffsetDateTime, history_ttl: Duration) -> usize {
        let cutoff = now - history_ttl;
        self.pollers
            .read()
            .expect("poller registry poisoned")
            .get(queue)
            .map_or(0, |entries| {
                entries
                    .values()
                    .filter(|poller| poller.last_accessed_at > cutoff)
                    .count()
            })
    }

    fn pollers_at(
        &self,
        queue: &QueueKey,
        now: OffsetDateTime,
        history_ttl: Duration,
    ) -> Vec<ActivePoller> {
        let cutoff = now - history_ttl;
        let mut pollers = self.pollers.write().expect("poller registry poisoned");
        let mut by_identity_and_version =
            HashMap::<(WorkerIdentity, Option<DeploymentId>, Option<BuildId>), ActivePoller>::new();
        pollers.retain(|registered_queue, entries| {
            entries.retain(|_, poller| poller.last_accessed_at > cutoff);
            // Describe aggregates physical queues of the selected task type
            // (service/matching/matching_engine.go:1508-1534 @ v1.32.0).
            if let PollerQueue::Task(registered_queue) = registered_queue
                && registered_queue.namespace_id == queue.namespace_id
                && registered_queue.task_queue == queue.task_queue
                && registered_queue.task_kind == queue.task_kind
            {
                for poller in entries.values() {
                    // The same worker can poll multiple deployment versions.
                    let observed = by_identity_and_version
                        .entry((
                            poller.identity.clone(),
                            poller.deployment.clone(),
                            poller.build_id.clone(),
                        ))
                        .or_insert_with(|| poller.clone());
                    if poller.last_accessed_at > observed.last_accessed_at {
                        *observed = poller.clone();
                    }
                }
            }
            !entries.is_empty()
        });

        let mut recent = by_identity_and_version.into_values().collect::<Vec<_>>();
        // Hash iteration must not leak into public response ordering. Temporal
        // does not promise an order, but stable output keeps tests and operator
        // diffs deterministic.
        recent.sort_by(|left, right| {
            left.identity
                .0
                .cmp(&right.identity.0)
                .then_with(|| {
                    left.deployment
                        .as_ref()
                        .map(|deployment| deployment.0.as_str())
                        .cmp(
                            &right
                                .deployment
                                .as_ref()
                                .map(|deployment| deployment.0.as_str()),
                        )
                })
                .then_with(|| {
                    left.build_id
                        .as_ref()
                        .map(|build_id| build_id.0.as_str())
                        .cmp(&right.build_id.as_ref().map(|build_id| build_id.0.as_str()))
                })
        });
        recent
    }

    fn remove_worker(
        &self,
        namespace_id: tokeira_types::NamespaceId,
        task_queue: &tokeira_types::TaskQueueName,
        identity: &WorkerIdentity,
    ) {
        let mut pollers = self.pollers.write().expect("poller registry poisoned");
        pollers.retain(|queue, entries| {
            let (ns, name) = match queue {
                PollerQueue::Task(q) => (q.namespace_id, &q.task_queue),
                PollerQueue::Nexus(q) => (q.namespace_id, &q.task_queue),
            };
            if ns == namespace_id && name == task_queue {
                entries.remove(identity);
            }
            !entries.is_empty()
        });
    }

    fn remove(&self, queue: &PollerQueue, identity: &WorkerIdentity) {
        let mut pollers = self.pollers.write().expect("poller registry poisoned");
        let remove_queue = pollers.get_mut(queue).is_some_and(|entries| {
            entries.remove(identity);
            entries.is_empty()
        });
        if remove_queue {
            pollers.remove(queue);
        }
    }
}

/// Ephemeral recent-poller history shared by poll and Describe handlers.
#[derive(Clone, Debug, Default)]
pub struct PollerRegistry {
    state: Arc<PollerRegistryState>,
}

impl PollerRegistry {
    /// Record a poll start and return a finalizer for non-cancelled completion.
    ///
    /// Call [`PollerGuard::completed`] after the poll future resolves, including
    /// the long-poll timeout case. Dropping the guard without completing it is
    /// the cancellation path and intentionally leaves the admission timestamp.
    pub fn register(
        &self,
        queue: QueueKey,
        identity: WorkerIdentity,
        observed_at: OffsetDateTime,
    ) -> PollerGuard {
        self.register_queue(PollerQueue::Task(queue), identity, observed_at)
    }

    /// Maintain an independent history for each Nexus deployment version.
    pub(crate) fn register_nexus(
        &self,
        queue: NexusQueueKey,
        identity: WorkerIdentity,
        observed_at: OffsetDateTime,
    ) -> PollerGuard {
        self.register_queue(PollerQueue::Nexus(queue), identity, observed_at)
    }

    fn register_queue(
        &self,
        queue: PollerQueue,
        identity: WorkerIdentity,
        observed_at: OffsetDateTime,
    ) -> PollerGuard {
        self.state
            .record(queue.clone(), identity.clone(), observed_at);

        PollerGuard {
            state: self.state.clone(),
            queue,
            identity,
        }
    }

    /// Return identities observed on `queue` during the five-minute history
    /// window, deduplicated by worker identity.
    pub fn pollers(&self, queue: &QueueKey, now: OffsetDateTime) -> Vec<ActivePoller> {
        self.state.pollers_at(queue, now, poller_history_ttl())
    }

    /// Eagerly remove one worker identity from every physical version and task
    /// kind in a task-queue family after worker shutdown.
    pub fn remove_worker(
        &self,
        namespace_id: tokeira_types::NamespaceId,
        task_queue: &tokeira_types::TaskQueueName,
        identity: &WorkerIdentity,
    ) {
        self.state.remove_worker(namespace_id, task_queue, identity);
    }

    #[cfg(test)]
    fn record_at(&self, queue: QueueKey, identity: WorkerIdentity, observed_at: OffsetDateTime) {
        self.state
            .record(PollerQueue::Task(queue), identity, observed_at);
    }

    #[cfg(test)]
    fn pollers_at(&self, queue: &QueueKey, now: OffsetDateTime) -> Vec<ActivePoller> {
        self.state.pollers_at(queue, now, POLLER_HISTORY_TTL)
    }
}

/// Poll-lifetime finalizer that distinguishes completion from cancellation.
///
/// A normally resolved poll consumes the guard through [`Self::completed`]. If
/// tonic cancels the handler by dropping its future, ordinary guard drop has no
/// side effect and therefore cannot refresh the worker's poller-history entry.
#[must_use = "call completed after a non-cancelled poll result"]
#[derive(Debug)]
pub struct PollerGuard {
    state: Arc<PollerRegistryState>,
    queue: PollerQueue,
    identity: WorkerIdentity,
}

impl PollerGuard {
    /// Including identities from another version would inflate this queue's
    /// decision budget (service/matching/physical_task_queue_manager.go:902-910 @ v1.32.0).
    pub(crate) fn recent_count(&self, now: OffsetDateTime) -> usize {
        self.state.count_at(&self.queue, now, poller_history_ttl())
    }

    /// Refresh the identity after the poll resolves normally, including a
    /// deadline/long-poll timeout that returns no task.
    pub fn completed(self, observed_at: OffsetDateTime) {
        self.completed_at(observed_at);
    }

    /// Consume a poll finalizer without refreshing history because matching
    /// ended the poll as part of worker shutdown.
    pub fn cancelled(self) {
        // Shutdown cancellation differs from an arbitrary client disconnect:
        // matching has explicitly removed this worker from poller history, so
        // an admission racing that removal must be deleted as the poll unwinds
        // (`service/matching/matching_engine.go:1416-1428 @ v1.32.0`).
        self.state.remove(&self.queue, &self.identity);
    }

    fn completed_at(self, observed_at: OffsetDateTime) {
        // Dropping the future on cancellation skips this refresh
        // (service/matching/task_queue_partition_manager.go:853-857 @ v1.32.0).
        self.state.record(self.queue, self.identity, observed_at);
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use proptest::prelude::*;
    use time::{Duration, OffsetDateTime};
    use tokeira_runtime::NexusQueueKey;
    use tokeira_types::{
        BuildId, DeploymentId, NamespaceId, QueueKey, TaskKind, TaskQueueName, WorkerIdentity,
    };
    use uuid::Uuid;

    use super::{POLLER_HISTORY_TTL, PollerRegistry};

    fn queue() -> QueueKey {
        QueueKey {
            namespace_id: NamespaceId(Uuid::nil()),
            task_queue: TaskQueueName("queue".to_string()),
            task_kind: TaskKind::Workflow,
            deployment: None,
            build_id: None,
        }
    }

    #[test]
    fn nexus_scaling_counts_recent_distinct_identities_on_one_version() {
        let registry = PollerRegistry::default();
        let queue = queue();
        let now = OffsetDateTime::UNIX_EPOCH + Duration::hours(1);
        let key = NexusQueueKey::unversioned(queue.namespace_id, queue.task_queue.clone());
        let poll = registry.register_nexus(key.clone(), WorkerIdentity("one".into()), now);
        for worker in ["one", "two", ""] {
            registry
                .register_nexus(key.clone(), WorkerIdentity(worker.into()), now)
                .completed(now);
        }
        let mut other = key;
        other.deployment = Some(DeploymentId("orders".into()));
        other.build_id = Some(BuildId("blue".into()));
        registry
            .register_nexus(other, WorkerIdentity("three".into()), now)
            .completed(now);
        assert_eq!(poll.recent_count(now), 2);
        assert!(registry.pollers_at(&queue, now).is_empty());
        assert_eq!(poll.recent_count(now + POLLER_HISTORY_TTL), 0);
    }

    #[test]
    fn cancelled_poll_keeps_admission_observation() {
        let registry = PollerRegistry::default();
        let queue = queue();
        let admission = OffsetDateTime::UNIX_EPOCH + Duration::hours(1);

        let guard = registry.register(
            queue.clone(),
            WorkerIdentity("worker".to_string()),
            admission,
        );
        drop(guard);

        let pollers = registry.pollers_at(&queue, admission + Duration::seconds(1));
        assert_eq!(pollers.len(), 1);
        assert_eq!(pollers[0].identity.0, "worker");
        assert_eq!(pollers[0].last_accessed_at, admission);
    }

    #[test]
    fn shutdown_cancelled_poll_removes_admission_observation() {
        let registry = PollerRegistry::default();
        let queue = queue();
        let admission = OffsetDateTime::UNIX_EPOCH + Duration::hours(1);

        registry
            .register(
                queue.clone(),
                WorkerIdentity("worker".to_string()),
                admission,
            )
            .cancelled();

        assert!(
            registry
                .pollers_at(&queue, admission + Duration::seconds(1))
                .is_empty()
        );
    }

    #[test]
    fn non_cancelled_completion_advances_observation() {
        let registry = PollerRegistry::default();
        let queue = queue();
        let admission = OffsetDateTime::UNIX_EPOCH + Duration::hours(1);
        let completion = admission + Duration::seconds(30);

        let guard = registry.register(
            queue.clone(),
            WorkerIdentity("worker".to_string()),
            admission,
        );
        guard.completed_at(completion);

        let pollers = registry.pollers_at(&queue, completion + Duration::seconds(1));
        assert_eq!(pollers.len(), 1);
        assert_eq!(pollers[0].last_accessed_at, completion);
    }

    #[test]
    fn repeated_identity_is_deduplicated_at_latest_observation() {
        let registry = PollerRegistry::default();
        let queue = queue();
        let first = OffsetDateTime::UNIX_EPOCH + Duration::hours(1);
        let latest = first + Duration::seconds(30);
        let identity = WorkerIdentity("worker".to_string());

        registry.record_at(queue.clone(), identity.clone(), first);
        registry.record_at(queue.clone(), identity, latest);

        let pollers = registry.pollers_at(&queue, latest + Duration::seconds(1));
        assert_eq!(pollers.len(), 1);
        assert_eq!(pollers[0].last_accessed_at, latest);
    }

    #[test]
    fn task_queue_family_view_aggregates_physical_deployment_versions() {
        let registry = PollerRegistry::default();
        let root_queue = queue();
        let first = OffsetDateTime::UNIX_EPOCH + Duration::hours(1);
        let latest = first + Duration::seconds(30);
        let identity = WorkerIdentity("worker".to_string());
        let mut physical_queue = root_queue.clone();
        physical_queue.deployment = Some(DeploymentId("deployment-a".to_string()));
        physical_queue.build_id = Some(BuildId("build-a".to_string()));
        registry.record_at(physical_queue, identity.clone(), first);
        let mut newer_physical_queue = root_queue.clone();
        newer_physical_queue.deployment = Some(DeploymentId("deployment-a".to_string()));
        newer_physical_queue.build_id = Some(BuildId("build-b".to_string()));
        registry.record_at(newer_physical_queue, identity, latest);

        let pollers = registry.pollers_at(&root_queue, latest + Duration::seconds(1));
        assert_eq!(pollers.len(), 2);
        assert!(pollers.iter().all(|poller| poller.identity.0 == "worker"));
        assert_eq!(pollers[0].build_id.as_ref().unwrap().0, "build-a");
        assert_eq!(pollers[0].last_accessed_at, first);
        assert_eq!(pollers[1].build_id.as_ref().unwrap().0, "build-b");
        assert_eq!(pollers[1].last_accessed_at, latest);
    }

    #[test]
    fn observations_expire_at_five_minute_boundary() {
        let registry = PollerRegistry::default();
        let queue = queue();
        let now = OffsetDateTime::UNIX_EPOCH + Duration::hours(1);

        registry.record_at(
            queue.clone(),
            WorkerIdentity("expired".to_string()),
            now - POLLER_HISTORY_TTL,
        );
        registry.record_at(
            queue.clone(),
            WorkerIdentity("recent".to_string()),
            now - POLLER_HISTORY_TTL + Duration::nanoseconds(1),
        );

        let pollers = registry.pollers_at(&queue, now);
        assert_eq!(pollers.len(), 1);
        assert_eq!(pollers[0].identity.0, "recent");
    }

    // Feature: temporal-ui-support, Property 6: describe task queue pollers
    // Every recent identity appears exactly once at its latest observation.
    proptest! {
        #![proptest_config(ProptestConfig::with_cases(100))]

        #[test]
        fn recent_poller_history_is_deduplicated_and_ttl_bounded(
            observations in prop::collection::vec((0u8..8, 0i64..700), 0..64),
        ) {
            let registry = PollerRegistry::default();
            let queue = queue();
            let now = OffsetDateTime::UNIX_EPOCH + Duration::hours(2);
            let origin = now - Duration::seconds(700);
            let mut observations = observations;
            observations.sort_by_key(|(_, offset)| *offset);
            let mut latest = BTreeMap::new();

            for (worker, offset) in observations {
                let identity = format!("worker-{worker}");
                let observed_at = origin + Duration::seconds(offset);
                registry.record_at(
                    queue.clone(),
                    WorkerIdentity(identity.clone()),
                    observed_at,
                );
                latest.insert(identity, observed_at);
            }

            let expected = latest
                .into_iter()
                .filter(|(_, observed_at)| *observed_at > now - POLLER_HISTORY_TTL)
                .collect::<Vec<_>>();
            let actual = registry
                .pollers_at(&queue, now)
                .into_iter()
                .map(|poller| (poller.identity.0, poller.last_accessed_at))
                .collect::<Vec<_>>();

            prop_assert_eq!(actual, expected);
        }
    }
}
