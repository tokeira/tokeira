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
    collections::{HashMap, VecDeque},
    sync::{Arc, Mutex, MutexGuard},
};

use time::{Duration, OffsetDateTime};
use tokeira_runtime::NexusQueueKey;
use tokeira_types::{BuildId, DeploymentId, QueueKey, WorkerIdentity};

const POLLER_HISTORY_TTL: Duration = Duration::minutes(5);
// Matching bounds each physical history independently, even when a queue
// sees a fresh identity on every poll (service/matching/poller_history.go:12-14,30-43
// and service/matching/physical_task_queue_manager.go:170 @ v1.32.0).
const MAX_POLLERS: usize = 1_000;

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
    // Oldest observation first. A refresh moves the worker to the back,
    // including ties on a coarse clock (common/cache/lru.go:333-341,393-410 @ v1.32.0).
    pollers: HashMap<PollerQueue, VecDeque<ActivePoller>>,
    last_sweep: Option<OffsetDateTime>,
}

impl PollerRegistryState {
    fn prune(&mut self, now: OffsetDateTime, cutoff: OffsetDateTime) {
        self.last_sweep = Some(now);
        self.pollers.retain(|_, entries| {
            entries.retain(|poller| poller.last_accessed_at > cutoff);
            !entries.is_empty()
        });
    }

    fn record(&mut self, queue: PollerQueue, poller: ActivePoller) {
        let now = poller.last_accessed_at;
        let ttl = poller_history_ttl();
        let cutoff = now.saturating_sub(ttl);
        // A queue that goes idle may never be described or polled again.
        // Amortize that cleanup over the history lifetime, which defaults to
        // the matching idle timeout (common/dynamicconfig/constants.go:549-552,1320-1323
        // and service/matching/physical_task_queue_manager.go:170-176 @ v1.32.0).
        if self.last_sweep.is_none_or(|last| now - last >= ttl) {
            self.prune(now, cutoff);
        }
        if poller.identity.0.is_empty() {
            // Anonymous polls leave no history
            // (service/matching/task_queue_partition_manager.go:832-835,853-857 @ v1.32.0).
            return;
        }
        let entries = self.pollers.entry(queue).or_default();
        entries
            .retain(|entry| entry.last_accessed_at > cutoff && entry.identity != poller.identity);
        if entries.len() == MAX_POLLERS {
            entries.pop_front();
        }
        entries.push_back(poller);
    }

    // Temporal's Size includes expired identities until eviction
    // (common/cache/lru.go:287-292 @ v1.32.0). Deliberately count only live
    // identities so idle workers cannot increase the decision budget just
    // because no one has described the queue recently.
    fn count_at(
        &mut self,
        queue: &PollerQueue,
        now: OffsetDateTime,
        history_ttl: Duration,
    ) -> usize {
        let cutoff = now.saturating_sub(history_ttl);
        let Some(entries) = self.pollers.get_mut(queue) else {
            return 0;
        };
        entries.retain(|poller| poller.last_accessed_at > cutoff);
        let count = entries.len();
        if count == 0 {
            self.pollers.remove(queue);
        }
        count
    }

    fn pollers_at(
        &mut self,
        queue: &QueueKey,
        now: OffsetDateTime,
        history_ttl: Duration,
    ) -> Vec<(String, ActivePoller)> {
        self.prune(now, now.saturating_sub(history_ttl));
        let mut recent = Vec::new();
        for (registered, entries) in &self.pollers {
            // The version selected by Describe is the physical queue's. A
            // sticky worker's own deployment belongs only in its PollerInfo
            // (service/matching/task_queue_partition_manager.go:749-756,1420-1436
            // and service/matching/poller_history.go:60-66 @ v1.32.0).
            if let PollerQueue::Task(key) = registered
                && key.namespace_id == queue.namespace_id
                && key.task_queue == queue.task_queue
                && key.task_kind == queue.task_kind
            {
                let id = match (&key.deployment, &key.build_id) {
                    (Some(deployment), Some(build)) => format!("{}:{}", deployment.0, build.0),
                    _ => String::new(),
                };
                recent.extend(entries.iter().map(|poller| (id.clone(), poller.clone())));
            }
        }
        // Keep response ordering independent of map iteration and refreshes.
        recent
            .sort_by(|(a, left), (b, right)| left.identity.0.cmp(&right.identity.0).then(a.cmp(b)));
        recent
    }

    fn remove_worker(
        &mut self,
        namespace_id: tokeira_types::NamespaceId,
        task_queue: &tokeira_types::TaskQueueName,
        identity: &WorkerIdentity,
    ) {
        self.pollers.retain(|queue, entries| {
            let (ns, name) = match queue {
                PollerQueue::Task(q) => (q.namespace_id, &q.task_queue),
                PollerQueue::Nexus(q) => (q.namespace_id, &q.task_queue),
            };
            if ns == namespace_id && name == task_queue {
                entries.retain(|poller| &poller.identity != identity);
            }
            !entries.is_empty()
        });
    }

    fn remove(&mut self, queue: &PollerQueue, identity: &WorkerIdentity) {
        let remove_queue = self.pollers.get_mut(queue).is_some_and(|entries| {
            entries.retain(|poller| &poller.identity != identity);
            entries.is_empty()
        });
        if remove_queue {
            self.pollers.remove(queue);
        }
    }
}

/// Ephemeral recent-poller history shared by poll and Describe handlers.
#[derive(Clone, Debug, Default)]
pub struct PollerRegistry {
    state: Arc<Mutex<PollerRegistryState>>,
}

impl PollerRegistry {
    fn state(&self) -> MutexGuard<'_, PollerRegistryState> {
        self.state.lock().expect("poller registry poisoned")
    }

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
        self.register_task(queue, identity, observed_at, false)
    }

    /// Sticky polls share one physical history across deployments. Preserve
    /// the options for both observations, including the completion refresh
    /// (service/matching/task_queue_partition_manager.go:749-756,832-835,853-857
    /// and service/matching/poller_history.go:60-66 @ v1.32.0).
    pub(crate) fn register_task(
        &self,
        mut queue: QueueKey,
        identity: WorkerIdentity,
        observed_at: OffsetDateTime,
        sticky: bool,
    ) -> PollerGuard {
        let poller = ActivePoller {
            identity,
            last_accessed_at: observed_at,
            deployment: queue.deployment.clone(),
            build_id: queue.build_id.clone(),
        };
        if sticky {
            queue.deployment = None;
            queue.build_id = None;
        }
        self.register_queue(PollerQueue::Task(queue), poller)
    }

    /// Maintain an independent history for each Nexus deployment version.
    pub(crate) fn register_nexus(
        &self,
        queue: NexusQueueKey,
        identity: WorkerIdentity,
        observed_at: OffsetDateTime,
    ) -> PollerGuard {
        let poller = ActivePoller {
            identity,
            last_accessed_at: observed_at,
            deployment: queue.deployment.clone(),
            build_id: queue.build_id.clone(),
        };
        self.register_queue(PollerQueue::Nexus(queue), poller)
    }

    fn register_queue(&self, queue: PollerQueue, poller: ActivePoller) -> PollerGuard {
        self.state().record(queue.clone(), poller.clone());
        PollerGuard {
            registry: self.clone(),
            queue,
            poller,
        }
    }

    /// Each recent identity appears once per physical queue of the requested type.
    pub fn pollers(&self, queue: &QueueKey, now: OffsetDateTime) -> Vec<ActivePoller> {
        self.pollers_by_version(queue, now)
            .into_iter()
            .map(|(_, poller)| poller)
            .collect()
    }

    /// Enhanced Describe selects by physical version even for sticky workers.
    pub(crate) fn pollers_by_version(
        &self,
        queue: &QueueKey,
        now: OffsetDateTime,
    ) -> Vec<(String, ActivePoller)> {
        self.state().pollers_at(queue, now, poller_history_ttl())
    }

    /// Eagerly remove one worker identity from every physical version and task
    /// kind in a task-queue family after worker shutdown.
    pub fn remove_worker(
        &self,
        namespace_id: tokeira_types::NamespaceId,
        task_queue: &tokeira_types::TaskQueueName,
        identity: &WorkerIdentity,
    ) {
        self.state()
            .remove_worker(namespace_id, task_queue, identity);
    }

    #[cfg(test)]
    fn record_at(&self, queue: QueueKey, identity: WorkerIdentity, observed_at: OffsetDateTime) {
        drop(self.register(queue, identity, observed_at));
    }

    #[cfg(test)]
    fn pollers_at(&self, queue: &QueueKey, now: OffsetDateTime) -> Vec<ActivePoller> {
        self.pollers(queue, now)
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
    registry: PollerRegistry,
    queue: PollerQueue,
    poller: ActivePoller,
}

impl PollerGuard {
    /// Including identities from another version would inflate this queue's
    /// decision budget (service/matching/physical_task_queue_manager.go:902-910 @ v1.32.0).
    pub(crate) fn recent_count(&self, now: OffsetDateTime) -> usize {
        self.registry
            .state()
            .count_at(&self.queue, now, poller_history_ttl())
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
        self.registry
            .state()
            .remove(&self.queue, &self.poller.identity);
    }

    fn completed_at(mut self, observed_at: OffsetDateTime) {
        // Dropping the future on cancellation skips this refresh
        // (service/matching/task_queue_partition_manager.go:853-857 @ v1.32.0).
        self.poller.last_accessed_at = observed_at;
        self.registry.state().record(self.queue, self.poller);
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

    use super::{MAX_POLLERS, POLLER_HISTORY_TTL, PollerQueue, PollerRegistry};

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
    fn a_full_history_evicts_the_least_recent_identity_even_on_a_clock_tie() {
        let registry = PollerRegistry::default();
        let queue = queue();
        let now = OffsetDateTime::UNIX_EPOCH;
        for i in 0..MAX_POLLERS {
            registry.record_at(queue.clone(), WorkerIdentity(i.to_string()), now);
        }
        registry.record_at(queue.clone(), WorkerIdentity("0".into()), now);
        let newest = registry.register(queue.clone(), WorkerIdentity("newest".into()), now);
        assert_eq!(newest.recent_count(now), 1_000);
        let pollers = registry.pollers(&queue, now);
        assert_eq!(pollers.len(), 1_000);
        assert!(pollers.iter().any(|p| p.identity.0 == "0"));
        assert!(!pollers.iter().any(|p| p.identity.0 == "1"));
        assert!(pollers.iter().any(|p| p.identity.0 == "newest"));
    }

    #[test]
    fn recording_prunes_expired_workers_and_reclaims_idle_nexus_queues_without_describe() {
        let registry = PollerRegistry::default();
        let queue = queue();
        let now = OffsetDateTime::UNIX_EPOCH;
        let key = NexusQueueKey::unversioned(queue.namespace_id, queue.task_queue.clone());
        drop(registry.register_nexus(key.clone(), WorkerIdentity("idle".into()), now));
        registry.record_at(
            queue.clone(),
            WorkerIdentity("first".into()),
            now + Duration::SECOND,
        );
        registry.record_at(
            queue.clone(),
            WorkerIdentity("second".into()),
            now + POLLER_HISTORY_TTL,
        );
        assert!(
            !registry
                .state()
                .pollers
                .contains_key(&PollerQueue::Nexus(key))
        );
        let last = now + POLLER_HISTORY_TTL + Duration::SECOND;
        let poll = registry.register(queue.clone(), WorkerIdentity("third".into()), last);
        assert_eq!(registry.state().pollers[&PollerQueue::Task(queue)].len(), 2);
        assert_eq!(poll.recent_count(last + POLLER_HISTORY_TTL), 0);
        assert!(registry.state().pollers.is_empty());
    }

    #[test]
    fn sticky_versions_share_a_single_history_for_scaling() {
        let registry = PollerRegistry::default();
        let now = OffsetDateTime::UNIX_EPOCH;
        let poll = |build: &str| {
            registry.register_task(
                QueueKey {
                    deployment: Some(DeploymentId("orders".into())),
                    build_id: Some(BuildId(build.into())),
                    ..queue()
                },
                WorkerIdentity(build.into()),
                now,
                true,
            )
        };
        let blue = poll("blue");
        poll("green").completed(now);
        assert_eq!(blue.recent_count(now), 2);
        assert_eq!(registry.state().pollers.len(), 1);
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
