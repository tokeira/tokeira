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
use tokeira_storage::DeploymentTaskQueueType;
use tokeira_types::{NamespaceId, QueueKey, TaskKind, TaskQueueName, WorkerIdentity};

use crate::translate::PollVersioning;

const POLLER_HISTORY_TTL: Duration = Duration::minutes(5);
// Matching bounds each physical history independently, even when a queue
// sees a fresh identity on every poll (service/matching/poller_history.go:12-14,30-43
// and service/matching/physical_task_queue_manager.go:170 @ v1.32.0).
const MAX_POLLERS: usize = 1_000;
// What a poll that sends no rate reports. Only an activity poll can send one:
// matching drops the queue metadata of the other two types
// (service/matching/task_queue_partition_manager.go:59, poller_history.go:73-78
// and matching_engine.go:705-712,981-989,2748-2754 @ v1.32.0).
const DEFAULT_RATE_PER_SECOND: f64 = 100_000.0;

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
#[derive(Clone, Debug, PartialEq)]
pub struct ActivePoller {
    /// SDK-reported worker identity, used as the registry's deduplication key.
    pub identity: WorkerIdentity,
    /// Latest poll-admission or non-cancelled poll-end observation.
    pub last_accessed_at: OffsetDateTime,
    /// The version fields of the latest poll, as sent. The queue alone decides
    /// which version this worker is listed under.
    pub versioning: PollVersioning,
    /// Tasks per second the worker asked to be limited to.
    pub rate_per_second: f64,
}

// A name has a separate queue for each of its three types
// (service/matching/matching_engine.go:2742-2755 @ v1.32.0).
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
enum PollerQueue {
    Task(QueueKey),
    Nexus(NexusQueueKey),
}

impl PollerQueue {
    fn belongs_to(
        &self,
        namespace_id: NamespaceId,
        task_queue: &TaskQueueName,
        task_queue_type: DeploymentTaskQueueType,
    ) -> bool {
        let (ns, name, ty) = match self {
            Self::Task(queue) => (
                queue.namespace_id,
                &queue.task_queue,
                match queue.task_kind {
                    TaskKind::Workflow => DeploymentTaskQueueType::Workflow,
                    TaskKind::Activity => DeploymentTaskQueueType::Activity,
                },
            ),
            Self::Nexus(queue) => (
                queue.namespace_id,
                &queue.task_queue,
                DeploymentTaskQueueType::Nexus,
            ),
        };
        ns == namespace_id && name == task_queue && ty == task_queue_type
    }

    /// `deployment:build`, or empty for the unversioned queue.
    fn version_id(&self) -> String {
        let (deployment, build) = match self {
            Self::Task(queue) => (&queue.deployment, &queue.build_id),
            Self::Nexus(queue) => (&queue.deployment, &queue.build_id),
        };
        match (deployment, build) {
            (Some(deployment), Some(build)) => format!("{}:{}", deployment.0, build.0),
            _ => String::new(),
        }
    }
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
        namespace_id: NamespaceId,
        task_queue: &TaskQueueName,
        task_queue_type: DeploymentTaskQueueType,
        now: OffsetDateTime,
        history_ttl: Duration,
    ) -> Vec<(String, ActivePoller)> {
        self.prune(now, now.saturating_sub(history_ttl));
        let mut recent = Vec::new();
        for (queue, entries) in &self.pollers {
            if queue.belongs_to(namespace_id, task_queue, task_queue_type) {
                // The version selected by Describe is the physical queue's. A
                // sticky worker's own deployment belongs only in its PollerInfo
                // (service/matching/task_queue_partition_manager.go:749-756,1420-1436
                // and service/matching/poller_history.go:60-66 @ v1.32.0).
                let id = queue.version_id();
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
        namespace_id: NamespaceId,
        task_queue: &TaskQueueName,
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

    /// Record the start of a workflow or activity poll and return a finalizer
    /// for non-cancelled completion.
    ///
    /// Call [`PollerGuard::completed`] after the poll future resolves, including
    /// the long-poll timeout case. Dropping the guard without completing it is
    /// the cancellation path and intentionally leaves the admission timestamp.
    ///
    /// Sticky polls share one physical history across deployments. Preserve
    /// the options for both observations, including the completion refresh
    /// (service/matching/task_queue_partition_manager.go:749-756,832-835,853-857
    /// and service/matching/poller_history.go:60-66 @ v1.32.0).
    ///
    /// `rate_per_second` is the limit an activity worker sent, if it sent one.
    /// A sent 0 asks for no tasks, so it isn't replaced by the default.
    pub(crate) fn register_task(
        &self,
        mut queue: QueueKey,
        identity: WorkerIdentity,
        observed_at: OffsetDateTime,
        sticky: bool,
        rate_per_second: Option<f64>,
        versioning: PollVersioning,
    ) -> PollerGuard {
        let poller = ActivePoller {
            identity,
            last_accessed_at: observed_at,
            versioning,
            rate_per_second: rate_per_second.unwrap_or(DEFAULT_RATE_PER_SECOND),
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
        versioning: PollVersioning,
    ) -> PollerGuard {
        let poller = ActivePoller {
            identity,
            last_accessed_at: observed_at,
            versioning,
            rate_per_second: DEFAULT_RATE_PER_SECOND,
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
    pub fn pollers(
        &self,
        namespace_id: NamespaceId,
        task_queue: &TaskQueueName,
        task_queue_type: DeploymentTaskQueueType,
        now: OffsetDateTime,
    ) -> Vec<ActivePoller> {
        self.pollers_by_version(namespace_id, task_queue, task_queue_type, now)
            .into_iter()
            .map(|(_, poller)| poller)
            .collect()
    }

    /// Enhanced Describe selects by physical version even for sticky workers.
    pub(crate) fn pollers_by_version(
        &self,
        namespace_id: NamespaceId,
        task_queue: &TaskQueueName,
        task_queue_type: DeploymentTaskQueueType,
        now: OffsetDateTime,
    ) -> Vec<(String, ActivePoller)> {
        self.state().pollers_at(
            namespace_id,
            task_queue,
            task_queue_type,
            now,
            poller_history_ttl(),
        )
    }

    /// Eagerly remove one worker identity from every physical version and task
    /// kind in a task-queue family after worker shutdown.
    pub fn remove_worker(
        &self,
        namespace_id: NamespaceId,
        task_queue: &TaskQueueName,
        identity: &WorkerIdentity,
    ) {
        self.state()
            .remove_worker(namespace_id, task_queue, identity);
    }

    #[cfg(test)]
    fn register(
        &self,
        queue: QueueKey,
        identity: WorkerIdentity,
        observed_at: OffsetDateTime,
    ) -> PollerGuard {
        self.register_task(
            queue,
            identity,
            observed_at,
            false,
            None,
            Default::default(),
        )
    }

    #[cfg(test)]
    fn record_at(&self, queue: QueueKey, identity: WorkerIdentity, observed_at: OffsetDateTime) {
        drop(self.register(queue, identity, observed_at));
    }

    #[cfg(test)]
    fn pollers_at(&self, queue: &QueueKey, now: OffsetDateTime) -> Vec<ActivePoller> {
        let task_queue_type = match queue.task_kind {
            TaskKind::Workflow => DeploymentTaskQueueType::Workflow,
            TaskKind::Activity => DeploymentTaskQueueType::Activity,
        };
        self.pollers(queue.namespace_id, &queue.task_queue, task_queue_type, now)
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
    use tokeira_storage::DeploymentTaskQueueType;
    use tokeira_types::{
        BuildId, DeploymentId, NamespaceId, QueueKey, TaskKind, TaskQueueName, WorkerIdentity,
    };
    use uuid::Uuid;

    use super::{ActivePoller, MAX_POLLERS, POLLER_HISTORY_TTL, PollerQueue, PollerRegistry};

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
        let pollers = registry.pollers_at(&queue, now);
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
        drop(registry.register_nexus(
            key.clone(),
            WorkerIdentity("idle".into()),
            now,
            Default::default(),
        ));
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
                None,
                Default::default(),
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
        let poll = registry.register_nexus(
            key.clone(),
            WorkerIdentity("one".into()),
            now,
            Default::default(),
        );
        for worker in ["one", "two", ""] {
            registry
                .register_nexus(
                    key.clone(),
                    WorkerIdentity(worker.into()),
                    now,
                    Default::default(),
                )
                .completed(now);
        }
        let mut other = key;
        other.deployment = Some(DeploymentId("orders".into()));
        other.build_id = Some(BuildId("blue".into()));
        registry
            .register_nexus(
                other,
                WorkerIdentity("three".into()),
                now,
                Default::default(),
            )
            .completed(now);
        assert_eq!(poll.recent_count(now), 2);
        assert!(registry.pollers_at(&queue, now).is_empty());
        assert_eq!(poll.recent_count(now + POLLER_HISTORY_TTL), 0);
    }

    fn nexus_key(version: Option<&str>) -> NexusQueueKey {
        NexusQueueKey {
            deployment: version.map(|_| DeploymentId("orders".into())),
            build_id: version.map(|build| BuildId(build.into())),
            ..NexusQueueKey::unversioned(queue().namespace_id, queue().task_queue)
        }
    }

    fn nexus_pollers(registry: &PollerRegistry, now: OffsetDateTime) -> Vec<(String, String)> {
        registry
            .pollers_by_version(
                queue().namespace_id,
                &queue().task_queue,
                DeploymentTaskQueueType::Nexus,
                now,
            )
            .into_iter()
            .map(|(version, poller)| (version, poller.identity.0))
            .collect()
    }

    #[test]
    fn nexus_pollers_are_listed_by_version_and_never_with_the_other_types() {
        let registry = PollerRegistry::default();
        let now = OffsetDateTime::UNIX_EPOCH;
        for (version, worker) in [(Some("green"), "b"), (Some("blue"), "b"), (None, "a")] {
            drop(registry.register_nexus(
                nexus_key(version),
                WorkerIdentity(worker.into()),
                now,
                Default::default(),
            ));
        }
        let activity = QueueKey {
            task_kind: TaskKind::Activity,
            ..queue()
        };
        registry.record_at(queue(), WorkerIdentity("workflow".into()), now);
        registry.record_at(activity.clone(), WorkerIdentity("activity".into()), now);

        let listed = [("", "a"), ("orders:blue", "b"), ("orders:green", "b")]
            .map(|(version, worker)| (version.to_owned(), worker.to_owned()));
        assert_eq!(nexus_pollers(&registry, now), listed);
        for (queue, worker) in [(queue(), "workflow"), (activity, "activity")] {
            let pollers = registry.pollers_at(&queue, now);
            assert_eq!(pollers.len(), 1);
            assert_eq!(pollers[0].identity.0, worker);
        }
    }

    #[test]
    fn nexus_history_expires_and_holds_a_thousand_workers() {
        let registry = PollerRegistry::default();
        let now = OffsetDateTime::UNIX_EPOCH;
        for i in 0..=MAX_POLLERS {
            drop(registry.register_nexus(
                nexus_key(None),
                WorkerIdentity(i.to_string()),
                now,
                Default::default(),
            ));
        }
        let pollers = nexus_pollers(&registry, now);
        assert_eq!(pollers.len(), MAX_POLLERS);
        assert!(!pollers.iter().any(|(_, worker)| worker == "0"));
        let last = now + POLLER_HISTORY_TTL - Duration::NANOSECOND;
        assert_eq!(nexus_pollers(&registry, last).len(), MAX_POLLERS);
        assert!(nexus_pollers(&registry, now + POLLER_HISTORY_TTL).is_empty());
    }

    #[test]
    fn a_shut_down_worker_leaves_the_nexus_history() {
        let registry = PollerRegistry::default();
        let now = OffsetDateTime::UNIX_EPOCH;
        let poll = |worker: &str| {
            registry.register_nexus(
                nexus_key(Some("blue")),
                WorkerIdentity(worker.into()),
                now,
                Default::default(),
            )
        };
        let (removed, cancelled, kept) = (poll("removed"), poll("cancelled"), poll("kept"));
        drop(removed);
        registry.remove_worker(
            queue().namespace_id,
            &queue().task_queue,
            &WorkerIdentity("removed".into()),
        );
        cancelled.cancelled();
        kept.completed(now);
        let kept = [("orders:blue".to_owned(), "kept".to_owned())];
        assert_eq!(nexus_pollers(&registry, now), kept);
    }

    #[test]
    fn a_poller_reports_the_rate_it_sent_or_the_default() {
        let registry = PollerRegistry::default();
        let now = OffsetDateTime::UNIX_EPOCH;
        for (worker, rate) in [
            ("limited", Some(2.5)),
            ("paused", Some(0.0)),
            ("silent", None),
        ] {
            registry
                .register_task(
                    queue(),
                    WorkerIdentity(worker.into()),
                    now,
                    false,
                    rate,
                    Default::default(),
                )
                .completed(now);
        }
        let rates = |pollers: Vec<ActivePoller>| {
            pollers
                .into_iter()
                .map(|poller| (poller.identity.0, poller.rate_per_second))
                .collect::<Vec<_>>()
        };
        assert_eq!(
            rates(registry.pollers_at(&queue(), now)),
            [
                ("limited".to_owned(), 2.5),
                ("paused".to_owned(), 0.0),
                ("silent".to_owned(), 100_000.0)
            ]
        );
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

        let pollers = registry.pollers_by_version(
            root_queue.namespace_id,
            &root_queue.task_queue,
            DeploymentTaskQueueType::Workflow,
            latest + Duration::seconds(1),
        );
        assert!(
            pollers
                .iter()
                .all(|(_, poller)| poller.identity.0 == "worker")
        );
        let seen: Vec<_> = pollers
            .iter()
            .map(|(version, poller)| (version.as_str(), poller.last_accessed_at))
            .collect();
        assert_eq!(
            seen,
            [
                ("deployment-a:build-a", first),
                ("deployment-a:build-b", latest)
            ]
        );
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
