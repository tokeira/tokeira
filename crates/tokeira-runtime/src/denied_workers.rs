//! Workers that have said that they are stopping, and get no more tasks for a while.
//!
//! Each task broker keeps its own set, in memory. A stopping worker can still have a
//! poll on its way, and a task that such a poll takes waits out its timeout. The worker
//! is gone soon after, so nobody needs to remember it for long. v1.32.0 forgets it after
//! thirty seconds too, and remembers as many of them
//! (`service/matching/matching_engine.go:84-90,326 @ v1.32.0`).

use std::collections::{HashMap, VecDeque};

use tokeira_types::{NamespaceId, TaskQueueName, WorkerIdentity};
use tokio::time::{Duration, Instant};

/// How long a worker gets nothing after it has said that it is stopping.
const DENIED_FOR: Duration = Duration::from_secs(30);

/// A set over this size forgets the worker that stopped first, whose time is the
/// closest to its end.
const MAX_DENIED: usize = 10_000;

/// A worker on the one task queue that it stopped polling.
type Denied = (NamespaceId, TaskQueueName, WorkerIdentity);

/// The workers that a broker gives nothing at the moment.
#[derive(Debug, Default)]
pub(crate) struct DeniedWorkers {
    until: HashMap<Denied, Instant>,
    /// The first to end comes first. A worker that stopped twice is in here twice, and
    /// only the later of the two ends it.
    ends: VecDeque<(Instant, Denied)>,
}

impl DeniedWorkers {
    /// Give `worker` nothing from `task_queue` for the next [`DENIED_FOR`].
    ///
    /// This also drops the workers whose time is over, so the set needs no timer.
    pub(crate) fn insert(
        &mut self,
        namespace_id: NamespaceId,
        task_queue: TaskQueueName,
        worker: WorkerIdentity,
    ) {
        let now = Instant::now();
        let denied = (namespace_id, task_queue, worker);
        self.until.insert(denied.clone(), now + DENIED_FOR);
        self.ends.push_back((now + DENIED_FOR, denied));
        while let Some((end, _)) = self.ends.front()
            && (*end <= now || self.ends.len() > MAX_DENIED)
        {
            let Some((end, denied)) = self.ends.pop_front() else {
                break;
            };
            if self.until.get(&denied) == Some(&end) {
                self.until.remove(&denied);
            }
        }
    }

    /// Whether `worker` gets nothing from `task_queue` now.
    pub(crate) fn contains(
        &self,
        namespace_id: NamespaceId,
        task_queue: &TaskQueueName,
        worker: &WorkerIdentity,
    ) -> bool {
        // Every poll asks this, and hardly any worker is stopping.
        !self.until.is_empty()
            && self
                .until
                .get(&(namespace_id, task_queue.clone(), worker.clone()))
                .is_some_and(|until| Instant::now() < *until)
    }
}

#[cfg(test)]
mod tests {
    use tokeira_types::{QueueKey, TaskKind};

    use super::*;
    use crate::{InMemoryActivityBroker, InMemoryBroker, NexusQueueKey, NexusTaskBroker};

    fn queue() -> TaskQueueName {
        TaskQueueName("queue".into())
    }

    fn worker(name: usize) -> WorkerIdentity {
        WorkerIdentity(format!("worker-{name}"))
    }

    #[tokio::test(start_paused = true)]
    async fn a_stopped_worker_is_forgotten_after_thirty_seconds() {
        let namespace = NamespaceId::new();
        let mut denied = DeniedWorkers::default();
        denied.insert(namespace, queue(), worker(1));
        denied.insert(namespace, queue(), worker(2));
        tokio::time::advance(Duration::from_secs(20)).await;
        // It says so again, and its time begins again.
        denied.insert(namespace, queue(), worker(2));
        tokio::time::advance(Duration::from_millis(9_999)).await;
        assert!(denied.contains(namespace, &queue(), &worker(1)));

        tokio::time::advance(Duration::from_millis(1)).await;
        assert!(!denied.contains(namespace, &queue(), &worker(1)));
        assert!(denied.contains(namespace, &queue(), &worker(2)));

        denied.insert(namespace, queue(), worker(3));
        assert_eq!(denied.until.len(), 2);
        assert_eq!(denied.ends.len(), 2);
    }

    #[tokio::test(start_paused = true)]
    async fn many_stopped_workers_push_out_the_first() {
        let namespace = NamespaceId::new();
        let mut denied = DeniedWorkers::default();
        for name in 0..=MAX_DENIED {
            denied.insert(namespace, queue(), worker(name));
        }
        assert_eq!(denied.until.len(), MAX_DENIED);
        assert_eq!(denied.ends.len(), MAX_DENIED);
        assert!(!denied.contains(namespace, &queue(), &worker(0)));
        assert!(denied.contains(namespace, &queue(), &worker(1)));
    }

    #[tokio::test(start_paused = true)]
    async fn every_broker_forgets_a_stopped_worker() {
        let namespace = NamespaceId::new();
        let on = |task_kind| QueueKey {
            namespace_id: namespace,
            task_queue: queue(),
            task_kind,
            deployment: None,
            build_id: None,
        };
        let (workflows, activities) =
            (InMemoryBroker::default(), InMemoryActivityBroker::default());
        let nexus = NexusTaskBroker::default();
        workflows.deny_worker(namespace, queue(), worker(1)).await;
        activities.deny_worker(namespace, queue(), worker(1)).await;
        nexus.deny_worker(namespace, queue(), worker(1)).await;

        for denied in [true, false] {
            let began = Instant::now();
            let wait = Duration::from_secs(1);
            let workflow = on(TaskKind::Workflow);
            assert_eq!(
                workflows.is_worker_denied(&workflow, &worker(1)).await,
                denied
            );
            let (activity, stopped) = (on(TaskKind::Activity), worker(1));
            let task = activities.poll_activity_task_for_worker(&activity, &stopped, wait);
            assert!(task.await.unwrap().is_none());
            let waited = began.elapsed();
            assert_eq!(waited.is_zero(), denied);
            let key = NexusQueueKey::unversioned(namespace, queue());
            assert_eq!(nexus.is_denied(&key, &worker(1)).await, denied);
            tokio::time::advance(DENIED_FOR - waited).await;
        }
    }
}
