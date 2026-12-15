//! Matching admits a poll against the queue's delivered memberships before
//! asking the deployment to register it. Only concurrent polls of the same
//! physical queue share the wait. The deployment CAS still orders writes.

use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex, Weak},
    time::Duration,
};

use tokeira_storage::{BuildId, DeploymentKey, VersionTaskQueue};
use tokio::{
    sync::Mutex as AsyncMutex,
    time::{Instant, sleep, timeout_at},
};

use super::{
    DeploymentRegistry, RegisterPolledDeployment, RegistryError, RoutingSnapshot,
    task_queue_family_name,
};

// A queue can span several deployments, so its limit is independent of
// each deployment's version capacity. Neither value is a local tuning knob.
// common/dynamicconfig/constants.go:1523-1533 and
// service/matching/physical_task_queue_manager.go:52 @ v1.32.0
const MAX_VERSIONS_IN_TASK_QUEUE: usize = 200;
const REGISTRATION_BACKOFF: Duration = Duration::from_secs(5);

#[cfg(not(feature = "conformance"))]
fn max_versions_in_task_queue() -> usize {
    MAX_VERSIONS_IN_TASK_QUEUE
}

#[cfg(feature = "conformance")]
fn max_versions_in_task_queue() -> usize {
    crate::conformance::reads()
        .get_i64("matching.maxVersionsInTaskQueue")
        .and_then(|value| usize::try_from(value).ok())
        .unwrap_or(MAX_VERSIONS_IN_TASK_QUEUE)
}

// Temporal spreads root polls over read partitions before selecting the
// versioned queue. Tokeira routes a name to one home and uses that same
// name in the broker. Root polls therefore share one lock. Inventing extra
// partitions here would allow concurrent retries against one physical queue.
// An explicit /_sys/q/1 is a separate queue even though membership spans q.
// client/matching/client.go:419,440-454, client/matching/loadbalancer.go:191-212,239-261 and
// service/matching/task_queue_partition_manager.go:749-757,848,2026-2037 @ v1.32.0
type PhysicalQueue = (DeploymentKey, BuildId, VersionTaskQueue);

/// Only live polls retain a registration, including polls awaiting the lock.
pub(super) type Registrations = Mutex<BTreeMap<PhysicalQueue, Weak<Registration>>>;

/// A physical queue owns its lock until the last poll finishes or is cancelled.
pub(super) struct Registration {
    queues: Arc<Registrations>,
    key: PhysicalQueue,
    lock: AsyncMutex<()>,
}

impl Registration {
    fn for_poll(queues: &Arc<Registrations>, cmd: &RegisterPolledDeployment) -> Arc<Self> {
        let key = (
            cmd.key(),
            cmd.build_id.clone(),
            VersionTaskQueue {
                name: cmd.task_queue.clone(),
                task_queue_type: cmd.task_queue_type,
            },
        );
        let mut active = queues.lock().expect("registration lock poisoned");
        if let Some(queue) = active.get(&key).and_then(Weak::upgrade) {
            return queue;
        }
        let queue = Arc::new(Self {
            queues: queues.clone(),
            key,
            lock: AsyncMutex::new(()),
        });
        active.insert(queue.key.clone(), Arc::downgrade(&queue));
        queue
    }
}

impl Drop for Registration {
    fn drop(&mut self) {
        // The last waiter may disappear on cancellation. A new poll can
        // already have installed a replacement between the last Arc being
        // released and this lock being taken. Leave its gate intact.
        let mut active = self.queues.lock().expect("registration lock poisoned");
        if active
            .get(&self.key)
            .is_some_and(|queue| std::ptr::eq(queue.as_ptr(), self))
        {
            active.remove(&self.key);
        }
    }
}

impl DeploymentRegistry {
    // Shutdown must release idle waiters and holds without rejecting a
    // known member or interrupting a registration write already in flight.
    async fn registration_wait<T>(
        &self,
        wait: impl Future<Output = T>,
    ) -> Result<T, RegistryError> {
        let Some(shutdown) = &self.shutdown else {
            return Ok(wait.await);
        };
        let cancel = shutdown.cancellation_token();
        tokio::select! {
            biased;
            () = cancel.cancelled() => Err(RegistryError::RegistrationCancelled),
            result = wait => Ok(result),
        }
    }

    /// Admit an existing member immediately. A new member can wait for the
    /// physical queue's lock until matching's poll deadline. A refusal holds
    /// the lock for five seconds unless the caller drops the future or the
    /// runtime shuts down.
    pub async fn ensure_poll_registered(
        &self,
        cmd: RegisterPolledDeployment,
        poll_deadline: Instant,
    ) -> Result<(), RegistryError> {
        if cmd.deployment_name.0.is_empty() || cmd.build_id.0.is_empty() {
            return Ok(());
        }
        let member = VersionTaskQueue {
            name: task_queue_family_name(&cmd.task_queue).to_owned(),
            task_queue_type: cmd.task_queue_type,
        };
        let registered = |snapshot: &RoutingSnapshot| {
            snapshot.records.iter().any(|record| {
                record.name == cmd.deployment_name
                    && record
                        .versions
                        .get(&cmd.build_id)
                        .is_some_and(|version| version.polled_task_queues.contains(&member))
            })
        };
        // Another partition can deliver membership during a hold. A poll
        // that sees it need not queue behind that refusal. Consult the shared
        // snapshot again under the lock in case a predecessor registered us.
        // User-data read errors precede the deployment call and pass through.
        // service/matching/physical_task_queue_manager.go:758-800 @ v1.32.0
        if registered(
            self.routing_after_local_writes(cmd.namespace_id)
                .await?
                .as_ref(),
        ) {
            return Ok(());
        }
        let queue = Registration::for_poll(&self.registrations, &cmd);
        // The poll context bounds lock acquisition. Once a refusal starts
        // its hold, expiry of that context cannot turn it into a timeout.
        // service/matching/physical_task_queue_manager.go:771-786,809-817,835-838 @ v1.32.0
        let _guard = self
            .registration_wait(timeout_at(poll_deadline, queue.lock.lock()))
            .await?
            .map_err(|_| RegistryError::RoutingTimedOut)?;
        let snapshot = self.routing_after_local_writes(cmd.namespace_id).await?;
        if registered(&snapshot) {
            return Ok(());
        }
        // Count live members across deployments for this family and type.
        // Equality lets the deployment evict a version when it is also full.
        // service/matching/task_queue_partition_manager.go:2451-2457,
        // common/worker_versioning/worker_versioning.go:462-476 and
        // service/matching/physical_task_queue_manager.go:806-817 @ v1.32.0
        // Stop at the first excess member, the 201st at the default limit.
        let limit = max_versions_in_task_queue();
        let over_limit = snapshot
            .records
            .iter()
            .flat_map(|record| record.versions.values())
            .filter(|version| version.polled_task_queues.contains(&member))
            .nth(limit)
            .is_some();
        drop(snapshot);

        let error = if over_limit {
            RegistryError::RegistrationLimitReached(format!(
                "exceeding maximum number of Deployment Versions in this task queue (limit = {limit})"
            ))
        } else {
            match self.register_polled_deployment(cmd).await {
                Ok(()) => return Ok(()),
                Err(
                    error @ (RegistryError::RoutingTimedOut | RegistryError::RegistrationCancelled),
                ) => return Err(error),
                Err(
                    error @ (RegistryError::DeploymentLimitReached(_)
                    | RegistryError::RegistrationLimitReached(_)),
                ) => error,
                Err(error) => {
                    tracing::warn!(%error, "worker deployment registration failed");
                    RegistryError::DeploymentVersionNotReady
                }
            }
        };
        // Hold only this physical queue's async lock through the delay.
        // Otherwise parallel polls could hammer storage throughout the backoff.
        // service/matching/physical_task_queue_manager.go:771-786,802-838 @ v1.32.0
        self.registration_wait(sleep(REGISTRATION_BACKOFF)).await?;
        Err(error)
    }
}
