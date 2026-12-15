//! Matching admits a poll against the queue's delivered memberships before
//! asking the deployment to register it. Only concurrent polls of the same
//! physical queue share the wait. The deployment CAS still orders writes.

use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex, Weak},
    time::Duration,
};

use tokeira_storage::{BuildId, DeploymentKey, VersionTaskQueue};
use tokio::sync::Mutex as AsyncMutex;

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

// Keep the partition in the lock key. Matching selects a physical queue
// for the deployment and build before taking its registration lock.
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
    /// Admit a versioned poll to matching, pacing refusals for that physical
    /// queue. The caller owns the future so its deadline releases both a queued
    /// waiter and an active hold. Runtime shutdown cancels both as well.
    pub async fn ensure_poll_registered(
        &self,
        cmd: RegisterPolledDeployment,
    ) -> Result<(), RegistryError> {
        if cmd.deployment_name.0.is_empty() || cmd.build_id.0.is_empty() {
            return Ok(());
        }
        let registration = self.admit_poll(cmd);
        let Some(shutdown) = &self.shutdown else {
            return registration.await;
        };
        let cancel = shutdown.cancellation_token();
        tokio::select! {
            biased;
            () = cancel.cancelled() => Err(RegistryError::RegistrationCancelled),
            result = registration => result,
        }
    }

    async fn admit_poll(&self, cmd: RegisterPolledDeployment) -> Result<(), RegistryError> {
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
        let _guard = queue.lock.lock().await;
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
        let over_limit = snapshot
            .records
            .iter()
            .flat_map(|record| record.versions.values())
            .filter(|version| version.polled_task_queues.contains(&member))
            .nth(MAX_VERSIONS_IN_TASK_QUEUE)
            .is_some();
        drop(snapshot);

        let error = if over_limit {
            RegistryError::RegistrationLimitReached(format!(
                "exceeding maximum number of Deployment Versions in this task queue (limit = {MAX_VERSIONS_IN_TASK_QUEUE})"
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
        tokio::time::sleep(REGISTRATION_BACKOFF).await;
        Err(error)
    }
}
