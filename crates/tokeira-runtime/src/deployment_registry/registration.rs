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
    sync::Semaphore,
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

// Four permits match the default number of independent refusal holds on
// a root queue without partitioning the broker. An explicit /_sys/q/1 keeps
// its own single permit. Concurrent first polls can cost extra CAS retries,
// but a loser reloads the deployment and a repeat membership is a no-op.
// client/matching/client.go:419,440-454, common/dynamicconfig/constants.go:1356-1360,
// common/dynamicconfig/shared_constants.go:9-11,48-51 and
// service/matching/physical_task_queue_manager.go:758-817 @ v1.32.0
const ROOT_REGISTRATIONS: usize = 4;

type PhysicalQueue = (DeploymentKey, BuildId, VersionTaskQueue);

/// Only live polls retain a registration, including polls awaiting admission.
pub(super) type Registrations = Mutex<BTreeMap<PhysicalQueue, Weak<Registration>>>;

/// A physical queue owns its permits until the last poll finishes or is cancelled.
pub(super) struct Registration {
    queues: Arc<Registrations>,
    key: PhysicalQueue,
    permits: Semaphore,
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
            permits: Semaphore::new(
                if task_queue_family_name(&cmd.task_queue) == cmd.task_queue {
                    ROOT_REGISTRATIONS
                } else {
                    1
                },
            ),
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

    /// End the waits of polls that register their queue, for a node that stops:
    /// one that waits for a permit is answered as at its deadline, and a refusal
    /// is told without its hold. There is no way back.
    ///
    /// A registration that is being written goes on. Its caller must not be let
    /// go while the store may still commit it.
    pub(crate) fn stop_polls(&self) {
        self.polls_stopped.cancel();
    }

    /// Admit an existing member immediately. A new member can wait for the
    /// physical queue's permit until matching's poll deadline. A refusal holds
    /// the permit for five seconds unless the caller drops the future, the
    /// node stops its polls, or the runtime shuts down.
    ///
    /// `true` if the member is new. Its queue may then route tasks otherwise than
    /// before.
    pub async fn ensure_poll_registered(
        &self,
        cmd: RegisterPolledDeployment,
        poll_deadline: Instant,
    ) -> Result<bool, RegistryError> {
        if cmd.deployment_name.0.is_empty() || cmd.build_id.0.is_empty() {
            return Ok(false);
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
        // snapshot again after admission in case a predecessor registered us.
        // User-data read errors precede the deployment call and pass through.
        // service/matching/physical_task_queue_manager.go:758-800 @ v1.32.0
        if registered(
            self.routing_after_local_writes(cmd.namespace_id)
                .await?
                .as_ref(),
        ) {
            return Ok(false);
        }
        let queue = Registration::for_poll(&self.registrations, &cmd);
        // The poll context bounds permit acquisition. Once a refusal starts
        // its hold, expiry of that context cannot turn it into a timeout.
        // service/matching/physical_task_queue_manager.go:771-786,809-817,835-838 @ v1.32.0
        let _guard = self
            .registration_wait(async {
                tokio::select! {
                    // First, so that the permits which ended holds give back don't
                    // start one more write for each poll that queued for them.
                    biased;
                    () = self.polls_stopped.cancelled() => None,
                    permit = timeout_at(poll_deadline, queue.permits.acquire()) => permit.ok(),
                }
            })
            .await?
            .ok_or(RegistryError::RoutingTimedOut)?
            .expect("registration permits are never closed");
        let snapshot = self.routing_after_local_writes(cmd.namespace_id).await?;
        if registered(&snapshot) {
            return Ok(false);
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
                Ok(()) => return Ok(true),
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
        // Keep the registration permit through the delay.
        // Otherwise parallel polls could hammer storage throughout the backoff.
        // service/matching/physical_task_queue_manager.go:771-786,802-838 @ v1.32.0
        self.registration_wait(async {
            tokio::select! {
                () = self.polls_stopped.cancelled() => {}
                () = sleep(REGISTRATION_BACKOFF) => {}
            }
        })
        .await?;
        Err(error)
    }
}
