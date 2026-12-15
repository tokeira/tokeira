//! Queue policy, deployment, provenance and projection-log boundaries.
//!
//! Projection deletion is one observation even when DSQL splits a large deletion
//! into transactions (dsql/projection_log.rs:194–236). The trait exposes only a
//! count, so this boundary cannot identify a partially deleted internal batch.
//! SQLx failures propagate from that delete's commit (line 230) and the read's
//! snapshot commit (line 151). Policy/deployment reads likewise propagate SQLx
//! (dsql/task_queue_config.rs:116–132;
//! dsql/worker_deployment_repository.rs:84–100,263–277,295–323,344–356).

use super::{
    super::{ResourceKey, StoreAccess, StoreOutcome, WriteDomain},
    HookedRepository, faults, outcomes,
    resources::named,
};
use crate::{
    ConflictToken, DeploymentCasResult, DeploymentKey, DeploymentName, ProjectionImageKey,
    ProjectionLog, ProjectionPage, ProvenancePut, StoredTaskQueueConfig, StoredTaskQueueConfigKey,
    StoredWorkerDeployment, TaskQueueConfigCasResult, TaskQueueConfigRepository,
    WorkerDeploymentRepository, WorkerTaskProvenance, WorkerTaskProvenanceError,
    WorkerTaskProvenanceStore,
};
use anyhow::Result;
use async_trait::async_trait;
use time::OffsetDateTime;
use tokeira_types::NamespaceId;

#[async_trait]
impl<R: ProjectionLog> ProjectionLog for HookedRepository<R> {
    async fn read_page(
        &self,
        partition_id: u32,
        fanout: u16,
        after: Option<ProjectionImageKey>,
        limit: usize,
    ) -> Result<ProjectionPage> {
        let call = self.call(
            "ProjectionLog",
            "read_page",
            StoreAccess::Read,
            vec![named(
                "projection-partition",
                format!("{partition_id}/{fanout}"),
            )],
        )?;
        self.invoke(
            call,
            self.inner.read_page(partition_id, fanout, after, limit),
            outcomes::projection_page,
            faults::raw,
        )
        .await
    }
    async fn delete_images(
        &self,
        partition_id: u32,
        fanout: u16,
        keys: &[ProjectionImageKey],
    ) -> Result<u64> {
        let call = self.call(
            "ProjectionLog",
            "delete_images",
            StoreAccess::Write(vec![WriteDomain::Projections]),
            std::iter::once(named(
                "projection-partition",
                format!("{partition_id}/{fanout}"),
            ))
            .chain(keys.iter().map(|key| {
                named(
                    "projection-image",
                    format!("{}/{}", key.run_key.0, key.transition_seq.0),
                )
            }))
            .collect(),
        )?;
        self.invoke(
            call,
            self.inner.delete_images(partition_id, fanout, keys),
            |count| outcomes::changed(&(*count > 0)),
            faults::raw,
        )
        .await
    }
}

#[async_trait]
impl<R: TaskQueueConfigRepository> TaskQueueConfigRepository for HookedRepository<R> {
    async fn load_task_queue_config(
        &self,
        key: &StoredTaskQueueConfigKey,
    ) -> Result<Option<StoredTaskQueueConfig>> {
        let call = self.call(
            "TaskQueueConfigRepository",
            "load_task_queue_config",
            StoreAccess::Read,
            queue_key(key),
        )?;
        self.invoke(
            call,
            self.inner.load_task_queue_config(key),
            outcomes::applied,
            faults::raw,
        )
        .await
    }
    async fn compare_and_swap_task_queue_config(
        &self,
        record: StoredTaskQueueConfig,
        expected_revision: Option<u64>,
    ) -> Result<TaskQueueConfigCasResult> {
        let call = self.call(
            "TaskQueueConfigRepository",
            "compare_and_swap_task_queue_config",
            StoreAccess::Write(vec![WriteDomain::ControlPlane]),
            queue_key(&record.key()),
        )?;
        self.invoke(
            call,
            self.inner
                .compare_and_swap_task_queue_config(record, expected_revision),
            |result| {
                outcomes::completion(match result {
                    TaskQueueConfigCasResult::Applied { .. } => StoreOutcome::Applied,
                    TaskQueueConfigCasResult::Conflict => StoreOutcome::Conflict,
                })
            },
            faults::task_queue_config,
        )
        .await
    }
    async fn list_all_task_queue_configs(&self) -> Result<Vec<StoredTaskQueueConfig>> {
        let call = self.call(
            "TaskQueueConfigRepository",
            "list_all_task_queue_configs",
            StoreAccess::Read,
            vec![named("repository", "task-queue-config")],
        )?;
        self.invoke(
            call,
            self.inner.list_all_task_queue_configs(),
            outcomes::applied,
            faults::raw,
        )
        .await
    }
}

#[async_trait]
impl<R: WorkerDeploymentRepository> WorkerDeploymentRepository for HookedRepository<R> {
    async fn load_deployment(&self, key: &DeploymentKey) -> Result<Option<StoredWorkerDeployment>> {
        let call = self.call(
            "WorkerDeploymentRepository",
            "load_deployment",
            StoreAccess::Read,
            deployment_key(key),
        )?;
        self.invoke(
            call,
            self.inner.load_deployment(key),
            outcomes::applied,
            faults::raw,
        )
        .await
    }
    async fn put_deployment(
        &self,
        record: StoredWorkerDeployment,
        expected: Option<ConflictToken>,
    ) -> Result<DeploymentCasResult> {
        let call = self.call(
            "WorkerDeploymentRepository",
            "put_deployment",
            StoreAccess::Write(vec![WriteDomain::ControlPlane]),
            vec![
                ResourceKey::Namespace(record.namespace_id),
                named(
                    "worker-deployment",
                    format!("{}/{}", record.namespace_id.0, record.name.0),
                ),
            ],
        )?;
        self.invoke(
            call,
            self.inner.put_deployment(record, expected),
            deployment_outcome,
            faults::deployment,
        )
        .await
    }
    async fn delete_deployment(
        &self,
        key: &DeploymentKey,
        expected: ConflictToken,
    ) -> Result<DeploymentCasResult> {
        let call = self.call(
            "WorkerDeploymentRepository",
            "delete_deployment",
            StoreAccess::Write(vec![WriteDomain::ControlPlane]),
            deployment_key(key),
        )?;
        self.invoke(
            call,
            self.inner.delete_deployment(key, expected),
            deployment_outcome,
            faults::deployment,
        )
        .await
    }
    async fn count_deployments(&self, namespace_id: NamespaceId, limit: usize) -> Result<usize> {
        let call = self.call(
            "WorkerDeploymentRepository",
            "count_deployments",
            StoreAccess::Read,
            vec![ResourceKey::Namespace(namespace_id)],
        )?;
        self.invoke(
            call,
            self.inner.count_deployments(namespace_id, limit),
            outcomes::applied,
            faults::raw,
        )
        .await
    }
    async fn list_deployments(
        &self,
        namespace_id: NamespaceId,
        after: Option<&DeploymentName>,
        limit: usize,
    ) -> Result<Vec<StoredWorkerDeployment>> {
        let call = self.call(
            "WorkerDeploymentRepository",
            "list_deployments",
            StoreAccess::Read,
            vec![ResourceKey::Namespace(namespace_id)],
        )?;
        self.invoke(
            call,
            self.inner.list_deployments(namespace_id, after, limit),
            outcomes::applied,
            faults::raw,
        )
        .await
    }
    async fn list_all_for_namespace(
        &self,
        namespace_id: NamespaceId,
    ) -> Result<Vec<StoredWorkerDeployment>> {
        let call = self.call(
            "WorkerDeploymentRepository",
            "list_all_for_namespace",
            StoreAccess::Read,
            vec![ResourceKey::Namespace(namespace_id)],
        )?;
        self.invoke(
            call,
            self.inner.list_all_for_namespace(namespace_id),
            outcomes::applied,
            faults::raw,
        )
        .await
    }
}

#[async_trait]
impl<R: WorkerTaskProvenanceStore> WorkerTaskProvenanceStore for HookedRepository<R> {
    async fn put(
        &self,
        record: WorkerTaskProvenance,
    ) -> Result<ProvenancePut, WorkerTaskProvenanceError> {
        let call = self
            .call(
                "WorkerTaskProvenanceStore",
                "put",
                StoreAccess::Write(vec![WriteDomain::ControlPlane]),
                vec![
                    ResourceKey::Namespace(record.origin.namespace_id),
                    named("task-token-digest", format!("{:02x?}", record.token_digest)),
                ],
            )
            .map_err(provenance_error)?;
        self.invoke_mapped(
            call,
            async { self.inner.put(record).await.map_err(anyhow::Error::from) },
            |result| {
                outcomes::completion(match result {
                    ProvenancePut::Inserted => StoreOutcome::Applied,
                    ProvenancePut::AlreadyPresent => StoreOutcome::Duplicate,
                })
            },
            faults::provenance,
            |error| provenance_error(error).into(),
        )
        .await
        .map_err(provenance_error)
    }
    async fn get(
        &self,
        token_digest: [u8; 32],
    ) -> Result<Option<WorkerTaskProvenance>, WorkerTaskProvenanceError> {
        let call = self
            .call(
                "WorkerTaskProvenanceStore",
                "get",
                StoreAccess::Read,
                vec![named("task-token-digest", format!("{token_digest:02x?}"))],
            )
            .map_err(provenance_error)?;
        self.invoke_mapped(
            call,
            async {
                self.inner
                    .get(token_digest)
                    .await
                    .map_err(anyhow::Error::from)
            },
            outcomes::applied,
            faults::provenance,
            |error| provenance_error(error).into(),
        )
        .await
        .map_err(provenance_error)
    }
    async fn delete(&self, token_digest: [u8; 32]) -> Result<(), WorkerTaskProvenanceError> {
        let call = self
            .call(
                "WorkerTaskProvenanceStore",
                "delete",
                StoreAccess::Write(vec![WriteDomain::ControlPlane]),
                vec![named("task-token-digest", format!("{token_digest:02x?}"))],
            )
            .map_err(provenance_error)?;
        self.invoke_mapped(
            call,
            async {
                self.inner
                    .delete(token_digest)
                    .await
                    .map_err(anyhow::Error::from)
            },
            outcomes::applied,
            faults::provenance,
            |error| provenance_error(error).into(),
        )
        .await
        .map_err(provenance_error)
    }
    async fn delete_expired(
        &self,
        now: OffsetDateTime,
        limit: usize,
    ) -> Result<usize, WorkerTaskProvenanceError> {
        let call = self
            .call(
                "WorkerTaskProvenanceStore",
                "delete_expired",
                StoreAccess::Write(vec![WriteDomain::ControlPlane]),
                vec![named("repository", "task-provenance")],
            )
            .map_err(provenance_error)?;
        self.invoke_mapped(
            call,
            async {
                self.inner
                    .delete_expired(now, limit)
                    .await
                    .map_err(anyhow::Error::from)
            },
            |count| outcomes::changed(&(*count > 0)),
            faults::provenance,
            |error| provenance_error(error).into(),
        )
        .await
        .map_err(provenance_error)
    }
}

fn queue_key(key: &StoredTaskQueueConfigKey) -> Vec<ResourceKey> {
    vec![
        ResourceKey::Namespace(key.namespace_id),
        named(
            "task-queue-config",
            format!("{}/{}/{:?}", key.namespace_id.0, key.task_queue.0, key.kind),
        ),
    ]
}
fn deployment_key(key: &DeploymentKey) -> Vec<ResourceKey> {
    vec![
        ResourceKey::Namespace(key.namespace_id),
        named(
            "worker-deployment",
            format!("{}/{}", key.namespace_id.0, key.deployment_name.0),
        ),
    ]
}
fn deployment_outcome(result: &DeploymentCasResult) -> super::super::StoreCompletion {
    outcomes::completion(match result {
        DeploymentCasResult::Applied { .. } => StoreOutcome::Applied,
        DeploymentCasResult::Conflict => StoreOutcome::Conflict,
        DeploymentCasResult::AlreadyExists => StoreOutcome::Duplicate,
        DeploymentCasResult::NotFound => StoreOutcome::Refused,
    })
}
fn provenance_error(error: anyhow::Error) -> WorkerTaskProvenanceError {
    // Normalize before notifying the hook too: the completion must contain the
    // error the typed caller receives, including fixture-fault refusals. Preserve
    // original typed errors instead of nesting their Unavailable envelopes.
    error
        .downcast::<WorkerTaskProvenanceError>()
        .unwrap_or_else(|error| WorkerTaskProvenanceError::Unavailable {
            message: error.to_string(),
        })
}
