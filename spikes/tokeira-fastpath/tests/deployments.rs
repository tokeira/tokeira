//! The Worker Deployment router: a versioned poll in a fast-path namespace is
//! refused before its version is registered; every other namespace's reaches
//! the existing registry.

use std::{
    sync::{Arc, Mutex},
    time::Duration,
};

use async_trait::async_trait;
use tokeira_edge::{
    EdgeError, EdgeResult, HistoryWaitRegistry,
    workflow_service::{DeploymentMutationOutcome, WorkerDeploymentRuntimeApi},
};
use tokeira_fastpath::{
    FaultPlan, MemoryLog,
    backend::{FastPath, FastPathConfig},
    route::RoutedWorkerDeployments,
};
use tokeira_runtime::{
    CreateDeployment, CreateVersion, DeleteDeployment, DeleteVersion, DeploymentPage,
    DeploymentView, DescribeVersion, ListDeployments, RegisterPolledDeployment, SetCurrent,
    SetCurrentOutcome, SetManager, SetManagerOutcome, SetRamping, SetRampingOutcome,
    TaskQueueVersioningView, UpdateComputeConfig, UpdateMetadata, ValidateComputeConfig,
    VersionMetadataView, VersionView,
};
use tokeira_storage::{
    BuildId, DeploymentKey, DeploymentName, DeploymentTaskQueueType, VersionDrainageStatus,
};
use tokeira_types::{NamespaceId, Uuid};

/// The existing registry, reduced to recording which namespaces registered a
/// polled version.
#[derive(Debug, Default)]
struct Registrations {
    namespaces: Mutex<Vec<NamespaceId>>,
}

fn unused() -> EdgeError {
    EdgeError::Unimplemented("not used by these tests".into())
}

#[async_trait]
impl WorkerDeploymentRuntimeApi for Registrations {
    async fn create_worker_deployment(
        &self,
        _req: CreateDeployment,
    ) -> EdgeResult<DeploymentMutationOutcome<DeploymentView>> {
        Err(unused())
    }

    async fn describe_worker_deployment(&self, _key: DeploymentKey) -> EdgeResult<DeploymentView> {
        Err(unused())
    }

    async fn delete_worker_deployment(&self, _req: DeleteDeployment) -> EdgeResult<()> {
        Err(unused())
    }

    async fn list_worker_deployments(&self, _req: ListDeployments) -> EdgeResult<DeploymentPage> {
        Err(unused())
    }

    async fn create_worker_deployment_version(&self, _req: CreateVersion) -> EdgeResult<()> {
        Err(unused())
    }

    async fn describe_worker_deployment_version(
        &self,
        _req: DescribeVersion,
    ) -> EdgeResult<VersionView> {
        Err(unused())
    }

    async fn delete_worker_deployment_version(&self, _req: DeleteVersion) -> EdgeResult<()> {
        Err(unused())
    }

    async fn set_worker_deployment_current_version(
        &self,
        _req: SetCurrent,
    ) -> EdgeResult<DeploymentMutationOutcome<SetCurrentOutcome>> {
        Err(unused())
    }

    async fn set_worker_deployment_ramping_version(
        &self,
        _req: SetRamping,
    ) -> EdgeResult<DeploymentMutationOutcome<SetRampingOutcome>> {
        Err(unused())
    }

    async fn update_worker_deployment_version_compute_config(
        &self,
        _req: UpdateComputeConfig,
    ) -> EdgeResult<()> {
        Err(unused())
    }

    async fn validate_worker_deployment_version_compute_config(
        &self,
        _req: ValidateComputeConfig,
    ) -> EdgeResult<()> {
        Err(unused())
    }

    async fn update_worker_deployment_version_metadata(
        &self,
        _req: UpdateMetadata,
    ) -> EdgeResult<VersionMetadataView> {
        Err(unused())
    }

    async fn set_worker_deployment_manager(
        &self,
        _req: SetManager,
    ) -> EdgeResult<DeploymentMutationOutcome<SetManagerOutcome>> {
        Err(unused())
    }

    async fn register_polled_deployment(&self, req: RegisterPolledDeployment) -> EdgeResult<()> {
        self.namespaces
            .lock()
            .expect("registrations lock poisoned")
            .push(req.namespace_id);
        Ok(())
    }

    async fn apply_version_drainage(
        &self,
        _namespace_id: NamespaceId,
        _deployment_name: DeploymentName,
        _build_id: BuildId,
        _status: VersionDrainageStatus,
    ) -> EdgeResult<()> {
        Err(unused())
    }

    async fn task_queue_versioning(
        &self,
        _namespace_id: NamespaceId,
        _task_queue: String,
    ) -> EdgeResult<Option<TaskQueueVersioningView>> {
        Err(unused())
    }
}

fn registration(namespace_id: NamespaceId) -> RegisterPolledDeployment {
    RegisterPolledDeployment {
        namespace_id,
        deployment_name: DeploymentName("deployment".into()),
        build_id: BuildId("v1".into()),
        task_queue: "fastpath-queue".into(),
        task_queue_type: DeploymentTaskQueueType::Workflow,
        identity: "worker".into(),
    }
}

#[tokio::test]
async fn a_versioned_poll_is_refused_before_its_version_registers() {
    let fast_namespace = NamespaceId(Uuid::from_u128(1));
    let other_namespace = NamespaceId(Uuid::from_u128(2));
    let (fast, _) = tokio::time::timeout(
        Duration::from_secs(5),
        FastPath::open(
            vec![Arc::new(MemoryLog::new())],
            Arc::new(FaultPlan::none()),
            FastPathConfig::new(vec![fast_namespace]),
            HistoryWaitRegistry::default(),
        ),
    )
    .await
    .expect("open timed out")
    .unwrap();
    let existing = Arc::new(Registrations::default());
    let deployments = RoutedWorkerDeployments::new(existing.clone(), fast);

    let error = deployments
        .register_polled_deployment(registration(fast_namespace))
        .await
        .unwrap_err();
    assert!(matches!(error, EdgeError::Unimplemented(_)), "{error:?}");
    assert!(existing.namespaces.lock().unwrap().is_empty());

    deployments
        .register_polled_deployment(registration(other_namespace))
        .await
        .unwrap();
    assert_eq!(*existing.namespaces.lock().unwrap(), vec![other_namespace]);
}
