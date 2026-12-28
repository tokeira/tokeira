//! The records that every node reads, from `api.rs`, `worker_compute.rs` and
//! `dsql/codec.rs` of `tokeira-storage` at the tag, and the memo of a
//! visibility row from `tokeira-projection/src/dsql_store.rs`.

use std::collections::{BTreeMap, BTreeSet};

use anyhow::{Result, ensure};
use serde::{Deserialize, Serialize};
use time::{Duration, OffsetDateTime};
use tokeira_types::{
    ArchetypeId, ConfigurationFingerprint, ControllerInstanceKey, IncarnationId, NamespaceId,
    RunId, ScalingGroupId, TaskQueueName, WorkflowId, WorkflowType,
};
use uuid::Uuid;

use super::{
    ExecutionStatus, Memo, Payload, SearchAttributes, VisibilityLifecycleState,
    WorkerComputeControllerLifecycle, WorkerComputeFailureCategory, WorkerComputeGroupEligibility,
    WorkerComputeHealth, WorkerComputeProviderActionStatus, WorkerComputeTaskType,
    codec::{decode, encode},
};
use crate::{BuildId, ConflictToken, DeploymentName};

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct WorkerDeploymentVersionKey {
    pub deployment_name: DeploymentName,
    pub build_id: BuildId,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub enum RoutingConfigUpdateState {
    #[default]
    Unspecified,
    InProgress,
    Completed,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub enum WorkerDeploymentVersionStatus {
    #[default]
    Unspecified,
    Inactive,
    Current,
    Ramping,
    Draining,
    Drained,
    Created,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub enum VersionDrainageStatus {
    #[default]
    Unspecified,
    Draining,
    Drained,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub enum DeploymentTaskQueueType {
    #[default]
    Unspecified,
    Workflow,
    Activity,
    Nexus,
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub struct VersionTaskQueue {
    pub name: String,
    pub task_queue_type: DeploymentTaskQueueType,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ComputeProvider {
    pub provider_type: String,
    pub details: Option<Payload>,
    pub nexus_endpoint: String,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ComputeScaler {
    pub scaler_type: String,
    pub details: Option<Payload>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ComputeConfigScalingGroup {
    pub task_queue_types: Vec<DeploymentTaskQueueType>,
    pub provider: Option<ComputeProvider>,
    pub scaler: Option<ComputeScaler>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ComputeConfig {
    pub scaling_groups: BTreeMap<String, ComputeConfigScalingGroup>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct VersionMetadata {
    pub entries: BTreeMap<String, Payload>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct StoredRoutingConfig {
    pub current_version: Option<WorkerDeploymentVersionKey>,
    pub ramping_version: Option<WorkerDeploymentVersionKey>,
    pub ramping_version_percentage: f32,
    #[serde(default)]
    pub ramping_to_unversioned: bool,
    pub current_version_changed_time: Option<OffsetDateTime>,
    pub ramping_version_changed_time: Option<OffsetDateTime>,
    pub ramping_version_percentage_changed_time: Option<OffsetDateTime>,
    pub revision_number: i64,
    #[serde(default)]
    pub current_version_revision_number: i64,
    #[serde(default)]
    pub ramping_version_revision_number: i64,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct DrainageInfo {
    pub status: VersionDrainageStatus,
    pub last_changed_time: OffsetDateTime,
    pub last_checked_time: OffsetDateTime,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct StoredVersion {
    pub build_id: BuildId,
    pub status: WorkerDeploymentVersionStatus,
    pub create_time: OffsetDateTime,
    pub routing_changed_time: Option<OffsetDateTime>,
    pub current_since_time: Option<OffsetDateTime>,
    pub ramping_since_time: Option<OffsetDateTime>,
    pub first_activation_time: Option<OffsetDateTime>,
    pub last_current_time: Option<OffsetDateTime>,
    pub last_deactivation_time: Option<OffsetDateTime>,
    pub ramp_percentage: f32,
    pub drainage_info: Option<DrainageInfo>,
    pub metadata: VersionMetadata,
    pub compute_config: ComputeConfig,
    pub last_modifier_identity: String,
    pub polled_task_queues: BTreeSet<VersionTaskQueue>,
    pub create_request_ids: BTreeSet<String>,
    #[serde(default)]
    pub compute_config_request_ids: BTreeSet<String>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct StoredWorkerDeployment {
    pub namespace_id: NamespaceId,
    pub name: DeploymentName,
    pub create_time: OffsetDateTime,
    pub routing_config: StoredRoutingConfig,
    pub last_modifier_identity: String,
    pub manager_identity: Option<String>,
    pub routing_config_update_state: RoutingConfigUpdateState,
    pub versions: BTreeMap<BuildId, StoredVersion>,
    pub conflict_token: ConflictToken,
    pub create_request_ids: BTreeSet<String>,
}

fn workflow_archetype_id() -> ArchetypeId {
    ArchetypeId::WORKFLOW
}

fn open_lifecycle_state() -> VisibilityLifecycleState {
    VisibilityLifecycleState::Open
}

fn unix_epoch() -> OffsetDateTime {
    OffsetDateTime::UNIX_EPOCH
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ProjectionContext {
    #[serde(default = "workflow_archetype_id")]
    pub archetype_id: ArchetypeId,
    pub namespace_id: NamespaceId,
    #[serde(default)]
    pub business_id: String,
    #[serde(default)]
    pub authority_epoch: i64,
    #[serde(default)]
    pub status_keyword: String,
    #[serde(default = "open_lifecycle_state")]
    pub lifecycle_state: VisibilityLifecycleState,
    pub workflow_id: WorkflowId,
    pub run_id: RunId,
    pub workflow_type: WorkflowType,
    pub task_queue: TaskQueueName,
    pub execution_status: ExecutionStatus,
    pub start_time: OffsetDateTime,
    #[serde(default = "unix_epoch")]
    pub update_time: OffsetDateTime,
    pub execution_time: Option<OffsetDateTime>,
    pub close_time: Option<OffsetDateTime>,
    pub history_length: i64,
    #[serde(default)]
    pub execution_duration: Option<i64>,
    pub state_transition_count: i64,
    #[serde(default)]
    pub transition_count: i64,
    #[serde(default)]
    pub history_size_bytes: i64,
    #[serde(default)]
    pub parent_workflow_id: Option<WorkflowId>,
    #[serde(default)]
    pub parent_run_id: Option<RunId>,
    #[serde(default)]
    pub root_workflow_id: Option<WorkflowId>,
    #[serde(default)]
    pub root_run_id: Option<RunId>,
    #[serde(default)]
    pub search_attr_generation: u64,
    #[serde(default)]
    pub memo: Memo,
    #[serde(default)]
    pub search_attributes: SearchAttributes,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct WorkerComputeScalingGroupState {
    pub fingerprint: ConfigurationFingerprint,
    pub effective_task_types: BTreeSet<WorkerComputeTaskType>,
    pub eligibility: WorkerComputeGroupEligibility,
    pub health: WorkerComputeHealth,
    pub activation_fingerprint: Option<ConfigurationFingerprint>,
    pub activation_status: Option<WorkerComputeProviderActionStatus>,
    pub last_scale_up_at: Option<OffsetDateTime>,
    pub prior_dispatch_rates: BTreeMap<WorkerComputeTaskType, f64>,
    pub last_action_id: Option<Uuid>,
    pub last_failure_category: Option<WorkerComputeFailureCategory>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct WorkerComputeControllerRecord {
    pub format_version: u16,
    pub key: ControllerInstanceKey,
    pub namespace_name: String,
    pub revision: u64,
    pub lifecycle: WorkerComputeControllerLifecycle,
    pub slot: Option<u8>,
    pub owner: Option<IncarnationId>,
    pub owner_epoch: u64,
    pub lease_until: Option<OffsetDateTime>,
    pub groups: BTreeMap<ScalingGroupId, WorkerComputeScalingGroupState>,
    pub next_metrics_poll_at: Option<OffsetDateTime>,
    pub reconciled_at: OffsetDateTime,
}

const NAMESPACE_DOCUMENT_VERSION: u32 = 1;

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct NamespaceDocument {
    pub version: u32,
    pub namespace_id: NamespaceId,
    pub name: String,
    pub description: String,
    pub owner_email: String,
    pub data: BTreeMap<String, String>,
    pub is_global: bool,
    pub visibility_enabled: bool,
    pub deleted: bool,
    pub delete_delay: Duration,
    pub remove_after: Option<OffsetDateTime>,
    pub retention: Duration,
    pub revision: u64,
}

pub fn encode_namespace(document: &NamespaceDocument) -> Result<Vec<u8>> {
    ensure!(
        document.revision > 0,
        "stored namespace revision must be positive"
    );
    encode(document)
}

pub fn decode_namespace(bytes: &[u8]) -> Result<NamespaceDocument> {
    let document: NamespaceDocument = decode(bytes)?;
    ensure!(
        document.version == NAMESPACE_DOCUMENT_VERSION,
        "unsupported namespace document version {}",
        document.version
    );
    ensure!(
        document.revision > 0,
        "stored namespace revision must be positive"
    );
    Ok(document)
}

pub fn encode_worker_deployment(record: &StoredWorkerDeployment) -> Result<Vec<u8>> {
    encode(record)
}

pub fn decode_worker_deployment(bytes: &[u8]) -> Result<StoredWorkerDeployment> {
    decode(bytes)
}

pub fn encode_worker_compute_controller(record: &WorkerComputeControllerRecord) -> Result<Vec<u8>> {
    encode(record)
}

pub fn decode_worker_compute_controller(bytes: &[u8]) -> Result<WorkerComputeControllerRecord> {
    decode(bytes)
}

pub fn decode_projection_context(bytes: &[u8]) -> Result<ProjectionContext> {
    decode(bytes)
}

pub fn decode_optional_memo(data: Option<Vec<u8>>) -> Result<Option<Memo>> {
    data.map(|bytes| decode::<Memo>(&bytes)).transpose()
}
