//! The single admission point for every public RPC.
//!
//! [`EdgeInterceptors::begin`] and its variants check the namespace name's byte
//! length, authenticate the caller, then authorize the requested [`Action`].
//! A named worker reply resolves that name before checking its token and
//! namespace state (common/rpc/interceptor/redirection.go:259-275 and
//! common/rpc/interceptor/namespace.go:44-50 @ v1.32.0).
//! A worker reply that omits the name needs its token first to
//! identify the authorization target. Last, admission checks the version of the
//! client and the server versions that it works with
//! (`common/rpc/interceptor/namespace_validator.go:111-155,202-217,233-257`,
//! `service/frontend/fx.go:285-314` and
//! `common/authorization/interceptor.go:135-184 @ v1.32.0`).
//!
//! The handler keeps the returned [`EdgeContext`] and its request ID throughout
//! the call. Reusing that context binds translation and dispatch to the same
//! caller and namespace.
//!
//! [`Action`] names the caller's intent at the API level (e.g. `StartWorkflowExecution`,
//! `AddSearchAttributes`), deliberately decoupled from internal implementation detail so
//! an authorizer reasons about what the caller is trying to do. The default
//! interceptor is permissive (a deployment supplies a real authorizer); the
//! load-bearing property is that the chain is *invoked*, so wiring a real policy
//! gates every routed RPC without touching handlers.

use std::{sync::Arc, time::Instant};

use async_trait::async_trait;
use http::HeaderMap;
use time::OffsetDateTime;
use tokeira_auth::{
    Access, AuthPrincipal, Authorizer, AuthzDecision, CallClassification, CallTarget, ClaimMapper,
    Claims, Scope, WorkerCallTarget, WorkerOperation, WorkerScopeDenyReason, WorkerTarget,
};
use tokeira_clock::{Clock, system_clock};
use tokeira_runtime::RuntimeShutdownHandle;
use tokeira_types::{EventPrincipal, NamespaceId, WorkerTaskClass};
use tokio_util::sync::CancellationToken;

use crate::{
    client_version,
    errors::{EdgeError, EdgeResult, NAMESPACE_STATES_DEFAULT, NAMESPACE_STATES_REGISTERED},
    metrics::{
        record_authorization_denied, record_authorization_duration, record_authorization_error,
        record_scoped_worker_authorization_denied,
    },
    namespace_cache::{NamespaceCache, NamespaceState, ResolvedNamespace},
    request_id::{RequestId, RequestIdGenerator, UuidRequestIdGenerator, extract_or_generate},
};

/// High-level action names used for authorization.
///
/// The edge should authorize the *kind* of user intent, not low-level internal
/// implementation details.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Action {
    GetWorkflowExecutionHistory,
    StartWorkflowExecution,
    /// Update-with-Start has its own write permission even though its first
    /// operation supplies the routing key (`common/api/metadata.go:126` and
    /// `common/rpc/interceptor/routing_key_extractor.go:122-149 @ v1.32.0`).
    ExecuteMultiOperation,
    SignalWorkflowExecution,
    PollWorkflowTaskQueue,
    RespondWorkflowTaskCompleted,
    RespondWorkflowTaskFailed,
    RespondQueryTaskCompleted,
    DescribeWorkflowExecution,
    ListWorkflowExecutions,
    CountWorkflowExecutions,
    ListActivityExecutions,
    CountActivityExecutions,
    PollActivityTaskQueue,
    RespondActivityTaskCompleted,
    RespondActivityTaskFailed,
    RespondActivityTaskCanceled,
    RespondActivityTaskCompletedById,
    RespondActivityTaskFailedById,
    RespondActivityTaskCanceledById,
    UpdateActivityOptions,
    /// Both targets require namespace write access (common/api/metadata.go:157-160 @ v1.32.0).
    UpdateActivityExecutionOptions,
    PauseActivity,
    /// Both targets require namespace write access (common/api/metadata.go:157-160 @ v1.32.0).
    PauseActivityExecution,
    UnpauseActivity,
    /// Both targets require namespace write access (common/api/metadata.go:157-160 @ v1.32.0).
    UnpauseActivityExecution,
    ResetActivity,
    /// Both targets require namespace write access (common/api/metadata.go:157-160 @ v1.32.0).
    ResetActivityExecution,
    /// The legacy open query keeps its own read permission.
    /// (common/api/metadata.go:116-120 @ v1.32.0).
    ListOpenWorkflowExecutions,
    /// The legacy closed query keeps its own read permission.
    /// (common/api/metadata.go:116-120 @ v1.32.0).
    ListClosedWorkflowExecutions,
    /// Archived reads are distinguishable from ordinary visibility reads.
    /// (common/api/metadata.go:116-120 @ v1.32.0).
    ListArchivedWorkflowExecutions,
    /// A scan authorizes its own method even when it shares the list query.
    /// (common/api/metadata.go:116-120 @ v1.32.0).
    ScanWorkflowExecutions,
    /// Reading a single rule requires namespace read access.
    /// (common/api/metadata.go:180-184 @ v1.32.0).
    DescribeWorkflowRule,
    /// Listing rules is a distinct read from describing one rule.
    /// (common/api/metadata.go:180-184 @ v1.32.0).
    ListWorkflowRules,
    /// Reading version sets requires namespace read access.
    /// (common/api/metadata.go:141-145 @ v1.32.0).
    GetWorkerBuildIdCompatibility,
    /// Reading versioning rules grants no Worker task access.
    /// (common/api/metadata.go:141-145 @ v1.32.0).
    GetWorkerVersioningRules,
    /// Reachability is a namespace read, independent of the versioning gate.
    /// (common/api/metadata.go:141-145 @ v1.32.0).
    GetWorkerTaskReachability,
    /// Describing a deprecated deployment is still a namespace read.
    /// (common/api/metadata.go:162-166 @ v1.32.0).
    DescribeDeployment,
    /// Listing deprecated deployments requires namespace read access.
    /// (common/api/metadata.go:162-166 @ v1.32.0).
    ListDeployments,
    /// Deployment reachability is distinct from Worker task reachability.
    /// (common/api/metadata.go:162-166 @ v1.32.0).
    GetDeploymentReachability,
    /// Reading the current deployment grants no permission to change it.
    /// (common/api/metadata.go:162-166 @ v1.32.0).
    GetCurrentDeployment,
    /// Creating a rule requires namespace write access.
    /// (common/api/metadata.go:180-184 @ v1.32.0).
    CreateWorkflowRule,
    /// Deleting a rule is authorized separately from creating one.
    /// (common/api/metadata.go:180-184 @ v1.32.0).
    DeleteWorkflowRule,
    /// A trigger requires write access even when the handler refuses it.
    /// (common/api/metadata.go:180-184 @ v1.32.0).
    TriggerWorkflowRule,
    /// Changing version sets requires namespace write access.
    /// (common/api/metadata.go:141-145 @ v1.32.0).
    UpdateWorkerBuildIdCompatibility,
    /// Changing versioning rules requires namespace write access.
    /// (common/api/metadata.go:141-145 @ v1.32.0).
    UpdateWorkerVersioningRules,
    /// Selecting the current deployment requires namespace write access.
    /// (common/api/metadata.go:162-166 @ v1.32.0).
    SetCurrentDeployment,
    RecordWorkerHeartbeat,
    ShutdownWorker,
    DescribeWorker,
    ListWorkers,
    /// Count live workers with the same namespace read access as listing
    /// (common/api/metadata.go:186-187 @ v1.32.0).
    CountWorkers,
    /// Fetch requires namespace read access even with worker commands disabled
    /// (common/api/metadata.go:190 @ v1.32.0).
    FetchWorkerConfig,
    /// Update requires namespace write access even with worker commands disabled
    /// (common/api/metadata.go:191 @ v1.32.0).
    UpdateWorkerConfig,
    /// Starting an operation requires namespace write access
    /// (common/api/metadata.go:104 @ v1.32.0).
    StartNexusOperationExecution,
    /// Describing an operation requires namespace read access
    /// (common/api/metadata.go:96 @ v1.32.0).
    DescribeNexusOperationExecution,
    /// Polling for a result requires namespace read access, unlike polling a task queue
    /// (common/api/metadata.go:98 @ v1.32.0).
    PollNexusOperationExecution,
    /// Listing operations requires namespace read access
    /// (common/api/metadata.go:100 @ v1.32.0).
    ListNexusOperationExecutions,
    /// Counting operations requires namespace read access
    /// (common/api/metadata.go:92 @ v1.32.0).
    CountNexusOperationExecutions,
    /// Requesting cancellation requires namespace write access
    /// (common/api/metadata.go:102 @ v1.32.0).
    RequestCancelNexusOperationExecution,
    /// Terminating an operation requires namespace write access
    /// (common/api/metadata.go:106 @ v1.32.0).
    TerminateNexusOperationExecution,
    /// Deleting an operation requires namespace write access
    /// (common/api/metadata.go:94 @ v1.32.0).
    DeleteNexusOperationExecution,
    PollNexusTaskQueue,
    RespondNexusTaskCompleted,
    RespondNexusTaskFailed,
    RecordActivityTaskHeartbeat,
    RecordActivityTaskHeartbeatById,
    TerminateWorkflowExecution,
    RequestCancelWorkflowExecution,
    PauseWorkflowExecution,
    UnpauseWorkflowExecution,
    QueryWorkflow,
    UpdateWorkflowExecution,
    PollWorkflowExecutionUpdate,
    /// A client read, including when time skipping is disabled
    /// (common/api/metadata.go:148 @ v1.32.0).
    PollWorkflowExecutionTimeSkipping,
    UpdateWorkflowExecutionOptions,
    DescribeNamespace,
    ListNamespaces,
    RegisterNamespace,
    UpdateNamespace,
    DeprecateNamespace,
    GetWorkflowExecutionHistoryReverse,
    DescribeTaskQueue,
    ListTaskQueuePartitions,
    DeleteWorkflowExecution,
    ResetWorkflowExecution,
    ResetStickyTaskQueue,
    StartBatchOperation,
    StopBatchOperation,
    DescribeBatchOperation,
    ListBatchOperations,
    SignalWithStartWorkflowExecution,
    GetClusterInfo,
    GetSystemInfo,
    GetSearchAttributes,
    AddSearchAttributes,
    RemoveSearchAttributes,
    ListSearchAttributes,
    DeleteNamespace,
    AddOrUpdateRemoteCluster,
    RemoveRemoteCluster,
    ListClusters,
    CreateNexusEndpoint,
    UpdateNexusEndpoint,
    DeleteNexusEndpoint,
    GetNexusEndpoint,
    ListNexusEndpoints,
    StartActivityExecution,
    DescribeActivityExecution,
    PollActivityExecution,
    RequestCancelActivityExecution,
    TerminateActivityExecution,
    DeleteActivityExecution,
    // Schedules, Worker Deployments and task-queue configuration act on the
    // namespace store directly from the gRPC adapter. Custom authorizers and
    // metrics need the original method even when handlers share a store
    // (`common/authorization/interceptor.go:160-171 @ v1.32.0`).
    CreateSchedule,
    DescribeSchedule,
    UpdateSchedule,
    PatchSchedule,
    ListScheduleMatchingTimes,
    DeleteSchedule,
    ListSchedules,
    CountSchedules,
    DescribeWorkerDeploymentVersion,
    SetWorkerDeploymentCurrentVersion,
    DescribeWorkerDeployment,
    DeleteWorkerDeployment,
    DeleteWorkerDeploymentVersion,
    SetWorkerDeploymentRampingVersion,
    ListWorkerDeployments,
    CreateWorkerDeployment,
    CreateWorkerDeploymentVersion,
    UpdateWorkerDeploymentVersionComputeConfig,
    ValidateWorkerDeploymentVersionComputeConfig,
    UpdateWorkerDeploymentVersionMetadata,
    SetWorkerDeploymentManager,
    UpdateTaskQueueConfig,
    DescribeMutableState,
    HealthRead,
}

impl Action {
    /// Complete authorization-action catalog used by fixed-surface audits.
    pub const ALL: &'static [Self] = &[
        Self::GetWorkflowExecutionHistory,
        Self::StartWorkflowExecution,
        Self::ExecuteMultiOperation,
        Self::SignalWorkflowExecution,
        Self::PollWorkflowTaskQueue,
        Self::RespondWorkflowTaskCompleted,
        Self::RespondWorkflowTaskFailed,
        Self::RespondQueryTaskCompleted,
        Self::DescribeWorkflowExecution,
        Self::ListWorkflowExecutions,
        Self::CountWorkflowExecutions,
        Self::ListActivityExecutions,
        Self::CountActivityExecutions,
        Self::PollActivityTaskQueue,
        Self::RespondActivityTaskCompleted,
        Self::RespondActivityTaskFailed,
        Self::RespondActivityTaskCanceled,
        Self::RespondActivityTaskCompletedById,
        Self::RespondActivityTaskFailedById,
        Self::RespondActivityTaskCanceledById,
        Self::UpdateActivityOptions,
        Self::PauseActivity,
        Self::UnpauseActivity,
        Self::ResetActivity,
        Self::UpdateActivityExecutionOptions,
        Self::ResetActivityExecution,
        Self::UnpauseActivityExecution,
        Self::PauseActivityExecution,
        Self::ListOpenWorkflowExecutions,
        Self::ListClosedWorkflowExecutions,
        Self::ListArchivedWorkflowExecutions,
        Self::ScanWorkflowExecutions,
        Self::DescribeWorkflowRule,
        Self::ListWorkflowRules,
        Self::GetWorkerBuildIdCompatibility,
        Self::GetWorkerVersioningRules,
        Self::GetWorkerTaskReachability,
        Self::DescribeDeployment,
        Self::ListDeployments,
        Self::GetDeploymentReachability,
        Self::GetCurrentDeployment,
        Self::CreateWorkflowRule,
        Self::DeleteWorkflowRule,
        Self::TriggerWorkflowRule,
        Self::UpdateWorkerBuildIdCompatibility,
        Self::UpdateWorkerVersioningRules,
        Self::SetCurrentDeployment,
        Self::RecordWorkerHeartbeat,
        Self::ShutdownWorker,
        Self::DescribeWorker,
        Self::ListWorkers,
        Self::CountWorkers,
        Self::FetchWorkerConfig,
        Self::UpdateWorkerConfig,
        Self::StartNexusOperationExecution,
        Self::DescribeNexusOperationExecution,
        Self::PollNexusOperationExecution,
        Self::ListNexusOperationExecutions,
        Self::CountNexusOperationExecutions,
        Self::RequestCancelNexusOperationExecution,
        Self::TerminateNexusOperationExecution,
        Self::DeleteNexusOperationExecution,
        Self::PollNexusTaskQueue,
        Self::RespondNexusTaskCompleted,
        Self::RespondNexusTaskFailed,
        Self::RecordActivityTaskHeartbeat,
        Self::RecordActivityTaskHeartbeatById,
        Self::TerminateWorkflowExecution,
        Self::RequestCancelWorkflowExecution,
        Self::PauseWorkflowExecution,
        Self::UnpauseWorkflowExecution,
        Self::QueryWorkflow,
        Self::UpdateWorkflowExecution,
        Self::PollWorkflowExecutionUpdate,
        Self::PollWorkflowExecutionTimeSkipping,
        Self::UpdateWorkflowExecutionOptions,
        Self::DescribeNamespace,
        Self::ListNamespaces,
        Self::RegisterNamespace,
        Self::UpdateNamespace,
        Self::DeprecateNamespace,
        Self::GetWorkflowExecutionHistoryReverse,
        Self::DescribeTaskQueue,
        Self::ListTaskQueuePartitions,
        Self::DeleteWorkflowExecution,
        Self::ResetWorkflowExecution,
        Self::ResetStickyTaskQueue,
        Self::StartBatchOperation,
        Self::StopBatchOperation,
        Self::DescribeBatchOperation,
        Self::ListBatchOperations,
        Self::SignalWithStartWorkflowExecution,
        Self::GetClusterInfo,
        Self::GetSystemInfo,
        Self::GetSearchAttributes,
        Self::AddSearchAttributes,
        Self::RemoveSearchAttributes,
        Self::ListSearchAttributes,
        Self::DeleteNamespace,
        Self::AddOrUpdateRemoteCluster,
        Self::RemoveRemoteCluster,
        Self::ListClusters,
        Self::CreateNexusEndpoint,
        Self::UpdateNexusEndpoint,
        Self::DeleteNexusEndpoint,
        Self::GetNexusEndpoint,
        Self::ListNexusEndpoints,
        Self::StartActivityExecution,
        Self::DescribeActivityExecution,
        Self::PollActivityExecution,
        Self::RequestCancelActivityExecution,
        Self::TerminateActivityExecution,
        Self::DeleteActivityExecution,
        Self::CreateSchedule,
        Self::DescribeSchedule,
        Self::UpdateSchedule,
        Self::PatchSchedule,
        Self::ListScheduleMatchingTimes,
        Self::DeleteSchedule,
        Self::ListSchedules,
        Self::CountSchedules,
        Self::DescribeWorkerDeploymentVersion,
        Self::SetWorkerDeploymentCurrentVersion,
        Self::DescribeWorkerDeployment,
        Self::DeleteWorkerDeployment,
        Self::DeleteWorkerDeploymentVersion,
        Self::SetWorkerDeploymentRampingVersion,
        Self::ListWorkerDeployments,
        Self::CreateWorkerDeployment,
        Self::CreateWorkerDeploymentVersion,
        Self::UpdateWorkerDeploymentVersionComputeConfig,
        Self::ValidateWorkerDeploymentVersionComputeConfig,
        Self::UpdateWorkerDeploymentVersionMetadata,
        Self::SetWorkerDeploymentManager,
        Self::UpdateTaskQueueConfig,
        Self::DescribeMutableState,
        Self::HealthRead,
    ];

    /// Stable metric label for the public API intent.
    pub fn as_str(&self) -> &'static str {
        match self {
            Action::GetWorkflowExecutionHistory => "get_workflow_execution_history",
            Action::StartWorkflowExecution => "start_workflow_execution",
            Action::ExecuteMultiOperation => "execute_multi_operation",
            Action::SignalWorkflowExecution => "signal_workflow_execution",
            Action::PollWorkflowTaskQueue => "poll_workflow_task_queue",
            Action::RespondWorkflowTaskCompleted => "respond_workflow_task_completed",
            Action::RespondWorkflowTaskFailed => "respond_workflow_task_failed",
            Action::RespondQueryTaskCompleted => "respond_query_task_completed",
            Action::DescribeWorkflowExecution => "describe_workflow_execution",
            Action::ListWorkflowExecutions => "list_workflow_executions",
            Action::CountWorkflowExecutions => "count_workflow_executions",
            Action::ListActivityExecutions => "list_activity_executions",
            Action::CountActivityExecutions => "count_activity_executions",
            Action::PollActivityTaskQueue => "poll_activity_task_queue",
            Action::RespondActivityTaskCompleted => "respond_activity_task_completed",
            Action::RespondActivityTaskFailed => "respond_activity_task_failed",
            Action::RespondActivityTaskCanceled => "respond_activity_task_canceled",
            Action::RespondActivityTaskCompletedById => "respond_activity_task_completed_by_id",
            Action::RespondActivityTaskFailedById => "respond_activity_task_failed_by_id",
            Action::RespondActivityTaskCanceledById => "respond_activity_task_canceled_by_id",
            Action::UpdateActivityOptions => "update_activity_options",
            Action::UpdateActivityExecutionOptions => "update_activity_execution_options",
            Action::PauseActivity => "pause_activity",
            Action::PauseActivityExecution => "pause_activity_execution",
            Action::UnpauseActivity => "unpause_activity",
            Action::UnpauseActivityExecution => "unpause_activity_execution",
            Action::ResetActivity => "reset_activity",
            Action::ResetActivityExecution => "reset_activity_execution",
            Action::ListOpenWorkflowExecutions => "list_open_workflow_executions",
            Action::ListClosedWorkflowExecutions => "list_closed_workflow_executions",
            Action::ListArchivedWorkflowExecutions => "list_archived_workflow_executions",
            Action::ScanWorkflowExecutions => "scan_workflow_executions",
            Action::DescribeWorkflowRule => "describe_workflow_rule",
            Action::ListWorkflowRules => "list_workflow_rules",
            Action::GetWorkerBuildIdCompatibility => "get_worker_build_id_compatibility",
            Action::GetWorkerVersioningRules => "get_worker_versioning_rules",
            Action::GetWorkerTaskReachability => "get_worker_task_reachability",
            Action::DescribeDeployment => "describe_deployment",
            Action::ListDeployments => "list_deployments",
            Action::GetDeploymentReachability => "get_deployment_reachability",
            Action::GetCurrentDeployment => "get_current_deployment",
            Action::CreateWorkflowRule => "create_workflow_rule",
            Action::DeleteWorkflowRule => "delete_workflow_rule",
            Action::TriggerWorkflowRule => "trigger_workflow_rule",
            Action::UpdateWorkerBuildIdCompatibility => "update_worker_build_id_compatibility",
            Action::UpdateWorkerVersioningRules => "update_worker_versioning_rules",
            Action::SetCurrentDeployment => "set_current_deployment",
            Action::RecordWorkerHeartbeat => "record_worker_heartbeat",
            Action::ShutdownWorker => "shutdown_worker",
            Action::DescribeWorker => "describe_worker",
            Action::ListWorkers => "list_workers",
            Action::CountWorkers => "count_workers",
            Action::FetchWorkerConfig => "fetch_worker_config",
            Action::UpdateWorkerConfig => "update_worker_config",
            Action::StartNexusOperationExecution => "start_nexus_operation_execution",
            Action::DescribeNexusOperationExecution => "describe_nexus_operation_execution",
            Action::PollNexusOperationExecution => "poll_nexus_operation_execution",
            Action::ListNexusOperationExecutions => "list_nexus_operation_executions",
            Action::CountNexusOperationExecutions => "count_nexus_operation_executions",
            Action::RequestCancelNexusOperationExecution => {
                "request_cancel_nexus_operation_execution"
            }
            Action::TerminateNexusOperationExecution => "terminate_nexus_operation_execution",
            Action::DeleteNexusOperationExecution => "delete_nexus_operation_execution",
            Action::PollNexusTaskQueue => "poll_nexus_task_queue",
            Action::RespondNexusTaskCompleted => "respond_nexus_task_completed",
            Action::RespondNexusTaskFailed => "respond_nexus_task_failed",
            Action::RecordActivityTaskHeartbeat => "record_activity_task_heartbeat",
            Action::RecordActivityTaskHeartbeatById => "record_activity_task_heartbeat_by_id",
            Action::TerminateWorkflowExecution => "terminate_workflow_execution",
            Action::RequestCancelWorkflowExecution => "request_cancel_workflow_execution",
            Action::PauseWorkflowExecution => "pause_workflow_execution",
            Action::UnpauseWorkflowExecution => "unpause_workflow_execution",
            Action::QueryWorkflow => "query_workflow",
            Action::UpdateWorkflowExecution => "update_workflow_execution",
            Action::PollWorkflowExecutionUpdate => "poll_workflow_execution_update",
            Action::PollWorkflowExecutionTimeSkipping => "poll_workflow_execution_time_skipping",
            Action::UpdateWorkflowExecutionOptions => "update_workflow_execution_options",
            Action::DescribeNamespace => "describe_namespace",
            Action::ListNamespaces => "list_namespaces",
            Action::RegisterNamespace => "register_namespace",
            Action::UpdateNamespace => "update_namespace",
            Action::DeprecateNamespace => "deprecate_namespace",
            Action::GetWorkflowExecutionHistoryReverse => "get_workflow_execution_history_reverse",
            Action::DescribeTaskQueue => "describe_task_queue",
            Action::ListTaskQueuePartitions => "list_task_queue_partitions",
            Action::DeleteWorkflowExecution => "delete_workflow_execution",
            Action::ResetWorkflowExecution => "reset_workflow_execution",
            Action::ResetStickyTaskQueue => "reset_sticky_task_queue",
            Action::StartBatchOperation => "start_batch_operation",
            Action::StopBatchOperation => "stop_batch_operation",
            Action::DescribeBatchOperation => "describe_batch_operation",
            Action::ListBatchOperations => "list_batch_operations",
            Action::SignalWithStartWorkflowExecution => "signal_with_start_workflow_execution",
            Action::GetClusterInfo => "get_cluster_info",
            Action::GetSystemInfo => "get_system_info",
            Action::GetSearchAttributes => "get_search_attributes",
            Action::AddSearchAttributes => "add_search_attributes",
            Action::RemoveSearchAttributes => "remove_search_attributes",
            Action::ListSearchAttributes => "list_search_attributes",
            Action::DeleteNamespace => "delete_namespace",
            Action::AddOrUpdateRemoteCluster => "add_or_update_remote_cluster",
            Action::RemoveRemoteCluster => "remove_remote_cluster",
            Action::ListClusters => "list_clusters",
            Action::CreateNexusEndpoint => "create_nexus_endpoint",
            Action::UpdateNexusEndpoint => "update_nexus_endpoint",
            Action::DeleteNexusEndpoint => "delete_nexus_endpoint",
            Action::GetNexusEndpoint => "get_nexus_endpoint",
            Action::ListNexusEndpoints => "list_nexus_endpoints",
            Action::StartActivityExecution => "start_activity_execution",
            Action::DescribeActivityExecution => "describe_activity_execution",
            Action::PollActivityExecution => "poll_activity_execution",
            Action::RequestCancelActivityExecution => "request_cancel_activity_execution",
            Action::TerminateActivityExecution => "terminate_activity_execution",
            Action::DeleteActivityExecution => "delete_activity_execution",
            Action::CreateSchedule => "create_schedule",
            Action::DescribeSchedule => "describe_schedule",
            Action::UpdateSchedule => "update_schedule",
            Action::PatchSchedule => "patch_schedule",
            Action::ListScheduleMatchingTimes => "list_schedule_matching_times",
            Action::DeleteSchedule => "delete_schedule",
            Action::ListSchedules => "list_schedules",
            Action::CountSchedules => "count_schedules",
            Action::DescribeWorkerDeploymentVersion => "describe_worker_deployment_version",
            Action::SetWorkerDeploymentCurrentVersion => "set_worker_deployment_current_version",
            Action::DescribeWorkerDeployment => "describe_worker_deployment",
            Action::DeleteWorkerDeployment => "delete_worker_deployment",
            Action::DeleteWorkerDeploymentVersion => "delete_worker_deployment_version",
            Action::SetWorkerDeploymentRampingVersion => "set_worker_deployment_ramping_version",
            Action::ListWorkerDeployments => "list_worker_deployments",
            Action::CreateWorkerDeployment => "create_worker_deployment",
            Action::CreateWorkerDeploymentVersion => "create_worker_deployment_version",
            Action::UpdateWorkerDeploymentVersionComputeConfig => {
                "update_worker_deployment_version_compute_config"
            }
            Action::ValidateWorkerDeploymentVersionComputeConfig => {
                "validate_worker_deployment_version_compute_config"
            }
            Action::UpdateWorkerDeploymentVersionMetadata => {
                "update_worker_deployment_version_metadata"
            }
            Action::SetWorkerDeploymentManager => "set_worker_deployment_manager",
            Action::UpdateTaskQueueConfig => "update_task_queue_config",
            Action::DescribeMutableState => "describe_mutable_state",
            Action::HealthRead => "health_read",
        }
    }

    /// Exact public method name used by Temporal's authorization contract.
    pub fn api_name(self) -> &'static str {
        let method = match self {
            Action::HealthRead => return "/grpc.health.v1.Health/Check",
            Action::AddSearchAttributes => "AddSearchAttributes",
            Action::RemoveSearchAttributes => "RemoveSearchAttributes",
            Action::ListSearchAttributes => "ListSearchAttributes",
            Action::DeleteNamespace => "DeleteNamespace",
            Action::AddOrUpdateRemoteCluster => "AddOrUpdateRemoteCluster",
            Action::RemoveRemoteCluster => "RemoveRemoteCluster",
            Action::ListClusters => "ListClusters",
            Action::CreateNexusEndpoint => "CreateNexusEndpoint",
            Action::UpdateNexusEndpoint => "UpdateNexusEndpoint",
            Action::DeleteNexusEndpoint => "DeleteNexusEndpoint",
            Action::GetNexusEndpoint => "GetNexusEndpoint",
            Action::ListNexusEndpoints => "ListNexusEndpoints",
            Action::DescribeMutableState => {
                return "/temporal.server.api.adminservice.v1.AdminService/DescribeMutableState";
            }
            Action::GetWorkflowExecutionHistory => "GetWorkflowExecutionHistory",
            Action::StartWorkflowExecution => "StartWorkflowExecution",
            Action::ExecuteMultiOperation => "ExecuteMultiOperation",
            Action::SignalWorkflowExecution => "SignalWorkflowExecution",
            Action::PollWorkflowTaskQueue => "PollWorkflowTaskQueue",
            Action::RespondWorkflowTaskCompleted => "RespondWorkflowTaskCompleted",
            Action::RespondWorkflowTaskFailed => "RespondWorkflowTaskFailed",
            Action::RespondQueryTaskCompleted => "RespondQueryTaskCompleted",
            Action::DescribeWorkflowExecution => "DescribeWorkflowExecution",
            Action::ListWorkflowExecutions => "ListWorkflowExecutions",
            Action::CountWorkflowExecutions => "CountWorkflowExecutions",
            Action::ListActivityExecutions => "ListActivityExecutions",
            Action::CountActivityExecutions => "CountActivityExecutions",
            Action::PollActivityTaskQueue => "PollActivityTaskQueue",
            Action::RespondActivityTaskCompleted => "RespondActivityTaskCompleted",
            Action::RespondActivityTaskFailed => "RespondActivityTaskFailed",
            Action::RespondActivityTaskCanceled => "RespondActivityTaskCanceled",
            Action::RespondActivityTaskCompletedById => "RespondActivityTaskCompletedById",
            Action::RespondActivityTaskFailedById => "RespondActivityTaskFailedById",
            Action::RespondActivityTaskCanceledById => "RespondActivityTaskCanceledById",
            Action::UpdateActivityOptions => "UpdateActivityOptions",
            Action::UpdateActivityExecutionOptions => "UpdateActivityExecutionOptions",
            Action::PauseActivity => "PauseActivity",
            Action::PauseActivityExecution => "PauseActivityExecution",
            Action::UnpauseActivity => "UnpauseActivity",
            Action::UnpauseActivityExecution => "UnpauseActivityExecution",
            Action::ResetActivity => "ResetActivity",
            Action::ResetActivityExecution => "ResetActivityExecution",
            Action::ListOpenWorkflowExecutions => "ListOpenWorkflowExecutions",
            Action::ListClosedWorkflowExecutions => "ListClosedWorkflowExecutions",
            Action::ListArchivedWorkflowExecutions => "ListArchivedWorkflowExecutions",
            Action::ScanWorkflowExecutions => "ScanWorkflowExecutions",
            Action::DescribeWorkflowRule => "DescribeWorkflowRule",
            Action::ListWorkflowRules => "ListWorkflowRules",
            Action::GetWorkerBuildIdCompatibility => "GetWorkerBuildIdCompatibility",
            Action::GetWorkerVersioningRules => "GetWorkerVersioningRules",
            Action::GetWorkerTaskReachability => "GetWorkerTaskReachability",
            Action::DescribeDeployment => "DescribeDeployment",
            Action::ListDeployments => "ListDeployments",
            Action::GetDeploymentReachability => "GetDeploymentReachability",
            Action::GetCurrentDeployment => "GetCurrentDeployment",
            Action::CreateWorkflowRule => "CreateWorkflowRule",
            Action::DeleteWorkflowRule => "DeleteWorkflowRule",
            Action::TriggerWorkflowRule => "TriggerWorkflowRule",
            Action::UpdateWorkerBuildIdCompatibility => "UpdateWorkerBuildIdCompatibility",
            Action::UpdateWorkerVersioningRules => "UpdateWorkerVersioningRules",
            Action::SetCurrentDeployment => "SetCurrentDeployment",
            Action::RecordWorkerHeartbeat => "RecordWorkerHeartbeat",
            Action::ShutdownWorker => "ShutdownWorker",
            Action::DescribeWorker => "DescribeWorker",
            Action::ListWorkers => "ListWorkers",
            Action::CountWorkers => "CountWorkers",
            Action::FetchWorkerConfig => "FetchWorkerConfig",
            Action::UpdateWorkerConfig => "UpdateWorkerConfig",
            Action::StartNexusOperationExecution => "StartNexusOperationExecution",
            Action::DescribeNexusOperationExecution => "DescribeNexusOperationExecution",
            Action::PollNexusOperationExecution => "PollNexusOperationExecution",
            Action::ListNexusOperationExecutions => "ListNexusOperationExecutions",
            Action::CountNexusOperationExecutions => "CountNexusOperationExecutions",
            Action::RequestCancelNexusOperationExecution => "RequestCancelNexusOperationExecution",
            Action::TerminateNexusOperationExecution => "TerminateNexusOperationExecution",
            Action::DeleteNexusOperationExecution => "DeleteNexusOperationExecution",
            Action::PollNexusTaskQueue => "PollNexusTaskQueue",
            Action::RespondNexusTaskCompleted => "RespondNexusTaskCompleted",
            Action::RespondNexusTaskFailed => "RespondNexusTaskFailed",
            Action::RecordActivityTaskHeartbeat => "RecordActivityTaskHeartbeat",
            Action::RecordActivityTaskHeartbeatById => "RecordActivityTaskHeartbeatById",
            Action::TerminateWorkflowExecution => "TerminateWorkflowExecution",
            Action::RequestCancelWorkflowExecution => "RequestCancelWorkflowExecution",
            Action::PauseWorkflowExecution => "PauseWorkflowExecution",
            Action::UnpauseWorkflowExecution => "UnpauseWorkflowExecution",
            Action::QueryWorkflow => "QueryWorkflow",
            Action::UpdateWorkflowExecution => "UpdateWorkflowExecution",
            Action::PollWorkflowExecutionUpdate => "PollWorkflowExecutionUpdate",
            Action::PollWorkflowExecutionTimeSkipping => "PollWorkflowExecutionTimeSkipping",
            Action::UpdateWorkflowExecutionOptions => "UpdateWorkflowExecutionOptions",
            Action::DescribeNamespace => "DescribeNamespace",
            Action::ListNamespaces => "ListNamespaces",
            Action::RegisterNamespace => "RegisterNamespace",
            Action::UpdateNamespace => "UpdateNamespace",
            Action::DeprecateNamespace => "DeprecateNamespace",
            Action::GetWorkflowExecutionHistoryReverse => "GetWorkflowExecutionHistoryReverse",
            Action::DescribeTaskQueue => "DescribeTaskQueue",
            Action::ListTaskQueuePartitions => "ListTaskQueuePartitions",
            Action::DeleteWorkflowExecution => "DeleteWorkflowExecution",
            Action::ResetWorkflowExecution => "ResetWorkflowExecution",
            Action::ResetStickyTaskQueue => "ResetStickyTaskQueue",
            Action::StartBatchOperation => "StartBatchOperation",
            Action::StopBatchOperation => "StopBatchOperation",
            Action::DescribeBatchOperation => "DescribeBatchOperation",
            Action::ListBatchOperations => "ListBatchOperations",
            Action::SignalWithStartWorkflowExecution => "SignalWithStartWorkflowExecution",
            Action::GetClusterInfo => "GetClusterInfo",
            Action::GetSystemInfo => "GetSystemInfo",
            Action::GetSearchAttributes => "GetSearchAttributes",
            Action::StartActivityExecution => "StartActivityExecution",
            Action::DescribeActivityExecution => "DescribeActivityExecution",
            Action::PollActivityExecution => "PollActivityExecution",
            Action::RequestCancelActivityExecution => "RequestCancelActivityExecution",
            Action::TerminateActivityExecution => "TerminateActivityExecution",
            Action::DeleteActivityExecution => "DeleteActivityExecution",
            Action::CreateSchedule => "CreateSchedule",
            Action::DescribeSchedule => "DescribeSchedule",
            Action::UpdateSchedule => "UpdateSchedule",
            Action::PatchSchedule => "PatchSchedule",
            Action::ListScheduleMatchingTimes => "ListScheduleMatchingTimes",
            Action::DeleteSchedule => "DeleteSchedule",
            Action::ListSchedules => "ListSchedules",
            Action::CountSchedules => "CountSchedules",
            Action::DescribeWorkerDeploymentVersion => "DescribeWorkerDeploymentVersion",
            Action::SetWorkerDeploymentCurrentVersion => "SetWorkerDeploymentCurrentVersion",
            Action::DescribeWorkerDeployment => "DescribeWorkerDeployment",
            Action::DeleteWorkerDeployment => "DeleteWorkerDeployment",
            Action::DeleteWorkerDeploymentVersion => "DeleteWorkerDeploymentVersion",
            Action::SetWorkerDeploymentRampingVersion => "SetWorkerDeploymentRampingVersion",
            Action::ListWorkerDeployments => "ListWorkerDeployments",
            Action::CreateWorkerDeployment => "CreateWorkerDeployment",
            Action::CreateWorkerDeploymentVersion => "CreateWorkerDeploymentVersion",
            Action::UpdateWorkerDeploymentVersionComputeConfig => {
                "UpdateWorkerDeploymentVersionComputeConfig"
            }
            Action::ValidateWorkerDeploymentVersionComputeConfig => {
                "ValidateWorkerDeploymentVersionComputeConfig"
            }
            Action::UpdateWorkerDeploymentVersionMetadata => {
                "UpdateWorkerDeploymentVersionMetadata"
            }
            Action::SetWorkerDeploymentManager => "SetWorkerDeploymentManager",
            Action::UpdateTaskQueueConfig => "UpdateTaskQueueConfig",
        };
        let service = if matches!(
            self,
            Action::AddSearchAttributes
                | Action::RemoveSearchAttributes
                | Action::ListSearchAttributes
                | Action::DeleteNamespace
                | Action::AddOrUpdateRemoteCluster
                | Action::RemoveRemoteCluster
                | Action::ListClusters
                | Action::CreateNexusEndpoint
                | Action::UpdateNexusEndpoint
                | Action::DeleteNexusEndpoint
                | Action::GetNexusEndpoint
                | Action::ListNexusEndpoints
        ) {
            "operatorservice"
        } else {
            "workflowservice"
        };
        match service {
            "operatorservice" => match method {
                "AddSearchAttributes" => {
                    "/temporal.api.operatorservice.v1.OperatorService/AddSearchAttributes"
                }
                "RemoveSearchAttributes" => {
                    "/temporal.api.operatorservice.v1.OperatorService/RemoveSearchAttributes"
                }
                "ListSearchAttributes" => {
                    "/temporal.api.operatorservice.v1.OperatorService/ListSearchAttributes"
                }
                "DeleteNamespace" => {
                    "/temporal.api.operatorservice.v1.OperatorService/DeleteNamespace"
                }
                "AddOrUpdateRemoteCluster" => {
                    "/temporal.api.operatorservice.v1.OperatorService/AddOrUpdateRemoteCluster"
                }
                "RemoveRemoteCluster" => {
                    "/temporal.api.operatorservice.v1.OperatorService/RemoveRemoteCluster"
                }
                "ListClusters" => "/temporal.api.operatorservice.v1.OperatorService/ListClusters",
                "CreateNexusEndpoint" => {
                    "/temporal.api.operatorservice.v1.OperatorService/CreateNexusEndpoint"
                }
                "UpdateNexusEndpoint" => {
                    "/temporal.api.operatorservice.v1.OperatorService/UpdateNexusEndpoint"
                }
                "DeleteNexusEndpoint" => {
                    "/temporal.api.operatorservice.v1.OperatorService/DeleteNexusEndpoint"
                }
                "GetNexusEndpoint" => {
                    "/temporal.api.operatorservice.v1.OperatorService/GetNexusEndpoint"
                }
                "ListNexusEndpoints" => {
                    "/temporal.api.operatorservice.v1.OperatorService/ListNexusEndpoints"
                }
                _ => unreachable!("operator action must have an operator method"),
            },
            _ => match method {
                "GetWorkflowExecutionHistory" => {
                    "/temporal.api.workflowservice.v1.WorkflowService/GetWorkflowExecutionHistory"
                }
                "StartWorkflowExecution" => {
                    "/temporal.api.workflowservice.v1.WorkflowService/StartWorkflowExecution"
                }
                "ExecuteMultiOperation" => {
                    "/temporal.api.workflowservice.v1.WorkflowService/ExecuteMultiOperation"
                }
                "SignalWorkflowExecution" => {
                    "/temporal.api.workflowservice.v1.WorkflowService/SignalWorkflowExecution"
                }
                "PollWorkflowTaskQueue" => {
                    "/temporal.api.workflowservice.v1.WorkflowService/PollWorkflowTaskQueue"
                }
                "RespondWorkflowTaskCompleted" => {
                    "/temporal.api.workflowservice.v1.WorkflowService/RespondWorkflowTaskCompleted"
                }
                "RespondWorkflowTaskFailed" => {
                    "/temporal.api.workflowservice.v1.WorkflowService/RespondWorkflowTaskFailed"
                }
                "RespondQueryTaskCompleted" => {
                    "/temporal.api.workflowservice.v1.WorkflowService/RespondQueryTaskCompleted"
                }
                "DescribeWorkflowExecution" => {
                    "/temporal.api.workflowservice.v1.WorkflowService/DescribeWorkflowExecution"
                }
                "ListWorkflowExecutions" => {
                    "/temporal.api.workflowservice.v1.WorkflowService/ListWorkflowExecutions"
                }
                "CountWorkflowExecutions" => {
                    "/temporal.api.workflowservice.v1.WorkflowService/CountWorkflowExecutions"
                }
                "ListActivityExecutions" => {
                    "/temporal.api.workflowservice.v1.WorkflowService/ListActivityExecutions"
                }
                "CountActivityExecutions" => {
                    "/temporal.api.workflowservice.v1.WorkflowService/CountActivityExecutions"
                }
                "PollActivityTaskQueue" => {
                    "/temporal.api.workflowservice.v1.WorkflowService/PollActivityTaskQueue"
                }
                "RespondActivityTaskCompleted" => {
                    "/temporal.api.workflowservice.v1.WorkflowService/RespondActivityTaskCompleted"
                }
                "RespondActivityTaskFailed" => {
                    "/temporal.api.workflowservice.v1.WorkflowService/RespondActivityTaskFailed"
                }
                "RespondActivityTaskCanceled" => {
                    "/temporal.api.workflowservice.v1.WorkflowService/RespondActivityTaskCanceled"
                }
                "RespondActivityTaskCompletedById" => {
                    "/temporal.api.workflowservice.v1.WorkflowService/RespondActivityTaskCompletedById"
                }
                "RespondActivityTaskFailedById" => {
                    "/temporal.api.workflowservice.v1.WorkflowService/RespondActivityTaskFailedById"
                }
                "RespondActivityTaskCanceledById" => {
                    "/temporal.api.workflowservice.v1.WorkflowService/RespondActivityTaskCanceledById"
                }
                "UpdateActivityOptions" => {
                    "/temporal.api.workflowservice.v1.WorkflowService/UpdateActivityOptions"
                }
                "PauseActivity" => "/temporal.api.workflowservice.v1.WorkflowService/PauseActivity",
                "UnpauseActivity" => {
                    "/temporal.api.workflowservice.v1.WorkflowService/UnpauseActivity"
                }
                "ResetActivity" => "/temporal.api.workflowservice.v1.WorkflowService/ResetActivity",
                "PauseActivityExecution" => {
                    "/temporal.api.workflowservice.v1.WorkflowService/PauseActivityExecution"
                }
                "UnpauseActivityExecution" => {
                    "/temporal.api.workflowservice.v1.WorkflowService/UnpauseActivityExecution"
                }
                "ResetActivityExecution" => {
                    "/temporal.api.workflowservice.v1.WorkflowService/ResetActivityExecution"
                }
                "UpdateActivityExecutionOptions" => {
                    "/temporal.api.workflowservice.v1.WorkflowService/UpdateActivityExecutionOptions"
                }
                "ListOpenWorkflowExecutions" => {
                    "/temporal.api.workflowservice.v1.WorkflowService/ListOpenWorkflowExecutions"
                }
                "ListClosedWorkflowExecutions" => {
                    "/temporal.api.workflowservice.v1.WorkflowService/ListClosedWorkflowExecutions"
                }
                "ListArchivedWorkflowExecutions" => {
                    "/temporal.api.workflowservice.v1.WorkflowService/ListArchivedWorkflowExecutions"
                }
                "ScanWorkflowExecutions" => {
                    "/temporal.api.workflowservice.v1.WorkflowService/ScanWorkflowExecutions"
                }
                "ListWorkflowRules" => {
                    "/temporal.api.workflowservice.v1.WorkflowService/ListWorkflowRules"
                }
                "GetWorkerBuildIdCompatibility" => {
                    "/temporal.api.workflowservice.v1.WorkflowService/GetWorkerBuildIdCompatibility"
                }
                "GetWorkerVersioningRules" => {
                    "/temporal.api.workflowservice.v1.WorkflowService/GetWorkerVersioningRules"
                }
                "GetWorkerTaskReachability" => {
                    "/temporal.api.workflowservice.v1.WorkflowService/GetWorkerTaskReachability"
                }
                "DescribeDeployment" => {
                    "/temporal.api.workflowservice.v1.WorkflowService/DescribeDeployment"
                }
                "ListDeployments" => {
                    "/temporal.api.workflowservice.v1.WorkflowService/ListDeployments"
                }
                "GetDeploymentReachability" => {
                    "/temporal.api.workflowservice.v1.WorkflowService/GetDeploymentReachability"
                }
                "GetCurrentDeployment" => {
                    "/temporal.api.workflowservice.v1.WorkflowService/GetCurrentDeployment"
                }
                "DeleteWorkflowRule" => {
                    "/temporal.api.workflowservice.v1.WorkflowService/DeleteWorkflowRule"
                }
                "TriggerWorkflowRule" => {
                    "/temporal.api.workflowservice.v1.WorkflowService/TriggerWorkflowRule"
                }
                "UpdateWorkerBuildIdCompatibility" => {
                    "/temporal.api.workflowservice.v1.WorkflowService/UpdateWorkerBuildIdCompatibility"
                }
                "UpdateWorkerVersioningRules" => {
                    "/temporal.api.workflowservice.v1.WorkflowService/UpdateWorkerVersioningRules"
                }
                "SetCurrentDeployment" => {
                    "/temporal.api.workflowservice.v1.WorkflowService/SetCurrentDeployment"
                }
                "DescribeWorkflowRule" => {
                    "/temporal.api.workflowservice.v1.WorkflowService/DescribeWorkflowRule"
                }
                "CreateWorkflowRule" => {
                    "/temporal.api.workflowservice.v1.WorkflowService/CreateWorkflowRule"
                }
                "RecordWorkerHeartbeat" => {
                    "/temporal.api.workflowservice.v1.WorkflowService/RecordWorkerHeartbeat"
                }
                "ShutdownWorker" => {
                    "/temporal.api.workflowservice.v1.WorkflowService/ShutdownWorker"
                }
                "DescribeWorker" => {
                    "/temporal.api.workflowservice.v1.WorkflowService/DescribeWorker"
                }
                "ListWorkers" => "/temporal.api.workflowservice.v1.WorkflowService/ListWorkers",
                "CountWorkers" => "/temporal.api.workflowservice.v1.WorkflowService/CountWorkers",
                "FetchWorkerConfig" => {
                    "/temporal.api.workflowservice.v1.WorkflowService/FetchWorkerConfig"
                }
                "UpdateWorkerConfig" => {
                    "/temporal.api.workflowservice.v1.WorkflowService/UpdateWorkerConfig"
                }
                "StartNexusOperationExecution" => {
                    "/temporal.api.workflowservice.v1.WorkflowService/StartNexusOperationExecution"
                }
                "DescribeNexusOperationExecution" => {
                    "/temporal.api.workflowservice.v1.WorkflowService/DescribeNexusOperationExecution"
                }
                "PollNexusOperationExecution" => {
                    "/temporal.api.workflowservice.v1.WorkflowService/PollNexusOperationExecution"
                }
                "ListNexusOperationExecutions" => {
                    "/temporal.api.workflowservice.v1.WorkflowService/ListNexusOperationExecutions"
                }
                "CountNexusOperationExecutions" => {
                    "/temporal.api.workflowservice.v1.WorkflowService/CountNexusOperationExecutions"
                }
                "RequestCancelNexusOperationExecution" => {
                    "/temporal.api.workflowservice.v1.WorkflowService/RequestCancelNexusOperationExecution"
                }
                "TerminateNexusOperationExecution" => {
                    "/temporal.api.workflowservice.v1.WorkflowService/TerminateNexusOperationExecution"
                }
                "DeleteNexusOperationExecution" => {
                    "/temporal.api.workflowservice.v1.WorkflowService/DeleteNexusOperationExecution"
                }
                "PollNexusTaskQueue" => {
                    "/temporal.api.workflowservice.v1.WorkflowService/PollNexusTaskQueue"
                }
                "RespondNexusTaskCompleted" => {
                    "/temporal.api.workflowservice.v1.WorkflowService/RespondNexusTaskCompleted"
                }
                "RespondNexusTaskFailed" => {
                    "/temporal.api.workflowservice.v1.WorkflowService/RespondNexusTaskFailed"
                }
                "RecordActivityTaskHeartbeat" => {
                    "/temporal.api.workflowservice.v1.WorkflowService/RecordActivityTaskHeartbeat"
                }
                "RecordActivityTaskHeartbeatById" => {
                    "/temporal.api.workflowservice.v1.WorkflowService/RecordActivityTaskHeartbeatById"
                }
                "TerminateWorkflowExecution" => {
                    "/temporal.api.workflowservice.v1.WorkflowService/TerminateWorkflowExecution"
                }
                "RequestCancelWorkflowExecution" => {
                    "/temporal.api.workflowservice.v1.WorkflowService/RequestCancelWorkflowExecution"
                }
                "PauseWorkflowExecution" => {
                    "/temporal.api.workflowservice.v1.WorkflowService/PauseWorkflowExecution"
                }
                "UnpauseWorkflowExecution" => {
                    "/temporal.api.workflowservice.v1.WorkflowService/UnpauseWorkflowExecution"
                }
                "QueryWorkflow" => "/temporal.api.workflowservice.v1.WorkflowService/QueryWorkflow",
                "UpdateWorkflowExecution" => {
                    "/temporal.api.workflowservice.v1.WorkflowService/UpdateWorkflowExecution"
                }
                "PollWorkflowExecutionUpdate" => {
                    "/temporal.api.workflowservice.v1.WorkflowService/PollWorkflowExecutionUpdate"
                }
                "PollWorkflowExecutionTimeSkipping" => {
                    "/temporal.api.workflowservice.v1.WorkflowService/PollWorkflowExecutionTimeSkipping"
                }
                "UpdateWorkflowExecutionOptions" => {
                    "/temporal.api.workflowservice.v1.WorkflowService/UpdateWorkflowExecutionOptions"
                }
                "DescribeNamespace" => {
                    "/temporal.api.workflowservice.v1.WorkflowService/DescribeNamespace"
                }
                "ListNamespaces" => {
                    "/temporal.api.workflowservice.v1.WorkflowService/ListNamespaces"
                }
                "RegisterNamespace" => {
                    "/temporal.api.workflowservice.v1.WorkflowService/RegisterNamespace"
                }
                "UpdateNamespace" => {
                    "/temporal.api.workflowservice.v1.WorkflowService/UpdateNamespace"
                }
                "DeprecateNamespace" => {
                    "/temporal.api.workflowservice.v1.WorkflowService/DeprecateNamespace"
                }
                "GetWorkflowExecutionHistoryReverse" => {
                    "/temporal.api.workflowservice.v1.WorkflowService/GetWorkflowExecutionHistoryReverse"
                }
                "DescribeTaskQueue" => {
                    "/temporal.api.workflowservice.v1.WorkflowService/DescribeTaskQueue"
                }
                "ListTaskQueuePartitions" => {
                    "/temporal.api.workflowservice.v1.WorkflowService/ListTaskQueuePartitions"
                }
                "DeleteWorkflowExecution" => {
                    "/temporal.api.workflowservice.v1.WorkflowService/DeleteWorkflowExecution"
                }
                "ResetWorkflowExecution" => {
                    "/temporal.api.workflowservice.v1.WorkflowService/ResetWorkflowExecution"
                }
                "ResetStickyTaskQueue" => {
                    "/temporal.api.workflowservice.v1.WorkflowService/ResetStickyTaskQueue"
                }
                "StartBatchOperation" => {
                    "/temporal.api.workflowservice.v1.WorkflowService/StartBatchOperation"
                }
                "StopBatchOperation" => {
                    "/temporal.api.workflowservice.v1.WorkflowService/StopBatchOperation"
                }
                "DescribeBatchOperation" => {
                    "/temporal.api.workflowservice.v1.WorkflowService/DescribeBatchOperation"
                }
                "ListBatchOperations" => {
                    "/temporal.api.workflowservice.v1.WorkflowService/ListBatchOperations"
                }
                "SignalWithStartWorkflowExecution" => {
                    "/temporal.api.workflowservice.v1.WorkflowService/SignalWithStartWorkflowExecution"
                }
                "GetClusterInfo" => {
                    "/temporal.api.workflowservice.v1.WorkflowService/GetClusterInfo"
                }
                "GetSystemInfo" => "/temporal.api.workflowservice.v1.WorkflowService/GetSystemInfo",
                "GetSearchAttributes" => {
                    "/temporal.api.workflowservice.v1.WorkflowService/GetSearchAttributes"
                }
                "StartActivityExecution" => {
                    "/temporal.api.workflowservice.v1.WorkflowService/StartActivityExecution"
                }
                "DescribeActivityExecution" => {
                    "/temporal.api.workflowservice.v1.WorkflowService/DescribeActivityExecution"
                }
                "PollActivityExecution" => {
                    "/temporal.api.workflowservice.v1.WorkflowService/PollActivityExecution"
                }
                "RequestCancelActivityExecution" => {
                    "/temporal.api.workflowservice.v1.WorkflowService/RequestCancelActivityExecution"
                }
                "TerminateActivityExecution" => {
                    "/temporal.api.workflowservice.v1.WorkflowService/TerminateActivityExecution"
                }
                "DeleteActivityExecution" => {
                    "/temporal.api.workflowservice.v1.WorkflowService/DeleteActivityExecution"
                }
                "CreateSchedule" => {
                    "/temporal.api.workflowservice.v1.WorkflowService/CreateSchedule"
                }
                "DescribeSchedule" => {
                    "/temporal.api.workflowservice.v1.WorkflowService/DescribeSchedule"
                }
                "UpdateSchedule" => {
                    "/temporal.api.workflowservice.v1.WorkflowService/UpdateSchedule"
                }
                "PatchSchedule" => "/temporal.api.workflowservice.v1.WorkflowService/PatchSchedule",
                "ListScheduleMatchingTimes" => {
                    "/temporal.api.workflowservice.v1.WorkflowService/ListScheduleMatchingTimes"
                }
                "DeleteSchedule" => {
                    "/temporal.api.workflowservice.v1.WorkflowService/DeleteSchedule"
                }
                "ListSchedules" => "/temporal.api.workflowservice.v1.WorkflowService/ListSchedules",
                "CountSchedules" => {
                    "/temporal.api.workflowservice.v1.WorkflowService/CountSchedules"
                }
                "DescribeWorkerDeploymentVersion" => {
                    "/temporal.api.workflowservice.v1.WorkflowService/DescribeWorkerDeploymentVersion"
                }
                "SetWorkerDeploymentCurrentVersion" => {
                    "/temporal.api.workflowservice.v1.WorkflowService/SetWorkerDeploymentCurrentVersion"
                }
                "DescribeWorkerDeployment" => {
                    "/temporal.api.workflowservice.v1.WorkflowService/DescribeWorkerDeployment"
                }
                "DeleteWorkerDeployment" => {
                    "/temporal.api.workflowservice.v1.WorkflowService/DeleteWorkerDeployment"
                }
                "DeleteWorkerDeploymentVersion" => {
                    "/temporal.api.workflowservice.v1.WorkflowService/DeleteWorkerDeploymentVersion"
                }
                "SetWorkerDeploymentRampingVersion" => {
                    "/temporal.api.workflowservice.v1.WorkflowService/SetWorkerDeploymentRampingVersion"
                }
                "ListWorkerDeployments" => {
                    "/temporal.api.workflowservice.v1.WorkflowService/ListWorkerDeployments"
                }
                "CreateWorkerDeployment" => {
                    "/temporal.api.workflowservice.v1.WorkflowService/CreateWorkerDeployment"
                }
                "CreateWorkerDeploymentVersion" => {
                    "/temporal.api.workflowservice.v1.WorkflowService/CreateWorkerDeploymentVersion"
                }
                "UpdateWorkerDeploymentVersionComputeConfig" => {
                    "/temporal.api.workflowservice.v1.WorkflowService/UpdateWorkerDeploymentVersionComputeConfig"
                }
                "ValidateWorkerDeploymentVersionComputeConfig" => {
                    "/temporal.api.workflowservice.v1.WorkflowService/ValidateWorkerDeploymentVersionComputeConfig"
                }
                "UpdateWorkerDeploymentVersionMetadata" => {
                    "/temporal.api.workflowservice.v1.WorkflowService/UpdateWorkerDeploymentVersionMetadata"
                }
                "SetWorkerDeploymentManager" => {
                    "/temporal.api.workflowservice.v1.WorkflowService/SetWorkerDeploymentManager"
                }
                "UpdateTaskQueueConfig" => {
                    "/temporal.api.workflowservice.v1.WorkflowService/UpdateTaskQueueConfig"
                }
                _ => unreachable!("workflow action must have a workflow method"),
            },
        }
    }

    /// Only the two explicit start methods require a registered namespace.
    /// `ExecuteMultiOperation` accepts a deprecated one even when it starts a run
    /// (`common/rpc/interceptor/namespace_validator.go:42-55,366-385 @ v1.32.0`).
    /// The Nexus HTTP dispatch checks the state itself, after it authorizes.
    #[must_use]
    pub const fn allowed_namespace_states(self) -> &'static [NamespaceState] {
        match self {
            Self::StartWorkflowExecution | Self::SignalWithStartWorkflowExecution => {
                NAMESPACE_STATES_REGISTERED
            }
            _ => NAMESPACE_STATES_DEFAULT,
        }
    }

    /// Permission follows the public method even when it delegates to a
    /// shared handler or a disabled feature (common/api/metadata.go:92-206 @ v1.32.0).
    pub const fn classification(self) -> CallClassification {
        let (scope, access) = match self {
            Action::HealthRead
            | Action::GetClusterInfo
            | Action::GetSystemInfo
            | Action::GetSearchAttributes => (Scope::Cluster, Access::ReadOnly),
            Action::ListNamespaces => (Scope::Cluster, Access::ReadOnly),
            Action::AddOrUpdateRemoteCluster
            | Action::RemoveRemoteCluster
            | Action::ListClusters
            | Action::CreateNexusEndpoint
            | Action::UpdateNexusEndpoint
            | Action::DeleteNexusEndpoint
            | Action::GetNexusEndpoint
            | Action::ListNexusEndpoints
            | Action::DescribeMutableState => (Scope::Cluster, Access::Admin),
            Action::DescribeWorkflowExecution
            | Action::GetWorkflowExecutionHistory
            | Action::GetWorkflowExecutionHistoryReverse
            | Action::ListWorkflowExecutions
            | Action::CountWorkflowExecutions
            | Action::ListActivityExecutions
            | Action::CountActivityExecutions
            | Action::QueryWorkflow
            | Action::PollWorkflowExecutionUpdate
            | Action::PollWorkflowExecutionTimeSkipping
            | Action::DescribeNamespace
            | Action::DescribeTaskQueue
            | Action::ListTaskQueuePartitions
            | Action::DescribeBatchOperation
            | Action::ListBatchOperations
            | Action::ListOpenWorkflowExecutions
            | Action::ListClosedWorkflowExecutions
            | Action::ListArchivedWorkflowExecutions
            | Action::ScanWorkflowExecutions
            | Action::DescribeWorkflowRule
            | Action::ListWorkflowRules
            | Action::GetWorkerBuildIdCompatibility
            | Action::GetWorkerVersioningRules
            | Action::GetWorkerTaskReachability
            | Action::DescribeDeployment
            | Action::ListDeployments
            | Action::GetDeploymentReachability
            | Action::GetCurrentDeployment
            | Action::ListSearchAttributes
            | Action::DescribeWorker
            | Action::ListWorkers
            | Action::CountWorkers
            | Action::FetchWorkerConfig
            | Action::DescribeNexusOperationExecution
            | Action::PollNexusOperationExecution
            | Action::ListNexusOperationExecutions
            | Action::CountNexusOperationExecutions
            | Action::DescribeActivityExecution
            | Action::PollActivityExecution
            | Action::DescribeSchedule
            | Action::ListScheduleMatchingTimes
            | Action::ListSchedules
            | Action::CountSchedules
            | Action::DescribeWorkerDeploymentVersion
            | Action::DescribeWorkerDeployment
            | Action::ValidateWorkerDeploymentVersionComputeConfig
            | Action::ListWorkerDeployments => (Scope::Namespace, Access::ReadOnly),
            Action::RegisterNamespace
            | Action::UpdateNamespace
            | Action::DeprecateNamespace
            | Action::AddSearchAttributes
            | Action::RemoveSearchAttributes
            | Action::DeleteNamespace => (Scope::Namespace, Access::Admin),
            Action::StartWorkflowExecution
            | Action::ExecuteMultiOperation
            | Action::SignalWorkflowExecution
            | Action::PollWorkflowTaskQueue
            | Action::RespondWorkflowTaskCompleted
            | Action::RespondWorkflowTaskFailed
            | Action::RespondQueryTaskCompleted
            | Action::PollActivityTaskQueue
            | Action::RespondActivityTaskCompleted
            | Action::RespondActivityTaskFailed
            | Action::RespondActivityTaskCanceled
            | Action::RespondActivityTaskCompletedById
            | Action::RespondActivityTaskFailedById
            | Action::RespondActivityTaskCanceledById
            | Action::UpdateActivityOptions
            | Action::UpdateActivityExecutionOptions
            | Action::PauseActivity
            | Action::PauseActivityExecution
            | Action::UnpauseActivity
            | Action::UnpauseActivityExecution
            | Action::ResetActivity
            | Action::ResetActivityExecution
            | Action::CreateWorkflowRule
            | Action::DeleteWorkflowRule
            | Action::TriggerWorkflowRule
            | Action::UpdateWorkerBuildIdCompatibility
            | Action::UpdateWorkerVersioningRules
            | Action::SetCurrentDeployment
            | Action::RecordWorkerHeartbeat
            | Action::ShutdownWorker
            | Action::UpdateWorkerConfig
            | Action::StartNexusOperationExecution
            | Action::RequestCancelNexusOperationExecution
            | Action::TerminateNexusOperationExecution
            | Action::DeleteNexusOperationExecution
            | Action::PollNexusTaskQueue
            | Action::RespondNexusTaskCompleted
            | Action::RespondNexusTaskFailed
            | Action::RecordActivityTaskHeartbeat
            | Action::RecordActivityTaskHeartbeatById
            | Action::TerminateWorkflowExecution
            | Action::RequestCancelWorkflowExecution
            | Action::PauseWorkflowExecution
            | Action::UnpauseWorkflowExecution
            | Action::UpdateWorkflowExecution
            | Action::UpdateWorkflowExecutionOptions
            | Action::DeleteWorkflowExecution
            | Action::ResetWorkflowExecution
            | Action::ResetStickyTaskQueue
            | Action::StartBatchOperation
            | Action::StopBatchOperation
            | Action::SignalWithStartWorkflowExecution
            | Action::StartActivityExecution
            | Action::RequestCancelActivityExecution
            | Action::TerminateActivityExecution
            | Action::DeleteActivityExecution
            | Action::CreateSchedule
            | Action::UpdateSchedule
            | Action::PatchSchedule
            | Action::DeleteSchedule
            | Action::SetWorkerDeploymentCurrentVersion
            | Action::SetWorkerDeploymentRampingVersion
            | Action::SetWorkerDeploymentManager
            | Action::CreateWorkerDeployment
            | Action::DeleteWorkerDeployment
            | Action::CreateWorkerDeploymentVersion
            | Action::UpdateWorkerDeploymentVersionComputeConfig
            | Action::DeleteWorkerDeploymentVersion
            | Action::UpdateWorkerDeploymentVersionMetadata
            | Action::UpdateTaskQueueConfig => (Scope::Namespace, Access::Write),
        };
        CallClassification { scope, access }
    }

    /// Fixed scoped-Worker operation for this API, when one exists.
    ///
    /// Activity By-ID aliases are deliberately absent: v1.31.0 exposes them
    /// as separate public methods, but they carry no server-authored task
    /// token and therefore cannot satisfy exact task-origin authorization.
    pub const fn worker_operation(self) -> Option<WorkerOperation> {
        match self {
            Self::PollWorkflowTaskQueue => Some(WorkerOperation::PollWorkflowTaskQueue),
            Self::RespondWorkflowTaskCompleted => {
                Some(WorkerOperation::RespondWorkflowTaskCompleted)
            }
            Self::RespondWorkflowTaskFailed => Some(WorkerOperation::RespondWorkflowTaskFailed),
            Self::RespondQueryTaskCompleted => Some(WorkerOperation::RespondQueryTaskCompleted),
            Self::PollActivityTaskQueue => Some(WorkerOperation::PollActivityTaskQueue),
            Self::RespondActivityTaskCompleted => {
                Some(WorkerOperation::RespondActivityTaskCompleted)
            }
            Self::RespondActivityTaskFailed => Some(WorkerOperation::RespondActivityTaskFailed),
            Self::RespondActivityTaskCanceled => Some(WorkerOperation::RespondActivityTaskCanceled),
            Self::PollNexusTaskQueue => Some(WorkerOperation::PollNexusTaskQueue),
            Self::RespondNexusTaskCompleted => Some(WorkerOperation::RespondNexusTaskCompleted),
            Self::RespondNexusTaskFailed => Some(WorkerOperation::RespondNexusTaskFailed),
            Self::RecordActivityTaskHeartbeat => Some(WorkerOperation::RecordActivityTaskHeartbeat),
            Self::RecordWorkerHeartbeat => Some(WorkerOperation::RecordWorkerHeartbeat),
            Self::ShutdownWorker => Some(WorkerOperation::ShutdownWorker),
            Self::DescribeTaskQueue => Some(WorkerOperation::DescribeTaskQueue),
            // Own-namespace description by name: the one metadata read a stock
            // SDK Worker makes before it polls (scoped-worker-authorization
            // Requirement 13).
            Self::DescribeNamespace => Some(WorkerOperation::DescribeNamespace),
            Self::GetWorkflowExecutionHistory
            | Self::StartWorkflowExecution
            | Self::ExecuteMultiOperation
            | Self::SignalWorkflowExecution
            | Self::DescribeWorkflowExecution
            | Self::ListWorkflowExecutions
            | Self::CountWorkflowExecutions
            | Self::ListActivityExecutions
            | Self::CountActivityExecutions
            | Self::RespondActivityTaskCompletedById
            | Self::RespondActivityTaskFailedById
            | Self::RespondActivityTaskCanceledById
            | Self::UpdateActivityOptions
            | Self::PauseActivity
            | Self::UnpauseActivity
            | Self::ResetActivity
            | Self::UpdateActivityExecutionOptions
            | Self::ResetActivityExecution
            | Self::UnpauseActivityExecution
            | Self::PauseActivityExecution
            | Self::ListOpenWorkflowExecutions
            | Self::ListClosedWorkflowExecutions
            | Self::ListArchivedWorkflowExecutions
            | Self::ScanWorkflowExecutions
            | Self::DescribeWorkflowRule
            | Self::ListWorkflowRules
            | Self::GetWorkerBuildIdCompatibility
            | Self::GetWorkerVersioningRules
            | Self::GetWorkerTaskReachability
            | Self::DescribeDeployment
            | Self::ListDeployments
            | Self::GetDeploymentReachability
            | Self::GetCurrentDeployment
            | Self::CreateWorkflowRule
            | Self::DeleteWorkflowRule
            | Self::TriggerWorkflowRule
            | Self::UpdateWorkerBuildIdCompatibility
            | Self::UpdateWorkerVersioningRules
            | Self::SetCurrentDeployment
            | Self::DescribeWorker
            | Self::ListWorkers
            | Self::CountWorkers
            | Self::FetchWorkerConfig
            | Self::UpdateWorkerConfig
            | Self::StartNexusOperationExecution
            | Self::DescribeNexusOperationExecution
            | Self::PollNexusOperationExecution
            | Self::ListNexusOperationExecutions
            | Self::CountNexusOperationExecutions
            | Self::RequestCancelNexusOperationExecution
            | Self::TerminateNexusOperationExecution
            | Self::DeleteNexusOperationExecution
            | Self::RecordActivityTaskHeartbeatById
            | Self::TerminateWorkflowExecution
            | Self::RequestCancelWorkflowExecution
            | Self::PauseWorkflowExecution
            | Self::UnpauseWorkflowExecution
            | Self::QueryWorkflow
            | Self::UpdateWorkflowExecution
            | Self::PollWorkflowExecutionUpdate
            | Self::PollWorkflowExecutionTimeSkipping
            | Self::UpdateWorkflowExecutionOptions
            | Self::ListNamespaces
            | Self::RegisterNamespace
            | Self::UpdateNamespace
            | Self::DeprecateNamespace
            | Self::GetWorkflowExecutionHistoryReverse
            | Self::ListTaskQueuePartitions
            | Self::DeleteWorkflowExecution
            | Self::ResetWorkflowExecution
            | Self::ResetStickyTaskQueue
            | Self::StartBatchOperation
            | Self::StopBatchOperation
            | Self::DescribeBatchOperation
            | Self::ListBatchOperations
            | Self::SignalWithStartWorkflowExecution
            | Self::GetClusterInfo
            | Self::GetSystemInfo
            | Self::GetSearchAttributes
            | Self::AddSearchAttributes
            | Self::RemoveSearchAttributes
            | Self::ListSearchAttributes
            | Self::DeleteNamespace
            | Self::AddOrUpdateRemoteCluster
            | Self::RemoveRemoteCluster
            | Self::ListClusters
            | Self::CreateNexusEndpoint
            | Self::UpdateNexusEndpoint
            | Self::DeleteNexusEndpoint
            | Self::GetNexusEndpoint
            | Self::ListNexusEndpoints
            | Self::StartActivityExecution
            | Self::DescribeActivityExecution
            | Self::PollActivityExecution
            | Self::RequestCancelActivityExecution
            | Self::TerminateActivityExecution
            | Self::DeleteActivityExecution
            | Self::CreateSchedule
            | Self::DescribeSchedule
            | Self::UpdateSchedule
            | Self::PatchSchedule
            | Self::ListScheduleMatchingTimes
            | Self::DeleteSchedule
            | Self::ListSchedules
            | Self::CountSchedules
            | Self::DescribeWorkerDeploymentVersion
            | Self::SetWorkerDeploymentCurrentVersion
            | Self::DescribeWorkerDeployment
            | Self::DeleteWorkerDeployment
            | Self::DeleteWorkerDeploymentVersion
            | Self::SetWorkerDeploymentRampingVersion
            | Self::ListWorkerDeployments
            | Self::CreateWorkerDeployment
            | Self::CreateWorkerDeploymentVersion
            | Self::UpdateWorkerDeploymentVersionComputeConfig
            | Self::ValidateWorkerDeploymentVersionComputeConfig
            | Self::UpdateWorkerDeploymentVersionMetadata
            | Self::SetWorkerDeploymentManager
            | Self::UpdateTaskQueueConfig
            | Self::DescribeMutableState
            | Self::HealthRead => None,
        }
    }
}

/// The limit applies to the request field even when the caller needs a
/// cluster role and the authorization target has no namespace
/// (common/rpc/interceptor/namespace_validator.go:37,111-137 @ v1.32.0).
pub(crate) fn check_namespace_name_length(name: &str) -> EdgeResult<()> {
    if name.len() > crate::namespace_cache::MAX_NAMESPACE_NAME_LENGTH {
        return Err(EdgeError::BadRequest(
            "Namespace length exceeds limit.".to_owned(),
        ));
    }
    Ok(())
}

/// No registered name can contain NUL. Keep such lookups out of DSQL
/// even for requests that bypass the namespace state check.
pub(crate) fn check_namespace_lookup(name: &str) -> EdgeResult<()> {
    if name.contains('\0') {
        return Err(EdgeError::NamespaceNotFound(name.to_owned()));
    }
    Ok(())
}

/// Refuse a namespace whose state is not one of `allowed`, with the state and
/// the allowed states (`common/rpc/interceptor/namespace_validator.go:359-379
/// @ v1.31.0`).
pub(crate) fn check_namespace_state(
    namespace: &ResolvedNamespace,
    allowed: &'static [NamespaceState],
) -> EdgeResult<()> {
    if allowed.contains(&namespace.state) {
        return Ok(());
    }
    Err(EdgeError::NamespaceInvalidState {
        namespace: namespace.name.clone(),
        state: namespace.state,
        allowed,
    })
}

/// Edge authentication and authorization pipeline.
#[async_trait]
pub trait Authenticator: Send + Sync + 'static {
    /// Application metadata needed to re-authenticate a forwarded worker call.
    /// Custom authenticators must explicitly include their additional headers;
    /// transport and compression metadata never belongs in this allowlist.
    fn forwarding_headers(&self, headers: &HeaderMap) -> HeaderMap {
        let mut forwarded = HeaderMap::new();
        for name in ["authorization", "authorization-extras"] {
            for value in headers.get_all(name) {
                forwarded.append(name, value.clone());
            }
        }
        forwarded
    }

    /// Authenticate raw request metadata into role claims.
    async fn authenticate(&self, headers: &HeaderMap) -> EdgeResult<Option<Claims>>;

    /// Decide one API intent against the unresolved namespace name.
    async fn authorize(
        &self,
        claims: Option<&Claims>,
        action: Action,
        namespace_name: Option<&str>,
    ) -> EdgeResult<Option<AuthPrincipal>>;

    /// Whether the method and namespace decision covers all Worker resources.
    /// Custom authenticators may enforce a queue policy even with no claims,
    /// so they keep the resource check unless they explicitly opt out.
    fn worker_preflight_is_final(&self, _claims: Option<&Claims>) -> bool {
        false
    }

    /// Decide a fully classified scoped-Worker intent without re-authenticating.
    ///
    /// Custom authenticators that predate scoped Workers retain their ordinary
    /// behavior through this default. The configured policy adapter overrides
    /// it to pass the exact Worker target into the shared authorizer.
    async fn authorize_worker(
        &self,
        claims: Option<&Claims>,
        action: Action,
        namespace_name: Option<&str>,
        _worker: WorkerCallTarget<'_>,
    ) -> EdgeResult<Option<AuthPrincipal>> {
        self.authorize(claims, action, namespace_name).await
    }
}

/// Useful development default.
///
/// The code makes this explicit rather than hiding it behind `Option<Authenticator>`
/// so deployments cannot accidentally drift into an unauthenticated mode.
#[derive(Debug, Default)]
pub struct AllowAllAuthenticator;

#[async_trait]
impl Authenticator for AllowAllAuthenticator {
    fn worker_preflight_is_final(&self, _claims: Option<&Claims>) -> bool {
        true
    }

    async fn authenticate(&self, _headers: &HeaderMap) -> EdgeResult<Option<Claims>> {
        Ok(None)
    }

    async fn authorize(
        &self,
        _claims: Option<&Claims>,
        _action: Action,
        _namespace_name: Option<&str>,
    ) -> EdgeResult<Option<AuthPrincipal>> {
        Ok(None)
    }
}

/// Configured Temporal-compatible claims and role authorizer adapter.
pub struct PolicyAuthenticator {
    claim_mapper: Arc<dyn ClaimMapper>,
    authorizer: Arc<dyn Authorizer>,
    expose_authorizer_errors: bool,
}

impl std::fmt::Debug for PolicyAuthenticator {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("PolicyAuthenticator")
            .field("expose_authorizer_errors", &self.expose_authorizer_errors)
            .finish_non_exhaustive()
    }
}

impl PolicyAuthenticator {
    /// Construct the configured policy adapter.
    pub fn new(
        claim_mapper: Arc<dyn ClaimMapper>,
        authorizer: Arc<dyn Authorizer>,
        expose_authorizer_errors: bool,
    ) -> Self {
        Self {
            claim_mapper,
            authorizer,
            expose_authorizer_errors,
        }
    }

    fn denied(reason: Option<String>) -> EdgeError {
        EdgeError::PermissionDenied {
            message: "Request unauthorized.".to_owned(),
            reason,
        }
    }

    fn authorize_target(
        &self,
        claims: Option<&Claims>,
        target: CallTarget<'_>,
    ) -> EdgeResult<Option<AuthPrincipal>> {
        match self.authorizer.authorize(claims, &target) {
            Ok(AuthzDecision::Allow { principal }) => Ok(principal),
            Ok(AuthzDecision::Deny { reason }) => {
                record_authorization_denied(target.api_name);
                Err(Self::denied(reason))
            }
            Err(error) => {
                tracing::error!(%error, api = target.api_name, "request authorizer failed");
                record_authorization_error(target.api_name, "authorize");
                if authorizer_errors_exposed(self.expose_authorizer_errors) {
                    Err(EdgeError::PermissionDenied {
                        message: error.to_string(),
                        reason: None,
                    })
                } else {
                    Err(Self::denied(None))
                }
            }
        }
    }
}

pub(crate) fn authorizer_errors_exposed(configured: bool) -> bool {
    #[cfg(feature = "conformance")]
    {
        crate::conformance::overrides::reads()
            .get_bool("frontend.exposeAuthorizerErrors")
            .unwrap_or(configured)
    }
    #[cfg(not(feature = "conformance"))]
    {
        configured
    }
}

fn token_namespace_enforcement_enabled() -> bool {
    #[cfg(feature = "conformance")]
    {
        crate::conformance::overrides::reads()
            .get_bool("frontend.enableTokenNamespaceEnforcement")
            .unwrap_or(true)
    }
    #[cfg(not(feature = "conformance"))]
    {
        true
    }
}

#[async_trait]
impl Authenticator for PolicyAuthenticator {
    fn worker_preflight_is_final(&self, claims: Option<&Claims>) -> bool {
        claims.is_none_or(|claims| claims.worker_scope.is_none())
            && self.authorizer.worker_preflight_is_final()
    }

    async fn authenticate(&self, headers: &HeaderMap) -> EdgeResult<Option<Claims>> {
        let token = headers
            .get("authorization")
            .map(|value| value.to_str())
            .transpose()
            .map_err(|error| {
                tracing::warn!(%error, "authorization header is not valid text");
                Self::denied(None)
            })?
            .unwrap_or_default();
        let extras = headers
            .get("authorization-extras")
            .and_then(|value| value.to_str().ok())
            .unwrap_or_default();
        self.claim_mapper
            .get_claims(token, extras)
            .await
            .map(Some)
            .map_err(|error| {
                // v1.31.0 never exposes claim-mapper diagnostics to callers;
                // they are retained only in server logs (`interceptor.go @ v1.31.0`).
                tracing::warn!(%error, "request authentication failed");
                Self::denied(None)
            })
    }

    async fn authorize(
        &self,
        claims: Option<&Claims>,
        action: Action,
        namespace_name: Option<&str>,
    ) -> EdgeResult<Option<AuthPrincipal>> {
        let target = CallTarget {
            api_name: action.api_name(),
            namespace: namespace_name,
            classification: action.classification(),
            worker: None,
        };
        self.authorize_target(claims, target)
    }

    async fn authorize_worker(
        &self,
        claims: Option<&Claims>,
        action: Action,
        namespace_name: Option<&str>,
        worker: WorkerCallTarget<'_>,
    ) -> EdgeResult<Option<AuthPrincipal>> {
        self.authorize_target(
            claims,
            CallTarget {
                api_name: action.api_name(),
                namespace: namespace_name,
                classification: action.classification(),
                worker: Some(worker),
            },
        )
    }
}

/// Request-scoped context produced by the edge.
///
/// This context is intentionally the thing that all service methods share:
/// request id, authenticated claims/principal, namespace metadata, and arrival timestamp.
#[derive(Clone, Debug)]
pub struct EdgeContext {
    /// Request correlation identifier.
    pub request_id: RequestId,
    /// Authenticated claims, absent under the stock permissive short-circuit.
    pub claims: Option<Claims>,
    /// Server-computed principal eligible for history attribution.
    pub auth_principal: Option<AuthPrincipal>,
    /// Resolved namespace metadata for existing namespace-scoped resources.
    pub namespace: Option<ResolvedNamespace>,
    /// Edge admission timestamp.
    pub received_at: OffsetDateTime,
    /// Whether the admitted RPC may remain parked as a long poll.
    pub is_long_poll: bool,
}

impl EdgeContext {
    /// Immutable identity from namespace-scoped admission; translation must not
    /// derive identity from a name (`service/frontend/workflow_handler.go:546,
    /// 715,915 @ v1.31.0`). Missing admission returns an internal error so that a
    /// handler wiring defect fails only this request, even with abort-on-panic.
    pub fn namespace_id(&self) -> EdgeResult<NamespaceId> {
        self.namespace
            .as_ref()
            .map(|namespace| namespace.namespace_id)
            .ok_or_else(|| EdgeError::Internal("request had no admitted namespace".to_owned()))
    }

    /// Return the authenticated identity in the transport-neutral form carried
    /// by authoritative requests.
    ///
    /// This conversion is the sole attribution source. Request metadata and
    /// client-authored identity fields are intentionally ignored, preserving
    /// Temporal's strip-then-propagate spoofing invariant without introducing
    /// an internode metadata hop (`interceptor.go:153-155 @ v1.31.0`).
    pub fn event_principal(&self) -> Option<EventPrincipal> {
        self.auth_principal
            .as_ref()
            .map(|principal| EventPrincipal {
                principal_type: principal.principal_type.clone(),
                name: principal.name.clone(),
            })
    }
}

#[cfg(not(feature = "conformance"))]
#[inline]
fn principal_propagation_enabled(configured: bool) -> bool {
    configured
}

#[cfg(feature = "conformance")]
#[inline]
fn principal_propagation_enabled(configured: bool) -> bool {
    // The harness registry is process-global, so Tokeira deliberately
    // collapses v1.31.0's namespace-scoped gate to one live value.
    crate::conformance::overrides::reads()
        .get_bool("frontend.enablePrincipalPropagation")
        .unwrap_or(configured)
}

#[cfg(not(feature = "conformance"))]
#[inline]
pub(crate) fn cross_namespace_commands_enabled() -> bool {
    false
}

#[cfg(feature = "conformance")]
#[inline]
pub(crate) fn cross_namespace_commands_enabled() -> bool {
    crate::conformance::overrides::reads()
        .get_bool("system.enableCrossNamespaceCommands")
        .unwrap_or(false)
}

#[derive(Clone)]
pub struct EdgeInterceptors {
    /// Owns the work that goes on after its call was answered.
    task_owner: RuntimeShutdownHandle,
    identities: Arc<dyn tokeira_types::IdentitySource>,
    request_ids: Arc<dyn RequestIdGenerator>,
    authenticator: Arc<dyn Authenticator>,
    namespaces: Arc<dyn NamespaceCache>,
    principal_attribution: bool,
    /// The edge's clock: it stamps `received_at`, and every edge service that
    /// holds these interceptors reads the time from it. It must be the
    /// runtime's clock, so a deadline the edge stamps is judged on the same time.
    clock: Arc<dyn Clock>,
}

impl std::fmt::Debug for EdgeInterceptors {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("EdgeInterceptors").finish_non_exhaustive()
    }
}

impl EdgeInterceptors {
    /// Let the work that calls leave behind end with the stack that `owner`
    /// ends, and be joined with its other tasks. Without this, it runs for as
    /// long as it likes.
    pub fn with_task_owner(mut self, owner: RuntimeShutdownHandle) -> Self {
        self.task_owner = owner;
        self
    }

    /// Run work that goes on after its call was answered.
    ///
    /// The end of the stack waits for it, so it has to end by itself once
    /// [`Self::stopping`] says so. It isn't cut off, since it may have a write
    /// under way: an engine inside another program ends its tasks before it
    /// gives its claim up, and a write that nobody waits for could then commit
    /// under the next owner.
    pub(crate) fn spawn_request<F>(&self, future: F) -> tokio::task::JoinHandle<F::Output>
    where
        F: std::future::Future + Send + 'static,
        F::Output: Send + 'static,
    {
        self.task_owner.spawn(future)
    }

    /// Cancelled when the stack ends. Work of [`Self::spawn_request`] then
    /// drops its waits and reads, and begins nothing more. The process can stay
    /// alive without the store, or serve it with another stack.
    pub(crate) fn stopping(&self) -> CancellationToken {
        self.task_owner.cancellation_token()
    }

    /// Select only metadata required by the configured authenticator.
    pub(crate) fn forwarding_headers(&self, headers: &HeaderMap) -> HeaderMap {
        self.authenticator.forwarding_headers(headers)
    }

    pub fn new(
        request_ids: Arc<dyn RequestIdGenerator>,
        authenticator: Arc<dyn Authenticator>,
        namespaces: Arc<dyn NamespaceCache>,
    ) -> Self {
        Self {
            identities: Arc::new(tokeira_types::RandomIdentities),
            task_owner: RuntimeShutdownHandle::new(),
            request_ids,
            authenticator,
            namespaces,
            principal_attribution: false,
            clock: system_clock(),
        }
    }

    pub fn permissive(namespaces: Arc<dyn NamespaceCache>) -> Self {
        Self {
            identities: Arc::new(tokeira_types::RandomIdentities),
            task_owner: RuntimeShutdownHandle::new(),
            request_ids: Arc::new(UuidRequestIdGenerator),
            authenticator: Arc::new(AllowAllAuthenticator),
            namespaces,
            principal_attribution: false,
            clock: system_clock(),
        }
    }

    /// Construct the edge seam around a configured authentication pipeline.
    pub fn configured(
        namespaces: Arc<dyn NamespaceCache>,
        authenticator: Arc<dyn Authenticator>,
        principal_attribution: bool,
    ) -> Self {
        Self {
            identities: Arc::new(tokeira_types::RandomIdentities),
            task_owner: RuntimeShutdownHandle::new(),
            request_ids: Arc::new(UuidRequestIdGenerator),
            authenticator,
            namespaces,
            principal_attribution,
            clock: system_clock(),
        }
    }

    /// Read the time from `clock` instead of the system clock. Pass the
    /// runtime's clock.
    pub fn with_clock(mut self, clock: Arc<dyn Clock>) -> Self {
        self.clock = clock;
        self
    }

    /// Share one explicit source with the runtime, including ingress request IDs.
    pub fn with_identity_source(
        mut self,
        identities: Arc<dyn tokeira_types::IdentitySource>,
    ) -> Self {
        self.request_ids = Arc::new(crate::request_id::SourceRequestIdGenerator(
            identities.clone(),
        ));
        self.identities = identities;
        self
    }

    /// Source used for server-generated identities within this stack.
    pub fn identities(&self) -> &Arc<dyn tokeira_types::IdentitySource> {
        &self.identities
    }

    /// The edge's clock.
    pub fn clock(&self) -> &Arc<dyn Clock> {
        &self.clock
    }

    /// Reject overlong namespace names before authenticating the caller.
    /// Only an authorized caller can observe namespace lookup or state errors.
    pub async fn begin(
        &self,
        headers: &HeaderMap,
        namespace_name: Option<&str>,
        action: Action,
        is_long_poll: bool,
    ) -> EdgeResult<EdgeContext> {
        self.begin_with_worker_target(
            headers,
            namespace_name,
            action,
            is_long_poll,
            None,
            action.allowed_namespace_states(),
            || Ok(((), None)),
        )
        .await
        .map(|(context, ())| context)
    }

    /// Like [`Self::begin`] with an explicit set of allowed namespace states.
    /// Prefer the method's own states when admitting a public RPC.
    pub async fn begin_accepting_states(
        &self,
        headers: &HeaderMap,
        namespace_name: Option<&str>,
        action: Action,
        allowed: &'static [NamespaceState],
    ) -> EdgeResult<EdgeContext> {
        self.begin_with_worker_target(
            headers,
            namespace_name,
            action,
            false,
            None,
            allowed,
            || Ok(((), None)),
        )
        .await
        .map(|(context, ())| context)
    }

    /// Authenticate and perform the namespace/API preflight for a Worker RPC.
    ///
    /// Resource decoding and any broker/runtime effect must occur only after
    /// this succeeds. The returned claims are reused by
    /// [`Self::authorize_worker_target`], so signed credentials and STS
    /// requests are verified exactly once.
    pub async fn begin_worker_preflight(
        &self,
        headers: &HeaderMap,
        namespace_name: Option<&str>,
        action: Action,
        is_long_poll: bool,
    ) -> EdgeResult<EdgeContext> {
        self.worker_preflight(headers, namespace_name, action, is_long_poll, || {
            Ok(((), None))
        })
        .await
        .map(|(context, ())| context)
    }

    /// A supplied name is the authorization target even when its token is
    /// unreadable. Only an omitted name needs the token to find that target
    /// (service/frontend/fx.go:294-305 and
    /// common/rpc/interceptor/namespace_validator.go:111-155,233-257 @ v1.32.0).
    pub(crate) async fn begin_worker_reply<T>(
        &self,
        headers: &HeaderMap,
        namespace: &str,
        action: Action,
        decode: impl FnOnce() -> EdgeResult<T>,
        token_namespace_id: impl FnOnce(&T) -> EdgeResult<Option<NamespaceId>>,
    ) -> EdgeResult<(EdgeContext, String, T)> {
        if namespace.is_empty() {
            let token = decode()?;
            let id = token_namespace_id(&token)?;
            let (context, name) = self
                .begin_worker_with_task_token_backfill(headers, id, action)
                .await?;
            // Resolution by name must still identify the record used for backfill.
            validate_task_token_namespace(&context, id)?;
            Ok((context, name, token))
        } else {
            let (context, token) = self
                .worker_preflight(headers, Some(namespace), action, false, || {
                    let token = decode()?;
                    let id = token_namespace_id(&token)?;
                    Ok((token, id))
                })
                .await?;
            Ok((context, namespace.to_owned(), token))
        }
    }

    async fn worker_preflight<T>(
        &self,
        headers: &HeaderMap,
        namespace_name: Option<&str>,
        action: Action,
        is_long_poll: bool,
        decode: impl FnOnce() -> EdgeResult<(T, Option<NamespaceId>)>,
    ) -> EdgeResult<(EdgeContext, T)> {
        let operation = action.worker_operation().ok_or_else(|| {
            EdgeError::Internal("non-Worker API requested Worker preflight".to_owned())
        })?;
        self.begin_with_worker_target(
            headers,
            namespace_name,
            action,
            is_long_poll,
            Some(WorkerCallTarget {
                operation,
                target: WorkerTarget::Preflight,
            }),
            action.allowed_namespace_states(),
            decode,
        )
        .await
    }

    async fn begin_with_worker_target<T>(
        &self,
        headers: &HeaderMap,
        namespace_name: Option<&str>,
        action: Action,
        is_long_poll: bool,
        worker: Option<WorkerCallTarget<'_>>,
        allowed_states: &'static [NamespaceState],
        decode: impl FnOnce() -> EdgeResult<(T, Option<NamespaceId>)>,
    ) -> EdgeResult<(EdgeContext, T)> {
        let request_id = extract_or_generate(headers, self.request_ids.as_ref());
        // Even a caller with invalid credentials gets the length error.
        // Keep it out of authorization latency as well
        // (service/frontend/fx.go:294-297 @ v1.32.0).
        if let Some(name) = namespace_name {
            check_namespace_name_length(name)?;
        }

        let started = Instant::now();
        let claims = match self.authenticator.authenticate(headers).await {
            Ok(claims) => claims,
            Err(error) => {
                record_authorization_error(action.api_name(), "authenticate");
                record_authorization_duration(action.api_name(), "error", started.elapsed());
                return Err(error);
            }
        };

        // Keep lookup behind authorization so denied callers cannot probe
        // namespace existence (`service/frontend/fx.go:297-305` and
        // `common/authorization/interceptor.go:160-184,322-329 @ v1.32.0`).
        let authorization = match worker {
            Some(worker) => {
                self.authenticator
                    .authorize_worker(claims.as_ref(), action, namespace_name, worker)
                    .await
            }
            None => {
                self.authenticator
                    .authorize(claims.as_ref(), action, namespace_name)
                    .await
            }
        };
        let auth_principal = match authorization {
            Ok(principal) => principal,
            Err(error) => {
                if let Some(reason) =
                    scoped_worker_deny_reason(claims.as_ref(), namespace_name, worker)
                {
                    record_scoped_worker_authorization_denied(
                        action.api_name(),
                        reason.metric_label(),
                    );
                    log_scoped_worker_authorization_denied(claims.as_ref(), action, reason);
                }
                record_authorization_duration(action.api_name(), "denied", started.elapsed());
                return Err(error);
            }
        }
        .filter(|_| principal_propagation_enabled(self.principal_attribution));
        record_authorization_duration(action.api_name(), "allowed", started.elapsed());

        // Redirection resolves the name before state validation. Only local
        // namespace management calls reach the validator with an empty name
        // (common/rpc/interceptor/redirection.go:34-46,259-275,
        // common/namespace/nsregistry/registry.go:327-330 and
        // common/rpc/interceptor/namespace_validator.go:266-299,315-320 @ v1.32.0).
        if namespace_name == Some("")
            || (action == Action::RegisterNamespace && namespace_name.is_none())
        {
            let message = match action {
                Action::DescribeNamespace
                | Action::RegisterNamespace
                | Action::UpdateNamespace
                | Action::DeprecateNamespace
                | Action::DeleteNamespace => "Namespace not set on request.",
                _ => "Namespace is empty.",
            };
            return Err(EdgeError::BadRequest(message.into()));
        }

        // Registration creates the name. Describe and Delete load persistence
        // directly to include tombstones and to handle ID selectors.
        let namespace = match namespace_name {
            Some(name) if action != Action::RegisterNamespace => {
                check_namespace_lookup(name)?;
                if matches!(action, Action::DescribeNamespace | Action::DeleteNamespace) {
                    None
                } else {
                    Some(
                        self.namespaces
                            .get(name)
                            .await
                            .map_err(EdgeError::from)?
                            .ok_or_else(|| EdgeError::NamespaceNotFound(name.to_string()))?,
                    )
                }
            }
            _ => None,
        };
        // A missing name wins over unreadable bytes, but a token error
        // wins over an invalid state (service/frontend/fx.go:297-305 and
        // common/rpc/interceptor/namespace_validator.go:208-217,233-257 @ v1.32.0).
        let context = EdgeContext {
            request_id,
            claims,
            auth_principal,
            namespace,
            received_at: self.clock.now(),
            is_long_poll,
        };
        let (token, token_id) = decode()?;
        if let Some(ns) = &context.namespace {
            // A matching ID is already resolved. A different ID must
            // exist before it can be a mismatch, even when enforcement
            // is disabled (common/rpc/interceptor/namespace_validator.go:233-249,349-364 @ v1.32.0).
            if let Some(id) = token_id
                && id != ns.namespace_id
            {
                let id = id.0.to_string();
                self.namespaces
                    .get_by_id(&id)
                    .await?
                    .ok_or(EdgeError::NamespaceNotFound(id))?;
                validate_task_token_namespace(&context, token_id)?;
            }
            check_namespace_state(ns, allowed_states)?;
        }
        client_version::check_headers(headers, action)?;
        Ok((context, token))
    }

    /// Complete authorization against a normalized Worker resource.
    ///
    /// Callers must invoke this after preflight and before registering a
    /// waiter, claiming work, mutating a heartbeat/session registry, or
    /// resolving a task token against runtime state.
    pub async fn authorize_worker_target(
        &self,
        context: &EdgeContext,
        action: Action,
        target: WorkerTarget<'_>,
    ) -> EdgeResult<()> {
        let operation = action.worker_operation().ok_or_else(|| {
            EdgeError::Internal("non-Worker API requested Worker target authorization".to_owned())
        })?;
        self.authorize_worker_operation_target(context, action, operation, target)
            .await
    }

    /// Authorize one fixed Worker operation as part of an enclosing Worker RPC.
    ///
    /// Compound RPCs use this for nested Worker resources such as a shutdown
    /// heartbeat. `action` retains the outer API name for metrics and policy
    /// diagnostics while `operation` selects the fixed resource shape.
    pub(crate) async fn authorize_worker_operation_target(
        &self,
        context: &EdgeContext,
        action: Action,
        operation: WorkerOperation,
        target: WorkerTarget<'_>,
    ) -> EdgeResult<()> {
        let namespace_name = context
            .namespace
            .as_ref()
            .map(|namespace| namespace.name.as_str());
        self.authorize_worker_target_in_namespace(
            context,
            action,
            operation,
            namespace_name,
            target,
        )
        .await
    }

    /// Complete authorization for a Worker RPC whose only resource is the
    /// namespace the request names.
    ///
    /// `DescribeNamespace` contexts carry no resolved namespace because the
    /// handler performs its own lookup to observe deletion tombstones, so the
    /// request name is passed explicitly rather than read from the context.
    pub async fn authorize_worker_namespace_target(
        &self,
        context: &EdgeContext,
        action: Action,
        namespace_name: &str,
    ) -> EdgeResult<()> {
        let operation = action.worker_operation().ok_or_else(|| {
            EdgeError::Internal("non-Worker API requested Worker target authorization".to_owned())
        })?;
        self.authorize_worker_target_in_namespace(
            context,
            action,
            operation,
            Some(namespace_name),
            WorkerTarget::Namespace,
        )
        .await
    }

    async fn authorize_worker_target_in_namespace(
        &self,
        context: &EdgeContext,
        action: Action,
        operation: WorkerOperation,
        namespace_name: Option<&str>,
        target: WorkerTarget<'_>,
    ) -> EdgeResult<()> {
        if self
            .authenticator
            .worker_preflight_is_final(context.claims.as_ref())
        {
            return Ok(());
        }
        let worker = WorkerCallTarget { operation, target };
        let started = Instant::now();
        match self
            .authenticator
            .authorize_worker(context.claims.as_ref(), action, namespace_name, worker)
            .await
        {
            Ok(_) => {
                record_authorization_duration(action.api_name(), "allowed", started.elapsed());
                Ok(())
            }
            Err(error) => {
                let reason = scoped_worker_deny_reason(
                    context.claims.as_ref(),
                    namespace_name,
                    Some(worker),
                )
                .unwrap_or(WorkerScopeDenyReason::Operation);
                record_scoped_worker_authorization_denied(action.api_name(), reason.metric_label());
                log_scoped_worker_authorization_denied(context.claims.as_ref(), action, reason);
                record_authorization_duration(action.api_name(), "denied", started.elapsed());
                Err(error)
            }
        }
    }

    /// Authorize the empty request name before loading even a tombstone.
    /// A role for one namespace cannot grant access by ID, and a denial
    /// must reveal nothing about the ID (common/authorization/interceptor.go:160-171
    /// and common/authorization/default_authorizer.go:45-64 @ v1.32.0).
    pub async fn begin_describe_namespace_by_id(
        &self,
        headers: &HeaderMap,
        namespace_id: &str,
    ) -> EdgeResult<(EdgeContext, ResolvedNamespace)> {
        self.describe_namespace_by_id_in_view(headers, namespace_id, false)
            .await
    }

    /// The same admission for either store: a denied caller learns nothing
    /// from the choice, because neither store is read before the decision.
    pub(crate) async fn describe_namespace_by_id_in_view(
        &self,
        headers: &HeaderMap,
        namespace_id: &str,
        weak: bool,
    ) -> EdgeResult<(EdgeContext, ResolvedNamespace)> {
        let context = self
            .begin_worker_preflight(headers, None, Action::DescribeNamespace, false)
            .await?;
        let namespace = if weak {
            self.namespaces
                .cached_by_id(namespace_id)
                .await
                .map_err(EdgeError::from)?
        } else {
            self.namespaces
                .load_by_id(namespace_id)
                .await
                .map_err(EdgeError::from)?
        }
        .ok_or_else(|| EdgeError::NamespaceNotFound(namespace_id.to_owned()))?;
        Ok((context, namespace))
    }

    /// Back-fill an omitted request namespace from a decoded task token, then
    /// run normal authentication and authorization against the current name.
    ///
    /// Callers must decode the token before invoking this method. That preserves
    /// v1.31.0's empty-namespace precedence: malformed tokens fail before auth,
    /// while a stable ID resolves ahead of the authorization interceptor
    /// (`namespace_validator.go:104-148`, `service/frontend/fx.go:256-290 @
    /// v1.31.0`).
    pub async fn begin_with_task_token_backfill(
        &self,
        headers: &HeaderMap,
        token_namespace_id: Option<NamespaceId>,
        action: Action,
    ) -> EdgeResult<(EdgeContext, String)> {
        let Some(token_namespace_id) = token_namespace_id else {
            return self
                .begin(headers, None, action, false)
                .await
                .map(|context| (context, String::new()));
        };
        let namespace_id = token_namespace_id.0.to_string();
        let namespace = self
            .namespaces
            .get_by_id(&namespace_id)
            .await
            .map_err(EdgeError::from)?
            .ok_or(EdgeError::NamespaceNotFound(namespace_id))?;
        let current_name = namespace.name;
        let context = self
            .begin(headers, Some(&current_name), action, false)
            .await?;
        Ok((context, current_name))
    }

    /// Back-fill an omitted namespace, then perform Worker preflight admission.
    ///
    /// Token decoding remains the caller's responsibility so the empty-name
    /// validation precedence stays identical to
    /// [`Self::begin_with_task_token_backfill`]. The returned context is reused
    /// for exact provenance authorization without verifying credentials twice.
    pub async fn begin_worker_with_task_token_backfill(
        &self,
        headers: &HeaderMap,
        token_namespace_id: Option<NamespaceId>,
        action: Action,
    ) -> EdgeResult<(EdgeContext, String)> {
        let Some(token_namespace_id) = token_namespace_id else {
            return self
                .begin_worker_preflight(headers, None, action, false)
                .await
                .map(|context| (context, String::new()));
        };
        let namespace_id = token_namespace_id.0.to_string();
        let namespace = self
            .namespaces
            .get_by_id(&namespace_id)
            .await
            .map_err(EdgeError::from)?
            .ok_or(EdgeError::NamespaceNotFound(namespace_id))?;
        let current_name = namespace.name;
        let context = self
            .begin_worker_preflight(headers, Some(&current_name), action, false)
            .await?;
        Ok((context, current_name))
    }

    /// Re-authorize one target namespace using the caller admitted at `begin`.
    ///
    /// Cross-namespace workflow commands do not re-run authentication: the
    /// workflow-task completion has one caller, but each distinct target/API
    /// pair needs its own role decision (`interceptor.go:287-353 @ v1.31.0`).
    pub(crate) async fn authorize_existing_context(
        &self,
        context: &EdgeContext,
        action: Action,
        namespace_name: &str,
    ) -> EdgeResult<()> {
        let started = Instant::now();
        match self
            .authenticator
            .authorize(context.claims.as_ref(), action, Some(namespace_name))
            .await
        {
            Ok(_) => {
                record_authorization_duration(action.api_name(), "allowed", started.elapsed());
                Ok(())
            }
            Err(error) => {
                record_authorization_duration(action.api_name(), "denied", started.elapsed());
                Err(error)
            }
        }
    }
}

fn scoped_worker_deny_reason(
    claims: Option<&Claims>,
    namespace_name: Option<&str>,
    worker: Option<WorkerCallTarget<'_>>,
) -> Option<WorkerScopeDenyReason> {
    let claims = claims?;
    let scope = claims.worker_scope.as_ref()?;
    let worker = worker?;
    match scope.authorize(
        worker.operation,
        namespace_name.unwrap_or_default(),
        worker.target,
    ) {
        tokeira_auth::WorkerScopeDecision::Allow => None,
        tokeira_auth::WorkerScopeDecision::Deny(reason) => Some(reason),
    }
}

fn log_scoped_worker_authorization_denied(
    claims: Option<&Claims>,
    action: Action,
    reason: WorkerScopeDenyReason,
) {
    let Some(claims) = claims.filter(|claims| claims.worker_scope.is_some()) else {
        return;
    };
    // Subject is the only identity detail permitted by Requirement 11.6. Keep
    // resource coordinates and bearer material out of this event; the bounded
    // reason is sufficient for an operator to diagnose the policy dimension.
    tracing::warn!(
        subject = %claims.subject,
        api = action.api_name(),
        reason = reason.metric_label(),
        "scoped Worker authorization denied"
    );
}

/// Normalize a poll's complete wire target into the fixed authorization shape.
///
/// A false `scoped_versioned` deliberately erases any deprecated routing
/// coordinates. They remain available to ordinary compatibility routing, but
/// cannot prove authority for a scoped identity. Missing sticky `normal_name`
/// and partial modern versions normalize to empty exact coordinates, which a
/// valid non-empty [`tokeira_auth::WorkerScope`] necessarily rejects.
pub(crate) fn normalize_worker_poll_target<'a>(
    task_queue: &'a str,
    normal_task_queue: Option<&'a str>,
    is_sticky: bool,
    scoped_versioned: bool,
    deployment_name: Option<&'a str>,
    build_id: Option<&'a str>,
    task_class: WorkerTaskClass,
) -> WorkerTarget<'a> {
    let normal_task_queue = if is_sticky {
        normal_task_queue.unwrap_or_default()
    } else {
        task_queue
    };
    WorkerTarget::VersionedTask {
        normal_task_queue,
        task_class,
        deployment_name: scoped_versioned
            .then_some(deployment_name)
            .flatten()
            .unwrap_or_default(),
        build_id: scoped_versioned
            .then_some(build_id)
            .flatten()
            .unwrap_or_default(),
    }
}

/// Validate the decoded token namespace after a non-empty request namespace
/// has already passed authorization and namespace resolution.
pub(crate) fn validate_task_token_namespace(
    context: &EdgeContext,
    token_namespace_id: Option<NamespaceId>,
) -> EdgeResult<()> {
    if !token_namespace_enforcement_enabled() {
        return Ok(());
    }
    let Some(token_namespace_id) = token_namespace_id else {
        return Ok(());
    };
    let namespace = context.namespace.as_ref().ok_or_else(|| {
        EdgeError::Internal("namespace-scoped admission returned no namespace".to_owned())
    })?;
    if namespace.namespace_id != token_namespace_id {
        return Err(EdgeError::BadRequest(
            "Operation requested with a token from a different namespace.".to_owned(),
        ));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use proptest::prelude::*;
    use tokeira_auth::{
        AuthError, AuthzError, DefaultAuthorizer, Role, WorkerScope, WorkerScopeDecision,
    };

    use super::*;

    #[derive(Debug)]
    struct StaticMapper {
        claims: Claims,
    }

    #[async_trait]
    impl ClaimMapper for StaticMapper {
        async fn get_claims(&self, _token: &str, _extra: &str) -> Result<Claims, AuthError> {
            Ok(self.claims.clone())
        }
    }

    #[derive(Debug)]
    struct CountingMapper {
        claims: Claims,
        calls: Arc<AtomicUsize>,
    }

    #[async_trait]
    impl ClaimMapper for CountingMapper {
        async fn get_claims(&self, _token: &str, _extra: &str) -> Result<Claims, AuthError> {
            self.calls.fetch_add(1, Ordering::Relaxed);
            Ok(self.claims.clone())
        }
    }

    #[derive(Debug)]
    struct FailingMapper;

    #[async_trait]
    impl ClaimMapper for FailingMapper {
        async fn get_claims(&self, _token: &str, _extra: &str) -> Result<Claims, AuthError> {
            Err(AuthError::new("sensitive mapper diagnostic"))
        }
    }

    #[derive(Debug)]
    struct ReasonAuthorizer;

    impl Authorizer for ReasonAuthorizer {
        fn authorize(
            &self,
            _claims: Option<&Claims>,
            _target: &CallTarget<'_>,
        ) -> Result<AuthzDecision, AuthzError> {
            Ok(AuthzDecision::Deny {
                reason: Some("namespace policy".to_owned()),
            })
        }
    }

    #[derive(Debug)]
    struct FailingAuthorizer;

    impl Authorizer for FailingAuthorizer {
        fn authorize(
            &self,
            _claims: Option<&Claims>,
            _target: &CallTarget<'_>,
        ) -> Result<AuthzDecision, AuthzError> {
            Err(AuthzError::new("policy backend unavailable"))
        }
    }

    #[test]
    fn classifications_match_v1_31_non_negotiable_rows() {
        for action in [
            Action::CreateNexusEndpoint,
            Action::UpdateNexusEndpoint,
            Action::DeleteNexusEndpoint,
            Action::GetNexusEndpoint,
            Action::ListNexusEndpoints,
        ] {
            assert_eq!(
                action.classification(),
                CallClassification {
                    scope: Scope::Cluster,
                    access: Access::Admin,
                }
            );
        }
        assert_eq!(
            Action::ListSearchAttributes.classification(),
            CallClassification {
                scope: Scope::Namespace,
                access: Access::ReadOnly,
            }
        );
        for action in [
            Action::RegisterNamespace,
            Action::UpdateNamespace,
            Action::DeleteNamespace,
        ] {
            assert_eq!(
                action.classification(),
                CallClassification {
                    scope: Scope::Namespace,
                    access: Access::Admin,
                }
            );
        }
        for action in [
            Action::PollWorkflowTaskQueue,
            Action::PollActivityTaskQueue,
            Action::PollNexusTaskQueue,
        ] {
            assert_eq!(action.classification().access, Access::Write);
        }
        assert_eq!(
            Action::PollActivityExecution.classification().access,
            Access::ReadOnly
        );
        assert_eq!(
            Action::DescribeMutableState.classification(),
            CallClassification {
                scope: Scope::Cluster,
                access: Access::Admin,
            }
        );
    }

    /// `common/api/metadata.go:92-106,116-120,126,133-145,148-149,162-184,189-191 @ v1.32.0`.
    const NAMESPACE_STORE_ACTIONS: [(Action, &str, Access); 54] = [
        (
            Action::ListOpenWorkflowExecutions,
            "ListOpenWorkflowExecutions",
            Access::ReadOnly,
        ),
        (
            Action::ListClosedWorkflowExecutions,
            "ListClosedWorkflowExecutions",
            Access::ReadOnly,
        ),
        (
            Action::ListArchivedWorkflowExecutions,
            "ListArchivedWorkflowExecutions",
            Access::ReadOnly,
        ),
        (
            Action::ScanWorkflowExecutions,
            "ScanWorkflowExecutions",
            Access::ReadOnly,
        ),
        (
            Action::DescribeWorkflowRule,
            "DescribeWorkflowRule",
            Access::ReadOnly,
        ),
        (
            Action::ListWorkflowRules,
            "ListWorkflowRules",
            Access::ReadOnly,
        ),
        (
            Action::GetWorkerBuildIdCompatibility,
            "GetWorkerBuildIdCompatibility",
            Access::ReadOnly,
        ),
        (
            Action::GetWorkerVersioningRules,
            "GetWorkerVersioningRules",
            Access::ReadOnly,
        ),
        (
            Action::GetWorkerTaskReachability,
            "GetWorkerTaskReachability",
            Access::ReadOnly,
        ),
        (
            Action::DescribeDeployment,
            "DescribeDeployment",
            Access::ReadOnly,
        ),
        (Action::ListDeployments, "ListDeployments", Access::ReadOnly),
        (
            Action::GetDeploymentReachability,
            "GetDeploymentReachability",
            Access::ReadOnly,
        ),
        (
            Action::GetCurrentDeployment,
            "GetCurrentDeployment",
            Access::ReadOnly,
        ),
        (
            Action::CreateWorkflowRule,
            "CreateWorkflowRule",
            Access::Write,
        ),
        (
            Action::DeleteWorkflowRule,
            "DeleteWorkflowRule",
            Access::Write,
        ),
        (
            Action::TriggerWorkflowRule,
            "TriggerWorkflowRule",
            Access::Write,
        ),
        (
            Action::UpdateWorkerBuildIdCompatibility,
            "UpdateWorkerBuildIdCompatibility",
            Access::Write,
        ),
        (
            Action::UpdateWorkerVersioningRules,
            "UpdateWorkerVersioningRules",
            Access::Write,
        ),
        (
            Action::SetCurrentDeployment,
            "SetCurrentDeployment",
            Access::Write,
        ),
        (
            Action::StartNexusOperationExecution,
            "StartNexusOperationExecution",
            Access::Write,
        ),
        (
            Action::DescribeNexusOperationExecution,
            "DescribeNexusOperationExecution",
            Access::ReadOnly,
        ),
        (
            Action::PollNexusOperationExecution,
            "PollNexusOperationExecution",
            Access::ReadOnly,
        ),
        (
            Action::ListNexusOperationExecutions,
            "ListNexusOperationExecutions",
            Access::ReadOnly,
        ),
        (
            Action::CountNexusOperationExecutions,
            "CountNexusOperationExecutions",
            Access::ReadOnly,
        ),
        (
            Action::RequestCancelNexusOperationExecution,
            "RequestCancelNexusOperationExecution",
            Access::Write,
        ),
        (
            Action::TerminateNexusOperationExecution,
            "TerminateNexusOperationExecution",
            Access::Write,
        ),
        (
            Action::DeleteNexusOperationExecution,
            "DeleteNexusOperationExecution",
            Access::Write,
        ),
        (
            Action::FetchWorkerConfig,
            "FetchWorkerConfig",
            Access::ReadOnly,
        ),
        (
            Action::UpdateWorkerConfig,
            "UpdateWorkerConfig",
            Access::Write,
        ),
        (
            Action::ExecuteMultiOperation,
            "ExecuteMultiOperation",
            Access::Write,
        ),
        (
            Action::StartBatchOperation,
            "StartBatchOperation",
            Access::Write,
        ),
        (
            Action::PollWorkflowExecutionTimeSkipping,
            "PollWorkflowExecutionTimeSkipping",
            Access::ReadOnly,
        ),
        (Action::CreateSchedule, "CreateSchedule", Access::Write),
        (
            Action::DescribeSchedule,
            "DescribeSchedule",
            Access::ReadOnly,
        ),
        (Action::UpdateSchedule, "UpdateSchedule", Access::Write),
        (Action::PatchSchedule, "PatchSchedule", Access::Write),
        (
            Action::ListScheduleMatchingTimes,
            "ListScheduleMatchingTimes",
            Access::ReadOnly,
        ),
        (Action::DeleteSchedule, "DeleteSchedule", Access::Write),
        (Action::ListSchedules, "ListSchedules", Access::ReadOnly),
        (Action::CountSchedules, "CountSchedules", Access::ReadOnly),
        (
            Action::DescribeWorkerDeploymentVersion,
            "DescribeWorkerDeploymentVersion",
            Access::ReadOnly,
        ),
        (
            Action::SetWorkerDeploymentCurrentVersion,
            "SetWorkerDeploymentCurrentVersion",
            Access::Write,
        ),
        (
            Action::DescribeWorkerDeployment,
            "DescribeWorkerDeployment",
            Access::ReadOnly,
        ),
        (
            Action::DeleteWorkerDeployment,
            "DeleteWorkerDeployment",
            Access::Write,
        ),
        (
            Action::DeleteWorkerDeploymentVersion,
            "DeleteWorkerDeploymentVersion",
            Access::Write,
        ),
        (
            Action::SetWorkerDeploymentRampingVersion,
            "SetWorkerDeploymentRampingVersion",
            Access::Write,
        ),
        (
            Action::ListWorkerDeployments,
            "ListWorkerDeployments",
            Access::ReadOnly,
        ),
        (
            Action::CreateWorkerDeployment,
            "CreateWorkerDeployment",
            Access::Write,
        ),
        (
            Action::CreateWorkerDeploymentVersion,
            "CreateWorkerDeploymentVersion",
            Access::Write,
        ),
        (
            Action::UpdateWorkerDeploymentVersionComputeConfig,
            "UpdateWorkerDeploymentVersionComputeConfig",
            Access::Write,
        ),
        (
            Action::ValidateWorkerDeploymentVersionComputeConfig,
            "ValidateWorkerDeploymentVersionComputeConfig",
            Access::ReadOnly,
        ),
        (
            Action::UpdateWorkerDeploymentVersionMetadata,
            "UpdateWorkerDeploymentVersionMetadata",
            Access::Write,
        ),
        (
            Action::SetWorkerDeploymentManager,
            "SetWorkerDeploymentManager",
            Access::Write,
        ),
        (
            Action::UpdateTaskQueueConfig,
            "UpdateTaskQueueConfig",
            Access::Write,
        ),
    ];

    #[test]
    fn namespace_store_actions_carry_their_own_upstream_names() {
        for (action, method, access) in NAMESPACE_STORE_ACTIONS {
            assert_eq!(
                action.api_name(),
                format!("/temporal.api.workflowservice.v1.WorkflowService/{method}"),
                "{action:?}"
            );
            assert_eq!(
                action.classification(),
                CallClassification {
                    scope: Scope::Namespace,
                    access,
                },
                "{action:?}"
            );
            assert_eq!(action.worker_operation(), None, "{action:?}");
            assert_eq!(
                action.allowed_namespace_states(),
                NAMESPACE_STATES_DEFAULT,
                "{action:?}"
            );
        }
    }

    #[test]
    fn action_api_names_are_exact_public_paths() {
        assert_eq!(
            Action::GetNexusEndpoint.api_name(),
            "/temporal.api.operatorservice.v1.OperatorService/GetNexusEndpoint"
        );
        assert_eq!(
            Action::PollWorkflowExecutionUpdate.api_name(),
            "/temporal.api.workflowservice.v1.WorkflowService/PollWorkflowExecutionUpdate"
        );
        assert_eq!(
            Action::DescribeMutableState.api_name(),
            "/temporal.server.api.adminservice.v1.AdminService/DescribeMutableState"
        );
    }

    #[test]
    fn fixed_worker_action_mapping_excludes_activity_by_id_aliases() {
        assert_eq!(
            Action::RespondActivityTaskCompleted.worker_operation(),
            Some(WorkerOperation::RespondActivityTaskCompleted)
        );
        for action in [
            Action::RespondActivityTaskCompletedById,
            Action::RespondActivityTaskFailedById,
            Action::RespondActivityTaskCanceledById,
            Action::RecordActivityTaskHeartbeatById,
        ] {
            assert_eq!(action.worker_operation(), None);
            assert_eq!(action.classification().access, Access::Write);
        }
    }

    #[test]
    fn fixed_worker_action_mapping_is_exhaustive() {
        assert_eq!(
            Action::ALL.len(),
            Action::HealthRead as usize + 1,
            "Action::ALL must include every action exactly once"
        );
        for action in Action::ALL {
            let expected = matches!(
                action,
                Action::PollWorkflowTaskQueue
                    | Action::RespondWorkflowTaskCompleted
                    | Action::RespondWorkflowTaskFailed
                    | Action::RespondQueryTaskCompleted
                    | Action::PollActivityTaskQueue
                    | Action::RespondActivityTaskCompleted
                    | Action::RespondActivityTaskFailed
                    | Action::RespondActivityTaskCanceled
                    | Action::PollNexusTaskQueue
                    | Action::RespondNexusTaskCompleted
                    | Action::RespondNexusTaskFailed
                    | Action::RecordActivityTaskHeartbeat
                    | Action::RecordWorkerHeartbeat
                    | Action::ShutdownWorker
                    | Action::DescribeTaskQueue
                    | Action::DescribeNamespace
            );
            assert_eq!(
                action.worker_operation().is_some(),
                expected,
                "unexpected scoped Worker mapping for {action:?}"
            );
        }
        for denied in [
            Action::TriggerWorkflowRule,
            Action::GetWorkerTaskReachability,
            Action::SetCurrentDeployment,
            Action::ResetStickyTaskQueue,
            Action::ListWorkers,
            Action::CountWorkers,
            Action::DescribeWorker,
            Action::RespondActivityTaskCompletedById,
            Action::StartActivityExecution,
            Action::ListNamespaces,
            Action::UpdateNamespace,
            Action::DeleteNamespace,
        ] {
            assert_eq!(denied.worker_operation(), None);
        }
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(100))]

        #[test]
        fn property_poll_target_normalization(
            namespace_matches in any::<bool>(),
            queue_matches in any::<bool>(),
            sticky in any::<bool>(),
            sticky_normal_present in any::<bool>(),
            version_case in 0_u8..4,
            deployment_matches in any::<bool>(),
            build_matches in any::<bool>(),
        ) {
            // Feature: scoped-worker-authorization, Property 5: Poll-target normalization
            let scope = WorkerScope::try_new(
                "payments".to_owned(),
                vec!["payments-queue".to_owned()],
                "payments-deployment".to_owned(),
                "build-a".to_owned(),
            )
            .expect("fixed valid scope");
            let namespace = if namespace_matches { "payments" } else { "other" };
            let selected_queue = if queue_matches {
                "payments-queue"
            } else {
                "other-queue"
            };
            let task_queue = if sticky { "sticky-cache" } else { selected_queue };
            let normal_task_queue = (sticky && sticky_normal_present).then_some(selected_queue);
            let scoped_versioned = version_case == 0 || version_case == 1;
            let deployment = match version_case {
                0 => Some(if deployment_matches {
                    "payments-deployment"
                } else {
                    "other-deployment"
                }),
                1 => None,
                2 => Some("payments-deployment"), // deprecated-only coordinates
                _ => None,
            };
            let build_id = match version_case {
                0 => Some(if build_matches { "build-a" } else { "build-b" }),
                1 => Some("build-a"), // partial modern options
                2 => Some("build-a"),
                _ => None,
            };
            let target = normalize_worker_poll_target(
                task_queue,
                normal_task_queue,
                sticky,
                scoped_versioned,
                deployment,
                build_id,
                WorkerTaskClass::Workflow,
            );

            let actual = scope.authorize(
                WorkerOperation::PollWorkflowTaskQueue,
                namespace,
                target,
            );
            let expected = namespace_matches
                && queue_matches
                && (!sticky || sticky_normal_present)
                && version_case == 0
                && deployment_matches
                && build_matches;
            prop_assert_eq!(actual == WorkerScopeDecision::Allow, expected);
        }

        #[test]
        fn property_scoped_denial_classification_is_bounded_and_secret_free(
            reason_index in 0_usize..8,
            secret in "[A-Za-z0-9]{8,64}",
        ) {
            // Feature: scoped-worker-authorization, Property 13: Bounded denial classification
            //
            // The sensitive value is prefixed so it is distinctive by
            // construction: the labels below are fixed identifiers, and an
            // unconstrained 1..64-char generator could (rarely) produce one
            // of their substrings — a flaky false positive, not a leak. A
            // real leak embeds the caller's value verbatim and is still
            // caught.
            let sensitive = format!("sk-{secret}");
            let reasons = [
                WorkerScopeDenyReason::Operation,
                WorkerScopeDenyReason::Namespace,
                WorkerScopeDenyReason::Queue,
                WorkerScopeDenyReason::Version,
                WorkerScopeDenyReason::TaskOrigin,
                WorkerScopeDenyReason::Heartbeat,
                WorkerScopeDenyReason::WorkerSession,
                WorkerScopeDenyReason::AmbiguousMapping,
            ];
            let label = reasons[reason_index].metric_label();
            prop_assert!(matches!(
                label,
                "operation"
                    | "namespace"
                    | "queue"
                    | "version"
                    | "task_origin"
                    | "heartbeat"
                    | "worker_session"
                    | "ambiguous_mapping"
            ));
            prop_assert!(!label.contains(&sensitive));
            let public = PolicyAuthenticator::denied(None).to_string();
            prop_assert_eq!(public.as_str(), "Request unauthorized.");
            prop_assert!(!public.contains(&sensitive));
        }
    }

    #[cfg(not(feature = "conformance"))]
    #[test]
    fn production_auth_gates_equal_their_static_defaults() {
        // Feature: authorization-foundation, Property 7: a production build
        // has no mutable override surface and evaluates only the configured or
        // v1.31.0-pinned fallback (Requirement 9.2-9.3).
        assert!(principal_propagation_enabled(true));
        assert!(!principal_propagation_enabled(false));
        assert!(authorizer_errors_exposed(true));
        assert!(!authorizer_errors_exposed(false));
        assert!(token_namespace_enforcement_enabled());
        assert!(!cross_namespace_commands_enabled());
    }

    #[tokio::test]
    async fn authorization_denies_before_namespace_existence_is_resolved() {
        let namespaces = Arc::new(crate::namespace_cache::InMemoryNamespaceCache::new());
        let authenticator = Arc::new(PolicyAuthenticator::new(
            Arc::new(StaticMapper {
                claims: Claims::default(),
            }),
            Arc::new(DefaultAuthorizer),
            false,
        ));
        let edge = EdgeInterceptors::configured(namespaces, authenticator, false);
        let error = edge
            .begin(
                &HeaderMap::new(),
                Some("private"),
                Action::StartWorkflowExecution,
                false,
            )
            .await
            .expect_err("role-less caller must be denied");
        assert!(matches!(error, EdgeError::PermissionDenied { .. }));
    }

    #[tokio::test]
    async fn worker_reply_skips_decoder_on_denial_or_excessive_name_length() {
        let long = "x".repeat(crate::namespace_cache::MAX_NAMESPACE_NAME_LENGTH + 1);
        for (namespace, allowed) in [
            ("private", false),
            ("private\0", false),
            (long.as_str(), true),
        ] {
            let edge = EdgeInterceptors::configured(
                Arc::new(crate::namespace_cache::InMemoryNamespaceCache::new()),
                Arc::new(PolicyAuthenticator::new(
                    Arc::new(StaticMapper {
                        claims: Claims {
                            system: if allowed {
                                Role::ADMIN
                            } else {
                                Role::default()
                            },
                            ..Default::default()
                        },
                    }),
                    Arc::new(DefaultAuthorizer),
                    false,
                )),
                false,
            );
            let error = edge
                .begin_worker_reply::<()>(
                    &HeaderMap::new(),
                    namespace,
                    Action::RespondActivityTaskCompleted,
                    || panic!("the decoder must not see these bytes"),
                    |_| unreachable!(),
                )
                .await
                .unwrap_err();
            if allowed {
                assert!(
                    matches!(error, EdgeError::BadRequest(message) if message == "Namespace length exceeds limit.")
                );
            } else {
                assert!(matches!(error, EdgeError::PermissionDenied { .. }));
            }
        }
    }

    #[tokio::test]
    async fn namespace_lookup_runs_after_an_allow_decision() {
        let namespaces = Arc::new(crate::namespace_cache::InMemoryNamespaceCache::new());
        let authenticator = Arc::new(PolicyAuthenticator::new(
            Arc::new(StaticMapper {
                claims: Claims {
                    system: Role::ADMIN,
                    ..Default::default()
                },
            }),
            Arc::new(DefaultAuthorizer),
            false,
        ));
        let edge = EdgeInterceptors::configured(namespaces, authenticator, false);
        let error = edge
            .begin(
                &HeaderMap::new(),
                Some("missing"),
                Action::StartWorkflowExecution,
                false,
            )
            .await
            .expect_err("allowed caller reaches lookup");
        assert!(matches!(error, EdgeError::NamespaceNotFound(namespace) if namespace == "missing"));
        for action in [
            Action::DescribeWorkflowExecution,
            Action::DescribeNamespace,
            Action::DeleteNamespace,
        ] {
            let error = edge
                .begin(&HeaderMap::new(), Some("ns\0"), action, false)
                .await
                .unwrap_err();
            assert!(
                matches!(error, EdgeError::NamespaceNotFound(namespace) if namespace == "ns\0")
            );
        }
    }

    #[tokio::test]
    async fn worker_preflight_and_final_target_reuse_one_authentication() {
        let namespace_id = NamespaceId::new();
        let namespaces = Arc::new(crate::namespace_cache::InMemoryNamespaceCache::new());
        namespaces
            .insert(ResolvedNamespace {
                namespace_id,
                ..ResolvedNamespace::active("payments")
            })
            .await
            .expect("insert namespace");
        let calls = Arc::new(AtomicUsize::new(0));
        let authenticator = Arc::new(PolicyAuthenticator::new(
            Arc::new(CountingMapper {
                claims: Claims {
                    subject: "worker-a".to_owned(),
                    auth_type: "jwt".to_owned(),
                    worker_scope: Some(
                        WorkerScope::try_new(
                            "payments".to_owned(),
                            vec!["payments-queue".to_owned()],
                            "payments-deployment".to_owned(),
                            "build-a".to_owned(),
                        )
                        .expect("scope"),
                    ),
                    ..Claims::default()
                },
                calls: calls.clone(),
            }),
            Arc::new(DefaultAuthorizer),
            false,
        ));
        let edge = EdgeInterceptors::configured(namespaces, authenticator, false);

        let context = edge
            .begin_worker_preflight(
                &HeaderMap::new(),
                Some("payments"),
                Action::PollWorkflowTaskQueue,
                true,
            )
            .await
            .expect("preflight");
        edge.authorize_worker_target(
            &context,
            Action::PollWorkflowTaskQueue,
            WorkerTarget::VersionedTask {
                normal_task_queue: "payments-queue",
                task_class: WorkerTaskClass::Workflow,
                deployment_name: "payments-deployment",
                build_id: "build-a",
            },
        )
        .await
        .expect("final target");

        assert_eq!(calls.load(Ordering::Relaxed), 1);
    }

    #[tokio::test]
    async fn task_token_backfill_authorizes_the_current_namespace_name() {
        let namespace_id = NamespaceId::new();
        let namespaces = Arc::new(crate::namespace_cache::InMemoryNamespaceCache::new());
        namespaces
            .insert(ResolvedNamespace {
                namespace_id,
                ..ResolvedNamespace::active("payments")
            })
            .await
            .expect("insert namespace");
        let authenticator = Arc::new(PolicyAuthenticator::new(
            Arc::new(StaticMapper {
                claims: Claims {
                    namespaces: [("payments".to_owned(), Role::WRITER)]
                        .into_iter()
                        .collect(),
                    ..Default::default()
                },
            }),
            Arc::new(DefaultAuthorizer),
            false,
        ));
        let edge = EdgeInterceptors::configured(namespaces, authenticator, false);

        let (context, effective_name) = edge
            .begin_with_task_token_backfill(
                &HeaderMap::new(),
                Some(namespace_id),
                Action::RespondActivityTaskCompleted,
            )
            .await
            .expect("back-filled namespace authorizes");

        assert_eq!(effective_name, "payments");
        assert_eq!(context.namespace.expect("resolved").name, "payments");
    }

    #[tokio::test]
    async fn task_token_mismatch_is_checked_after_explicit_namespace_authorization() {
        let request_namespace_id = NamespaceId::new();
        let token_namespace_id = NamespaceId::new();
        let namespaces = Arc::new(crate::namespace_cache::InMemoryNamespaceCache::new());
        namespaces
            .insert(ResolvedNamespace {
                namespace_id: request_namespace_id,
                ..ResolvedNamespace::active("payments")
            })
            .await
            .expect("insert namespace");
        let authenticator = Arc::new(PolicyAuthenticator::new(
            Arc::new(StaticMapper {
                claims: Claims {
                    namespaces: [("payments".to_owned(), Role::WRITER)]
                        .into_iter()
                        .collect(),
                    ..Default::default()
                },
            }),
            Arc::new(DefaultAuthorizer),
            false,
        ));
        let edge = EdgeInterceptors::configured(namespaces, authenticator, false);
        let context = edge
            .begin(
                &HeaderMap::new(),
                Some("payments"),
                Action::RespondActivityTaskCompleted,
                false,
            )
            .await
            .expect("explicit namespace authorizes");

        let error = validate_task_token_namespace(&context, Some(token_namespace_id))
            .expect_err("mismatch must reject");
        assert!(
            matches!(error, EdgeError::BadRequest(message) if message == "Operation requested with a token from a different namespace.")
        );
    }

    #[tokio::test]
    async fn authorizer_errors_are_exposed_only_when_configured() {
        for (expose, expected) in [
            (false, "Request unauthorized."),
            (true, "policy backend unavailable"),
        ] {
            let namespaces = Arc::new(crate::namespace_cache::InMemoryNamespaceCache::new());
            let authenticator = Arc::new(PolicyAuthenticator::new(
                Arc::new(StaticMapper {
                    claims: Claims::default(),
                }),
                Arc::new(FailingAuthorizer),
                expose,
            ));
            let edge = EdgeInterceptors::configured(namespaces, authenticator, false);
            let error = edge
                .begin(&HeaderMap::new(), None, Action::GetClusterInfo, false)
                .await
                .expect_err("authorizer failure");
            assert_eq!(error.to_string(), expected);
        }
    }

    #[tokio::test]
    async fn claim_mapper_errors_are_never_exposed() {
        for expose in [false, true] {
            let authenticator = PolicyAuthenticator::new(
                Arc::new(FailingMapper),
                Arc::new(DefaultAuthorizer),
                expose,
            );
            let error = authenticator
                .authenticate(&HeaderMap::new())
                .await
                .expect_err("claim mapper failure");
            let EdgeError::PermissionDenied { message, reason } = error else {
                panic!("claim mapper failure must be permission denied");
            };
            assert_eq!(message, "Request unauthorized.");
            assert_eq!(reason, None);
        }
    }

    #[tokio::test]
    async fn authorizer_denial_preserves_only_the_typed_reason() {
        let authenticator = PolicyAuthenticator::new(
            Arc::new(StaticMapper {
                claims: Claims::default(),
            }),
            Arc::new(ReasonAuthorizer),
            true,
        );
        let claims = authenticator
            .authenticate(&HeaderMap::new())
            .await
            .expect("claims");
        let error = authenticator
            .authorize(claims.as_ref(), Action::GetClusterInfo, None)
            .await
            .expect_err("intentional denial");
        let EdgeError::PermissionDenied { message, reason } = error else {
            panic!("authorizer denial must be permission denied");
        };
        assert_eq!(message, "Request unauthorized.");
        assert_eq!(reason.as_deref(), Some("namespace policy"));
    }

    #[tokio::test]
    async fn anonymous_get_system_info_is_allowed_under_enforcement() {
        let namespaces = Arc::new(crate::namespace_cache::InMemoryNamespaceCache::new());
        let authenticator = Arc::new(PolicyAuthenticator::new(
            Arc::new(StaticMapper {
                claims: Claims::default(),
            }),
            Arc::new(DefaultAuthorizer),
            false,
        ));
        let edge = EdgeInterceptors::configured(namespaces, authenticator, false);
        for action in [Action::GetSystemInfo, Action::HealthRead] {
            edge.begin(&HeaderMap::new(), None, action, false)
                .await
                .expect("v1.31 health API is allowed before role checks");
        }
    }

    /// The namespace state check follows v1.31.0's per-call table for every call
    /// admitted with a namespace name
    /// (`common/rpc/interceptor/namespace_validator.go:41-56, 252-283, 359-379
    /// @ v1.31.0`).
    #[tokio::test]
    async fn begin_checks_the_namespace_state_each_call_accepts() {
        let namespaces = Arc::new(crate::namespace_cache::InMemoryNamespaceCache::new());
        let states = [
            ("registered", NamespaceState::Registered),
            ("deprecated", NamespaceState::Deprecated),
            ("deleted", NamespaceState::Deleted),
        ];
        for (name, state) in states {
            namespaces
                .insert(ResolvedNamespace {
                    state,
                    ..ResolvedNamespace::active(name)
                })
                .await
                .expect("seed namespace");
        }
        let edge = EdgeInterceptors::permissive(namespaces);

        for action in Action::ALL.iter().copied() {
            let allowed: &[NamespaceState] = match action {
                Action::RegisterNamespace | Action::DescribeNamespace | Action::DeleteNamespace => {
                    &[
                        NamespaceState::Registered,
                        NamespaceState::Deprecated,
                        NamespaceState::Deleted,
                    ]
                }
                Action::StartWorkflowExecution | Action::SignalWithStartWorkflowExecution => {
                    &[NamespaceState::Registered]
                }
                _ => &[NamespaceState::Registered, NamespaceState::Deprecated],
            };
            for (name, state) in states {
                let outcome = edge
                    .begin(&HeaderMap::new(), Some(name), action, false)
                    .await;
                if allowed.contains(&state) {
                    assert!(outcome.is_ok(), "{action:?} accepts a {state:?} namespace");
                    continue;
                }
                let error = outcome.expect_err("the state refuses the call");
                let EdgeError::NamespaceInvalidState {
                    namespace,
                    state: reported,
                    allowed: reported_allowed,
                } = &error
                else {
                    panic!("{action:?} on a {state:?} namespace: {error:?}");
                };
                assert_eq!(namespace, name);
                assert_eq!(*reported, state);
                assert_eq!(*reported_allowed, allowed, "{action:?}");
            }
        }

        // The messages name the state and the allowed states, joined with " or ".
        let start = edge
            .begin(
                &HeaderMap::new(),
                Some("deprecated"),
                Action::StartWorkflowExecution,
                false,
            )
            .await
            .expect_err("a deprecated namespace starts nothing");
        assert_eq!(
            start.to_string(),
            "Namespace has invalid state: Deprecated. Must be Registered."
        );
        let update = edge
            .begin(
                &HeaderMap::new(),
                Some("deleted"),
                Action::UpdateNamespace,
                false,
            )
            .await
            .expect_err("a deleted namespace takes no update");
        assert_eq!(
            update.to_string(),
            "Namespace has invalid state: Deleted. Must be Registered or Deprecated."
        );

        edge.begin(
            &HeaderMap::new(),
            Some("deprecated"),
            Action::ExecuteMultiOperation,
            false,
        )
        .await
        .expect("the composition accepts a deprecated namespace");
    }

    /// A task token's namespace is resolved by ID and then checked like the
    /// request's (`common/rpc/interceptor/namespace_validator.go:226-250 @ v1.31.0`).
    #[tokio::test]
    async fn task_token_backfill_checks_the_namespace_state() {
        let namespaces = Arc::new(crate::namespace_cache::InMemoryNamespaceCache::new());
        let deprecated = ResolvedNamespace {
            state: NamespaceState::Deprecated,
            ..ResolvedNamespace::active("deprecated")
        };
        let deleted = ResolvedNamespace {
            state: NamespaceState::Deleted,
            ..ResolvedNamespace::active("deleted")
        };
        for namespace in [deprecated.clone(), deleted.clone()] {
            namespaces.insert(namespace).await.expect("seed namespace");
        }
        let edge = EdgeInterceptors::permissive(namespaces);

        let (_, name) = edge
            .begin_with_task_token_backfill(
                &HeaderMap::new(),
                Some(deprecated.namespace_id),
                Action::RespondActivityTaskCompleted,
            )
            .await
            .expect("a deprecated namespace still takes task responses");
        assert_eq!(name, "deprecated");

        let error = edge
            .begin_with_task_token_backfill(
                &HeaderMap::new(),
                Some(deleted.namespace_id),
                Action::RespondActivityTaskCompleted,
            )
            .await
            .expect_err("a deleted namespace refuses task responses");
        assert_eq!(
            error.to_string(),
            "Namespace has invalid state: Deleted. Must be Registered or Deprecated."
        );
    }

    #[tokio::test]
    async fn begin_covers_chasm_and_admin_public_surfaces() {
        let namespaces = Arc::new(crate::namespace_cache::InMemoryNamespaceCache::new());
        let authenticator = Arc::new(PolicyAuthenticator::new(
            Arc::new(StaticMapper {
                claims: Claims::default(),
            }),
            Arc::new(DefaultAuthorizer),
            false,
        ));
        let edge = EdgeInterceptors::configured(namespaces, authenticator, false);

        for action in [
            Action::StartActivityExecution,
            Action::DescribeActivityExecution,
            Action::PollActivityExecution,
            Action::RequestCancelActivityExecution,
            Action::TerminateActivityExecution,
            Action::DeleteActivityExecution,
            Action::DescribeMutableState,
        ] {
            let namespace = (!matches!(action, Action::DescribeMutableState)).then_some("private");
            let error = edge
                .begin(&HeaderMap::new(), namespace, action, false)
                .await
                .expect_err("role-less caller must not bypass begin");
            assert_eq!(error.to_string(), "Request unauthorized.");
        }
    }

    #[tokio::test]
    async fn attribution_uses_only_authorizer_principal_and_honors_gate() {
        // Feature: authorization-foundation, Property 11: client-controlled
        // principal-looking metadata cannot influence the durable stamp. The
        // only source is the server-side authorizer decision (Requirements
        // 7.1, 7.3, 7.4, 7.6).
        let namespaces = Arc::new(crate::namespace_cache::InMemoryNamespaceCache::new());
        let authenticator = Arc::new(PolicyAuthenticator::new(
            Arc::new(StaticMapper {
                claims: Claims {
                    subject: String::new(),
                    auth_type: "jwt".into(),
                    system: Role::ADMIN,
                    ..Default::default()
                },
            }),
            Arc::new(DefaultAuthorizer),
            false,
        ));
        let mut headers = HeaderMap::new();
        headers.insert(
            "temporal-principal-type",
            http::HeaderValue::from_static("spoofed-type"),
        );
        headers.insert(
            "temporal-principal-name",
            http::HeaderValue::from_static("spoofed-name"),
        );

        let attributed =
            EdgeInterceptors::configured(namespaces.clone(), authenticator.clone(), true)
                .begin(&headers, None, Action::GetClusterInfo, false)
                .await
                .expect("admin caller authorizes");
        assert_eq!(
            attributed.event_principal(),
            Some(EventPrincipal {
                principal_type: "jwt".into(),
                name: String::new(),
            })
        );

        let propagation_off = EdgeInterceptors::configured(namespaces, authenticator, false)
            .begin(&headers, None, Action::GetClusterInfo, false)
            .await
            .expect("authorization remains active with attribution off");
        assert_eq!(propagation_off.event_principal(), None);
    }

    #[tokio::test]
    async fn cross_namespace_reauthorization_uses_original_claims_for_target() {
        let namespaces = Arc::new(crate::namespace_cache::InMemoryNamespaceCache::new());
        namespaces
            .insert(ResolvedNamespace::active("source"))
            .await
            .expect("insert source namespace");
        let authenticator = Arc::new(PolicyAuthenticator::new(
            Arc::new(StaticMapper {
                claims: Claims {
                    namespaces: [("source".to_owned(), Role::WRITER)].into_iter().collect(),
                    ..Default::default()
                },
            }),
            Arc::new(DefaultAuthorizer),
            false,
        ));
        let edge = EdgeInterceptors::configured(namespaces, authenticator, false);
        let context = edge
            .begin(
                &HeaderMap::new(),
                Some("source"),
                Action::RespondWorkflowTaskCompleted,
                false,
            )
            .await
            .expect("source writer may complete its workflow task");

        let error = edge
            .authorize_existing_context(&context, Action::StartWorkflowExecution, "target")
            .await
            .expect_err("source-only claim must not pivot into target");

        assert!(matches!(error, EdgeError::PermissionDenied { .. }));
        assert_eq!(error.to_string(), "Request unauthorized.");
    }
}
