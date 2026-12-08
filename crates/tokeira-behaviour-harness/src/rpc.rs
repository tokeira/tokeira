//! Exhaustive typed RPC vocabulary shared by text records and direct dispatch.
//! The list is checked against the vendored descriptors so wire additions cannot
//! silently become uncallable. Serialization uses strict protobuf JSON.

use prost::Message;
use prost_reflect::{DescriptorPool, DynamicMessage, ReflectMessage};
use serde::{Deserialize, Serialize, de::Error as _, ser::Error as _};
use std::sync::OnceLock;
use tokeira_proto::{operatorservice, workflowservice};

/// Invoke a macro with every public service method and its upstream types.
#[macro_export]
macro_rules! public_methods {
    ($consumer:ident) => {
        $consumer! {
            RegisterNamespace, workflowservice, register_namespace, RegisterNamespaceRequest, RegisterNamespaceResponse;
            DescribeNamespace, workflowservice, describe_namespace, DescribeNamespaceRequest, DescribeNamespaceResponse;
            ListNamespaces, workflowservice, list_namespaces, ListNamespacesRequest, ListNamespacesResponse;
            UpdateNamespace, workflowservice, update_namespace, UpdateNamespaceRequest, UpdateNamespaceResponse;
            DeprecateNamespace, workflowservice, deprecate_namespace, DeprecateNamespaceRequest, DeprecateNamespaceResponse;
            StartWorkflowExecution, workflowservice, start_workflow_execution, StartWorkflowExecutionRequest, StartWorkflowExecutionResponse;
            ExecuteMultiOperation, workflowservice, execute_multi_operation, ExecuteMultiOperationRequest, ExecuteMultiOperationResponse;
            GetWorkflowExecutionHistory, workflowservice, get_workflow_execution_history, GetWorkflowExecutionHistoryRequest, GetWorkflowExecutionHistoryResponse;
            GetWorkflowExecutionHistoryReverse, workflowservice, get_workflow_execution_history_reverse, GetWorkflowExecutionHistoryReverseRequest, GetWorkflowExecutionHistoryReverseResponse;
            PollWorkflowTaskQueue, workflowservice, poll_workflow_task_queue, PollWorkflowTaskQueueRequest, PollWorkflowTaskQueueResponse;
            RespondWorkflowTaskCompleted, workflowservice, respond_workflow_task_completed, RespondWorkflowTaskCompletedRequest, RespondWorkflowTaskCompletedResponse;
            RespondWorkflowTaskFailed, workflowservice, respond_workflow_task_failed, RespondWorkflowTaskFailedRequest, RespondWorkflowTaskFailedResponse;
            PollActivityTaskQueue, workflowservice, poll_activity_task_queue, PollActivityTaskQueueRequest, PollActivityTaskQueueResponse;
            RecordActivityTaskHeartbeat, workflowservice, record_activity_task_heartbeat, RecordActivityTaskHeartbeatRequest, RecordActivityTaskHeartbeatResponse;
            RecordActivityTaskHeartbeatById, workflowservice, record_activity_task_heartbeat_by_id, RecordActivityTaskHeartbeatByIdRequest, RecordActivityTaskHeartbeatByIdResponse;
            RespondActivityTaskCompleted, workflowservice, respond_activity_task_completed, RespondActivityTaskCompletedRequest, RespondActivityTaskCompletedResponse;
            RespondActivityTaskCompletedById, workflowservice, respond_activity_task_completed_by_id, RespondActivityTaskCompletedByIdRequest, RespondActivityTaskCompletedByIdResponse;
            RespondActivityTaskFailed, workflowservice, respond_activity_task_failed, RespondActivityTaskFailedRequest, RespondActivityTaskFailedResponse;
            RespondActivityTaskFailedById, workflowservice, respond_activity_task_failed_by_id, RespondActivityTaskFailedByIdRequest, RespondActivityTaskFailedByIdResponse;
            RespondActivityTaskCanceled, workflowservice, respond_activity_task_canceled, RespondActivityTaskCanceledRequest, RespondActivityTaskCanceledResponse;
            RespondActivityTaskCanceledById, workflowservice, respond_activity_task_canceled_by_id, RespondActivityTaskCanceledByIdRequest, RespondActivityTaskCanceledByIdResponse;
            RequestCancelWorkflowExecution, workflowservice, request_cancel_workflow_execution, RequestCancelWorkflowExecutionRequest, RequestCancelWorkflowExecutionResponse;
            SignalWorkflowExecution, workflowservice, signal_workflow_execution, SignalWorkflowExecutionRequest, SignalWorkflowExecutionResponse;
            SignalWithStartWorkflowExecution, workflowservice, signal_with_start_workflow_execution, SignalWithStartWorkflowExecutionRequest, SignalWithStartWorkflowExecutionResponse;
            ResetWorkflowExecution, workflowservice, reset_workflow_execution, ResetWorkflowExecutionRequest, ResetWorkflowExecutionResponse;
            TerminateWorkflowExecution, workflowservice, terminate_workflow_execution, TerminateWorkflowExecutionRequest, TerminateWorkflowExecutionResponse;
            DeleteWorkflowExecution, workflowservice, delete_workflow_execution, DeleteWorkflowExecutionRequest, DeleteWorkflowExecutionResponse;
            ListOpenWorkflowExecutions, workflowservice, list_open_workflow_executions, ListOpenWorkflowExecutionsRequest, ListOpenWorkflowExecutionsResponse;
            ListClosedWorkflowExecutions, workflowservice, list_closed_workflow_executions, ListClosedWorkflowExecutionsRequest, ListClosedWorkflowExecutionsResponse;
            ListWorkflowExecutions, workflowservice, list_workflow_executions, ListWorkflowExecutionsRequest, ListWorkflowExecutionsResponse;
            ListArchivedWorkflowExecutions, workflowservice, list_archived_workflow_executions, ListArchivedWorkflowExecutionsRequest, ListArchivedWorkflowExecutionsResponse;
            ScanWorkflowExecutions, workflowservice, scan_workflow_executions, ScanWorkflowExecutionsRequest, ScanWorkflowExecutionsResponse;
            CountWorkflowExecutions, workflowservice, count_workflow_executions, CountWorkflowExecutionsRequest, CountWorkflowExecutionsResponse;
            GetSearchAttributes, workflowservice, get_search_attributes, GetSearchAttributesRequest, GetSearchAttributesResponse;
            RespondQueryTaskCompleted, workflowservice, respond_query_task_completed, RespondQueryTaskCompletedRequest, RespondQueryTaskCompletedResponse;
            ResetStickyTaskQueue, workflowservice, reset_sticky_task_queue, ResetStickyTaskQueueRequest, ResetStickyTaskQueueResponse;
            ShutdownWorker, workflowservice, shutdown_worker, ShutdownWorkerRequest, ShutdownWorkerResponse;
            QueryWorkflow, workflowservice, query_workflow, QueryWorkflowRequest, QueryWorkflowResponse;
            DescribeWorkflowExecution, workflowservice, describe_workflow_execution, DescribeWorkflowExecutionRequest, DescribeWorkflowExecutionResponse;
            DescribeTaskQueue, workflowservice, describe_task_queue, DescribeTaskQueueRequest, DescribeTaskQueueResponse;
            GetClusterInfo, workflowservice, get_cluster_info, GetClusterInfoRequest, GetClusterInfoResponse;
            GetSystemInfo, workflowservice, get_system_info, GetSystemInfoRequest, GetSystemInfoResponse;
            ListTaskQueuePartitions, workflowservice, list_task_queue_partitions, ListTaskQueuePartitionsRequest, ListTaskQueuePartitionsResponse;
            CreateSchedule, workflowservice, create_schedule, CreateScheduleRequest, CreateScheduleResponse;
            DescribeSchedule, workflowservice, describe_schedule, DescribeScheduleRequest, DescribeScheduleResponse;
            UpdateSchedule, workflowservice, update_schedule, UpdateScheduleRequest, UpdateScheduleResponse;
            PatchSchedule, workflowservice, patch_schedule, PatchScheduleRequest, PatchScheduleResponse;
            ListScheduleMatchingTimes, workflowservice, list_schedule_matching_times, ListScheduleMatchingTimesRequest, ListScheduleMatchingTimesResponse;
            DeleteSchedule, workflowservice, delete_schedule, DeleteScheduleRequest, DeleteScheduleResponse;
            ListSchedules, workflowservice, list_schedules, ListSchedulesRequest, ListSchedulesResponse;
            CountSchedules, workflowservice, count_schedules, CountSchedulesRequest, CountSchedulesResponse;
            UpdateWorkerBuildIdCompatibility, workflowservice, update_worker_build_id_compatibility, UpdateWorkerBuildIdCompatibilityRequest, UpdateWorkerBuildIdCompatibilityResponse;
            GetWorkerBuildIdCompatibility, workflowservice, get_worker_build_id_compatibility, GetWorkerBuildIdCompatibilityRequest, GetWorkerBuildIdCompatibilityResponse;
            UpdateWorkerVersioningRules, workflowservice, update_worker_versioning_rules, UpdateWorkerVersioningRulesRequest, UpdateWorkerVersioningRulesResponse;
            GetWorkerVersioningRules, workflowservice, get_worker_versioning_rules, GetWorkerVersioningRulesRequest, GetWorkerVersioningRulesResponse;
            GetWorkerTaskReachability, workflowservice, get_worker_task_reachability, GetWorkerTaskReachabilityRequest, GetWorkerTaskReachabilityResponse;
            DescribeDeployment, workflowservice, describe_deployment, DescribeDeploymentRequest, DescribeDeploymentResponse;
            DescribeWorkerDeploymentVersion, workflowservice, describe_worker_deployment_version, DescribeWorkerDeploymentVersionRequest, DescribeWorkerDeploymentVersionResponse;
            ListDeployments, workflowservice, list_deployments, ListDeploymentsRequest, ListDeploymentsResponse;
            GetDeploymentReachability, workflowservice, get_deployment_reachability, GetDeploymentReachabilityRequest, GetDeploymentReachabilityResponse;
            GetCurrentDeployment, workflowservice, get_current_deployment, GetCurrentDeploymentRequest, GetCurrentDeploymentResponse;
            SetCurrentDeployment, workflowservice, set_current_deployment, SetCurrentDeploymentRequest, SetCurrentDeploymentResponse;
            SetWorkerDeploymentCurrentVersion, workflowservice, set_worker_deployment_current_version, SetWorkerDeploymentCurrentVersionRequest, SetWorkerDeploymentCurrentVersionResponse;
            DescribeWorkerDeployment, workflowservice, describe_worker_deployment, DescribeWorkerDeploymentRequest, DescribeWorkerDeploymentResponse;
            DeleteWorkerDeployment, workflowservice, delete_worker_deployment, DeleteWorkerDeploymentRequest, DeleteWorkerDeploymentResponse;
            DeleteWorkerDeploymentVersion, workflowservice, delete_worker_deployment_version, DeleteWorkerDeploymentVersionRequest, DeleteWorkerDeploymentVersionResponse;
            SetWorkerDeploymentRampingVersion, workflowservice, set_worker_deployment_ramping_version, SetWorkerDeploymentRampingVersionRequest, SetWorkerDeploymentRampingVersionResponse;
            ListWorkerDeployments, workflowservice, list_worker_deployments, ListWorkerDeploymentsRequest, ListWorkerDeploymentsResponse;
            CreateWorkerDeployment, workflowservice, create_worker_deployment, CreateWorkerDeploymentRequest, CreateWorkerDeploymentResponse;
            CreateWorkerDeploymentVersion, workflowservice, create_worker_deployment_version, CreateWorkerDeploymentVersionRequest, CreateWorkerDeploymentVersionResponse;
            UpdateWorkerDeploymentVersionComputeConfig, workflowservice, update_worker_deployment_version_compute_config, UpdateWorkerDeploymentVersionComputeConfigRequest, UpdateWorkerDeploymentVersionComputeConfigResponse;
            ValidateWorkerDeploymentVersionComputeConfig, workflowservice, validate_worker_deployment_version_compute_config, ValidateWorkerDeploymentVersionComputeConfigRequest, ValidateWorkerDeploymentVersionComputeConfigResponse;
            UpdateWorkerDeploymentVersionMetadata, workflowservice, update_worker_deployment_version_metadata, UpdateWorkerDeploymentVersionMetadataRequest, UpdateWorkerDeploymentVersionMetadataResponse;
            SetWorkerDeploymentManager, workflowservice, set_worker_deployment_manager, SetWorkerDeploymentManagerRequest, SetWorkerDeploymentManagerResponse;
            UpdateWorkflowExecution, workflowservice, update_workflow_execution, UpdateWorkflowExecutionRequest, UpdateWorkflowExecutionResponse;
            PollWorkflowExecutionUpdate, workflowservice, poll_workflow_execution_update, PollWorkflowExecutionUpdateRequest, PollWorkflowExecutionUpdateResponse;
            StartBatchOperation, workflowservice, start_batch_operation, StartBatchOperationRequest, StartBatchOperationResponse;
            StopBatchOperation, workflowservice, stop_batch_operation, StopBatchOperationRequest, StopBatchOperationResponse;
            DescribeBatchOperation, workflowservice, describe_batch_operation, DescribeBatchOperationRequest, DescribeBatchOperationResponse;
            ListBatchOperations, workflowservice, list_batch_operations, ListBatchOperationsRequest, ListBatchOperationsResponse;
            PollNexusTaskQueue, workflowservice, poll_nexus_task_queue, PollNexusTaskQueueRequest, PollNexusTaskQueueResponse;
            RespondNexusTaskCompleted, workflowservice, respond_nexus_task_completed, RespondNexusTaskCompletedRequest, RespondNexusTaskCompletedResponse;
            RespondNexusTaskFailed, workflowservice, respond_nexus_task_failed, RespondNexusTaskFailedRequest, RespondNexusTaskFailedResponse;
            UpdateActivityOptions, workflowservice, update_activity_options, UpdateActivityOptionsRequest, UpdateActivityOptionsResponse;
            UpdateWorkflowExecutionOptions, workflowservice, update_workflow_execution_options, UpdateWorkflowExecutionOptionsRequest, UpdateWorkflowExecutionOptionsResponse;
            PauseActivity, workflowservice, pause_activity, PauseActivityRequest, PauseActivityResponse;
            UnpauseActivity, workflowservice, unpause_activity, UnpauseActivityRequest, UnpauseActivityResponse;
            ResetActivity, workflowservice, reset_activity, ResetActivityRequest, ResetActivityResponse;
            CreateWorkflowRule, workflowservice, create_workflow_rule, CreateWorkflowRuleRequest, CreateWorkflowRuleResponse;
            DescribeWorkflowRule, workflowservice, describe_workflow_rule, DescribeWorkflowRuleRequest, DescribeWorkflowRuleResponse;
            DeleteWorkflowRule, workflowservice, delete_workflow_rule, DeleteWorkflowRuleRequest, DeleteWorkflowRuleResponse;
            ListWorkflowRules, workflowservice, list_workflow_rules, ListWorkflowRulesRequest, ListWorkflowRulesResponse;
            TriggerWorkflowRule, workflowservice, trigger_workflow_rule, TriggerWorkflowRuleRequest, TriggerWorkflowRuleResponse;
            RecordWorkerHeartbeat, workflowservice, record_worker_heartbeat, RecordWorkerHeartbeatRequest, RecordWorkerHeartbeatResponse;
            ListWorkers, workflowservice, list_workers, ListWorkersRequest, ListWorkersResponse;
            CountWorkers, workflowservice, count_workers, CountWorkersRequest, CountWorkersResponse;
            UpdateTaskQueueConfig, workflowservice, update_task_queue_config, UpdateTaskQueueConfigRequest, UpdateTaskQueueConfigResponse;
            FetchWorkerConfig, workflowservice, fetch_worker_config, FetchWorkerConfigRequest, FetchWorkerConfigResponse;
            UpdateWorkerConfig, workflowservice, update_worker_config, UpdateWorkerConfigRequest, UpdateWorkerConfigResponse;
            DescribeWorker, workflowservice, describe_worker, DescribeWorkerRequest, DescribeWorkerResponse;
            PauseWorkflowExecution, workflowservice, pause_workflow_execution, PauseWorkflowExecutionRequest, PauseWorkflowExecutionResponse;
            UnpauseWorkflowExecution, workflowservice, unpause_workflow_execution, UnpauseWorkflowExecutionRequest, UnpauseWorkflowExecutionResponse;
            StartActivityExecution, workflowservice, start_activity_execution, StartActivityExecutionRequest, StartActivityExecutionResponse;
            StartNexusOperationExecution, workflowservice, start_nexus_operation_execution, StartNexusOperationExecutionRequest, StartNexusOperationExecutionResponse;
            DescribeActivityExecution, workflowservice, describe_activity_execution, DescribeActivityExecutionRequest, DescribeActivityExecutionResponse;
            DescribeNexusOperationExecution, workflowservice, describe_nexus_operation_execution, DescribeNexusOperationExecutionRequest, DescribeNexusOperationExecutionResponse;
            PollActivityExecution, workflowservice, poll_activity_execution, PollActivityExecutionRequest, PollActivityExecutionResponse;
            PollNexusOperationExecution, workflowservice, poll_nexus_operation_execution, PollNexusOperationExecutionRequest, PollNexusOperationExecutionResponse;
            ListActivityExecutions, workflowservice, list_activity_executions, ListActivityExecutionsRequest, ListActivityExecutionsResponse;
            ListNexusOperationExecutions, workflowservice, list_nexus_operation_executions, ListNexusOperationExecutionsRequest, ListNexusOperationExecutionsResponse;
            CountActivityExecutions, workflowservice, count_activity_executions, CountActivityExecutionsRequest, CountActivityExecutionsResponse;
            CountNexusOperationExecutions, workflowservice, count_nexus_operation_executions, CountNexusOperationExecutionsRequest, CountNexusOperationExecutionsResponse;
            RequestCancelActivityExecution, workflowservice, request_cancel_activity_execution, RequestCancelActivityExecutionRequest, RequestCancelActivityExecutionResponse;
            RequestCancelNexusOperationExecution, workflowservice, request_cancel_nexus_operation_execution, RequestCancelNexusOperationExecutionRequest, RequestCancelNexusOperationExecutionResponse;
            TerminateActivityExecution, workflowservice, terminate_activity_execution, TerminateActivityExecutionRequest, TerminateActivityExecutionResponse;
            DeleteActivityExecution, workflowservice, delete_activity_execution, DeleteActivityExecutionRequest, DeleteActivityExecutionResponse;
            PauseActivityExecution, workflowservice, pause_activity_execution, PauseActivityExecutionRequest, PauseActivityExecutionResponse;
            ResetActivityExecution, workflowservice, reset_activity_execution, ResetActivityExecutionRequest, ResetActivityExecutionResponse;
            UnpauseActivityExecution, workflowservice, unpause_activity_execution, UnpauseActivityExecutionRequest, UnpauseActivityExecutionResponse;
            UpdateActivityExecutionOptions, workflowservice, update_activity_execution_options, UpdateActivityExecutionOptionsRequest, UpdateActivityExecutionOptionsResponse;
            TerminateNexusOperationExecution, workflowservice, terminate_nexus_operation_execution, TerminateNexusOperationExecutionRequest, TerminateNexusOperationExecutionResponse;
            DeleteNexusOperationExecution, workflowservice, delete_nexus_operation_execution, DeleteNexusOperationExecutionRequest, DeleteNexusOperationExecutionResponse;
            PollWorkflowExecutionTimeSkipping, workflowservice, poll_workflow_execution_time_skipping, PollWorkflowExecutionTimeSkippingRequest, PollWorkflowExecutionTimeSkippingResponse;
            AddSearchAttributes, operatorservice, add_search_attributes, AddSearchAttributesRequest, AddSearchAttributesResponse;
            RemoveSearchAttributes, operatorservice, remove_search_attributes, RemoveSearchAttributesRequest, RemoveSearchAttributesResponse;
            ListSearchAttributes, operatorservice, list_search_attributes, ListSearchAttributesRequest, ListSearchAttributesResponse;
            DeleteNamespace, operatorservice, delete_namespace, DeleteNamespaceRequest, DeleteNamespaceResponse;
            AddOrUpdateRemoteCluster, operatorservice, add_or_update_remote_cluster, AddOrUpdateRemoteClusterRequest, AddOrUpdateRemoteClusterResponse;
            RemoveRemoteCluster, operatorservice, remove_remote_cluster, RemoveRemoteClusterRequest, RemoveRemoteClusterResponse;
            ListClusters, operatorservice, list_clusters, ListClustersRequest, ListClustersResponse;
            GetNexusEndpoint, operatorservice, get_nexus_endpoint, GetNexusEndpointRequest, GetNexusEndpointResponse;
            CreateNexusEndpoint, operatorservice, create_nexus_endpoint, CreateNexusEndpointRequest, CreateNexusEndpointResponse;
            UpdateNexusEndpoint, operatorservice, update_nexus_endpoint, UpdateNexusEndpointRequest, UpdateNexusEndpointResponse;
            DeleteNexusEndpoint, operatorservice, delete_nexus_endpoint, DeleteNexusEndpointRequest, DeleteNexusEndpointResponse;
            ListNexusEndpoints, operatorservice, list_nexus_endpoints, ListNexusEndpointsRequest, ListNexusEndpointsResponse;
        }
    };
}

/// Share immutable wire schema across codecs; no fixture state enters this pool.
pub fn descriptors() -> &'static DescriptorPool {
    static POOL: OnceLock<DescriptorPool> = OnceLock::new();
    POOL.get_or_init(|| {
        DescriptorPool::decode(tokeira_proto::public::FILE_DESCRIPTOR_SET)
            .expect("checked-in public descriptors decode")
    })
}

/// Encode readable protobuf JSON, with explicit wire bytes for invalid WKT values.
/// Negative API cases must reach the service rather than fail JSON's stricter
/// timestamp/duration domain. The wire escape also preserves noncanonical values.
pub fn proto_json<T: Message>(value: &T, name: &str) -> Result<serde_json::Value, String> {
    let descriptor = descriptors()
        .get_message_by_name(name)
        .ok_or_else(|| format!("unknown protobuf message {name}"))?;
    let bytes = value.encode_to_vec();
    let dynamic =
        DynamicMessage::decode(descriptor.clone(), bytes.as_slice()).map_err(|e| e.to_string())?;
    if let Ok(json) = serde_json::to_value(&dynamic)
        && DynamicMessage::deserialize(descriptor, json.clone())
            .is_ok_and(|decoded| decoded == dynamic)
    {
        return Ok(json);
    }
    serde_json::to_value(WireMessage { bytes }).map_err(|e| e.to_string())
}

/// Decode protobuf JSON or its explicit wire escape, rejecting unknown fields.
pub fn from_proto_json<T: Message + Default>(
    value: serde_json::Value,
    name: &str,
) -> Result<T, String> {
    let descriptor = descriptors()
        .get_message_by_name(name)
        .ok_or_else(|| format!("unknown protobuf message {name}"))?;
    let dynamic = if value.get("$protobuf").is_some() {
        let wire: WireMessage = serde_json::from_value(value).map_err(|e| e.to_string())?;
        let message =
            DynamicMessage::decode(descriptor, wire.bytes.as_slice()).map_err(|e| e.to_string())?;
        reject_unknown(&message)?;
        message
    } else {
        DynamicMessage::deserialize(descriptor, value).map_err(|e| e.to_string())?
    };
    T::decode(dynamic.encode_to_vec().as_slice()).map_err(|e| e.to_string())
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct WireMessage {
    #[serde(rename = "$protobuf")]
    bytes: Vec<u8>,
}

fn reject_unknown(message: &DynamicMessage) -> Result<(), String> {
    if message.unknown_fields().next().is_some() {
        return Err("unknown protobuf wire field".into());
    }
    for (_, value) in message.fields() {
        reject_unknown_value(value)?;
    }
    Ok(())
}
fn reject_unknown_value(value: &prost_reflect::Value) -> Result<(), String> {
    match value {
        prost_reflect::Value::Message(message) => reject_unknown(message),
        prost_reflect::Value::List(values) => values.iter().try_for_each(reject_unknown_value),
        prost_reflect::Value::Map(values) => values.values().try_for_each(reject_unknown_value),
        _ => Ok(()),
    }
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Envelope {
    method: String,
    message: serde_json::Value,
}

macro_rules! records {
    ($( $variant:ident, $service:ident, $method:ident, $request:ident, $response:ident; )*) => {
        /// A request for every descriptor method, retaining the upstream message type.
        #[derive(Clone, Debug, PartialEq)]
        pub enum RpcRequest { $( #[doc = concat!("Upstream `", stringify!($variant), "` request.")] $variant($service::$request), )* }
        /// A typed response from the same direct service method.
        #[derive(Clone, Debug, PartialEq)]
        pub enum RpcResponse { $( #[doc = concat!("Upstream `", stringify!($variant), "` response.")] $variant($service::$response), )* }
        impl RpcRequest {
            /// Fully qualified descriptor method key, independent of transport paths.
            pub fn method(&self) -> &'static str { match self { $(Self::$variant(_) => concat!("temporal.api.", stringify!($service), ".v1.", service_name!($service), "/", stringify!($variant)),)* } }
            /// Bind a logical value by protobuf JSON field path without normalizing
            /// other fields, including invalid well-known values in negative cases.
            pub fn bind(&mut self, path: &[String], value: prost_reflect::Value) -> Result<(), String> {
                let descriptor = descriptors().get_message_by_name(self.message_name()).expect("request descriptor exists");
                let bytes = match self { $(Self::$variant(v) => v.encode_to_vec(),)* };
                let mut dynamic = DynamicMessage::decode(descriptor, bytes.as_slice()).map_err(|e| e.to_string())?;
                bind_path(&mut dynamic, path, value)?;
                let bytes = dynamic.encode_to_vec();
                match self { $(Self::$variant(v) => *v = $service::$request::decode(bytes.as_slice()).map_err(|e| e.to_string())?,)* }
                Ok(())
            }
            /// Upstream message name used for strict text decoding and logical bindings.
            pub fn message_name(&self) -> &'static str { match self { $(Self::$variant(_) => concat!("temporal.api.", stringify!($service), ".v1.", stringify!($request)),)* } }
        }
        impl Serialize for RpcRequest {
            fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok,S::Error> {
                let message = match self { $(Self::$variant(v) => proto_json(v, self.message_name()).map_err(S::Error::custom)?,)* };
                Envelope { method: self.method().into(), message }.serialize(serializer)
            }
        }
        impl<'de> Deserialize<'de> for RpcRequest {
            fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self,D::Error> {
                let raw = Envelope::deserialize(deserializer)?;
                match raw.method.as_str() {
                    $(concat!("temporal.api.", stringify!($service), ".v1.", service_name!($service), "/", stringify!($variant)) =>
                        from_proto_json(raw.message, concat!("temporal.api.", stringify!($service), ".v1.", stringify!($request))).map(Self::$variant).map_err(D::Error::custom),)*
                    _ => Err(D::Error::custom(format!("unknown RPC {}", raw.method))),
                }
            }
        }
        impl Serialize for RpcResponse {
            fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok,S::Error> {
                let raw = match self { $(Self::$variant(v) => Envelope {
                    method: concat!("temporal.api.", stringify!($service), ".v1.", service_name!($service), "/", stringify!($variant)).into(),
                    message: proto_json(v, concat!("temporal.api.", stringify!($service), ".v1.", stringify!($response))).map_err(S::Error::custom)?,
                },)* };
                raw.serialize(serializer)
            }
        }
        impl<'de> Deserialize<'de> for RpcResponse {
            fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self,D::Error> {
                let raw = Envelope::deserialize(deserializer)?;
                match raw.method.as_str() {
                    $(concat!("temporal.api.", stringify!($service), ".v1.", service_name!($service), "/", stringify!($variant)) =>
                        from_proto_json(raw.message, concat!("temporal.api.", stringify!($service), ".v1.", stringify!($response))).map(Self::$variant).map_err(D::Error::custom),)*
                    _ => Err(D::Error::custom(format!("unknown RPC {}", raw.method))),
                }
            }
        }
        /// Exact callable keys; the adapter consumes this same exhaustive list.
        pub const METHODS: &[&str] = &[$(concat!("temporal.api.", stringify!($service), ".v1.", service_name!($service), "/", stringify!($variant)),)*];
    };
}
macro_rules! service_name {
    (workflowservice) => {
        "WorkflowService"
    };
    (operatorservice) => {
        "OperatorService"
    };
}
public_methods!(records);

fn bind_path(
    message: &mut DynamicMessage,
    path: &[String],
    value: prost_reflect::Value,
) -> Result<(), String> {
    let (name, remaining) = path.split_first().ok_or("empty reference target")?;
    let field = message
        .descriptor()
        .get_field_by_json_name(name)
        .ok_or_else(|| format!("unknown reference target {name}"))?;
    if remaining.is_empty() {
        return message
            .try_set_field(&field, value)
            .map_err(|e| e.to_string());
    }
    let prost_reflect::Value::Message(child) = message.get_field_mut(&field) else {
        return Err(format!("reference target {name} is not a message"));
    };
    bind_path(child, remaining, value)
}
