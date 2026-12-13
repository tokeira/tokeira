# Unsupported Proto Fields

This document lists upstream Temporal API proto fields that Tokeira intentionally
does not support or cannot yet populate, along with rationale.

## StartWorkflowExecutionRequest

| Field | Status | Rationale |
|---|---|---|
| `cron_schedule` | Server-managed | Populated for schedule-triggered runs; client-supplied cron starts are still not accepted |
| `request_eager_execution` | Supported | Used for eager workflow-task dispatch on start |
| `continued_failure` | Not supported | Server-internal field for schedules |
| `last_completion_result` | Not supported | Server-internal field for schedules |
| `workflow_start_delay` | Supported | Delays first WFT dispatch with a durable internal timer |
| `completion_callbacks` | Partially supported | Registration and describe rendering are implemented; terminal dispatch is pending |
| `user_metadata` | Supported | Threaded into start history |
| `links` | Supported | Threaded into start history |
| `versioning_override` | Supported | Translated into kernel versioning override and routed through WFT dispatch |
| `on_conflict_options` | Supported | Applies request id, callbacks, and links to the running workflow under `USE_EXISTING` |
| `priority` | Supported | Persisted and rendered through describe/history |
| `eager_worker_deployment_options` | Supported | Worker-deployment routing option used only when eager execution is requested |
| `time_skipping_config` | Disabled | Any present configuration, including `{}`, returns `UNIMPLEMENTED` with `The Time-Skipping feature is not enabled for namespace.` (`service/frontend/workflow_handler.go:699-715` and `service/frontend/errors.go:118 @ v1.32.0`). |

## Schedule Transport

| Field | Status | Rationale |
|---|---|---|
| `ScheduleSpec.timezone_data` | Not round-tripped | Runtime uses `timezone_name`; embedded TZif definitions are dropped on describe/list |
| Original `ScheduleSpec.calendar` / `cron_string` | Not round-tripped | Inputs are compiled to `structured_calendar` before storage |
| `NewWorkflowExecutionInfo.header` | Not supported | Schedule action headers are not modeled internally |
| `NewWorkflowExecutionInfo.user_metadata` | Not supported | SDK user metadata is not threaded to scheduled starts |
| `NewWorkflowExecutionInfo.versioning_override` | Not supported | Scheduled starts are unversioned (deprecated v0.2 assignment rules are gated off per `.kiro/specs/worker-deployments/reference/v1-v2-conformance-decision.md`); pinned overrides are rejected |

## RespondWorkflowTaskCompletedRequest

| Field | Status | Rationale |
|---|---|---|
| `sticky_attributes` | Supported | Validated and translated into sticky affinity TTL on WFT completion |
| `return_new_workflow_task` | Supported | Returns only a real durably scheduled and started WFT, or query-only WFT when the run is quiescent |
| `binary_checksum` | Deprecated | Accepted for back-compat only; superseded by worker versioning |
| `worker_version_stamp` | Deprecated | Accepted for back-compat and preserved as worker version metadata |
| `sdk_metadata` | Supported | Preserved on `WorkflowTaskCompleted` history |
| `metering_metadata` | Supported | Preserved on `WorkflowTaskCompleted` history |
| `deployment` | Deprecated | Accepted as fallback deployment metadata when current `deployment_options` is absent |
| `deployment_options` | Supported | Current worker deployment/versioning metadata |
| `resource_id` | Supported | Preserved as routing envelope metadata |
| `worker_instance_key` | Supported | Preserved as worker lifecycle envelope metadata |
| `worker_control_task_queue` | Supported | Preserved as worker lifecycle envelope metadata |
| `capabilities` | Supported | `discard_speculative_workflow_task_with_events` is preserved for speculative-WFT handling |
| `versioning_behavior` | Supported | Validated and preserved on WFT completion |

## DescribeWorkflowExecutionResponse

| Field | Status | Rationale |
|---|---|---|
| `execution_config.user_metadata` | Not populated | Start user metadata is not retained yet |
| `workflow_execution_info.versioning_info`, worker deployment/build-id fields | Not populated | Worker deployment/versioning state is not retained yet |
| `workflow_execution_info.priority` | Not populated | Workflow priority state is not modeled yet |
| `workflow_execution_info.external_payload_size_bytes`, `external_payload_count` | Not populated | External payload accounting is not modeled yet |
| `pending_activities.heartbeat_details`, heartbeat/retry timing fields | Not populated | Activity heartbeat and attempt timing state is not retained yet |
| `pending_activities` worker deployment/build-id fields | Not populated | Deprecated worker versioning fields remain default until worker deployment state exists |
| `callbacks` | Empty | Kernel callbacks are placeholders without representable callback URL, trigger, state, or timing data |
| `pending_nexus_operations` attempt/cancellation/block-reason fields | Not populated | Nexus delivery attempt and cancellation tracking is not retained yet |
| `workflow_extended_info.last_reset_time`, `reset_run_id`, `request_id_infos` | Not populated | Reset and request-id linkage state is not retained yet |

## SignalWorkflowExecutionRequest

| Field | Status | Rationale |
|---|---|---|
| `header` | Not extracted | Signal headers not threaded |
| `links` | Not extracted | Link tracking not implemented |

## Batch Operations

| Field | Status | Rationale |
|---|---|---|
| `BatchOperationSignal.header` | Dropped at translation | Kernel `SignalRequest` has no header field |
| `BatchOperationUpdateWorkflowExecutionOptions` | Supported | Each workflow is updated as one `UpdateWorkflowExecutionOptions` call would update it; a mask or override fault that call refuses fails that workflow's item rather than the start, as v1.32.0's batch activity does (`service/worker/batcher/activities.go @ v1.32.0`). Mask paths the single call refuses (see `priority`, `time_skipping_config` below) fail every item. |
| `BatchOperationReset.reset_reapply_type` | Not supported | Reset reapply semantics are not modeled by kernel reset |
| `BatchOperationReset.options.current_run_only` | Not supported | Batch reset resolves only within the exact execution reference being processed |
| `BatchOperationReset.options.reset_reapply_exclude_types` | Not supported | Reset reapply exclusion semantics are not modeled by kernel reset |

## History Event Attributes — WorkflowExecutionOptionsUpdated

| Field | Status | Rationale |
|---|---|---|
| `versioning_override` | Supported | Serialized from the kernel `VersioningOverride` (Set → value, Clear → `unset_versioning_override`) by `api-conformance-workflow-options`. |
| `attached_completion_callbacks`, `attached_request_id` | Supported | Projected into the event attributes (empty string when the update attached no request id), mirroring `CreateWorkflowExecutionOptionsUpdatedEvent` (`event_factory.go:413-414 @ v1.31.0`); attached links land on event-level `HistoryEvent.links` (`event_factory.go:419`). |
| `priority` | Supported | A mask can replace the whole priority or select individual fields (`service/history/api/updateworkflowoptions/api.go:239-262 @ v1.32.0`). |
| `time_skipping_config` | Disabled | A present configuration returns `UNIMPLEMENTED` regardless of the mask. With no configuration, masking the whole field changes nothing and a partial mask returns `INVALID_ARGUMENT` on a running workflow (`service/frontend/workflow_handler.go:709-715,7093-7098` and `service/history/api/updateworkflowoptions/api.go:148-160,274-290 @ v1.32.0`). |

## UpdateWorkflowExecutionResponse

| Field | Status | Rationale |
|---|---|---|
| `update_ref` | Not populated | Update reference tracking not implemented |
| `stage` | Not populated | Update lifecycle stage not threaded |

## Temporal API v1.63.5 campaign request fields

The v1.32 compatibility campaign leaves these fields unmodeled until their owner
implements the behavior. Field numbers and shapes come from `proto/upstream/` at
`v1.63.5`. Existing request validation and deprecated request fields retain their
pre-resync treatment.

| Field | Current treatment | Owning spec |
|---|---|---|
| `DescribeNamespaceRequest.weak_consistency` | Dropped; no alternate read path | `v132-lifecycle-fidelity` |
| `DescribeActivityExecutionRequest.include_heartbeat_details` | Dropped; existing describe rendering retained | `v132-standalone-activities` |
| `DescribeActivityExecutionRequest.include_last_failure` | Dropped; existing describe rendering retained | `v132-standalone-activities` |
| `StartBatchOperationRequest.cancel_activities_operation`, `.terminate_activities_operation`, `.delete_activities_operation` | Refused with v1.32.0's "is not supported for this namespace" answer before any other check; payloads are not translated | `v132-standalone-activities` |
| `PauseActivityRequest.request_id` | Dropped on the served deprecated RPC | `v132-standalone-activities` |
| `update.v1.Request.request_id` | Dropped; no attached request-id tracking | `v132-lifecycle-fidelity` |
| `update.v1.Request.completion_callbacks` | Dropped; no update callback attachment | `v132-lifecycle-fidelity` |
| `update.v1.Request.links` | Dropped; no update backlink attachment | `v132-lifecycle-fidelity` |
| `StartChildWorkflowExecutionCommandAttributes.versioning_override` | Dropped; child-start translation unchanged | `v132-worker-deployments` |
| `activity.v1.ActivityOptions.start_delay` | Dropped; no standalone delayed start | `v132-standalone-activities` |
| `VersioningOverride.one_time` | New oneof tag ignored; deprecated-field fallback retained | `v132-worker-deployments` |
| `common.v1.Link.workflow` | Rejected with the existing missing-variant error; older link variants retain their translation | `v132-lifecycle-fidelity` |
| `PauseActivityExecutionRequest`, `UnpauseActivityExecutionRequest`, `ResetActivityExecutionRequest`, `UpdateActivityExecutionOptionsRequest` with empty `workflow_id` | Standalone operator commands return the stock `UNIMPLEMENTED` before validation (`chasm/lib/activity/frontend.go:454-554 @ v1.32.0`) | `v132-standalone-activities` |
| `PollWorkflowExecutionTimeSkippingRequest` | Polling is deferred. The edge validates the execution and resolves the namespace before returning `UNIMPLEMENTED` for disabled time skipping (`service/frontend/workflow_handler.go:7608-7625 @ v1.32.0`). | `v132-gated-surfaces` |

`WorkerHeartbeat.environment` is retained in the lossless heartbeat image and is not
dropped. An SDK's `sdk.v1.ExternalStorageReference` travels inside payload bytes.
Tokeira preserves those bytes without interpreting the reference
(`proto/upstream/temporal/api/sdk/v1/external_storage.proto:15-20` and
`common/persistence/serialization/serializer.go:193-195 @ v1.32.0`).
