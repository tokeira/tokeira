# Requirements Document: v132 Gated Surfaces

## Introduction

This is a delta spec of the Temporal `1.32.0` campaign
(`.kiro/specs/temporal-v1.32-compatibility/`, Requirement 9.1). It owns the surfaces
that Temporal server `1.32.0` ships switched off, and the two new SDK messages that ride
on existing calls:

- time skipping, including `PollWorkflowExecutionTimeSkipping`;
- paginated workflow-task completion;
- worker commands;
- the external storage reference and event-group markers (`temporal/api/sdk/v1/`).

For a surface that `1.32.0` switches off by default, Tokeira answers exactly what
`1.32.0` answers with the switch off (the umbrella's Stock_Rejection). Tokeira does not
build the feature behind the switch. For a surface that `1.32.0` serves with no switch,
Tokeira serves it. Event-group markers are the one such surface here: `1.32.0` copies
them from a command onto the event the command records.

The compatibility authority is Temporal server at tag `v1.32.0` in the reference
checkout (`AGENTS.md` §8) and the API module `go.temporal.io/api v1.63.5`. Behaviour
claims cite `path:line @ v1.32.0`. Corpus assertions cite `tests/<file>.go:line
@ v1.32.0`. Tokeira anchors cite the campaign branch `compat/temporal-1.32` at
`2e28fe4d`.

Baseline evidence: `../temporal-v1.32-compatibility/reference/FINDINGS-v1.32.0.md`
assigns this spec these new suites: `TestTimeSkippingTestSuite` (1 / 14 / 0 / 0),
`TestTimeSkippingFastForwardFunctionalSuite` (0 / 11 / 0 / 0),
`TestTimeSkippingPropagationTestSuite` (0 / 13 / 0 / 0),
`TestWorkflowCompletionPaginationTestSuite` (0 / 12 / 0 / 0),
`TestWorkerCommandsTaskSuite` (0 / 3 / 0 / 5) and
`TestDispatchCancelToWorkerWithEagerActivity` (0 / 1 / 0 / 0), plus the finding
"Time skipping refused when present". This spec owns no regression of a `1.31.0` clean tier.

This spec adds no crate, no dependency and no configuration option. It adds two kernel
event fields and one kernel failure cause (Requirements 9 and 10); the design states
both as stored-format changes under the umbrella's shared rule for stored history
(`.kiro/specs/temporal-v1.32-compatibility/design.md` § Stored history across the delta specs).

### Sibling work this spec depends on or defers to

- `.kiro/specs/temporal-v1.32-compatibility/` installed the `common.v1` type path, the
  deferred stub for `PollWorkflowExecutionTimeSkipping`, and the explicit `false`
  capability literals. This spec replaces the stub and the interim `INVALID_ARGUMENT`
  refusal of time-skipping configs.
- `v132-batch-operations-and-workers` owns the refusal of a workflow or activity
  poll on a queue of kind `TASK_QUEUE_KIND_WORKER_COMMANDS`
  (`common/tqid/task_queue_id.go:186-194 @ v1.32.0`), recorded under that spec in the
  findings.
- `v132-worker-deployments` owns the options merge's refusal of partial
  `versioning_override` paths (`service/history/api/updateworkflowoptions/api.go:226-235
  @ v1.32.0`). Requirement 4.3 orders the time-skipping merge refusal after it.

## Glossary

- **Time_Skipping_Gate**: the dynamic-config key `frontend.WorkflowTimeSkippingEnabled`,
  default `false` (`common/dynamicconfig/constants.go:3639-3643 @ v1.32.0`).
- **Time_Skipping_Refusal**: gRPC `UNIMPLEMENTED` with the message
  `The Time-Skipping feature is not enabled for namespace.`
  (`service/frontend/errors.go:118 @ v1.32.0`).
- **Present_Config**: a `temporal.api.common.v1.TimeSkippingConfig` field that is set
  on the wire, even when it is empty or every field inside it is skipped.
  Temporal checks only for a non-nil message
  (`service/frontend/workflow_handler.go:709-715 @ v1.32.0`).
- **Pagination_Gate**: `history.enableWorkflowTaskCompletionPagination`, default
  `false` (`constants.go:1808-1813 @ v1.32.0`).
- **Paginated_Completion**: a `RespondWorkflowTaskCompletedRequest` with
  `intermediate_page = true` or `page_number > 0`
  (`service/history/api/respondworkflowtaskcompleted/api.go:833-834 @ v1.32.0`).
- **Completion_Buffer_Limit**: `history.workflowTaskCompletionBufferSizeLimit`, default
  `40 * 1024 * 1024` = `41943040` bytes (`constants.go:1821-1826 @ v1.32.0`).
- **Worker_Commands_Gate**: `frontend.WorkerCommandsEnabled`, default `false`
  (`constants.go:3622-3626 @ v1.32.0`).
- **Cancel_Command_Gate**: `system.enableCancelActivityWorkerCommand`, default `false`
  (`constants.go:208-212 @ v1.32.0`).
- **Event_Group_Marker**: `temporal.api.sdk.v1.EventGroupMarker`, carried on
  `Command.event_group_markers` (302) and `HistoryEvent.event_group_markers` (304).
- **Registry_Skip**, **Ledger**, **Stock_Rejection**, **Empty_Configuration**: as defined
  in the umbrella spec.

## Target State

Under Empty_Configuration, every call in this spec answers what `1.32.0` answers under
its default dynamic configuration:

- `ExecuteMultiOperation`, `PollWorkflowExecutionTimeSkipping`, `StartBatchOperation`,
  `FetchWorkerConfig` and `UpdateWorkerConfig`
  check the namespace name's byte length before authentication, authorize the
  full method and request namespace, then check namespace state before the
  handler checks the request. For a malformed request in the unknown namespace
  `missing`, a denied caller gets `PERMISSION_DENIED` and an allowed caller gets
  `NOT_FOUND`.
- An authorized start, signal-with-start, update-with-start, options update, reset or batch that
  carries a Present_Config is refused with Time_Skipping_Refusal at the point where
  the `1.32.0` handler checks it. An absent config passes the gate.
- An admitted `PollWorkflowExecutionTimeSkipping` checks the execution, then
  answers Time_Skipping_Refusal.
- A Paginated_Completion is refused with `FAILED_PRECONDITION`
  `workflow task completion pagination is disabled for this namespace <namespace>`.
- `DescribeNamespace` advertises `worker_commands = false`,
  `workflow_task_completion_pagination = false` and
  `limits.workflow_task_completion_size_limit_error = 41943040`.
- Admitted `FetchWorkerConfig` and `UpdateWorkerConfig` calls answer their stock
  `UNIMPLEMENTED` texts even when the request contains only a namespace.
- Event-group markers on a command reach the event that command records, and every
  history read returns them.
- Every workflow-task-failed cause a worker reports, including
  `WORKFLOW_TASK_FAILED_CAUSE_EXTERNAL_STORAGE_FAILURE`, is recorded as that cause.
- A command's `user_metadata` reaches the event that command records, as its markers do.
- `DescribeNamespace` also advertises the stock blob and memo size limits,
  `poller_autoscaling = true` and `supports_schedules = true`. Its `workflow_pause` is the
  value of the gate that admits the pause call.
- `GetSystemInfo` returns `true` for every capability except
  `server_scaled_provider_cloud_run`.

## Evidence From Current Code

- **Time-skipping configs.** `crates/tokeira-proto/src/time_skipping.rs` preserves
  presence across client versions. `refuse_time_skipping` in
  `crates/tokeira-edge/src/grpc/translate.rs` rejects any present config, even
  `{}`. The batch translator in `crates/tokeira-edge/src/translate/batch.rs`
  applies this check after batch validation and before per-target checks.
- **Options mask.** Every `time_skipping_config` path passes the mask check and changes
  nothing (`crates/tokeira-edge/src/grpc/request_validation_tests.rs:1822-1870`). The
  test names the partial-path refusal as a known difference.
- **Admission.** The time-skipping poll, batch start and multi-operation handlers
  in `crates/tokeira-edge/src/grpc/workflow_service.rs` use `EdgeInterceptors::begin`
  in `crates/tokeira-edge/src/interceptors.rs` before translating the request.
  Batch and multi-operation dispatch use the admitted caller and namespace.
- **Poll RPC.** After admission, `poll_workflow_execution_time_skipping`
  (`crates/tokeira-edge/src/grpc/workflow_service.rs:4074-4093`) checks the
  execution through `execution_to_edge` and `validate_execution`
  (`crates/tokeira-edge/src/grpc/translate.rs:2974-2998`). If the execution
  passes, the poll returns Time_Skipping_Refusal without checking `fast_forward_id`
  or looking up the run. The test in
  `crates/tokeira-edge/tests/grpc_new_endpoints/request_validation.rs:2471-2508`
  pins this order.
- **Completion pagination.** `respond_completed_request_to_edge_with_identities`
  marks a page for `reject_paginated_workflow_task`. A refused page leaves the
  started task and pending queries available for a complete reply.
- **Capabilities and limits.** `namespace_to_proto` reports the stock values
  pinned in `crates/tokeira-edge/tests/capability_policy.rs`.
  `WorkflowService::get_system_info` sets every system flag, and
  `discovery_and_namespace_reads_via_grpc` compares the whole answer.
- **Worker config.** The handlers in `crates/tokeira-edge/src/grpc/workflow_service.rs`
  use `admit_namespace_request` before returning the disabled command's name.
  The runtime dispatches no worker commands.
- **Event-group markers.** The command translator in
  `crates/tokeira-edge/src/grpc/translate.rs` keeps markers and metadata beside
  the command through protocol resolution. The kernel writes them on the
  recording event and the history serializer returns them.
- **External storage.** `sdk.v1.ExternalStorageReference` travels inside payload
  content. `wft_failed_cause_from_proto` keeps the number of every cause without
  a named kernel variant, including `EXTERNAL_STORAGE_FAILURE` (38).
- **Propagation.** No run ever holds time-skipping state, and the history serializer
  never writes `time_skipping_config`, `time_skipping_state_propagation` or
  `time_skipping_info`. This already matches `1.32.0` under the stock gate.

## Contract Policy

### Dynamic-config keys consulted by this spec

| Key | `1.32.0` default | Tokeira |
|---|---|---|
| `frontend.WorkflowTimeSkippingEnabled` | `false` | Fixed off; no override |
| `frontend.WorkflowTimeSkippingMaxSkipPerSession` | `200` | Never read; only meaningful with the gate on |
| `history.enableWorkflowTaskCompletionPagination` | `false` | Fixed off; no override |
| `history.workflowTaskCompletionBufferSizeLimit` | `41943040` | Advertised constant |
| `history.workflowTaskCompletionBufferTotalSizeLimit`, `.workflowTaskCompletionBufferNamespaceRatio` | `1 GiB`, `0.5` | Never read; only meaningful with pagination on |
| `frontend.WorkerCommandsEnabled` | `false` | Fixed off; no override |
| `system.enableCancelActivityWorkerCommand` | `false` | Fixed off; no override |

### Response fields owned by this spec

| Field | `1.32.0` stock answer | Source |
|---|---|---|
| `NamespaceInfo.Capabilities.worker_commands` (10) | `false` | `service/frontend/namespace_handler.go:912 @ v1.32.0` |
| `NamespaceInfo.Capabilities.poller_autoscaling` (9) | `true` | `service/frontend/namespace_handler.go:914 @ v1.32.0` |
| `NamespaceInfo.Capabilities.workflow_task_completion_pagination` (14) | `false` | `service/frontend/namespace_handler.go:916 @ v1.32.0` |
| `NamespaceInfo.Capabilities.workflow_pause` (6) | `false` | `service/frontend/namespace_handler.go:905` and `common/dynamicconfig/constants.go:3634-3638 @ v1.32.0` |
| `GetSystemInfoResponse.Capabilities`, except field 13 | `true` | `service/frontend/workflow_handler.go:3486-3499 @ v1.32.0` |
| `NamespaceInfo.Limits.blob_size_limit_error` (1) | `2097152` | `service/frontend/namespace_handler.go:919` and `common/dynamicconfig/constants.go:387-391 @ v1.32.0` |
| `NamespaceInfo.Limits.memo_size_limit_error` (2) | `2097152` | `service/frontend/namespace_handler.go:920` and `common/dynamicconfig/constants.go:397-401 @ v1.32.0` |
| `NamespaceInfo.Limits.workflow_task_completion_size_limit_error` (3) | `41943040` | `service/frontend/namespace_handler.go:921` and `common/dynamicconfig/constants.go:1821-1826 @ v1.32.0` |
| `NamespaceInfo.supports_schedules` (100) | `true` | `service/frontend/namespace_handler.go:923` and `common/dynamicconfig/constants.go:983-987 @ v1.32.0` |
| `WorkflowExecutionExtendedInfo.time_skipping_info` (9) | absent | `service/history/api/describeworkflow/api.go:382-386 @ v1.32.0` |
| `HistoryEvent.event_group_markers` (304) | the recording command's markers | `service/history/api/respondworkflowtaskcompleted/workflow_task_completed_handler.go:385-387 @ v1.32.0` |

### Worker config requests

Only the namespace affects admission. For example, leaving out the update mask
cannot change a denial. Neither call reads or writes worker configuration
(`proto/upstream/temporal/api/workflowservice/v1/request_response.proto:3079-3122`,
`service/frontend/workflow_handler.go:7491-7517 @ v1.32.0`).

| Field | Handling with worker commands disabled |
|---|---|
| `namespace` (1) | Check length before authentication and existence and state after authorization. |
| `identity` (2), `reason` (3), `selector` (6), `resource_id` (7) | No command validation or dispatch. |
| `worker_config` (4), `update_mask` (5) on update | Refuse the admitted command without checking either field. |

## Requirements

For the poll, batch start, Update-with-Start and both worker config calls, the
edge checks the namespace name's byte length before authentication. For example,
a 1,001-byte name yields `INVALID_ARGUMENT` with `Namespace length exceeds limit.`
even if policy would deny the call (`service/frontend/fx.go:294-305,679-684`,
`common/dynamicconfig/constants.go:494-496`,
`common/rpc/interceptor/namespace_validator.go:37,111-137 @ v1.32.0`).

When the name fits the 1,000-byte limit and authentication succeeds, policy
receives the full method name and the request namespace. Denial ends the call
without a namespace read.
For an allowed caller, the edge resolves the name and checks namespace state
before the handler runs, whether or not the request asks for time skipping
(`service/frontend/fx.go:294-305`, `common/authorization/interceptor.go:160-184,322-329`,
`common/rpc/interceptor/namespace_validator.go:42-55,202-217,315-320,366-385 @ v1.32.0`).

### Requirement 1: Time skipping refused on start paths

**User Story:** As an SDK user on stock configuration, I want a start that asks for time
skipping refused the way `1.32.0` refuses it, so that my client sees the same error on
Tokeira and on Temporal.

#### Acceptance Criteria

1. WHEN `StartWorkflowExecution` carries a Present_Config, THE edge SHALL return
   Time_Skipping_Refusal after every other check of `prepareStartWorkflowRequest` has
   passed and before the namespace is resolved
   (`service/frontend/workflow_handler.go:547-558, 699-715 @ v1.32.0`). Example: a start
   with `time_skipping_config: {}` and a valid request answers `UNIMPLEMENTED`
   `The Time-Skipping feature is not enabled for namespace.`; the same start with
   an empty workflow ID answers the workflow-ID refusal instead.
2. WHEN the outer namespace name in `ExecuteMultiOperation` fits the byte limit
   and authentication succeeds, THE edge SHALL authorize one write under
   `ExecuteMultiOperation` on the outer namespace before checking either operation
   or reading that namespace (`common/api/metadata.go:126 @ v1.32.0`).
   IF denied, THEN THE edge SHALL return `PERMISSION_DENIED` without a namespace read.
   WHEN allowed, THE edge SHALL resolve the outer namespace and check its state
   before checking for exactly `[Start, Update]` and validating each operation
   (`service/frontend/workflow_handler.go:764-783,817-839 @ v1.32.0`). For example,
   an empty operation list in `missing` yields `NOT_FOUND`.
   WHEN the start carries a Present_Config and both operations otherwise pass, THE
   edge SHALL return a `MultiOperationExecutionFailure` whose status code is
   `UNIMPLEMENTED` and whose message is `Update-with-Start could not be executed.`,
   with the start's status set to Time_Skipping_Refusal and the update's status set to
   `ABORTED` `Operation was aborted.`
   (`service/frontend/workflow_handler.go:699-715,817-839,857-864 @ v1.32.0`,
   `go.temporal.io/api@v1.63.5/serviceerror/multi_op.go:38-70`).
3. WHEN `SignalWithStartWorkflowExecution` carries a Present_Config, THE edge SHALL
   return Time_Skipping_Refusal after the request validator and the link check have
   passed and before the namespace is resolved, whether or not a run is open
   (`workflow_handler.go:2355-2366 @ v1.32.0`;
   `chasm/lib/workflow/validator.go:148-221 @ v1.32.0`). The cron-schedule,
   search-attribute, priority and link checks come first.
4. WHEN a start path carries no `time_skipping_config`, THE edge SHALL apply its
   normal checks without a time-skipping refusal.
5. THE edge SHALL NOT return `INVALID_ARGUMENT` with `missing required field:
   <Message>.time_skipping_config` on any path.
6. WHEN a well-formed field has a different wire type inside
   `TimeSkippingConfig` or its `FastForwardConfig`, THE decoder SHALL skip
   that field and preserve the enclosing messages and other fields.
   For example, a valid start with `12 02 08 01` receives
   Time_Skipping_Refusal. API v1.63.0–v1.63.4 encodes a one-second
   `fast_forward` duration this way. In the v1.63.5–v1.64.6 layout the
   seconds varint is skipped and the fast-forward message is present.
   API v1.62.8–v1.62.11 can send a bool at tag 2 and both that layout
   and v1.62.12–v1.62.14 can send a duration at tag 4. Both fields are
   skipped at the outer level (`workflow/v1/message.pb.go:2208,2316` in
   API v1.62.8 and `:2307` in v1.62.12,
   `proto/upstream/temporal/api/common/v1/message.proto:421-464`,
   protobuf-go v1.36.11 `internal/impl/decode.go:176-230` and
   `service/frontend/workflow_handler.go:699-715 @ v1.32.0`).
7. WHEN the wire types match, THE decoder SHALL keep the last scalar value
   and merge repeated fast-forward messages. THE encoder SHALL produce the
   same bytes and length as the generated bindings. IF a field is truncated,
   THEN THE decoder SHALL reject it even when skipping it.

### Requirement 2: `PollWorkflowExecutionTimeSkipping`

**User Story:** As an SDK user, I want the poll to check my access before it
looks up the namespace or checks the execution, so that a denial reveals no
namespace state.

#### Acceptance Criteria

1. WHEN the namespace name in `PollWorkflowExecutionTimeSkipping` fits the byte
   limit and authentication succeeds, THE edge SHALL authorize one namespace read
   under that method before checking the execution or reading the namespace
   (`common/api/metadata.go:148 @ v1.32.0`). IF denied, THEN THE edge
   SHALL return `PERMISSION_DENIED` without a namespace read.
   WHEN allowed, THE edge SHALL resolve the namespace and check its state before
   checking the execution. For example, a poll without an execution in `missing`
   yields `NOT_FOUND` with `Namespace missing is not found.` An empty namespace
   yields `INVALID_ARGUMENT` with `Namespace is empty.`
   (`common/rpc/interceptor/redirection.go:259-275`, `common/rpc/interceptor/namespace.go:44-50`
   and `common/namespace/nsregistry/registry.go:327-330 @ v1.32.0`).
2. WHEN the namespace passes admission, THE edge SHALL check the execution.
   A missing execution yields `INVALID_ARGUMENT` with `Execution is not set on request.`
   An empty workflow ID yields `WorkflowId is not set on request.` A nonempty run
   ID that is not a UUID yields `Invalid RunId.`
   (`service/frontend/workflow_handler.go:7608-7614`,
   `service/frontend/validators.go:15-28`, `service/frontend/errors.go:10-15 @ v1.32.0`).
3. WHEN the execution passes, THE edge SHALL return Time_Skipping_Refusal without
   reading `fast_forward_id` (`service/frontend/workflow_handler.go:7620-7625 @ v1.32.0`).
   For example,
   `{namespace: "default", workflow_execution: {workflow_id: "w"}, fast_forward_id: ""}`
   answers `UNIMPLEMENTED` `The Time-Skipping feature is not enabled for namespace.`.
4. THE `FEATURE_MATRIX` entry for the RPC SHALL record the stock rejection and its
   citation.

### Requirement 3: Time skipping refused on options, reset and batch paths

**User Story:** As an operator, I want every call that can set a time-skipping config
refused the same way, so that no path accepts a config the stock server refuses.

#### Acceptance Criteria

1. WHEN `UpdateWorkflowExecutionOptions` carries options with a Present_Config, THE
   edge SHALL return Time_Skipping_Refusal after the workflow-ID, mask-presence,
   options-presence, mask-path and priority checks and before the namespace is
   resolved, whatever the mask names (`workflow_handler.go:7070-7098 @ v1.32.0`).
2. WHEN `ResetWorkflowExecution` carries a post-reset `update_workflow_options`
   operation whose options hold a Present_Config, THE edge SHALL return
   Time_Skipping_Refusal after the request-ID, execution and reapply-type checks and
   before any post-reset operation's override, mask or merge check
   (`workflow_handler.go:2392-2433 @ v1.32.0`).
3. WHEN the namespace name in `StartBatchOperation` fits the byte limit and
   authentication succeeds, THE edge SHALL authorize one namespace write under
   that method before validating the batch or reading the namespace
   (`common/api/metadata.go:149 @ v1.32.0`). IF denied, THEN THE edge SHALL return
   `PERMISSION_DENIED` without a namespace read.
   WHEN allowed, THE edge SHALL resolve the namespace and check its state before
   validating the batch. For example, a batch without a job ID in `missing`
   yields `NOT_FOUND` even when it carries no config.
   WHEN an admitted batch carries an `update_workflow_options_operation` whose
   options hold a Present_Config, or a `reset_operation` with a post-reset
   `update_workflow_options` operation that holds one, THE edge SHALL return
   Time_Skipping_Refusal after the batch's own validation and before per-target
   checks (`service/frontend/workflow_handler.go:5745-5798,5828-5849 @ v1.32.0`).
   The batch start checks are defined in
   `.kiro/specs/v132-batch-operations-and-workers/requirements.md`.
4. WHEN none of these carries a Present_Config, THE edge SHALL apply the call's
   normal checks without a time-skipping refusal.
5. WHEN an options update, post-reset operation or batch carries a config
   whose fields are all skipped, THE edge SHALL apply the same checks in
   the same order as for an empty config. For example, an options update
   with only a duration at tag 4 receives Time_Skipping_Refusal if its mask
   is valid and `INVALID_ARGUMENT` if its mask is missing
   (`service/frontend/workflow_handler.go:705-715,2414-2423,5828-5849,7082-7098 @ v1.32.0`).

### Requirement 4: Options mask paths under `time_skipping_config`

**User Story:** As an SDK user, I want a mask that names part of the time-skipping
config refused as `1.32.0` refuses it.

#### Acceptance Criteria

1. WHEN an options update's mask names a path that begins `time_skipping_config.` and
   the options carry no config, THE call SHALL be refused with `INVALID_ARGUMENT`
   `error applying update_options: time_skipping_config doesn't support partial update`
   once the workflow is found running
   (`service/history/api/updateworkflowoptions/api.go:153-156, 282-287 @ v1.32.0`).
   Example: mask `["time_skipping_config.enabled"]` with empty options on a running
   workflow answers that text; on a closed workflow it answers the closed-workflow
   refusal.
2. WHEN the mask names `time_skipping_config` whole and the options carry no config,
   THE call SHALL change nothing, as today.
3. THE refusal SHALL come after the merge's `versioning_override` refusals, in the
   order of `mergeWorkflowExecutionOptions` (`api.go:198-292 @ v1.32.0`).
4. THE same refusal SHALL apply to a reset's post-reset options operation, which
   `1.32.0` merges with the same function (`service/history/ndc/workflow_resetter.go:1399
   @ v1.32.0`), and to an options batch, through the seam those paths share with the
   call. An options batch reaches it once per target, not at batch start, as
   `v132-batch-operations-and-workers` Requirement 16 states.

### Requirement 5: Time-skipping state is never produced

**User Story:** As a maintainer, I want it stated that no run carries time-skipping
state under stock, so that the propagation surfaces stay empty.

#### Acceptance Criteria

1. THE history serializer SHALL keep `WorkflowExecutionStartedEventAttributes`
   fields 41 and 43, `StartChildWorkflowExecutionInitiatedEventAttributes` fields 21
   and 23, and `WorkflowExecutionOptionsUpdatedEventAttributes` fields 7 and 9 at
   their protobuf defaults. `1.32.0` derives them only from a run's own time-skipping
   state, which a stock run never has (`service/history/workflow/timeskipping.go:132-200
   @ v1.32.0`).
2. `DescribeWorkflowExecution` SHALL leave `workflow_extended_info.time_skipping_info`
   absent (`describeworkflow/api.go:382-386 @ v1.32.0`).
3. THE edge SHALL never emit `WORKFLOW_EXECUTION_TIME_SKIPPING_TRANSITIONED` events.

### Requirement 6: Paginated workflow-task completion refused

**User Story:** As an SDK author, I want a paginated completion refused as `1.32.0`
refuses it, so that an SDK that pages without checking the capability learns at once.

#### Acceptance Criteria

1. WHEN `RespondWorkflowTaskCompleted` is a Paginated_Completion, THE call SHALL be
   refused with `FAILED_PRECONDITION`
   `workflow task completion pagination is disabled for this namespace <namespace>`,
   where `<namespace>` is the namespace name
   (`respondworkflowtaskcompleted/api.go:833-840 @ v1.32.0`;
   `tests/workflow_completion_pagination_test.go:276-292 @ v1.32.0`).
2. THE refusal SHALL come after the task token has matched the run's started task, the
   paused-workflow check and the versioning checks, and before any command is
   applied, so a stale token still answers `NOT_FOUND` `Workflow task not found.`
   (`api.go:200-283 @ v1.32.0`).
3. WHEN the refusal is returned, THE run SHALL be unchanged: no event is recorded and
   the task stays started.
4. WHEN `intermediate_page` is false and `page_number` is zero or negative, THE call
   SHALL complete the task as today.
5. WHEN a Paginated_Completion is refused, or its token is stale, THE edge SHALL deliver
   none of its `query_results` to waiting queries. `1.32.0` hands query results over
   only after the pagination check (`respondworkflowtaskcompleted/api.go:278, 768
   @ v1.32.0`). Example: a paginated completion that answers a pending query leaves
   that query waiting.

### Requirement 7: Capabilities and limits

**User Story:** As an SDK, I want `DescribeNamespace` and `GetSystemInfo` to advertise
what `1.32.0` advertises, so that I size and page completions the same way and use only
the features the server has.

#### Acceptance Criteria

1. `DescribeNamespace` SHALL return `capabilities.worker_commands = false` and
   `capabilities.workflow_task_completion_pagination = false`.
2. `DescribeNamespace` SHALL return `limits.workflow_task_completion_size_limit_error =
   41943040`, the stock Completion_Buffer_Limit, written as a named constant that cites
   its source (`namespace_handler.go:919-922 @ v1.32.0`).
3. `DescribeNamespace` SHALL return `limits.blob_size_limit_error = 2097152` and
   `limits.memo_size_limit_error = 2097152`, the stock `limit.blobSize.error` and
   `limit.memoSize.error` (`2*1024*1024`) (`namespace_handler.go:918-922`;
   `common/dynamicconfig/constants.go:387-391, 397-401 @ v1.32.0`). These are the limits
   Tokeira already enforces (`crates/tokeira-kernel/src/limits.rs:15, 19`), so the edge
   SHALL read those constants rather than add new ones. `1.31.0` advertised the same
   values (`namespace_handler.go:873-874`; `constants.go:317-318, 327-328 @ v1.31.0`).
4. `DescribeNamespace` SHALL return `supports_schedules = true`, as `1.32.0` returns
   `frontend.enableSchedules`, whose stock value is `true` (`namespace_handler.go:923`;
   `constants.go:984-987 @ v1.32.0`), and Tokeira serves the schedule RPCs. `1.31.0` did
   the same (`namespace_handler.go:876 @ v1.31.0`).
5. `DescribeNamespace` SHALL return `capabilities.poller_autoscaling = true`, which
   `1.32.0` sets unconditionally (`namespace_handler.go:914 @ v1.32.0`), as `1.31.0` did
   (`namespace_handler.go:870 @ v1.31.0`).
6. THE capability-policy test SHALL pin every namespace value of criteria 1 to 5 and 7.
   Example: a `DescribeNamespace` on a new namespace returns limits
   `{blob_size_limit_error: 2097152, memo_size_limit_error: 2097152,
   workflow_task_completion_size_limit_error: 41943040}`, `supports_schedules: true` and
   `poller_autoscaling: true`.
7. `DescribeNamespace`, `ListNamespaces` and `UpdateNamespace` SHALL return the value of
   the gate that admits `PauseWorkflowExecution` as `capabilities.workflow_pause`.
   `1.32.0` reads one setting for both (`namespace_handler.go:905`;
   `workflow_handler.go:7554 @ v1.32.0`), and its default is `false`
   (`constants.go:3634-3638 @ v1.32.0`). Example: a production server answers
   `workflow_pause: false` and refuses the pause call; the conformance override turns
   both on together. `v132-lifecycle-fidelity` Requirement 10 owns the gate.
8. `GetSystemInfo` SHALL return `true` for `signal_and_query_header`,
   `internal_error_differentiation`, `activity_failure_include_heartbeat`,
   `supports_schedules`, `encoded_failure_attributes`, `build_id_based_versioning`,
   `upsert_memo`, `eager_workflow_start`, `sdk_metadata`,
   `count_group_by_execution_status`, `nexus` and `server_scaled_deployments`, and
   `false` for `server_scaled_provider_cloud_run`, which `1.32.0` never sets
   (`workflow_handler.go:3486-3499 @ v1.32.0`). `1.32.0` returns `nexus` as `true` when
   its frontend has an HTTP port (`service/frontend/fx.go:1035-1042 @ v1.32.0`). A test
   SHALL compare the service's whole answer.
9. A `GetSystemInfo` flag SHALL mean that the server knows the feature, whatever the
   operator's settings are. An older server leaves the field out, which reads as `false`
   (`workflow_handler.go:3483-3485 @ v1.32.0`). These four flags promise:

   | Flag | What a client can rely on |
   |---|---|
   | `activity_failure_include_heartbeat` | The heartbeat details sent with an activity failure reach the next attempt, even when they are newer than the last heartbeat. |
   | `supports_schedules` | Every schedule call is served. |
   | `upsert_memo` | A `ModifyWorkflowProperties` command changes the workflow's memo. A command that names no field is refused (`workflow-task-command-limits`, criterion 2.15). |
   | `server_scaled_deployments` | A deployment version's compute configuration is stored and returned. Whether a controller acts on it depends on `[policy.worker_compute] enabled`, which is off by default. |

### Requirement 8: Worker commands, stock posture

**User Story:** As an operator, I want worker commands off as they are in stock
`1.32.0`, and their calls refused with the stock text.

#### Acceptance Criteria

1. WHEN `FetchWorkerConfig` passes admission, THE edge SHALL return `UNIMPLEMENTED`
   `FetchWorkerConfig command is not enabled.` even without a worker selector
   (`service/frontend/workflow_handler.go:7491-7497 @ v1.32.0`).
2. WHEN `UpdateWorkerConfig` passes admission, THE edge SHALL return `UNIMPLEMENTED`
   `UpdateWorkerConfig command is not enabled.` even without `worker_config`
   (`service/frontend/workflow_handler.go:7499-7517 @ v1.32.0`).
3. THE runtime SHALL dispatch no worker command with the stock Cancel_Command_Gate
   (`service/history/workflow/mutable_state_impl.go:4674-4677` and
   `service/history/workflow/task_generator.go:583-586 @ v1.32.0`).
   Tokeira SHALL omit the unused worker control queue from activity state.
   Temporal stores it internally
   (`service/history/workflow/mutable_state_impl.go:4384 @ v1.32.0`).
4. WHEN the namespace name fits the byte limit and authentication succeeds,
   THE edge SHALL authorize the full method exactly once against the requested
   namespace, a read for `FetchWorkerConfig` and a write for `UpdateWorkerConfig`.
   IF denied, THEN THE edge SHALL return `PERMISSION_DENIED` without looking up
   the namespace (`common/api/metadata.go:190-191`,
   `common/authorization/interceptor.go:160-184,322-329 @ v1.32.0`).
5. WHEN authorization succeeds, THE edge SHALL check the namespace before
   refusing the disabled command on gRPC and both HTTP bindings. For example,
   an update in the unknown namespace `missing` returns `NOT_FOUND` with
   `Namespace missing is not found.` An empty name returns `INVALID_ARGUMENT`
   with `Namespace is empty.`
   (`service/frontend/fx.go:294-305,1064-1071`,
   `service/frontend/http_api_server.go:397-399,440-447`,
   `common/rpc/interceptor/redirection.go:259-275`, `common/rpc/interceptor/namespace.go:44-50`
   and `common/namespace/nsregistry/registry.go:327-330 @ v1.32.0`).

### Requirement 9: Event-group markers stored and served

**User Story:** As an SDK user, I want the markers my workflow attaches to a command to
appear on the event that command records, as `1.32.0` stores them.

#### Acceptance Criteria

1. WHEN a workflow task completes with a command that carries `event_group_markers`,
   THE kernel SHALL record those markers, unchanged and in order, on the event the
   command records: `ACTIVITY_TASK_SCHEDULED`, `TIMER_STARTED`,
   `ACTIVITY_TASK_CANCEL_REQUESTED`, `TIMER_CANCELED`, `MARKER_RECORDED`,
   `WORKFLOW_EXECUTION_COMPLETED`, `_FAILED`, `_CANCELED`, `_CONTINUED_AS_NEW`,
   `REQUEST_CANCEL_EXTERNAL_WORKFLOW_EXECUTION_INITIATED`,
   `SIGNAL_EXTERNAL_WORKFLOW_EXECUTION_INITIATED`,
   `START_CHILD_WORKFLOW_EXECUTION_INITIATED`, `UPSERT_WORKFLOW_SEARCH_ATTRIBUTES`,
   `WORKFLOW_PROPERTIES_MODIFIED`, `NEXUS_OPERATION_SCHEDULED` and
   `NEXUS_OPERATION_CANCEL_REQUESTED`
   (`workflow_task_completed_handler.go:290-388 @ v1.32.0`). Under the default
   configuration the two Nexus commands take the HSM handler, which copies the markers
   itself (`components/nexusoperations/workflow/commands.go:220-238, 299-307`;
   `chasm/lib/nexusoperation/config.go:38-55`;
   `chasm/lib/workflow/nexus_commands.go:36-46 @ v1.32.0`). Example: a start-timer
   command with one `label {id: "g1"}` marker yields a `TIMER_STARTED` event whose
   `event_group_markers` is that one marker.
2. WHEN a command records a second event (a cancel request that also cancels an
   unstarted activity), THE markers SHALL go on the first event only
   (`workflow_task_completed_handler.go:677-761 @ v1.32.0`).
3. THE markers of a protocol-message command SHALL be dropped, as `1.32.0` returns
   from that handler before copying (`workflow_task_completed_handler.go:331-332
   @ v1.32.0`).
4. THE markers SHALL be stored as sent: no validation, no size check, an unset
   variant kept as unset. `1.32.0` makes no check of them.
5. `GetWorkflowExecutionHistory`, its reverse form, and the history on a workflow-task
   poll SHALL return each recorded event's markers in field 304. A synthetic close
   event for a legacy client carries neither markers nor metadata. For example, a
   close-only read without `follows-next-run-id` returns an unannotated
   continued-as-new event when the completed event names a successor
   (`service/history/api/get_history_util.go:574-584,588-638 @ v1.32.0`).
6. Events that no command records SHALL carry no markers.
7. WHEN a command of a kind in criterion 1 carries `user_metadata`, THE kernel SHALL
   record it, unchanged, on the same event that receives the command's markers, and every
   history read SHALL return it on that event. `1.32.0` copies it next to the markers,
   with no gate and no check (`workflow_task_completed_handler.go:382-384`;
   `components/nexusoperations/workflow/commands.go:236, 306 @ v1.32.0`). Example: a
   start-timer command with `user_metadata.summary` "wait for payment" yields a
   `TIMER_STARTED` event whose `user_metadata.summary` is that payload. The protocol-message
   rule of criterion 3 applies to it too.

### Requirement 10: External storage

**User Story:** As an SDK user with external payload storage, I want my payloads and my
storage failures handled as `1.32.0` handles them.

#### Acceptance Criteria

1. THE server SHALL treat an `ExternalStorageReference` as payload content: it has no
   carrier in the API, and `1.32.0` neither reads nor validates it. Tokeira SHALL keep
   payload bytes and metadata as sent, as it does today.
2. WHEN `RespondWorkflowTaskFailed` reports any cause other than
   `WORKFLOW_TASK_FAILED_CAUSE_GRPC_MESSAGE_TOO_LARGE`, THE `WORKFLOW_TASK_FAILED` event
   SHALL record that cause's number verbatim, including causes Tokeira's kernel does not
   name and numbers the API does not define. `1.32.0` passes `request.GetCause()` to the
   event unchanged (`service/history/api/respondworkflowtaskfailed/api.go:84-130
   @ v1.32.0`).
   Example: a worker reporting `WORKFLOW_TASK_FAILED_CAUSE_EXTERNAL_STORAGE_FAILURE` (38),
   or `WORKFLOW_TASK_FAILED_CAUSE_BAD_COMPLETE_WORKFLOW_EXECUTION_ATTRIBUTES` (7), gets a
   `WORKFLOW_TASK_FAILED` event with cause 38, or 7.
2a. `WORKFLOW_TASK_FAILED_CAUSE_GRPC_MESSAGE_TOO_LARGE` SHALL keep terminating the run,
   as `1.32.0` does (`api.go:88-101 @ v1.32.0`) and Tokeira already does.
3. THE server SHALL never itself produce cause 38, cause 40
   (`REQUEST_TOO_LARGE`) or a `WorkflowTaskCompletionBufferLostFailure`; in `1.32.0`
   all three need pagination or an SDK report
   (`respondworkflowtaskcompleted/api.go:383-389 @ v1.32.0`).

### Requirement 11: Registry, ledger and documentation

**User Story:** As the integration seat, I want every skip and decision of this spec recorded
where the campaign records them.

#### Acceptance Criteria

1. THE following SHALL be Registry_Skips citing the switched-off gate and the umbrella's
   out-of-scope rule for features that `1.32.0` ships off: every
   `TestTimeSkippingTestSuite` leaf except `TestTimeSkipping_FeatureDisabled`; every
   leaf of `TestTimeSkippingFastForwardFunctionalSuite` and
   `TestTimeSkippingPropagationTestSuite`; every `TestWorkflowCompletionPaginationTestSuite`
   leaf except `TestPaginationDisabledRejected`; every leaf of
   `TestWorkerCommandsTaskSuite`; and `TestDispatchCancelToWorkerWithEagerActivity`.
   Each leaf enables its gate (for example `tests/timeskipping_test.go:74`,
   `tests/workflow_completion_pagination_test.go:50`,
   `tests/worker_commands_task_test.go:38 @ v1.32.0`).
2. `TestTimeSkipping_FeatureDisabled` and `TestPaginationDisabledRejected` SHALL pass
   (`tests/timeskipping_test.go:51-69`;
   `tests/workflow_completion_pagination_test.go:276-292 @ v1.32.0`).
3. THE classification ledger SHALL keep every key of the Contract Policy table
   as pinned behavioural constants owned by this spec, with no conformance override.
4. `crates/tokeira-edge/UNSUPPORTED_FIELDS.md` SHALL omit the rows for
   `page_number`, `intermediate_page` and `Command.event_group_markers`.
   The `PollWorkflowExecutionTimeSkippingRequest` row SHALL describe the execution
   and namespace checks before the refusal
   (`service/frontend/workflow_handler.go:7608-7625 @ v1.32.0`).
   The start and options rows SHALL describe the stock `time_skipping_config`
   refusal. The field list SHALL distinguish supported priority updates and
   explain that an `ExternalStorageReference` travels inside payload bytes.
5. THE Ledger SHALL gain rows for the six suites with their pass, fail and
   classified-skip counts.
