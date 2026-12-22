# Requirements Document

## Introduction

This feature adds a Temporal-compatible gRPC transport layer to Tokeira, wiring the existing `tokeira-edge` service layer and `tokeira-proto` generated bindings into a real tonic gRPC server. The edge crate already contains `WorkflowService`, `OperatorService`, and `HealthService` with interceptors, routing, long-poll gating, namespace resolution, and translate DTOs. The proto crate already contains Temporal-compatible protobuf definitions with tonic server/client codegen. What is missing is the glue: tonic `Service` trait implementations that accept proto request types, translate them through the existing edge services, and return proto response types — plus the server bootstrap that binds to a TCP port and serves traffic.

The scope is deliberately narrow: wire the existing internal service layer to gRPC, add gRPC-appropriate error mapping, and make `tokeirad` start a real gRPC server. This does not add new workflow semantics, new kernel commands, or new storage capabilities.

Requirements 1–8 cover the initial gRPC transport milestone: workflow task polling, start/signal/describe/list/count, operator service, error mapping, metadata extraction, server bootstrap, proto translation, long-poll behavior, and runtime adapter wiring. Requirements 9–12 extend the transport to cover activity endpoints (poll, complete, fail, heartbeat) and advanced workflow endpoints (terminate, cancel, query, update).

## Glossary

- **Edge_Server**: The tonic-based gRPC server process that accepts Temporal-compatible RPCs and delegates to the existing edge service layer.
- **WorkflowService_Adapter**: The tonic `WorkflowService` server trait implementation that bridges proto request/response types to the existing `tokeira_edge::WorkflowService`.
- **OperatorService_Adapter**: The tonic `OperatorService` server trait implementation that bridges proto request/response types to the existing `tokeira_edge::OperatorService`.
- **HealthService_Adapter**: Not included in the initial gRPC transport. Health is served via `OperatorService::GetClusterInfo`. A dedicated gRPC health endpoint may be added in a future milestone.
- **Proto_Translator**: The conversion layer in `tokeira-edge::grpc::translate` that maps between proto wire types and `tokeira-edge::translate` DTOs. Lives in the edge crate (not tokeira-proto) to avoid a dependency cycle.
- **Error_Mapper**: The component that translates `EdgeError` variants into appropriate gRPC status codes and error details.
- **Server_Builder**: The bootstrap component in `tokeirad` that constructs the tonic `Server`, registers service implementations, and binds to a configurable address.
- **WorkflowRuntimeApi**: The async trait in `tokeira_edge::workflow_service` that abstracts the runtime behind the edge service layer. The `RuntimeAdapter` in `tokeira-edge::grpc::runtime_adapter` implements this trait by delegating to `TokeiraRuntime`.
- **ActivityTaskToken**: An opaque token encoding `run_key`, `activity_id`, `schedule_event_id`, `attempt`, and `shard_epoch`, serialized as bytes in the proto response and deserialized from bytes in completion/failure/heartbeat requests.
- **LongPollGate**: The edge's count of open task polls (workflow, activity and Nexus together), kept only when the operator sets the emergency poll cap (`emergency.cap_poll_admission`). Over the cap a task poll is refused at once; without a cap every task poll is admitted.

## Requirements

### Requirement 1: WorkflowService gRPC Adapter

**User Story:** As a Temporal SDK user, I want to call Tokeira's WorkflowService over gRPC using standard Temporal proto definitions, so that existing Temporal SDKs and tooling work without modification.

#### Acceptance Criteria

1. WHEN a `StartWorkflowExecution` gRPC request is received, THE WorkflowService_Adapter SHALL translate the proto request into the existing edge `StartWorkflowExecutionRequest`, invoke `WorkflowService::start_workflow_execution`, and return a proto `StartWorkflowExecutionResponse`.
2. WHEN a `SignalWorkflowExecution` gRPC request is received, THE WorkflowService_Adapter SHALL translate the proto request into the existing edge `SignalWorkflowExecutionRequest`, invoke `WorkflowService::signal_workflow_execution`, and return a proto `SignalWorkflowExecutionResponse`.
3. WHEN a `PollWorkflowTaskQueue` gRPC request is received, THE WorkflowService_Adapter SHALL translate the proto request into the existing edge `PollWorkflowTaskQueueRequest`, invoke `WorkflowService::poll_workflow_task_queue`, and return a proto `PollWorkflowTaskQueueResponse`.
4. WHEN a `RespondWorkflowTaskCompleted` gRPC request is received, THE WorkflowService_Adapter SHALL translate the proto request into the existing edge `RespondWorkflowTaskCompletedRequest`, invoke `WorkflowService::respond_workflow_task_completed`, and return a proto `RespondWorkflowTaskCompletedResponse`.
5. WHEN a `DescribeWorkflowExecution` gRPC request is received, THE WorkflowService_Adapter SHALL translate the proto request, invoke `WorkflowService::describe_workflow_execution`, and return a proto `DescribeWorkflowExecutionResponse`.
6. WHEN a `ListWorkflowExecutions` gRPC request is received, THE WorkflowService_Adapter SHALL translate the proto request, invoke `WorkflowService::list_workflow_executions`, and return a proto `ListWorkflowExecutionsResponse`.
7. WHEN a `CountWorkflowExecutions` gRPC request is received, THE WorkflowService_Adapter SHALL translate the proto request, invoke `WorkflowService::count_workflow_executions`, and return a proto `CountWorkflowExecutionsResponse`.

### Requirement 2: OperatorService gRPC Adapter

**User Story:** As a platform operator, I want to call Tokeira's OperatorService over gRPC, so that I can manage cluster metadata and search attributes using standard Temporal tooling.

#### Acceptance Criteria

1. WHEN a `GetClusterInfo` gRPC request is received, THE OperatorService_Adapter SHALL invoke `OperatorService::cluster_info` and return a proto `GetClusterInfoResponse`.
2. WHEN an `AddSearchAttributes` gRPC request is received, THE OperatorService_Adapter SHALL translate the proto attribute map, invoke `OperatorService::upsert_search_attribute` for each attribute, and return a proto `AddSearchAttributesResponse`.
3. WHEN a `ListSearchAttributes` gRPC request is received, THE OperatorService_Adapter SHALL invoke `OperatorService::list_search_attributes` and return a proto `ListSearchAttributesResponse` with system and custom attribute maps.

### Requirement 3: gRPC Error Mapping

**User Story:** As a Temporal SDK user, I want gRPC errors from Tokeira to use standard gRPC status codes, so that SDK retry logic and error handling work correctly.

#### Acceptance Criteria

1. WHEN an `EdgeError::BadRequest` occurs, THE Error_Mapper SHALL return gRPC status `INVALID_ARGUMENT` with the error message.
2. WHEN an `EdgeError::Unauthorized` occurs, THE Error_Mapper SHALL return gRPC status `UNAUTHENTICATED` with the error message.
3. WHEN an `EdgeError::Forbidden` occurs, THE Error_Mapper SHALL return gRPC status `PERMISSION_DENIED` with the error message.
4. WHEN an `EdgeError::NamespaceNotFound` or `EdgeError::WorkflowNotFound` occurs, THE Error_Mapper SHALL return gRPC status `NOT_FOUND` with the error message.
5. WHEN an `EdgeError::TooManyLongPolls` occurs, THE Error_Mapper SHALL return gRPC status `RESOURCE_EXHAUSTED` with a `ResourceExhaustedFailure` detail, cause `CONCURRENT_LIMIT` and scope `NAMESPACE` (`ErrNamespaceCountLimitServerBusy`, `common/rpc/interceptor/concurrent_request_limit.go @ v1.32.0`).
6. WHEN an `EdgeError::Internal` occurs, THE Error_Mapper SHALL return gRPC status `INTERNAL` with the error message.
7. THE WorkflowService_Adapter SHALL NOT make a task poll wait for admission, so no task poll is refused with `DEADLINE_EXCEEDED` for admission ([load-driven-admission](../load-driven-admission/requirements.md), Requirement 6).
8. WHEN an `EdgeError::NamespaceDeleted` occurs, THE Error_Mapper SHALL return gRPC status `FAILED_PRECONDITION` with the error message.

### Requirement 4: gRPC Metadata Extraction

**User Story:** As a Temporal SDK user, I want my request metadata (request IDs, authorization headers) to flow through gRPC into the edge interceptor pipeline, so that authentication, authorization, and request tracing work end-to-end.

#### Acceptance Criteria

1. THE WorkflowService_Adapter SHALL extract gRPC metadata from the tonic `Request` and convert it into an `http::HeaderMap` before passing it to the edge service methods.
2. WHEN a gRPC request includes an `x-request-id` metadata entry, THE WorkflowService_Adapter SHALL preserve that value through to the edge interceptor pipeline.
3. WHEN a gRPC request includes `authorization` metadata, THE WorkflowService_Adapter SHALL include it in the `HeaderMap` passed to the edge interceptors.

### Requirement 5: Server Bootstrap and Configuration

**User Story:** As a platform operator, I want `tokeirad` to start a gRPC server on a configurable address, so that I can run Tokeira as a real service accepting Temporal SDK connections.

#### Acceptance Criteria

1. THE Server_Builder SHALL construct a tonic `Server` with the WorkflowService_Adapter and OperatorService_Adapter registered.
2. THE Server_Builder SHALL bind the gRPC server to a configurable socket address, defaulting to `[::1]:7233` (the standard Temporal port).
3. WHEN the server starts successfully, THE Server_Builder SHALL log the bound address at info level.
4. THE Server_Builder SHALL enable gRPC reflection using the file descriptor sets already generated by `tokeira-proto`, so that tools like `grpcurl` can discover available services.
5. IF the server fails to bind to the configured address, THEN THE Server_Builder SHALL return an error with a descriptive message including the attempted address.

### Requirement 6: Proto-to-Edge Translation Layer

**User Story:** As a developer extending Tokeira, I want clean bidirectional translation between proto wire types and edge DTOs, so that the gRPC adapter stays thin and the translation logic is reusable and testable.

#### Acceptance Criteria

1. THE Proto_Translator SHALL convert `workflowservice::StartWorkflowExecutionRequest` into `translate::StartWorkflowExecutionRequest` using conversion helpers owned by `tokeira-edge::grpc::translate` for payloads, memo, search attributes, and task queue.
2. THE Proto_Translator SHALL convert `translate::StartWorkflowExecutionResponse` into `workflowservice::StartWorkflowExecutionResponse`.
3. THE Proto_Translator SHALL convert `workflowservice::PollWorkflowTaskQueueRequest` into `translate::PollWorkflowTaskQueueRequest` with appropriate defaults for timeout and sticky TTL.
4. THE Proto_Translator SHALL convert `translate::PollWorkflowTaskQueueResponse` into `workflowservice::PollWorkflowTaskQueueResponse`, including task token bytes, workflow execution identity, started event ID, and attempt. History serialization is deferred to a follow-up milestone; the initial implementation returns an empty history.
5. THE Proto_Translator SHALL convert `workflowservice::RespondWorkflowTaskCompletedRequest` into `translate::RespondWorkflowTaskCompletedRequest`, translating each proto `Command` into the corresponding `WorkflowCommand` variant.
6. THE Proto_Translator SHALL convert proto `Command` messages with `schedule_activity`, `start_timer`, `complete_workflow`, `fail_workflow`, `upsert_search_attributes`, and `upsert_memo` attributes into the corresponding `WorkflowCommand` variants.
7. IF a proto `Command` message has no recognized `attributes` variant set, THEN THE Proto_Translator SHALL return a conversion error.
8. FOR ALL valid edge DTOs whose fields are in scope for the initial gRPC transport milestone, converting to proto and back to edge DTO SHALL produce an equivalent value. DTO fields explicitly deferred in this milestone, such as poll-response history payloads, are excluded from this round-trip requirement until that transport is implemented.

### Requirement 7: Long-Poll gRPC Behavior

**User Story:** As a Temporal worker, I want `PollWorkflowTaskQueue` to behave as a long-poll over gRPC, so that I receive tasks with minimal latency without busy-polling.

#### Acceptance Criteria

1. WHEN a `PollWorkflowTaskQueue` request is received and no task is immediately available, THE WorkflowService_Adapter SHALL hold the gRPC stream open until a task becomes available or the poll timeout expires.
2. WHEN the poll timeout expires without a task becoming available, THE WorkflowService_Adapter SHALL return an empty response (default `PollWorkflowTaskQueueResponse`) rather than an error.
3. WHERE the emergency poll cap is set, IF a task poll would take the open task polls past it, THEN THE WorkflowService_Adapter SHALL refuse the poll at once with `EdgeError::TooManyLongPolls`, straight after authorization and before the deadline and task-queue checks (criteria 6, 8 and 9). Without the cap, no task poll is refused for the number already open ([load-driven-admission](../load-driven-admission/requirements.md), Requirement 6).
4. WHEN a `PollWorkflowTaskQueue`, `PollActivityTaskQueue` or `PollNexusTaskQueue` request carries a gRPC deadline, THE WorkflowService_Adapter SHALL wait for a task until one second before that deadline, and never longer than the poll's wait cap. The wait cap is 60 seconds less a random cut, drawn once for each poll where its wait is decided, uniformly from zero up to but not reaching 10 seconds, so that idle polls that began together do not all end together (`pollTask`, `service/matching/matching_engine.go:75-82, 3036-3050`; `backoff.FullJitter`, `common/backoff/jitter.go:5-8 @ v1.32.0`). For example, a poll with a 10-second deadline waits 9 seconds, and a poll with a 5-minute deadline waits between 50 and 60 seconds. Each time a poll discards a task it was handed and waits for another, the wait cap and its cut are computed again, and the wait again ends one second before the caller's deadline (`matching_engine.go:3036-3050 @ v1.32.0`): a poll with a 70-second deadline that discards a task 40 seconds in waits up to 29 more seconds.
5. WHEN an admitted task poll's gRPC deadline leaves one second or less by the time the poll would wait, THE WorkflowService_Adapter SHALL return the empty response at once, without waiting, as v1.31.0's frontend does (`service/frontend/workflow_handler.go @ v1.31.0`).
6. WHEN a `PollWorkflowTaskQueue`, `PollActivityTaskQueue` or `PollNexusTaskQueue` request carries no gRPC deadline, THE WorkflowService_Adapter SHALL refuse it with gRPC status `INVALID_ARGUMENT` and the message "Context timeout is not set.", at the point where it checks for a deadline that is too short (criterion 8), as v1.31.0 does (`ValidateLongPollContextTimeoutIsSet`, `common/util.go`; `service/frontend/workflow_handler.go @ v1.31.0`). For example, a worker that polls without a call timeout is refused at once instead of waiting 60 seconds.
7. WHEN a task poll is matched to a task, THE runtime SHALL give the task's start 10 seconds of its own, however little of the poll's wait remains, and SHALL end the start at the caller's deadline if that comes first (`service/matching/matching_engine.go @ v1.31.0`).
8. WHEN a `PollWorkflowTaskQueue`, `PollActivityTaskQueue` or `PollNexusTaskQueue` request carries a gRPC deadline that leaves less than two seconds once the request is authorized, THE WorkflowService_Adapter SHALL refuse it with gRPC status `FAILED_PRECONDITION` and the message "Context timeout is too short.", before the poll records its worker, heartbeats or poller (`ValidateLongPollContextTimeout`, `common/util.go`; `MinLongPollTimeout`, `common/constants.go @ v1.31.0`). For example, a poll with a 1.5-second deadline is refused, and a poll with a 3-second deadline waits about two seconds.
9. WHEN a `PollWorkflowTaskQueue`, `PollActivityTaskQueue` or `PollNexusTaskQueue` request names no task queue, or names one with an empty name, THE WorkflowService_Adapter SHALL refuse it with gRPC status `INVALID_ARGUMENT` and the message "taskQueue is not set" or "missing task queue name" respectively, and SHALL make this check after authorization and the deadline checks, as v1.31.0's handlers order it (`tqid.NormalizeAndValidate`, `common/tqid/task_queue_validator.go`; `service/frontend/workflow_handler.go @ v1.31.0`). For example, a poll with no task queue and a one-second deadline is refused with "Context timeout is too short.", the same poll with a five-second deadline with "taskQueue is not set", and a poll on a queue named with spaces is admitted.

### Requirement 8: Runtime Adapter Wiring

**User Story:** As a developer, I want the existing `TokeiraRuntime` to be wired as the `WorkflowRuntimeApi` implementation behind the gRPC server, so that gRPC requests drive real workflow transitions through the kernel and storage.

#### Acceptance Criteria

1. THE Server_Builder SHALL create a `WorkflowRuntimeApi` adapter that delegates to the existing `TokeiraRuntime`.
2. THE Server_Builder SHALL create an `ExecutionResolver` backed by the existing storage layer's current-run and execution-summary data, so that `DescribeWorkflowExecution` and `SignalWorkflowExecution` observe authoritative workflow identity without a separate in-memory source of truth.
3. THE Server_Builder SHALL wire the `InMemoryStore`, `TokeiraRuntime`, storage-backed `ExecutionResolver`, edge services, and gRPC adapters together in `tokeirad` so that a `StartWorkflowExecution` gRPC call results in a committed workflow transition in the in-memory store and subsequent describe/signal requests resolve against that same committed state.


### Requirement 9: Activity Endpoint gRPC Adapters

**User Story:** As a Temporal worker, I want to poll for activity tasks, report completions, report failures, and send heartbeats over gRPC, so that activity execution works end-to-end through the Tokeira gRPC server.

#### Acceptance Criteria

1. WHEN a `PollActivityTaskQueue` gRPC request is received, THE WorkflowService_Adapter SHALL extract gRPC metadata, translate the proto request into an edge `PollActivityTaskQueueRequest`, invoke `WorkflowService::poll_activity_task_queue`, and return a proto `PollActivityTaskQueueResponse`.
2. WHEN a `PollActivityTaskQueue` request is received and no activity task is immediately available, THE WorkflowService_Adapter SHALL hold the gRPC stream open until a task becomes available or the poll timeout expires, using the same LongPollGate as `PollWorkflowTaskQueue`.
3. WHEN the activity poll timeout expires without a task becoming available, THE WorkflowService_Adapter SHALL return an empty response (default `PollActivityTaskQueueResponse`) rather than an error.
4. WHEN a `RespondActivityTaskCompleted` gRPC request is received, THE WorkflowService_Adapter SHALL extract gRPC metadata, translate the proto request into an edge `RespondActivityTaskCompletedRequest`, invoke `WorkflowService::respond_activity_task_completed`, and return a proto `RespondActivityTaskCompletedResponse`.
5. WHEN a `RespondActivityTaskFailed` gRPC request is received, THE WorkflowService_Adapter SHALL extract gRPC metadata, translate the proto request into an edge `RespondActivityTaskFailedRequest`, invoke `WorkflowService::respond_activity_task_failed`, and return a proto `RespondActivityTaskFailedResponse`.
6. WHEN a `RecordActivityTaskHeartbeat` gRPC request is received, THE WorkflowService_Adapter SHALL extract gRPC metadata, translate the proto request into an edge `RecordActivityTaskHeartbeatRequest`, invoke `WorkflowService::record_activity_task_heartbeat`, and return a proto `RecordActivityTaskHeartbeatResponse`.

### Requirement 10: Advanced Workflow Endpoint gRPC Adapters

**User Story:** As a Temporal SDK user, I want to terminate, cancel, query, and update workflows over gRPC, so that the full workflow lifecycle management is available through the Tokeira gRPC server.

#### Acceptance Criteria

1. WHEN a `TerminateWorkflowExecution` gRPC request is received, THE WorkflowService_Adapter SHALL extract gRPC metadata, translate the proto request into an edge `TerminateWorkflowExecutionRequest`, invoke `WorkflowService::terminate_workflow_execution`, and return a proto `TerminateWorkflowExecutionResponse`.
2. WHEN a `RequestCancelWorkflowExecution` gRPC request is received, THE WorkflowService_Adapter SHALL extract gRPC metadata, translate the proto request into an edge `RequestCancelWorkflowExecutionRequest`, invoke `WorkflowService::request_cancel_workflow_execution`, and return a proto `RequestCancelWorkflowExecutionResponse`.
3. WHEN a `QueryWorkflow` gRPC request is received, THE WorkflowService_Adapter SHALL extract gRPC metadata, translate the proto request into an edge `QueryWorkflowRequest`, invoke `WorkflowService::query_workflow`, and return a proto `QueryWorkflowResponse`.
4. WHEN an `UpdateWorkflowExecution` gRPC request is received, THE WorkflowService_Adapter SHALL extract gRPC metadata, translate the proto request into an edge `UpdateWorkflowExecutionRequest`, invoke `WorkflowService::update_workflow_execution`, and return a proto `UpdateWorkflowExecutionResponse`.
5. WHEN a valid `TerminateWorkflowExecutionRequest.links` list is supplied, THE system SHALL preserve the list on the outer `WorkflowExecutionTerminated` history event in request order.
6. WHEN a valid `RequestCancelWorkflowExecutionRequest.links` list is supplied and the cancellation request authors an event, THE system SHALL preserve the list on the outer `WorkflowExecutionCancelRequested` history event in request order.
7. IF either lifecycle request contains a link rejected by the v1.31.0 link validator, THE WorkflowService_Adapter SHALL return `INVALID_ARGUMENT` without authoring a lifecycle history event.

Ground truth: both request fields are defined in
`proto/upstream/temporal/api/workflowservice/v1/request_response.proto`.
`service/history/api/terminateworkflow/api.go` passes termination links to
`workflow.TerminateWorkflow`, and
`service/history/historybuilder/event_factory.go` assigns cancellation links to
the outer event (`event.Links`), all at v1.31.0.

### Requirement 11: Extended WorkflowRuntimeApi Trait and Runtime Adapter

**User Story:** As a developer, I want the `WorkflowRuntimeApi` trait to expose all runtime methods needed by the new gRPC endpoints, so that the edge service layer can delegate activity and advanced workflow operations to the runtime without bypassing the trait abstraction.

#### Acceptance Criteria

1. THE WorkflowRuntimeApi trait SHALL include a `poll_activity_task` method that accepts a `QueueKey`, `WorkerIdentity`, and timeout `Duration`, and returns `Result<Option<StartedActivityTask>>`.
2. THE WorkflowRuntimeApi trait SHALL include a `complete_activity_task` method that accepts an `ActivityTaskToken` and result `Payloads`, and returns `Result<WorkflowMutationOutcome>`.
3. THE WorkflowRuntimeApi trait SHALL include a `fail_activity_task` method that accepts an `ActivityTaskToken`, failure message `String`, and optional failure error type `String`, and returns `Result<()>`.
4. THE WorkflowRuntimeApi trait SHALL include a `record_activity_heartbeat` method that accepts an `ActivityTaskToken`, and returns `Result<bool>` where the boolean indicates whether cancellation has been requested.
5. THE WorkflowRuntimeApi trait SHALL include a `terminate_workflow` method that accepts a `RunKey` and a `TerminateRequest`, and returns `Result<WorkflowMutationOutcome>`.
6. THE WorkflowRuntimeApi trait SHALL include a `cancel_workflow` method that accepts a `RunKey` and a `CancelRequest`, and returns `Result<WorkflowMutationOutcome>`.
7. THE WorkflowRuntimeApi trait SHALL include a `query_workflow` method that accepts an `ExecutionRef`, query type `String`, query args `Payloads`, and timeout `Duration`, and returns `Result<QueryResult>`.
8. THE WorkflowRuntimeApi trait SHALL include an `update_workflow` method that accepts an `ExecutionRef`, update ID `String`, update name `String`, input `Payloads`, `RequestContext`, timeout `Duration`, and `UpdateWaitPolicy`, and returns `Result<UpdateOutcome>`.
9. THE RuntimeAdapter SHALL implement each new `WorkflowRuntimeApi` method by delegating to the corresponding `TokeiraRuntime` method, applying the same `commit_result_to_outcome` conversion for methods that return `CommitResult`, and the same `execution_for_run` resolution for methods that require an `ExecutionRef`.

### Requirement 12: Proto-to-Edge Translation for New Endpoints

**User Story:** As a developer extending Tokeira, I want clean bidirectional translation between proto wire types and edge DTOs for the new activity and advanced workflow endpoints, so that the gRPC adapter stays thin and the translation logic is reusable and testable.

#### Acceptance Criteria

1. THE Proto_Translator SHALL convert `workflowservice::PollActivityTaskQueueRequest` into an edge `PollActivityTaskQueueRequest` with namespace, task queue, worker identity, and appropriate timeout defaults.
2. THE Proto_Translator SHALL convert an edge `PollActivityTaskQueueResponse` (wrapping `StartedActivityTask`) into `workflowservice::PollActivityTaskQueueResponse`, including task token bytes, activity ID, activity type, input payloads, attempt number, schedule-to-close timeout, start-to-close timeout, and heartbeat timeout.
3. THE Proto_Translator SHALL convert `workflowservice::RespondActivityTaskCompletedRequest` into an edge `RespondActivityTaskCompletedRequest` by deserializing the task token bytes into an `ActivityTaskToken` and extracting the result payloads.
4. THE Proto_Translator SHALL convert `workflowservice::RespondActivityTaskFailedRequest` into an edge `RespondActivityTaskFailedRequest` by deserializing the task token bytes into an `ActivityTaskToken` and extracting the failure message and optional error type. The request's checks of the failure's kind and of the identity's length, and an absent failure, are stated in `edge-failure-objects` Requirements 2.7 and 2.8. The task responses `RespondWorkflowTaskCompleted`, `RespondWorkflowTaskFailed`, `RespondActivityTaskCompleted`, `RespondActivityTaskFailed` and `RespondActivityTaskCanceled` SHALL refuse an `identity` over 1,000 bytes with `INVALID_ARGUMENT` and the text `Identity length exceeds limit.` (`service/frontend/workflow_handler.go:1164, 1227, 1599, 1795, 2008 @ v1.31.0`): RespondWorkflowTaskCompleted before its task token is read, the others once the token is admitted.
5. THE Proto_Translator SHALL convert `workflowservice::RecordActivityTaskHeartbeatRequest` into an edge `RecordActivityTaskHeartbeatRequest` by deserializing the task token bytes into an `ActivityTaskToken`.
6. THE Proto_Translator SHALL convert an edge `RecordActivityTaskHeartbeatResponse` into `workflowservice::RecordActivityTaskHeartbeatResponse`, including the cancellation-requested boolean.
7. THE Proto_Translator SHALL convert `workflowservice::TerminateWorkflowExecutionRequest` into an edge `TerminateWorkflowExecutionRequest` with namespace, workflow ID, reason, details, identity, and links.
8. THE Proto_Translator SHALL convert `workflowservice::RequestCancelWorkflowExecutionRequest` into an edge `RequestCancelWorkflowExecutionRequest` with namespace, workflow ID, reason, identity, and links.
9. THE Proto_Translator SHALL convert `workflowservice::QueryWorkflowRequest` into an edge `QueryWorkflowRequest` with namespace, workflow ID, query type, and query args.
10. THE Proto_Translator SHALL convert an edge `QueryWorkflowResponse` into `workflowservice::QueryWorkflowResponse`, including the query result payloads.
11. THE Proto_Translator SHALL convert `workflowservice::UpdateWorkflowExecutionRequest` into an edge `UpdateWorkflowExecutionRequest` with namespace, workflow ID, update ID, update name, input payloads, and wait policy.
12. THE Proto_Translator SHALL convert an edge `UpdateWorkflowExecutionResponse` into `workflowservice::UpdateWorkflowExecutionResponse`, including the outcome (accepted event ID, completion result, or rejection failure).
13. IF a task token deserialization fails in any activity completion, failure, or heartbeat translation, THEN THE Proto_Translator SHALL return a conversion error.
14. THE proto `service.proto` file SHALL be extended with RPC definitions for `PollActivityTaskQueue`, `RespondActivityTaskCompleted`, `RespondActivityTaskFailed`, `RecordActivityTaskHeartbeat`, `TerminateWorkflowExecution`, `RequestCancelWorkflowExecution`, `QueryWorkflow`, and `UpdateWorkflowExecution`, along with the corresponding request and response message types.
15. FOR ALL valid edge DTOs for the new endpoints, converting to proto and back to edge DTO SHALL produce an equivalent value, excluding fields explicitly deferred (such as activity heartbeat details payloads).
16. IF a terminate or request-cancel link fails the count, size, variant, or required-identity-field rules, THEN THE Proto_Translator SHALL return a conversion error before invoking the runtime. The rules are those of `api-conformance-start-fields` criterion 6.10 (`common/links/validator.go:14-65 @ v1.32.0`).

### Requirement 13: A Call Past Its Deadline

**User Story:** As a Temporal client, I want a call that outlives its deadline to end with a deadline error, so that my retry and timeout handling sees the same status from Tokeira as from Temporal.

#### Acceptance Criteria

1. WHEN a gRPC call to a Temporal service carries a `grpc-timeout` and has no answer when that time has passed, THE gRPC server SHALL end the call with gRPC status `DEADLINE_EXCEEDED` and the message "context deadline exceeded", the status a v1.32.0 server's handler reports when its call's deadline passes (`status.FromContextError`, `google.golang.org/grpc@v1.83.2/status/status.go:151-157`; `common.IsContextDeadlineExceededErr`, `common/util.go:324-328 @ v1.32.0`). For example, an update that waits for a workflow task that never completes, on a call with a 5-second timeout, ends after 5 seconds with `DEADLINE_EXCEEDED`, not `CANCELLED`.
2. THE gRPC server SHALL give a call that is answered before its deadline that answer unchanged, and SHALL apply criterion 1 to calls on both the plain and TLS listeners and on an embedded listener.
3. THE gRPC server SHALL leave untouched a call that carries no `grpc-timeout` or one it cannot read, a call to a service outside `temporal.api`, such as the node-to-node services, and a gRPC-Web or HTTP API call.

Tokeira always sends `DEADLINE_EXCEEDED` to give public gRPC calls a consistent deadline status. When the deadline passes during a handler, the v1.32.0 server also resets the stream. The reset races the handler's status (`internal/transport/http2_server.go:602-609` and `status/status.go:151-157` in google.golang.org/grpc v1.83.2). A call made in process without a listener has no deadline timer.

### Requirement 14: A Client of an Unsupported Version

**User Story:** As a Temporal user, I want a client that is too new for the server, or that works only with other servers, to be refused with the reason, so that I learn of the mismatch at the first call and not from a later fault.

A client names itself in `client-name`, its version in `client-version`, and the server versions it works with in `supported-server-versions`. v1.32.0 knows eight clients, each with the versions it supports. `GetClusterInfo` lists them (`common/headers/version_checker.go:44-53 @ v1.32.0`).

#### Acceptance Criteria

1. WHEN a call names one of the eight clients with a version outside that client's range, THE edge SHALL refuse it with `FAILED_PRECONDITION`, a `ClientVersionNotSupportedFailure` detail and the message "Client version {version} is not supported. Server supports {client} versions: {range}". For example, `temporal-go` `2.0.0` is refused because the range is `<2.0.0`, and `temporal-ui` `2.40.0` passes.
2. WHEN the version of one of the eight clients cannot be read, THE edge SHALL refuse the call with `INVALID_ARGUMENT` "Unable to parse client version: {reason}".
3. WHEN a call that names a client and its version also names server versions that do not include the server version Tokeira matches, THE edge SHALL refuse it with `FAILED_PRECONDITION`, a `ServerVersionNotSupportedFailure` detail and the message "Server version {version} is not supported. Client supports server versions: {range}". Server versions that cannot be read SHALL get `INVALID_ARGUMENT` "Unable to parse supported server versions: {reason}".
4. THE edge SHALL let every other caller pass: one that names no client or no version, and one of another client whatever its version. Python's SDK is not among the eight.
5. THE edge SHALL read versions and ranges as `github.com/blang/semver/v4` does. A pre-release compares below its release, so `2.0.0-rc.1` is within `<2.0.0`.
6. THE check SHALL come after authorization and after the namespace's state, and before the handler. It SHALL cover every gRPC and HTTP API call of the Temporal services (`common/rpc/interceptor/sdk_version.go:34-49` and `service/frontend/fx.go:285-314 @ v1.32.0`).
7. THE four batch operation calls that start, stop, describe and list SHALL check the server versions even if the caller names no client (`service/frontend/workflow_handler.go:5737,6043,6086,6216 @ v1.32.0`).
8. THE Nexus dispatch and completion endpoints SHALL check the client that a `User-Agent` of the form `{client}/v{version}` names. They SHALL refuse it with a Nexus `BAD_REQUEST` that carries the same message, and complete or dispatch nothing (`service/frontend/nexus_handler.go:139-155,247` and `service/frontend/nexus_completion_http_handler.go:514-526,668-671 @ v1.32.0`).
