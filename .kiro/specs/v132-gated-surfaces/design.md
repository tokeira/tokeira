# Design Document: v132 Gated Surfaces

## Overview

Temporal `1.32.0` ships time skipping, paginated workflow-task completion and worker
commands switched off. With each switch off, the server answers a fixed refusal at a
fixed point in its request checks. Tokeira gives the same answer at the same point and
does not build the feature. Two surfaces have no switch: event-group markers, which
`1.32.0` copies from a command onto its event, and the external-storage failure cause,
which it records as reported. Tokeira serves both.

## Architecture departures

- **One translation pass, not frontend then history.** `1.32.0` makes some checks in
  the frontend and others in history after loading the run. Tokeira's edge
  translators make the frontend's checks in order and carry each history-side fault
  with the request until the run is found, as the options call already does
  (`crates/tokeira-edge/src/grpc/translate.rs:1545-1667`). Time-skipping refusals are
  frontend checks, so they become translation faults placed in the frontend's order.
  The partial-path refusal is a history check, so it joins the carried merge fault.
- **Time skipping stays disabled.** Temporal checks the namespace setting
  `frontend.WorkflowTimeSkippingEnabled`, which defaults to false
  (`common/dynamicconfig/constants.go:3639-3643` and
  `service/frontend/workflow_handler.go:705-715 @ v1.32.0`). Tokeira has no
  dynamic configuration and applies the stock refusal in every namespace.
  For example, an empty time-skipping config on a valid start yields
  `UNIMPLEMENTED`. The classification ledger records the gates as constants.
- **Pagination refusal before commit.** A completion page cannot change a run.
  For example, a valid first page leaves the task started and the worker can retry
  with one complete reply. Temporal checks the task, pause state and versioning
  before pagination (`service/history/api/respondworkflowtaskcompleted/api.go:202-283,833-840 @ v1.32.0`).
  Tokeira applies the kernel to a fresh read of the stored run and discards the
  transition. A cached image could be stale because a refusal has no commit fence.
- **Markers and command metadata on the event envelope.** `1.32.0` sets
  `EventGroupMarkers` and `UserMetadata` on the history event proto after the command
  handler returns it. Tokeira's kernel authors events, so both become envelope fields of
  the kernel `HistoryEvent`, set when the kernel records a command's event. This is the only kernel change in this spec apart
  from one failure-cause variant. Both are pure data (AGENTS.md §2) and both are
  stored-format changes (see Data Models).

## Dependencies and Non-Goals

- Depends on the umbrella's type-path move and its explicit capability literals.
- `v132-batch-operations-and-workers` owns task-queue-kind validation for worker-commands queues; `v132-worker-deployments` owns the
  `versioning_override` partial-path refusal that precedes ours in the merge.
- Non-goals: the time-skipping clock, fast-forward, propagation, the completion
  buffer, worker-command dispatch and the worker control queue. `1.32.0` ships all of
  them off; the umbrella puts such features out of scope except as their
  Stock_Rejection.

## Components and Interfaces

### Group A — time skipping

**Admission.** The edge checks the namespace name's byte length before
authentication. For example, a poll with a 1,001-byte name returns
`INVALID_ARGUMENT` without calling policy
(`service/frontend/fx.go:294-305,679-684`, `common/dynamicconfig/constants.go:494-496`,
`common/rpc/interceptor/namespace_validator.go:37,111-137 @ v1.32.0`).
For names within the limit, the edge authenticates the caller and authorizes
the full method and request namespace. A denial returns `PERMISSION_DENIED`
without a namespace read. For an allowed caller, the edge resolves the name
and checks namespace state before the handler checks the request. For example,
a poll without an execution in the unknown namespace `missing` returns
`PERMISSION_DENIED` for a denied caller and `NOT_FOUND` for an allowed caller
(`service/frontend/fx.go:294-305`, `common/authorization/interceptor.go:160-184,322-329`,
`common/rpc/interceptor/namespace_validator.go:202-217,315-320 @ v1.32.0`).

`admit_namespace_request` uses `WorkflowService::admit_request` and
`EdgeInterceptors::begin`. All three methods accept registered and deprecated
namespaces. The poll requires read access and the other two require write access
(`common/api/metadata.go:126,148-149`,
`common/rpc/interceptor/namespace_validator.go:42-55,366-385 @ v1.32.0`).
The handlers reuse the admitted namespace wherever the frontend needs its ID.

- `PollWorkflowExecutionTimeSkipping` checks the execution and then the gate.
  The disabled response precedes the fast-forward ID check
  (`service/frontend/workflow_handler.go:7608-7625 @ v1.32.0`).
- `ExecuteMultiOperation` checks for exactly `[Start, Update]` before validating
  both operations. The first operation supplies the routing key. Both operations
  use the outer call's admitted context, including when a failed update leaves
  the start's search attributes to check
  (`common/rpc/interceptor/routing_key_extractor.go:122-149`,
  `service/frontend/workflow_handler.go:764-783,817-839,857-864 @ v1.32.0`).
- `StartBatchOperation` runs the start checks in
  `.kiro/specs/v132-batch-operations-and-workers/requirements.md` before checking
  for a config in an options update or a post-reset options update. Dispatch
  uses the admitted caller and namespace even when there is no config
  (`service/frontend/workflow_handler.go:5745-5798,5828-5849 @ v1.32.0`).

**Shared refusal.** `proto_conversion_status` maps
`ProtoConversionError::Unimplemented(String)` to `Status::unimplemented`.
The translators share the following check.

```rust
/// `validateAndPopulateTimeSkippingConfig` with the gate off: any config that is
/// present, even empty, is refused (service/frontend/workflow_handler.go:705-715;
/// errors.go:118 @ v1.32.0).
fn refuse_time_skipping(config: Option<&proto_common::TimeSkippingConfig>)
    -> Result<(), ProtoConversionError>;
```

| Call | Place in order | Tokeira seam |
|---|---|---|
| Start | last of the start translator's checks, after links | `translate.rs:1928-1990` (`own` closure) |
| Update-with-start | after admission and the operation list check, during start translation | `multi_operation_request_to_edge_with_identities` preserves the start's `UNIMPLEMENTED` and reports `ABORTED` for an otherwise valid update |
| Signal-with-start | after the search-attribute, priority and link checks, inside the `after_search_attributes` ordering; no longer deferred to the runtime | `translate.rs:5895-5915` |
| Options update | after the priority fault, before returning the edge request | `translate.rs:1688-1717` |
| Reset | a first pass over every post-reset `update_workflow_options` operation, before the existing per-operation loop | `translate.rs:5745-5781` |
| Batch | after admission and batch validation, before per-target checks | `crates/tokeira-edge/src/translate/batch.rs` preserves the frontend refusal for both options and reset batches |

The runtime's deferred signal-with-start refusal (`own_refusal`) loses its
time-skipping use. If nothing else feeds it, the field is removed.

**Partial-path merge fault.** `workflow_execution_options_change`
(`translate.rs:1578-1667`) computes `merge_fault` after the deprecated-pair check:

```text
merge_fault = pair fault                                   (today)
           or <versioning partial-path fault, when `v132-worker-deployments` lands>
           or "error applying update_options: time_skipping_config doesn't support partial update"
              if any path starts with "time_skipping_config."
```

The reset path reads `merge_fault` already, so Requirement 4.4 follows from the shared
reducer there. An options batch no longer reads it at start: under
`v132-batch-operations-and-workers` Requirement 16, the batch starts and each target's
options update meets the same fault, as `1.32.0` does. The test at `request_validation_tests.rs:1822-1870` drops the six
`time_skipping_config.*` paths from its "accepted and unused" list and gains a refusal
case.

**Poll RPC.** An admitted poll follows the handler's order even when
`fast_forward_id` is empty (`service/frontend/workflow_handler.go:7608-7625 @ v1.32.0`).

```text
poll_workflow_execution_time_skipping(headers, req):
    admit_namespace_request(headers, req.namespace, PollWorkflowExecutionTimeSkipping, true)
    validate_execution(req.workflow_execution)
    return Status::unimplemented(TIME_SKIPPING_NOT_ENABLED)
```

`TIME_SKIPPING_NOT_ENABLED` is one constant shared with `refuse_time_skipping`.
`FEATURE_MATRIX` (`crates/tokeira-compatibility/src/matrix.rs:1279-1283`) records the
stock rejection.

### Group B — completion pagination, capabilities, worker config

**Pagination.** The edge marks a completion as `paginated` when
`intermediate_page || page_number > 0`. For example, page zero with
`intermediate_page = true` and page one with `intermediate_page = false` both
return `FAILED_PRECONDITION` with
`workflow task completion pagination is disabled for this namespace payments`
in the `payments` namespace. A negative page number alone is an ordinary reply
(`service/history/api/respondworkflowtaskcompleted/api.go:833-840 @ v1.32.0`).

A page cannot supply executable commands or answer queries. The translator skips
command and protocol message decoding for pages, so a partial command cannot
trigger a target namespace lookup or fail the task. The edge admits the task
token and calls the runtime before handing over query results or consuming task
provenance (`service/history/api/respondworkflowtaskcompleted/api.go:278-291,768 @ v1.32.0`).

The runtime checks ownership and reads the stored run once. It uses the kernel's
completion transition to match the started task and check the pause state. It
returns any earlier versioning fault from that same run image before the typed
pagination refusal. For example, a stale token returns `NOT_FOUND` with
`Workflow task not found.` even when the worker supplied a versioning behavior
without a deployment. A deprecated deployment satisfies the behavior check, but
only versioned options can replace a required legacy worker stamp
(`service/history/api/respondworkflowtaskcompleted/api.go:202-243,261-283 @ v1.32.0`).
The transition is discarded before any update waiter is claimed or any successor,
dispatch or history write is submitted.

**Capabilities and limits.** `DescribeNamespace` advertises the limits a worker
needs to size a completion. For example, the blob and memo limits are both
2,097,152 bytes, read from the kernel's `BLOB_SIZE_LIMIT_ERROR` and
`MEMO_SIZE_LIMIT_ERROR`. The named `WORKFLOW_TASK_COMPLETION_SIZE_LIMIT_ERROR`
is 41,943,040 bytes. It describes the per-task pagination buffer even with
pagination disabled. No buffer is allocated. Schedules and poller autoscaling
are available. Worker commands and completion pagination are disabled
(`service/frontend/namespace_handler.go:912-923` and
`common/dynamicconfig/constants.go:387-401,983-987,1808-1813,1821-1826,3622-3626 @ v1.32.0`).
`crates/tokeira-edge/tests/capability_policy.rs` pins these answers.

**Workflow pause.** `WorkflowService::workflow_pause_enabled` is the one gate. The pause
handler asks it whether to admit the call, and the three namespace answers pass its value
to `namespace_to_proto` beside the standalone-activities value. The answer and the call
therefore always agree, and the conformance override changes both.

**System capabilities.** `WorkflowService::get_system_info` writes each flag out as a
literal, as `1.32.0` does. The feature matrix names the feature that owns each flag and
does not change the answer. For example, `server_scaled_deployments` belongs to the
experimental worker compute controller and is still `true`, because the flag says that
the server knows compute configuration. An operator turns the controller on separately.
`server_scaled_provider_cloud_run` has no owner in the matrix. `1.32.0` never sets it, and
Tokeira has no Cloud Run provider
(`service/frontend/workflow_handler.go:3483-3499 @ v1.32.0`).

**Worker config.** Both calls pass namespace admission before the disabled
command check. For example, an update in the unknown namespace `missing`
returns `PERMISSION_DENIED` to a denied caller and `NOT_FOUND` to an allowed
caller. The gRPC handlers use `admit_namespace_request` to check the name's
byte length, authenticate, authorize the method once and check namespace
state. `FetchWorkerConfig` requires namespace read access and
`UpdateWorkerConfig` requires write access. Both accept registered and
deprecated namespaces (`service/frontend/fx.go:294-305`,
`common/api/metadata.go:190-191`,
`common/rpc/interceptor/namespace_validator.go:42-55,366-385 @ v1.32.0`).
Both HTTP POST bindings for each call reach the same handlers
(`proto/upstream/temporal/api/workflowservice/v1/service.proto:1598-1606,1616-1624`,
`service/frontend/http_api_server.go:397-399,440-447 @ v1.32.0`).

An admitted call returns `UNIMPLEMENTED` with the command's name before any
worker lookup or command validation. For example, an update that names only a
registered namespace returns `UpdateWorkerConfig command is not enabled.`
The check for a missing `worker_config` follows the disabled command check
(`service/frontend/workflow_handler.go:7491-7517 @ v1.32.0`).

**Activity control queues.** Tokeira leaves the worker control queue out of
activity state because the only consumer, worker command dispatch, is disabled.
For example, an eager activity can be canceled without sending a worker command.
Temporal records the queue on the activity
(`service/history/api/respondworkflowtaskcompleted/workflow_task_completed_handler.go:601-610`
and `service/history/workflow/mutable_state_impl.go:4384 @ v1.32.0`) and skips
dispatch with the default setting
(`common/dynamicconfig/constants.go:208-212` and
`service/history/workflow/task_generator.go:583-586 @ v1.32.0`).
Keeping this unused routing value would require a stored-format change with
no effect on the worker.

### Group C — event-group markers and the external-storage cause

**Edge in.** The command translator keeps `Command.event_group_markers` for each
command and hands the kernel its markers and metadata by final command index.
For example, if a protocol message is inserted before the close command, the close
command's annotations stay with it at its new index.

**Kernel.** One domain type and two fields:

```rust
/// temporal.api.sdk.v1.EventGroupMarker, kept as sent (workflow_task_completed_handler.go:385-387
/// @ v1.32.0 copies it without checking).
pub enum EventGroupMarker {
    Unset,
    Label { id: String, label: Option<Payload> },
    InboundEvent { inbound_event_id: i64 },
    InboundUpdate { inbound_update_id: String },
}

pub struct HistoryEvent {
    pub event_id: i64,
    pub happened_at: OffsetDateTime,
    pub kind: HistoryEventKind,
    /// Appended last, with `user_metadata`: postcard is positional, so these two
    /// fields live only in the shared TKH3 layout (see Data Models).
    pub event_group_markers: Vec<EventGroupMarker>,
    /// A command's user metadata, copied as sent (workflow_task_completed_handler.go:382-384
    /// @ v1.32.0). The started event keeps its own metadata inside its kind.
    pub user_metadata: Option<UserMetadata>,
}
```

`WorkflowTaskCompletedRequest` (`crates/tokeira-kernel/src/command.rs:1652`) gains
`command_annotations: BTreeMap<usize, CommandAnnotations>`, keyed by command index with
only non-empty entries, where `CommandAnnotations { event_group_markers, user_metadata }`
carries both values the same way. `UserMetadata` is the kernel type the started event
already uses (`command.rs:575`). Kernel commands are not persisted, so this field changes
no stored format. When the kernel applies command `i` of
a marker-bearing kind (Requirement 9.1), it puts the entry's markers and metadata on the
first event it records for that command. Other kinds ignore their entry. The kernel stays a pure
function of its input.

**Edge out.** The history serializer writes `event_group_markers` and, where the envelope
holds it, `user_metadata` for every event (`crates/tokeira-edge/src/translate/history_serializer.rs:240-260`), so the
history call, the reverse history call and poll responses all carry them.
A legacy close-only read can replace the recorded event with an unannotated
continued-as-new event (`service/history/api/get_history_util.go:574-584,588-638 @ v1.32.0`).

**Reported causes.** `WorkflowTaskFailedCause` (`command.rs:252`) gains one variant,
`Reported(i32)`, appended last, which holds the number of any cause the kernel does not
name: 38 (`EXTERNAL_STORAGE_FAILURE`), the other unmodelled causes such as 7, 9, 12, 13,
34, 35, 37 and 40, and numbers the API does not define. `wft_failed_cause_from_proto`
maps every number without a named variant to it and `wft_failed_cause_i32`
writes the number back. For example, 7 is `Reported(7)` while 11 and 16 use
`BadContinueAsNewAttributes` and `BadStartChildExecutionAttributes`
(`proto/upstream/temporal/api/enums/v1/failed_cause.proto`). One variant covers every cause a
worker can report, so a future API cause needs no kernel change.

## Data Models

Kernel values are stored with postcard, which is positional: a field appended to a
stored struct leaves every older blob short (`crates/tokeira-storage/src/codec.rs:1-45`).
This spec follows the umbrella's shared rule for stored history (`.kiro/specs/temporal-v1.32-compatibility/design.md` § Stored history across the delta specs).

| Change | Where | Stored-format effect |
|---|---|---|
| `HistoryEvent.event_group_markers`, `HistoryEvent.user_metadata` | kernel event envelope | Any marker or command metadata selects TKH3 for the batch. Other fields can also select TKH3 under the shared rules in `.kiro/specs/temporal-v1.32-compatibility/design.md`. Otherwise the batch keeps its TKH2 bytes and History Size. The frozen decoder for TKHB and TKH2 supplies empty markers and absent metadata. In TKH3 each unannotated event uses two bytes for the empty list and absent option. Reset measures both layouts because the last event can select TKH3 for the entire batch. |
| `WorkflowTaskCompletedRequest.command_annotations` | kernel command | None: commands are not persisted |
| `WorkflowTaskFailedCause::Reported(i32)` | kernel enum, appended as the last variant | Older blobs decode unchanged, because postcard writes a variant's index; no envelope moves. The cause is stored in two places: the `WorkflowTaskFailed` event in a history batch, and `WorkflowTaskProblem::Failed` in the run's hot state (`crates/tokeira-kernel/src/state.rs:26`). The hot-state envelope does not move for it |

There is no DSQL schema change and no migration. The kernel gains only data
(AGENTS.md §2).

**Rollback.** The previous release rejects every TKH3 batch with
`BlobFormatError`. For example, a worker stamp on a task start is enough
even when the batch has no markers or command metadata. This affects most
runs that execute a workflow or activity task after the upgrade.

An unknown workflow-task failure cause also prevents rollback. The previous
release reports a postcard decode error on that event in TKH2 and on the
run's hot state while that failure is its latest problem. Neither error
silently misreads the run.

## Wire notes

The frontend checks for time-skipping settings after earlier validation
(`service/frontend/workflow_handler.go:699-715 @ v1.32.0`).
For example, `12 02 08 01` sets a one-second `fast_forward`
in API v1.63.0. The decoder keeps both messages present, skips the seconds
and leaves the fast-forward ID empty. A valid start receives Time_Skipping_Refusal.

All four layouts use tag 1 for the `enabled` boolean.

| API releases | Tag 2 | Tag 3 | Tag 4 | Tag 5 | Tag 6 |
|---|---|---|---|---|---|
| v1.62.8–v1.62.11 | `disable_propagation` (bool) | Absent | `max_skipped_duration` | `max_elapsed_duration` | `max_target_time` (timestamp) |
| v1.62.12–v1.62.14 | Reserved | Absent | `max_skipped_duration` | `max_elapsed_duration` | Reserved |
| v1.63.0–v1.63.4 | `fast_forward` (duration) | `disable_child_propagation` or `disable_propagation` (bool) | Absent | Absent | Absent |
| v1.63.5–v1.64.6 | `fast_forward_config` (message) | `disable_propagation` (bool) | `max_session_skip_count` (int32) | Absent | Absent |

See `workflow/v1/message.pb.go:2200-2210,2314-2329` in API v1.62.8 and
`:2218-2228,2305-2314` in v1.62.12, and
`proto/upstream/temporal/api/common/v1/message.proto:421-464` in v1.63.5.
A bool at tag 2 does not create a fast-forward message. A duration at
that tag does, because both messages are length-delimited. Inside it,
`seconds` and `nanos` are varints at tags 1 and 2 (protobuf-go v1.36.11
`types/known/durationpb/duration.pb.go:149,156`). Both are skipped where
`id` and `duration` require length-delimited values. The nested boolean
`enable_fast_forward_propagation` at tag 3 in v1.64.4–v1.64.6 is unknown.

Only `TimeSkippingConfig` has a generator mapping. One wire-type check
covers it and its nested `FastForwardConfig`. A private adapter borrows
the generated fast-forward message and delegates matching fields to its
decoder so repeated values merge in place. Mismatches follow the unknown
field path at both levels (protobuf-go v1.36.11
`internal/impl/codec_field.go:175-192`, `internal/impl/codec_gen.go:32-35,611-618,5053-5064`
and `internal/impl/decode.go:176-230`). A descriptor test checks names,
numbers, types and labels for both messages.

**Decision on decoder limits.** Both levels use prost's request limits.
The nested merge checks the declared length and consumes one level of
the enclosing recursion budget. Skipping a field cannot restart the
budget or bypass the request's field-number checks. Prost starts with
100 levels and accepts field numbers through 2²⁹ − 1 (prost 0.14.3
`src/lib.rs:30`, `src/encoding.rs:100-127,139-198,797-818`).
Protobuf-go starts a skipped group with a depth budget of 10,000 and
accepts field numbers through 2³¹ − 1 inside it (v1.36.11
`encoding/protowire/wire.go:28,113-149,168-177,525-531`). Keeping prost's
checks bounds recursion across the entire request and avoids a separate
parser for skipped fields.

The `Duration` inside `FastForwardConfig` uses prost's standard decoder.
For example, if `seconds` is length-delimited, prost rejects the message
and protobuf-go skips the field (v1.36.11 `internal/impl/codec_gen.go:611-614,1856-1859`
and `internal/impl/decode.go:218-226`). No released client sends a mismatched
wire type inside this duration, so a third custom decoder would add no
client compatibility.

**Decision on unknown bytes.** Protobuf-go can retain skipped fields.
Tokeira drops them like its other prost bindings. Every request setting
the config is refused, so no accepted settings are lost and no run stores
them. `PollWorkflowExecutionTimeSkippingResponse`, `FastForwardPollingResult`,
`TimeSkippingInfo` and `TimeSkippingStatePropagation` are never written.

## Correctness Properties

*A property is a characteristic that holds across all valid executions of the system —
the bridge between the specification and a machine-checkable guarantee.*

### Property 1: Any present time-skipping config is refused at its place in order

*For any* start, signal-with-start, update-with-start, options-update, reset or batch
request, generated with or without a `time_skipping_config` (empty or populated) and
with or without one earlier fault from that call's documented order, the earliest
fault wins. For `ExecuteMultiOperation` and `StartBatchOperation`, a denial under
the full method name ends the call before a namespace read or handler check.
For an allowed call, a namespace error precedes the operation list check,
either operation's fault and batch validation. Batch validation precedes the
refusal for both options and reset batches. A present config yields
Time_Skipping_Refusal at its check. An absent config passes that check.

**Validates: Requirements 1.1–1.5, 3.1–3.4**

### Property 2: Admission precedes execution and the gate

*For any* `PollWorkflowExecutionTimeSkippingRequest` with a namespace name within
the byte limit and an authenticated caller, policy receives the full poll method
and request namespace once. Denial yields `PERMISSION_DENIED` with
no namespace read. For an allowed caller the first namespace fault wins, then
an execution fault, then Time_Skipping_Refusal, whatever `fast_forward_id` holds.

**Validates: Requirements 2.1–2.3**

### Property 3: Partial time-skipping masks are refused after versioning faults

*For any* options mask built from valid `WorkflowExecutionOptions` paths, `merge_fault`
is the versioning fault if one applies, otherwise the time-skipping partial-update
text exactly when some path starts with `time_skipping_config.`, otherwise none.

**Validates: Requirements 4.1–4.4**

### Property 4: Paginated completions leave the run unchanged

*For any* started workflow task and completion request with generated `page_number`
and `intermediate_page`, the call is refused with the pagination text exactly when
`intermediate_page || page_number > 0` and the token matches, and the run's history
length and task state are unchanged after the refusal, and no query result it carries
is delivered.

**Validates: Requirements 6.1–6.5**

### Property 5: Markers land on the recording event, unchanged

*For any* completion with generated commands and generated marker lists, each
marker-bearing command's first recorded event carries exactly its markers in order.
Every other event carries none, and serializing then deserializing the event keeps
them byte for byte.

**Validates: Requirements 9.1–9.7**

### Property 6: Each batch is written in the oldest layout that holds it, and every layout reads

*For any* generated batch of events, the writer uses TKH3 if and only if some event
holds a marker, command metadata, a Nexus cancellation failure, a child override,
a nonzero routing revision, a true activity build flag, a task start stamp or a
nonzero redirect counter. Otherwise the batch keeps its exact TKH2 bytes.
*For any* batch encoded in either layout, and *for any* frozen fixture the current
release wrote, decoding returns the encoded events, with empty markers and no
metadata for the previous layout.

**Validates: Requirements 9.5–9.7 and Data Models**

### Property 7: Time-skipping settings preserve the wire contract

*For any* settings value, encoding and length match prost's derive and
decoding returns that value. *For any* sequence of correctly typed fields,
including repetitions, both decoders agree. Inserting a complete field with
a mismatched wire type in the settings or their fast-forward message leaves
the surrounding fields unchanged. Truncating a field inside its key or
value yields a decode error without a panic.

**Validates: Requirements 1.6, 1.7, 3.5**

## Testing Strategy

- Properties 1–3 drive the edge translators directly. Property 4 exercises the
  edge and runtime through the in-memory store. Kernel tests cover Property 5.
  `tokeira-storage` codec tests cover Property 6, with batches encoded in both
  layouts and the frozen fixtures.
- Property 7 uses a derived reference message in the edge tests. Raw gRPC
  requests exercise every admission path, including both kinds of batch.
- Unit tests pin Time_Skipping_Refusal, the partial-update text, the pagination
  text with the namespace name, the multi-op failure shape and the limit constant.
- In-process gRPC tests compare the whole `GetSystemInfo` answer, read `workflow_pause`
  from all three namespace answers with the gate off and on while making the pause call,
  and poll a failed activity again for the heartbeat details its failure carried.
- In-process gRPC and HTTP tests in
  `crates/tokeira-edge/tests/grpc_new_endpoints/namespace_call_authorization.rs`
  check the method, namespace reads and exact refusal text for both worker config calls.
- A gRPC round-trip test in `apps/tokeirad/tests/grpc_roundtrip.rs` sends a start-timer
  command with markers and metadata and reads them back from history. It also
  reads back failure causes 38 and 7 from separate runs.
- Corpus: the suites and leaves of Requirement 11.
