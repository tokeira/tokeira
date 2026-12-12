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
- **No switch, no knob.** `1.32.0` reads each gate per namespace from dynamic config.
  Tokeira has no setting for any of them: the answer is the stock answer, written as
  code with its citation. This adds no configuration option. The classification
  ledger already records the keys as pinned behavioural constants.
- **Pagination refusal after the kernel's task match, before commit.** `1.32.0` checks
  pagination in history after matching the task token and checking pause and
  versioning (`service/history/api/respondworkflowtaskcompleted/api.go:200-283
  @ v1.32.0`). In Tokeira those checks are the kernel's validation of the completion
  (`crates/tokeira-edge/src/errors.rs:666-688`). The runtime applies the completion
  through the kernel and refuses a Paginated_Completion before it commits the
  transition. The kernel is unchanged for this; history stays the authority because
  nothing is written (AGENTS.md §3).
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

**One refusal seam.** `crates/tokeira-proto/src/conversions/mod.rs` gains one variant,
`ProtoConversionError::Unimplemented(String)`, mapped to `Status::unimplemented` by
`proto_conversion_status` (`crates/tokeira-edge/src/grpc/errors.rs:588`). Today every
translation fault is `INVALID_ARGUMENT`; this is the smallest change that lets a
translator return `1.32.0`'s `UNIMPLEMENTED` at the right point in its order. The edge
module gains one function:

```rust
/// `validateAndPopulateTimeSkippingConfig` with the gate off: any config that is
/// present, even empty, is refused (service/frontend/workflow_handler.go:705-715;
/// errors.go:118 @ v1.32.0).
fn refuse_time_skipping(config: Option<&proto_common::TimeSkippingConfig>)
    -> Result<(), ProtoConversionError>;
```

It replaces `time_skipping_requests_behavior` and `reject_behavioral_time_skipping`
(`translate.rs:395-414`). Call sites:

| Call | Place in order | Tokeira seam |
|---|---|---|
| Start | last of the start translator's checks, after links | `translate.rs:1928-1990` (`own` closure) |
| Update-with-start | the start leg's translation; the multi-operation handler already shapes a leg fault into `MultiOperationExecutionFailure` with the other leg `ABORTED` | `translate.rs:8330-8331`; the status code must be the leg's `UNIMPLEMENTED` |
| Signal-with-start | after the search-attribute, priority and link checks, inside the `after_search_attributes` ordering; no longer deferred to the runtime | `translate.rs:5895-5915` |
| Options update | after the priority fault, before returning the edge request | `translate.rs:1688-1717` |
| Reset | a first pass over every post-reset `update_workflow_options` operation, before the existing per-operation loop | `translate.rs:5745-5781` |
| Batch | in the options and reset arms, after the presence checks and before the reducer's faults | `crates/tokeira-edge/src/translate/batch.rs:143-185` |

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

**Poll RPC.** The deferred stub at `workflow_service.rs:3715-3722` becomes a handler:

```text
poll_workflow_execution_time_skipping(req):
    validate_execution(req.workflow_execution)   // translate.rs:2885-2905
    resolve_namespace_id(req.namespace)          // workflow_service.rs:292
    return Status::unimplemented(TIME_SKIPPING_NOT_ENABLED)
```

`TIME_SKIPPING_NOT_ENABLED` is one constant shared with `refuse_time_skipping`.
`FEATURE_MATRIX` (`crates/tokeira-compatibility/src/matrix.rs:1279-1283`) records the
stock rejection.

### Group B — completion pagination, capabilities, worker config

**Pagination.** `EdgeRespondWorkflowTaskCompletedRequest` gains `paginated: bool`, set
when `intermediate_page || page_number > 0`. The runtime's workflow-task-completion
path carries it to the point after the kernel has accepted the completion and before
the transition commits. There it returns a typed refusal that the edge maps to
`FAILED_PRECONDITION` `workflow task completion pagination is disabled for this
namespace <namespace>`. The completion's transition is dropped, so the run, its
history and its started task are unchanged.

The refusal is checked after the kernel because the kernel makes `1.32.0`'s
earlier checks (token match, pause, versioning). A kernel `Reject` would also work,
but it would add a kernel request field for a feature Tokeira does not implement. The
choice is recorded for the integration seat.

The edge does two things before it calls the runtime that `1.32.0` does only after
its pagination check: it hands `query_results` to waiting queries
(`crates/tokeira-edge/src/workflow_service.rs:5604`) and it resolves each command's
target namespace (`workflow_service.rs:5594-5599`). For a paginated completion the
edge skips the hand-over, so no query is answered (Requirement 6.5;
`respondworkflowtaskcompleted/api.go:278, 768 @ v1.32.0`). A paginated completion
that names an unknown target namespace still answers the namespace refusal first,
where `1.32.0` would answer the pagination refusal; like the kernel-reject case, this
ordering gap needs a request that is both paginated and otherwise invalid.

**Capabilities and limits.** `translate.rs:5181-5194` keeps `worker_commands` and
`workflow_task_completion_pagination` at `false` and sets
`workflow_task_completion_size_limit_error` from a named constant:

```rust
/// The stock per-task completion buffer limit that v1.32.0 advertises whether or
/// not pagination is on (service/frontend/namespace_handler.go:921;
/// common/dynamicconfig/constants.go:1821-1826 @ v1.32.0).
const WORKFLOW_TASK_COMPLETION_SIZE_LIMIT_ERROR: i64 = 40 * 1024 * 1024;
```

This copies `1.32.0`'s advertised number. It is not a limit Tokeira enforces: with
pagination off, `1.32.0` enforces none either. The blob and memo limits read the kernel
constants Tokeira already enforces (`BLOB_SIZE_LIMIT_ERROR`, `MEMO_SIZE_LIMIT_ERROR`,
`crates/tokeira-kernel/src/limits.rs:15, 19`), `poller_autoscaling` and
`supports_schedules` become `true` (`translate.rs:5180-5195`), and
`capability_policy.rs` pins every value.

**Worker config.** The two deferred stubs (`workflow_service.rs:3724-3736`) become
handlers that return the stock texts. The matrix entry moves from
`worker-config-management` to this spec.

### Group C — event-group markers and the external-storage cause

**Edge in.** The command translator keeps `Command.event_group_markers` for each
command and hands the kernel a list of markers per command index, next to the
commands.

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
    /// fields live only in the shared new history-batch envelope version (see Data
    /// Models).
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

**Reported causes.** `WorkflowTaskFailedCause` (`command.rs:252`) gains one variant,
`Reported(i32)`, appended last, which holds the number of any cause the kernel does not
name: 38 (`EXTERNAL_STORAGE_FAILURE`), the other unmodelled causes such as 7, 9, 11, 16,
34, 35, 37 and 40, and numbers the API does not define. `wft_failed_cause_from_proto`
(`translate.rs:1745`) maps every number without a named variant to it, in place of the
fallback to `WORKFLOW_WORKER_UNHANDLED_FAILURE`, and `wft_failed_cause_i32`
(`history_serializer.rs:2268`) writes the number back. One variant covers every cause a
worker can report, so a future API cause needs no kernel change.

## Data Models

Kernel values are stored with postcard, which is positional: a field appended to a
stored struct leaves every older blob short (`crates/tokeira-storage/src/codec.rs:1-45`).
This spec follows the umbrella's shared rule for stored history (`.kiro/specs/temporal-v1.32-compatibility/design.md` § Stored history across the delta specs).

| Change | Where | Stored-format effect |
|---|---|---|
| `HistoryEvent.event_group_markers`, `HistoryEvent.user_metadata` | kernel event envelope | New fields on every event: the umbrella rule's second point. They go into the one new history-batch envelope version shared with `v132-worker-deployments`; whichever spec lands first introduces it, with a frozen decoder for today's layout (a private copy of today's `HistoryEvent`) that sets both fields empty, and frozen-bytes fixtures of batches the current release wrote. Under the rule's third point, a batch is written in the new version only when some event in it holds a marker or command metadata; every other batch keeps today's layout and magic, byte for byte, so its History Size (`history_batch_encoded_len`) does not change. In a batch that uses the new version, each event costs two more bytes (the empty list's length and the absent option) |
| `WorkflowTaskCompletedRequest.command_annotations` | kernel command | None: commands are not persisted |
| `WorkflowTaskFailedCause::Reported(i32)` | kernel enum, appended as the last variant | Older blobs decode unchanged, because postcard writes a variant's index; no envelope moves. The cause is stored in two places: the `WorkflowTaskFailed` event in a history batch, and `WorkflowTaskProblem::Failed` in the run's hot state (`crates/tokeira-kernel/src/state.rs:26`). The hot-state envelope does not move for it |

There is no DSQL schema change and no migration. The kernel gains only data
(AGENTS.md §2).

**Rollback.** After a rollback to the previous release:

- a run with a history batch that holds a marker or command metadata cannot be read:
  the previous release refuses that batch with `BlobFormatError`;
- a run that recorded a workflow-task failure with a cause the previous release does not
  name cannot be read: the previous release fails on that event, and on the run's hot
  state while that failure is its latest problem, with a postcard decode error rather
  than `BlobFormatError`;
- every other run reads as before.

Both failures are loud; neither misreads. The same holds for a node still on the
previous release during a rolling upgrade. The release note states both cases.

## Wire notes

- `TimeSkippingConfig` moved from `temporal.api.workflow.v1` to
  `temporal.api.common.v1`. A package move does not change the bytes on the wire;
  field numbers do. `enabled` stays tag 1. `disable_propagation` moved from tag 2 to
  tag 3; tag 2 is now `fast_forward_config`. The `bound` oneof (tags 4–6) was removed
  and tag 4 is now `max_session_skip_count`. A new-layout client is answered as
  Requirement 1 says. An old-layout client that sets tag 2 or tag 4 meets a wire-type
  mismatch. Go's decoder keeps such a field as unknown
  (`google.golang.org/protobuf/internal/impl/codec_field.go:175-178`;
  `decode.go:216-224`), so `1.32.0` still answers Time_Skipping_Refusal. Tokeira's
  decoder rejects the message, and the call fails with `INTERNAL` before any handler
  runs. Requirement 12 records this.
- `PollWorkflowExecutionTimeSkippingResponse`, `FastForwardPollingResult`,
  `TimeSkippingInfo` and `TimeSkippingStatePropagation` are never written.

## Correctness Properties

*A property is a characteristic that holds across all valid executions of the system —
the bridge between the specification and a machine-checkable guarantee.*

### Property 1: Any present time-skipping config is refused at its place in order

*For any* start, signal-with-start, update-with-start, options-update, reset or batch
request, generated with or without a `time_skipping_config` (empty or populated) and
with or without one earlier fault from that call's documented order, the answer is
the earlier fault when there is one. Otherwise it is Time_Skipping_Refusal when a
config is present, and today's translation when none is.

**Validates: Requirements 1.1–1.5, 3.1–3.4**

### Property 2: The poll answers in three steps

*For any* `PollWorkflowExecutionTimeSkippingRequest`, the answer is the first
execution fault if there is one, otherwise the namespace fault if the namespace is
unknown, otherwise Time_Skipping_Refusal, whatever `fast_forward_id` holds.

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

**Validates: Requirements 9.1–9.6**

### Property 6: Each batch is written in the oldest layout that holds it, and every layout reads

*For any* generated batch of events, the writer uses the new envelope version if and
only if some event holds a marker or command metadata; a batch without them encodes to
exactly the bytes the previous layout would write. *For any* batch encoded in either
layout, and *for any* frozen fixture the current release wrote, decoding returns the
encoded events, with empty markers and no metadata for the previous layout.

**Validates: Requirement 9.5 for batches stored before the change; Data Models**

## Testing Strategy

- Property tests in `tokeira-edge` (Properties 1–3) drive the translators directly,
  and in `tokeira-runtime` (Property 4) through the in-memory store. Kernel tests cover
  Property 5. `tokeira-storage` codec tests cover Property 6, with batches encoded
  in both layouts and the frozen fixtures.
- Unit tests pin each exact text: Time_Skipping_Refusal, the partial-update text, the
  pagination text with the namespace name, the two worker-config texts, the multi-op
  failure shape and the limit constant.
- `grpc_deferred_handlers.rs` drops the time-skipping and worker-config cases. A gRPC
  round-trip test in `apps/tokeirad/tests/grpc_roundtrip.rs` sends a start-timer
  command with markers and reads them back from history.
- Corpus: the suites and leaves of Requirement 11.
