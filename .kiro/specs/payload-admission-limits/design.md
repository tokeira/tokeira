# Payload Admission Limits — Bugfix Design

## Overview

The edge checks each payload a request carries against v1.31.0's limits, on the proto request, before the request goes further: a client call in its translation function or gRPC handler, and a worker response in its gRPC handler, before a standalone activity's token is routed to its own path. A client call over a limit fails with `InvalidArgument`. A worker response over a limit is recorded as v1.31.0 records it, as a non-retryable server failure.

## Glossary

- **Blob size limit:** `limit.blobSize.error`, 2 MiB, for one payload field. Its warn limit, `limit.blobSize.warn`, is 512 KiB.
- **Memo size limit:** `limit.memoSize.error`, 2 MiB. Its warn limit is 2 KiB.
- **Search attribute limits:** at most 100 keys, a value's data of at most 2 KiB, and an encoded map of at most 40 KiB (`frontend.searchAttributes*`).
- **Encoded size** is zero for an absent field. Payloads, memos and failures use `prost::Message::encoded_len`. The shared search attribute check measures the entire map as Go's `Size()` does, including the key and value fields of each entry in the map and in each payload's metadata. For example, an empty metadata value costs two bytes for its tag and zero length (`common/searchattribute/validator.go:203-232`, `go.mod:85 @ v1.32.0`, `common/v1/message.go-helpers.pb.go:130-132` in API v1.63.5 and `internal/impl/codec_map.go:92-112` in protobuf-go v1.36.11).
- **Server failure:** a `Failure` with `ServerFailureInfo { non_retryable: true }` and a message (`common/failure` and `common/util.go:95-113 @ v1.31.0`).

## Bug Details

### Bug Condition

A request with a payload field or reason over the blob size limit (1.1, 1.2, 1.4–1.9), a memo over the memo size limit (1.2), or search attributes over their limits (1.3, 1.9). Below 4 MiB, nothing stops any of them before the runtime.

### Examples

- A 3 MiB signal input is accepted. v1.31.0 answers `InvalidArgument` "Blob data size exceeds limit.".
- An activity completes with a 3 MiB result, which Tokeira records as the result. v1.31.0 fails the activity with "Complete result exceeds size limit." and tells the worker the completion succeeded.
- A start with 101 search attributes is accepted. v1.31.0 answers "number of search attributes 101 exceeds limit 100".

## Expected Behavior

### Preservation Requirements

- A request within every limit behaves as today (3.1).
- The transport caps stay: gRPC 4 MiB, the HTTP API's 4 MiB, and Nexus's 2 MiB (3.2).
- The registered-key check applies where it does today: a standalone activity's start and a workflow task's upserts (3.3).

## Root Cause

The edge never had size limits. A comment in `crates/tokeira-edge/src/grpc/workflow_service.rs` defers `BlobSizeLimitError` to "where that limit is available", and `tokeira-conformance` lists `limit.blobSize.error` as not enforced.

## Correctness Properties

Property 1: The limits match v1.31.0's

_For any_ size and limit, a size SHALL exceed the limit exactly when it is greater than the limit, and the blob and memo checks SHALL measure the encoded size of the field's message. Search attribute checks SHALL use each value's data length and Go's map size including empty fields.

**Validates: Requirements 2.3, 2.10**

Property 2: The replacement's cause gets the full warning limit

_For any_ failure and budget, `truncate_failure` SHALL match `failure.Truncate` on the original with that entire budget. For an oversized worker failure, the replacement's cause gets the full 512 KiB warning limit as its budget. The server failure can encode to more than 512 KiB. See `v132-lifecycle-fidelity` [Requirement 26](../v132-lifecycle-fidelity/requirements.md#requirement-26-the-cause-of-an-oversized-failure-gets-the-full-limit) and [Property 28](../v132-lifecycle-fidelity/design.md#property-28-oversized-failures-keep-the-longest-prefixes-in-field-order).

**Validates: Requirement 2.6**

Property 3: Oversized worker responses become failures

_For any_ activity response with a result, cancellation details or heartbeat details over the blob size limit, the activity SHALL be failed with the server failure for that field and the call SHALL succeed, with `cancel_requested` true for a heartbeat. _For any_ failure over the limit, the recorded failure SHALL be the server failure with the cause defined in Property 2.

**Validates: Requirements 2.5, 2.6, 2.7, 2.8**

## Fix Implementation

### Limits (`crates/tokeira-edge/src/grpc/payload_limits.rs`, new)

- Constants for v1.31.0's values (criterion 2.12), each read through an accessor as the callback limits are in `grpc/translate.rs`. The Temporal functional harness's build can override the accessors; `conformance-config-override` owns that wiring, and production builds compile the constants alone.
- `blob_exceeds_limit(size, operation)` and `memo_exceeds_limit(size, operation)`: log a warning above the warn limit, and only then report whether the size is also above the error limit, as `CheckEventBlobSizeLimit` does (`common/util.go:578-608 @ v1.31.0`).
- `standalone_blob_exceeds_limit(size, operation)`: the same warning, but it compares the error limit on its own, as the standalone activity validator's `validateBlobSize` does (`chasm/lib/activity/validator.go:222-247 @ v1.31.0`). With v1.31.0's values the two agree.
- `check_blob(size, operation)` and `check_start_payloads(...)` turn these into a client call's `InvalidArgument` errors; the second checks a start's search attributes, input and memo in order.
- `check_search_attribute_count(&SearchAttributes)` and `check_search_attribute_sizes(&SearchAttributes)`: the key count, then each value's data length and the total from `go_payload_map_size`, with v1.31.0's messages. They are separate so that a standalone activity's registered-key check can sit between them.
- `server_failure` builds a non-retryable server failure. `oversized_replacement` calls `oversized_failure` only above the blob size limit. In `tokeira_proto::failure_limits`, `truncate_failure` gets the original failure and the full warning limit. The server failure adds its own bytes to the truncated cause. `limit_activity_failure` returns the server failures for the activity response.

### Client calls (`crates/tokeira-edge/src/grpc/translate.rs` and `grpc/workflow_service.rs`)

The workflow calls are checked in their translation functions, on the proto fields before they are converted.

- **StartWorkflowExecution, and the start in ExecuteMultiOperation:** in `start_request_to_edge`, the search attribute count and sizes, then the input, then the memo. ExecuteMultiOperation's start reuses that function, so the error is reported for that operation, as the start's other validation errors are. A workflow start has no registered-key check today (out of scope).
- **SignalWithStartWorkflowExecution:** the same, then the signal input (`service/history/api/signalwithstartworkflow/api.go:68`; `signal_with_start_workflow.go:85 @ v1.31.0`).
- **SignalWorkflowExecution:** the signal input.
- **QueryWorkflow:** the query arguments.

The standalone activity calls are checked in their gRPC handlers:

- **StartActivityExecution:** after the existing request id and identity checks, the input ("input exceeds length limit"), then the search attribute count, the existing registered-key check, and the search attribute sizes.
- **RequestCancelActivityExecution and TerminateActivityExecution:** the reason's length in bytes, beside the existing request id and identity checks that the `validate_sa_request_metadata` comment says it belongs with.

### Worker responses (`grpc/workflow_service.rs`)

- **Failing the activity.** RespondActivityTaskFailed's body, by task token and by id, becomes a helper that the conversions call with a request built from the original's token or ids, its identity, and the server failure. It keeps both paths: workflow activities through translation and `WorkflowService`, standalone activities through the CHASM bridge. The converted call is admitted as RespondActivityTaskFailed. Worker scopes and authorization treat the four activity responses alike (`crates/tokeira-auth/src/worker_scope.rs`), so the outcome doesn't change.
- **RespondActivityTaskCompleted and RespondActivityTaskCanceled**, by task token and by id: over the limit, fail the activity with "Complete result exceeds size limit." or "Cancel details exceed size limit.", and return the call's usual empty response.
- **RecordActivityTaskHeartbeat**, by task token and by id: over the limit, fail the activity with "Heartbeat details exceed size limit." and return `cancel_requested: true`.
- **RespondActivityTaskFailed** by token or ID checks heartbeat details first. It drops oversized details and adds their server failure to the response. If the failure exceeds the blob size limit, it records the replacement from Property 2 and adds it to the response.
- **RespondWorkflowTaskFailed:** over the limit, replace the failure as above. The response is unchanged.
- **Retry classification.** A top-level server failure retries unless it is marked non-retryable, as in v1.31.0's `isRetryable` (`service/history/workflow/retry.go:115-150 @ v1.31.0`). `activity_retry_classification` in `grpc/translate.rs` looked only for an application failure in the chain, so it would have retried the conversions' failures; it now reads a top-level server failure's flag. Below the top level it still looks for an application failure, where v1.31.0 reads only the top level; that difference is outside this spec.

### Functional harness wiring

- The harness's key registry (`crates/tokeira-conformance/src/lib.rs`) marks the seven keys `Wired`, as `conformance-config-override`'s key table records. This serves only the Temporal functional harness, whose tests shrink the limits to exercise them. It is not a Tokeira setting.
- The compatibility ledger (`crates/tokeira-compatibility/data/temporal-v1.31.0-classification.json`) classifies the seven keys as conformance-only overrides, wired, and `docs/conformance/v1.31.0/temporal-configuration.md` is regenerated from it. The readiness doc's note and C1 table row on the three standalone harness exclusions (`docs/readiness/conformance.md`) say the override is wired; the leaves stay excluded until the suite is rerun.

### Other specs

- `conformance-config-override` listed `limit.blobSize.error` among the limits with no consult site. Its key table now records the seven keys as overridable by the harness at request admission.
- `activity-heartbeat-time` says Tokeira enforces no blob size limit on heartbeat details; it points here.

### Out of scope

- A workflow task's commands, which [workflow-task-command-limits](../workflow-task-command-limits/bugfix.md) covers; a run's buffered events, history, state and history batches, which [run-growth-limits](../run-growth-limits/bugfix.md) covers; and its signals and updates, which [signal-update-limits](../signal-update-limits/bugfix.md) covers.
- Schedules. v1.31.0 checks a schedule's start action when it creates a CHASM schedule (`service/frontend/workflow_handler.go:3446-3466 @ v1.31.0`), and otherwise when the start happens. Tokeira's schedules start runs inside the runtime.

## Testing Strategy

### Exploratory Bug Condition Checking

- Negative controls: with a check removed or put in the wrong order, or the retry classification change undone, the test that covers it fails. They cover by-id completion and heartbeat, the by-id failure's response, by-id cancellation, RespondWorkflowTaskFailed, the standalone start's order, signal-with-start's order, a wrong truncation overhead and an unconverted completion.

### Property-Based Tests

- Property 1 over generated sizes, payloads and search attribute maps, comparing with encoded lengths and checking Go's map sizes for empty fields.
- For Property 2, `a_truncated_failure_spends_its_budget_in_field_order` checks the longest UTF-8 prefix each field can keep across generated failures, nested causes and budgets. `an_oversized_failure_becomes_a_server_failure_with_a_truncated_cause` checks the 2 MiB threshold and the exact text retained with the full 512 KiB budget.
- Property 3 through the engine's in-process gRPC endpoint on the in-memory store (`crates/tokeira-engine/tests/payload_admission_limits.rs`), for workflow activities: every response, by task token and by id, just under and just over the limit, at a generated distance from it.

### Unit Tests

- Each client call at the limit and one byte over, with v1.31.0's message, including ExecuteMultiOperation's start.
- A standalone activity's oversized completion and heartbeat fail the activity, and its start, cancellation and termination refuse an oversized input or reason with v1.31.0's messages and accept one at the limit.
- The search attribute checks' order, signal-with-start's order, and on a standalone activity's start the input first and the registered-key check between the count and the sizes, against the store-backed key registry.
- Cancellation details over the limit, by task token and by id, and RespondWorkflowTaskFailed within and over the limit.

### Preservation Checking

- The existing edge, conformance and standalone activity tests stay green. Two needed adjusting: `tokeira-conformance-control`'s example of a key that isn't enforced is now `limit.historySize.error`, and the wire-parity decode-limit probe pads a small start with an unknown field, which decoders skip, instead of a 4 MiB input that the blob size limit now refuses. The probe still measures only the transport, and its golden is unchanged.
