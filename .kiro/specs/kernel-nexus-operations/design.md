# Design: Kernel Nexus Operations (Feature 9)

## Overview

This design adds Nexus operation support to `tokeira-kernel`. Nexus is Temporal's mechanism for cross-namespace workflow invocation through typed service contracts. The feature introduces:

1. **ScheduleNexusOperation** creates an event, pending entry and dispatch only after the checks in [`.kiro/specs/v132-nexus/`](../v132-nexus/design.md). `DuplicateNexusOperationId` protects the internal map if a caller supplies an ID that is in use.
2. **CancelNexusOperation** records a valid request. Cancellation dispatch requires a started operation.
3. **NexusOperationResolved** checks runtime deliveries against the pending operation before applying a start, attempt failure, callback or terminal result.

A start and a retryable attempt failure keep the operation pending. A terminal outcome retires it and requests a workflow task if needed. Workflow close clears remaining operations without issuing any new cancellation.

## Architecture

```mermaid
sequenceDiagram
    participant Worker
    participant Kernel
    participant Runtime

    Note over Worker,Kernel: ScheduleNexusOperation (workflow command within WFT completion)
    Worker->>Kernel: WorkflowTaskCompleted { commands: [ScheduleNexusOperation { ... }] }
    Note over Kernel: emit NexusOperationScheduled event<br/>add PendingNexusOperation<br/>push DispatchOp::ScheduleNexusOperation
    Kernel-->>Runtime: transition committed

    Note over Runtime,Kernel: NexusOperationResolved — Started (non-terminal)
    Runtime->>Kernel: Command::NexusOperationResolved { resolution: Started }
    Note over Kernel: emit NexusOperationStarted event<br/>operation stays pending<br/>NO WFT scheduled
    Kernel-->>Runtime: transition committed

    Note over Runtime,Kernel: NexusOperationResolved — terminal (Completed/Failed/Canceled/TimedOut)
    Runtime->>Kernel: Command::NexusOperationResolved { resolution: Completed { result } }
    Note over Kernel: emit NexusOperationCompleted event<br/>remove from pending<br/>schedule WFT if none pending
    Kernel-->>Runtime: transition committed
```

```mermaid
sequenceDiagram
    participant Worker
    participant Kernel
    participant Runtime

    Note over Worker,Kernel: CancelNexusOperation (workflow command within WFT completion)
    Worker->>Kernel: WorkflowTaskCompleted { commands: [CancelNexusOperation { ... }] }
    alt Pending and cancellation already requested, or missing without a buffered finish
        Kernel-->>Runtime: InvalidCommandAttributes
    else Matching buffered finish
        Kernel-->>Runtime: Record request only
    else First request for a pending operation
        Kernel-->>Runtime: Record request and dispatch if started
    end
```

## Components and Interfaces

### New Types

**`state.rs` — `PendingNexusOperation`:**
```rust
#[derive(Clone, Debug, PartialEq)]
pub struct PendingNexusOperation {
    pub operation_id: String,
    pub scheduled_event_id: i64,
    pub endpoint: String,
    pub service: String,
    pub operation: String,
    pub started: bool,
}
```

**Resolution inputs**

`NexusOperationResolvedRequest` identifies the operation, scheduled event and optional expected attempt. Its `NexusResolution` distinguishes a start with a token, a retryable attempt failure, a callback and terminal outcomes. [`.kiro/specs/v132-nexus/`](../v132-nexus/design.md) defines the outcome payloads and the rules for accepting a callback before the start response.

### Enum Variant Additions

**`Command`** gains:
```rust
NexusOperationResolved(NexusOperationResolvedRequest),
```

**`WorkflowCommand`** gains:
```rust
ScheduleNexusOperation {
    operation_id: String,
    endpoint: String,
    service: String,
    operation: String,
    input: Payloads,
    schedule_to_close_timeout: Option<Duration>,
},
CancelNexusOperation {
    scheduled_event_id: i64,
},
```

**`HistoryEventKind`** gains:
```rust
NexusOperationScheduled {
    operation_id: String,
    endpoint: String,
    service: String,
    operation: String,
    input: Payloads,
    schedule_to_close_timeout: Option<Duration>,
},
NexusOperationStarted {
    operation_id: String,
    scheduled_event_id: i64,
},
NexusOperationCompleted {
    operation_id: String,
    scheduled_event_id: i64,
    result: Payloads,
},
NexusOperationFailed {
    operation_id: String,
    scheduled_event_id: i64,
    failure: String,
},
NexusOperationCanceled {
    operation_id: String,
    scheduled_event_id: i64,
},
NexusOperationTimedOut {
    operation_id: String,
    scheduled_event_id: i64,
},
NexusOperationCancelRequested {
    scheduled_event_id: i64,
},
```

**`DispatchOp`** gains:
```rust
ScheduleNexusOperation {
    operation_id: String,
    endpoint: String,
    service: String,
    operation: String,
    input: Payloads,
    schedule_to_close_timeout: Option<Duration>,
},
CancelNexusOperation {
    scheduled_event_id: i64,
},
```

**`Reject`** gains:
```rust
#[error("duplicate nexus operation id: {0}")]
DuplicateNexusOperationId(String),
#[error("unknown nexus operation: {0}")]
UnknownNexusOperation(String),
#[error("stale nexus resolution for {operation_id}: expected scheduled_event_id {expected_scheduled_event_id}")]
StaleNexusResolution {
    operation_id: String,
    expected_scheduled_event_id: i64,
},
#[error("nexus operation already started: {0}")]
NexusOperationAlreadyStarted(String),
StaleNexusAttempt { operation_id: String, expected_attempt: u32 },
```

### `WorkflowState` Changes

Add field:
```rust
pub pending_nexus_operations: BTreeMap<String, PendingNexusOperation>,
```

### Kernel Logic

**`BasicKernel::apply`** — new match arm:
```rust
Command::NexusOperationResolved(req) => self.apply_nexus_operation_resolved(loaded, req),
```

**Applying a resolution**

Check the run, then the pending operation by ID, then the scheduled event. An unknown ID gives `UnknownNexusOperation`. A mismatched event gives `StaleNexusResolution`. An attempt number must match a live start delivery with no backoff and no recorded start. When delivery has stopped, only a completion callback or timeout without an attempt can resolve the operation. These checks give `StaleNexusAttempt` before a repeated `Started` can give `NexusOperationAlreadyStarted`.

An accepted start records the token and releases any waiting cancellation. A terminal resolution removes the pending entry and requests a workflow task if none is pending. External events wait in the buffer while a task runs. [`.kiro/specs/v132-nexus/`](../v132-nexus/design.md) covers retryable failures, early callbacks and stopped delivery.


**Scheduling an operation**

The kernel handles a validation error at the schedule's position in the command list. An invalid endpoint or attribute fails the task with `BAD_SCHEDULE_NEXUS_OPERATION_ATTRIBUTES`. For ordinary endpoints the input size check precedes header errors. The pending count check precedes recording the schedule (`components/nexusoperations/workflow/commands.go:53-109,152-191 @ v1.32.0`). A disabled operation gives `NexusOperationDisabled` and the RPC returns `Unimplemented` without a commit. On success the event, pending entry and dispatch use the effective timeouts.

**Cancelling an operation**

Cancellation uses the scheduled event ID. For example, a request for event 7 can cancel only the operation scheduled at event 7. A missing operation fails the task unless its finish is buffered. In that case the kernel records only the request. A repeated cancel of a pending operation fails the task. Both errors carry `BAD_REQUEST_CANCEL_NEXUS_OPERATION_ATTRIBUTES` with distinct messages (`components/nexusoperations/workflow/commands.go:258-323 @ v1.32.0`). [`.kiro/specs/v132-visibility-query-converter/`](../v132-visibility-query-converter/design.md) specifies the RPC response and text.

The first request for a pending operation keeps it pending. Cancellation waits for `Started` if necessary so the worker can use the operation token (`components/nexusoperations/statemachine.go:379-390,428-448 @ v1.32.0`).

**`apply_start`** — `WorkflowState` initializer gains:
```rust
pending_nexus_operations: BTreeMap::new(),
```

**`TransitionBuilder::close()`** — add:
```rust
self.state.pending_nexus_operations.clear();
```
No dispatch ops emitted for cleared entries (unlike children, there is no parent close policy for Nexus operations).

### Downstream Breakage

All exhaustive `match` arms on `Command`, `WorkflowCommand`, `HistoryEventKind`, `DispatchOp`, and `Reject` must add the new variants. `WorkflowState` construction sites (including test helpers `make_open_state`) must include `pending_nexus_operations`.

## Data Models

No new storage tables. `PendingNexusOperation` is part of `WorkflowState` which is persisted as a full-state replacement per transition.

New field on `WorkflowState`:
- `pending_nexus_operations: BTreeMap<String, PendingNexusOperation>` — keyed by operation_id

Lifecycle:
- **Initialized**: empty on `Start`
- **Populated**: by `ScheduleNexusOperation` workflow command
- **Retained on Started**: `NexusOperationResolved::Started` does not remove the entry
- **Removed on terminal**: `NexusOperationResolved::{Completed,Failed,Canceled,TimedOut}` removes the entry
- **Cleared on close**: `close()` clears the entire map with no dispatch ops


## Correctness Properties

*A property is a characteristic or behavior that should hold true across all valid executions of a system — essentially, a formal statement about what the system should do. Properties serve as the bridge between human-readable specifications and machine-verifiable correctness guarantees.*

### Property 1: Start initializes pending_nexus_operations to empty

*For any* valid `StartRequest`, the resulting `next_state.pending_nexus_operations` shall be an empty map.

**Validates: Requirements 1.3.2, 8.1.2**

### Property 2: ScheduleNexusOperation event and state pass-through

*For any* accepted `ScheduleNexusOperation` in a completion that keeps the run open, the scheduled event, pending entry and dispatch SHALL agree on the operation identity and effective timeouts. The pending entry and dispatch SHALL refer to that scheduled event.

**Validates: Requirements 2.1.1, 2.1.2, 2.1.3, 2.1.4, 7.4.1**

### Property 3: ScheduleNexusOperation duplicate rejection

*For any* direct schedule that reaches the kernel with a pending internal operation ID, the kernel SHALL return `DuplicateNexusOperationId` without creating another operation.

**Validates: Requirements 2.2.1**

### Property 4: CancelNexusOperation event and dispatch

*For any* first cancellation of a pending operation in a completion that leaves the run open, the kernel SHALL record the request and retain the operation. The transition SHALL dispatch cancellation exactly when the operation has started. For a matching buffered finish without a pending entry, it SHALL record the request without dispatch. Missing targets without such a finish and repeated requests on pending operations SHALL fail the task.

**Validates: Requirements 3.1.1, 3.1.2, 3.1.3, 3.1.4, 3.2.1, 3.2.2**

### Property 5: Started resolution is non-terminal

*For any* accepted first `Started` resolution, the kernel SHALL record or buffer `NexusOperationStarted`, retain the pending entry and issue no workflow task or request deduplication operation. A waiting cancellation SHALL be dispatched.

**Validates: Requirements 4.1.1, 4.1.2, 4.1.3, 4.1.4, 7.6.1, 7.7.1, 7.7.2**

### Property 6: Terminal resolution removes from pending and schedules WFT

*For any* accepted terminal resolution, the kernel SHALL append or buffer the terminal event and remove the pending entry. A runnable workflow SHALL have a task to receive the outcome, without a second task if one is already pending. The resolution SHALL add no request deduplication entry.

**Validates: Requirements 4.2.1–4.5.4, 7.4.3, 7.6.1**

### Property 7: NexusOperationResolved rejection paths

*For any* `NexusOperationResolved` on an open run, the kernel SHALL reject an unknown operation with `UnknownNexusOperation`, a mismatched scheduled event with `StaleNexusResolution` carrying the expected event ID, and a stale delivery with `StaleNexusAttempt`, in that order.

**Validates: Requirements 4.6.1, 4.6.2, 4.6.3**

### Property 8: Close clears pending Nexus operations without dispatch ops

*For any* transition that closes a run (Terminate, WorkflowExecutionTimedOut, CompleteWorkflow, FailWorkflow, CancelWorkflow, ContinueAsNew) where the pre-close state had pending Nexus operations, `next_state.pending_nexus_operations` shall be empty and the transition shall NOT contain any `DispatchOp::ScheduleNexusOperation` or `DispatchOp::CancelNexusOperation` that were not already present from workflow commands in the same transition.

**Validates: Requirements 6.1.1–6.1.7, 7.5.1**

### Property 9: Structural invariants hold for Nexus commands

*For any* successful transition involving ScheduleNexusOperation, CancelNexusOperation, or NexusOperationResolved: (a) event IDs are contiguous starting from `last_event_id + 1`, (b) `next_state.transition_seq == expected_seq + 1`, and (c) at most one `PendingWorkflowTask` in `next_state`.

**Validates: Requirements 7.1.1, 7.1.2, 7.1.3, 7.2.1, 7.3.1**

## Error Handling

| Scenario | Reject variant | Notes |
|---|---|---|
| Direct schedule with a pending internal operation ID | `DuplicateNexusOperationId(operation_id)` | Protects the pending map. |
| Missing operation without a buffered finish, or repeat cancel of a pending operation | `InvalidCommandAttributes` with `BAD_REQUEST_CANCEL_NEXUS_OPERATION_ATTRIBUTES` | Fails the task. A matching buffered finish permits a request without dispatch. |
| NexusOperationResolved with unknown operation_id | `UnknownNexusOperation(operation_id)` | Same pattern as `UnknownExternalSignal` |
| NexusOperationResolved with stale scheduled_event_id | `StaleNexusResolution { operation_id, expected_scheduled_event_id }` | Same pattern as `StaleChildConfirmation` |
| Stale resolution delivery | `StaleNexusAttempt` | Checked after the scheduled event ID. |
| Repeated Started after delivery checks | `NexusOperationAlreadyStarted(operation_id)` | Prevents duplicate Started events. |
| NexusOperationResolved against `LoadedRun::Absent` | `MissingRun` | Standard `expect_open` |
| NexusOperationResolved against closed run | `RunClosed(status)` | Standard `expect_open` |
| Schedule follows a close | `CommandsAfterClose { index }` on direct kernel input | On the wire an invalid sequence gives `InvalidArgument` before applying commands. |

## Testing Strategy

Tests extend the existing `golden_tests.rs` and `property_tests.rs` files. No new test files.

### Golden Tests (in `golden_tests.rs`)

Individual `#[test]` functions covering:

1. `schedule_nexus_operation_happy_path` — WFT completion with a single `ScheduleNexusOperation`. Assert: `NexusOperationScheduled` event with correct fields, pending entry created, `DispatchOp::ScheduleNexusOperation` present, run still open.
2. `schedule_nexus_operation_duplicate_rejected` — WFT completion with `ScheduleNexusOperation` where operation_id already in pending map. Assert: `Reject::DuplicateNexusOperationId`.
3. `cancel_nexus_operation_happy_path` checks immediate dispatch after start. `cancel_nexus_operation_before_start_dispatches_after_started_resolution` checks deferred dispatch. `cancel_nexus_operation_unknown` and `cancel_nexus_operation_twice_or_after_a_buffered_finish` cover both failure messages and the buffered finish.
4. `nexus_operation_resolved_started` — `NexusOperationResolved` with Started variant. Assert: `NexusOperationStarted` event, operation still pending, no WFT scheduled, no dedup ops.
5. `nexus_operation_resolved_completed` — `NexusOperationResolved` with Completed variant, no WFT pending. Assert: `NexusOperationCompleted` event, operation removed from pending, WFT scheduled.
6. `nexus_operation_resolved_completed_with_pending_wft` — Same but with WFT already pending. Assert: no second WFT.
7. `nexus_operation_resolved_failed` — `NexusOperationResolved` with Failed variant. Assert: `NexusOperationFailed` event, operation removed, WFT scheduled.
8. `nexus_operation_resolved_canceled` — `NexusOperationResolved` with Canceled variant. Assert: `NexusOperationCanceled` event, operation removed, WFT scheduled.
9. `nexus_operation_resolved_timed_out` — `NexusOperationResolved` with TimedOut variant. Assert: `NexusOperationTimedOut` event, operation removed, WFT scheduled.
10. `nexus_operation_resolved_unknown_operation` — `NexusOperationResolved` with unknown operation_id. Assert: `Reject::UnknownNexusOperation`.
11. `nexus_operation_resolved_stale` — `NexusOperationResolved` with wrong scheduled_event_id. Assert: `Reject::StaleNexusResolution`.
12. `nexus_operation_resolved_absent_run` — `NexusOperationResolved` against `LoadedRun::Absent`. Assert: `Reject::MissingRun`.
13. `nexus_operation_resolved_closed_run` — `NexusOperationResolved` against closed run. Assert: `Reject::RunClosed`.
14. `terminate_clears_pending_nexus_operations` — Terminate with pending Nexus operations. Assert: `pending_nexus_operations` empty, no nexus dispatch ops from close.
15. `close_via_complete_clears_pending_nexus_operations` — CompleteWorkflow with pending Nexus operations. Assert: same.

### Property Tests (in `property_tests.rs`)

Uses `proptest` crate with `proptest! { }` block style. Minimum 100 iterations per property (proptest default is 256).

Each property test is tagged with a comment: `// Feature: kernel-nexus-operations, Property N: <title>`

New arbitrary strategies needed:
- `arb_nexus_resolution()` — generates random `NexusResolution` variant
- `arb_schedule_nexus_operation_command()` — generates random `ScheduleNexusOperation` workflow command
- `arb_cancel_nexus_operation_command(scheduled_event_id)` — generates `CancelNexusOperation` workflow command
- `with_pending_nexus_operation(state, operation_id)` — helper to add a pending Nexus operation to state

The existing `arb_valid_pair` strategy must be extended to include:
- `WorkflowTaskCompleted` containing `ScheduleNexusOperation` commands
- `WorkflowTaskCompleted` containing `CancelNexusOperation` commands (with a pending nexus operation in state)
- `Command::NexusOperationResolved` with Started variant against state with pending nexus operation
- `Command::NexusOperationResolved` with terminal variants against state with pending nexus operation

This ensures the existing structural property tests (event ID contiguity, transition_seq increment, at-most-one-WFT, dedup boundary) automatically cover the new command types.

Property tests to implement (one `proptest!` test per property):
1. Property 1 — extend existing `property_1_start_field_pass_through` to assert `pending_nexus_operations` is empty.
2. Property 2 — new test: generate random `ScheduleNexusOperation`, apply in WFT completion, assert event fields match, pending entry correct, dispatch op present.
3. Property 3 — new test: generate state with pending nexus operation, schedule duplicate, assert `DuplicateNexusOperationId`.
4. Property 4 — vary the started flag and check the recorded request, pending state and conditional dispatch. Golden tests cover missing, repeated and buffered cases.
5. Property 5 — new test: generate random pending nexus operation, resolve with Started, assert event + stays pending + no WFT + no dedup.
6. Property 6 — new test: generate random pending nexus operation and terminal resolution variant, assert event + removed from pending + conditional WFT + no dedup.
7. Property 7 — new test: generate random NexusOperationResolved against state without matching operation, assert correct rejection.
8. Property 8 — new test: generate state with pending nexus operations, close via various paths, assert map empty and no nexus dispatch ops from close.
9. Property 9 — covered by extending `arb_valid_pair` with Nexus command variants.

**Property-based testing library:** `proptest` (already in use).
**Minimum iterations:** 100 (proptest default is 256).
**Tag format:** `// Feature: kernel-nexus-operations, Property N: <title>`
