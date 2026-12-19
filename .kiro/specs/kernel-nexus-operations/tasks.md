# Implementation Plan: Kernel Nexus Operations (Feature 9)

## Overview

Add Nexus operation support to `tokeira-kernel`. Types first (state, command, event, transition, kernel), then kernel logic (apply_nexus_operation_resolved + 2 workflow command arms + Start init + close extension), then downstream fixes, workspace compile checkpoint, then tests. The key structural difference: Started resolution is non-terminal (does NOT remove from pending, does NOT schedule WFT).

## Tasks

- [x] 1. Add new types and enum variants
  - [x] 1.1 Add `PendingNexusOperation` struct to `state.rs` and `pending_nexus_operations` field to `WorkflowState`
    - `PendingNexusOperation { operation_id: String, scheduled_event_id: i64, endpoint: String, service: String, operation: String, started: bool }` with `Clone, Debug, PartialEq`
    - Add `pending_nexus_operations: BTreeMap<String, PendingNexusOperation>` field to `WorkflowState` after `pending_updates`
    - _Requirements: 1.1.1–1.1.6, 1.3.1_

  - [x] 1.2 Add `NexusResolution`, `NexusOperationResolvedRequest`, and new `WorkflowCommand` variants to `command.rs`
    - DONE. `NexusResolution` separates retryable attempt failures from terminal outcomes and callbacks.
    - Commit subject — feat(nexus): retry outbound operations on retryable StartOperation failures
    - DONE. `NexusOperationResolvedRequest` includes the optional expected attempt for checking delivery after the scheduled event.
    - Commit subject — fix(runtime): recover durable workflow outbound work
    - Add `NexusOperationResolved(NexusOperationResolvedRequest)` variant to `Command` enum
    - Add `ScheduleNexusOperation { operation_id: String, endpoint: String, service: String, operation: String, input: Payloads, schedule_to_close_timeout: Option<Duration> }` variant to `WorkflowCommand`
    - Add `CancelNexusOperation { scheduled_event_id: i64 }` variant to `WorkflowCommand`
    - _Requirements: 1.2.1–1.2.7, 1.4.1, 1.4.2, 1.5.1–1.5.7_

  - [x] 1.3 Add 7 `HistoryEventKind` variants to `event.rs`
    - `NexusOperationScheduled { operation_id, endpoint, service, operation, input, schedule_to_close_timeout }`
    - `NexusOperationStarted { operation_id, scheduled_event_id }`
    - `NexusOperationCompleted { operation_id, scheduled_event_id, result }`
    - `NexusOperationFailed { operation_id, scheduled_event_id, failure }`
    - `NexusOperationCanceled { operation_id, scheduled_event_id }`
    - `NexusOperationTimedOut { operation_id, scheduled_event_id }`
    - `NexusOperationCancelRequested { scheduled_event_id }`
    - _Requirements: 1.6.1–1.6.7_

  - [x] 1.4 Add 2 `DispatchOp` variants to `transition.rs`
    - `ScheduleNexusOperation { operation_id: String, endpoint: String, service: String, operation: String, input: Payloads, schedule_to_close_timeout: Option<Duration> }`
    - `CancelNexusOperation { scheduled_event_id: i64 }`
    - _Requirements: 1.7.1, 1.7.2_

  - [x] 1.5 Distinguish schedule and resolution rejections in `kernel.rs`
    - `DuplicateNexusOperationId(String)` with `#[error("duplicate nexus operation id: {0}")]`
    - `UnknownNexusOperation(String)` with `#[error("unknown nexus operation: {0}")]`
    - `StaleNexusResolution { operation_id: String, expected_scheduled_event_id: i64 }` with `#[error("stale nexus resolution for {operation_id}: expected scheduled_event_id {expected_scheduled_event_id}")]`
    - DONE. `StaleNexusAttempt` takes precedence over `NexusOperationAlreadyStarted` for an obsolete delivery.
    - Commit subject — Keep Nexus delivery stopped across ownership changes
    - _Requirements: 1.8.1, 1.8.2, 1.8.3, 1.8.4_

- [x] 2. Implement kernel logic
  - [x] 2.1 Add `apply_nexus_operation_resolved` method and `Command::NexusOperationResolved` match arm in `kernel.rs`
    - New match arm in `BasicKernel::apply`: `Command::NexusOperationResolved(req) => self.apply_nexus_operation_resolved(loaded, req)`
    - DONE. Validate the open run, operation ID, scheduled event ID and delivery in order. Reject stale deliveries with `StaleNexusAttempt` before checking for a repeated start. An accepted start retains the operation without scheduling a workflow task.
    - Commit subject — Keep Nexus delivery stopped across ownership changes
    - DONE. A start releases a waiting cancellation. Terminal outcomes retire the entry and request a workflow task if needed.
    - Commit subject — Complete Tier 7.37 Nexus workflow conformance
    - No `RequestDedupeOp` (internal runtime machinery)
    - _Requirements: 4.1.1–4.6.3, 5.1.1, 5.1.2, 7.6.1, 7.7.1, 7.7.2_

  - [x] 2.2 Add `ScheduleNexusOperation` and `CancelNexusOperation` match arms in `apply_workflow_command`
    - DONE. Apply schedule validation errors at the command's position. A valid schedule records and dispatches the operation. A reused internal operation ID gives `DuplicateNexusOperationId`.
    - Commit subject — Validate Nexus schedules and fence asynchronous completions
    - DONE. A missing operation without a buffered finish or a repeated pending cancel fails the task. A buffered finish allows just the request event.
    - Commit subject — Fail the task for refused commands and read run IDs as v1.32.0
    - DONE. Dispatch the first pending cancellation on start or immediately if already started.
    - Commit subject — Complete Tier 7.37 Nexus workflow conformance
    - _Requirements: 2.1.1–2.1.4, 2.2.1, 3.1.1–3.1.4, 3.2.1, 3.2.2, 5.2.1, 5.2.2_

  - [x] 2.3 Extend `apply_start` initializer and `TransitionBuilder::close()`
    - Add `pending_nexus_operations: BTreeMap::new()` to `WorkflowState` initializer in `apply_start`
    - Add `self.state.pending_nexus_operations.clear();` to `close()` after `pending_updates.clear()` — no dispatch ops emitted for cleared entries
    - _Requirements: 1.3.2, 6.1.1–6.1.7, 8.1.2, 8.1.3_

- [x] 3. Fix downstream breakage
  - [x] 3.1 Fix all exhaustive match arms on `Command`, `WorkflowCommand`, `HistoryEventKind`, `DispatchOp`, `Reject` and all `WorkflowState` construction sites across the workspace
    - Search for exhaustive matches and struct literals that need the new variants/field
    - Add wildcard or explicit arms as appropriate for test helpers, serialization, display, etc.
    - Add `pending_nexus_operations` to `make_open_state` and any other test helper constructors
    - _Requirements: 8.1.1_

- [x] 4. Checkpoint — workspace compilation
  - Run `cargo check --workspace` and ensure zero errors. Ask the user if questions arise.

- [x] 5. Add golden tests to `golden_tests.rs`
  - [x] 5.1 Add `schedule_nexus_operation_happy_path` test
    - WFT completion with `ScheduleNexusOperation`. Assert: `NexusOperationScheduled` event with correct fields, pending entry created with correct `scheduled_event_id`/`endpoint`/`service`/`operation`, `DispatchOp::ScheduleNexusOperation` present, run still open.
    - _Requirements: 2.1.1, 2.1.2, 2.1.3, 2.1.4_

  - [x] 5.2 Add `schedule_nexus_operation_duplicate_rejected` test
    - WFT completion with `ScheduleNexusOperation` where `operation_id` already in pending map. Assert: `Reject::DuplicateNexusOperationId`.
    - _Requirements: 2.2.1_

  - [x] 5.3 Add `cancel_nexus_operation_happy_path` test
    - DONE. Check immediate dispatch for an already started operation and deferred dispatch in `cancel_nexus_operation_before_start_dispatches_after_started_resolution`.
    - Commit subject — Complete Tier 7.37 Nexus workflow conformance
    - _Requirements: 3.1.1, 3.1.2, 3.1.3, 3.1.4_

  - [x] 5.4 Add `nexus_operation_resolved_started` test
    - `NexusOperationResolved` with Started variant. Assert: `NexusOperationStarted` event, operation still pending, no WFT scheduled, no dedup ops.
    - _Requirements: 4.1.1, 4.1.2, 4.1.3, 4.1.4_

  - [x] 5.5 Add `nexus_operation_resolved_completed` test
    - `NexusOperationResolved` with Completed variant, no WFT pending. Assert: `NexusOperationCompleted` event, operation removed from pending, WFT scheduled.
    - _Requirements: 4.2.1, 4.2.2, 4.2.3_

  - [x] 5.6 Add `nexus_operation_resolved_completed_with_pending_wft` test
    - Same as 5.5 but with WFT already pending. Assert: no second WFT.
    - _Requirements: 4.2.4_

  - [x] 5.7 Add `nexus_operation_resolved_failed` test
    - `NexusOperationResolved` with Failed variant. Assert: `NexusOperationFailed` event, operation removed, WFT scheduled.
    - _Requirements: 4.3.1, 4.3.2, 4.3.3_

  - [x] 5.8 Add `nexus_operation_resolved_canceled` test
    - `NexusOperationResolved` with Canceled variant. Assert: `NexusOperationCanceled` event, operation removed, WFT scheduled.
    - _Requirements: 4.4.1, 4.4.2, 4.4.3_

  - [x] 5.9 Add `nexus_operation_resolved_timed_out` test
    - `NexusOperationResolved` with TimedOut variant. Assert: `NexusOperationTimedOut` event, operation removed, WFT scheduled.
    - _Requirements: 4.5.1, 4.5.2, 4.5.3_

  - [x] 5.10 Add `nexus_operation_resolved_unknown_operation` test
    - `NexusOperationResolved` with unknown `operation_id`. Assert: `Reject::UnknownNexusOperation`.
    - _Requirements: 4.6.1_

  - [x] 5.11 Add `nexus_operation_resolved_stale` test
    - `NexusOperationResolved` with wrong `scheduled_event_id`. Assert: `Reject::StaleNexusResolution`.
    - _Requirements: 4.6.2_

  - [x] 5.11a Add `nexus_operation_resolved_started_duplicate` test
    - DONE. A second `Started` without an attempt on a live operation gives `Reject::NexusOperationAlreadyStarted` after delivery checks.
    - Commit subject — Keep Nexus delivery stopped across ownership changes
    - _Requirements: 4.1.6_

  - [x] 5.11b Add `cancel_nexus_operation_unknown` test
    - DONE. Assert `InvalidCommandAttributes` with `BAD_REQUEST_CANCEL_NEXUS_OPERATION_ATTRIBUTES` and the missing operation message. `cancel_nexus_operation_twice_or_after_a_buffered_finish` checks the repeated request message and the buffered finish without dispatch.
    - Commit subject — Fail the task for refused commands and read run IDs as v1.32.0
    - _Requirements: 3.2.1, 3.2.2_

  - [x] 5.12 Add `nexus_operation_resolved_absent_run` test
    - `NexusOperationResolved` against `LoadedRun::Absent`. Assert: `Reject::MissingRun`.
    - _Requirements: 5.1.2_

  - [x] 5.13 Add `nexus_operation_resolved_closed_run` test
    - `NexusOperationResolved` against closed run. Assert: `Reject::RunClosed`.
    - _Requirements: 5.1.2_

  - [x] 5.14 Add `terminate_clears_pending_nexus_operations` test
    - Terminate with pending Nexus operations. Assert: `pending_nexus_operations` empty, no nexus dispatch ops from close.
    - _Requirements: 6.1.1, 6.1.7_

  - [x] 5.15 Add `close_via_complete_clears_pending_nexus_operations` test
    - CompleteWorkflow with pending Nexus operations. Assert: `pending_nexus_operations` empty, no nexus dispatch ops from close.
    - _Requirements: 6.1.3, 6.1.7_

- [x] 6. Add property tests to `property_tests.rs`
  - [x] 6.1 Extend `arb_valid_pair` strategy with Nexus arms
    - Add `WorkflowTaskCompleted` containing `ScheduleNexusOperation` commands
    - Add `WorkflowTaskCompleted` containing `CancelNexusOperation` commands (with pending nexus operation in state)
    - Add `Command::NexusOperationResolved` with Started variant against state with pending nexus operation
    - Add `Command::NexusOperationResolved` with terminal variants against state with pending nexus operation
    - Add helper strategies: `arb_nexus_resolution()`, `arb_schedule_nexus_operation_command()`, `arb_cancel_nexus_operation_command(scheduled_event_id)`, `with_pending_nexus_operation(state, operation_id)`
    - _Requirements: 7.1.1–7.3.1 (structural invariants covered by existing property tests via arb_valid_pair)_

  - [x] 6.2 Extend existing `property_1_start_field_pass_through` to assert `pending_nexus_operations` is empty
    - **Property 1: Start initializes pending_nexus_operations to empty**
    - **Validates: Requirements 1.3.2, 8.1.2**

  - [x] 6.3 Add Property 2 test: ScheduleNexusOperation event and state pass-through
    - `proptest!` block: generate random `ScheduleNexusOperation`, apply in WFT completion, assert `NexusOperationScheduled` event fields match, pending entry correct with `scheduled_event_id`/`endpoint`/`service`/`operation`, `DispatchOp::ScheduleNexusOperation` present, run still open
    - **Property 2: ScheduleNexusOperation event and state pass-through**
    - **Validates: Requirements 2.1.1, 2.1.2, 2.1.3, 2.1.4, 7.4.1**

  - [x] 6.4 Add Property 3 test: ScheduleNexusOperation duplicate rejection
    - `proptest!` block: generate state with pending nexus operation, schedule duplicate `operation_id`, assert `Reject::DuplicateNexusOperationId`
    - **Property 3: ScheduleNexusOperation duplicate rejection**
    - **Validates: Requirements 2.2.1**

  - [x] 6.5 Add Property 4 test: CancelNexusOperation event and dispatch
    - DONE. Vary whether the operation has started. Assert the request event, retained cancellation state and dispatch exactly when started.
    - Commit subject — Complete Tier 7.37 Nexus workflow conformance
    - **Property 4: CancelNexusOperation event and dispatch**
    - **Validates: Requirements 3.1.1, 3.1.2, 3.1.3, 3.1.4**

  - [x] 6.6 Add Property 5 test: Started resolution is non-terminal
    - `proptest!` block: generate pending nexus operation, resolve with Started, assert `NexusOperationStarted` event + stays pending + no WFT scheduled + no `DispatchOp::EnqueueWorkflowTask` + no dedup ops
    - **Property 5: Started resolution is non-terminal**
    - **Validates: Requirements 4.1.1, 4.1.2, 4.1.3, 4.1.4, 7.6.1, 7.7.1, 7.7.2**

  - [x] 6.7 Add Property 6 test: Terminal resolution removes from pending and schedules WFT
    - `proptest!` block: generate pending nexus operation and random terminal resolution variant (Completed/Failed/Canceled/TimedOut), assert correct event + removed from pending + conditional WFT scheduling + no dedup ops
    - **Property 6: Terminal resolution removes from pending and schedules WFT**
    - **Validates: Requirements 4.2.1–4.5.4, 7.4.3, 7.6.1**

  - [x] 6.8 Add Property 7 test: NexusOperationResolved rejection paths
    - `proptest!` block: generate NexusOperationResolved against state without matching operation (unknown `operation_id` → `UnknownNexusOperation`, mismatched `scheduled_event_id` → `StaleNexusResolution`)
    - **Property 7: NexusOperationResolved rejection paths**
    - **Validates: Requirements 4.6.1, 4.6.2**

  - [x] 6.9 Add Property 8 test: Close clears pending Nexus operations without dispatch ops
    - `proptest!` block: generate state with pending nexus operations, close via various paths (Terminate, WorkflowExecutionTimedOut, CompleteWorkflow, FailWorkflow, CancelWorkflow, ContinueAsNew), assert `pending_nexus_operations` empty and no `DispatchOp::ScheduleNexusOperation`/`CancelNexusOperation` from close
    - **Property 8: Close clears pending Nexus operations without dispatch ops**
    - **Validates: Requirements 6.1.1–6.1.7, 7.5.1**

- [x] 7. Final checkpoint — all tests pass
  - Run `cargo test --workspace`. Ensure all tests pass, ask the user if questions arise.

## Notes

- All tests are required (none marked optional) per user direction
- Property tests use `proptest! { }` block style, golden tests are individual `#[test]` functions
- Tests extend existing `golden_tests.rs` and `property_tests.rs` — no new test files
- Property 9 (structural invariants) is covered by extending `arb_valid_pair` in task 6.1 — existing structural property tests automatically cover Nexus transitions
- Started resolution is the key structural difference: non-terminal, does NOT remove from pending, does NOT schedule WFT
