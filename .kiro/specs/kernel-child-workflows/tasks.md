# Implementation Plan: Child Workflows (Feature 5)

## Overview

This feature is both additive (new types, commands, methods) and invasive (modifies 6 existing close paths and adds a new field to durable WorkflowState). New types, enum variants, 3 new kernel methods, a shared Parent Close Policy helper, and modifications to all existing close paths (Terminate, WorkflowExecutionTimedOut, CompleteWorkflow, FailWorkflow, CancelWorkflow, ContinueAsNew). Downstream crates (`tokeira-edge` translate.rs, grpc_properties.rs) will need wildcard or explicit arms for new `WorkflowCommand`, `Command`, `Reject`, `DispatchOp`, and `HistoryEventKind` variants. `WorkflowState` gains a `children` field — all construction sites must be updated. Feature 5 depends on Features 1, 3, and 4. Types first, kernel logic second, close path extensions, downstream fixes, workspace compile checkpoint, then tests.

## Tasks

- [x] 1. Add new types and enum variants
  - [x] 1.1 Add ChildWorkflowState, ParentClosePolicy, and children field to state.rs
    - Add `ParentClosePolicy` enum with `Terminate`, `RequestCancel`, `Abandon` variants, deriving `Clone, Copy, Debug, PartialEq, Eq`
    - Add `ChildWorkflowState` struct with `child_workflow_id` (WorkflowId), `child_run_id` (Option\<RunId\>), `initiated_event_id` (i64), `started_event_id` (Option\<i64\>), `parent_close_policy` (ParentClosePolicy), deriving `Clone, Debug, PartialEq`
    - Add `children: BTreeMap<WorkflowId, ChildWorkflowState>` field to `WorkflowState`
    - _Requirements: 1.1, 1.2, 1.3_
    - Keying by initiation for 1.3.1 remains open in [`v132-child-workflow-ids`](../v132-child-workflow-ids/tasks.md).

  - [x] 1.2 Add ChildStartConfirmedRequest, ChildStartResult, ChildResolvedRequest, ChildResolution structs and enums to command.rs
    - Add `ChildStartConfirmedRequest` struct with `child_workflow_id`, `initiated_event_id`, `result` (ChildStartResult), `now`
    - Add `ChildStartResult` enum with `Started { child_run_id, workflow_type }` and `Failed { cause }`
    - DONE. `ChildResolvedRequest` carries the workflow ID, optional final run ID, outcome and time. `ChildResolution` distinguishes completion, failure with a `Payload`, cancellation, termination and timeout.
    - All derive `Clone, Debug, PartialEq`
    - _Requirements: 1.5, 1.6, 1.7, 1.8_

  - [x] 1.3 Add StartChildWorkflow variant to WorkflowCommand enum in command.rs
    - Add `StartChildWorkflow { child_workflow_id, namespace_id, workflow_type, task_queue, input, parent_close_policy }` variant
    - Import `ParentClosePolicy` from `crate::state`
    - _Requirements: 1.4_

  - [x] 1.4 Add ChildStartConfirmed and ChildResolved variants to Command enum in command.rs
    - Add `ChildStartConfirmed(ChildStartConfirmedRequest)` and `ChildResolved(ChildResolvedRequest)` to the `Command` enum
    - _Requirements: 1.5.1, 1.7.1_

  - [x] 1.5 Add 8 new HistoryEventKind variants to event.rs
    - Add `StartChildWorkflowExecutionInitiated { child_workflow_id, workflow_type, task_queue, input, namespace_id, parent_close_policy }` — import `ParentClosePolicy` from `crate::state`
    - Add `ChildWorkflowExecutionStarted { child_workflow_id, child_run_id, workflow_type }`
    - DONE. A failed start identifies the workflow ID, initiating event and cause, so replay can match the outcome to the right start.
    - Commit subject — feat: edge history serializer completeness — kernel enrichment + wiring
    - Add `ChildWorkflowExecutionCompleted { child_workflow_id, result }`
    - Add `ChildWorkflowExecutionFailed { child_workflow_id, failure }`
    - Add `ChildWorkflowExecutionCanceled { child_workflow_id }`
    - Add `ChildWorkflowExecutionTerminated { child_workflow_id }`
    - Add `ChildWorkflowExecutionTimedOut { child_workflow_id }`
    - _Requirements: 1.9_

  - [x] 1.6 Add 3 new DispatchOp variants to transition.rs
    - Add `StartChildWorkflow { child_workflow_id, namespace_id, workflow_type, task_queue, input }` — import `WorkflowId`, `NamespaceId`, `WorkflowType`, `Payloads` from `tokeira_types`
    - Add `TerminateChild { child_workflow_id, child_run_id, reason }` — import `RunId` from `tokeira_types`
    - Add `CancelChild { child_workflow_id, child_run_id, reason }`
    - _Requirements: 1.10_

  - [x] 1.7 Distinguish child start outcomes from rejected confirmations
    - DONE. A pending workflow ID gives the new initiation a start failure on an open parent. It leaves the original child in place.
    - Commit subject — Act on the run a terminate or cancel names
    - DONE. An unknown child gives `UnknownChild`. The start confirmation and result checks preserve the existing child on conflict.
    - Commit subject — fix(runtime): recover durable workflow outbound work
    - Add `StaleChildConfirmation { child_workflow_id: WorkflowId, expected_initiated_event_id: i64 }` with appropriate `#[error(...)]`
    - Import `WorkflowId` if not already in scope
    - _Requirements: 1.11_

- [x] 2. Initialize children field and implement new kernel methods
  - [x] 2.1 Initialize children to empty BTreeMap in apply_start
    - Add `children: BTreeMap::new()` to the `WorkflowState` initialization in `apply_start`
    - _Requirements: 1.3.2, 6.4_

  - [x] 2.2 Add StartChildWorkflow match arm to apply_workflow_command
    - DONE. Validate the start and record its initiation. For a free ID insert the child and dispatch its start. For a pending ID count the initiation in this completion and record or buffer `WORKFLOW_ALREADY_EXISTS` after the other events unless the parent closes.
    - Commit subject — Act on the run a terminate or cancel names
    - _Requirements: 2.1, 2.2, 6.2_
    - Keying by initiation for 2.2.1 and 6.2.1 remains open in [`v132-child-workflow-ids`](../v132-child-workflow-ids/tasks.md).

  - [x] 2.3 Implement apply_child_start_confirmed method on BasicKernel
    - DONE. Check the open run, child ID and initiated event in order. An identical success is a no-op. Reject a conflicting confirmation with `ChildStartAlreadyConfirmed`.
    - Commit subject — fix(runtime): recover durable workflow outbound work
    - Match on `result`: `Started` → emit `ChildWorkflowExecutionStarted`, update child entry with `child_run_id` and `started_event_id`; `Failed` → emit `StartChildWorkflowExecutionFailed`, remove child from map
    - If no pending WFT, call `schedule_workflow_task()`
    - Call `finish()` — no `RequestDedupeOp` pushed
    - _Requirements: 3.1, 3.2, 3.3, 6.1.1, 6.1.3_

  - [x] 2.4 Implement apply_child_resolved method on BasicKernel
    - DONE. Reject an unknown child with `UnknownChild` and a conflicting outbound identity with `StaleChildResult` before applying an outcome.
    - Commit subject — fix(runtime): recover durable workflow outbound work
    - Match on `resolution`: emit the corresponding terminal event variant (`ChildWorkflowExecutionCompleted`, `ChildWorkflowExecutionFailed`, `ChildWorkflowExecutionCanceled`, `ChildWorkflowExecutionTerminated`, `ChildWorkflowExecutionTimedOut`)
    - Remove child from `builder.state.children`
    - If no pending WFT, call `schedule_workflow_task()`
    - Call `finish()` — no `RequestDedupeOp` pushed
    - _Requirements: 4.1, 4.2, 6.1.2, 6.1.4_

  - [x] 2.5 Add ChildStartConfirmed and ChildResolved match arms to BasicKernel::apply
    - `Command::ChildStartConfirmed(req) => self.apply_child_start_confirmed(loaded, req)`
    - DONE. `ChildResolved` passes no outcome metadata to `apply_child_resolved`. `ChildResolvedV2` supplies the child's identity and terminal attributes.
    - _Requirements: 6.1.1, 6.1.2_

- [x] 3. Implement Parent Close Policy helper and extend close paths
  - [x] 3.1 Add apply_parent_close_policy method to TransitionBuilder
    - `std::mem::take` the children map
    - Iterate: for each child with `child_run_id: Some`, match on `parent_close_policy` — `Terminate` → push `DispatchOp::TerminateChild`, `RequestCancel` → push `DispatchOp::CancelChild`, `Abandon` → skip
    - Children with `child_run_id: None` → no dispatch op, just removed
    - Children map is already empty from `std::mem::take`
    - _Requirements: 5.7, 6.3_

  - [x] 3.2 Extend apply_terminate to call apply_parent_close_policy
    - DONE. `apply_terminate` delegates to `terminate_run`, which calls `apply_parent_close_policy()` after closing the run.
    - _Requirements: 5.1_

  - [x] 3.3 Extend apply_workflow_execution_timed_out to call apply_parent_close_policy
    - DONE. The timeout path calls `builder.apply_parent_close_policy()` after `builder.close(ExecutionStatus::TimedOut)`.
    - _Requirements: 5.2_

  - [x] 3.4 Extend CompleteWorkflow, FailWorkflow, CancelWorkflow, ContinueAsNew in apply_workflow_command to call apply_parent_close_policy
    - In each close arm, after `builder.close(...)`, add `builder.apply_parent_close_policy()` before returning `Ok(true)`
    - _Requirements: 5.3, 5.4, 5.5, 5.6_

- [x] 4. Fix downstream breakage and workspace compile checkpoint
  - [x] 4.1 Update tokeira-edge translate.rs exhaustive matches
    - Add match arms or wildcards for new `WorkflowCommand::StartChildWorkflow`, new `Command` variants, new `HistoryEventKind` variants, new `DispatchOp` variants, and new `Reject` variants
    - _Requirements: 9.1_

  - [x] 4.2 Update tokeira-edge grpc_properties.rs test generators
    - Add new `WorkflowCommand`, `HistoryEventKind`, `DispatchOp`, and `Reject` variants to any exhaustive generators or matches
    - _Requirements: 9.1_

  - [x] 4.3 Update any other downstream crates that match on WorkflowState, Command, Reject, DispatchOp, or HistoryEventKind
    - Search workspace for exhaustive matches on these types and add arms for new variants
    - Ensure `WorkflowState` construction sites include `children: BTreeMap::new()` (or equivalent)
    - _Requirements: 9.1_

  - [x] 4.4 Workspace compile checkpoint
    - Run `cargo check --workspace` and fix any remaining compile errors
    - Ensure all tests pass, ask the user if questions arise.
    - _Requirements: 9.1_

- [x] 5. Check child workflow properties
  - [x] 5.1 Generate child operations and policies
    - DONE. `arb_parent_close_policy()`, `arb_child_start_result()` and `arb_child_resolution()` generate the policy and both kinds of outcome. `with_child()` constructs the pending entry.
    - _Requirements: 8.1–8.11_

  - [x] 5.2 Check structural invariants and request deduplication
    - DONE. `arb_valid_pair()` includes child starts, confirmations and resolutions. The [testing strategy](design.md#testing-strategy) lists the sequence, event ID, closed-run and deduplication tests. `repeated_confirmation_is_event_free_and_buffered_proof_waits_for_flush` (`support/outbound.rs:276`) checks the no-op case.
    - **Design Properties 11 and 12**
    - _Requirements: 3.1.5, 4.1.9, 7.1, 7.2, 7.3, 7.7, 8.10_

  - [x] 5.3 Check the first start for a workflow ID
    - DONE. `property_33_start_child_workflow_happy_path` (`property_tests.rs:5635`) checks the entry, initiation and dispatch.
    - **Design Property 1**
    - _Requirements: 2.1, 7.4.1, 8.1, 8.2_
    - Keying by initiation for 7.4.1 remains open in [`v132-child-workflow-ids`](../v132-child-workflow-ids/tasks.md).

  - [x] 5.4 Check the second initiation for a pending ID
    - DONE. `pending_child_ids_survive_duplicate_starts_and_reset` (`golden_tests.rs:8631`) checks generated command sequences, dispatch identity, immediate and buffered failures, replay, reset and parent close.
    - **Design Property 2**
    - _Requirements: 2.2, 8.11_
    - Keying by initiation for 2.2.1 and 8.11.1 remains open in [`v132-child-workflow-ids`](../v132-child-workflow-ids/tasks.md).

  - [x] 5.5 Check successful confirmation
    - DONE. `child_confirmation_records_the_outcome_and_coalesces_tasks` (`property_tests.rs:5722`) checks the child run and the link to its started event.
    - **Design Property 3**
    - _Requirements: 3.1, 7.4.2, 8.3_

  - [x] 5.6 Check failed confirmation
    - DONE. `child_confirmation_records_the_outcome_and_coalesces_tasks` (`property_tests.rs:5722`) checks the failure cause, initiation and removal of the child.
    - **Design Property 4**
    - _Requirements: 3.2, 7.4.3, 8.4_

  - [x] 5.7 Check task scheduling on confirmation
    - DONE. `child_confirmation_records_the_outcome_and_coalesces_tasks` (`property_tests.rs:5722`) checks that either result preserves an existing task or enqueues one new task.
    - **Design Property 5**
    - _Requirements: 3.1.3, 3.1.4, 3.2.3, 7.3.1, 8.3_

  - [x] 5.8 Reject confirmation of the wrong initiation
    - DONE. `child_start_confirmed_stale_fencing` (`property_tests.rs:5766`) checks the full `StaleChildConfirmation` rejection for unconfirmed and confirmed children.
    - **Design Property 6**
    - _Requirements: 3.3.2, 8.9_

  - [x] 5.9 Match each terminal event to its outcome
    - DONE. `property_40_child_resolved_removes_child` (`property_tests.rs:5788`) checks all five variants. `child_terminal_identity_and_attributes_survive_buffering` (`support/outbound.rs:61`) covers results with outbound metadata.
    - **Design Property 7**
    - _Requirements: 4.1.1–4.1.5_

  - [x] 5.10 Remove a resolved child
    - DONE. `property_40_child_resolved_removes_child` (`property_tests.rs:5788`) checks removal for every outcome.
    - **Design Property 8**
    - _Requirements: 4.1.6, 7.4.4, 8.5_

  - [x] 5.11 Check task scheduling on resolution
    - DONE. `property_40_child_resolved_removes_child` (`property_tests.rs:5788`) checks that resolution preserves a scheduled task or enqueues one when absent.
    - **Design Property 9**
    - _Requirements: 4.1.7, 4.1.8, 7.3.2, 8.6_

  - [x] 5.12 Check the parent close policy on every close path
    - DONE. `property_42_parent_close_policy_all_paths` (`property_tests.rs:6116`) checks all six paths with each policy and both started and unstarted children.
    - **Design Property 10**
    - _Requirements: 5.1–5.7, 7.5, 7.6, 8.7, 8.8_

  - [x] 5.13 Start with an empty child map
    - DONE. `property_1_start_field_pass_through` (`property_tests.rs:2349`) checks the map on generated starts.
    - **Design Property 13**
    - _Requirements: 1.3, 6.4_

- [x] 6. Check child workflow scenarios
  - [x] 6.1 Check the parent after a child start
    - DONE. `start_child_workflow_happy_path` (`golden_tests.rs:7970`) checks that the parent remains `Running`, with an initiation, a pending child and a dispatch.
    - DONE. `a_start_for_a_pending_childs_workflow_id_fails_after_the_completion` (`golden_tests.rs:8148`) checks that the completion succeeds and only the new start fails.
    - DONE. `a_refused_start_beside_an_inline_task_fails_when_the_task_closes` (`golden_tests.rs:8782`) checks buffering. `reset_fails_a_refused_start_the_reapply_leaves_unanswered` (`golden_tests.rs:8445`) checks the missing outcome on reset.
    - _Requirements: 2.1, 2.2_
    - Keying by initiation for 2.2.1 remains open in [`v132-child-workflow-ids`](../v132-child-workflow-ids/tasks.md).

  - [x] 6.2 Check start confirmations
    - DONE. `child_start_confirmed_started_no_wft` (`golden_tests.rs:9029`) checks a successful start on an idle parent. `child_start_confirmed_unknown_child` (`golden_tests.rs:8925`) checks `UnknownChild` with no transition. The generated cases in 5.5–5.8 cover pending tasks, failed starts and mismatched initiations.
    - _Requirements: 3.1, 3.2, 3.3_

  - [x] 6.3 Check child resolutions
    - DONE. `child_resolved_completed` (`golden_tests.rs:9072`) checks completion and task scheduling. `child_resolved_unknown_child` (`golden_tests.rs:8950`) checks `UnknownChild` with no transition. The generated cases in 5.9–5.11 cover all terminal outcomes.
    - _Requirements: 4.1, 4.2_

  - [x] 6.4 Check termination with children
    - DONE. `terminate_applies_parent_close_policy_to_started_children` (`golden_tests.rs:9111`) checks the targeted child. `property_42_parent_close_policy_all_paths` (`property_tests.rs:6116`) checks termination, cancellation, abandonment and unstarted children.
    - _Requirements: 5.1, 5.7_

  - [x] 6.5 Check the other close paths
    - DONE. `property_42_parent_close_policy_all_paths` (`property_tests.rs:6116`) also checks timeout, completion, failure, cancellation and continue-as-new.
    - _Requirements: 5.2, 5.3, 5.4, 5.5, 5.6_

  - [x] 6.6 Follow a child from initiation through completion
    - DONE. `child_workflow_full_lifecycle_e2e` (`golden_tests.rs:8974`) starts the child, confirms the run, consumes the parent's task and resolves the child. The completion links both prior events, removes the child and schedules another task.
    - _Requirements: 2.1, 3.1, 4.1_

- [x] 7. Final checkpoint — Ensure all tests pass
  - Run `cargo test -p tokeira-kernel` and `cargo check --workspace`. Ensure all tests pass, ask the user if questions arise.

- [ ] 8. Key pending children by initiated event ID and verify independent answers to two starts with one workflow ID.
  - Follow tasks 2 and 9 in the [child workflow ID plan](../v132-child-workflow-ids/tasks.md) for the map, dispatch, replay and tests of Design Property 2.
  - _Requirements: 1.3, 2.2, 6.2, 7.4.1, 8.11_

## Notes

Test locations are relative to `crates/tokeira-kernel/tests/`. The [testing strategy](design.md#testing-strategy) maps the properties and examples to their test functions.
