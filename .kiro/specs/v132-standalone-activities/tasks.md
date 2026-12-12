# Implementation Plan

Three groups, each one reviewable PR on `compat/temporal-1.32`, dispatched in order
after this spec is approved. Every task cites the requirement it implements; every
design property has a required property-based test task. Corpus checkpoints run the
named suites on `tokeira/conformance-v1.32.0` three times against `tokeirad` built with
`--features conformance`.

- [ ] 1. Group 1 — standalone activities on, start delay, start admission
  - [ ] 1.1 Flip the Standalone_Switch default
    - `CompatibilityConfig` default and serde default, `ActivityConfig::default`; doc
      comments cite `chasm/lib/activity/config.go:11-15 @ v1.32.0`; update the
      edge module docs that describe the switch as off by default; Denominator row for
      `activity.enableStandalone`; the `activity-executions` Feature_Matrix entry moves
      from `Experimental` to `Implemented`, with its disabled reason, `config.example.toml` and the behavioural ledger rows; the
      start handler's bridge-absent `UNIMPLEMENTED` text stops naming the absorbed spec
      (`crates/tokeira-edge/src/grpc/workflow_service.rs:3789-3791`).
    - _Requirements: 1.1, 1.2, 1.4, 1.5, 1.6, 2.1_
  - [ ] 1.2 Property test: Property 10 — the switch under overrides
    - Generated set/clear/read sequences against the live consult site with a
      configured value of `true` and of `false`.
    - Tag: `// Feature: v132-standalone-activities, Property 10: the switch under overrides`
    - _Requirements: 2.1, 2.2, 2.3, 2.4_
  - [ ] 1.3 Store and apply the start delay
    - Edge admission check and text; `StartActivity.start_delay_nanos`;
      `ActivityState.start_delay_nanos` (tag 41); first-attempt dispatch due at
      First_Dispatch_Time; schedule-to-start and schedule-to-close deadlines from
      First_Dispatch_Time; retries unchanged.
    - _Requirements: 3.1, 3.2, 3.3, 3.4, 3.5, 3.6, 3.9_
  - [ ] 1.4 Report the start delay
    - Describe: `start_delay`, `execution_time`, `expiration_time`,
      `next_attempt_schedule_time`. List: visibility `execution_time`,
      `ActivityExecutionSummary.execution_time`, list info. Capability
      `standalone_activity_start_delay` from the effective switch.
    - Before writing the visibility change, confirm the activity's visibility row
      already has an `execution_time` column; if it does not, stop and raise it, since
      a schema change is outside this spec.
    - Describe returns heartbeat details and last failure only on request; record and
      return the worker's SDK name and version; record and return the closing retry
      state (`ActivityState` tags 42–44).
    - _Requirements: 3.7, 3.8, 3.10, 15.1, 15.2, 15.3_
  - [ ] 1.5 Property tests: Property 1, Property 2, Property 13
    - Tags: `// Feature: v132-standalone-activities, Property 1: start-delay deadlines`,
      `… Property 2: start-delay admission`,
      `… Property 13: describe returns what was asked for`
    - _Requirements: 3.1–3.8, 15.1_
  - [ ] 1.6 Start admission text and order
    - `1.32.0` timeout text in the activity validator and the kernel's
      schedule-activity check (update the kernel property test's expected text);
      user-metadata limits after the input-size check; callbacks refused when off.
    - _Requirements: 4.1, 4.2, 4.3, 4.4, 4.5_
  - [ ] 1.7 Standalone start task-queue checks
    - `crates/tokeira-edge/src/grpc/translate.rs`: make `validate_user_task_queue`
      `pub(crate)`; its doc cites `common/tqid/task_queue_validator.go:74-149` and
      `common/primitives/task_queues.go:45-72 @ v1.32.0`.
    - `crates/tokeira-edge/src/grpc/workflow_service.rs` `start_activity_execution`:
      resolve the namespace before any field check; then the start-delay check of
      task 1.3; then `validate_user_task_queue(req.task_queue.as_ref())`, gated on
      `bridge.is_enabled()`; then `validate_sa_request_metadata` and the checks that
      follow it today. Whichever of tasks 1.3 and 1.7 lands second keeps this order.
    - The reserved-queue refusal that `v132-lifecycle-fidelity` adds at the top of the
      same handler (an inline `is_internal_per_ns_task_queue` test between the request
      metadata check and the input check) moves into this one call: delete the inline test, since
      `validate_user_task_queue` already ends with `reject_internal_per_ns_task_queue`.
      Whichever of the two changes lands second makes the edit, so the handler has a
      single queue check and the length check precedes the reserved check.
    - `crates/tokeira-chasm-activity/src/validator.rs` `validate_and_normalize`: test
      `task_queue.is_empty()`, not `trim().is_empty()`, with the text "missing task
      queue name"; update the module docs to cite `1.32.0`.
    - Example tests in `crates/tokeira-edge/src/grpc/workflow_service/tests/standalone.rs`,
      one per row of Requirement 16's table, each failing on the code before this
      task: an absent queue answers "taskQueue is not set" (today "task queue is not
      set"); `{name: ""}` answers "missing task queue name" (today "task queue is not
      set"); `{name: "  "}` is admitted (today refused); a 1001-byte name, a
      `/_sys/orders` name and a sticky queue with a 1001-byte normal name are refused
      with their texts (today admitted); a 1010-byte name beginning
      `temporal-sys-per-ns-` answers "taskQueue length exceeds limit" (today admitted
      on this branch, and the reserved-queue text with the reserved check of
      `v132-lifecycle-fidelity` at the top of the handler); an empty name with a
      1001-byte `request_id`, and an empty name with an input over the blob limit,
      answer "missing task queue name" (today the request-id and input texts).
    - In `validator.rs`, `missing_task_queue_is_rejected` asserts the refusal of `""`
      with "missing task queue name" and the admission of `"  "` (it asserts today
      that `"  "` is refused).
    - _Requirements: 16.1, 16.2, 16.3, 16.4, 16.5, 16.6, 16.7, 16.8_
  - [ ] 1.8 Property test: Property 15 — standalone task-queue check order
    - Generated `task_queue` values (absent, empty, spaces, lengths around 1000
      bytes, the `/_sys/` and `temporal-sys-per-ns-` prefixes, normal and sticky
      kinds with any normal name) crossed with valid or faulty request id, activity
      id and input, against the edge handler with the switch on; the answer is the
      first fault in Requirement 16's order with its exact text.
    - Tag: `// Feature: v132-standalone-activities, Property 15: standalone task-queue check order`
    - _Requirements: 16.1, 16.2, 16.3, 16.4, 16.5, 16.6, 16.7_
  - [ ] 1.9 Paused status keyword
    - `activity_status_to_proto` maps `Paused`; a query on `ExecutionStatus =
      'Paused'` is accepted.
    - _Requirements: 11.1, 11.2, 11.3_
  - [ ] 1.10 Checkpoint: `TestStandaloneActivityTestSuite` and
    `TestActivityParityTestSuite` give identical counts three runs in a row, with the
    operator-command, batch and callback tests skipped by name (task 3.4); the Ledger
    row for Tier 6.33 and a new row for `TestActivityParityTestSuite` record the
    counts. No corpus test asserts the task-queue texts of Requirement 16; tasks 1.7
    and 1.8 pin them, and the checkpoint confirms the suites stay at their counts.
    - _Requirements: 2.5, 14.1, 14.3, 16.1_

- [ ] 2. Group 2 — operator RPCs and workflow-activity operations
  - [ ] 2.1 Standalone_Path refusal
    - The four handlers replace their Deferred_Stubs; empty `workflow_id` answers by
      the effective switch before any validation; Feature_Matrix rows and
      `grpc_deferred_handlers.rs` updated.
    - _Requirements: 5.1, 5.2, 5.3, 5.4, 6.6_
  - [ ] 2.2 Embedded_Path validation and forwarding
    - Per-RPC validation in the Requirement 6.1 order; build the Legacy_RPC request
      with the Requirement 6.3 mapping; reuse `translate::*_to_edge` and the edge
      operations; return `activity_options` from the options update; serve without the
      standalone bridge.
    - _Requirements: 1.3, 6.1, 6.2, 6.3, 6.4, 6.5_
  - [ ] 2.3 Property tests: Property 3, Property 4, Property 5
    - Tags: `… Property 3: the standalone path refuses without looking`,
      `… Property 4: embedded path validation order`,
      `… Property 5: embedded path equals the legacy RPC`
    - _Requirements: 5.1–5.4, 6.1–6.4_
  - [ ] 2.4 Pause request id in the kernel
    - Carry the wire `request_id` through the edge and kernel `PauseActivityRequest`;
      kernel activity record `pause_request_id` (`#[serde(skip)]`), stored in a new
      state-extension section with a frozen payload layout, documented in the
      `codec.rs` module docs; compare in `apply_pause_activity`; `Reject::ActivityAlreadyPaused` →
      `FAILED_PRECONDITION` "activity is already paused"; no `RequestDedupeOp` for
      pause; clear on unpause and on a reset that unpauses; the edge passes an empty
      legacy request id through unchanged.
    - _Requirements: 7.1, 7.2, 7.3, 7.4, 7.5, 7.6, 7.7_
  - [ ] 2.5 Property tests: Property 6, Property 14
    - Tags: `… Property 6: pause request-id idempotency`,
      `… Property 14: the pause request id survives a store round trip`
    - _Requirements: 7.1, 7.2, 7.3, 7.6, 7.7_
  - [ ] 2.6 All_Selectors
    - `activity_control_target` maps `MatchAll` to `ActivityControlTarget::All`;
      single and batch forms of reset, unpause and options update.
    - _Requirements: 8.1, 8.2, 8.3, 8.4_
  - [ ] 2.7 Reset, unpause and closed workflows
    - Reset unpauses unless `keep_paused`, even when started; schedule only when
      neither running nor paused; verify and test that a timeout due during a pause
      fires at unpause; verify `NOT_FOUND` "workflow execution already completed" on
      all four operations.
    - _Requirements: 9.1, 9.2, 9.3, 9.4_
  - [ ] 2.8 Options update retry policy and pending-activity fields
    - Validate the merged retry policy when the mask touches it; paused scheduled
      activities leave the two retry fields unset.
    - _Requirements: 10.1, 10.2, 10.3_
  - [ ] 2.9 Property tests: Property 7, Property 8, Property 12
    - Tags: `… Property 7: all selectors select every pending activity`,
      `… Property 8: reset unpause matrix`, `… Property 12: pending retry fields`
    - _Requirements: 8.1, 8.2, 9.1, 9.2, 10.2, 10.3_
  - [ ] 2.10 Checkpoint: `TestActivityApiPauseClientTestSuite`,
    `TestActivityApiResetClientTestSuite`, `TestActivityApiUpdateClientTestSuite`,
    `TestActivityUpdateExecutionOptionsApi`,
    `TestActivityApiBatchUpdateOptionsClientTestSuite`,
    `TestActivityAPIBatchResetClientTestSuite`,
    `TestActivityApiBatchUnpauseClientTestSuite` and
    `TestActivityApiRulesClientTestSuite` clean or classified three runs in a row;
    triage any residual failure into a new task here before closing the group; the
    Ledger row for Tier 6.34 and new rows for the suites outside the ordered plan
    record the counts.
    - _Requirements: 14.3, 14.4_

- [ ] 3. Group 3 — batch refusal, carried-over work, registry and Ledger
  - [ ] 3.1 Batch refusal
    - Exact text for the three standalone-activity operations in
      `translate/batch.rs`; replace `activity_batch_variants_retain_unknown_operation_error`;
      Denominator owner for `frontend.enableBatchOperationsForStandaloneActivities`.
    - _Requirements: 12.1, 12.2, 12.3, 12.4_
  - [ ] 3.2 Property test: Property 9 — batch refusal
    - Tag: `… Property 9: batch refusal`
    - _Requirements: 12.1, 12.2, 12.3_
  - [ ] 3.3 Carried over from `activity-executions-first-class`
    - [ ] 3.3.1 Property test: Property 11 — current run never tears (from that spec's
      task 1.6)
      - Tag: `… Property 11: current run never tears`
      - _Requirements: 13.1_
    - [ ] 3.3.2 Verify `TestDelete/DeleteNonExistent`, `TestDelete/DeleteActivityNoRunID`
      and describe without a run id (from task 1.7)
      - _Requirements: 13.2_
    - [ ] 3.3.3 Verify the `TestComplete`, `TestFail`, `TestRequestCancel` and
      `TestHeartbeat` token leaves
      (`StaleToken`, `StaleAttemptToken`, `MismatchedTokenComponentRef`,
      `MismatchedTokenNamespace`) (from task 3.2)
      - _Requirements: 13.3_
    - [ ] 3.3.4 Mark the absorbed spec's open tasks as moved here (from task 5.1; its
      checkpoint is task 3.5)
      - _Requirements: 13.4_
  - [ ] 3.4 Registry skips by name, each citing the setting's `v1.32.0` default:
    tests that need `history.enableStandaloneActivityOperatorCommands`
    (the standalone `TestPauseActivityExecution`, `TestUnpauseActivityExecution`,
    `TestResetActivityExecution`, `TestUpdateActivityExecutionOptions` families, the
    `TestStartDelay/Update*` leaves, and the parity and list leaves that pause, reset
    or update a standalone activity), `frontend.enableBatchOperationsForStandaloneActivities`
    (the positive cancel, delete and terminate batch tests), or `activity.enableCallbacks`.
    The skip audit lists every name.
    - _Requirements: 14.1, 14.2_
  - [ ] 3.5 Checkpoint: every suite in the Introduction clean or classified three runs
    in a row, including `TestActivityAPIBatchCancelClientTestSuite`,
    `TestActivityAPIBatchDeleteClientTestSuite`,
    `TestActivityAPIBatchTerminateClientTestSuite` and
    `TestActivityAPIBatchSecurityTestSuite`; `TestBatchOperationsForStandaloneActivitiesDisabled` and `TestCallbacksDisabled`
    pass;
    `TestActivityTestSuite` and `TestActivityClientTestSuite` stay clean;
    `TestScheduleActivityOnPerNSTQ_Blocked` recorded against the reserved-queue change;
    Ledger and `docs/readiness/functional-test-order.md` updated.
    - _Requirements: 14.2, 14.3, 14.4, 14.5_

## Task Dependency Graph

```json
{
  "1.1": [], "1.2": ["1.1"], "1.3": [], "1.4": ["1.3"], "1.5": ["1.4"],
  "1.6": [], "1.7": [], "1.8": ["1.7"], "1.9": [],
  "1.10": ["1.2", "1.5", "1.6", "1.8", "1.9", "3.4"],
  "2.1": ["1.1"], "2.2": ["2.1"], "2.3": ["2.2"], "2.4": [], "2.5": ["2.4"],
  "2.6": [], "2.7": ["2.4"], "2.8": [], "2.9": ["2.6", "2.7", "2.8"],
  "2.10": ["2.3", "2.5", "2.9"],
  "3.1": [], "3.2": ["3.1"], "3.3.1": [], "3.3.2": ["1.1"], "3.3.3": ["1.1"],
  "3.3.4": ["3.3.1", "3.3.2", "3.3.3"], "3.4": [],
  "3.5": ["1.10", "2.10", "3.2", "3.3.4", "3.4"]
}
```

## Notes

- Groups: Group 1 = tasks 1.x; Group 2 = 2.x; Group 3 = 3.x. Task 3.4 is a fork
  change on Conformance_Branch and lands with Group 1's checkpoint.
- The kernel changes only in tasks 1.6 (message text) and 2.4 and 2.7 (the pause
  request id and the reset unpause).
- Storage: four additive prost fields on `ActivityState` and one new state-extension
  section for the pause request id; no migration and no envelope version.
