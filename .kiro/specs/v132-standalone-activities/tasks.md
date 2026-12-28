# Implementation Plan

The work is ordered in four groups. Every task cites its requirements and
every design property has a required property-based test task. Corpus checkpoints run the
named suites on `tokeira/conformance-v1.32.0` three times against `tokeirad` built with
`--features conformance`.

- [x] 1. Group 1 — standalone activities on, start delay, start admission
  - [x] 1.1 Flip the Standalone_Switch default
    - `CompatibilityConfig` default and serde default, `ActivityConfig::default`; doc
      comments cite `chasm/lib/activity/config.go:11-15 @ v1.32.0`; update the
      edge module docs that describe the switch as off by default; Denominator row for
      `activity.enableStandalone`; the `activity-executions` Feature_Matrix entry moves
      from `Experimental` to `Implemented`, with its disabled reason, `config.example.toml` and the behavioural ledger rows; the
      start handler's bridge-absent `UNIMPLEMENTED` text stops naming the absorbed spec
      (`crates/tokeira-edge/src/grpc/workflow_service.rs:3789-3791`).
    - _Requirements: 1.1, 1.2, 1.4, 1.5, 1.6, 2.1_
    - DONE. The empty configuration enables standalone starts. `standalone_activity_policy_defaults_on_and_round_trips`,
      `defaults_match_v1_32_0` and `standalone_disabled_refuses_visibility_queries` cover both settings.
  - [x] 1.2 Property test: Property 10 — the switch under overrides
    - Generated set/clear/read sequences against the live consult site with a
      configured value of `true` and of `false`.
    - Tag: `// Feature: v132-standalone-activities, Property 10: the switch under overrides`
    - _Requirements: 2.1, 2.2, 2.3, 2.4_
    - DONE. `standalone_switch_under_overrides` exercises live sets, clears and reads against both configured values.
  - [x] 1.3 Store and apply the start delay
    - Edge admission check and text; `StartActivity.start_delay_nanos`;
      `ActivityState.start_delay_nanos` (tag 41); first-attempt dispatch due at
      First_Dispatch_Time; schedule-to-start and schedule-to-close deadlines from
      First_Dispatch_Time; retries unchanged.
    - _Requirements: 3.1, 3.2, 3.3, 3.4, 3.5, 3.6, 3.9_
    - DONE. `start_delay_deadlines` covers dispatch, timeout anchors and retry budget.
      `standalone_cancel_and_terminate_during_delay_prevent_pickup` covers closure before dispatch.
  - [x] 1.4 Report the start delay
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
    - DONE. `standalone_delayed_dispatch_and_visibility` joins Describe, List and pickup.
      `standalone_pickup_replaces_sdk_and_preserves_closing_retry_state`, `closing_timeouts_record_why_retries_stopped`
      and `standalone_activities_capability_reflects_flag` cover worker headers, outcomes and capabilities.
  - [x] 1.5 Property tests: Property 1, Property 2, Property 13
    - Tags: `// Feature: v132-standalone-activities, Property 1: start-delay deadlines`,
      `… Property 2: start-delay admission`,
      `… Property 13: describe returns what was asked for`
    - _Requirements: 3.1–3.8, 15.1_
    - DONE. `start_delay_deadlines`, `standalone_delayed_dispatch_and_visibility`,
      `standalone_start_delay_admission` and `standalone_describe_opt_ins` generate timing, duration and disclosure cases.
  - [x] 1.6 Start admission text and order
    - `1.32.0` timeout text in the activity validator and the kernel's
      schedule-activity check (update the kernel property test's expected text);
      user-metadata limits after the input-size check; callbacks refused when off.
    - _Requirements: 4.1, 4.2, 4.3, 4.4, 4.5_
    - DONE. `standalone_start_checks_options_before_request_metadata`, `property_3_schedule_activity_timeout_normalization`,
      `standalone_start_checks_encoded_metadata_between_input_and_search_attributes` and
      `disabled_callbacks_refuse_starts` pin ordering and exact messages.
  - [x] 1.7 Standalone start task-queue checks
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
    - DONE. `standalone_start_requires_a_queue`, `standalone_start_preserves_spaces`,
      `standalone_start_checks_length_before_reserved_queue` and the other queue examples cover the wire cases.
      `missing_task_queue_is_rejected` checks the staged start guard.
  - [x] 1.8 Property test: Property 15 — standalone task-queue check order
    - Generated `task_queue` values (absent, empty, spaces, lengths around 1000
      bytes, the `/_sys/` and `temporal-sys-per-ns-` prefixes, normal and sticky
      kinds with any normal name) crossed with valid or faulty request id, activity
      id and input, against the edge handler with the switch on; the answer is the
      first fault in Requirement 16's order with its exact text.
    - Tag: `// Feature: v132-standalone-activities, Property 15: standalone task-queue check order`
    - _Requirements: 16.1, 16.2, 16.3, 16.4, 16.5, 16.6, 16.7_
    - DONE. `standalone_task_queue_check_order` combines queue names and kinds with invalid ids and oversized inputs.
  - [x] 1.9 Paused status keyword
    - `activity_status_to_proto` maps `Paused`; a query on `ExecutionStatus =
      'Paused'` is accepted.
    - _Requirements: 11.1, 11.2, 11.3_
    - DONE. `activity_status_keyword_maps_to_wire_enum` checks the wire value.
      `activity_endpoints_are_archetype_scoped_and_mapped` accepts a Paused filter and returns an empty page.
  - [x] 1.10 The switch after admission
    - The standalone List and Count RPCs check the switch after the interceptors, as
      Start, Describe and Poll already do; `RecordActivityTaskHeartbeat` with a
      standalone task token answers `UNIMPLEMENTED` while the switch is off.
    - _Requirements: 1.7, 1.8_
    - DONE. `standalone_visibility_admission_precedes_disabled_switch` checks namespace and authorization errors.
      `standalone_heartbeat_checks_authorization_before_disabled_switch` covers scoped and admitted tokens.
    - [x] 1.10.1 Route heartbeats by token kind and cover Property 18.
      - Tag: `// Feature: v132-standalone-activities, Property 18: heartbeat routing`
      - _Requirements: 1.8, 1.9, 14.4_
      - DONE. `heartbeat_token_routing` covers both switch states.
        `workflow_heartbeat_reaches_retry_with_either_standalone_setting`
        checks progress by token and by ID on the next attempt.
    - [x] 1.10.2 Match both worker task token errors with either switch value.
      If `namespace` is empty, reject the token before authorization.
      Cover `TestStandaloneActivityTestSuite/TestHeartbeat/InvalidArgument`.
      - _Requirements: 1.10, 1.11_
      - DONE. `worker_task_token_errors_with_either_standalone_setting` checks
        both messages on all nine worker RPCs with a task token, including
        requests from a scoped worker that omits `namespace`.
  - [x] 1.11 Dispatch entries survive a restart
    - Rebuild queues pending dispatch entries whose due time is still ahead, so a
      delayed first attempt or a retry in backoff is offered on time after a restart;
      a test restarts during a start delay.
    - _Requirements: 3.11_
    - DONE. `standalone_rebuild_offers_pending_attempt_at_its_deadline` checks first pickup and backoff after one rebuild.
      `dispatch_rebuild_matches_committed_model` verifies deadlines and repeat delivery.
  - [x] 1.12 Timeout outcomes
    - Add `attempt_failure_payload` (optional tag 45) and write it on every failed
      attempt. Start-to-close and heartbeat timeouts write the bare timeout failure
      when a retry follows, and add heartbeat details and cause when none does;
      schedule-to-start, schedule-to-close and the no-room-to-retry case write the
      outcome failure; describe's `last_failure` reads the attempt failure. A test
      decodes a record written without tag 45 and reads its last failure as before.
    - _Requirements: 15.4, 15.5, 15.6_
    - DONE. `heartbeat_timeout_reports_schedule_to_close_when_retry_cannot_fit` and `heartbeat_details_surfaced_on_timeout`
      cover terminal outcomes. `heartbeat_timeout_before_retry_omits_details_and_prior_failure` covers a pending retry.
      `legacy_record_without_attempt_field_describes_its_stored_failure` verifies the fallback to tag 24.
  - [x] 1.13 Property test: Property 16 — timeout outcomes
    - Tag: `// Feature: v132-standalone-activities, Property 16: timeout outcomes`
    - _Requirements: 15.4, 15.5, 15.6_
    - DONE. `timeout_outcomes` checks all four timeout types, prior failures, heartbeat details and retry decisions through Describe and Poll.
  - [x] 1.14 Admission order and in-flight records
    - `CountActivityExecutions` reads its query only after admission and the switch.
      A heartbeat token from another namespace is refused before the switch is
      checked.
    - An activity waiting to retry when the server was upgraded keeps its last
      failure: describe's `last_failure` is the stored message as before, and a later
      timeout carries it as cause. Tests cover both examples of Requirement 1.7 and
      1.8, and a record of that shape built from fixed bytes.
    - _Requirements: 1.7, 1.8, 15.4, 15.6_
    - DONE. `standalone_count_admits_and_checks_switch_before_query` and
      `standalone_heartbeat_checks_authorization_before_disabled_switch` cover admission order.
      `legacy_retry_message_survives_schedule_timeout` and `timeout_outcomes` cover both stored forms.
  - [x] 1.15 Failure-less responses and the retry size cap
    - A failed response without a failure is retryable; when no retry follows, the
      attempt and the outcome carry the synthesized failure. A kept failure over 4
      KiB is replaced while the activity retries, reusing the rule workflow
      activities apply. Tests pin both examples of Requirement 15.7 and 15.8.
    - _Requirements: 15.7, 15.8_
    - DONE. `missing_worker_failure_uses_retry_budget` and `missing_worker_failure_reaches_nexus_completion`
      cover absent failures. `retry_failure_cap_applies_only_above_limit_and_before_close` checks the
      boundary, the closing failure and the cause of a later timeout.
    - [x] 1.15.1 Classify admitted worker failures and cover Property 17.
      - Tag: `// Feature: v132-standalone-activities, Property 17: worker failure retryability`
      - _Requirements: 15.7_
      - DONE. `standalone_by_id_failure_uses_outer_kind_and_exclusions` covers
        the wire examples. `worker_failure_retryability` compares the classifier
        with the reference over failure kinds, flags, timeouts and policy exclusions.
  - [x] 1.16 Checkpoint: `TestStandaloneActivityTestSuite` and
    `TestActivityParityTestSuite` give identical counts three runs in a row, with the
    operator-command, batch and callback tests skipped by name (task 3.4); the Ledger
    row for Tier 6.33 and a new row for `TestActivityParityTestSuite` record the
    counts. No corpus test asserts the task-queue texts of Requirement 16; tasks 1.7
    and 1.8 pin them, and the checkpoint confirms the suites stay at their counts.
    - _Requirements: 2.5, 14.1, 14.3, 16.1_
    - DONE. Three runs each gave the same terminal outcomes and failing leaves.
      Standalone recorded 147 pass / 26 fail / 4 skip and parity recorded
      155 pass / 25 fail / 1 skip (Ledger rows 6.33 and 14.63). The activity,
      client and API rules suites passed all 9, 5 and 4 leaves respectively.

- [x] 2. Group 2 — operator RPCs and workflow-activity operations
  - DONE. All eight operator suites have repeatable results. The only failure
    belongs to batch start validation.
  - [x] 2.1 Standalone_Path refusal
    - The four handlers replace their Deferred_Stubs; empty `workflow_id` answers by
      the effective switch before any validation; Feature_Matrix rows and
      `grpc_deferred_handlers.rs` updated.
    - _Requirements: 5.1, 5.2, 5.3, 5.4, 6.6_
    - DONE. `standalone_operator_refusal` covers both switch settings and malformed requests.
      `activity_execution_operators_have_handlers` guards the four RPCs.
  - [x] 2.2 Embedded_Path validation and forwarding
    - Per-RPC validation in the Requirement 6.1 order; build the Legacy_RPC request
      with the Requirement 6.3 mapping; reuse `translate::*_to_edge` and the edge
      operations; return `activity_options` from the options update; serve without the
      standalone bridge.
    - _Requirements: 1.3, 6.1, 6.2, 6.3, 6.4, 6.5_
    - DONE. `embedded_operator_order` checks admission errors. `embedded_matches_legacy` compares
      the responses and workflow state without a standalone bridge.
  - [x] 2.3 Property tests: Property 3, Property 4, Property 5
    - Tags: `… Property 3: the standalone path refuses without looking`,
      `… Property 4: embedded path validation order`,
      `… Property 5: embedded path equals the legacy RPC`
    - _Requirements: 5.1–5.4, 6.1–6.4_
    - DONE. `standalone_operator_refusal`, `embedded_operator_order` and `embedded_matches_legacy`
      exercise generated requests on all four operations.
  - [x] 2.4 Pause request id in the kernel
    - Carry the wire `request_id` through the edge and kernel `PauseActivityRequest`;
      kernel activity record `pause_request_id` (`#[serde(skip)]`), stored in a new
      state-extension section with a frozen payload layout, documented in the
      `codec.rs` module docs; compare in `apply_pause_activity`; `Reject::ActivityAlreadyPaused` →
      `FAILED_PRECONDITION` "activity is already paused"; no `RequestDedupeOp` for
      pause; clear on unpause and on a reset that unpauses; the edge passes an empty
      legacy request id through unchanged.
    - _Requirements: 7.1, 7.2, 7.3, 7.4, 7.5, 7.6, 7.7_
    - DONE. `conflicting_pause_rejects_the_entire_type` covers atomic rejection.
      `pauses_without_the_section_load_with_empty_ids` and `reader_without_pause_ids_skips_the_section`
      cover both directions of stored state compatibility.
  - [x] 2.5 Property tests: Property 6, Property 14
    - Tags: `… Property 6: pause request-id idempotency`,
      `… Property 14: the pause request id survives a store round trip`
    - _Requirements: 7.1, 7.2, 7.3, 7.6, 7.7_
    - DONE. `pause_request_id_idempotency` covers the live pause and reuse after unpause.
      `pause_ids_round_trip` checks which IDs survive persistence.
  - [x] 2.6 All_Selectors
    - `activity_control_target` maps `MatchAll` to `ActivityControlTarget::All`;
      single and batch forms of reset, unpause and options update.
    - _Requirements: 8.1, 8.2, 8.3, 8.4_
    - DONE. `all_pending_activities` covers the pending set. `batch_activity_selectors_reach_every_pending_activity`
      checks all three batch requests and the reset controls.
  - [x] 2.7 Reset, unpause and closed workflows
    - Reset unpauses unless `keep_paused`, even when started; schedule only when
      neither running nor paused; verify and test that a timeout due during a pause
      fires at unpause; verify `NOT_FOUND` "workflow execution already completed" on
      all four operations.
    - Verify forwarding `reset_heartbeat` to the workflow activity in
      `TestActivityParityTestSuite/TestResetHeartbeatDetails`
      (`chasm/lib/activity/handler.go:449-464 @ v1.32.0`).
      - `Keep/WhileScheduled/WorkflowActivity`
      - `Keep/WhileStarted/WorkflowActivity`
      - `Clear/WhileScheduled/WorkflowActivity`
      - `Clear/WhileStarted/WorkflowActivity`
    - _Requirements: 6.3, 9.1, 9.2, 9.3, 9.4_
    - DONE. `overdue_started_timeout_fires_on_unpause_or_reset` covers a timeout during a pause.
      `pause_ownership_and_closed_workflow_errors` checks all four closed-run errors.
      `reset_heartbeat_reaches_workflow_activity` covers both heartbeat choices before and after a start.
  - [x] 2.8 Options update retry policy and pending-activity fields
    - Default and validate replacements and check selected fields on the execution
      API. Accept a bare replacement on the legacy API. In the kernel's options
      transition, validate each merged policy when the mask selects a retry
      subfield. Map a rejection to `INVALID_ARGUMENT` and test that no selected
      activity changes. Cover both masks in Property 12. Paused scheduled
      activities leave the two retry fields unset.
    - _Requirements: 10.1, 10.2, 10.3_
    - DONE. `retry_policy_replacement_depends_on_api_and_mask` covers both APIs.
      `retry_policy_update_is_atomic` and `retry_policy_subfield_rejection_preserves_every_target`
      check the kernel rejection and unchanged run. `pending_retry_fields` covers Describe.
  - [x] 2.9 Property tests: Property 7, Property 8, Property 12
    - Tags: `… Property 7: all selectors select every pending activity`,
      `… Property 8: reset unpause matrix`, `… Property 12: retry policy updates`,
      `… Property 12: pending retry fields`
    - _Requirements: 8.1, 8.2, 9.1, 9.2, 10.1, 10.2, 10.3_
    - DONE. `all_pending_activities`, `reset_unpause_matrix` and `pending_retry_fields` cover
      generated activity sets, reset decisions and the retry timestamps returned by Describe.
  - [x] 2.10 Checkpoint: `TestActivityApiPauseClientTestSuite`,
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
    - DONE. Each of three runs gave 66 pass / 1 fail / 1 skip across the eight
      suites. The corpus skips unpause with reset on the execution API.
      `TestActivityBatchReset_Failed` passes with the query syntax check in
      `validate_start_batch_request` owned by
      [batch start validation](../v132-batch-operations-and-workers/tasks.md).
      Ledger rows 6.34, 13.74, 13.60 and 14.75 record the counts.

- [x] 3. Group 3 — batch refusal, carried-over work, registry and Ledger
  - DONE. The Ledger and functional test order cover all 17 entrypoints,
    including the registry exclusion for context metadata.
  - [x] 3.1 Batch refusal
    - _Requirements: 12.1, 12.2, 12.3, 12.4_
    - DONE. `standalone_activity_operations_are_refused_first` pins the exact
      cancel, terminate and delete messages in `translate/batch.rs`
      (`service/frontend/workflow_handler.go:5749-5762 @ v1.32.0`). This spec
      owns `frontend.enableBatchOperationsForStandaloneActivities` in the Denominator.
  - [x] 3.2 Property test: Property 9 — batch refusal
    - Tag: `// Feature: v132-standalone-activities, Property 9: batch refusal`
    - _Requirements: 12.1, 12.2, 12.3_
    - DONE. `standalone_batch_refusal` checks the gRPC `INVALID_ARGUMENT` code and
      exact message for each operation with both standalone settings and generated
      queries, job IDs and reasons.
  - [x] 3.3 Carried over from `activity-executions-first-class`
    - DONE. The current-run property and verification records below cover the
      transferred work. Task 3.5 owns the full suite checkpoint.
    - [x] 3.3.1 Property test: Property 11 — current run never tears (from that spec's
      task 1.6)
      - Tag: `// Feature: v132-standalone-activities, Property 11: current run never tears`
      - _Requirements: 13.1_
      - DONE. `current_run_never_tears` races starts under generated reuse and
        conflict policies. It checks the stored roots, current pointer, repeated
        start and the run ID and input returned by describe without a run ID.
    - [x] 3.3.2 Verify `TestDelete/DeleteNonExistent`, `TestDelete/DeleteActivityNoRunID`
      and describe without a run id (from task 1.7)
      - _Requirements: 13.2_
      - DONE. The following cases passed in one live run of
        `TestStandaloneActivityTestSuite` at `6483cff8`.
        - `TestDelete/DeleteNonExistent` and `TestDelete/DeleteActivityNoRunID`
        - `TestDescribeActivityExecution/InvalidArgument/RunIdNotRequiredWhenLongPollTokenAbsent`
        - `TestDescribeActivityExecution/InvalidArgument/RunIdNotRequiredWhenWaitPolicyAbsent`
        - `TestDescribeActivityExecution/NotFound`
        - `TestDescribeActivityExecution/NotFound/LongPollNonExistentActivity`
        - `TestDescribeActivityExecution/NotFound/NonExistentActivityID`
        - `TestDescribeActivityExecution/NotFound/NonExistentNamespace`
        - `TestDescribeActivityExecution/NotFound/NonExistentRunID`
    - [x] 3.3.3 Verify the `TestComplete`, `TestFail`, `TestRequestCancel` and
      `TestHeartbeat` token leaves
      (from task 3.2)
      - _Requirements: 13.3_
      - DONE. The following cases passed in one live run of
        `TestStandaloneActivityTestSuite` at `6483cff8`.
        - `TestComplete/StaleToken`, `TestComplete/StaleAttemptToken`,
          `TestComplete/MismatchedTokenComponentRef`, `TestComplete/MismatchedTokenNamespace`
        - `TestFail/StaleToken`, `TestFail/StaleAttemptToken`,
          `TestFail/MismatchedTokenComponentRef`, `TestFail/MismatchedTokenNamespace`
        - `TestRequestCancel/StaleToken`, `TestRequestCancel/StaleAttemptToken`,
          `TestRequestCancel/MismatchedTokenComponentRef`, `TestRequestCancel/MismatchedTokenNamespace`
        - `TestHeartbeat/StaleToken`, `TestHeartbeat/StaleAttemptToken`,
          `TestHeartbeat/MismatchedTokenComponentRef`, `TestHeartbeat/MismatchedNamespaceToken`
    - [x] 3.3.4 Mark the absorbed spec's open tasks as moved here (from task 5.1; its
      checkpoint is task 3.5)
      - _Requirements: 13.4_
      - DONE. [The absorbed plan](../activity-executions-first-class/tasks.md)
        points each transferred task to its owner here, including the open checkpoint.
  - [x] 3.4 Registry skips by name, each citing the setting's `v1.32.0` default:
    tests that need `history.enableStandaloneActivityOperatorCommands`
    (the standalone `TestPauseActivityExecution`, `TestUnpauseActivityExecution`,
    `TestResetActivityExecution`, `TestUpdateActivityExecutionOptions` families, the
    `TestStartDelay/Update*` leaves, and the parity and list leaves that pause, reset
    or update a standalone activity), `frontend.enableBatchOperationsForStandaloneActivities`
    (the positive cancel, delete and terminate batch tests), or `activity.enableCallbacks`.
    The skip audit lists every name.
    - _Requirements: 14.1, 14.2_
    - DONE. The fork at `fbc345f86e818cd64e0baaec3a7df4958a9709ae` names
      the exclusions for operator commands, batches and callbacks in
      `tests/testcore/tokeira_conformance_skip.go`. Its companion
      `tokeira_conformance_skip_audit.json` lists all 81 names. Ledger rows
      6.33 and 14.63 distinguish skips from tests that never start.
  - [x] 3.5 Checkpoint: every suite in the Introduction clean or classified three runs
    in a row, including `TestActivityAPIBatchCancelClientTestSuite`,
    `TestActivityAPIBatchDeleteClientTestSuite`,
    `TestActivityAPIBatchTerminateClientTestSuite` and
    `TestActivityAPIBatchSecurityTestSuite`; `TestBatchOperationsForStandaloneActivitiesDisabled` and `TestCallbacksDisabled`
    pass;
    `TestActivityTestSuite` and `TestActivityClientTestSuite` stay clean;
    `TestScheduleActivityOnPerNSTQ_Blocked` recorded against the reserved-queue change;
    Ledger and `docs/readiness/functional-test-order.md` updated.
    - _Requirements: 14.2, 14.3, 14.4, 14.5_
    - DONE. Each run gave 465 pass / 1 fail / 6 skip / 0 unfinished. All three
      `TestBatchOperationsForStandaloneActivitiesDisabled` cases and both
      `TestCallbacksDisabled` cases passed. Ledger row 13.73 credits
      `TestScheduleActivityOnPerNSTQ_Blocked` to the reserved-queue change in
      `v132-lifecycle-fidelity`. The batch start failure is classified above.
    - The cancel, delete and terminate suites ran again on `52a5b45e` with
      fork `af21f04b`. All three suites passed. The registry excludes their
      `…_Success/VisibilityQuery` cases with the parent success tests
      (`tests/testcore/tokeira_conformance_skip.go:313-317` in the fork).
      Those cases contribute no outcomes. The default configuration disables
      these three operations (`common/dynamicconfig/constants.go:1140-1144`
      and `service/frontend/workflow_handler.go:5749-5756 @ v1.32.0`).

- [x] 4. Remaining standalone surface
  - DONE. All 36 named cases passed in each of three runs.

  `SA/` denotes `TestStandaloneActivityTestSuite/` and `AP/` denotes
  `TestActivityParityTestSuite/`. Each path names a corpus case.

  - [x] 4.1 Return the approximate size of the persisted execution on describe,
    including after close and during a wait for a state change.
    - `SA/TestDescribeActivityExecution/Completed/successful_completion`
    - `SA/TestDescribeActivityExecution/Completed/failure_completion`
    - `SA/TestDescribeActivityExecution/Completed/termination`
    - `SA/TestDescribeActivityExecution/NoWait/FullResponse`
    - `SA/TestDescribeActivityExecution/WaitAnyStateChange`
    - `SA/TestStartToCloseTimeout`
    - _Requirements: 15.9_
    - DONE. Describe measures paths, metadata and data from the returned tree,
      including waiting reads and closed executions.
  - [x] 4.2 Count heartbeats across attempts, including details on failed
    responses. Return the total even when the caller omits the details flag.
    - `SA/TestHeartbeat/HeartbeatCountIncrementsPerHeartbeat`
    - `SA/TestHeartbeat/HeartbeatDetailsAvailableOnRetry`
    - `SA/TestHeartbeat/HeartbeatKeepsActivityAlive`
    - `SA/TestHeartbeat/HeartbeatWithNoTimeoutDoesNotKillActivity`
    - `SA/TestHeartbeat/RecordHeartbeatByIDStaysAlive`
    - `SA/TestRequestCancel/ByToken`
    - `SA/TestRequestCancel/DuplicateRequestIDSucceeds`
    - `SA/TestRequestCancel/with_run_ID`
    - `SA/TestRequestCancel/without_run_ID`
    - _Requirements: 15.10_
    - DONE. Direct heartbeats and present failure checkpoints update the total with
      the details, independently of disclosure.
  - [x] 4.3 Return the start response link for both a new and a reused run.
    - `SA/TestStart/ResponseFields`
    - `SA/TestIDConflictPolicy/UseExisting/SecondStartReturnsExistingRun`
    - _Requirements: 17.1_
    - DONE. The response link uses the resolved run on both creation and reuse.
  - [x] 4.4 Validate, retain and describe the links for each request. Apply
    `attach_links` on conflict and enforce the per-execution cap on creation
    and attachment. Honor the conformance override of `chasm.maxLinksPerComponent`.
    - `SA/TestStart/RequestLinksSurfacedOnDescribe`
    - `SA/TestStart/AttachLinksOnConflictUnionsLinks`
    - `SA/TestStart/AttachLinksOnConflictStoresRawInput`
    - `SA/TestStart/PerExecutionCapEnforcedOnCreate`
    - _Requirements: 17.2, 17.3, 17.4_
    - DONE. Start validates links and stores each list once per request. Creation and
      attachment enforce the cumulative limit with the conformance override.
  - [x] 4.5 Use the current attempt for by-ID replies, allow completion before
    pickup and keep the stale worker token checks.
    - `SA/TestComplete/ByIDAfterRetry`
    - `SA/TestFail/ByIDAfterRetry`
    - `SA/TestRequestCancel/ByIDAfterRetry`
    - `SA/TestHeartbeat/ByIDAfterRetry`
    - `AP/TestCompleteByID/BeforeStarted/StandaloneActivity`
    - _Requirements: 13.3, 18.1, 18.2_
    - DONE. By-ID replies use the live attempt inside the fenced write. Completion can
      supply a result before pickup. Numbered attempts and stamps remain fenced.
  - [x] 4.6 Refuse worker cancellation without an outstanding cancel request.
    - `AP/TestRespondCanceledWithoutRequest/StandaloneActivity`
    - `AP/TestRespondCanceledByIDWithoutRequest/StandaloneActivity`
    - _Requirements: 18.3_
    - DONE. Both cancellation paths reject an unsolicited reply and leave the started
      attempt intact.
  - [x] 4.7 Include the normalized retry policy on the worker poll response.
    - `SA/TestUpdateActivityExecutionOptions/NilRetryPolicyOnStartUsesDefaultRetryPolicy`
    - _Requirements: 15.11_
    - DONE. Worker polls carry the stored effective retry policy, including the
      default.
  - [x] 4.8 Emit the activity counters and timers in Tokeira, including queue
    breakdown with `metrics.breakdownByTaskQueue` both enabled and disabled.
    Verify the same series for the workflow and standalone legs where compared.
    - `AP/TestMetrics/Terminate`
    - `AP/TestMetrics/TerminalTimeout`
    - `AP/TestMetrics/RetryableTimeout`
    - `AP/TestScheduleToStartMetric/TaskQueueBreakdownEnabled/FirstAttempt`
    - `AP/TestScheduleToStartMetric/TaskQueueBreakdownEnabled/RetryAttempt`
    - `AP/TestScheduleToStartMetric/TaskQueueBreakdownDisabled/FirstAttempt`
    - `AP/TestScheduleToStartMetric/TaskQueueBreakdownDisabled/RetryAttempt`
    - _Requirements: 19.1, 19.2, 19.3, 19.4_
    - DONE. Runtime and edge record pickup, heartbeat, timeout and termination
      metrics. Tests cover both queue settings and committed workflow and standalone
      timeouts.
  - [x] 4.9 In a separate change to the conformance fork, map the emitted
    metrics and their tags in `tests/testcore/tokeira_metrics_bridge.go`.
    Verify the seven `AP/TestMetrics` and `AP/TestScheduleToStartMetric`
    cases named in 4.8 against the server recordings.
    - _Requirements: 19.5_
    - DONE. Fork change `7f1e5624` maps the counters, timers and tags and gives
      parity its own timeout in both runners. All seven metrics cases passed
      in each run with that mapping.
  - [x] 4.10 Checkpoint. Run `TestStandaloneActivityTestSuite` and
    `TestActivityParityTestSuite` three times with the separate fork mapping.
    Confirm all 36 cases above pass on every run, reconcile any remaining failures
    with their owners, and update the Ledger. Verify `TestActivityTestSuite`
    and `TestActivityClientTestSuite` remain clean.
    - _Requirements: 14.1, 14.3, 14.4, 15.9–15.11, 17.1–17.4, 18.1–18.3, 19.1–19.5_
    - DONE. Server `f7632349` and fork `af21f04b` gave 173 pass / 4 skip for
      standalone and 206 pass / 1 skip for parity in all three runs (Ledger
      rows 6.33 and 14.63). The activity and client suites passed all 9 and 5
      tests respectively.
  - [x] 4.11 Answer repeated cancel and terminate requests from the recorded request
    ID and the status, make an ID where the request has none, keep the reason of an
    immediate cancel as its details, terminate an open activity before its delete, and
    check the user metadata of a component's start.
    - _Requirements: 4.6, 18.4–18.11_
    - DONE. Tests through the public calls cover every closed status with and without
      a recorded cancel, a close that races with either call, and what `0.9.1`
      stored. They also delete a scheduled, started, cancel-requested and completed
      activity while calls wait for it. Executor tests cover both kinds of completion,
      for a cancel and for a delete, and a child that `0.9.1` started over a limit.
  - [x] 4.12 Send completion callbacks beside the commits, with shares for each
    address and namespace, and wake waiting calls at the commit.
    - _Requirements: 18.10, 20_
    - DONE. A node of each kind starts with 1,000 pending callbacks to an address that
      never answers. It serves, times another activity out and calls another address
      back while they wait. Executor tests cover the timer pass, a waiting call, a
      delete, a stop and the next start. Sender tests cover the shares, the breaker and
      when the rest is asked for.
  - [x] 4.13 Give an activity's ID to the next start as soon as the activity has closed,
    and keep the earlier run in the outbox scan while it has callbacks to send.
    - _Requirements: 21_
    - DONE. Executor tests close an activity in each way with a callback pending, and
      start its ID again under every policy. The callbacks of the earlier runs go out
      after a restart, with a quick series of restarts, and when either run is deleted.
      Property 19 covers the stored rows.
  - [x] 4.14 Give a call that waits for an activity's outcome or next state 29 seconds,
    or until a second before its caller's deadline, and leave the run ID out of the
    empty answer.
    - _Requirements: 15.12–15.16_
    - DONE. Tests on a paused clock cover both calls with and without a deadline and
      with the feature disabled, a change during the wait, a store that refuses or
      doesn't answer, a change and a deletion on another node, a hundred calls that
      begin together and the stop of a node.

## Task Dependency Graph

```json
{
  "1.1": [], "1.2": ["1.1"], "1.3": [], "1.4": ["1.3"], "1.5": ["1.4"],
  "1.6": [], "1.7": [], "1.8": ["1.7"], "1.9": [],
  "1.10": ["1.1"], "1.11": ["1.3"], "1.12": [], "1.13": ["1.12"],
  "1.10.1": ["1.10"], "1.10.2": ["1.10.1"], "1.15.1": ["1.15"],
  "1.14": ["1.10", "1.12"], "1.15": ["1.12"],
  "1.16": ["1.2", "1.5", "1.6", "1.8", "1.9", "1.10", "1.11", "1.13", "1.14", "1.15",
           "1.10.2", "1.15.1", "3.4"],
  "2.1": ["1.1"], "2.2": ["2.1"], "2.3": ["2.2"], "2.4": [], "2.5": ["2.4"],
  "2.6": [], "2.7": ["2.4"], "2.8": [], "2.9": ["2.6", "2.7", "2.8"],
  "2.10": ["2.3", "2.5", "2.9"],
  "3.1": [], "3.2": ["3.1"], "3.3.1": [], "3.3.2": ["1.1"], "3.3.3": ["1.1"],
  "3.3.4": ["3.3.1", "3.3.2", "3.3.3"], "3.4": [],
  "3.5": ["1.16", "2.10", "3.2", "3.3.4", "3.4"],
  "4.1": ["3.5"], "4.2": ["3.5"], "4.3": ["3.5"], "4.4": ["4.3"],
  "4.5": ["3.5"], "4.6": ["4.5"], "4.7": ["3.5"], "4.8": ["4.2"],
  "4.9": ["4.8"],
  "4.10": ["4.1", "4.2", "4.4", "4.6", "4.7", "4.9"],
  "4.11": ["4.6"], "4.12": ["4.11"], "4.13": ["4.12"], "4.14": ["4.12"]
}
```

## Notes

- Tasks 3.4 and 4.9 are separate changes on Conformance_Branch. The registry
  change applies at checkpoint 1.16 and the metrics mapping at checkpoint 4.10.
- The four pure kernel changes are in tasks 1.6 (message text), 2.4 (pause
  request id), 2.7 (reset unpause) and 2.8 (merged retry policy validation).
- Storage uses optional fields on `ActivityState` and a state-extension section
  for the pause request id. There is no migration or new envelope version.
