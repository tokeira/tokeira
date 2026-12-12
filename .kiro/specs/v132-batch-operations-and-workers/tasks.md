# Implementation Plan

Groups 1–3 each land as one reviewable PR on `compat/temporal-1.32`, in order, after
this spec is approved; group 4 lands with group 3. Every task cites the requirement it
implements; every design property has a required property-based test task. Corpus
checkpoints run the named suites on `tokeira/conformance-v1.32.0` three times against
`tokeirad` built with `--features conformance`.

- [ ] 1. Batch operations
  - [x] 1.1 Emit the workflow batch types
    - `batch_operation_type_to_proto` maps the six workflow variants to values 13–18 and
      keeps the two activity variants; drop the `#[allow(deprecated)]` and the
      owner comment.
    - _Requirements: 1.1, 1.2, 1.3_
    - DONE 2026-12-12. Describe and list both report the type (the list entry gained it);
      pinned by `property_workflow_batch_types_are_total_and_never_legacy` and
      `a_list_reports_each_batch_type`.
  - [x] 1.2 Property test: Property 1 — workflow batch types are total and never legacy
    - Tag: `// Feature: v132-batch-operations-and-workers, Property 1: workflow batch types are total and never legacy`
    - _Requirements: 1.1–1.3_
    - DONE 2026-12-12. `property_workflow_batch_types_are_total_and_never_legacy` in
      `translate/batch.rs`.
  - [ ] 1.3 Accept `target_executions` and validate in the `1.32.0` order
    - One ordered validator in `translate/batch.rs`; bare `1.32.0` texts; Go type-name
      table for the target-type text; query syntax check through the existing visibility
      check that is syntax only (it resolves no search attribute); both execution selectors land in `executions: Option<Vec<WorkflowExecutionRef>>`.
    - Order the edge handler so the batch-API gate and the activity-operation gate run
      first and the concurrent-batch limit last.
    - _Requirements: 2.1–2.8_
    - PARTLY DONE. `validate_start_batch_request` applies the activity-operation gate
      and every `ValidateBatchOperation` check in order, with the bare texts and the Go
      type-name table; both selectors land in `executions`. Remaining: the syntax-only
      query check of Requirement 2.7, which needs the parser of
      `.kiro/specs/v132-visibility-query-converter/`. Until it lands, a whitespace-only
      query counts toward the mutual-exclusion check and, when it passes every other
      check, is refused as missing where the syntax check would refuse it
      (Requirement 2.9). Tokeira enforces no concurrent-batch limit (Requirement 2.10),
      so nothing runs after these checks.
  - [x] 1.4 Property test: Property 2 — start validation agrees with the reference order
    - Generated requests over every operation, selector subset and `ExecutionType`.
    - Tag: `// Feature: v132-batch-operations-and-workers, Property 2: start validation agrees with the reference order`
    - _Requirements: 2.1–2.8_
    - DONE 2026-12-12. `property_start_validation_agrees_with_the_reference_order` and
      `an_activity_target_on_a_termination_batch_is_refused` in `translate/batch.rs`; the
      model covers every check except the syntax check left open under 1.3.
  - [x] 1.5 Echo the selector on describe
    - `BatchOperationSnapshot` gains `visibility_query` and `executions`;
      `describe_batch_response_to_proto` renders refs as `EXECUTION_TYPE_WORKFLOW`
      executions.
    - _Requirements: 3.1–3.4_
    - DONE 2026-12-12. Pinned by `property_the_selector_echo_round_trips`.
  - [x] 1.6 Property test: Property 3 — the selector echo round-trips
    - Tag: `// Feature: v132-batch-operations-and-workers, Property 3: the selector echo round-trips`
    - _Requirements: 3.1–3.3_
    - DONE 2026-12-12. `property_the_selector_echo_round_trips` in `translate/batch.rs`.
  - [x] 1.7 Normalise the list page size
    - Zero, negative or above 1000 becomes `FRONTEND_VISIBILITY_MAX_PAGE_SIZE` (made
      `pub(crate)`).
    - _Requirements: 4.1, 4.2_
    - DONE 2026-12-12. `list_batch_request_to_edge` maps the page size; pinned by
      `property_a_default_list_returns_every_job_up_to_the_cap`.
  - [x] 1.8 Property test: Property 4 — a default list returns every job up to the cap
    - Tag: `// Feature: v132-batch-operations-and-workers, Property 4: a default list returns every job up to the cap`
    - _Requirements: 4.1_
    - DONE 2026-12-12. `property_a_default_list_returns_every_job_up_to_the_cap` in
      `translate/batch.rs`.
  - [x] 1.9 Retry a failed item before counting it
    - Pure `classify` over `(EdgeResult<()>, &BatchOperationParams)`; in-place loop with
      pacing on every attempt; `ITEM_RETRY_LIMIT = 50` with its ground-truth comment;
      NOT_FOUND counts as complete; reset with no workflow task is non-retryable; stop
      retrying on cancellation; every attempt for one item keeps one request ID.
    - _Requirements: 5.1–5.8_
    - DONE 2026-12-12. `classify`, `run_item` and `run_items` in `batch_engine.rs`; pinned by
      `classify_follows_the_batcher`, `property_item_counts_follow_the_attempt_outcomes`
      and, through the service, `a_busy_signal_is_retried_with_the_same_request_id`.
  - [x] 1.9a Retry a load refusal inside one attempt
    - `call_with_client_retry` with `ITEM_ATTEMPT_TIMEOUT = 30 s` and the two client
      timings (terminate and cancel: 200 ms doubling, capped at a tenth of the time
      left, until the deadline; others: one retry after 200 ms); each constant cites
      its v1.32.0 source and says it is not configuration; no jitter.
    - _Requirements: 5.9_
    - DONE 2026-12-12. `call_with_client_retry` with the SDK and frontend-client timings as
      Requirement 5.9 states them; pinned by
      `a_busy_terminate_is_retried_inside_one_attempt`.
  - [x] 1.9b Property test: Property 5a — retries inside an attempt follow the client timings
    - Scripted call outcomes on a test clock.
    - Tag: `// Feature: v132-batch-operations-and-workers, Property 5a: retries inside an attempt follow the client timings`
    - _Requirements: 5.9_
    - DONE 2026-12-12. `property_retries_inside_an_attempt_follow_the_client_timings` in
      `batch_engine.rs`.
  - [x] 1.9c Send the batch's reason on terminate; start options batches the merge refuses
    - The terminate arm passes the entry's `reason`; remove the start-time `merge_fault`
      refusal in `translate/batch.rs`, so the item's own options update refuses; update
      the `v132-gated-surfaces` and `v132-worker-deployments` tests that expected a
      start-time refusal.
    - _Requirements: 16.1, 16.2, 16.3_
    - DONE 2026-12-12. The options faults travel with the batch as `BatchOptionsFaults` and each
      item raises them in the update's order. Pinned by
      `a_terminate_batch_sends_its_reason`,
      `a_batchs_options_operation_reads_the_mask_as_the_call_does` and
      `an_options_batch_the_merge_refuses_fails_each_item_after_51_attempts`.
  - [x] 1.10 Property test: Property 5 — item counts follow the attempt outcomes
    - Scripted `apply_operation` outcome sequences and cancellation points; the script
      records each attempt's request ID; include items whose every attempt answers the
      options merge's `INVALID_ARGUMENT`.
    - Tag: `// Feature: v132-batch-operations-and-workers, Property 5: item counts follow the attempt outcomes`
    - _Requirements: 5.1–5.6, 5.8, 16.3_
    - DONE 2026-12-12. `property_item_counts_follow_the_attempt_outcomes` in
      `batch_engine.rs`; the request ID is pinned through the service by
      `a_busy_signal_is_retried_with_the_same_request_id`.
  - [x] 1.11 Changelog fragment and transport-spec cross-reference
    - One `fixed` fragment for the batch types, selector, echo, texts, paging and retries;
      one `fixed` fragment for the terminate reason and the options-batch start.
    - _Requirements: 1.1, 2.1, 3.1, 4.1, 5.1, 5.9, 16.1, 16.2_
    - DONE 2026-12-12. Two `fixed` fragments; `.kiro/specs/edge-batch-operations-transport/`
      points to this spec for retries and page sizes and lists `operation_type` on each
      listed batch.
  - [x] 1.12 Checkpoint: bar green; `TestWorkflowAPIBatchCancelClientTestSuite`,
    `TestWorkflowAPIBatchDeleteClientTestSuite`, `TestWorkflowAPIBatchResetClientTestSuite`,
    `TestWorkflowAPIBatchSignalClientTestSuite`, `TestWorkflowAPIBatchTerminateClientTestSuite`,
    `TestWorkflowAPIBatchUpdateOptionsClientTestSuite` and `TestClientMiscTestSuite` clean
    three times; Ledger rows added or updated.
    - _Requirements: 15.4, 15.5_
    - DONE: the bar passed on Linux at the batch change `cc14738f` (rustfmt check; all
      `--locked`: `cargo lint` with no warnings, `cargo check --workspace`, nextest 5,616
      passed and 11 skipped, doctests, rustdoc with `-D warnings`). Three fresh-process
      runs each, all clean: `TestWorkflowAPIBatchCancelClientTestSuite` 3 / 0 / 0,
      `TestWorkflowAPIBatchDeleteClientTestSuite` 3 / 0 / 0,
      `TestWorkflowAPIBatchResetClientTestSuite` 3 / 0 / 0,
      `TestWorkflowAPIBatchSignalClientTestSuite` 5 / 0 / 0,
      `TestWorkflowAPIBatchTerminateClientTestSuite` 4 / 0 / 0,
      `TestWorkflowAPIBatchUpdateOptionsClientTestSuite` 3 / 0 / 0 and
      `TestClientMiscTestSuite` 22 / 0 / 0; every test the recorded `1.32.0` run failed
      now passes. Ledger rows added under "Batch operations checkpoint" in
      `docs/readiness/conformance.md`.

- [ ] 2. Worker registry
  - [ ] 2.1 Classify system workers at ingest
    - `tokeira_types::WorkerHeartbeat` gains `system_worker`; one edge function sets it
      from the propagated principal or the `temporal-sys-` prefix, used by both
      heartbeat paths.
    - _Requirements: 6.1, 6.2, 6.3_
  - [ ] 2.2 Shared selection for list and count
    - `select_workers(heartbeats, query, include_system)` in `worker_inventory.rs`;
      `ListWorkers` honours `include_system_workers`; `DescribeWorker` unchanged.
    - _Requirements: 6.4, 6.5_
  - [ ] 2.3 Implement `CountWorkers`
    - Replace the Deferred_Stub; add `Action::CountWorkers` with the `ListWorkers` read
      classification; update `crates/tokeira-edge/tests/grpc_deferred_handlers.rs`, the
      Feature_Matrix row and the umbrella's Contract Policy row.
    - _Requirements: 7.1–7.6_
  - [ ] 2.4 Property test: Property 6 — system workers are excluded consistently
    - Tag: `// Feature: v132-batch-operations-and-workers, Property 6: system workers are excluded consistently`
    - _Requirements: 6.1–6.5, 7.1, 7.2_
  - [ ] 2.5 Evaluate unknown fields as non-matching
    - `Field::Unknown`; evaluation-time mismatches match nothing; parse errors keep the
      `malformed query: <reason>` text.
    - _Requirements: 8.1–8.4_
  - [ ] 2.6 Property test: Property 7 — unknown fields match nothing and never fail
    - Tag: `// Feature: v132-batch-operations-and-workers, Property 7: unknown fields match nothing and never fail`
    - _Requirements: 8.1–8.3_
  - [ ] 2.7 Property test: Property 8 — environment round-trips
    - Tag: `// Feature: v132-batch-operations-and-workers, Property 8: environment round-trips`
    - _Requirements: 9.1, 9.2_
  - [ ] 2.8 Changelog fragments
    - `changed` for `CountWorkers` and system-worker exclusion; `fixed` for the
      unknown-field rule.
    - _Requirements: 6.4, 7.1, 8.2_
  - [ ] 2.9 Checkpoint: bar green; `TestWorkerRegistryTestSuite` clean three times;
    Ledger row 8.42 updated.
    - _Requirements: 15.4_

- [ ] 3. Task-queue statistics and poll refusals
  - [ ] 3.1 `TaskEventWindow`
    - Pure ring of seven 5-second buckets over 30 seconds; caller-supplied monotonic
      instants; module docs citing `task_tracker.go` and `matching_engine.go:3820-3822`.
    - _Requirements: 11.1, 11.2, 11.7_
  - [ ] 3.2 Property test: Property 9 — window arithmetic
    - Tag: `// Feature: v132-batch-operations-and-workers, Property 9: window arithmetic`
    - _Requirements: 11.1–11.3, 11.7_
  - [ ] 3.3 Count adds, dispatches and rate-limited matches in the broker
    - Per-priority `added` and `dispatched`, one `rate_limited` per queue key; count
      dispatches in both the workflow and the activity broker take; increment
      `rate_limited` when a poller waits and `inspect` returns `At` or `Blocked` for a
      ready task, and when the edge's worker-rate limiter holds a poller while the queue
      has a ready task; `BrokerBacklogStats` gains the three fields.
    - _Requirements: 11.3, 11.4, 11.5_
  - [ ] 3.4 Map the statistics to the wire
    - Both stats translators copy the fields; version absorption adds rates and ORs the
      flag; no `stats` without `report_stats`.
    - _Requirements: 11.5, 11.6, 11.8_
  - [ ] 3.5 Property test: Property 10 — merging adds rates and ORs the flag
    - Tag: `// Feature: v132-batch-operations-and-workers, Property 10: merging adds rates and ORs the flag`
    - _Requirements: 11.5, 11.6_
  - [ ] 3.6 Root-partition refusal and worker-commands refusals
    - One function for the worker-commands branch (non-root partition first, then task
      type, Go short type names), called by the workflow and activity polls and by
      `DescribeTaskQueue`; the Nexus poll calls the partition check only.
    - _Requirements: 12.1, 12.2, 14.1–14.5_
  - [ ] 3.7 Property test: Property 11 — refusals on partition names and worker-commands queues
    - Tag: `// Feature: v132-batch-operations-and-workers, Property 11: refusals on partition names and worker-commands queues`
    - _Requirements: 12.1, 12.2, 14.1–14.5_
  - [ ] 3.8 Poller groups and auto-enroll stay stock
    - Reword the owner comments on `poller_group_infos` to the current contract; a test
      that `poller_group_id` on a poll is ignored; keep `capability_policy.rs`
      assertions; record `frontend.pollerAutoscalingAutoEnroll` in the classification
      ledger.
    - _Requirements: 10.1, 10.2, 13.1–13.3_
  - [ ] 3.9 Changelog fragments
    - `changed` for the rates and `rate_limiting_active`; `fixed` for the two refusals.
    - _Requirements: 11.1, 12.1, 14.1_
  - [ ] 3.10 Checkpoint: bar green; `TestTaskQueueSuite`, `TestPollerScalingFunctionalSuite`,
    the active leaves of `TestTaskQueueStats_Pri_Suite`, `TestPrioritySuite`,
    `TestFairnessSuite` and `TestFairnessAutoEnableSuite` clean three times; Ledger rows
    4.29 and 10.45 updated and the new stats tier added.
    - _Requirements: 15.3, 15.4, 15.5_

- [ ] 4. Registry and ledger
  - [ ] 4.1 Registry skips for the two `TestAdminGetTaskQueueUserData_*` leaves, citing
    AdminService; carry the umbrella's `TestTaskQueueStats_Pri_Suite` exclusions forward.
    - _Requirements: 15.1, 15.2_
  - [ ] 4.2 Append the batch and stats tiers to `docs/readiness/functional-test-order.md`
    - _Requirements: 15.5_
