# Implementation Plan

Groups 1–3 each land as one reviewable PR on `compat/temporal-1.32`, in order, after
this spec is approved; group 4 lands with group 3. Every task cites the requirement it
implements; every design property has a required property-based test task. Corpus
checkpoints run the named suites on `tokeira/conformance-v1.32.0` three times against
`tokeirad` built with `--features conformance`.

- [x] 1. Batch operations
  - DONE. All six workflow batch suites passed all 21 terminal tests in
    each of three runs on `6ef121a6` with fork `af21f04b` (Ledger rows
    13.61 and 13.62). All five activity reset tests also passed, including
    `TestActivityBatchReset_Failed` with the malformed query `()`.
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
  - [x] 1.3 Accept `target_executions` and validate in the `1.32.0` order
    - One ordered validator in `translate/batch.rs`; bare `1.32.0` texts; Go type-name
      table for the target-type text; query syntax check through the existing visibility
      check that is syntax only (it resolves no search attribute); both execution selectors land in `executions: Option<Vec<WorkflowExecutionRef>>`.
    - Check the activity-operation gate before validating the selectors.
      Count a blank query for mutual exclusion and report the syntax error when
      it is the only selector. Exercise both cases in the validation property.
      Apply no concurrent-batch limit.
    - _Requirements: 2.1–2.10_
    - DONE. `validate_start_batch_request` checks query syntax after the selectors
      and operation. `property_start_validation_agrees_with_the_reference_order`
      covers both blank-query cases. `batch_query_requires_a_condition_but_does_not_resolve_names`
      checks malformed SQL and an unregistered name.
  - [x] 1.4 Property test: Property 2 — start validation agrees with the reference order
    - Generated requests over every operation, selector subset and `ExecutionType`.
    - Tag: `// Feature: v132-batch-operations-and-workers, Property 2: start validation agrees with the reference order`
    - _Requirements: 2.1–2.8_
    - DONE 2026-12-12. `property_start_validation_agrees_with_the_reference_order` and
      `an_activity_target_on_a_termination_batch_is_refused` in `translate/batch.rs`; the
      model includes the final query syntax check.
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
      `property_a_page_size_out_of_range_means_a_full_page`.
  - [x] 1.8 Property test: Property 4 — a default list returns every job up to the cap
    - Tag: `// Feature: v132-batch-operations-and-workers, Property 4: a default list returns every job up to the cap`
    - _Requirements: 4.1_
    - DONE. `property_a_page_size_out_of_range_means_a_full_page` in `translate/batch.rs`
      covers the size, and `property_pages_show_every_batch_once_in_order` in
      `batch_engine/tests.rs` the pages and their order.
  - [x] 1.9 Retry a failed item before counting it
    - Pure `classify` over `(EdgeResult<()>, &BatchOperationParams)`; in-place loop with
      pacing on every attempt; `ITEM_RETRY_LIMIT = 50` with its ground-truth comment;
      NOT_FOUND counts as complete; reset with no workflow task is non-retryable; stop
      retrying on cancellation; every attempt for one item keeps one request ID.
    - _Requirements: 5.1–5.8_
    - DONE 2026-12-12. `classify` and `run_item` in `batch_engine.rs`; pinned by
      `classify_follows_the_batcher`, `property_a_page_counts_whole_or_not_at_all`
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
      `batch_engine/tests.rs`.
  - [x] 1.9c Send the batch's reason on terminate; start options batches the merge refuses
    - The terminate arm passes the entry's `reason`; remove the start-time `merge_fault`
      refusal in `translate/batch.rs`, so the item's own options update refuses; update
      the `v132-gated-surfaces` and `v132-worker-deployments` tests that expected a
      start-time refusal.
    - _Requirements: 16.1, 16.2, 16.3_
    - DONE 2026-12-12. The options faults travel with the batch as `BatchOptionsFaults` and each
      item raises them in the update's order. Pinned by
      `a_terminate_batch_sends_its_reason_and_a_cancel_batch_none`,
      `a_batchs_options_operation_reads_the_mask_as_the_call_does` and
      `an_options_batch_the_merge_refuses_fails_each_item_after_51_attempts`.
  - [x] 1.10 Property test: Property 5 — item counts follow the attempt outcomes
    - Scripted `apply_operation` outcome sequences and cancellation points; the script
      records each attempt's request ID; include items whose every attempt answers the
      options merge's `INVALID_ARGUMENT`.
    - Tag: `// Feature: v132-batch-operations-and-workers, Property 5: item counts follow the attempt outcomes`
    - _Requirements: 5.1–5.6, 5.8, 16.3_
    - DONE. `property_a_page_counts_whole_or_not_at_all` in `batch_engine/tests.rs`. The
      request IDs are pinned by `each_target_keeps_its_request_id_for_the_life_of_the_job`
      and, through the service, by `a_busy_signal_is_retried_with_the_same_request_id`.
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
    - The [advanced visibility checkpoint](../../../docs/readiness/conformance.md#advanced-visibility-checkpoint)
      repeated all six workflow batch suites once. Every `…/VisibilityQuery`
      case passed, as it did in each of three runs on `6ef121a6` with fork
      `af21f04b`. All six suites passed again on `52a5b45e`.
    - In the separate [query converter run](../../../docs/readiness/conformance.md#query-converter-after-the-merge-of-main)
      on `52a5b45e`, `TestAdminBatchRefreshWorkflowTasksTestSuite` gave
      0 / 7 / 0 excluding the parent. Its `…/TestStartAdminBatchOperation_RefreshWorkflowTasks_WithVisibilityQuery`
      failed at `AdminService.StartAdminBatchOperation` after a successful
      visibility count (`tests/admin_batch_refresh_workflow_tasks_test.go:110-132 @ v1.32.0`).
      The [functional test order](../../../docs/readiness/functional-test-order.md#out-of-public-scope--do-not-run)
      lists the suite under “Admin / DLQ / internal task” outside public scope.

- [x] 2. Worker registry
  - [x] 2.1 Classify system workers at ingest
    - `tokeira_types::WorkerHeartbeat` gains `system_worker`; one edge function sets it
      from the propagated principal or the `temporal-sys-` prefix, used by both
      heartbeat paths.
    - _Requirements: 6.1, 6.2, 6.3_
    - DONE. The admitted principal takes precedence on each observation. Covered by
      `each_heartbeat_reclassifies_the_same_worker_key`,
      `poll_nexus_task_queue_wakes_on_publish` and
      `property_system_workers_are_excluded_consistently`.
  - [x] 2.2 Shared selection for list and count
    - `select_workers(heartbeats, query, include_system)` in `worker_inventory.rs`;
      `ListWorkers` honours `include_system_workers`; `DescribeWorker` unchanged.
    - _Requirements: 6.4, 6.5_
    - DONE. `select_workers` filters before paging. Exact lookup still sees every key.
      Covered by `property_system_workers_are_excluded_consistently` and
      `count_workers_matches_the_registry_examples_and_operand_order`.
  - [x] 2.3 Implement `CountWorkers`
    - Replace the Deferred_Stub; add `Action::CountWorkers` with the `ListWorkers` read
      classification; update `crates/tokeira-edge/tests/grpc_deferred_handlers.rs`, the
      Feature_Matrix row and the umbrella's Contract Policy row.
    - _Requirements: 7.1–7.6_
    - DONE. Both reads admit the namespace and use the same selection. Covered by
      `worker_reads_admit_the_namespace_before_validating_the_query`,
      `count_workers_matches_the_registry_examples_and_operand_order` and
      `campaign_rpcs_have_one_owner_and_ground_truth_evidence`.
  - [x] 2.4 Property test: Property 6 — system workers are excluded consistently
    - Tag: `// Feature: v132-batch-operations-and-workers, Property 6: system workers are excluded consistently`
    - _Requirements: 6.1–6.5, 7.1, 7.2_
    - DONE. `property_system_workers_are_excluded_consistently` compares list,
      count and exact lookup for generated queues and principals.
  - [x] 2.5 Evaluate unknown fields as an evaluation failure
    - `Field::Unknown`; per-worker evaluation returns `Option<bool>`, with `None` for a
      predicate on an unknown field or an evaluation-time type mismatch; `AND` and `OR`
      evaluate left to right and return a failed left side at once; a worker matches
      only on `Some(true)`; parse errors keep the `malformed query: <reason>` text.
    - Pin both operand orders of `InvalidField='foo' OR TaskQueue='q1'` on `ListWorkers`
      and `CountWorkers`.
    - _Requirements: 8.1–8.5_
    - DONE. `count_workers_matches_the_registry_examples_and_operand_order` covers
      both operand orders on both RPCs. `evaluation_errors_stop_only_the_worker_that_reaches_them`
      covers incompatible values and operators.
  - [x] 2.6 Property test: Property 7 — unknown fields end a worker's evaluation, never the call
    - Tag: `// Feature: v132-batch-operations-and-workers, Property 7: unknown fields end a worker's evaluation, never the call`
    - _Requirements: 8.1–8.4_
    - DONE. `property_unknown_fields_end_only_the_workers_evaluation` checks nested
      expressions against an independent three-outcome evaluator.
  - [x] 2.7 Property test: Property 8 — environment round-trips
    - Tag: `// Feature: v132-batch-operations-and-workers, Property 8: environment round-trips`
    - _Requirements: 9.1, 9.2_
    - DONE. `property_environment_round_trips` compares the encoded environment
      from both full responses, including unknown enum values.
  - [x] 2.8 Changelog fragments
    - `changed` for `CountWorkers` and system-worker exclusion; `fixed` for the
      unknown-field rule.
    - _Requirements: 6.4, 7.1, 8.2_
    - DONE. The two fragments cover the behaviour exercised by
      `count_workers_matches_the_registry_examples_and_operand_order`.
      `changie batch patch --dry-run` includes both.
  - [x] 2.9 Parser limits, literals and whitespace
    - Bound the parser's depth and parenthesis nesting as `1.32.0` does, so no query
      can exhaust the stack in parsing, evaluation or drop; compare string literals as
      the `1.32.0` parser prints them; refuse a `where ` or `select ` prefix with the
      masked `UNKNOWN`; accept any whitespace and an ignored `ORDER BY`.
    - Tests pin the longest chain accepted and the shortest refused, the 20,000-term
      example, both literal examples, the prefix refusal, a query split by tabs and
      newlines, and `AND` binding tighter than `OR` without parentheses.
    - _Requirements: 8.6, 8.7, 8.8, 8.9_
    - DONE. The parser evaluates a flat sequence of comparisons and jumps.
      `worker_query_depth_counts_the_statement_and_column_qualifier`,
      `worker_query_nesting_counts_parentheses_and_prefix_not` and
      `very_long_worker_filter_is_refused_without_exhausting_the_stack` pin the limits.
      `worker_query_compares_the_printed_sql_literal`,
      `worker_query_prefix_errors_are_masked_on_both_reads`,
      `worker_query_whitespace_and_order_by_do_not_change_selection` and
      `and_binds_more_tightly_than_or_in_worker_queries` pin the query answers.
  - [x] 2.10 Checkpoint: bar green; `TestWorkerRegistryTestSuite` clean three times;
    Ledger row 8.42 updated.
    - _Requirements: 15.4_
    - DONE. The bar passed. `TestWorkerRegistryTestSuite` passed all seven
      leaves in each of three runs, including `TestWorkerRegistry_CountWorkers`
      (7 pass / 0 fail / 0 skip, Ledger row 8.42).
  - [x] 2.11 Match worker query diagnostics and evaluation order.
    - _Requirements: 8.1–8.3, 8.5, 8.6, 8.9, 8.10_
    - DONE. List and count share statement validation. Tests pin positions
      and tokens for parentheses, prefix `NOT`, mixed nesting, `IN` and
      malformed predicates and ordering clauses. The parsed expression
      supplies the jumps. Tests cover comments and workers that skip or
      reach a function, arithmetic, a computed range or a `CASE` expression.

- [x] 3. Task-queue statistics and poll refusals
  - DONE. Across the six suites, 23 terminal tests passed and six skipped
    in each of three runs on `6ef121a6` with fork `af21f04b`.
  - [x] 3.1 `TaskEventWindow`
    - Pure ring of seven 5-second buckets over 30 seconds; caller-supplied monotonic
      instants; module docs citing `task_tracker.go` and `matching_engine.go:3820-3822`.
    - _Requirements: 11.1, 11.2, 11.7_
    - DONE. The ring advances on caller-supplied monotonic time.
      `partial_bucket_counts_until_the_next_boundary` pins the first expiry.
  - [x] 3.2 Property test: Property 9 — window arithmetic
    - Tag: `// Feature: v132-batch-operations-and-workers, Property 9: window arithmetic`
    - _Requirements: 11.1–11.3, 11.7_
    - DONE. `property_window_arithmetic` compares the ring with a timestamped
      event list, including long idle periods and zero elapsed time.
  - [x] 3.3 Count adds, dispatches and rate-limited matches in the broker
    - Per-priority `added` and `dispatched`, one `rate_limited` per queue key; count
      dispatches in both the workflow and the activity broker take; increment
      `rate_limited` when a poller waits and `inspect` returns `At` or `Blocked` for a
      ready task, and when the edge's worker-rate limiter holds a poller while the queue
      has a ready task; `BrokerBacklogStats` gains the three fields.
    - _Requirements: 11.3, 11.4, 11.5_
    - DONE. Both brokers count admissions and successful handouts.
      `a_delayed_activity_match_marks_every_priority`, `zero_activity_rate_unblocks_on_live_config_change`,
      `worker_pacing_observes_only_delayed_polls` and
      `worker_rate_limit_requires_ready_work_during_the_wait` pin delayed matches.
  - [x] 3.4 Map the statistics to the wire
    - Both stats translators copy the fields; version absorption adds rates and ORs the
      flag; no `stats` without `report_stats`.
    - _Requirements: 11.5, 11.6, 11.8_
    - DONE. The queue and deployment version responses use the same conversion.
      `workflow_poll_reports_recent_rates_only_when_requested` and
      `ramping_versions_share_rates_and_keep_the_limit_flag` cover both paths.
  - [x] 3.5 Property test: Property 10 — merging adds rates and ORs the flag
    - Tag: `// Feature: v132-batch-operations-and-workers, Property 10: merging adds rates and ORs the flag`
    - _Requirements: 11.5, 11.6_
    - DONE. `property_merging_adds_rates_and_ors_the_flag` checks priority
      totals and absorption of unversioned statistics.
  - [x] 3.6 Root-partition refusal and worker-commands refusals
    - One function for the worker-commands branch (non-root partition first, then task
      type, Go short type names), called by the workflow and activity polls and by
      `DescribeTaskQueue`; the Nexus poll calls the partition check only.
    - _Requirements: 12.1, 12.2, 14.1–14.5_
    - DONE. All three polls and describe check the partition before the task type.
      `worker_commands_and_partition_errors_reach_the_caller_verbatim` pins the wire errors.
  - [x] 3.7 Property test: Property 11 — refusals on partition names and worker-commands queues
    - Tag: `// Feature: v132-batch-operations-and-workers, Property 11: refusals on partition names and worker-commands queues`
    - _Requirements: 12.1–12.4, 14.1–14.5_
    - DONE. `property_partition_and_worker_commands_refusals` covers partition
      and task type precedence, including Nexus and enhanced describes.
  - [x] 3.8 Poller groups and auto-enroll stay stock
    - Reword the owner comments on `poller_group_infos` to the current contract; a test
      that `poller_group_id` on a poll is ignored; keep `capability_policy.rs`
      assertions; record `frontend.pollerAutoscalingAutoEnroll` in the classification
      ledger.
    - _Requirements: 10.1, 10.2, 13.1–13.3_
    - DONE. The namespace advertises autoscaling with automatic enrollment off.
      The classification ledger records the default. Covered by
      `poller_group_id_does_not_change_poll_routing` and `capability_literals_match_policy_table`.
  - [x] 3.9 Changelog fragments
    - `changed` for the rates and `rate_limiting_active`; `fixed` for the two refusals.
    - _Requirements: 11.1, 12.1, 14.1_
    - DONE. `changie batch patch --dry-run` includes the rates and limit flag,
      the queue refusals and the namespace capability.
  - [x] 3.9a Attribute workflow and activity statistics before summing priority bands
    - _Requirements: 11.11–11.13_
    - DONE. Both describes read the same pinned and unversioned sources.
      `auto_upgrade_activities_share_a_source_and_pinned_activities_stay_on_their_version`
      covers the two activity sources on a 30% ramp.
  - [x] 3.9b Property test for independent rounding by priority
    - Tag: `// Feature: v132-batch-operations-and-workers, Property 10a: version shares round independently by priority`
    - _Requirements: 11.11–11.13_
    - DONE. `version_shares_round_independently_by_priority` checks both
      version shares and the unversioned remainder against integer arithmetic.
  - [x] 3.9c Return each selected version and type in enhanced mode
    - _Requirements: 11.8–11.13_
    - DONE. `enhanced_describe_selects_versions_and_types_even_without_tasks`
      covers empty queues and selection defaults. `describes_share_unpinned_work_once_per_version`
      compares the default and enhanced responses with deployment describes.
      The `fixed` fragment covers selection and backlog attribution.
  - [x] 3.9e List Nexus pollers and report Nexus rates in both describe modes
    - _Requirements: 11.14, 11.16_
    - DONE. `describe_lists_nexus_pollers_by_version_apart_from_the_other_types`
      covers both modes, `a_nexus_worker_shows_as_a_poller_even_when_its_version_is_refused`
      the recording order, and
      `nexus_rates_stay_with_the_version_that_did_the_work_and_show_no_backlog` the
      statistics and the deployment version describe.
      `a_waiting_nexus_worker_shows_on_its_version_and_keeps_it` runs the engine.
  - [x] 3.9f Report the rate each poller sent
    - _Requirements: 11.15_
    - DONE. `describe_reports_the_rate_each_poller_sent` covers a limit, a zero and an
      absent rate.
  - [x] 3.9g Bound the runtime's recent pollers of a version
    - _Requirements: 11.14_
    - DONE. `bounds_never_change_whether_a_version_is_polled` compares the bounded
      registry with a history of every poll.
  - [x] 3.9h Decide poller scaling from the polled version's share
    - _Requirements: 11a.1–11a.9_
    - DONE. `aged_unpinned_work_counts_for_the_current_version_alone`,
      `a_ramp_divides_the_aged_backlog`, `a_version_outside_routing_counts_only_its_pinned_work`
      and `adds_from_before_a_promotion_count_for_the_current_version` run on workflow and
      activity queues. `every_delivery_keeps_whose_statistics_a_task_belongs_to`,
      `a_published_workflow_task_keeps_whose_statistics_it_belongs_to` and
      `a_pinned_activity_counts_for_its_version_only_where_it_polls` cover each way in.
      `a_decision_follows_the_routing_of_the_queue_it_is_for` covers sticky queues, and
      `nexus_scaling_divides_rates_by_the_routing_held_and_reads_none` counts the
      repository's reads with the routing absent, loaded and out of date.
  - [x] 3.9i Property test for the counts of ready tasks
    - Tag: `// Feature: v132-batch-operations-and-workers, Property 10b: the counts equal a recount of the ready tasks`
    - _Requirements: 11a.3, 11a.4_
    - DONE. `counts_follow_every_way_in_and_out` recounts every queue after each step.
  - [x] 3.9j Property test for a poll's statistics
    - Tag: `// Feature: v132-batch-operations-and-workers, Property 10c: a poll's statistics are the ones a describe shows for its version`
    - _Requirements: 11a.2, 11a.7_
    - DONE. `a_poll_reads_the_statistics_that_a_describe_shows` compares both on random
      bands and routing.
  - [x] 3.9k Refuse an enhanced describe of a sticky queue or a partition
    - _Requirements: 12.3, 12.4_
    - DONE. `enhanced_describe_checks_the_name_before_the_kind` covers each text and their
      order. Property 11 covers both modes over names, kinds and types, and
      `describe_sticky_task_queue_keeps_the_pollers_deployment_options` shows that the
      default mode still answers for a sticky queue.
  - [x] 3.9l List each poller with the version fields it sent
    - _Requirements: 11.15_
    - DONE. `describe_returns_the_version_fields_each_worker_sent` polls all three types
      as versioned, unversioned, unspecified, legacy and opted-out workers, after a first
      poll that sends nothing.
  - [x] 3.9m Limit the build IDs of a reachability request
    - _Requirements: 12.3, 12.5_
    - DONE. `describe_limits_the_build_ids_of_a_reachability_request` checks both modes
      against names, kinds, repeated IDs and the unversioned queue.
  - [x] 3.9n Report the task reachability of each version
    - _Requirements: 12.6, 12.7, 12.8, 12.9, 12.10_
    - DONE. `each_build_id_says_whether_tasks_can_still_reach_it` and the tests beside it
      cover the answers, the query texts, the lifetimes with paused time, two namespaces, a
      refused caller and a failed read.
      `a_request_without_a_known_task_type_lists_no_version` covers a request without a
      usable task type. Four tests cover the lookup of a deployment:
      `a_dotted_build_id_costs_one_deployment_read_and_no_write`,
      `a_failing_provider_check_store_does_not_fail_the_describe`,
      `a_failed_deployment_read_fails_the_describe_and_can_be_retried` and
      `a_refused_deployment_read_fails_the_describe_as_resource_exhausted`. In `tokeira-engine`,
      `reachability_covers_build_ids_and_never_a_deployment_version` runs workflows with
      old-style build IDs and one pinned to the current deployment version. It also asks for
      the older spelling alone.
  - [x] 3.9d Honour `matching.longPollExpirationInterval` in conformance builds
    - _Requirements: 15.4, 15.5_
    - DONE. Each task poll reads the queue's cap before jitter
      (`service/matching/config.go:463-465`, `service/matching/matching_engine.go:3036-3050 @ v1.32.0`).
      `matching_long_poll_override_applies_before_jitter` checks that a namespace
      override of ten seconds gives an idle poll a ten-second wait.
  - [x] 3.10 Checkpoint: bar green; `TestTaskQueueSuite`, `TestPollerScalingFunctionalSuite`,
    the active leaves of `TestTaskQueueStats_Pri_Suite`, `TestPrioritySuite`,
    `TestFairnessSuite` and `TestFairnessAutoEnableSuite` clean three times; Ledger rows
    4.29 and 10.45 updated and the new stats tier added.
    - _Requirements: 15.3, 15.4, 15.5_
    - DONE. The full bar passed on `baea7576` (5,847 nextest passes) and
      `c4d6602c` (5,852), with 11 skips each. Each corpus run gave
      7 passes and 4 skips for task queues, 4 passes for poller scaling,
      7 passes and 1 skip for statistics, 3 passes for priority, 1 pass for
      fairness and 1 pass and 1 skip for auto-enable. No test failed or
      remained unfinished (Ledger rows 4.29, 11.71 and 10.45).

- [x] 4. Registry and ledger
  - DONE. The registry and the measured outcomes distinguish named exclusions
    from reported skips in the [ledger](../../../docs/readiness/conformance.md#lifecycle-and-batch-checkpoint).
  - [x] 4.1 Registry skips for the two `TestAdminGetTaskQueueUserData_*` leaves, citing
    AdminService; carry the umbrella's `TestTaskQueueStats_Pri_Suite` exclusions forward.
    - _Requirements: 15.1, 15.2, 15.6_
    - DONE. Fork `af21f04b` names `TestAdminGetTaskQueueUserData_RootPartition`
      and `TestAdminGetTaskQueueUserData_NonRootPartition` for their internal
      AdminService calls and `NoTaskForwardNoPollForwardAllowSyncSuite/TestMultipleTasks_ValidateStats`
      for its order-dependent choice of queue. All three are excluded before
      they start. The cache and seven matching scenarios retain their entries
      (`tests/testcore/tokeira_conformance_skip.go:37-44,324-326`).
  - [x] 4.2 Append the batch and stats tiers to `docs/readiness/functional-test-order.md`
    - _Requirements: 15.5_
    - DONE. Row 11.71 covers task queue statistics and rows 13.61 and 13.62 cover all six workflow batch suites. None enables standalone activity batches.

- [x] 5. Route worker inventory by namespace
  - [x] 5.1 Send direct, shutdown and Nexus heartbeats and all three reads to one queue owner.
    - DONE. The edge uses the existing placement snapshot and peer channels.
      Shutdown joins its three operations. Nexus polls send a bounded
      background `RecordWorkerHeartbeat` so an older owner cannot poll.
    - _Requirements: 6.6–6.13_
  - [x] 5.2 Exercise two nodes with independent stores.
    - DONE. In-memory gRPC tests cover reads in both directions, removal,
      expiry, a change of owner, missing placement, a silent peer, scoped
      polling, admission, rejection metrics and background capacity.
      A peer that ignores the marker leaves a queued task for a worker.
    - _Requirements: 6.6–6.13_

- [x] 6. Durable batches
  - [x] 6.1 Store a batch, its request and its lease
    - `V137` to `V139`; `BatchOperationRepository` for DSQL and in memory; the request
      split into parts, which the incarnation keys; every write conditional on the
      incarnation, and on the version or the lease's epoch.
    - _Requirements: 17.1, 17.7, 17.9, 17.18, 17.19_
    - DONE. One contract runs on both stores: `memory_batch_operation_contract`, and
      `dsql_batch_operation_contract` in the live suite, where two writers also race and
      the plan of the look for abandoned batches is checked. Both use a job ID of 1,000
      bytes, beside one that differs in its last character.
      `the_longest_ids_fit_every_key` computes the size of every key, and
      `a_stored_job_keeps_its_key` pins the hash. The contract puts another job's ID in a
      row and checks that nothing can read, work, stop or delete it.
      `a_stored_request_keeps_its_bytes` and `a_stored_record_keeps_its_bytes` pin the
      stored forms.
  - [x] 6.2 Hold a lease by the node's own clock
    - `RecordLease` (the store's rules) and `HeldLease` (the holder's), neither tied to
      batches: 30 seconds, renewed every 10, no sending in the last 10.
    - Tag: `// Feature: v132-batch-operations-and-workers, Property 5b: only the newest claim ever holds the lease`
    - _Requirements: 17.7_
    - DONE. `only_the_newest_claim_ever_holds_the_lease` in
      `crates/tokeira-storage/src/record_lease.rs`, and the tests of
      `crates/tokeira-runtime/src/record_lease.rs`, such as
      `renewals_every_ten_seconds_keep_a_lease_through_long_work` and
      `one_renewal_without_an_answer_costs_nothing_and_two_pause_the_work`.
  - [x] 6.3 Work a batch page by page and record each page
    - `BatchHost` and `BatchJob` in `crates/tokeira-edge/src/batch_engine/`; five targets
      at a time; counts and cursor in one write after the page; look-ups repeated until
      they answer.
    - _Requirements: 17.9–17.11, 17.13, 17.14, 17.20_
    - DONE. `a_batch_goes_on_from_its_last_finished_page`,
      `a_target_that_closed_before_its_page_was_recorded_is_left_alone`,
      `a_long_list_is_worked_once_in_its_order`, `a_query_is_read_page_by_page`,
      `a_batch_outwaits_visibility`, `a_batch_fails_on_a_query_that_visibility_refuses`,
      `a_page_is_recorded_once_through_lost_writes`, `a_batch_acts_in_the_name_of_the_server`
      and `a_batch_starts_fifty_attempts_a_second_and_runs_five_at_a_time`.
  - [x] 6.4 Continue the batches of a node that is gone, and delete old ones
    - `BatchHost::sweep`: abandoned batches every second, through the index of running
      ones by the time when any node may take them, and old batches every 10 minutes, in a
      loop of its own.
    - _Requirements: 17.7, 17.8, 17.18, 17.19_
    - DONE. `a_batch_whose_node_died_goes_on_elsewhere`,
      `finished_batches_delay_no_takeover`, `an_unreadable_batch_delays_no_takeover`,
      `a_batch_that_can_not_be_taken_over_is_tried_less_and_less_often`,
      `a_store_that_failed_delays_a_takeover_to_the_next_look`,
      `a_failed_look_shortens_no_wait`,
      `a_store_call_without_an_answer_holds_a_batch_up_for_seconds`,
      `a_look_without_an_answer_delays_a_stop_for_seconds`,
      `a_take_over_whose_answer_is_lost_is_made_again_at_once`,
      `a_slow_look_up_does_not_outlast_the_lease`,
      `a_page_that_outlasts_the_lease_stays_with_its_node`,
      `a_node_that_lost_a_batch_leaves_it_alone`,
      `a_node_leaves_a_later_batch_of_the_same_name_alone`,
      `a_large_request_outlives_its_node`,
      `a_finished_batch_is_deleted_after_the_retention`,
      `a_deleted_namespace_takes_its_batches_with_it` and
      `a_batch_without_a_namespace_is_deleted`.
  - [x] 6.5 Start, stop, describe and list from any node
    - _Requirements: 4.3, 4.4, 17.1–17.6_
    - DONE. `a_batch_is_visible_while_it_runs_and_its_job_id_is_taken`,
      `a_batch_is_stopped_from_any_node`, `a_start_without_an_answer_is_unavailable`,
      `property_pages_show_every_batch_once_in_order` and
      `a_list_refuses_a_token_it_did_not_give`.
  - [x] 6.6 Apply a target on the node that owns its workflow
    - `BatchDelivery.ApplyBatchTarget`, with a token purpose and handler slots of its own.
    - _Requirements: 17.12_
    - DONE. `a_batch_reaches_the_workflows_of_other_nodes`,
      `an_owner_refuses_a_node_that_does_not_work_the_batch`,
      `a_refused_credential_is_told_from_a_missing_owner`,
      `a_refused_credential_fails_its_targets_without_a_wait`,
      `a_batch_that_ends_waits_for_no_other_node`,
      `a_batch_outwaits_the_move_of_a_shard`,
      `an_attempt_waits_for_an_owner_and_the_store_until_its_deadline`,
      `a_target_without_a_reachable_owner_fails_alone`, `a_busy_owner_lets_calls_wait` and
      `answers_keep_their_meaning_across_nodes`.
  - [x] 6.7 Share one pace while the node is overloaded
    - `NodePace` in `batch_engine/pace.rs`, which follows `StartLimit::is_overloaded`.
    - _Requirements: 2.10, 17.15–17.17_
    - DONE. `batches_share_one_pace_until_the_node_recovers`,
      `batches_that_overload_a_node_without_starts_share_one_pace`,
      `one_batch_keeps_its_pace_on_an_overloaded_node`,
      `a_limit_in_shadow_mode_shares_the_pace_and_no_limit_does_not`,
      `waiting_for_the_shared_pace_costs_a_target_nothing`,
      `a_small_batch_finishes_beside_a_large_one` and
      `a_stop_ends_the_wait_for_the_shared_pace`.
  - [x] 6.8 Wait for a node that doesn't know the call
    - `BatchTargetError::UnknownCall`; a target that waits gives its place to the next.
    - _Requirements: 17.21_
    - DONE. `a_node_that_does_not_know_the_call_is_recognized`,
      `a_batch_outwaits_a_node_of_the_previous_release`,
      `a_target_leaves_a_node_of_the_previous_release_with_its_shard`,
      `a_node_that_batches_wait_for_is_logged_once`,
      `a_node_that_learned_the_call_but_refuses_the_key_is_not_waited_for`,
      `a_batch_that_ends_waits_for_no_upgrade` and
      `property_a_page_counts_whole_or_not_at_all`.
  - [x] 6.9 Follow a target without a run ID to its current run
    - `WorkflowService::with_batch_run`; a batch's reset and a client's share one function.
    - _Requirements: 5.10_
    - DONE. `a_batch_follows_a_workflow_to_its_new_run`,
      `a_batch_changes_the_activities_of_the_new_run`,
      `a_batch_resets_the_new_run`,
      `a_batch_reset_checks_its_point_on_the_new_run`,
      `a_batch_reset_by_build_id_keeps_to_the_run_of_its_point` and
      `a_batch_resets_and_deletes_a_closed_workflow`.
  - [x] 6.10 Merge a workflow's priority where it is changed
    - `PriorityPatch`, which the kernel merges into the state that the commit is fenced on.
    - _Requirements: 5.11_
    - DONE. `a_change_of_one_priority_field_keeps_another_made_meanwhile` and
      `property_workflow_priority_patch_keeps_the_other_fields`.
  - [x] 6.11 Repeat a call that the store failed within the attempt
    - `is_store_outage` in `crates/tokeira-storage/src/outage.rs`;
      `EdgeError::StoreUnavailable`.
    - _Requirements: 5.4, 5.9_
    - DONE. `an_attempt_waits_for_an_owner_and_the_store_until_its_deadline`,
      `answers_keep_their_meaning_across_nodes`,
      `a_store_that_doesnt_answer_is_unavailable` and
      `an_outage_is_a_database_that_failed_and_not_one_that_refused`.
  - [x] 6.12 Keep the run that a reset by build ID finds
    - `BatchJob::find_reset_run`; `BatchResetTarget::BuildId` carries `current_run_only`.
    - _Requirements: 5.8, 5.10_
    - DONE. `a_reset_by_build_id_stays_with_the_run_it_has_found`,
      `a_target_that_waits_for_an_upgrade_keeps_the_run_to_reset` and
      `a_reset_for_the_current_run_alone_needs_its_run_id`.
