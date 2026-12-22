# Implementation Plan

Worker config uses the same admission path as the time-skipping poll. Every task cites the
requirement it implements, and every design property has a required property-based
test task. Corpus checkpoints run the named suites on
`tokeira/conformance-v1.32.0` three times against `tokeirad` built with
`--features conformance`.

- [x] 1. Group A — time skipping
  - [x] 1.1 One refusal seam
    - Add `ProtoConversionError::Unimplemented(String)` and map it to
      `Status::unimplemented` in `proto_conversion_status`. Add the shared
      `TIME_SKIPPING_NOT_ENABLED` constant and `refuse_time_skipping`. Remove
      `time_skipping_requests_behavior` and `reject_behavioral_time_skipping`.
    - _Requirements: 1.5_
    - DONE. A present config returns the stock status and message, even when empty.
      `start_and_signal_with_start_refuse_empty_time_skipping_config` pins both.
  - [x] 1.2 Start and update-with-start
    - Refuse a present config last among the start translator's checks. Confirm that
      the multi-operation shaping returns the leg's `UNIMPLEMENTED` as the top-level
      code, with the update leg `ABORTED`.
    - _Requirements: 1.1, 1.2, 1.4_
    - DONE. The start keeps its status through search attributes and the multi-operation
      detail. `time_skipping_is_refused_before_start_or_signal_even_on_an_open_run`
      checks the outer status and both operations.
  - [x] 1.3 Signal-with-start
    - Move the refusal into the translator after the search-attribute, priority and
      link checks. Drop the runtime-deferred time-skipping refusal.
    - _Requirements: 1.3, 1.4_
    - DONE. The frontend refuses a config before signalling or starting a run.
      `time_skipping_is_refused_before_start_or_signal_even_on_an_open_run` covers
      both search attribute outcomes. `each_client_start_on_an_absent_id_is_refused`
      preserves client start admission.
  - [x] 1.4 Options update, reset, batch
    - Options: refuse after the priority fault. Reset: a first pass over the post-reset
      options operations before the existing loop. Batch: the options and reset arms,
      after the presence checks.
    - _Requirements: 3.1, 3.2, 3.3, 3.4_
    - DONE. Options check priority first. Reset checks every config before any merge.
      `time_skipping_reset_checks_reapply_before_all_configs_before_any_merge` and
      `batch_time_skipping_follows_namespace_and_precedes_target_checks` pin the order.
  - [x] 1.5 Partial-path merge fault
    - Extend `workflow_execution_options_change` so `merge_fault` carries the
      time-skipping partial-update text after the versioning faults. Update
      `request_validation_tests.rs` to move the six `time_skipping_config.*` paths
      from "accepted and unused" to refused.
    - _Requirements: 4.1, 4.2, 4.3, 4.4_
    - DONE. The merge refuses partial paths after the deprecated pair check.
      `update_workflow_execution_options_checks_in_v1_31_0_order`,
      `a_resets_options_operation_is_checked_as_history_checks_it` and
      `a_batchs_options_operation_reads_the_mask_as_the_call_does` cover the callers.
  - [x] 1.6 `PollWorkflowExecutionTimeSkipping`
    - Admit the poll before checking the execution and returning the refusal.
      Record the stock rejection in `FEATURE_MATRIX`.
    - _Requirements: 2.1, 2.2, 2.3, 2.4_
    - DONE. The poll checks namespace state before the execution.
      `time_skipping_poll_checks_namespace_then_execution_then_gate` checks the RPC.
      `time_skipping_poll_records_the_stock_rejection` checks the catalog.
  - [x] 1.7 Propagation stays empty
    - A serializer test that a started, child-initiated and options-updated event
      leave every time-skipping field at its default, and that describe leaves
      `time_skipping_info` absent.
    - _Requirements: 5.1, 5.2, 5.3_
    - DONE. `history_omits_time_skipping_state` checks all three events.
      `describe_omits_time_skipping_info` checks the extended description.
  - [x] 1.8 Property test: Property 1 — any present time-skipping config is refused at its place in order
    - Generated requests for the six calls with an optional config (empty or populated)
      and at most one earlier fault from that call's order.
    - Tag: `// Feature: v132-gated-surfaces, Property 1: any present time-skipping config is refused at its place in order`
    - _Requirements: 1.1–1.5, 3.1–3.4_
    - DONE. `time_skipping_refusal_respects_request_order` generates all six calls,
      including both options and reset batches.
  - [x] 1.9 Property test: Property 2 — admission precedes execution and the gate
    - Tag: `// Feature: v132-gated-surfaces, Property 2: admission precedes execution and the gate`
    - _Requirements: 2.1–2.3_
    - DONE. `time_skipping_poll_checks_namespace_then_execution_then_gate` varies
      the execution, namespace and fast-forward ID under both policy decisions.
  - [x] 1.10 Property test: Property 3 — partial time-skipping masks are refused after versioning faults
    - Tag: `// Feature: v132-gated-surfaces, Property 3: partial time-skipping masks are refused after versioning faults`
    - _Requirements: 4.1–4.4_
    - DONE. `time_skipping_partial_masks_follow_versioning_faults` generates masks
      from the options field table and checks the first merge fault.
  - [x] 1.11 Checkpoint: bar green; `TestTimeSkippingTestSuite/TestTimeSkipping_FeatureDisabled`
    passes, and the time-skipping Registry_Skips are recorded, three clean runs each of
    `TestTimeSkippingTestSuite`, `TestTimeSkippingFastForwardFunctionalSuite` and
    `TestTimeSkippingPropagationTestSuite`; Ledger rows added.
    - _Requirements: 11.1, 11.2, 11.5_
    - DONE. The bar passed. In three runs apiece, the disabled-feature test
      passed (1 / 0 / 0) and the fast-forward and propagation suites passed
      empty (0 / 0 / 0 each). The registry excludes 13, 10 and 12 tests
      respectively (Ledger rows 11.52, 12.58 and 13.59).
  - [x] 1.12 Decode older time-skipping settings on every admission path.
    - _Requirements: 1.1–1.7, 3.1–3.5_
    - DONE. Only `TimeSkippingConfig` has a generator mapping. Tests check
      both descriptors, all four layouts and raw gRPC refusals for outer
      and nested wire mismatches.
  - [x] 1.13 Property test: Property 7 — time-skipping wire compatibility.
    - _Requirements: 1.6, 1.7, 3.5_
    - DONE. Generated values and field sequences check encoding, length,
      merging, skipped fields at both levels and truncation against the
      wire contract.

- [x] 2. Group B — completion pagination, capabilities, worker config
  - DONE. The completion, namespace capability and worker config tests passed.
    Each of three corpus runs had two passes, no failures and six skips
    across the three suites.
  - [x] 2.1 Carry `paginated` from the edge to the runtime
    - Set it from `intermediate_page || page_number > 0` on the edge request.
    - _Requirements: 6.1, 6.4_
    - DONE. The translator marks an intermediate page or a positive page
      number for the runtime's read-only completion check.
  - [x] 2.2 Refuse after the kernel's validation, before commit
    - In the runtime's completion path, after the kernel accepts the completion,
      refuse a paginated one with a typed error and drop the transition. Map the error
      to `FAILED_PRECONDITION` with the namespace name in `crates/tokeira-edge/src/errors.rs`.
      In the edge, skip the `query_results` hand-over for a paginated completion.
    - _Requirements: 6.1, 6.2, 6.3, 6.5_
    - DONE. The kernel matches the stored started task and checks pause.
      The runtime returns the earlier versioning error or the typed pagination
      refusal without committing. Queries and update waiters stay pending.
  - [x] 2.3 Property test: Property 4 — paginated completions leave the run unchanged
    - Tag: `// Feature: v132-gated-surfaces, Property 4: paginated completions leave the run unchanged`
    - _Requirements: 6.1–6.5_
    - DONE. `completion_pages_preserve_started_task_and_query` generates both
      wire fields and checks refusal, stale tokens and a complete retry.
      `paginated_completion_never_commits` checks stored state, history and dispatch.
  - [x] 2.4 Completion size limit
    - Add `WORKFLOW_TASK_COMPLETION_SIZE_LIMIT_ERROR` with its citation and emit it;
      emit the kernel's blob and memo limits, `poller_autoscaling = true` and
      `supports_schedules = true`; pin every value in `capability_policy.rs`.
    - _Requirements: 7.1–7.6_
    - DONE. `capability_literals_match_policy_table` checks both disabled
      features, poller autoscaling, schedules and all three byte limits.
  - [x] 2.5 Worker config stock texts
    - Replace the two deferred stubs with the stock refusals. Move their matrix
      entries to this spec.
    - _Requirements: 8.1, 8.2, 8.3_
    - DONE. Both handlers return the disabled command's name before command validation.
      The compatibility matrix records these refusals under this spec.
  - [x] 2.6 Ledger and documentation
    - Keep every key of the Contract Policy table as a pinned behavioural constant
      owned by this spec; update `frontend.WorkerCommandsEnabled`'s treatment text
      and owner. Omit the completion page fields and command markers from
      `UNSUPPORTED_FIELDS.md`. Document the time-skipping poll, both
      `time_skipping_config` refusals and external storage references.
    - _Requirements: 11.3, 11.4_
    - DONE. The classification ledger pins every key without an override.
      The field list covers the checks before the poll refusal, the start and
      options refusals and external references. It omits the three handled fields.
  - [x] 2.7 Checkpoint: bar green; `TestWorkflowCompletionPaginationTestSuite/TestPaginationDisabledRejected`
    passes; the pagination and worker-command Registry_Skips are recorded; three clean
    runs each of `TestWorkflowCompletionPaginationTestSuite`, `TestWorkerCommandsTaskSuite`
    and `TestDispatchCancelToWorkerWithEagerActivity`; Ledger rows added.
    - _Requirements: 11.1, 11.2, 11.5_
    - DONE. The bar passed. In all three runs, `TestPaginationDisabledRejected`
      and `TestBufferLimits` passed (2 / 0 / 6). The fork registry cites a reason
      for each of nine pagination entries. Six tests skipped and three
      `TestBufferLimits` subtests never started. Seven worker command entries
      and one eager activity entry cite the disabled cancellation command.
      Neither suite ran a test (0 / 0 / 0 each). See Ledger rows 11.49–11.51.

- [x] 3. Group C — event-group markers and the external-storage cause
  - DONE. History reads returned the timer's markers and metadata and both
    reported failure causes (38 and 7). The storage tests passed for all
    three history formats.
  - [x] 3.1 Kernel marker type and envelope fields
    - `EventGroupMarker`, `HistoryEvent.event_group_markers` and
      `HistoryEvent.user_metadata` (appended last), and
      `WorkflowTaskCompletedRequest.command_annotations`. Every `HistoryEvent`
      literal in the workspace gains the field.
    - _Requirements: 9.4, 9.6, 9.7_
    - DONE. The event envelope holds ordered markers and optional metadata.
      Completions carry annotations by command index.
  - [x] 3.2 History-batch envelope version, written only when needed
    - Follow the umbrella's § Stored history across the delta specs.
      TKH3 carries markers and command metadata alongside child overrides,
      routing revisions and Nexus cancellation failures. TKHB and TKH2
      supply empty markers and no metadata. Use the same layout selection
      in `encode_history_events` and `reset_history_batches`.
    - Release note: the runs a rollback can no longer read (design § Data Models).
    - _Requirements: 9.6_
    - DONE. TKH3 holds batches that need either field. The TKH2 and TKHB
      fixtures pin the original layout. Reset measures both encodings.
  - [x] 3.3 Kernel attaches markers to the recording event
    - For the sixteen marker-bearing command kinds, put the command's markers and
      `user_metadata` on the first event it records; ignore them for every other kind.
    - _Requirements: 9.1, 9.2, 9.3, 9.7_
    - DONE. The first emission consumes the command's annotations before
      payload accounting. Protocol messages and later events receive none.
  - [x] 3.4 Edge in and out
    - The command translator collects markers and `user_metadata` per command index;
      the history serializer writes them for every event.
    - _Requirements: 9.4, 9.5_
    - DONE. Translation assigns indexes after protocol resolution. Forward
      and reverse history and worker polls use the same event serializer.
  - [x] 3.5 Property test: Property 5 — markers land on the recording event, unchanged
    - Tag: `// Feature: v132-gated-surfaces, Property 5: markers land on the recording event, unchanged`
    - _Requirements: 9.1–9.6_
    - DONE. `command_annotations_follow_the_recording_event` checks mixed
      commands, immediate cancellation, updates, closes and postcard round trips.
  - [x] 3.6 Property test: Property 6 — each batch is written in the oldest layout that holds it, and every layout reads
    - Generated batches with and without markers or metadata, plus the frozen fixtures.
    - Tag: `// Feature: v132-gated-surfaces, Property 6: each batch is written in the oldest layout that holds it, and every layout reads`
    - _Requirements: 9.6_
    - DONE. `history_uses_the_oldest_lossless_layout` checks the original
      bytes, version selection, round trips, older readers and reset boundaries.
  - [x] 3.7 Reported causes recorded verbatim
    - `WorkflowTaskFailedCause::Reported(i32)`, appended as the last variant; every
      cause number without a named variant maps to it and back; cause 36 keeps
      terminating the run.
    - _Requirements: 10.1, 10.2, 10.2a, 10.3_
    - DONE. Named causes keep their routes. `Reported` preserves other numbers
      in the event and hot state. Cause 36 terminates the run.
  - [x] 3.8 gRPC round trip
    - A start-timer command with a label marker reads back from
      `GetWorkflowExecutionHistory`, with its command's `user_metadata`; workflow tasks
      failed with causes 38 and 7 read back as 38 and 7.
    - _Requirements: 9.5, 10.2_
    - DONE. `grpc_roundtrip_command_annotations_and_failure_causes` covers the
      timer and both causes. `command_history_reaches_every_reader` also covers
      reverse history, worker polls, unknown causes and termination.
  - [x] 3.9 Checkpoint: bar green; three clean runs each of `TestTimeSkippingTestSuite`,
    `TestTimeSkippingFastForwardFunctionalSuite`, `TestTimeSkippingPropagationTestSuite`,
    `TestWorkflowCompletionPaginationTestSuite`, `TestWorkerCommandsTaskSuite` and
    `TestDispatchCancelToWorkerWithEagerActivity` stay at their Group A and Group B
    outcomes; Ledger rows confirmed.
    - _Requirements: 11.5_
    - DONE. Formatting, Clippy, `cargo check`, doctests and rustdoc passed.
      Nextest passed 5,914 tests and skipped 11. All six Ledger rows matched
      in three runs apiece. The time-skipping suites gave 1 / 0 / 0, 0 / 0 / 0
      and 0 / 0 / 0. Pagination gave 2 / 0 / 6 and neither worker command
      suite ran a test (0 / 0 / 0 each).

- [x] 4. Admit the poll, batch start and Update-with-Start
  - [x] 4.1 Authorize each method and check namespace state before handler validation.
    - _Requirements: 1.2, 2.1–2.3, 3.3_
    - DONE. Each handler uses the admitted namespace and caller. The composition
      keeps its own permission and namespace states when routed by the start.
  - [x] 4.2 Test the admission order for Properties 1 and 2. Exercise existing
    and unknown namespaces with denied and allowed callers.
    - _Requirements: 1.2, 1.4, 2.1–2.3, 3.3, 3.4_
    - DONE. `namespace_admission_precedes_malformed_requests` checks that a
      denial causes no namespace read and that allowed callers see namespace
      errors before request errors for all three calls and both batch variants.
  - [x] 4.3 Checkpoint. Check the edge build with `test-support` and verify the
    method table, admission tests and behavioural ledger.
    - _Requirements: 1.2, 2.1–2.3, 3.3_
    - DONE. The edge build, Clippy, documentation, method table tests,
      admission tests and `behavioural_ledger_matches_evidence` pass.

- [x] 5. Admit `FetchWorkerConfig` and `UpdateWorkerConfig` before the disabled
  command check.
  - _Requirements: 8.1, 8.2, 8.4, 8.5_
  - DONE. Both handlers authorize their own method and check the namespace.
    In-process gRPC and HTTP tests cover overlong names, denied callers,
    missing namespaces and the disabled command replies.

- [x] 6. Advertise the capabilities that Tokeira has
  - [x] 6.1 `workflow_pause` follows the pause gate
    - _Requirements: 7.6, 7.7_
    - DONE. `workflow_pause_capability_follows_the_gate_that_admits_pause` reads all three
      namespace answers and makes the pause call with the gate off and on.
      `capability_literals_match_policy_table` covers both values with each
      standalone-activities value.
  - [x] 6.2 `GetSystemInfo` answers as `1.32.0` does
    - Set the four flags, remove the matrix overlay, which changed nothing, and give
      `server_scaled_deployments` its owner in the feature matrix.
    - _Requirements: 7.8, 7.9_
    - DONE. `discovery_and_namespace_reads_via_grpc` compares every field.
      `capability_mappings_match_current_get_system_info_capabilities` checks that each
      flag but the Cloud Run one has one owner.
      `a_retry_receives_the_details_reported_with_the_failure` covers the heartbeat
      promise by token and by ID.

## Task Dependency Graph

```mermaid
graph TD
    A["1. Time skipping"] --> B["2. Completion pagination, capabilities, worker config"]
    B --> C["3. Event markers and reported causes"]
    A --> D["4. Admit the poll, batch start and Update-with-Start"]
    B --> E["5. Admit both worker config calls"]
    B --> F["6. Advertise the capabilities that Tokeira has"]
    D --> E
```
