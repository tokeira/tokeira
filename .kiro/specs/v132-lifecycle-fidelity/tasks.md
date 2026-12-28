# Implementation Plan

Phases A–D are Codex slices on `compat/temporal-1.32`, dispatched in order after this
spec is approved. Every task cites the requirement it implements; every design
property has a required property-based test task. Corpus checkpoints run the named
suites on `tokeira/conformance-v1.32.0` three times against `tokeirad` built with
`--features conformance`.

- [x] 1. Phase A — execution lineage and response fidelity
  - [x] 1.1 Runtime start results carry the chain head
    - `StartWorkflowResult` and `SignalWithStartResult` gain `first_execution_run_id`
      (and `start_request_id` on the rejected variant), read from the resolved run's
      state; edge DTOs and `EdgeError::WorkflowStartRejected` carry them.
    - _Requirements: 1.1, 1.2, 1.3, 1.6, 1.7_
  - [x] 1.2 Emit the chain head on the three proto paths
    - Start response, signal-with-start response, and `workflow_already_started_status`
      (also `start_request_id`); multi-operation start leg reuses the DTO.
    - _Requirements: 1.1, 1.2, 1.3, 1.4, 1.5, 1.6_
  - [x] 1.3 Property test: Property 1 — chain head propagates to every start-path outcome
    - Generated lineages (retry, cron, continue-as-new, reset) and start requests;
      reference model = event 1 of the resolved run.
    - Tag: `// Feature: v132-lifecycle-fidelity, Property 1: chain head propagates to every start-path outcome`
    - _Requirements: 1.1–1.6_
  - [x] 1.4 Continue-as-new backoff envelope
    - `WorkflowCommand::ContinueAsNewWithBackoff` wraps `ContinueAsNew` when the
      command carries a backoff; edge sends it; kernel preserves the backoff in the
      close event; runtime calls the pure `continue_as_new_successor_backoff` when
      constructing the successor delay.
    - _Requirements: 2.1, 2.2, 2.3, 2.4_
  - [x] 1.5 Property test: Property 2 — continue-as-new backoff arithmetic
    - Tag: `// Feature: v132-lifecycle-fidelity, Property 2: continue-as-new backoff arithmetic`
    - _Requirements: 2.1, 2.2, 2.3_
  - [x] 1.6 Total-updates limit at admission
    - Distinct-update counter per run against the `history.maxTotalUpdates` consult
      site; exact message; retried requests do not count; multi-operation error shape.
    - _Requirements: 3.1, 3.2, 3.6_
  - [x] 1.7 Update-with-start retry-once and start legs
    - Re-execute once on a closing abort with no started run; `ABORTED` on the second;
      running leg `started = false`, `status = RUNNING`, Started_Event_Ref_Link, no
      chain head; an already-completed update answered unchanged with no links.
    - _Requirements: 1.8, 3.3, 3.4, 3.5, 3.7_
  - [x] 1.8 Property tests: Property 3, Property 4, Property 5
    - Tags: `// Feature: v132-lifecycle-fidelity, Property 3: total-updates limit at admission`,
      `… Property 4: update-with-start re-executes once on a closing abort`,
      `… Property 5: running-workflow start leg`
    - _Requirements: 1.8, 3.1–3.7_
  - [x] 1.9 Link constructors and response links
    - `started_event_ref_link`, `request_id_ref_link`; update response link by
      outcome; signal and signal-with-start links; query link stays unset.
    - _Requirements: 4.1, 4.2, 4.3, 5.1, 5.2, 5.3_
  - [x] 1.10 Request links onto produced events
    - Start, signal, cancel-requested, terminated events carry the request's `links`.
    - _Requirements: 5.4_
  - [x] 1.11 Signal request-id infos behind the backlinks override
    - Runtime records signal request ids (buffered → event id at a flush) only while
      `history.enableCHASMSignalBacklinks` is on; reset rebuilds them; the bridge
      wires the key; ledger amended (task 5.2).
    - _Requirements: 5.5, 5.6, 5.7_
  - [x] 1.12 Property tests: Property 6, Property 7, Property 8, Property 9
    - Tags: `… Property 6: update response link by outcome`, `… Property 7: signal links are unconditional and idempotent`,
      `… Property 8: request links land on the produced event`, `… Property 9: signal request-id infos follow the override`
    - _Requirements: 4.1, 4.2, 5.1–5.7_
  - [x] 1.13 Nil-map omission and predicate alignment
    - `is_temporal_nil_payload` per `isNilPayload`; `None` for empty filtered maps on
      the start, continue-as-new and child-start events; describe always carries
      both messages with nil entries dropped.
    - _Requirements: 6.1, 6.2, 6.3, 6.4, 6.5, 6.6_
  - [x] 1.14 Property test: Property 10 — nil-map omission
    - Tag: `… Property 10: nil-map omission`
    - _Requirements: 6.1–6.6_
  - [x] 1.15 Update callbacks precondition
    - Exact `INVALID_ARGUMENT` message as the update's last check; callbacks otherwise
      ignored; reassign the SDK dedup leaf to D5 in the findings owner table.
    - _Requirements: 7.1, 7.2, 7.3, 7.4_
  - [x] 1.16 Eager dispatch guards
    - Remove the per-response cap; paused-workflow and versioned-routing guards;
      retry policy on the inline task.
    - _Requirements: 8.1, 8.2, 8.3_
  - [x] 1.17 Status truncation
    - UTF-8-safe truncation at 4000 bytes with the `"... <truncated>"` suffix, in
      `grpc-message` and in the status `grpc-status-details-bin` carries.
    - _Requirements: 9.1, 9.2_
  - [x] 1.18 Property tests: Property 11, Property 12, Property 20
    - Tags: `… Property 11: callback precondition`, `… Property 12: status message truncation`,
      `… Property 20: eager dispatch guards`
    - _Requirements: 7.1, 7.2, 7.4, 9.1, 9.2, 8.1–8.3_
  - [x] 1.19 Checkpoint: bar green; corpus `TestWorkflowTestSuite`,
    `TestContinueAsNewTestSuite`, `TestUpdateWithStartSuite`,
    `TestUpdateWorkflowSdkSuite` (minus the D5 leaf), `TestNilSearchAttributeSuite`,
    and the D6 leaves of `TestLinksTestSuite` clean three times; Ledger rows updated.
    - _Requirements: 18.4_
  - [x] 1.20 Update-with-start returns only a completed update and refuses in order
    - The ladder returns an update's stored outcome only where the run recorded its
      completion, and uses any other known update only on a running run, so a
      closed run's call goes to the start. Every call that goes to the start checks
      the start, its pinned version, the in-flight payload limit and the callbacks
      refusal before the ID policies; a closed run started by the start's request
      id answers `MultiOperationError::StartDeduped`, which the edge returns as the
      start leg's `UNAVAILABLE`.
    - _Requirements: 3.7, 3.8, 3.9, 3.10, 7.4_
  - [x] 1.21 The worker's update request is the request as sent
    - The edge builds one `AdmittedUpdateRequest` from the update on both update
      paths, the registry keeps it with the update, and `update_message` builds every
      worker message from it: identity, header, name, arguments, `request_id`,
      callbacks and links.
    - _Requirements: 19.1, 19.2, 19.3, 19.5_
  - [x] 1.22 Property tests: Property 21, Property 22, Property 23
    - Tags: `… Property 21: a closed run answers only an update it completed`,
      `… Property 22: refusal order where a call goes to the start`,
      `… Property 23: the worker's update request is the request history records`
    - _Requirements: 3.7–3.10, 7.4, 19.1–19.4_
  - [x] 1.23 Update events record the admitted request and the worker's meta
    - `WorkflowExecutionUpdateAcceptedV2`, `WorkflowExecutionUpdateAdmittedV2` and
      `WorkflowExecutionUpdateCompletedV3` are appended to `HistoryEventKind` and are
      the forms every writer uses; the earlier update variants are read only. The
      acceptance command carries the request and the completion the worker's
      identity; the kernel writes no request for an update an admitted event
      carries and refuses an acceptance without a request for any other update; a
      reset reapplies requests whole; the serializer renders the request,
      the accepted event's links and the completed meta; the buffered size counts
      the admitted request.
    - _Requirements: 20.1–20.11_
  - [x] 1.24 Property tests: Property 24, Property 25
    - Tags: `… Property 24: update events record what v1.32.0 records`,
      `… Property 25: update event forms`
    - _Requirements: 20.1, 20.2, 20.5, 20.6, 20.8, 20.11_
  - [x] 1.25 Starts are deduplicated against every request id the run records
    - The kernel attaches an update's request id to the run when it writes, replays
      or reapplies the event that carries the request. `resolve_conflict` reads the
      run's recorded ids, signals' excepted, before any policy; a plain start answers
      `started = false` with the run's status and the request-id link for an id that
      did not start the run, and update-with-start's start is deduplicated the same
      way.
    - DONE 2026-12-10. `update_events_record_the_request_and_the_workers_meta` and
      `a_reapplied_update_attaches_its_request_id` pin the attached ids and their
      replay; `start_deduplication_reads_every_recorded_request_id` pins the lookup;
      `a_start_is_deduplicated_against_an_attached_request_id` pins start and
      update-with-start on a running and a closed run;
      `start_reusing_an_attached_request_id_is_answered_from_the_run` pins the
      response.
    - _Requirements: 3.10, 20.10, 21.1, 21.2, 21.3_
  - [x] 1.26 A worker's update response must name its update
    - `UpdateProtocolBody::Completed` carries the response's `meta.update_id`; the
      kernel fails the workflow task for a response without `meta`, with an empty id
      or with another update's id, after the update's state check.
    - DONE 2026-12-10. `a_response_must_name_its_update` and
      `a_responses_state_is_checked_before_its_meta` pin the texts and the order.
    - _Requirements: 20.5, 20.12_
  - [x] 1.27 The total update limit comes before a requestless acceptance's not-found
    - DONE 2026-12-10.
      `a_requestless_acceptance_meets_the_total_limit_before_not_found` pins the
      answer at the limit and one under it.
    - _Requirements: 20.11_
  - [x] 1.28 Reserved per-namespace queues are refused on the activity surfaces
    - The kernel fails a workflow task that schedules an activity on a reserved
      queue, ahead of its other attribute checks and the duplicate id, and refuses
      an options update that leaves an activity on one; the edge refuses a
      standalone activity start on one.
    - DONE. `an_activity_on_a_reserved_per_namespace_queue_fails_the_task`,
      `update_activity_options_refuses_a_reserved_queue` and
      `a_standalone_activity_on_a_reserved_queue_is_refused` pin the texts, the
      order and the parent exemption.
    - _Requirements: 22.1, 22.2, 22.3, 22.4_
  - [x] 1.29 A response without an outcome fails the workflow task
    - The edge passes a response with no outcome to the run, which fails the
      workflow task after the update's state and meta checks.
    - DONE. `a_response_without_an_outcome_fails_the_task_after_its_meta` pins the
      text and the order; the update-request property decodes the response.
    - _Requirements: 20.12_
  - [x] 1.30 Start deduplication follows the recorded entry's event type
    - DONE. `start_deduplication_reads_every_recorded_request_id` (Property 26)
      covers an update that replaced the start's entry and a signal that did.
    - _Requirements: 21.1, 21.2_
  - [x] 1.31 Resource-exhausted cause and scope headers
    - For a typed refusal the server sends the Go API's short `String()` values
      as headers ahead of the status, for example `ConcurrentLimit` and `Namespace`
      (`common/rpc/interceptor/frontend_service_error.go:40-50 @ v1.32.0` and
      `enums/v1/failed_cause.pb.go:566-596,644-656` in `go.temporal.io/api` v1.63.5).
    - DONE. `concurrent_limit_status_carries_its_cause_and_scope`,
      `cause_and_scope_are_headers_and_the_status_is_in_the_trailers` and
      `other_answers_and_calls_are_left_alone` pin the names, the frames and the
      answers left alone.
    - _Requirements: 23.1, 23.2, 23.3_
  - [x] 1.32 A task poll waits afresh after a discarded task
    - The runtime's workflow and activity poll loops ask the edge for a new wait
      after a stale task; the edge draws a new cut and bounds it by the caller's
      deadline.
    - DONE. `a_poll_waits_afresh_after_a_discarded_task` pins the wait.
    - _Requirements: 24.1_

- [x] 2. Phase B — workflow pause gate and validation order
  - [x] 2.1 Gate and validation order
    - Pause gate (production `false`) consulted first by pause, after the interceptor
      chain; bridge wires `frontend.WorkflowPauseEnabled`; length checks in the
      documented order for pause and unpause before the workflow resolves.
    - _Requirements: 10.1, 10.2, 10.3, 10.4_
  - [x] 2.2 Property test: Property 13 — pause gate and validation order
    - Tag: `… Property 13: pause gate and validation order`
    - _Requirements: 10.1–10.4_

- [x] 3. Phase C — schedules
  - [x] 3.1 Manual actions and paused reconciliation
    - `manual` flag through due and buffered actions; gates and decrement bypassed;
      reconcile every schedule; inclusive backfill start.
    - DONE. The runtime marks triggers and backfills as manual and retains
      `BufferedAction::manual` across overlap waits.
      `a_paused_schedule_releases_only_manual_buffered_actions`,
      `a_buffered_manual_action_keeps_its_flag` and
      `a_backfill_range_includes_its_start` pin the release and the inclusive start.
    - _Requirements: 12.1, 12.2, 12.3, 12.4, 12.5_
  - [x] 3.2 Property test: Property 15 — manual schedule actions bypass gates
    - Tag: `… Property 15: manual schedule actions bypass gates`
    - DONE 2026-12-12. `prop_manual_schedule_actions_bypass_gates` in
      `crates/tokeira-runtime/src/schedule.rs`, 32 cases over pause, limit, catchup
      window, age and action count, with reconciliation on the paused schedule.
    - _Requirements: 12.1–12.5_
  - [x] 3.3 Validation order and list caps
    - Request-id length first; create requires a request id; payload size before the
      memo rejection using the `limit.blobSize.*` consult sites (verified `Wired`,
      task 5.3); duration validation with exact messages; list caps of 5.
    - DONE. `validate_update_action` and `validate_update_after_action` check
      the action and spec. `validate_update_payload` checks size and memo.
      `validate_patch_schedule_request` checks patches and
      `list_schedules_response_to_proto` caps both lists in
      `crates/tokeira-edge/src/translate/schedule.rs`.
      `an_invalid_interval_or_phase_duration_is_refused_with_the_field_named`,
      `an_update_without_a_start_action_fails_the_size_check` and
      `a_patch_is_checked_in_v1_32_0_order` pin the texts.
    - _Requirements: 13.1, 13.2, 13.3, 13.4, 13.5, 13.8_
  - [x] 3.4 Property test: Property 16 — schedule list caps and validation order
    - Tag: `… Property 16: schedule list caps and validation order`
    - DONE 2026-12-12. `prop_schedule_list_caps_and_validation_order` in
      `crates/tokeira-edge/src/translate/schedule.rs`, over list lengths and every
      combination of update and create faults.
    - _Requirements: 13.1–13.8_
  - [x] 3.5 Schedule-id operators and schedule search attributes in the filter
    - DONE 2026-12-12. `compile_schedule_filter` and `ScheduleFilterTarget` in
      `crates/tokeira-projection/src/filter.rs`; `ScheduleStore::list` and
      `count_schedules` in `crates/tokeira-runtime/src/schedule.rs` fill the live
      values. `schedule_filter_reads_live_schedule_attributes_and_refuses_unknown_operators`,
      `schedule_attributes_filter_on_live_values` and
      `or_binds_looser_than_and_in_a_schedule_query` pin the operators, the live
      values and the refusals.
    - _Requirements: 14.1, 14.2, 14.3_
  - [x] 3.6 Property test: Property 17 — schedule-id filter algebra
    - Tag: `… Property 17: schedule-id filter algebra`
    - DONE 2026-12-12. `prop_schedule_id_filter_algebra` in
      `crates/tokeira-runtime/src/schedule.rs`, over schedule-ID sets and nested
      `AND`/`OR` queries of the eight operators, through list and count.
    - _Requirements: 14.1–14.3_
  - [x] 3.7 Describe fidelity
    - Pause-on-failure on `FAILED`/`TIMED_OUT` with the V1 note (verify the CHASM
      note against the CHASM leaves); resolved catchup window; `state_size_bytes`;
      successor tracking for continue-as-new and reset runs.
    - DONE 2026-12-12. `pause_on_failure_note`, `load_chain_latest_run` and
      `resolve_catchup_window` in `crates/tokeira-runtime/src/schedule.rs`;
      `schedule_state_size_bytes` in `crates/tokeira-edge/src/translate/schedule.rs`,
      since replaced by a size of 0 (28.1). The CHASM leaves assert only the pause, so the V1 note stands. A released
      buffered action is no longer measured against the catchup window
      (Requirement 12.6).
      `a_continued_as_new_chain_is_tracked_to_its_last_run`,
      `a_terminated_run_does_not_pause_the_schedule`,
      `a_run_that_cannot_be_loaded_leaves_without_pausing`,
      `a_released_buffered_action_is_not_measured_against_the_catchup_window`,
      `describe_reports_the_resolved_catchup_window` and
      `describe_reports_a_positive_deterministic_state_size` pin them. No test drives a
      reset run; it follows by the same chain check.
    - _Requirements: 12.6, 15.1, 15.2, 15.3, 15.4, 15.5_
  - [x] 3.8 Property test: Property 18 — schedule describe resolution
    - Tag: `… Property 18: schedule describe resolution`
    - DONE 2026-12-12. `prop_schedule_describe_resolution` in
      `crates/tokeira-runtime/src/schedule.rs` covers the window and the pause rule;
      `describe_reports_a_positive_deterministic_state_size` covers the state size.
    - _Requirements: 15.1, 15.3, 15.4_
  - [x] 3.10 The schedule workflow-ID checks
    - Create checks `temporal-sys-scheduler:` plus the schedule ID; create and update
      check the start action's workflow ID with `-2009-11-10T23:00:00Z` appended, then
      its type, task queue, timeouts, cron schedule and ID reuse policy.
    - DONE 2026-12-12. `validate_create_schedule_request` and the start-action checks
      in `crates/tokeira-edge/src/translate/schedule.rs`;
      `create_refuses_a_schedule_id_whose_scheduler_workflow_id_is_too_long`,
      `the_start_action_workflow_id_is_checked_with_a_start_time_appended`,
      `an_empty_start_action_workflow_id_passes_the_check` and
      `the_start_action_checks_follow_the_workflow_id_in_v1_32_0_order` pin the
      limits, the texts and the order.
    - _Requirements: 13.6, 13.7, 13.8_
  - [x] 3.11 Reserved names, live running workflows and wildcard calendar fields
    - DONE 2026-12-12. `compile_schedule_filter` in
      `crates/tokeira-projection/src/filter.rs` refuses reserved names and
      `ScheduleCountError::InvalidQuery` carries the text to the edge;
      `schedule_filter_refuses_reserved_names_as_v1_32_0_does` pins the names, the
      text and the malformed-first order. `schedule_running_workflows` in
      `crates/tokeira-edge/src/workflow_service.rs` filters describe's running
      workflows live; `describe_drops_a_scheduled_run_once_its_chain_has_closed`
      pins the rule. `compile_calendar_spec` in
      `crates/tokeira-edge/src/translate/schedule.rs` spans `*` over the whole field;
      `a_wildcard_time_field_spans_its_whole_range` pins it. `check_schedule_query`
      in `crates/tokeira-edge/src/workflow_service.rs` refuses a name the
      namespace's registry does not resolve, before the reserved check, for list and
      count alike; `namespace`, `notes`, `paused` and `schedule_id` are read as
      search attributes, so they meet the same refusal. `schedule_query_names_resolve_before_reservation_as_v1_32_0_does`
      pins the text, the dropped spellings, a registered custom attribute and the
      order against reserved names and malformed predicates.
    - _Requirements: 14.4, 14.5, 15.6, 15.7_
  - [x] 3.12 Remove a schedule after its idle retention
    - DONE 2026-12-12. `ScheduleStore::remove_expired`, `schedule_last_event` and
      `SCHEDULE_RETENTION` in `crates/tokeira-runtime/src/schedule.rs`, called by
      `evaluate_all_schedules` after each tick's actions.
      `an_exhausted_schedule_expires_seven_days_after_its_last_action`,
      `used_up_limited_actions_expire_seven_days_after_the_last_action`,
      `a_schedule_that_can_still_fire_or_is_paused_never_expires`,
      `an_update_before_the_expiration_moves_it`,
      `a_backfilled_action_is_a_fresh_last_event`,
      `a_passed_calendar_date_expires_seven_days_later` and
      `the_engine_removes_a_loaded_schedule_on_its_first_tick_past_the_expiration` pin
      the rule. Task 26.2 pins a spec with no time before 2100.
    - _Requirements: 15.8_
  - [x] 3.13 Set a schedule's update time only on an update
    - DONE. Only a full update sets `ScheduleInfo::update_time`.
      Describe omits the field until that update applies.
      `an_action_leaves_the_update_time_alone`, `update_sets_update_time`,
      `create_initializes_info`, `describe_reports_an_update_time_only_after_an_update`
      and the scheduled retry-defaults tests pin it.
    - _Requirements: 15.9_
  - [x] 3.9 Checkpoint: bar green; `TestScheduleV1`, `TestScheduleCHASM`,
    `TestScheduleCountsVisibility`, `TestScheduleNextActionTimeVisibility`,
    `TestScheduleManyCalendars`, `TestScheduleFarFutureActionTimes` clean or classified
    three times; Ledger rows.
    - _Requirements: 18.4_
    - DONE: the bar passed on Linux at engine `022d2f3a` (rustfmt check, `cargo lint`
      with no warnings, `cargo check --workspace`, nextest 5,652 passed and 11 skipped,
      doctests, rustdoc with `-D warnings`). Three fresh-process runs each, with the
      same counts every time and no failure: `TestScheduleV1` 45 / 0 / 1 and
      `TestScheduleCHASM` 58 / 0 / 10, their skips and unstarted leaves being v1.32.0's
      own skips and the fork's registry exclusions; the four single-test suites
      1 / 0 / 0 each. Ledger rows under "Schedules checkpoint" in
      `docs/readiness/conformance.md`.
    - The [query converter checkpoint](../../../docs/readiness/conformance.md#query-converter-after-the-merge-of-main)
      ran `TestScheduleCountsVisibility` and `TestScheduleNextActionTimeVisibility`
      once each on `52a5b45e` with fork `af21f04b`. Each gave 1 / 0 / 0.

- [x] 4. Phase D — reset
  - [x] 4.1 `reset_run_id` on extended info; deprecated override fields on describe
    - _Requirements: 16.1, 16.5_
    - DONE: `WorkflowExecutionDescription.reset_run_id`, filled by the engine's describe
      and emitted on `WorkflowExtendedInfo`; `described_versioning_override` backfills
      `behavior` (pinned and auto-upgrade) and `pinned_version` on the describe path.
      Tests: `describe_names_the_reset_run` and the strengthened
      `versioning_info_projection_fidelity` in `crates/tokeira-edge/src/grpc/translate.rs`.
  - [x] 4.2 Chain reapply and missing-current tolerance
    - Walk the continue-as-new chain from the base successor; stop at a deleted run;
      new run becomes current.
    - _Requirements: 16.2, 16.3_
    - DONE: the reset's chain walk stops at a run that loads absent; the missing current
      run was already tolerated. No kernel or storage change. Covered by Property 19.
  - [x] 4.3 Batch reset carries post-reset operations
    - _Requirements: 16.4_
    - DONE: `BatchOperationParams::Reset.post_reset_updates`, translated by the shared
      `post_reset_updates` and checked per workflow by the shared
      `reset_run`. Tests: `batch_reset_carries_post_reset_operations`
      (`crates/tokeira-edge/src/translate/batch.rs`) and
      `run_batch_operation_dispatches_delete_and_reset`
      (`crates/tokeira-edge/tests/batch_operations.rs`).
  - [x] 4.6 Batch reset: per-workflow refusal, reapply settings, request id; describe
    `versioning_info.version`
    - _Requirements: 16.4, 16.5, 16.6, 16.7_
    - DONE: a refused post-reset operation is kept as `Err(message)` in
      `post_reset_updates` and fails each workflow's reset; the batch carries
      `reapply_exclude_signal` and `reapply_exclude_update` through the shared
      `reset_reapply_exclusions`; each reset runs with `deterministic_request_id`'s id;
      describe backfills `versioning_info.version` from `deployment_version`. Tests:
      `batch_reset_carries_post_reset_operations` and
      `batch_reset_forwards_reapply_settings`
      (`crates/tokeira-edge/src/translate/batch.rs`);
      `batch_reset_fails_each_workflow_on_a_refused_post_reset_operation`,
      `deterministic_request_id_matches_the_batcher` and
      `run_batch_operation_dispatches_delete_and_reset`
      (`crates/tokeira-edge/tests/batch_operations.rs`); the strengthened
      `versioning_info_projection_fidelity`
      (`crates/tokeira-edge/src/grpc/translate.rs`).
  - [x] 4.7 Unknown reset reapply types
    - Every reset with an unknown reapply type is refused with `INTERNAL` before its
      post-reset operations are checked.
    - DONE. `reset_refuses_unknown_reapply_type_without_post_operations`,
      `time_skipping_reset_checks_reapply_before_all_configs_before_any_merge`,
      `batch_reset_defers_unknown_reapply_type_to_each_reset` and
      `batch_reset_fails_each_workflow_on_an_unknown_reapply_type`.
    - _Requirements: 16.8_
  - [x] 4.8 Reapply of Nexus operation events
    - Match each event to a pending operation, keep its original time in the operation,
      and honour the `NEXUS` exclusion on direct and batch resets.
    - _Requirements: 16.6, 16.9_
    - DONE: `reapply_nexus_event` and `accept_nexus_start`
      (`crates/tokeira-kernel/src/kernel.rs`), `collect_reset_reapply`
      (`crates/tokeira-runtime/src/lane.rs`) and `ResetReapplyExclusions`. Tests: the
      `reset_*nexus*` tests in `crates/tokeira-kernel/tests/golden_tests.rs`,
      `only_the_nexus_exclusion_drops_what_a_handler_did`, the `ResetCaller` tests in
      `crates/tokeira-runtime/tests/runtime_nexus.rs` and
      `batch_reset_forwards_reapply_settings`, which also checks the direct reset.
  - [x] 4.9 Principal of reapplied events
    - _Requirements: 16.10_
    - DONE: a reapplied event takes the reset request's principal. Tests:
      `reset_stamps_its_own_principal_on_every_reapplied_kind`,
      `reset_orders_complete_suffix_and_stamps_the_resetter` and
      `reset_attributes_only_the_events_it_writes_to_the_resetter`.
  - [x] 4.10 Property test: Property 31 — reapplied Nexus events follow their operation
    - _Requirements: 16.9_
    - DONE: `reset_matches_nexus_event_fold`, 100 cases, in
      `crates/tokeira-kernel/tests/golden_tests.rs`.
  - [x] 4.4 Property test: Property 19 — reset linkage and chain reapply
    - Tag: `… Property 19: reset linkage and chain reapply`
    - _Requirements: 16.1–16.3_
    - DONE: `reset_links_the_base_and_reapplies_the_surviving_chain`, 32 cases over
      chains of one to four runs, in
      `crates/tokeira-runtime/src/runtime/lifecycle_fidelity_tests.rs`; it fails with
      the walk's former refusal at a deleted run.
  - [x] 4.5 Checkpoint: bar green; `TestResetWorkflowTestSuite`,
    `TestWorkflowResetTestSuite` (minus the metric leaf) clean three times; Ledger rows.
    - _Requirements: 18.4_
    - DONE: the bar passed on Linux at engine `21de7d22` (rustfmt check, `cargo lint`
      with no warnings, `cargo check --workspace`, nextest 5,573 passed and 11 skipped,
      doctests, rustdoc with `-D warnings`). Three fresh-process runs each:
      `TestResetWorkflowTestSuite` 17 / 0 / 0, clean; `TestWorkflowResetTestSuite`
      11 / 1 / 0, the one failure being the metric leaf
      `TestRepeatedResets_FailedWorkflowDoesNotDoubleCountFailedMetric`, whose registry
      skip is task 5.1; `TestWorkflowResetWithChildTestSuite` 3 / 0 / 6, unchanged;
      `TestWorkflowAPIBatchResetClientTestSuite` 0 / 3 / 0, unchanged, its failures
      owned by `v132-batch-operations-and-workers`. Ledger rows under "Reset checkpoint"
      in `docs/readiness/conformance.md`.

- [x] 5. Phase E — registry, ledger, kept-clean suites
  - DONE. All 43 suites gave identical outcomes in three runs on `6ef121a6`
    with fork `af21f04b`. The eight schedule suites matched those outcomes
    again on `c4d6602c` with the same fork.
  - [x] 5.1 Registry skips, each with its cited reason: the in-process metric leaf,
    and the pause tests outside this campaign
    - _Requirements: 18.1, 11.3_
    - DONE: `tests/testcore/tokeira_conformance_skip.go` on the fork branch
      `tokeira/conformance-v1.32.0` names each test Requirement 11.2 lists — the 17
      `TestPauseWorkflowExecutionSuite` tests new in `1.32.0`,
      `TestScheduleV1WorkflowPauseInteraction` and
      `TestScheduleCHASMWorkflowPauseInteraction` — each citing Requirement 11 with its
      `1.32.0` test line, and `TestWorkflowResetTestSuite/
      TestRepeatedResets_FailedWorkflowDoesNotDoubleCountFailedMetric`, citing the
      in-process metric capture (`tests/workflow_reset_test.go:181-199`) and
      Requirement 18.1. One run of `TestWorkflowResetTestSuite` against the query
      converter checkpoint's server: 11 pass, none fails, and the metric leaf never
      starts. Recorded under "Query converter checkpoint" in
      `docs/readiness/conformance.md`.
  - [x] 5.2 Ledger amendments: `frontend.WorkflowPauseEnabled` and
    `history.enableCHASMSignalBacklinks` to conformance-only overrides, `Wired`,
    D6 owner, `v1.32.0` evidence; `check-temporal` clean.
    - _Requirements: 18.2_
  - [x] 5.3 Verify `limit.blobSize.error` / `limit.blobSize.warn` are `Wired`; wire them
    if not, with a ledger amendment.
    - DONE 2026-12-12. Both rows are `wired` in
      `docs/conformance/v1.32.0/temporal-configuration.md`; the edge consults them
      through `blob_size_limit_error` and `blob_size_limit_warn` in
      `crates/tokeira-edge/src/grpc/payload_limits.rs`, which the schedule size checks
      use. No ledger amendment.
    - _Requirements: 18.3_
  - [x] 5.4 Re-run `TestWorkflowTypeEncodingSuite`, `TestPrematureEosTestSuite`,
    `TestRelayTaskTestSuite`, and `TestHttpApiTestSuite` (with the fork's synchronized
    read); confirm the HTTP metric bridge emits a namespace-tagged sample; record the
    header leaf as `expected-until-flip`.
    - _Requirements: 17.1, 17.2, 17.3_
    - DONE. In each of three runs on server `6ef121a6` and fork `af21f04b`,
      the first three suites passed 16, 1 and 1 terminal tests. HTTP passed
      nine, including all four basics cases with the synchronized history read.
      Each asserts an `HTTPServiceRequests` sample of one for
      `StartWorkflowExecution` tagged with its namespace
      (`tests/http_api_test.go:90-114 @ v1.32.0`). Only `TestHTTPAPIHeaders`
      failed, `expected-until-flip` while the server advertises `1.31.0`.
  - [x] 5.5 Checkpoint: bar green; all D6 Ledger rows clean or classified.
    - _Requirements: 18.4_
    - DONE. The full bar passed on `baea7576` (5,847 nextest passes) and
      `c4d6602c` (5,852), with 11 skips each.
      The [lifecycle and batch checkpoint](../../../docs/readiness/conformance.md#lifecycle-and-batch-checkpoint)
      records all three runs and the registry exclusions. The header, five
      paused-path failures and the Nexus system endpoint account for every
      failure in the lifecycle rows. The endpoint failure interrupts 11 tests.

- [x] 6. Worker reply authorization and task tokens
  - DONE. Admission checks cover all nine reply types. The worker reply
    suites gave the same results in all three runs.
  - [x] 6.1 Add a token step to worker preflight
    - Check namespace name length before authentication and authorization on every
      request. For a named reply, decode after authorization and before lookup.
      Decode first for an omitted name and use token backfill. Return the decoded
      token with the admitted context. Cover both activity token kinds, workflow,
      query and Nexus tokens.
    - _Requirements: 25.1, 25.2, 25.3_
    - DONE. `namespace_length_precedes_authentication_and_authorization` and
      `overlong_namespace_precedes_nexus_authorization` cover the byte limit.
      `worker_reply_skips_decoder_on_denial_or_excessive_name_length` and
      `worker_reply_admission_order` pin the decoder's position and token backfill.
  - [x] 6.2 Admit each reply once
    - Pass one request-local admission through the seven activity, workflow and
      query gRPC paths. Bind context, effective namespace, decoded token and
      checked provenance to the original bytes and action. Keep public methods
      taking headers as wrappers for direct callers. Apply the same preflight
      order to both Nexus replies.
    - _Requirements: 25.1, 25.2, 25.3, 25.5_
    - DONE. `direct_and_forwarded_replies_require_their_own_admission` and
      `nexus_operation_token_follows_decoding_and_precedes_task_field_checks`
      cover direct callers, forwarded requests and Nexus validation.
  - [x] 6.3 Reuse admission for routing and oversized replies
    - Reuse the decision for owner selection and local fallback. Keep the remote
      owner's independent check. Convert an oversized heartbeat, completion or
      cancellation only after admitting the original API.
    - _Requirements: 25.4, 25.5_
    - DONE. `workflow_reply_local_fallback_reuses_admission`,
      `property_9_query_update_and_reply_routing` and
      `oversized_activity_replies_keep_the_original_api` count decisions on
      local, forwarded and converted replies.
  - [x] 6.4 Property test for Property 27 — worker reply admission order
    - Generate all nine reply types with an authorizer that counts, records the
      API and allows or denies. Check the first error and calls per node across
      routing, fallback and oversized replies.
    - _Requirements: 25.1–25.5_
    - DONE. `worker_reply_admission_order` checks the first error, API and
      authorization count for all nine replies with both policy outcomes.
  - [x] 6.5 Checkpoint
    - Verify the bar passes and the standalone, parity, activity, Nexus
      validation and query suites keep their recorded counts.
    - _Requirements: 25.1–25.5_
    - DONE. The full bar passed on `baea7576` and `c4d6602c`.
      In three runs on `6ef121a6` with fork `af21f04b`, standalone
      (173 pass, 4 skip), parity (206 pass, 1 skip), activity (9 pass) and
      activity client (5 pass) match the standalone checkpoint test for test.
      Nexus validation repeats 15 passes and the missing `service_name` failure.
      All eight active query tests pass. The registry excludes the baseline's
      skipped multi-page query before it starts.

- [x] 7. Give the cause of an oversized failure the full limit
  - [x] 7.1 Share the truncation rule across retries and worker replies.
    - DONE. The server failure wraps the cause after the full budget goes to
      its text, failure information and nested causes.
    - _Requirements: 26.1–26.4_
  - [x] 7.2 Test Property 28 and the admission and retry boundaries.
    - DONE. Generated failures check retry storage and the longest UTF-8
      prefix at each field. Examples cover nested causes, exhausted budgets,
      standalone retries and both kinds of task failure.
    - _Requirements: 26.1–26.4_

- [x] 8. Bound the search for a schedule's next time
  - [x] 8.1 Count excluded candidates, honour the conformance override,
    translate the list error and handle the running schedule and its metrics.
    - DONE. Automatic scheduling and backfills report each search with the
      namespace and `scheduler_backend=legacy`. Each warning or hard stop
      logs the namespace and schedule ID. Reads and saved wakeups stay silent.
      Hard stops and the record of warnings last until the schedule is updated.
      A full update clears both even for an unchanged spec. Patches preserve
      both (`service/worker/scheduler/workflow.go:426-430,508-517,995-1011 @ v1.32.0`).
    - _Requirements: 27.1–27.6_
  - [x] 8.2 Test Property 29 against a walk of distinct candidates.
    - DONE. `consecutive_exclusions_match_an_independent_walk` compares
      accepted times, each warning and the first hard stop across gaps and
      duplicate matches. Examples check the tags, log fields, saved wakeups,
      warnings before a hard stop, repeated counts after a full update and
      a hard stop across pause and unpause.
    - _Requirements: 27.1–27.3, 27.5, 27.6_
  - [x] 8.3 Checkpoint
    - Verify both mirrored calendars, the thresholds, describe, idle
      retention and recovery after an update.
    - DONE. The gRPC test covers mirrored calendars on create and update.
      Runtime tests cover the thresholds, counters, preview, idle expiration
      and the first action after a spec change. `TestMirroredIncludeExcludeSpec`
      and `TestMirroredIncludeExcludeSpecOnUpdate` each passed in all three
      runs on server `6ef121a6` and fork `af21f04b` (Ledger row 12.54).
    - _Requirements: 27.1–27.6_

- [x] 9. Keep run and workflow task timeouts across continue-as-new
  - [x] 9.1 Preserve omitted timeouts and resolve them before the close.
    - DONE. The edge keeps zero distinct from an explicit 10 seconds.
      The runtime uses the current run's defaults and applies the execution,
      run and workflow task limits before submitting the command.
    - _Requirements: 28.1–28.4_
  - [x] 9.2 Test Property 30 and the recorded deadlines.
    - DONE. `continue_as_new_timeout_limits` checks generated timeouts.
      Examples cover explicit and omitted values, both history events,
      the first task delay and the successor's run deadline.
    - _Requirements: 28.1–28.5_
  - [x] 9.3 Check replay and review the other successor paths.
    - DONE. A close with no recorded run timeout retains that value through
      successor creation and replay. Retry and cron use the run's timeouts
      independently. No deferred timeout handling remains on this path.
    - _Requirements: 28.5, 28.6_

- [x] 10. Admit bounded workflow timeouts and render unset limits in history
  - [x] 10.1 Distinguish a missing duration from a present zero.
    - DONE. The serializer preserves both fields and uses the command
      origin for an implicit zero. Admission caps run timeouts at the execution limit before
      recording fresh starts and child commands. The runtime resolves zero
      and finite limits when a manual or automatic action fires.
    - _Requirements: 28.6–28.10_
  - [x] 10.2 Check presence and values in protobuf and JSON.
    - DONE. History tests cover fresh, continued, retry, cron and child
      starts, both command events and the scheduled workflow task.
      Admission tests check both orderings of the two limits. Scheduled
      starts check history, deadline tracking and the unchanged action.
    - _Requirements: 28.7–28.10_

- [x] 11. Preserve explicit zero workflow timeouts
  - [x] 11.1 Keep separate execution and run fields through start, signal,
    schedule, child and successor creation.
    - DONE. Requests and events keep explicit zeros. Live state and replay
      project only positive limits.
    - _Requirements: 28.7–28.15_
  - [x] 11.2 Check Property 32 for omitted, zero and positive durations.
    - DONE. `zero_timeout_admission_and_deadlines` generates both fields
      independently and checks admission and the limits in state.
    - _Requirements: 28.8, 28.9, 28.11, 28.15_
  - [x] 11.3 Check history, replay and deadline tracking together.
    - DONE. Protobuf, JSON and frozen bytes cover zero and omission.
      Runtime tests cover child transfer, schedule starts, retry,
      cron, and continue-as-new with inherited and explicit limits.
    - _Requirements: 28.6–28.15_
  - [x] 11.4 Check for deferred timeout handling.
    - DONE. The start and successor paths use recorded fields without
      a chain walk.
    - _Requirements: 28.11–28.15_
  - [x] 11.5 Return the selected run's timeout fields in Describe.
    - DONE. The engine uses positive limits from state or reads event 1
      once when either field could be absent or zero. History, Describe
      and successor copies share the rule for unlimited command starts.
    - _Requirements: 28.6, 28.7, 28.15, 28.16_
  - [x] 11.6 Check timeout presence through the workflow service.
    - DONE. In-process tests cover omitted, zero and finite durations,
      an unlimited child, both runs across continue-as-new and a failed
      point read. A fresh run with two positive limits needs no history read.
    - _Requirements: 28.7–28.9, 28.11, 28.16_

  - [x] 11.7 Store the execution deadline and preserve earlier starts.
    - DONE. Only a recorded deadline selects the appended variant.
      Frozen bytes check both earlier forms. A start without a limit keeps
      its bytes and snapshot version 8 when no other field needs more.
      An explicit limit of zero needs snapshot version 9.
    - _Requirements: 28.17–28.19_
  - [x] 11.8 Test Property 33 and deadline propagation through every start.
    - DONE. Generated starts check rounding. Examples cover child transfer,
      continue-as-new, retry, cron, reserved publication and task responses.
    - _Requirements: 28.17–28.19_
  - [x] 11.9 Return live expiration times in Describe.
    - DONE. In-process checks cover backoff, the execution cap, unlimited
      windows and the separate reset and history clocks after deletion.
      Deadline reads stay within the selected run.
    - _Requirements: 28.20, 28.21_
  - [x] 11.10 Return the selected run's original start time in Describe.
    - DONE. Continue-as-new, retry and cron report their own start time.
      A reset reports the copied event time after predecessor deletion.
      Workflow timing needs at most the selected run's first batch.
    - _Requirements: 28.22_

- [x] 12. Align workflow details, client starts and namespace reads.
  - [x] 12.1 Return the pending attempt's schedule, expiration and priority.
    - DONE. Property 34 covers retry windows. Examples check both priority
      fields and preserve schedule and expiration during pauses and edits.
    - _Requirements: 29.1–29.3_
  - [x] 12.2 Identify reset runs independently of their successors.
    - DONE. Describe checks cover the fork, a second reset and a successor.
    - _Requirements: 29.4_
  - [x] 12.3 Carry client continuation fields into the start event.
    - DONE. Checks read both messages from history and the first task and
      exercise multi-operation admission and payload limits.
    - _Requirements: 29.5_
  - [x] 12.4 Select the namespace read path after authentication.
    - DONE. Checks cover both keys, both views, cache misses and denials.
    - _Requirements: 29.6, 29.7_
  - [x] 12.5 Apply ordinary admission to every Nexus poll.
    - DONE. A marked poll without a deadline fails admission.
    - _Requirements: 29.8_
  - [x] 12.6 Share execution expiration and ignore zero limits.
    - DONE. Scanner and retry checks cover stored zeros and the rounded
      deadline boundary with fixed clocks.
    - _Requirements: 29.9, 29.10_
  - [x] 12.7 Preserve activity retry expiration in the run.
    - DONE. Property 34 checks control and retry sequences against the
      scheduled event. Examples cover both edit directions, reset forks,
      repository read counts, storage compatibility and snapshots.
    - _Requirements: 29.2, 29.11, 29.12_
  - [x] 12.8 Authorize DescribeNamespace before checking for missing keys.
    - DONE. Both consistency modes cover denial and the exact validation error.
    - _Requirements: 29.13_
  - [x] 12.9 Keep retry exclusions when resetting activity options.
    - DONE. Kernel tests cover all four numeric fields, the current exclusions
      and an internal schedule without a policy.
    - _Requirements: 29.14_
  - [x] 12.10 Use only the activity policy for worker failures and timeouts.
    - DONE. History checks cover the wire default and both terminal outcomes
      for a policy-free activity with a retrying workflow.
    - _Requirements: 29.15, 29.16_

  - [x] 12.11 Preserve retry exclusions and policy presence during updates.
    - DONE. Kernel and wire checks cover replacement, child paths,
      a restore response from the pre-commit read and a reset whose
      scheduled event lacks the current policy.
    - _Requirements: 29.14, 29.17, 29.18_
  - [x] 12.12 Use one retry decision for a failed run and for a run timeout.
    - DONE. Runtime and wire checks cover the requested delay with its bounds,
      excluded types, used attempts, cron runs, both timeouts and an engine
      restored from its store.
    - _Requirements: 29.19, 29.20, 29.21_
  - [x] 12.13 Name the first, original and continued run of every start.
    - DONE. Wire checks cover a start with and without a signal, a schedule,
      a child, a retry, a cron run, a continue-as-new run, a reset and a
      reset of its run, all but the schedule on an engine restored from its
      store. Runtime checks cover the rows of 0.9.1.
    - _Requirements: 29.22, 29.23_
  - [x] 12.14 Know a child that 0.9.1 reset by the first run of its chain.
    - DONE. Runtime checks build the rows of 0.9.1 for a reset child, the
      runs after it and a reset parent. They cover the result, each close
      policy, a parent's reset, a stranger with the same workflow ID, earlier
      runs that are gone or damaged and a node of 0.9.1 that owns the target.
      A wire check covers Describe and the parent's result on an engine
      restored from its store.
    - _Requirements: 29.24_
- [x] 13. Hold deliveries to an unavailable destination.
  - [x] 13.1 Bound the local breaker and test Property 35.
    - DONE. A model checks admissions, clock steps, late outcomes and
      indexes against a direct walk. Examples cover host bounds, isolation
      after both operation tables fill and failure classification.
    - _Requirements: 30.1–30.4, 30.6_
  - [x] 13.2 Gate delivery and release lost worker probes.
    - DONE. Checks cover recovery, timeout, closure, ownership loss, drain,
      callback attempts, independent dispatch after a missed hint and the
      descriptor cost of a thousand held starts.
    - _Requirements: 30.2–30.6_
  - [x] 13.3 Report local Nexus delivery state.
    - DONE. Describe checks cover start and cancellation states and reasons
      and preserve the scheduled callback response.
    - _Requirements: 30.7_
- [x] 25. Answer a lost signal-with-start from the winning run, and return an empty
  update outcome as sent.
  - [x] 25.1 Answer a signal-with-start whose create loses from the winning run.
    - DONE. Property 26 covers three conflict policies, two reuse policies and
      a winner that holds the ID in one of five ways or not at all, open or
      closed and chained or not. The store's refusal carries no request IDs, as the
      DSQL store's never does. Further checks cover a lost replacement and a
      delivery to the system endpoint whose winner closes or whose lease is
      lost.
    - _Requirements: 21.3, 21.4_
  - [x] 25.2 Complete an update whose outcome is set but empty.
    - DONE. Property 36 compares the run with the one that a success leaves,
      for an update accepted earlier, in the same task and after a restart.
      Literal bytes pin the stored batch, and a gRPC check follows the outcome
      from the worker's response to the caller, a repeat, a poll and history.
    - _Requirements: 20.13_
  - [x] 25.3 Answer every lost create on the system endpoint in its own round, and
    repeat a call that loses until its deadline.
    - DONE. Property 26 now covers a winner that holds the ID through an update, a
      winner whose successor is current or reserved, creates lost in later rounds,
      a call that only loses, and a delivery whose answer is lost. Property 6
      covers a rejection without a failure.
    - _Requirements: 4.1, 21.4, 21.5_
  - [x] 25.4 Refuse a start for a current run that its caller didn't see.
    - DONE. Property 37 runs over both stores' create rule and over the three client
      calls with every policy pair and every way that a winner holds the ID. Further
      checks cover a schedule's action, a replacement whose start commits alone, a
      start after a closed run without a race, and a reserved successor. The DSQL
      store's cases pass on an ephemeral cluster.
    - _Requirements: 21.6_
  - [x] 25.5 Deliver a signal whose request id its run holds for another request.
    - DONE. Property 38 runs on the kernel, with every way that a workflow task ends.
      Property 39 runs both signal calls against a run that holds the id in one of four
      ways or not at all, written or buffered. Further checks cover a reset run, a
      closed run, an empty id, races, a lost answer, a caller that gives up, a delivery
      to the system endpoint, and the reads of a history of 51,200 events. The DSQL
      store's batch read needs an ephemeral cluster and has not run.
    - _Requirements: 21.7_
  - [x] 25.6 Carry out a cancellation, pause, unpause or attached start whose request id
    its run holds for another request.
    - DONE. Property 40 runs the four requests against a run that holds the id in one of
      four ways or not at all, with and without a signal, written or buffered. The kernel
      checks that an attached start is a repeat only of a start's or an update's id, also
      at the callback limit. Further checks cover two copies of a start that race, one id
      for every pause and unpause, and a reset run.
    - _Requirements: 21.8_
  - [x] 25.7 Fail a workflow task that rejects an accepted update.
    - DONE. Checks cover an update accepted in the same task and in an earlier one, a
      speculative task, and a rejection after the command that closes the workflow. The
      model of the update registry, which runs any sequence of messages, now refuses
      these rejections too.
    - _Requirements: 20.14_
  - [x] 25.8 Repeat a start that loses the current run for eight rounds.
    - DONE. Checks cover a start and an update-with-start that lose seven, eight and nine
      creates or every replacement, and a start that attaches to a run which closes
      first, under a reuse policy that allows another run and under one that doesn't.
    - _Requirements: 21.9_
  - [x] 25.9 Fail a workflow task that names an update again after it has rejected it, or
    that rejects an update after the workflow's close has aborted it.
    - DONE. Property 41 runs on the kernel, over sequences of up to four messages for an
      update in each of its states, with the closing command at any place among them.
    - _Requirements: 20.15_
  - [x] 25.10 Keep no request id of a call on an activity.
    - DONE. The kernel's properties find no record in any of the four commands' commits.
      A check repeats the options update, pause, unpause and reset under one id, which the
      run's start holds or nothing does, and then delivers a signal with that id.
    - _Requirements: 21.10_
  - [x] 25.11 Count no signal that a reset put into a closed run, and answer for a run that
    is deleted while it is asked.
    - DONE. A check resets a run whose signals lie before and after the fork, closes the
      reset run and lets a later run use every id. Another deletes the run before each of
      the search's reads, with and without its history, for both signal calls. An edge
      check covers a call that names the run and one that doesn't.
    - _Requirements: 21.7_
  - [x] 25.12 Leave the entry of an attached start or an update alone when a signal has its
    id, and let an update's further callbacks attach under a signal's id.
    - DONE. Property 9's model also starts from an entry of each kind. A check retries the
      attached start against its run and against a reset of it.
    - _Requirements: 5.5, 5.6, 21.1_
  - [x] 25.13 Answer that the run is missing whichever read of a call it is deleted before,
    and count an item of a batch that meets such a run as complete.
    - DONE. Property 42 deletes the run before each read of 19 calls, with and without its
      history. Edge checks cover the calls that a batch makes, the text with and without
      a run id, and eight kinds of batch.
    - _Requirements: 21.7_
  - [x] 25.14 Fail a workflow task whose acceptance doesn't name the message it answers.
    - DONE. Property 41's sequences now hold such acceptances. A check on the wire format
      covers an empty message id with and without the update's request.
    - _Requirements: 20.16_

- [x] 26. Resolve the catchup window and search schedule times to 2100 as the
  default scheduler does
  - [x] 26.1 Raise a set catchup window under 10 s to 10 s
    - DONE 2026-12-17. `resolve_catchup_window` in
      `crates/tokeira-runtime/src/schedule.rs` gives `None` 365 days and `Some(w)`
      `max(w, 10 s)`; create and update resolve it through
      `schedule_policies_to_domain` in `crates/tokeira-edge/src/translate/schedule.rs`,
      and a patch leaves the policies alone.
      `a_set_catchup_window_under_ten_seconds_rises_to_ten_seconds` (unset, zero,
      negative, 5 s, 10 s and 1 hour), `describe_reports_the_resolved_catchup_window`
      (create and update) and `prop_schedule_describe_resolution` pin the rule.
      `TestScheduleCHASM/TestDescribeCatchupWindowAfterCreateAndUpdate/zero` and
      `TestScheduleCHASM/TestDescribeCatchupWindowAfterCreateAndUpdate/negative`
      need Registry_Skips with the reason "v1.32.0's default scheduler raises the
      window to 10 s".
    - _Requirements: 15.3_
  - [x] 26.2 Search a schedule's next times to the end of 2100
    - DONE 2026-12-17. `compute_next_times` and `ScheduleEntry::future_action_times`
      search to `CALENDAR_END` with or without exclusions, for describe, list, the
      `ScheduleNextActionTime` query and the idle check; `ScheduleStore::may_fire_after`
      treats no time before then as exhausted. (28.1 takes out the query's search, and
      `ScheduleEntry::next_wake` later replaces `may_fire_after`.)
      `a_calendar_that_never_matches_expires_seven_days_after_its_last_event` and
      `a_leap_day_monday_calendar_shows_its_next_times_and_stays` pin it.
    - _Requirements: 15.8, 27.7_
  - [x] 26.3 Hold the never-fires answer and bound the walk
    - DONE 2026-12-17. `SearchState` in `crates/tokeira-runtime/src/schedule/search.rs`
      holds a search's answer per conflict token (widened to every answer in 27.2);
      `live_calendars` leaves out calendars that cannot match; `calendar_wait` skips a
      ruled-out month whole; `next_nominal` lands on each change of UTC offset;
      `ScheduleStore::list` and `count_schedules` copy the namespace out of the map
      before a query that reads the next action time (no query searches since 28.1).
      `a_held_answer_speaks_for_its_version_only`,
      `a_held_answer_speaks_only_for_later_instants`,
      `a_calendar_that_can_match_nothing_is_never_walked` and
      `a_month_skip_finds_only_the_first_copy_of_a_fixed_hour` pin the answers and the
      walk.
    - _Requirements: 27.8_
  - [x] 26.4 Property test: Property 29 — the calendar walk finds every matching time
    - Tag: `… Property 29`
    - DONE 2026-12-17. `prop_the_calendar_walk_finds_every_matching_time` in
      `crates/tokeira-runtime/src/schedule/tests/rare_calendars.rs`, 32 cases of one or
      two calendars in UTC, New York, London and Lord Howe over 400 days, against a
      check of every half hour.
    - _Requirements: 27.8_
  - [x] 26.5 Record the answer for the state size and the three query fields
    - DONE 2026-12-17. Architecture departures in `design.md` record it; 28.1 brings
      it to the default scheduler's answer. No code change.
    - _Requirements: 14.2, 15.4_
  - [x] 26.6 Checkpoint
    - DONE 2026-12-17. Scoped to `tokeira-runtime` and `tokeira-edge`: rustfmt,
      `cargo check` and `cargo clippy -D warnings` with all targets, both whole
      nextest suites, doctests and rustdoc with `-D warnings`, then
      `cargo check --workspace --all-targets`.
    - _Requirements: 15.3, 15.8, 27.7, 27.8_

- [x] 27. Hold every next-time answer, move the conflict token only where the
  default scheduler does, and validate and match calendars as it does
  - [x] 27.1 Move the conflict token only on an update, a pause, an unpause, a pause
    on failure and a used action
    - DONE. The executor publishes the token with each decision.
      Bookkeeping leaves it alone unless the pause flag or the
      remaining action count changes. Expiry also checks the last event.
      `a_running_workflow_leaves_the_token_and_the_held_times_alone`,
      `bookkeeping_moves_the_token_only_for_a_pause_or_a_used_action` and
      `only_a_pause_or_unpause_in_a_patch_moves_the_conflict_token` pin it.
    - _Requirements: 27.8_
  - [x] 27.2 Hold the times every next-time search finds
    - DONE 2026-12-17. `SearchState::held_times` and `hold_times` in
      `crates/tokeira-runtime/src/schedule/search.rs` hold the times found with the
      token, the instant searched from and the first nominal time, replacing the
      never-fires answer and the store's `next_time_holds`;
      `ScheduleEntry::future_action_times` reads them first.
      `describe_list_and_the_idle_check_search_once_per_next_time` counts the searches.
    - _Requirements: 27.8_
  - [x] 27.3 End calendar times at the local year 2100 and test the end before jitter
    - DONE 2026-12-17. `calendar_wait` gives up past the local year 2100; a next-time
      search's window has no end of its own (`NO_WINDOW_END`), so only the nominal
      time meets `CALENDAR_END`.
      `the_last_calendar_times_are_those_of_local_and_utc_year_2100` and
      `jitter_may_carry_the_last_time_past_2100` pin it.
    - _Requirements: 27.7_
  - [x] 27.4 Show no more future times than remaining actions, and five on a list
    entry
    - DONE 2026-12-17. `future_action_times` caps its count by the remaining actions
      of a limited schedule. A pass finds five for a list entry, and
      `schedule_list_page_size` caps a page at 1,000.
      `a_limited_schedule_shows_no_more_times_than_actions_left`,
      `a_list_entry_shows_five_future_times` and
      `a_list_page_size_outside_one_to_a_thousand_is_a_thousand` pin them.
    - _Requirements: 13.1, 27.7_
  - [x] 27.5 Match nothing on an empty calendar field and rule calendars out cheaply
    - DONE 2026-12-17. `field_matches` and `year_matches` in
      `crates/tokeira-runtime/src/schedule.rs` replace `ranges_match`;
      `live_calendars` tests each field's ranges by their bounds and steps, the days of
      the month against the months, and the years against the search's start and
      2100; `calendar_wait` goes straight to the next matching day of the month, hour
      and minute; a search reads its zone once.
      `an_empty_calendar_field_matches_nothing_but_an_empty_year_matches_all` and
      `a_calendar_that_can_match_nothing_is_never_walked` pin them, and
      `a_month_skip_finds_only_the_first_copy_of_a_fixed_hour` bounds the walk's steps.
    - _Requirements: 15.7, 27.8_
  - [x] 27.6 Refuse calendar ranges and intervals as the spec compiler does
    - DONE 2026-12-17. `validate_schedule_spec_ranges` in
      `crates/tokeira-edge/src/translate/schedule.rs` runs after the duration check on
      create and update. `a_spec_out_of_range_is_refused_as_v1_32_0_refuses_it`,
      `a_spec_at_the_edges_of_its_ranges_passes` and
      `the_range_checks_follow_the_duration_checks` pin the texts and the order.
    - _Requirements: 13.5, 13.8_
  - [x] 27.7 Record the search's cost and how repeated and skipped local times are
    matched
    - DONE. `design.md` states the cost of a search, the searches each call
      can make, the token rule and the local time rule.
    - _Requirements: 27.8_
  - [x] 27.8 Checkpoint
    - DONE 2026-12-17. Scoped to `tokeira-runtime` and `tokeira-edge`: rustfmt,
      `cargo check` and `cargo clippy -D warnings` with all targets, both whole
      nextest suites, doctests and rustdoc with `-D warnings`, then
      `cargo check --workspace --all-targets`.
    - _Requirements: 13.1, 13.5, 13.8, 15.7, 27.7, 27.8_

- [x] 28. Give the default scheduler's answers for size, queries, limits, zones and
  tokens, and search for describe, list and the idle check off the async workers and
  the tick
  - [x] 28.1 Report a state size of 0 and read the three query fields as NULL
    - DONE 2026-12-17. `describe_schedule_response_to_proto` in
      `crates/tokeira-edge/src/translate/schedule.rs` leaves `state_size_bytes` at 0.
      `ScheduleFilter` in `crates/tokeira-projection/src/filter.rs` reads
      `ScheduleNextActionTime`, `ScheduleRunningWorkflowCount` and
      `ScheduleBufferedStartsCount` as NULL, judges a query with three-valued logic
      and accepts `NOT`; `ScheduleStore::list` and `count_schedules` take no instant
      and search no spec. `describe_reports_a_state_size_of_zero`,
      `schedule_attributes_are_null_and_read_with_sql_logic`,
      `schedule_attributes_are_null_for_every_schedule` and
      `prop_schedule_id_filter_algebra`, now with `NOT`, pin it.
      `TestScheduleCHASM/TestStateSizeBytesReported`,
      `TestScheduleNextActionTimeVisibility` and `TestScheduleCountsVisibility` need
      Registry_Skips with the reason "v1.32.0's default scheduler does not publish
      it".
    - _Requirements: 14.2, 15.4_
  - [x] 28.2 Refuse a create or update whose scheduler input is over the blob limit
    - DONE 2026-12-17. `start_schedule_args_size` and `full_update_request_size` in
      `crates/tokeira-edge/src/translate/schedule.rs` measure what v1.32.0 hands its
      scheduler workflow, checked last on create and after the memo refusal on
      update. `create_refuses_a_scheduler_input_over_the_blob_limit` and
      `update_refuses_a_scheduler_signal_over_the_blob_limit` check the measure
      against the message encoded whole, at the limit and one byte over.
    - _Requirements: 13.8_
  - [x] 28.3 Refuse a time zone v1.32.0 cannot load
    - DONE 2026-12-17. `check_schedule_time_zone` in
      `crates/tokeira-runtime/src/schedule.rs` gives Go's `time.LoadLocation` texts;
      `validate_schedule_time_zone` in `crates/tokeira-edge/src/translate/schedule.rs`
      runs it after the range checks unless the spec carries zone data.
      `a_time_zone_is_checked_as_v1_32_0_loads_it` and
      `a_zone_v1_32_0_cannot_load_is_refused_after_the_ranges` pin the texts and the
      order.
    - _Requirements: 13.5, 13.8_
  - [x] 28.4 Search for describe, list and the idle check on the blocking pool
    - DONE 2026-12-17. `describe_future_action_times` searches on the blocking pool when
      no answer is held, and a list shows what the last pass found. A pass finds the end
      of retention with the next time, there too, and removes only the version it judged.
      `a_slow_idle_check_holds_up_no_other_schedule` holds one schedule's search
      while the next tick fires another's action, and
      `a_removal_judged_before_a_change_leaves_the_schedule` pins each guard.
    - _Requirements: 15.8, 27.8_
  - [x] 28.5 Read tokens, use actions and move the token as the default scheduler
    does
    - DONE. `ScheduleStore::submit_change` reads the first eight bytes
      and accepts zero unconditionally. Each pause and unpause moves
      the token once. A failed start spends a limited action and
      contributes no result.
      `a_token_that_reads_as_zero_is_not_checked`,
      `only_a_pause_or_unpause_in_a_patch_moves_the_conflict_token`,
      `a_failed_scheduled_start_uses_an_action_and_records_nothing`,
      `reconciling_running_workflows_changes_nothing_while_they_run` and, in the
      conformance build, `a_hard_stop_before_any_time_is_not_held` pin them.
    - _Requirements: 27.8_
  - [x] 28.6 Correct the design's cost, search counts and repeated-time account
    - DONE 2026-12-17. `design.md` states the cost as O(steps × ranges), the 2 MiB
      limit on a schedule, the searches each call makes, and where v1.32.0's walk
      gives other times around a change of offset. No code change.
    - _Requirements: 27.7, 27.8_
  - [x] 28.7 Checkpoint
    - DONE 2026-12-17. Scoped to `tokeira-projection`, `tokeira-runtime` and
      `tokeira-edge`: rustfmt, `cargo clippy -D warnings` with all targets, the
      three whole nextest suites, the runtime's schedule tests with the
      `conformance` feature, doctests and rustdoc with `-D warnings`, then
      `cargo check --workspace --all-targets`.
    - _Requirements: 13.5, 13.8, 14.2, 15.4, 15.8, 27.7, 27.8_

- [x] 29. Take every long search off the tick and the async workers, and measure,
  check and query as the default scheduler does
  - [x] 29.1 Walk only the tick's window and find the next wakeup off the tick
    - DONE 2026-12-17. `search_window` and `look_ahead` in
      `crates/tokeira-runtime/src/schedule/search.rs` split one run's walk at the
      tick's `now` and carry its excluded count across the parts. `due_times` in
      `crates/tokeira-runtime/src/schedule.rs` fires the window's times, records
      `Wakeup::Ahead`, and `ScheduleStore::spawn_look_ahead` finds the next wakeup on
      the blocking pool, published only while the schedule is still in that run.
      `windows_and_the_look_ahead_answer_as_one_search`,
      `a_look_ahead_to_2100_holds_up_no_due_action`,
      `a_due_time_fires_on_its_tick_before_the_look_ahead_answers`,
      `a_tick_fires_the_time_a_look_ahead_answered_meanwhile` and
      `the_hard_stop_counts_across_tick_windows` pin it.
    - _Requirements: 27.4, 27.6, 27.8_
  - [x] 29.2 Search matching times, backfills and a create's memo off the async
    worker, under a bound
    - DONE 2026-12-17. `search_off_worker` in
      `crates/tokeira-edge/src/translate/schedule.rs` runs `ListScheduleMatchingTimes`,
      each backfill's times, a create's memo times, describe and list on the blocking
      pool under `ScheduleStore::search_permit`, one permit for each CPU; a
      pass's look-ahead waits for one like the others.
      `matching_times_and_backfills_search_under_a_permit` and
      `searches_past_the_bound_wait_for_their_turn` pin them.
    - _Requirements: 15.8, 27.8_
  - [x] 29.3 Measure parsed calendars and map entries as Go writes them
    - DONE. `canonical_schedule_size` in
      `crates/tokeira-edge/src/translate/schedule.rs` measures the compact spec
      from admission, and `go_map_entry_size` writes every map entry's key and
      value. `calendar_fields_are_measured_as_v1_32_0_parses_them`, whose cases are
      `makeRange`'s own answers, `a_cron_string_is_measured_as_v1_32_0_parses_it`,
      `a_thousand_cron_strings_at_the_limit_are_admitted` and
      `map_entries_are_measured_as_go_writes_them` pin it.
    - _Requirements: 13.8_
  - [x] 29.4 Check the create's memo, the search attributes before the sizes, and
    the zone data
    - DONE 2026-12-17. `validate_create_schedule_memo` checks the memo with its list
      view against the memo limit last on create; both validators check the search
      attributes before the sizes; `check_schedule_time_zone_data` in
      `crates/tokeira-runtime/src/schedule.rs` reads zone data as Go 1.26.8 does.
      `create_refuses_a_memo_over_the_limit_with_its_list_view`,
      `search_attributes_are_checked_before_the_sizes`,
      `zone_data_is_checked_as_v1_32_0_reads_it` and
      `a_zone_v1_32_0_cannot_load_is_refused_after_the_ranges` pin them.
    - _Requirements: 13.8_
  - [x] 29.5 Read `ScheduleIdleCloseTime` as NULL
    - DONE 2026-12-17. `ScheduleField::IdleCloseTime` in
      `crates/tokeira-projection/src/filter.rs` takes a datetime literal and reads
      NULL; `schedule_attributes_are_null_and_read_with_sql_logic` and
      `schedule_query_names_resolve_before_reservation_as_v1_32_0_does` pin it.
    - _Requirements: 14.2_
  - [x] 29.6 Restate the repeated-time account, the searches each call makes and the
    bound on them
    - DONE 2026-12-17. `design.md` states where v1.32.0's walk gives other times
      around a change of offset, every search a call or tick makes, and the search
      permits with their reason. No code change.
    - _Requirements: 27.8_
  - [x] 29.7 Checkpoint
    - DONE 2026-12-17. Scoped to `tokeira-projection`, `tokeira-runtime` and
      `tokeira-edge`: rustfmt, `cargo clippy -D warnings` with all targets, the
      three whole nextest suites, the runtime's schedule tests with the
      `conformance` feature, doctests and rustdoc with `-D warnings`, then
      `cargo check --workspace --all-targets`.
    - _Requirements: 13.8, 14.2, 15.8, 27.4, 27.6, 27.8_
  - [x] 29.8 Admit schedule and start action attributes and handle negative limits
    - DONE. Both requests use the namespace registry and Go map sizes. Tests
      cover the division, key and byte limits, refusal order and an update that
      corrects a negative count.
    - _Requirements: 13.8, 13.9, 13.10_
  - [x] 29.9 Match schedule jitter and document search waits
    - DONE. All schedule searches use the namespace and schedule IDs and the
      whole-millisecond bound. Go reference values pin the offsets. The design
      explains memo sizes, queued calls and exclusion counts across a pause.
    - _Requirements: 13.8, 27.7, 27.8_

- [x] 30. Find a workflow's next cron time and keep pending schedule starts
  - [x] 30.1 Keep jittered starts beyond a skipped range
    - DONE. A delayed tick and Go jitter values cover unpause and the end of
      2100. The design explains custom key sizes and recovery after an update
      with a negative action count.
    - _Requirements: 13.9, 13.10, 27.7, 27.8_
  - [x] 30.2 Parse and search workflow cron on both start paths
    - DONE. Tests cover leap day, both zone prefixes, daylight saving,
      restricted days, descriptors, steps and refusal status and text.
    - _Requirements: 27.9, 27.10_
  - [x] 30.3 Close a cron run with or without a successor
    - DONE. History tests cover a successor two years away and a gap past
      the search horizon on completion, failure and run timeout.
    - _Requirements: 27.10, 27.11_
  - [x] 30.4 Follow the workflow cron walk across clock changes
    - DONE. Tests cover missing midnights, half-hour changes, catch-up
      and Unicode names. History tests cover immediate dispatch when the
      next leap day is beyond reach.
    - _Requirements: 27.9, 27.10, 27.11_
  - [x] 30.5 Keep jittered starts until the tick that reaches them
    - DONE. One-second ticks cover schedules with and without exclusions.
      Tests cover a cached time passed while paused, the previous tick's
      boundary and retention before the final start.
    - _Requirements: 27.7_

- [x] 31. Compile schedule strings and keep pending starts across updates
  - [x] 31.1 Compile calendars, exclusions, descriptors and intervals in admission order
    - DONE. Create and update tests check error codes, text, zone conflicts,
      duration boundaries and precedence over structured validation.
    - _Requirements: 13.5, 13.8, 15.7_
  - [x] 31.2 Measure the compact spec and return its expanded ranges
    - DONE. Round trips cover names, Sunday, all field counts, comments,
      zones, descriptors and phase presence. The size tests use the same parser.
    - _Requirements: 13.8, 15.7_
  - [x] 31.3 Keep a pending jittered start across updates and racing patches
    - DONE. One-second ticks cover notes, pauses and unpauses. Replacement
      tests check equality, changed timing and an already processed start.
    - _Requirements: 27.7, 27.8_
  - [x] 31.4 Bound the seconds walk and deliver a child without a next cron time
    - DONE. Lord Howe covers a match at the instant of close.
      The delivery test waits for the child start event before polling its first task.
    - _Requirements: 27.10, 27.11_
  - [x] 31.5 Process elapsed starts once across patches and updates
    - DONE. One-second ticks cover separate patches between ticks, skipped
      wakes, starts due during dispatch, and changes during tick
      evaluation. Only replacements with positive jitter wait for a search
      permit. A delayed tick preserves the exclusions a patch counted.
    - _Requirements: 27.7, 27.8_

- [x] 32. Show future times from the last processed time
  - [x] 32.1 Admit due times before applying patches and replacements
    - DONE. One-second ticks cover pause and Skip. A held start checks
      that its own decision spends the action before the permit wait.
    - _Requirements: 27.7, 27.8_
  - [x] 32.2 Anchor describe, list and held previews to schedule progress
    - DONE. RPC tests cover jitter, pause, unpause and replacement. Runtime
      tests cover a cached wakeup, equality at update and a missed catchup.
      The child delivery tests wait for lane completion before rereading history.
    - _Requirements: 27.7, 27.8, 27.11_
  - [x] 32.3 Keep accepted changes independent of the caller
    - DONE. A replacement stays on the schedule through a search permit
      wait even after the caller returns.
    - _Requirements: 27.7, 27.8_
  - [x] 32.4 Serialize automatic starts and refresh tracked runs before overlap
    - DONE. A completed run frees its place under Skip. A tick releasing
      a buffered action keeps that place until the start is recorded.
    - _Requirements: 27.7_
  - [x] 32.5 Preserve the exclusion limit on paused previews
    - DONE. Repeated describe and list reads after an exclusion stop
      use no further search. Finite calendars keep their paused previews.
    - _Requirements: 27.4, 27.5, 27.7, 27.8_
  - [x] 32.6 Count missed catchups at workflow wakes
    - DONE. Tests cover a patch, an update and the next timer after a miss,
      idle ticks between wakes and the cursor advancing past a miss.
    - _Requirements: 27.7, 27.8_
  - [x] 32.7 Keep admitted starts through a signal that counts a miss
    - DONE. A delayed tick dispatches seconds 5–13 once. The next tick
      takes second 14 and leaves the four misses unchanged.
    - _Requirements: 27.7, 27.8_
  - [x] 32.8 Let a tick pass a busy schedule
    - DONE. A busy executor lets another schedule start. Tests cover both a
      retry at the original time and recovery of the window on the next pass.
    - _Requirements: 27.7, 27.8_
  - [x] 32.9 Acknowledge changes while starts wait
    - DONE. A blocked start lets a pause and an update return. Tests
      cover the replacement action and limit and a buffered release.
    - _Requirements: 27.7, 27.8_
  - [x] 32.10 Decide all starts before executing them in order
    - DONE. A tick selects a hundred starts without delaying a pause.
      The executor preserves their order and records successful starts.
    - _Requirements: 27.7, 27.8_
  - [x] 32.11 Count a missed time once per change
    - DONE. A patch at 31 counts 19.389 once. The following update
      counts it once more while the preview stays at the same time.
    - _Requirements: 27.7, 27.8_
  - [x] 32.12 Keep busy ticks at the schedule's cursor
    - DONE. Fourteen ticks during a held start add no batches. The next
      available tick counts four misses and includes the window boundary.
    - _Requirements: 27.7, 27.8_
  - [x] 32.13 Charge eligible selections to the current definition
    - DONE. A missed or skipped time costs no action. An admitted time
      stays eligible while it waits. A refused start spends an action.
    - _Requirements: 27.7, 27.8_
  - [x] 32.14 Stop schedule executors with the engine
    - DONE. Shutdown abandons a held start and wakes observers.
    - _Requirements: 27.7_
  - [x] 32.15 Handle schedule waiters at engine shutdown
    - DONE. Tests check debug logging on shutdown and error logging on
      unexpected cancellation. A waiting trigger cannot start on shutdown.
    - _Requirements: 27.7_

- [x] 33. Schedule wakes, previews and protobuf size checks
  - [x] 33.1 Recount missed times on completion and refresh
    - DONE. A watched completion and a refresh from describe reuse
      the missed count once per wake. Clock tests cover both paths.
    - _Requirements: 27.7_
  - [x] 33.2 Keep visible times at a search stop
    - DONE. Describe and list use the held times before either stop.
      Tests check both caps without another search.
    - _Requirements: 27.5, 27.7, 27.8_
  - [x] 33.3 Count default map fields in payloads, memos and failures
    - DONE. Command size tests encode both map fields explicitly.
      Boundary tests cover nested failures and enclosing lengths.
    - _Requirements: 13.8, 26.1, 26.2, 26.5_

- [x] 34. Resolve schedule and workflow cron times on clock-change days
  - [x] 34.1 Use the bundled time zone database for named zones
    - DONE. The runtime uses Jiff and exact IANA names. Create and update
      tests cover both prefixes, links, case, conflicts and unknown names.
    - _Requirements: 13.5, 27.9, 27.12_
  - [x] 34.2 Resolve local times before jitter across all search paths
    - DONE. A common walk resolves each local event once. Tests cover
      first occurrences, gaps, collisions, exclusions by displayed time,
      interval spacing, search limits and the workflow cron horizon.
    - _Requirements: 27.7, 27.8, 27.10, 27.11, 27.12_
  - [x] 34.3 Check civil matches and firing across clock changes
    - DONE. Property 29 compares the walk with independent civil matches.
      Property 43 checks calendars and cron strings for unique instants,
      one run per local event, exclusions that only remove runs and
      agreement between previews and the tick.
    - _Requirements: 27.7, 27.8, 27.10, 27.12_

- [x] 35. Keep schedule admission and successful start times distinct
  - [x] 35.1 Check catchup once for each automatic time
    - DONE. `a_signal_time_survives_the_window_while_another_action_runs`
      checks the wait through a tick and an overlap.
      `a_shorter_window_does_not_expire_a_time_admitted_at_the_boundary`
      checks admission at the cutoff and a shorter replacement window.
    - _Requirements: 12.6, 27.7_
  - [x] 35.2 Record the time the workflow start succeeds
    - DONE. `a_held_start_and_waiting_trigger_record_their_success_time`
      checks both scheduled times and both actual times.
      `a_backfilled_action_is_a_fresh_last_event` checks idle retention.
    - _Requirements: 15.8, 27.7_

- [x] 36. Run a complete schedule wake before accepting another decision
  - [x] 36.1 Check published tokens and retain ready changes
    - DONE. `a_second_replacement_needs_the_token_of_the_first_and_only_it_applies`
      covers acceptance and conflict. `the_last_of_a_pause_and_a_replacement_decides`
      checks both orders with a zero token, the published one and the one a describe
      shows. `a_pause_or_an_unpause_after_a_waiting_update_holds` does so on two nodes, and
      `an_update_without_attributes_keeps_those_of_one_that_waits` checks what a second
      update leaves of the first. `a_pause_then_unpause_share_one_elapsed_range`
      and `a_trigger_survives_a_later_pause_in_the_same_wake` check patch order.
    - _Requirements: 27.7, 27.8_
  - [x] 36.2 Resolve overlap and backfills at the wake
    - DONE. `a_held_start_leaves_elapsed_times_for_the_new_overlap_policy`
      and `a_buffer_one_trigger_follows_the_due_times_in_the_same_buffer`
      cover the shared decision. `a_backfill_uses_the_replacement_in_bounded_passes`
      and `elapsed_times_and_triggers_share_the_buffer_limit` check both bounds.
    - _Requirements: 12.1, 12.4, 12.5, 27.7_
  - [x] 36.3 Keep start order across waits
    - DONE. `a_trigger_during_a_jitter_permit_wait_uses_the_new_action`,
      `a_pause_during_the_first_catchup_start_waits_for_the_whole_pass`
      and `a_hundred_due_starts_let_a_pause_through`
      check the next wake and the selected order.
    - _Requirements: 27.7, 27.8_

- [x] 37. Keep schedule identities, wake timing and keyword filters consistent
  - [x] 37.1 Carry each match through dispatch with its nominal and scheduled times
    - DONE. `prop_schedule_workflow_id_is_deterministic` covers the UTC suffix.
      `each_jittered_start_fires_once_on_the_first_tick_that_reaches_it` checks
      linkage. Trigger and backfill tests check reuse and refused starts.
    - _Requirements: 12.1, 12.2, 27.7_
  - [x] 37.2 Stamp each start after its permit and resume overdue schedules
    - DONE. `each_selected_start_reads_the_clock_after_its_own_permit` and
      `busy_ticks_keep_one_batch_and_trim_the_overdue_range_on_resumption`
      check the request times and the inclusive catchup boundary.
    - _Requirements: 27.7_
  - [x] 37.3 Refresh tracked workflows on demand and retain completed searches
    - DONE. `an_idle_wake_skips_refresh_and_the_next_start_sees_a_finished_run`
      checks the reads before Skip.
      `a_request_that_comes_during_a_look_ahead_is_taken_at_once` checks that
      no request waits for a search. The next pass searches again.
    - _Requirements: 12.3, 27.7_
  - [x] 37.4 Filter custom keyword lists by membership
    - DONE. `schedule_list_and_count_distinguish_empty_keywords_from_null`
      checks the four operators. `keyword_list_membership_agrees_for_workflows_and_schedules`
      checks the workflow answer and the schedule answer together.
    - _Requirements: 14.2, 14.6_

- [x] 38. Follow scheduled workflow chains and wake waiting starts
  - [x] 38.1 Restrict overlap requests to the chain the schedule started
    - DONE. `overlap_follows_a_continuation_and_leaves_a_reused_id_alone`
      checks cancellation and termination through continue-as-new and ID
      reuse. The workflow ID and trigger helpers take only the inputs they use.
    - _Requirements: 12.1, 15.5_
  - [x] 38.2 Wake a buffered start when its first blocking chain finishes
    - DONE. `a_waiting_start_wakes_on_the_last_run_without_a_tick` and
      `terminate_other_observes_a_close_before_the_watch_is_armed` cover
      both sides of registration. `skip_observes_a_close_during_the_search_permit_wait`
      checks the overlap decision after a permit wait.
    - DONE. A local close wakes the executor immediately. Remote closes
      are observed by a poll once a second. `a_notification_that_finds_the_chain_open_renews_the_watch` and
      `a_failed_chain_read_on_wake_is_repeated_within_a_second` cover
      renewal. `a_pass_picks_up_a_close_that_came_during_it`
      isolates delivery during a backfill that admits no start.
    - DONE. `an_earlier_watch_cannot_end_a_new_one_on_the_same_chain`
      checks that each subscription hears only of its own.
    - _Requirements: 12.3, 15.5, 27.7_
  - [x] 38.3 Deliver a describe refresh as soon as the reply omits a run
    - DONE. `describe_refresh_recounts_a_miss_after_returning_the_snapshot`
      checks the reply and the next wake without advancing the clock.
    - _Requirements: 12.3, 15.6, 27.7_
  - [x] 38.4 Validate schedule query fields, literals, operators and clauses
    - DONE. `schedule_keyword_list_refusals_precede_scanning_and_reservation`
      checks refusal text and precedence. `schedule_keyword_lists_distinguish_a_present_array_from_a_deletion_marker`
      covers update and create. The filter design names all four schedule fields.
    - DONE. `schedule_validation_and_evaluation_share_visibility_syntax`
      checks negated ranges, inequality and quoted literals. List and count
      evaluate the compiled filter returned by validation.
    - DONE. `schedule_aliases_follow_the_registered_type_and_value` and
      `schedule_list_and_count_resolve_custom_scheduler_fields` cover registered
      aliases, missing values and built-in fields. Filter tests also cover
      queries without a registry and ordering on a keyword list.
    - DONE. `schedule_query_errors_preserve_parser_positions_and_clause_validation`
      checks both RPCs. Filter tests cover grouping, ordering and the ID rewrite.
    - _Requirements: 14.1–14.7_

- [x] 39. Bound backfill work and resolve registered schedule fields
  - [x] 39.1 Keep the range cursor and both queue limits across wakes
    - DONE. `a_ten_year_backfill_answers_before_search_and_reports_excess_ranges`
      checks immediate receipt, the first minute and the drop count in Describe.
      `backfills_check_half_capacity_between_ranges_and_skip_blocked_searches`
      checks the half-full cutoff, both limits and every overlap policy.
    - _Requirements: 12.1, 12.2, 12.4, 27.7_
  - [x] 39.2 Wake for the first AllowAll backfill and hold retention
    - DONE. `only_the_first_backfill_holds_retention_until_its_one_second_wake`
      covers the exact end of a range, an early tick and release of the hold.
      `allow_all_backfills_wake_between_driver_ticks` checks the independent timer.
    - _Requirements: 15.8, 27.7_
  - [x] 39.3 Look up custom fields before the CHASM mapper
    - DONE. `registered_schedule_fields_take_precedence_over_chasm` and
      `schedule_list_and_count_resolve_custom_scheduler_fields` cover the four
      names, their types, missing values and unregistered defaults.
    - _Requirements: 14.2, 14.3, 14.5_

- [x] 40. Record a schedule's starts before sending them, and retry them
  - [x] 40.1 Split a wake into deciding, sending and recording
    - DONE. `each_start_is_recorded_while_a_later_one_waits` checks that results
      arrive one at a time. `a_restarted_driver_finishes_the_start_its_predecessor_sent`
      checks the recorded request ID, the single run and the single charge.
    - _Requirements: 31.1, 31.2_
  - [x] 40.2 Retry starts, cancels and terminates with one request ID
    - DONE. `a_start_outlives_two_storage_failures_with_one_request_id` and
      `a_start_gives_up_at_its_deadline` check the waits and both deadlines.
      `a_start_whose_reply_is_lost_is_found_again_and_makes_one_run` and
      `a_manual_start_whose_run_already_continued_and_closed_is_not_repeated`
      check the lookup. `a_failed_stop_is_sent_again_and_the_waiting_start_follows_the_close`
      covers cancel and terminate.
    - DONE. `a_request_that_reaches_the_wrong_node_fails_at_once` and
      `an_invalid_priority_refuses_each_start_and_is_never_retried` check
      refusals that are final. `changes_received_during_a_retry_leave_the_start_as_it_was_decided`
      and `deleting_a_schedule_ends_its_retries_at_once` check what a wait
      gives way to. `deleting_a_schedule_ends_its_wait_for_a_search_permit`
      checks the other wait. `a_terminate_whose_reply_is_lost_is_not_reported_as_a_failure`
      checks the log.
    - _Requirements: 31.2, 31.3, 31.4, 31.5, 31.6_
  - [x] 40.3 Send the scheduler's identity and the action's priority
    - DONE. `a_started_run_carries_the_schedulers_identity_and_priority` checks
      history. `a_schedules_priority_is_described_and_reaches_its_runs` checks
      create, update, describe and an invalid priority over gRPC.
    - DONE. `a_versioning_override_is_described_as_it_came_and_no_run_starts_with_it`
      sends five overrides over gRPC, among them an empty one and the deprecated
      fields. It describes, lists and triggers the schedule after a restart too, and
      then removes the override with an update.
    - DONE. Property 51 is `prop_describe_returns_the_action_as_it_was_sent`.
      `an_action_is_described_as_it_was_sent` describes two actions over gRPC, from the
      update that waits, from the record and after a restart.
      `only_what_the_start_does_not_give_back_is_kept_beside_it` checks that the usual
      action adds nothing to the record.
      `describe_schedule_distinguishes_its_attributes_from_the_start_action` and
      `an_attribute_that_decodes_to_nothing_is_described` check the search attributes.
    - DONE. `a_scheduled_retry_policy_is_filled_in_and_then_checked` checks each rule and
      their order. `an_invalid_retry_policy_is_described_and_starts_nothing` sends 13
      policies over gRPC, eight of them with an interval whose seconds and nanoseconds have
      different signs. `an_invalid_retry_policy_refuses_each_start_and_is_never_retried`
      checks that a refusal is final.
    - DONE. `a_schedule_is_created_without_a_spec_or_an_action` creates four schedules over
      gRPC, and describes and lists each before and after a restart.
      `a_schedule_starts_nothing_until_an_update_brings_an_action` triggers one, backfills
      it and lets two of its times pass, and then adds the action.
      `a_trigger_without_an_action_is_dropped_unless_an_update_brings_one_in_time` checks a
      wake that finds both a trigger and the update.
      `the_rest_of_a_backfill_starts_once_an_update_brings_the_action` backfills twelve
      times, of which the first wake drops ten.
    - _Requirements: 31.7, 31.35, 31.36_
  - [x] 40.4 Accept the initial patch with the create, and recognize repeats
    - DONE. `no_observer_sees_a_new_schedule_without_its_initial_patch` checks
      the single step. `repeated_schedule_requests_succeed_and_change_nothing`
      repeats a create, a patch and an update over gRPC, with an empty ID and
      with a token that the first copy moved.
      `a_schedule_remembers_its_last_64_requests` checks the limit.
    - DONE. `a_deleted_schedule_still_answers_the_requests_it_accepted` repeats
      each request after a delete, after a new create under the ID and after ten
      minutes. The gRPC test above repeats them after a delete, and checks that a
      new patch or update answers `NOT_FOUND`.
    - _Requirements: 31.8, 31.9_
  - [x] 40.5 Continue every schedule across a gap of any length
    - DONE. Property 44 is `prop_a_gap_is_walked_the_same_whole_or_in_pieces`
      and `prop_restarts_start_each_local_time_once`, 128 cases each.
      `an_outage_across_a_clock_change_starts_each_local_time_once` runs the
      driver over both London changes.
      `a_restarted_driver_runs_what_it_missed_and_counts_the_rest` stops a
      driver for an hour. `a_missed_time_is_counted_at_each_wake_until_one_is_admitted`
      pins the missed count when one driver or two cover the same gap.
    - DONE. `an_outage_is_walked_once_and_never_by_the_driver` and
      `a_year_of_seconds_returns_no_more_times_than_the_buffer_holds` check
      where a long walk runs and how much it keeps.
    - _Requirements: 31.10, 31.11_
- [x] 41. Give schedules a durable form
  - [x] 41.1 Add the tables and the stored documents
    - DONE. V140 to V143. `the_documents_keep_their_bytes` compares a full record,
      inbox and listing with literal bytes. `a_document_of_a_newer_release_is_told_from_a_damaged_one`,
      `the_variants_keep_their_places`, `the_wake_buckets_keep_their_schedules` and
      `a_node_keeps_its_number` pin the rest of the format.
      `what_only_describe_shows_follows_the_bytes_of_its_document` pins the second
      layout, and with the test above how a document of the first one reads.
      `a_missing_action_keeps_its_bytes_and_the_first_layout` pins the form of a schedule
      without an action.
      `the_longest_ids_fit_every_key` computes the size of every key and index entry. Property 45 is `a_stored_schedule_reads_back_as_written`.
    - _Requirements: 31.12_
  - [x] 41.2 Store large values once, beside the row
    - DONE. `a_write_adds_what_is_new_and_removes_what_is_left` checks which values
      a write touches, and the contract counts the parts that each write leaves,
      after 20 updates that nobody applies too.
      Property 47 is `the_largest_schedule_fits_its_row_and_each_write_a_transaction`.
    - _Requirements: 31.16_
  - [x] 41.3 Fence every write, and accept requests beside the holder
    - DONE. One contract runs on both stores, as `memory_schedule_contract` and
      `dsql_schedule_contract`. The second needs a DSQL cluster. It covers leases that
      are free, lapsed, held here and held elsewhere, two claims at once, and writes
      from before a claim, a request, a delete and a new schedule under the same ID.
      It sends a create again after another node's claim, and lets two writers of one
      row meet in each way there is.
      Property 46 is `each_accepted_change_is_applied_once`.
    - _Requirements: 31.13, 31.14, 31.18_
  - [x] 41.4 Find due schedules in bounded time
    - DONE. `a_look_among_many_due_schedules_is_bounded` looks among 10,000 due
      schedules. The contract finds a schedule behind 16 that can't be read, once each
      has been tried, and behind 16 that a node drives and has requests for. Of 65
      requests it finds the 64 that wait the longest. On DSQL it checks the plans of both
      looks: one range of `idx_schedule_wake` for each bucket and one of
      `idx_schedule_asked`, read from the index alone, with no filter. No step returns more
      rows than its limit, and none reads more than one page of the index. It does so before
      the planner's statistics are renewed and after.
      `a_schedule_that_can_not_be_read_is_put_off_and_not_claimed` checks the minute, and
      `a_schedule_comes_due_by_itself_when_its_node_dies` the end of a lease that nobody
      gave up. The live run does the same against the clock of a cluster.
    - _Requirements: 31.15_
  - [x] 41.5 Keep the requests of a deleted schedule
    - DONE. The contract repeats each request after a delete and after a new create,
      and checks that the marker is removed when its time has come. It deletes a
      schedule that can't be read.
    - _Requirements: 31.17_
- [x] 42. Drive schedules from their durable form
  - [x] 42.1 Look, claim, renew and give up
    - DONE. `crates/tokeira-runtime/src/schedule/driver.rs`. One node loses its lease in a
      crash, another gives it up, and in both cases the next one goes on in time:
      `another_node_follows_a_crash_when_the_lease_has_lapsed_and_a_stop_at_once`.
      `an_owner_that_can_not_renew_stops_sending_before_another_begins` and
      `an_owner_that_comes_back_too_late_stores_nothing` check the end of a lease.
      `a_store_call_without_an_answer_holds_a_schedule_up_for_seconds`,
      `a_removal_without_an_answer_is_made_again` and
      `a_look_at_a_run_without_an_answer_is_made_again` let one call after the other hang.
      `a_claim_whose_answer_is_lost_is_made_again_at_once` loses the answer to a claim, a
      request and a create, and `failing_requests_wait_for_no_claim` checks what many failed
      requests cost.
      `ten_thousand_waiting_schedules_cost_one_read_a_second`,
      `one_look_takes_all_that_is_due`, `many_deleted_schedules_hold_no_other_up` and
      `a_schedule_held_in_a_start_holds_up_no_other` check what a look costs and what can
      hold it up. `a_node_claims_no_more_schedules_than_it_works_at_once` and
      `starts_taken_over_keep_no_other_schedule_from_being_worked` check the bound on a
      node's work, and `an_owner_goes_on_as_soon_as_the_store_answers_again` an outage.
    - _Requirements: 31.20, 31.21, 31.25_
  - [x] 42.2 Store each decision before sending, and each outcome after
    - DONE. `crates/tokeira-runtime/src/schedule/pass.rs`. Property 48 is
      `a_node_that_stops_anywhere_changes_no_outcome`, which stops a node at each of its
      store calls, and `two_nodes_that_stop_one_after_the_other_change_no_outcome`. Each
      overlap policy runs with both.
      `london_quarters_run_once_each_through_restarts_on_the_nights_the_clocks_change`
      changes the node on both nights of the year.
      `a_node_whose_clock_is_wrong_starts_everything_on_time` sets a node's clock wrong,
      and `a_store_clock_that_is_set_back_repeats_no_time` the store's.
      `a_new_owner_goes_on_with_a_range_that_was_being_sent`,
      `a_new_owner_finds_the_run_of_a_start_although_it_has_closed` and
      `a_refused_start_leaves_its_place_to_the_one_behind_it` check what a pass finds of
      the one before.
    - _Requirements: 31.9, 31.10, 31.19, 31.20_
  - [x] 42.3 Serve every request on every node
    - DONE. `crates/tokeira-runtime/src/schedule/store.rs`.
      `every_node_shows_what_was_accepted_while_the_owner_is_in_a_start`,
      `a_request_repeated_on_another_node_is_done_once`,
      `an_update_that_comes_between_a_decision_and_its_commit_follows_it`,
      `a_pause_beside_a_decision_leaves_both_steps_in_the_token`,
      `a_trigger_that_comes_during_a_commit_repeats_none_before_it`,
      `a_schedule_created_again_during_a_start_knows_nothing_of_it` and
      `a_node_without_background_work_accepts_everything_and_drives_nothing`. The owner
      learns of a request in two ways:
      `an_owner_hears_of_a_request_by_its_look_and_by_its_renewal`, and
      `an_owner_that_is_asked_during_its_commit_looks_again_at_once`.
    - _Requirements: 27.8, 31.22, 31.23, 31.24_
  - [x] 42.4 Remove schedules at the end of their retention and with their namespace
    - DONE. `a_trigger_that_comes_before_the_removal_saves_the_schedule` and
      `a_deleted_namespace_leaves_no_schedule_and_no_driver`.
    - _Requirements: 15.8, 31.26_
- [x] 43. Start and stop workflows whose home is on another node
  - [x] 43.1 Have the owner of the home do what a schedule has in flight
    - DONE. `crates/tokeira-runtime/src/schedule/forward.rs`. Property 49 is
      `a_home_on_another_node_changes_no_outcome`, which runs every overlap policy with
      each fault at each of the first three calls, and compares the histories.
      `a_call_that_arrives_after_the_lease_has_moved_makes_no_second_run`,
      `a_call_for_a_deleted_schedule_starts_nothing` and
      `an_owner_does_only_what_the_schedule_has_in_flight` send calls that come late or
      name something else, and `an_owner_that_finds_nothing_decides_nothing` checks what
      follows from such an answer. `a_start_follows_its_home` lets the home have no owner, an old
      one or one that doesn't know the call, and then moves it.
      `a_start_that_the_owner_refuses_is_not_sent_again` and
      `a_node_without_others_waits_for_the_home_and_says_why` check the rest.
    - _Requirements: 31.4, 31.27, 31.28_
  - [x] 43.2 Carry the call between nodes
    - DONE. `proto/tokeira/internal/runtime/v1/schedule.proto` and
      `crates/tokeira-edge/src/grpc/schedule_delivery.rs`.
      `a_schedule_starts_and_stops_workflows_whose_home_is_on_another_node` runs a schedule
      through the real service and client.
      `credentials_and_size_are_checked_before_an_action_is_read` and
      `schedule_credentials_are_purpose_and_cluster_scoped` check who may call,
      `a_busy_owner_lets_calls_wait` the bound, and `a_call_that_fails_is_no_verdict` and
      `an_answer_that_does_not_fit_is_no_verdict` what is tried again.
    - _Requirements: 31.27, 31.28, 31.29_
- [x] 44. Follow new time zone data
  - [x] 44.1 Keep apart which local times are over under each version of the data
    - DONE. `crates/tokeira-runtime/src/schedule/turns.rs`, and `ScheduleClock` in the
      stored record. Property 50 is `prop_each_local_time_runs_once_across_releases` and
      `prop_a_reading_stands_for_its_zone`. The tests run nodes whose data has another rule
      for the same zone: `a_time_that_newer_data_moves_runs_when_the_clock_shows_it`,
      `a_time_that_has_run_doesnt_run_again`,
      `a_time_that_newer_data_puts_into_the_past_still_runs`,
      `a_node_that_stops_before_its_walk_decides_nothing`,
      `a_time_whose_instant_was_left_out_still_runs`,
      `a_time_that_waits_for_its_jitter_moves_too`,
      `hourly_times_run_once_when_the_clock_moves`, `an_interval_keeps_its_rhythm`,
      `newer_data_makes_up_for_nothing_in_a_pause` and
      `an_update_repeats_a_time_only_with_another_spec`.
      `newer_data_takes_no_time_from_a_change` and
      `a_pause_covers_no_time_that_was_still_to_come_at_its_end` move a time to before a
      create, an update and the end of a pause.
      `a_time_that_newer_data_moved_isnt_missed`,
      `a_time_that_nobody_started_in_its_window_is_missed_under_newer_data_too`,
      `a_moved_time_keeps_its_old_instant_until_a_walk`,
      `a_time_that_newer_data_moves_into_a_wait_runs_too`,
      `an_update_leaves_a_time_that_waits_for_its_jitter` and
      `an_exclusion_follows_the_clock_of_the_data` check the rest.
    - _Requirements: 27.12, 31.30, 31.31_
  - [x] 44.2 Look at each schedule that follows a zone once a day
    - DONE. `the_daily_look_changes_nothing_that_a_client_sees`,
      `next_times_follow_the_data_of_the_node_that_shows_them` and
      `a_node_doesnt_show_a_time_that_ran_under_other_data`.
    - _Requirements: 31.30, 31.32_
  - [x] 44.3 Leave a zone that a node doesn't know to the others
    - DONE. `a_node_leaves_a_zone_it_doesnt_know_to_the_others`,
      `a_node_leaves_an_update_with_an_unknown_zone_to_the_others`,
      `a_schedule_whose_zone_nobody_knows_takes_only_requests` and
      `a_definition_changes_while_nobody_knows_the_zone`. When it is left and taken:
      `an_offer_lasts_until_nobody_has_touched_the_schedule_for_five_seconds`,
      `many_schedules_in_an_unknown_zone_take_their_requests`,
      `requests_dont_keep_a_schedule_in_an_unknown_zone_waiting` and
      `an_offer_ends_when_the_node_finds_the_zone`. Once a node knows the zone:
      `a_list_shows_the_next_times_again_once_a_node_knows_the_zone` and
      `a_time_soon_after_a_node_without_the_zone_is_on_time`. At the edge,
      `describe_says_why_a_schedule_takes_no_actions`.
    - _Requirements: 31.33_
  - [x] 44.4 Take the times from the zone data that a spec carries
    - DONE. `crates/tokeira-runtime/src/schedule/zone_file.rs`.
      `supplied_zone_data_gives_the_times` runs such a schedule. In `tests/zone_files.rs`,
      `a_real_file_reads_like_the_zone_it_is_from`,
      `an_odd_file_is_read_as_v1_32_0_reads_it`,
      `a_file_that_leaves_the_times_open_is_refused`,
      `a_change_that_leaves_the_offset_moves_no_time`,
      `a_file_of_changes_that_change_nothing_is_searched_quickly`,
      `prop_a_file_says_what_the_clock_shows`,
      `prop_a_change_to_the_same_offset_moves_no_time` and
      `prop_a_search_moves_on_in_any_file` check the reader. A spec and its copies read
      their file once (`copies_of_a_file_are_read_once`).
    - _Requirements: 31.34_

## Task Dependency Graph

```json
{
  "1.1": [], "1.2": ["1.1"], "1.3": ["1.2"], "1.4": [], "1.5": ["1.4"],
  "1.6": [], "1.7": ["1.6"], "1.8": ["1.7"], "1.9": [], "1.10": ["1.9"],
  "1.11": ["1.9"], "1.12": ["1.10", "1.11"], "1.13": [], "1.14": ["1.13"],
  "1.15": [], "1.16": [], "1.17": [], "1.18": ["1.15", "1.16", "1.17"],
  "1.19": ["1.3", "1.5", "1.8", "1.12", "1.14", "1.18"],
  "1.20": ["1.7", "1.15"], "1.21": [], "1.22": ["1.20", "1.21"],
  "1.23": ["1.21"], "1.24": ["1.23"],
  "2.1": ["1.19"], "2.2": ["2.1"],
  "3.1": ["1.19"], "3.2": ["3.1"], "3.3": ["5.3"], "3.4": ["3.3"], "3.5": [], "3.6": ["3.5"],
  "3.7": ["1.19"], "3.8": ["3.7"], "3.9": ["3.2", "3.4", "3.6", "3.8", "3.10", "3.11", "3.12", "3.13"],
  "3.10": ["3.3"], "3.11": ["3.3"], "3.12": [], "3.13": [],
  "4.1": ["1.19"], "4.2": ["4.1"], "4.3": ["4.1"], "4.4": ["4.2"], "4.5": ["4.3", "4.4"],
  "5.1": [], "5.2": ["1.11", "2.1"], "5.3": [], "5.4": ["1.19"], "5.5": ["2.2", "3.9", "4.5", "5.1", "5.2", "5.4", "6.5"],
  "6.1": [], "6.2": ["6.1"], "6.3": ["6.2"], "6.4": ["6.3"], "6.5": ["6.4"],
  "7.1": [], "7.2": ["7.1"],
  "8.1": [], "8.2": ["8.1"], "8.3": ["8.2"],
  "9.1": [], "9.2": ["9.1"], "9.3": ["9.2"],
  "10.1": ["9.3"], "10.2": ["10.1"],
  "11.1": ["10.2"], "11.2": ["11.1"], "11.3": ["11.1"], "11.4": ["11.2", "11.3"],
  "11.5": ["11.4"], "11.6": ["11.5"], "11.7": ["11.6"], "11.8": ["11.7"], "11.9": ["11.8"], "11.10": ["11.9"],
  "12.1": ["11.10"], "12.2": ["11.10"], "12.3": ["11.8"],
  "12.4": [], "12.5": [], "12.6": ["11.8"], "12.7": ["12.1", "12.2"],
  "12.8": ["12.4"], "12.9": ["12.7"], "12.10": ["12.7"], "12.11": ["12.9"],
  "12.12": [], "12.13": ["12.12"], "12.14": ["12.13"],
  "13.1": [], "13.2": ["13.1"], "13.3": ["13.2"],
  "25.1": ["1.30"], "25.2": ["1.29"], "25.3": ["25.1"],
  "25.4": ["25.1"], "25.5": ["25.1"], "25.6": ["25.5"],
  "25.7": [], "25.8": ["25.4"], "25.9": ["25.7"], "25.10": ["25.6"],
  "25.11": ["25.5"], "25.12": ["25.5"], "25.13": ["25.11"], "25.14": ["25.9"],
  "26.1": [], "26.2": [], "26.3": ["26.2"], "26.4": ["26.3"], "26.5": [],
  "26.6": ["26.1", "26.2", "26.3", "26.4", "26.5"],
  "27.1": ["26.6"], "27.2": ["27.1"], "27.3": ["26.6"], "27.4": ["27.2"], "27.5": ["26.6"],
  "27.6": [], "27.7": ["27.2", "27.5"],
  "27.8": ["27.1", "27.2", "27.3", "27.4", "27.5", "27.6", "27.7"],
  "28.1": ["27.8"], "28.2": ["27.6"], "28.3": ["27.6"], "28.4": ["27.2"],
  "28.5": ["27.1"], "28.6": ["27.7", "28.1", "28.4"],
  "28.7": ["28.1", "28.2", "28.3", "28.4", "28.5", "28.6"],
  "29.1": ["28.4"], "29.2": ["28.4"], "29.3": ["28.2"], "29.4": ["28.2", "28.3"],
  "29.5": ["28.1"], "29.6": ["28.6", "29.1", "29.2"],
  "29.7": ["29.1", "29.2", "29.3", "29.4", "29.5", "29.6"],
  "29.8": ["29.4"], "29.9": ["29.1", "29.4", "29.6"],
  "30.1": ["29.8", "29.9"], "30.2": [], "30.3": ["30.2"],
  "30.4": ["30.3"], "30.5": ["30.1"],
  "31.1": ["29.7"], "31.2": ["31.1"], "31.3": ["30.5"], "31.4": ["30.4"],
  "31.5": ["31.3"],
  "32.1": ["31.5"], "32.2": ["32.1", "31.4"],
  "32.3": ["32.1"], "32.4": ["32.3"], "32.5": ["32.2"], "32.6": ["32.2", "32.4"],
  "32.7": ["32.6"], "32.8": ["32.4", "32.7"], "32.9": ["32.3", "32.8"],
  "32.10": ["32.9"], "32.11": ["32.6", "32.10"],
  "32.12": ["32.10", "32.11"], "32.13": ["32.10", "32.11"], "32.14": ["32.10"],
  "32.15": ["32.14"],
  "33.1": ["32.11"], "33.2": ["32.4"], "33.3": ["29.3"],
  "34.1": ["31.1"], "34.2": ["34.1", "31.4", "33.2"], "34.3": ["34.2"],
  "35.1": ["32.13", "33.1"], "35.2": ["35.1"],
  "36.1": ["35.2"], "36.2": ["36.1"], "36.3": ["36.2"],
  "37.1": ["36.3"], "37.2": ["37.1"], "37.3": ["37.2"], "37.4": ["28.1"],
  "38.1": ["37.3"], "38.2": ["38.1"], "38.3": ["38.2"], "38.4": ["37.4"],
  "39.1": ["36.2"], "39.2": ["39.1", "38.2"], "39.3": ["38.4"],
  "40.1": ["39.1"], "40.2": ["40.1"], "40.3": ["40.2"], "40.4": ["40.1"],
  "40.5": ["40.1"],
  "41.1": ["40.5"], "41.2": ["41.1"], "41.3": ["41.2"], "41.4": ["41.3"],
  "41.5": ["41.3", "40.4"],
  "42.1": ["41.4"], "42.2": ["42.1"], "42.3": ["42.1", "41.5"], "42.4": ["42.2", "42.3"],
  "43.1": ["42.2"], "43.2": ["43.1"],
  "44.1": ["41.2"], "44.2": ["44.1", "41.4"], "44.3": ["44.1"], "44.4": ["44.2"]
}
```

## Notes

- Slices: Phase A = tasks 1.x; Phase B = 2.x; Phase C = 3.x plus 5.3; Phase D+E =
  4.x plus 5.1, 5.2, 5.4, 5.5. The kernel changes only for the continue-as-new
  backoff (the envelope in Phase A, task 1.4, and the pure lifetime function a Phase B
  review correction adds beside it), for the update callback check that a Phase B
  review correction places after the update limits, and for two refusals in existing
  validation: a reserved queue on an activity's schedule or options update, and an
  update response without an outcome (tasks 1.28 and 1.29). Task 25.2 adds the
  completion with an empty outcome.
- Task 3.7 does not depend on Phase B: the schedule pause-interaction suites, the
  only ones that needed the pause override, are outside this campaign
  (Requirement 11).
- The `TestHTTPAPIHeaders` leaf is not a D6 defect; it is re-verified at the claim
  flip by the umbrella spec.

### Phase A validation and review checkpoint — 2026-09-15

- Requirements 1–9 are implemented, with Properties 1–12 and 20 exercised at
  100 or more cases per property. The approved amendments preserve zero as an
  unlimited update budget, require the complete interpolated limit message, and
  bound truncated status text to at most 4000 bytes without splitting a code point.
- Task 1.4 is complete. The wording correction was approved on 2026-09-29 and
  applied to A2 and the task description: Requirement 2.1 and
  `service/history/historybuilder/event_factory.go:476-499 @ v1.32.0` preserve
  the requested backoff in the close event; the successor's minimum delay belongs
  at runtime construction (`service/history/workflow/mutable_state_impl.go:2778-2794,
  2868-2894 @ v1.32.0`). This aligns the design with the existing implementation.
- Task 1.19 completed on 2026-09-29. The target suites' measured outcomes and build
  validation
  are recorded in the [readiness ledger](../../../docs/readiness/conformance.md#temporal-v1320-successor-verification).
  Update-with-start had deadlocked in the fork's metrics capture shim after
  the correct total-update-limit rejection: the corpus opens a second capture
  while retaining the failed request's first capture until cleanup
  (`tests/update_workflow_test.go:4982, 5805-5807 @ v1.32.0`). The separately approved
  shim correction retains isolation between clusters while supporting overlapping
  windows within one cluster, with once-only freezing and lock release. Four
  regression tests each passed 75 times under the race detector at 1, 4, and 8
  logical CPUs; full shim race tests, focused Go vet, and the fork's
  `make lint-code` also passed. The shim change is fork commit
  `5d6ceeed1e560a4e2c6f39a7d0377ea3a95fcc58`. Three fresh
  update-with-start runs each produced 26 pass / 0 fail / 1 existing skip, with
  identical leaf outcomes. No corpus body or skip registry was changed.
- Devbox validation is green: nightly formatting verification, `cargo lint --locked`,
  `cargo check --workspace --locked`, `cargo nextest run --workspace --locked --no-fail-fast`
  (3,392 passed, 2 skipped), `cargo test --workspace --doc --locked`, and
  `RUSTDOCFLAGS="-D warnings" cargo doc --workspace --no-deps --locked`.
  The full gRPC property module additionally passes 35 properties with
  `PROPTEST_CASES=1024`; focused conformance-feature properties also pass.
- `cargo run -p compatibility-docs --locked -- check-temporal` confirms the
  configuration ledger and generated documentation agree. The offline link check
  passes for tracked Markdown. The broad local glob also scans ignored build and
  old evidence files and reports three pre-existing missing local links there.
- Regression fixtures now reflect nil-map omission, nil memo upserts as deletion,
  and the already-started failure's start request id and chain head. The wire
  golden changes only those two fields on its three transport surfaces; status
  codes, text, and other metadata are unchanged.
- Admission counts distinct completed ids from durable history under the loaded
  snapshot boundary, alongside admitted/pending ids. This preserves correctness
  after legacy completions and cold replay without a second kernel state change;
  the tradeoff is a history scan for each new update id.

### Phase B gate and review corrections — 2026-12-08

- Describe keeps `memo` and `search_attributes`. `1.32.0` sets both messages on
  every `DescribeWorkflowExecution` response
  (`service/history/api/describeworkflow/api.go:254-259 @ v1.32.0`); only the
  start, continue-as-new and child-start events omit an all-nil map. Clients read
  the describe maps without a presence check: the corpus at
  `tests/advanced_visibility_test.go:2715` and the Go SDK at
  `internal/internal_workflow_client.go:2679` (`go.temporal.io/sdk` v1.44.0, reached
  from `TestWFTFailureReportedProblemsTestSuite`) both panicked on an absent
  message. Requirement 6.4 now covers history events only, Requirement 6.6 states
  the describe rule, and Property 10 checks both shapes.
- Tasks 2.1 and 2.2 are complete. `crates/tokeira-edge/src/workflow_pause.rs` admits
  pause and unpause, Property 13 runs 256 cases against a reference model of the
  order, and two gRPC tests cover the stock rejection and the length order against
  a workflow that does not exist. `1.32.0` validates the namespace in its interceptor
  chain before the pause handler checks the gate, and checks the pause field lengths
  in history after that (`common/rpc/interceptor/namespace_validator.go:202-219`,
  `service/frontend/workflow_handler.go:7547-7556`,
  `service/history/api/pauseworkflow/api.go:23-36 @ v1.32.0`). B1, Requirements 10.1
  and 10.3, the Data Models row and the Error Handling rows state that order and
  the edge consult site; the Non-goals exclude a `tokeira-config` setting.
- Task 5.2 lands with 2.1. The bridge and the ledger must agree on every `Wired` key
  (`validate_conformance`, `crates/tokeira-compatibility/src/configuration.rs`), so
  `frontend.WorkflowPauseEnabled` became a conformance-only override owned by this
  spec in the same change; the backlinks row was already in place from Phase A.
  `check-temporal` is clean.
- Continue-as-new lifetime (review correction). `1.32.0` measures the closing run's
  lifetime from its execution time once that has passed and from its start while the
  execution time is still ahead, never negative
  (`service/history/workflow/mutable_state_impl.go:2872-2879 @ v1.32.0`). The
  runtime measured only from the execution time, so a run closing before its delayed
  first task held its successor for the whole minimum interval. The kernel's pure
  `continue_as_new_lifetime` and `continue_as_new_successor_backoff` now carry the
  rule for the continue-as-new, retry and cron successors; Property 2 covers the
  fallback and a runtime unit test covers the retry and cron successors.
- The continue-as-new text in both documents states the envelope as built
  (`WorkflowCommand::ContinueAsNewWithBackoff`, task 1.4) in place of the field the
  first draft planned.
- A7 names where the eager guards live as built (task 1.16): the kernel's completion
  transition applies the versioning guard and `start_completion_activity` the pause
  guard (`workflow_task_completed_handler.go:528-550 @ v1.32.0`).
- Update-with-start start legs (review correction to tasks 1.7 and 1.8). `1.32.0`'s
  history service names a chain head only on the start of a new run; a leg that
  applied the update to the running run carries the start link and an empty
  `first_execution_run_id`, and a request whose update had already completed gets
  the stored outcome with no link on either leg
  (`service/history/api/multioperation/api.go:189-205, 333-339 @ v1.32.0`). The
  runtime result says which way the leg resolved (`update_already_completed`), and
  the edge translation builds each leg's shape. Requirement 1.2 now names
  `StartWorkflowExecution`, Requirement 1.8 and 3.7 are new, 3.5 adds the empty
  chain head, and Properties 1 and 5 state the split. Property 5 covers all three
  legs; a runtime test answers an already-completed update without a change.
- Status truncation reaches the details (review correction to task 1.17). `1.32.0`
  truncates the message of the status proto that also carries the details
  (`common/rpc/interceptor/service_error_interceptor.go:54-63 @ v1.32.0`), so the
  `google.rpc.Status` in `grpc-status-details-bin` carries the truncated message
  too. `StatusMessageLimit` rewrites that embedded message and leaves the code and
  every detail as they were; details that are not exactly a status pass through.
  Requirement 9.2, A8 and Property 12 state it, and Property 12 checks the
  embedded status.
- Update callbacks refused last (review correction to tasks 1.15 and 1.18). `1.32.0`
  refuses callbacks without a request id as the last of a new update's request
  checks, after the update limits, and when attaching to an update the running
  workflow already knows (`service/history/workflow/update/update.go:320-334,
  384-395`, `validation.go:47-69 @ v1.32.0`); the edge refused them before any of
  that. The edge now carries the fact, the kernel refuses a new id after
  `check_update_admission`, and the runtime refuses a known id on a running workflow
  after its refusals. Update-with-start refuses on every leg but an already completed
  update, and on a leg that does not attach before conflict resolution acts
  (`service/history/api/startworkflow/api.go:254-271 @ v1.32.0`). Requirement 7.1
  states the order and 7.4 the update-with-start legs; A6, Property 11 and the Error
  Handling row follow. Property 11 runs at the kernel against the limits, at the
  runtime against the refusals and limits, and at the edge on the translation and
  both status shapes.
- Backlink flush gating (review correction to tasks 1.11 and 1.12). `1.32.0` resolves
  a buffered signal backlink at a flush only while the override is on:
  `updatePendingEventIDs` reaches the backlinks only behind
  `ChasmSignalBacklinksEnabled`, and describe reports them as they stand
  (`service/history/workflow/mutable_state_impl.go:8621-8643`,
  `service/history/api/describeworkflow/api.go:295-307 @ v1.32.0`). A reset's close
  resolved them with the override off; with it off, `signal_backlinks` now records
  and resolves nothing at any flush. Requirements 5.5 and 5.7, the design's
  request-id paragraph and Property 9 state it. Property 9's tests cover a workflow
  task's flush and a reset, with the override on or off when the signal is buffered
  and when it is flushed.
- Pause scope (amendment to Phase B, Requirement 11 and Property 14). This campaign's
  claim for workflow pause is the stock refusal and the validation order, tasks
  2.1–2.2. Production keeps `frontend.WorkflowPauseEnabled` off, as `1.31.0` and
  `1.32.0` do by default (`common/dynamicconfig/constants.go:3634-3638 @ v1.32.0`);
  only the conformance harness can turn it on, and pause is refused while it is off.
  `1.32.0`'s further pause behaviour stays outside the claim: the 17 tests that
  `tests/pause_workflow_execution_test.go` has at `1.32.0` beyond the 7 it has at
  `1.31.0`, and `TestScheduleV1WorkflowPauseInteraction` and
  `TestScheduleCHASMWorkflowPauseInteraction`, which exist only at `1.32.0`. They are
  Registry_Skips through task 5.1. Of the 7 tests the suite shares with `1.31.0`,
  the two validation tests check tasks 2.1–2.2, and the paused path the other five
  exercise is fixed outside this campaign. Tasks 2.3–2.6 are withdrawn, the two
  schedule suites leave task 3.9, Requirement 11 states the boundary, Property 14 is
  unused, and B2 says what Phase B leaves out.

### Phase B review follow-up — 2026-12-09

- Callbacks attached to a known update stay with D5 (Requirement 7.5, A6). In stock
  configuration `1.32.0` attaches callbacks that carry a request id to an update it
  has sent or accepted, and records each request in a `WorkflowExecutionOptionsUpdated`
  event; only registration is gated
  (`service/history/workflow/update/update.go:384-499`,
  `service/history/workflow/mutable_state_impl.go:3355-3372 @ v1.32.0`). Tokeira
  writes no such event, and the `accepted_request` of its accepted event keeps no
  `request_id`, `completion_callbacks` or `links`. D6 builds neither.
- Pause and unpause with no workflow id get the refusal of `1.32.0`'s workflow
  lease, `INVALID_ARGUMENT` `"Can't load workflow execution.  WorkflowId not set."`,
  after the gate and the lengths (`service/history/workflow/cache/cache.go:188-190,
  442-449 @ v1.32.0`). Requirement 10.5, B1 and an Error Handling row state it. The
  gRPC test checks the message and that an over-long field is refused first; a second
  gRPC test checks that an unknown namespace is refused before the gate.
- `StatusMessageLimit` rewrites the details only when they are exactly a status, as A8
  states: bytes that decode as one but re-encode differently hold fields the mirror
  does not declare, and pass through unchanged, since `1.32.0` keeps every field but
  the message (`service_error_interceptor.go:54-63 @ v1.32.0`). A unit test sends such
  bytes; another checks that Tokeira's own statuses still carry the truncated message.
- Property 11 at the kernel ranges over the total update limit too, so the kernel
  checks that every update limit, in flight, total and payload, comes before the
  callback refusal (`service/history/workflow/update/registry.go:226-236, 391-453
  @ v1.32.0`).
- Citations. Requirements 1.1 and 1.8, the contract table and A3 cite the new-start
  response at `startworkflow/api.go:226-232` beside the terminate-then-start response
  at `:543-549`, and the contract table names `:817` as `generateResponse`'s non-eager
  return beside its eager one at `:846`. Requirements 10.1 and 10.2 cite
  `tests/pause_workflow_execution_test.go:1129-1145, 1152-1205` and the unpause checks
  at `workflow_handler.go:7581-7590, 7592-7595`. The `frontend.WorkflowPauseEnabled`
  declarations are `constants.go:3634-3638 @ v1.32.0` and `:3229-3233 @ v1.31.0`.
  Requirement 15.5 cites the scheduler's chain following and the schedule tests that
  stay in the claim. The phase list names both phases that change the kernel, and the
  `TemporalPauseInfo` row takes no D6 change, per Requirement 11.
- In the umbrella spec, workflow-task-failed cause 39 is a `No-op` row, never emitted
  while pause is off, and the pin, trailer-check and checkpoint lines name the pins at
  `pinned.rs:18, 20, 26` and the `bumpTrailer` check of the Dagger `ci` module.

### Update-with-start legs and the worker's update request — 2026-12-09

- Tasks 1.20–1.22 are complete. `1.32.0` returns a stored update outcome only from the
  update's completion: `GetUpdateOutcome` fails for an update the run admitted or
  accepted and never completed, and the rungs that use an existing run (the start's
  own request id, a known update, `USE_EXISTING`) apply only while it is running
  (`service/history/api/multioperation/api.go:183-233`;
  `service/history/workflow/mutable_state_impl.go:1535-1560 @ v1.32.0`). The runtime
  answered a closed run's accepted, never completed update from that run; that call
  now goes to the start, as Requirement 3.8 and A3 state.
- Every call that goes to the start meets one order. The starter's `prepare` checks
  the start and its pinned version; `prepareNewWorkflow` builds the new run, whose
  lease callback applies the update to it, so the update's limits (of which only the
  in-flight payload limit can refuse, against the request alone) and its request
  checks, the callbacks refusal among them, come next; only then does the start meet
  an existing run, where `handleConflict` deduplicates the start or applies the ID
  policies (`service/history/api/startworkflow/api.go:119-160, 182-221, 254-271,
  324-382`; `multioperation/api.go:235-283`;
  `service/history/workflow/update/registry.go:226-236, 415-436`;
  `service/history/workflow/update/update.go:320-334 @ v1.32.0`). The runtime makes
  these checks in that order on every such call, a closed run's included, and keeps
  Tokeira's own refusal after the ID policies, where a run is about to start.
  Requirement 3.9 states the order, and Requirement 7.4 and A6 place the callbacks
  refusal in it.
- A closed run started by the start's request id deduplicates the start, and
  `startAndUpdateWorkflow` answers any outcome but `StartNew` with the start leg's
  `UNAVAILABLE` `"Workflow was not started: StartDeduped"`, the update aborted; the
  frontend sets the top-level message (`multioperation/api.go:27, 354-367`;
  `startworkflow/api.go:338-359, 887-900`;
  `service/frontend/workflow_handler.go:788-796 @ v1.32.0`). The runtime answers
  `MultiOperationError::StartDeduped` there in place of applying the update to the
  closed run, and the edge maps it to that status (Requirement 3.10). Requirement
  3.10 also states that `1.32.0`'s single frontend retry of the call gets the same
  answer.
- The worker's update request is the request as sent (task 1.21, Requirement 19).
  `Update.Admit` keeps the admitted request whole and `Update.Send` sends it as the
  message body, and the frontend passes the request through untouched
  (`service/history/workflow/update/update.go:320-352, 563-591`;
  `service/frontend/workflow_handler.go:5428-5479 @ v1.32.0`). The edge builds one
  `AdmittedUpdateRequest` on both update paths, the registry keeps it with the
  update, and `update_message` builds every worker message from it.
- Property 21 and Property 22 run 100 cases each in
  `crates/tokeira-runtime/tests/runtime_update_refusals.rs`: Property 21 over closed
  runs that never saw the update, admitted it, accepted it or completed it, and
  Property 22 with a pinned version absent from the task queue among its faults.
  Property 23 runs 100 cases over three update paths in
  `crates/tokeira-runtime/tests/runtime_update.rs` and 128 cases in
  `crates/tokeira-edge/src/grpc/fidelity_properties.rs`, where the request the worker
  receives is compared with the accepted event's, a worker's echo and the admitted
  event's, over requests with no arguments, empty arguments and payloads with
  metadata. Example tests pair each
  refusal with the next over the start paths, the pinned version's refusal included,
  answer a closed run that accepted and never completed the update, check over gRPC
  the `StartDeduped` status and the start's checks answered ahead of it, and decode
  the worker's request after both edge update paths, with a second caller attached
  under another header, and compare it with the accepted event the acceptance
  writes.
- Tasks 1.23 and 1.24 are complete (Requirement 20, A10). The accepted event records
  the request as admitted, or none where an admitted event of the run carries the
  update; the completed event records the worker's response meta; a reset reapplies
  requests whole (`service/history/workflow/update/update.go:625-647, 775-785`;
  `service/history/workflow/update/registry.go:189-204, 238-281`;
  `service/history/historybuilder/event_factory.go:432-474`;
  `service/history/ndc/workflow_resetter.go:970-1013 @ v1.32.0`). The three event
  forms are appended to `HistoryEventKind`. A stored batch holds the earlier form in
  the place of each, so that release 0.9.1 can read it, and the rest beside it.
  Property 24 runs 256 cases in
  `crates/tokeira-kernel/tests/admitted_updates_after_restart.rs` and 256 over reset
  reapply in `crates/tokeira-runtime/src/lane/tests/reset_reapply_updates.rs`.
  An example test beside Property 24 in the kernel refuses an acceptance without a
  request for an update no admitted event carries (Requirement 20.11;
  `service/history/workflow/update/registry.go:255-264 @ v1.32.0`).
  Property 25 is the two literal-bytes fixtures in
  `crates/tokeira-storage/src/dsql/codec.rs`, one of the earlier forms and one of
  the three that carry the request, and the rendering test in
  `crates/tokeira-edge/src/translate/history_serializer.rs`. A unit test in
  `crates/tokeira-kernel/src/payload_size.rs` covers the buffered size.
- Requirement 6.5 and A5 cite `isNilPayload` at its `v1.32.0` lines
  (`common/payload/payload.go:90-95`). The `api-conformance-multi-operation`
  Requirement 1.6 states the same update-with-start contract.

### Reset linkage, chain reapply and batch reset

- Tasks 4.1–4.4 and 4.6 are complete. The base run already recorded `reset_run_id` in
  the reset's publication, as `1.31.0` and `1.32.0` do
  (`service/history/ndc/workflow_resetter.go:132 @ v1.32.0`); describe left it empty.
  `WorkflowExecutionDescription` now carries it to `WorkflowExtendedInfo`.
- Only two reset behaviours are new in `1.32.0`, and both are Requirement 16.2–16.3:
  a reset by run id succeeds with no current run (`1.31.0` answers `NotFound`,
  `service/history/api/resetworkflow/api.go:73-82 @ v1.31.0`), and the reapply walk
  stops at a deleted run (`1.31.0` fails the reset,
  `workflow_resetter.go:732-737 @ v1.31.0`). The runtime already admitted a missing
  current run; its walk failed on the absent run, which the Property 19 test shows by
  failing against that refusal.
- A batch reset forwards `post_reset_operations` and the reapply settings in `1.31.0`
  and `1.32.0` alike (`service/worker/batcher/activities.go:488-519 @ v1.31.0`,
  `:718-750 @ v1.32.0`). Tokeira translates the operations once when the batch starts
  and keeps a refusal for each workflow's reset to report, so the batch starts and
  every reset fails, as in both releases. The membership check of a pinned version
  stays per workflow, against each base run's task queue.
- The batch reset's derived request id is new in `1.32.0`, which `1.31.0` drew at
  random (`activities.go:513 @ v1.31.0`); Requirement 16.7 states it. The batch engine
  applies each listed execution once and has no per-item retry, so the derived id
  shows only when one job lists an execution twice.
- The describe backfill covers auto-upgrade overrides as well as pinned ones, and the
  deprecated `versioning_info.version`, as `AddV31VersioningInfoToV32` does
  (`common/worker_versioning/worker_versioning.go:1115-1144 @ v1.32.0`); Requirement
  16.5 states all three.
- `.kiro/specs/workflow-reset/` keeps its `1.31.0` criteria; Requirement 16 extends its
  Requirement 1 (missing current run) and Requirement 5.1 (chain walk) for `1.32.0`.
