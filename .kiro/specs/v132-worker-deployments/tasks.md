# Implementation Plan

Five groups, each one reviewable pull request on `compat/temporal-1.32`, landed in
order after this spec is approved. Every task cites the requirements it implements;
every design property has a property-test task carrying its tag. Corpus checkpoints
run the named suites on `tokeira/conformance-v1.32.0` three times against `tokeirad`
built with `--features conformance`.

- [x] 1. Overrides: one-time, unrecognised pinned behavior, partial masks, poll text
  - DONE. Override admission, routing, replay and worker checks are covered.
  - [x] 1.1 Kernel override forms
    - DONE. The kernel consumes a one-time target on an exact completion match.
    - Add `OneTime { target }` and `PinnedUnrecognised { version, behavior }` to the
      kernel `VersioningOverride`; extend `effective_deployment`, `effective_behavior`
      and `set_versioning_override` per the design table; clear a matching `OneTime`
      in `apply_wft_versioning` before the reported state is applied.
    - _Requirements: 2.1, 2.2, 2.3, 2.4, 2.5, 3.2_
  - [x] 1.2 Edge override translation
    - DONE. Describe and history preserve the oneof and unknown behavior number.
    - Replace `one_time_legacy_fallback` with the `OneTime` arm and its refusal text;
      add the `PinnedUnrecognised` arm; extend `checks_membership`; serialise both
      forms on describe and on history events.
    - _Requirements: 1.1, 1.2, 1.3, 1.4, 1.5, 3.1, 3.3_
  - [x] 1.3 Partial override masks
    - DONE. Both update paths defer mask errors until the merge.
    - Carry the partial-path fault to the merge. Check the deprecated pair first,
      after run, inference, structure and membership checks. Apply the same order
      per workflow in a batch (service/history/api/updateworkflowoptions/api.go:55-94,202-235 @ v1.32.0).
    - _Requirements: 4.1, 4.2, 4.3, 4.4_
  - [x] 1.4 Successor inheritance
    - DONE. Only pins cross runs. Eligible children can also inherit a pending move.
    - Continue-as-new, retry and cron inherit `Pinned` only; child inheritance adds
      `OneTime` under the same queue rule; `PinnedUnrecognised` is never inherited.
    - _Requirements: 2.7, 2.8, 3.3_
  - [x] 1.5 Close commands after an options update
    - DONE. Complete, fail and continue-as-new already refuse a stale close. The test checks history and the pending move.
    - Confirm a close command from a task started before a
      `WorkflowExecutionOptionsUpdated` event is refused "UnhandledCommand" and leaves
      the override Pending; fix if not.
    - _Requirements: 2.6, 2.9_
  - [x] 1.6 Poll deployment-options text
    - DONE. All three worker polls share the VERSIONED options check.
    - _Requirements: 8.1, 8.2_
  - [x] 1.6a Implied versions on direct and batch options updates
    - DONE. Membership runs outside the lane. Tests cover both pin forms, mask
      order, another run's progress during a registry read and a conflicting commit.
    - Check every nonzero behavior against the loaded run on each commit attempt.
      Cover all five outcomes and masks that select only priority.
    - _Requirements: 3.4, 3.5, 3.6, 3.7, 3.8, 3.9, 4.4_
  - [x] 1.6b Version refusals on ordinary and paginated completions
    - DONE. Both completion paths use the same ordered checks and error texts.
    - Share the three checks after task and pause checks and before commands.
    - _Requirements: 15.1, 15.2, 15.3, 15.4_
  - [x] 1.6c Example tests for refused completions
    - DONE. Tests cover stored snapshots, query and update waiters, task metrics,
      the started build, command lookups and a late speculative sticky reset.
      The update acceptance test counts run reads.
    - Compare stored state, history, the pending task and effects on each refusal.
    - _Requirements: 15.1, 15.2, 15.3, 15.4, 15.5, 15.6, 15.7_
  - [x] 1.6d Stored override compatibility
    - DONE. Fixed bytes cover all four stored variants and the implied pin marker.
    - Decode pinned, auto-upgrade and implied-pin values using fixed earlier bytes.
    - _Requirements: 2.1, 3.2_
  - [x] 1.6e Route starts and pending tasks through the effective override
    - DONE. A move releases even a same-build start pin. Workflow task, activity
      and continue-as-new polls verify the current build after completion.
    - _Requirements: 2.11, 2.12_
  - [x] 1.6f Redirect waiting activities on options and completion changes
    - DONE. Stamps fence old offers. Tests cover changed and unchanged options,
      move consumption, backoff, paused attempts and started activities.
    - _Requirements: 2.13_
  - [x] 1.7 Property test: Property 1 — one-time override lifecycle
    - DONE. Completion and replay agree on when the move clears.
    - Tag: `// Feature: v132-worker-deployments, Property 1: one-time override lifecycle`
    - _Requirements: 2.1, 2.3, 2.4, 2.5_
  - [x] 1.8 Property test: Property 2 — override inheritance table
    - DONE. Generated cases cover successor kinds and child eligibility.
    - Tag: `// Feature: v132-worker-deployments, Property 2: override inheritance table`
    - _Requirements: 2.7, 2.8, 3.3_
  - [x] 1.9 Property test: Property 3 — override admission
    - DONE. Generated wire forms check admission, targets and round trips.
    - Reference model: `ValidateVersioningOverrideStructure` and
      `GetOverrideTargetDeploymentVersion` @ v1.32.0.
    - Tag: `// Feature: v132-worker-deployments, Property 3: override admission`
    - _Requirements: 1.1, 1.3, 3.1, 3.2_
  - [x] 1.10 Property test: Property 4 — partial mask refusal
    - DONE. Generated paths check partial updates and deprecated-pair precedence.
    - Tag: `// Feature: v132-worker-deployments, Property 4: partial mask refusal`
    - _Requirements: 4.1, 4.2, 4.3, 4.4_
  - [x] 1.11 Property test: Property 9 — poll deployment options
    - DONE. Generated poll options check mode, fields and exact text.
    - Tag: `// Feature: v132-worker-deployments, Property 9: poll deployment options`
    - _Requirements: 8.1, 8.2_

- [x] 2. Explicit child override and reactivation on by default
  - DONE. Explicit child starts and status-based reactivation are covered.
  - [x] 2.1 Child command and initiated event carry the override
    - DONE. The kernel reports override errors after child attribute checks.
      History records the canonical oneof. Independently encoded batches with
      and without it pin decoding, and release 0.9.1 reads both, without the
      override.
    - Optional field on the kernel command and event; edge translation with the
      bad-attributes failure; serialiser writes the `v0.32` form.
    - _Requirements: 5.1, 5.2_
  - [x] 2.2 Runtime child start honours the override
    - DONE. Child admission checks the child queue and skips inheritance for
      explicit choices. Startup retries and reserved seeds check membership.
      Only a miss records the invalid-override cause.
    - Skip inheritance when present; membership check on the child queue; record the
      invalid-override cause on a miss.
    - _Requirements: 5.3, 5.4, 5.5_
  - [x] 2.3 Reactivation once per drained period
    - DONE. Reactivation defaults on and runs asynchronously after commit.
      Options use the committed target. Tests cover a concurrent clear,
      priority-only updates, no-ops and first-task delivery during a stalled
      write. Concurrent starts share one attempt per version. Tests count
      reads and writes across queues. Each start carries its own generation
      through commit. Tests cover a newer drain during a priority change,
      out-of-order reads, waiting requests without a generation, shared
      failures, replacement reads, eviction, timeout and cancellation.
    - Constant `true` default; remove the TTL cache, its map and the retired key;
      use the request's eligibility and check for `INACTIVE` or `DRAINED` at
      the write for every Override_Target, including child starts.
    - _Requirements: 5.6, 6.1, 6.2, 6.3, 6.4, 6.5, 6.6, 6.7_
  - [x] 2.4 Denominator amendments
    - DONE. The classification and generated configuration reference pin
      `history.versionMembershipCacheMaxSize` at 10,000 queue entries and
      record the reactivation default and retired timer.
    - `history.enableVersionReactivationSignals` default `true`;
      `history.versionReactivationSignalCacheTTL` removed;
      `worker.reactivationSignalDedupCacheMaxSize` and
      `matching.enableWorkerDeploymentVersionDemotionSignal` classified as not
      adopted with this spec as owner; `check-temporal` clean.
    - _Requirements: 6.1, 6.6, 6.7, 9.1_
  - [x] 2.5 Property test: Property 5 — reactivation once per drained period
    - DONE. Concurrent writes check the committed generation across repeated
      drains, ineligible statuses and deletion.
    - Tag: `// Feature: v132-worker-deployments, Property 5: reactivation once per drained period`
    - _Requirements: 6.2, 6.3, 6.4_
  - [x] 2.6 Property test: Property 7 — child override outcome
    - DONE. Generated gRPC commands check both failure paths, the initiated
      event, inheritance, the child start and reactivation. Status assertions
      wait for the in-memory executor to finish all runnable writes.
    - Tag: `// Feature: v132-worker-deployments, Property 7: child override outcome`
    - _Requirements: 5.1, 5.2, 5.3, 5.4_
  - [x] 2.7 Amend `.kiro/specs/worker-deployments/requirements.md` Requirement 14 per
    the design table.
    - DONE. The membership and reactivation contract states the enabled
      default, qualifying targets, generation checks across drains, the
      queue cache bound, read failures and exclusions.
    - _Requirements: 6.1–6.7_

- [x] 3. Revision-based target-change notification
  - DONE. Pinned workflows keep outstanding notifications across stale and inline starts.
  - [x] 3.1 Lineage revisions and the start request
    - DONE. Routed starts use the selected revision. Other starts use `-1` with the current setting.
      State section 13 and snapshot version 9 retain the revisions. Frozen
      fixtures cover the earlier batches, the section that holds the
      revisions and snapshot 8.
    - Add the two revision fields and `target_revision_number`; the runtime fills it
      from the routing answer; inline, eager and reset starts pass `-1` with the
      setting in force.
    - _Requirements: 7.1, 7.2_
  - [x] 3.2 Six-step decision and the started flag
    - DONE. The kernel applies override precedence and revision ordering before computing the flag.
    - _Requirements: 7.3, 7.4, 2.10_
  - [x] 3.3 `DeclinedTargetVersionUpgrade.revision_number` on the successor's
    started event.
    - DONE. Retry and cron publish the started decline. State retains it only with an inherited pin.
    - _Requirements: 7.2_
  - [x] 3.4 Property test: Property 6 — notification revision order
    - DONE. Generated starts check both targets, revisions and flag against the model and replay.
    - Reference model: `workflow_task_state_machine.go:491-541, 883-887 @ v1.32.0`.
    - Tag: `// Feature: v132-worker-deployments, Property 6: notification revision order`
    - _Requirements: 7.1, 7.3, 7.4_
  - [x] 3.5 Amend `.kiro/specs/worker-deployments/requirements.md` Requirement 15 per
    the design table.
    - DONE. The matching and decline rules use routing revisions. Property 22 points to the revision tests.
    - _Requirements: 7.3_
  - [x] 3.6 Store the routing delivered to each task queue name and type
    - DONE. One conditional write covers membership, delivery and removal.
      Versioned registry and snapshot tests cover earlier documents, unknown
      versions, corruption, restart and the recovery counter. The indexed
      table fits the maximum membership fixture. The size guard rejects
      one byte over the limit. The design explains when reconstructing
      deliveries on upgrade makes a write exceed the limit.
    - _Requirements: 16.1–16.7, 16.12, 16.13, 16.16_
  - [x] 3.7 Use queue deliveries for routing and notification
    - DONE. Tests cover forced ramps, declines, both registration race
      orders, activity dispatch and backlog, Nexus dispatch and describes.
      Concurrent reads share a listing. Tests cover slow and failed
      refreshes, initial lookup errors, independent expiry and demand
      at each destination. Redirects keep the original deadline.
    - _Requirements: 7.1, 7.3, 7.4, 16.1–16.11, 16.14, 16.15_
  - [x] 3.8 Property test: Property 12 — task queue delivery
    - DONE. Generated sequences check all three types through registration,
      routing, drainage, deletion, eviction and loss of stored deliveries.
      Fixed examples check the stored deliveries for each operation.
    - Tag: `// Feature: v132-worker-deployments, Property 12: each queue answers from its last delivery.`
    - _Requirements: 16.1–16.7_
  - [x] 3.9 Share routing retries during storage outages
    - DONE. Tests cover sparse traffic, slow refreshes, cancelled readers,
      detached results, local promotions, descriptions with and without
      deadlines, bounded Nexus waits, recent polls on enqueue and each
      new selection, and watcher exit when the last task expires. They
      also check dispatch during a slow read after promotion, visibility
      across nodes, retry timing after a detached failure or an expired
      request, and idle eviction after initialization from a detached read.
    - DONE. Tests check immediate dispatch by the caller starting a slow
      refresh, watcher handout on the shared result, wake-up during retry,
      shutdown of a pending read and the HTTP deadline without a timeout header.
    - _Requirements: 16.14, 16.15, 16.17_
  - [x] 3.10 Match deployment modifiers, validation order and version times
    - DONE. Registry and gRPC tests cover first requests after a poll,
      explicit creation, stored modifiers, overlapping validation errors
      and both Describe responses across promotions, ramps and unsets.
      The design specifies watcher pacing and shutdown with a handle.
    - _Requirements: 10.4–10.8, 16.15_
  - [x] 3.11 Preserve starts on routing rejection and identify anonymous deletes
    - DONE. Registry tests cover delete UUIDs, versions retained after
      queue checks, namespace capacity and races with a poll or another
      routing request. The edge test checks the limit detail and headers.
    - _Requirements: 10.5–10.7, 10.9–10.10_
  - [x] 3.12 Bound deployment counts and match resource exhaustion headers
    - DONE. Tests cover read cost, same-name retries at and above capacity,
      the conformance override, every typed refusal's gRPC headers and
      the eviction and List result after a rejected ramp.
    - DONE. Paused-clock tests cover registration waits, cancellation and
      the per-queue version limit. Registry and gRPC tests cover queue
      types at capacity, a zero queue limit and masked routing failures.
    - DONE. Concurrent root polls share one physical queue. Tests cover
      the matching deadline, admission during shutdown and the conformance
      override for the number of versions in a task queue.
    - _Requirements: 10.9–10.10_

- [x] 4. Kept answers, cross-deployment routing, conformance skips and evidence
  - DONE. Shared queues select current and ramping versions independently.
    All four deployment and versioning suites are clean across three runs.
  - [x] 4.1 Property test: Property 8 — registry answers without per-version processes
    - DONE. Generated create, delete and recreate sequences check each list page
      and the surviving builds in Describe.
    - Tag: `// Feature: v132-worker-deployments, Property 8: registry answers without per-version processes`
    - _Requirements: 10.1, 10.2, 10.3_
  - [x] 4.2 Demotion and V1/V2 posture tests
    - DONE. Tests check drainage in the routing write, the five disabled APIs and
      the Cloud Run capability.
    - A unit test that set-current and set-ramping commit the demoted version's
      `DRAINING` status with the routing change; a test that the V1/V2 APIs keep their
      Stock_Rejection and `server_scaled_provider_cloud_run` stays `false`.
    - _Requirements: 9.2, 12.1, 12.3_
  - [x] 4.3 Skip the two routing-revision tests by name; cover the child override on public paths
    - DONE. Both named exclusions are documented for the fork. Public worker
      polls and a current change exercise child auto-upgrade and one-time routing
      through completion.
    - Fork registry entries on the conformance branch, with the existing reason, for
      `TestVersioning3FunctionalSuite/TestChildWorkflowExplicitAutoUpgradeOverrideTakesPrecedence`
      and `TestVersioning3OneTimeOverrideFunctionalSuite/TestChildWorkflowExplicitOverrideRoutesToTargetAndClears`;
      a Tokeira integration test that starts a child with an explicit override.
    - _Requirements: 13.1, 13.2_
  - [x] 4.4 Choose the current and ramping version across deployments
    - DONE. Dispatch, start, notification, describe and backlog use the same
      queue deliveries. Tests cover different winners and a pin outside the
      current deployment.
    - Select from each queue's stored deliveries for dispatch, describe
      and backlog. Use current change time and ramp percentage change time
      (`common/worker_versioning/worker_versioning.go:1013-1048 @ v1.32.0`).
    - _Requirements: 14.1–14.5_
  - [x] 4.5 Property test: Property 10 — current and ramping version across deployments
    - DONE. Generated deliveries check both selections against independent
      searches, including ties, renaming and queue membership.
    - Tag: `// Feature: v132-worker-deployments, Property 10: current and ramping version across deployments`
    - _Requirements: 14.1–14.3_
  - [x] 4.6 Skip registry
    - DONE. The fork hand-off identifies each rollback hook caller and the
      disabled versioning suite with its classified reason.
    - Skip by name, with a cited reason, each test that injects the
      rolled-back-partition hook; keep `TestVersioningFunctionalSuite` skipped with the
      umbrella's reason.
    - _Requirements: 12.2, 13.3_
  - [x] 4.6a Refresh pending activities when a deployment transition finishes
    - DONE. A matching completion refreshes waiting activities once even on a
      return to the original build. A missed target keeps the transition open.
    - Use the same stamp and delivery path even if the effective deployment
      and behavior stay unchanged. Test a transition whose target returns to
      the original build and a completion that misses the target
      (`service/history/workflow/workflow_task_state_machine.go:1341-1355,1391-1405 @ v1.32.0`).
    - _Requirements: 2.14_
  - [x] 4.6b Keep the public deployment token across version writes
    - DONE. The deployment suffix and snapshot section preserve the token
      across writes and restarts. The registry checks the public value
      and retries concurrent registrations against the write generation.
    - _Requirements: 17.1–17.6_
  - [x] 4.6c Property test for public conflict tokens (Property 13)
    - DONE. Vary the setter, queues and percentage. Check exact repeats,
      rejected writes, modifier changes and values returned by the service.
    - _Requirements: 17.1–17.4_
  - [x] 4.6d Verify transition completion and workflow root routing
    - DONE. Compare a completion on the new build with history replay,
      keep revisions per selected target, test the four root permits
      and document the start delay during a refresh.
    - _Requirements: 2.14, 16.4, 16.14, 16.17_
  - [x] 4.6e Persist transitions to unversioned workers
    - DONE. The kernel and both start commands distinguish an absent
      transition from an unversioned target. Snapshot tests cover the
      marker, conflicting targets and the positional layout.
    - _Requirements: 18.1, 18.2, 18.4_
  - [x] 4.6f Route and describe a move to unversioned workers
    - DONE. Tests cover unsetting current after ordinary and eager starts,
      both poll paths, pins, refused activity starts, Describe, waiting
      activities and replay.
    - _Requirements: 18.1–18.7_
  - [x] 4.6g Property test for replacement transitions (Property 14)
    - DONE. Vary the build, revision and direction. Only completion on
      the latest target releases the activities.
    - _Requirements: 18.4, 18.6_
  - [x] 4.6h Check conditional routing updates during registration
    - DONE. A setter retries after losing its write to registration.
      With a paused clock the fifth refused poll is pending at 4.999
      seconds and releases its permit at five seconds.
    - _Requirements: 16.6, 17.4, 17.5_
  - [x] 4.6i Keep sticky completion and redispatch consistent during a move
    - DONE. Golden tests cover recorded, discarded and timed-out completions
      for named and unversioned targets. A routing change before publication
      reaches the new build and passes forwarded start validation. Both poll
      paths skip redundant moves. Property 14 checks rejection without mutation.
      `deprecated_deployment_keeps_sticky_during_a_move_to_unversioned` and
      `deprecated_deployment_finishes_a_named_move_before_setting_sticky`
      cover the options check after history clears a matching move.
      `equal_transition_target_is_internal_on_both_start_paths`
      checks both statuses. `a_start_command_cannot_serialize_an_inherited_move_to_unversioned`
      covers the serialization error.
    - _Requirements: 18.8–18.11_
  - [x] 4.6j Move waiting tasks with the routing
    - DONE. A change of current or ramp and a versioned poll route each
      waiting task by its own workflow ID. A poll that takes a task routed
      elsewhere offers it there and waits on. Tests over the public calls
      cover a ramp's share, a promotion beside a ramp for workflow tasks and
      activities, and a change in every direction between unversioned
      workers and two versions that already wait. Runtime tests cover a task
      offered under the old routing, a cached task, a change that overtakes
      another, and dependent and independent activities of pinned runs.
      `routing_change_tests.rs` and `routing_notice_tests.rs` cover a change that
      another node stores, a task that arrives just after it, a start on a node
      that hasn't heard of it, a node without a queue, a slow read of the new
      routing, a second change during such a read and a node that fails, hangs
      or stops. A registry test drops the caller that began a read which others
      wait for.
    - _Requirements: 16.18–16.23_
  - [x] 4.7 Checkpoint: bar green; `TestDeploymentVersionSuite`,
    `TestVersioning3FunctionalSuite`, `TestVersioning3OneTimeOverrideFunctionalSuite`
    and `TestWorkerDeploymentSuite` clean or classified three times; Ledger rows
    updated with pass, fail and classified-skip counts.
    - DONE. Formatting, Clippy with warnings denied, `cargo check`, doctests
      and rustdoc with warnings denied pass. Nextest reports 6,381 passes
      and 11 tests skipped by their own markers. In each of three runs
      `TestDeploymentVersionSuite` passes 65 leaves, `TestVersioning3FunctionalSuite`
      passes 287 and skips four, `TestVersioning3OneTimeOverrideFunctionalSuite`
      passes 12 and `TestWorkerDeploymentSuite` passes 56 and skips three.
      No leaf fails or remains unfinished. The [Ledger](../../../docs/readiness/conformance.md#worker-deployments-checkpoint)
      separates the seven corpus skips from tests excluded before startup.
    - _Requirements: 13.4_

- [x] 5. Compute status from the provider check
  - DONE. Describe and list report the last recorded provider check for each
    version and leave `compute_status` unset until it has a result.
  - [x] 5.1 Stored result on the controller record
    - Add `WorkerComputeProviderCheck` and `provider_check` (`#[serde(skip)]`) to
      `WorkerComputeControllerRecord`; raise `WORKER_COMPUTE_RECORD_FORMAT_VERSION` to
      `2`; write and read the trailing value in `encode_worker_compute_controller` and
      `decode_worker_compute_controller`, and refuse a later version by name.
    - Frozen-bytes tests, each failing without the change: a version `1` record from
      bytes captured before the change decodes with no result; a version `2` record
      round-trips its result; a version `2` record decodes with
      `postcard::from_bytes::<WorkerComputeControllerRecord>`, as the previous release
      reads it; a version `3` record is refused.
    - DONE. `frozen_controller_v1`, `controller_v2_round_trips_and_requires_complete_suffix`,
      `controller_v2_survives_older_reader_and_rewrite` and
      `controller_v3_is_refused_by_name` cover the record boundary and
      the version creation time in the check.
    - _Requirements: 11.4_
  - [x] 5.2 Repository: record a result and read checks by deployment
    - `record_provider_check` (revision-compared, inserts an `Inactive` record holding
      no slot when none exists) and `load_controller` on `WorkerComputeRepository`, in
      the in-memory and DSQL repositories.
    - Tests: a write against a stale revision changes nothing; an insert takes no
      namespace slot; `inactivate_controller` and a scaling decision keep the result.
    - DONE. `provider_check_is_fenced_and_survives_admission_decision_and_inactivation`
      covers memory. `provider_check_fences_an_in_flight_scaling_decision`
      checks a stale decision. `provider_check_respects_revision_and_preserves_the_claim`
      exercises revision checks and a batched read on a live DSQL cluster.
    - _Requirements: 11.4, 11.8, 11.9_
  - [x] 5.3 The check and its digest
    - `check_compute_providers` and `compute_config_digest` in
      `worker_compute/config.rs`, with the three failure texts of Requirement 11.
    - Unit tests for each text, for key order, and for a digest that changes with any
      group field and not with map insertion order.
    - DONE. `provider_check_reports_first_key_then_provider_before_scaler` and
      `compute_digest_covers_all_fields_in_key_order` pin errors and identity.
    - _Requirements: 11.1_
  - [x] 5.4 Run the check in the reconciler
    - Pass the `NexusEndpointRegistry` to `WorkerComputeReconciler`; in
      `reconcile_namespace` and `reconcile_key`, run the check for every version with
      a non-empty configuration when it is due (no result, a different digest, or
      `PROVIDER_CHECK_INTERVAL` elapsed) and record it.
    - Tests with a manual clock: a store is checked on the hint and, with the hint
      dropped, on the next sweep; a replaced configuration is checked again; a removed
      one keeps its result and is not checked again; the check repeats after six hours
      and not before.
    - DONE. `provider_check_on_hint_or_sweep_tracks_replacement_removal_and_six_hours`
      checks both paths with a manual clock.
      `restoring_identical_config_is_due_on_another_node` covers the empty digest.
      `identical_restore_before_removal_reads_the_version_is_due_on_hint`
      covers a restore that commits before the removal reads the version.
      `failed_removal_write_keeps_deadline_if_restore_precedes_sweep`
      covers a failed write when no hint or sweep sees the removal.
      `hint_still_activates_scaling_when_check_write_fails` and
      `sweep_skips_inactive_check_only_records` cover independent scaling and
      the Unix epoch on an inactive record until admission.
    - _Requirements: 11.1, 11.3, 11.7, 11.8, 11.9_
  - [x] 5.5 Validate with no changes
    - `ValidateWorkerDeploymentVersionComputeConfig` with no scaling-group changes runs
      the check against the stored configuration and records it; with changes it
      checks shape only and records nothing.
    - Tests for both, each failing without the change.
    - DONE. `validation_records_only_the_stored_configuration_and_reports_failure`
      and `failed_early_validation_write_retries_on_the_next_sweep` cover explicit validation.
      `failed_retry_marker_preserves_the_stored_deadline` covers a continuing outage.
    - _Requirements: 11.2, 11.10_
  - [x] 5.6 Report the result on version summaries
    - `VersionView.provider_check`, filled on describe and list; map it in
      `worker_deployment_version_summary_from_edge`.
    - Translate tests: an unset field with no result; `error_message` empty and
      `last_check_time` set for a pass; the message for a failure. A runtime test that
      a failed record read fails the describe.
    - DONE. `summary_distinguishes_absent_success_failure_and_failed_write`
      and `failed_controller_read_fails_describe_and_list` cover both projections.
      `summaries_read_latest_current_and_ramping_in_one_batch` checks read counts.
      `polled_build_starts_unchecked_after_deletion_or_eviction` covers build reuse.
    - _Requirements: 11.5, 11.6_
  - [x] 5.7 Property test: Property 11 — compute status
    - Tag: `// Feature: v132-worker-deployments, Property 11: compute status`
    - Drives the reconciler, the in-memory repository and the summary mapping against
      the reference model of design Property 11.
    - DONE. `compute_status_matches_last_recorded_check` compares both wire
      summaries with an independent model across generated operation sequences.
    - _Requirements: 11.1–11.9, 11.11_
  - [x] 5.8 Amend `.kiro/specs/worker-compute-controller/`: its design gains the
    Provider_Check, the record's `provider_check` value and format version `2`, and
    records for versions whose groups it does not scale; its requirements gain the
    check's timing and texts.
    - DONE. The controller contract covers the check, inactive records and a
      write by release 0.9.1, exercised by `controller_v2_survives_older_reader_and_rewrite`
      and `provider_check_on_hint_or_sweep_tracks_replacement_removal_and_six_hours`.
    - _Requirements: 11.1, 11.4_
  - [x] 5.9 Checkpoint: bar green; `TestWorkerDeploymentSuite` and
    `TestDeploymentVersionSuite` still clean three times; the Ledger row for
    `compute_status` records the field as served, with the store-time difference of
    Requirement 11.10 in its notes.
    - DONE. The full build and test checks pass with provider checks included.
      Each of three runs has 56 passes and three corpus skips in
      `TestWorkerDeploymentSuite`, and 65 passes in `TestDeploymentVersionSuite`,
      with no failures or unfinished tests. The Ledger marks `compute_status`
      as served and explains why a provider failure does not block a store.
      All nine live DSQL tests pass. Seven check which writes take effect
      on conflict, including a provider check with a stale controller revision.
      The others read back requests larger than one part and check conditional
      writes, pagination and deployment counts in the deployment repository.
    - _Requirements: 11.10, 13.4_

- [x] 6. Worker information on start, completion and Describe
  - [x] 6.1 Keep workflow build inheritance and pending activity worker information across reloads.
    - DONE. The run extension and snapshot tests cover worker observations and reject a mismatched schedule.
    - _Requirements: 19.1, 19.2, 19.3_
  - [x] 6.2 Test both build fields and the pending activity fields in Describe responses.
    - DONE. The response translator test checks distinct workflow builds and both assignment arms. The gRPC tests check empty build IDs and the pending activity deployment.
    - _Requirements: 19.1, 19.2, 19.3_
  - [x] 6.3 Ignore eager deployment options on both start paths and test routing.
    - DONE. Ordinary and inline requests accept incomplete options and preserve the workflow override.
    - _Requirements: 19.4_
  - [x] 6.4 Validate completion options and test name, version and behavior selection including Property 15.
    - DONE. Boundary and generated tests cover error order, fallback and the recorded completion fields.
    - _Requirements: 19.5, 19.6, 19.7_
  - [x] 6.5 Check the field inventory, what release 0.9.1 reads and comments for obsolete deferrals.
    - DONE. The start and deployment specs agree on ignoring eager options. The inventory covers poll and completion errors and the design says for each stored form what release 0.9.1 makes of it.
    - _Requirements: 19.1–19.8_
  - [x] 6.6 Share ordered versioning validation across polls and completions.
    - DONE. Polls retain capability build lengths and flags through authorization. Each handler checks identity, queue and versioning in frontend order.
    - _Requirements: 19.5, 19.8_
  - [x] 6.7 Test the poll checks and extend Property 9 to invalid pairs.
    - DONE. Generated options exercise all four calls. Handler tests pin error precedence, the sticky normal name byte limit on all three polls and Nexus heartbeat admission.
    - _Requirements: 8.1, 8.2, 19.5, 19.8_
  - [x] 6.8 Pin worker observation bytes and isolate them from routing.
    - DONE. A hex fixture covers both assignments. Snapshot version 9 retains activity build data. Section 14 supplies only deployment identities for Describe.
    - _Requirements: 19.1, 19.2, 19.3_
  - [x] 6.9 Project the worker deployment name independently of inheritance and tolerate mismatched worker observations.
    - DONE. Visibility tests compare unversioned runs with and without inheritance. A reused activity ID discards the entire observation section and increments the counter once.
    - _Requirements: 19.6, 19.9, 19.10_
  - [x] 6.10 Preserve the worker's build flag, start stamp and redirect count through storage, replay and history responses.
    - DONE. A section beside the events stores the additional values. Tests pin stored and buffered
      bytes, snapshot selection, older defaults, public and forwarded polls,
      sticky starts, delayed starts, by-ID completion and the workflow
      completion stamp.
    - _Requirements: 20.1–20.4, 20.6_
  - [x] 6.11 Verify paired schedules through replay and reset, including Property 16.
    - DONE. The generated reset test checks both choices and their delivery queues. The response test checks both assignments in Describe and both start types in history.
    - _Requirements: 19.3, 20.1, 20.2, 20.5_

  - [x] 6.12 Preserve legacy build inheritance from commands through start and replay.
    - DONE. Frozen bytes cover the four fields and an explicitly empty
      inherited ID on its own. Tests cover command refusals,
      child transfer, retry and cron after completion or timeout, and Property 17.
      Public requests verify reset, Describe and the cross-queue refusal with
      an override. Polls verify activity routing after failure, timeout and
      restart with a current deployment and without a registry. The reset
      test checks later assignments and stamps. Discarding section 14
      preserves the same activity dispatch rows. A speculative task polled
      on another build after a completion is refused, leaving the run
      unassigned and its history unchanged.
    - _Requirements: 20.6–20.12_
  - [x] 6.13 Preserve workflow task and query routing when activity observations are lost.
    - DONE. Section 17 and snapshot version 9 retain the inherited build.
      Tests discard unreadable observations and distinguish an inherited
      assignment from one made by a failed first poll.
    - _Requirements: 19.1, 19.10, 20.11_

  - [x] 6.14 Preserve activity history and pending offers through observation loss and recovery.
    - DONE. Tests cover transient timeout and cancellation, the next
      versioned start, redelivery after the stamp moves and a restart,
      fresh retry routing, offers kept only for attempts due at the move,
      moves to and from unversioned workers, a due retry kept through a
      second move and a second restart, refusal of a workflow task start
      on another build after a completion, unversioned runs that record
      nothing, frozen bytes for both offer kinds and the snapshot run
      layout, each refusal of sections 14 and 17, the commit-time offer
      check, retained runs and invalid inherited IDs.
    - _Requirements: 19.3, 19.10, 20.3, 20.12_

## Task Dependency Graph

```json
{
  "1.1": [], "1.2": ["1.1"], "1.3": [], "1.4": ["1.1"], "1.5": ["1.2"], "1.6": [],
  "1.6a": ["1.2", "1.3"], "1.6b": ["1.6"], "1.6c": ["1.6b"], "1.6d": ["1.1"],
  "1.6e": ["1.1", "1.2"], "1.6f": ["1.6e"],
  "1.7": ["1.1"], "1.8": ["1.4"], "1.9": ["1.2"], "1.10": ["1.3", "1.6a"], "1.11": ["1.6"],
  "2.1": ["1.2"], "2.2": ["2.1"], "2.3": ["1.2"], "2.4": ["2.3"], "2.5": ["2.3"],
  "2.6": ["2.2"], "2.7": ["2.3"],
  "3.1": ["1.1"], "3.2": ["3.1"], "3.3": ["3.1"], "3.4": ["3.2"], "3.5": ["3.2"],
  "3.6": ["3.2"], "3.7": ["3.6"], "3.8": ["3.7"], "3.9": ["3.7"], "3.10": ["3.9"],
  "4.1": [], "4.2": [], "4.3": ["3.2"], "4.4": ["3.7"], "4.5": ["4.4"],
  "4.6": ["4.3"], "4.6a": ["1.6f", "4.4"],
  "4.6b": ["3.6"], "4.6c": ["4.6b"], "4.6d": ["4.6a"],
  "4.6e": ["4.6a"], "4.6f": ["4.6e"], "4.6g": ["4.6e"], "4.6h": ["4.6b"],
  "4.6i": ["4.6f", "4.6g", "4.6h"],
  "4.6j": ["4.4", "4.6i"],
  "4.7": ["1.11", "2.7", "3.5", "3.8", "4.1", "4.2", "4.5", "4.6", "4.6c", "4.6d", "4.6i", "4.6j"],
  "5.1": [], "5.2": ["5.1"], "5.3": [], "5.4": ["5.2", "5.3"], "5.5": ["5.4"],
  "5.6": ["5.2"], "5.7": ["5.4", "5.5", "5.6"], "5.8": ["5.4"],
  "5.9": ["4.7", "5.7", "5.8"],
  "6.1": [], "6.2": ["6.1"], "6.3": [], "6.4": ["1.1"],
  "6.5": ["6.2", "6.3", "6.4", "6.7", "6.8", "6.9"],
  "6.6": ["6.4"], "6.7": ["6.6"], "6.8": ["6.1"], "6.9": ["6.4", "6.8"],
  "6.10": ["6.6", "6.8"], "6.11": ["6.10"], "6.12": ["6.10", "6.11"],
  "6.13": ["6.9", "6.12"], "6.14": ["6.13"]
}
```

## Notes

- The kernel derives replacement deliveries from the existing options and
  completion transitions. It uses the existing activity stamp. The two override
  forms, the optional child override, the two lineage revisions and the start
  request field follow the design. No transition kind is added.
- Stored data follows design § Data models. An empty section 12 marks a pending move to unversioned workers. Section 13 holds notification revisions. Section 14 keeps deployment identities for Describe. Section 17 and snapshot version 9 keep the inherited build, activity assignments, deployment presence and where pending offers stay after their run's build moved, a build or an explicit unversioned marker. Section 24 keeps the own builds of a run without a deployment and of its activities where release 0.9.1 would route by them to other workers. Section 27 of a history batch carries legacy build inheritance, child overrides, routing revisions, activity build flags, task start stamps and redirect counters. Snapshot version 9 covers inherited builds, activity build data, buffered stamped activity starts, routing revisions and Nexus attempt data in live and retained runs, events with something that version 8 has no place for, and successor recipes. Successor intents use version 2. The worker-compute controller record gains the provider check result after its positional body, under format version `2`. Versioned routing by queue name and type follows the deployment record and occupies snapshot section 6. A public conflict token that differs from the write generation uses DSQL suffix version 2 and snapshot section 7. There is no DDL.
- Design § Data models says what release 0.9.1 makes of each form. What this release
  keeps from it until the upgrade of a store in use is finished belongs to
  `.kiro/specs/online-upgrades/`.
- Group 5 touches no kernel code and no history: the provider check result is advisory
  controller state (design § Compute status).
