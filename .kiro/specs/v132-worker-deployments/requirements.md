# Requirements Document: v132 Worker Deployments

## Introduction

This delta spec of the Temporal `1.32.0` campaign
(`.kiro/specs/temporal-v1.32-compatibility/`, Requirement 9.1) owns the Worker
Deployment and Worker Versioning differences between Temporal server `1.31.0` and
`1.32.0` that a client can observe through the public `WorkflowService` API: the
one-time versioning override, the explicit child versioning override, version
reactivation on by default, the revision rule that stops pinned workflows from
bouncing between target versions, partial override masks, a pinned override with an
unrecognised behavior value, the worker-poll deployment-options text, a version's
compute status, which reports the last check of its compute provider, and the stock
posture of the demotion signal and of the deprecated Worker Versioning V1/V2 APIs.

The compatibility authority is Temporal server at tag `v1.32.0` and its API module
`v1.63.5` (`AGENTS.md` §8). Behavioural claims cite `path:line @ v1.32.0`; corpus
assertions cite `tests/<file>.go:line @ v1.32.0`. Tokeira anchors cite the campaign
branch `compat/temporal-1.32` at `2e28fe4d`.

Baseline evidence: `../temporal-v1.32-compatibility/reference/FINDINGS-v1.32.0.md`.
This spec owns these suites: `TestDeploymentVersionSuite` (regression: the five
`*_ReactivateVersionOnPinned` leaves fail), `TestVersioning3FunctionalSuite`
(regression: `TestChildWorkflowExplicitAutoUpgradeOverrideTakesPrecedence` fails at its
fixture; 33 other leaves are already skipped by name in the fork's registry because they
install routing state through internal matching calls),
`TestVersioning3OneTimeOverrideFunctionalSuite` (new suite: its first leaf fails at its
fixture, and the panic stops the suite before its other eleven leaves run), `TestWorkerDeploymentSuite`
(unchanged and clean), and the Stock_Rejection of `TestVersioningFunctionalSuite`
(registry skip). It also owns the five request-check differences the findings list
under its name (§ "Request-check differences for the delta specs").

### Sibling work this spec changes or depends on

- `.kiro/specs/worker-deployments/` implements Worker Deployments at `1.31.0`. This
  spec changes its Requirement 14 (reactivation default, its skip rule and its
  deduplication) and Requirement 15 (the revision rule). `design.md` § "Existing
  criteria this spec changes" lists each criterion and its new wording.
- `.kiro/specs/edge-worker-versioning-transport/` and `.kiro/specs/engine-versioning/`
  implement the override transport and the per-run versioning state. This spec adds
  the one-time override and the child override to both.
- `.kiro/specs/worker-compute-controller/` implements compute configuration; this spec
  adds the Provider_Check to its controller and keeps the result on its per-version
  record (Requirement 11).
- `.kiro/specs/v132-lifecycle-fidelity/` owns `UpdateWorkflowExecutionOptionsResponse.update_time`
  and the reset paths; this spec supplies only the override rules those paths apply.
- `.kiro/specs/v132-gated-surfaces/` owns `time_skipping_config` on the same options
  update, including its own "doesn't support partial update" refusal.
- `.kiro/specs/conformance-config-override/` owns the fork's dynamic-config bridge;
  this spec adds nothing to it. The two corpus tests that install internal routing
  revisions are skipped by name (Requirement 13).

## Glossary

- **One_Time_Override**: a `VersioningOverride` whose `one_time` form is set, with its
  `target_deployment_version` (`proto/upstream/temporal/api/workflow/v1/message.proto:625-686`).
- **Pending**: a One_Time_Override still stored on the run, because no workflow task
  has yet completed on its target.
- **Unrecognised_Pinned_Override**: a `VersioningOverride` whose `pinned` form carries
  a `behavior` value that is neither `PINNED_OVERRIDE_BEHAVIOR_UNSPECIFIED` nor
  `PINNED_OVERRIDE_BEHAVIOR_PINNED`. Only a numeric enum value unknown to `v1.63.5`
  reaches this case.
- **Override_Target**: the version an override routes to: a pinned override's version
  when its behavior is `PINNED`, a deprecated pinned form's version, a
  One_Time_Override's target, and nothing for auto-upgrade or an
  Unrecognised_Pinned_Override (`GetOverrideTargetDeploymentVersion`,
  `common/worker_versioning/worker_versioning.go:654-689 @ v1.32.0`).
- **Membership_Refusal**: `FAILED_PRECONDITION` with the text built by
  `FormatPinnedVersionNotInTaskQueueError`, which contains "is not present in task
  queue" (`worker_versioning.go:47, 71-90 @ v1.32.0`).
- **Reactivation**: the move of an `INACTIVE` or `DRAINED` version to `DRAINING`, with
  drainage status `DRAINING`, after a write that targets it
  (`service/worker/workerdeployment/version_workflow.go:150-183 @ v1.32.0`).
- **Routing_Revision** is the revision of the configuration the task
  queue received for the selected target. An absent answer has revision zero
  (`common/worker_versioning/worker_versioning.go:899-907,917-934,1013-1048 @ v1.32.0`).
- **No_Routing_Answer**: the revision value `-1` that `v1.32.0` passes for a workflow
  task started without asking routing: the inline task started by
  `RespondWorkflowTaskCompleted`, an eager start, and a reset's synthetic start
  (`service/history/api/respondworkflowtaskcompleted/api.go`,
  `service/history/api/create_workflow_util.go`,
  `service/history/ndc/workflow_resetter.go @ v1.32.0`).
- **Provider_Check**: the check of a version's stored compute configuration that
  Tokeira runs where `1.32.0` runs its compute provider's validation: each scaling
  group's provider and scaler must be ones the worker-compute controller can use, and
  a provider's `nexus_endpoint` must be registered (Requirement 11).
- **Stock_Rejection**, **Ledger**, **Conformance_Branch**, **Harness_Shim**,
  **Stock_Posture**: as defined by the umbrella spec.

## Target State

- A One_Time_Override is accepted wherever an override is accepted, refused with the
  `1.32.0` texts when malformed or absent from the task queue, routes workflow tasks
  to its target while Pending, clears itself when a workflow task completes there, and
  is never carried to a continue-as-new, retry or cron successor.
- A `StartChildWorkflowExecution` command's `versioning_override` replaces what the
  child would inherit, is recorded on the initiated event, and fails the start with
  `START_CHILD_WORKFLOW_EXECUTION_FAILED_CAUSE_INVALID_VERSIONING_OVERRIDE` when its
  version is not in the child's task queue.
- Reactivation is on in the Empty_Configuration, skips versions that are current,
  ramping or draining, and moves a version once each time it is found inactive or
  drained.
- Target-change notification compares Routing_Revisions, so a stale routing answer or
  a task started without one never clears or re-raises a notification.
- The options update refuses partial override masks; an Unrecognised_Pinned_Override
  stores a pinned behavior with no Override_Target; the worker-poll text is
  `1.32.0`'s.
- A version summary reports the last Provider_Check of the version's compute
  configuration, run when the configuration is stored and every six hours after, and
  leaves `compute_status` unset for a version never checked.
- A task queue that belongs to versions of several deployments takes its current and
  ramping versions as `1.32.0` chooses them: the latest-changed one that includes the
  task queue.
- The demotion signal, list deduplication, deletion of a missing version, the V1/V2
  posture and the `server_scaled_provider_cloud_run` capability answer as `1.32.0`
  answers, each with a test that pins it.

## Evidence From Current Code

- **Overrides.** `versioning_override_to_edge` checks the oneof before deprecated
  fields. The runtime resolves omitted pin versions per run before the merge.
  `WorkflowState::apply_wft_versioning` consumes a matching one-time target on
  both completion and replay.
- **Child override.** The kernel command and the initiated event carry the override.
  The runtime checks the child's own queue on each start attempt, including
  a retry with a reserved child identity (`crates/tokeira-runtime/src/publisher/outbound/child.rs`).
- **Reactivation.** The registry checks eligibility at admission and checks status
  again on each conditional write (`crates/tokeira-runtime/src/deployment_registry.rs`).
- **Target-change lineage.** The kernel compares the routing revision with
  the last notification and decline. For example, an inline task with revision
  `-1` keeps an outstanding notification. The successor's started event carries
  the revision of the decline (`crates/tokeira-kernel/src/state.rs` and
  `crates/tokeira-edge/src/translate/history_serializer.rs`). State section 13
  and snapshot version 9 preserve revisions across restarts. Version 8
  reads with zero revisions. Nexus attempts use section 11.
- **Poll and completion checks.** The edge checks VERSIONED options and the
  runtime checks the worker against the started task before applying commands.
- **Compute status** is always unset (`translate.rs:3327`). No provider check exists:
  `ValidateWorkerDeploymentVersionComputeConfig` checks the configuration's shape only
  (`crates/tokeira-runtime/src/deployment_registry.rs:1740-1751`), and the controller
  keeps a record only for a version with a group it scales
  (`crates/tokeira-runtime/src/worker_compute/reconciliation.rs:102-118`).
- **Already matching:** `server_scaled_provider_cloud_run` is advertised `false`
  (`crates/tokeira-edge/src/grpc/translate.rs:5136`), which `GetSystemInfo`
  never sets at `v1.32.0` (`service/frontend/workflow_handler.go:3486 @ v1.32.0`).
  A deployment is one registry record, so a list page cannot hold two summaries for
  one deployment, and a version is a field of that record, so its deletion cannot meet
  a missing version workflow (`deployment_registry.rs:1287`).

## Contract Policy

### Dynamic-config keys owned or consulted by this spec

| Key | `1.32.0` default | Tokeira |
|-----|------------------|---------|
| `history.enableVersionReactivationSignals` | `true` (`common/dynamicconfig/constants.go:3252-3266 @ v1.32.0`) | Constant `true`; conformance-only override stays wired |
| `history.versionReactivationSignalCacheTTL` | removed at `v1.32.0` | Retired from the denominator and the code |
| `history.versionMembershipCacheMaxSize` | `10000` (`common/dynamicconfig/constants.go:3246-3250 @ v1.32.0`) | Fixed at 10,000 queue entries, including negative answers |
| `worker.reactivationSignalDedupCacheMaxSize` | `10000`, LRU size only | The registry reuses queue membership observations and needs no separate signal cache (design § Reactivation) |
| `matching.enableWorkerDeploymentVersionDemotionSignal` | `false` (`constants.go:1508-1512 @ v1.32.0`) | Not adopted: internal mechanism, no observable change (Requirement 9) |
| `system.enableSendTargetVersionChanged` | `true`, unchanged | Unchanged |
| `workercontroller.periodic_validation_interval_s` | `21600` (`auto-scaled-workers wci/client/config.go:86-90`) | Not adopted: a six-hour constant (Requirement 11) |
| `frontend.globalNamespaceWorkerDeploymentReadBurstRatio` | `10` | Not adopted: Tokeira refuses only on load signals (umbrella policy) |

### Response fields owned by this spec

| Field | Requirement |
|-------|-------------|
| `VersioningOverride.one_time` on every override-bearing request and response | 1, 2 |
| `VersioningOverride.pinned.behavior` and `version` | 3, 4 |
| Completion behavior, deployment, deployment options and worker stamp | 8, 15, 19, 20 |
| Activity schedule build flag and workflow and activity start stamps and redirect counters | 20 |
| Start `eager_worker_deployment_options` and Describe workflow and pending activity build and deployment fields | 19 |
| `StartChildWorkflowExecutionCommandAttributes.versioning_override` (19) | 5 |
| `StartChildWorkflowExecutionInitiatedEventAttributes.versioning_override` (24) | 5 |
| `START_CHILD_WORKFLOW_EXECUTION_FAILED_CAUSE_INVALID_VERSIONING_OVERRIDE` (3) | 5 |
| `DeclinedTargetVersionUpgrade.revision_number` (2) | 7 |
| Queue current, ramp, percentage, change times and routing revision | 16 |
| `WorkerDeploymentVersionSummary.compute_status` (14) | 11 |
| `GetSystemInfoResponse.Capabilities.server_scaled_provider_cloud_run` (13) | 12 |

## Requirements

### Requirement 1: One-time override admission

**User Story:** As an operator, I want to move one workflow to another Worker
Deployment Version for its next workflow task without pinning it there, so that a
stuck workflow can be rescued and then follow its own versioning behavior again.

#### Acceptance Criteria

1. WHEN a request carries a One_Time_Override with no `target_deployment_version`,
   THE edge SHALL refuse it with `INVALID_ARGUMENT` "must provide target deployment
   version if override is one-time." (`worker_versioning.go:773-776 @ v1.32.0`).
   Example: `UpdateWorkflowExecutionOptions` with `versioning_override = {one_time: {}}`
   and mask `versioning_override` answers that text.
2. WHEN a One_Time_Override names a target, THE runtime SHALL check that the target
   has polled the run's workflow task queue with the same membership rule and cache as
   a pinned override, and SHALL answer a Membership_Refusal with no run mutation when
   it has not (`worker_versioning.go:703-748, 807-829 @ v1.32.0`;
   `tests/versioning_3_one_time_override_test.go:619-680`).
3. THE edge SHALL read only the `one_time` form of a One_Time_Override, never the
   deprecated `behavior`, `deployment` or `pinned_version` fields beside it
   (`worker_versioning.go:751-783 @ v1.32.0`).
4. THE One_Time_Override SHALL be accepted on `StartWorkflowExecution`,
   `SignalWithStartWorkflowExecution`, the start of `ExecuteMultiOperation`,
   `UpdateWorkflowExecutionOptions`, a reset's post-reset options, a batch options
   update, and a child start command (Requirement 5), because each reads the override
   through the same check (`ValidateVersioningOverrideAndGetReactivationEligibility`,
   `worker_versioning.go:807-840 @ v1.32.0`).
5. WHEN an options update sets a One_Time_Override, THE history SHALL record it on the
   `WorkflowExecutionOptionsUpdated` event, and `DescribeWorkflowExecution` SHALL
   return it in `versioning_info.versioning_override` while it is Pending
   (`service/history/api/updateworkflowoptions/api.go:160-175 @ v1.32.0`).

### Requirement 2: One-time override routing and clearing

**User Story:** As an operator who moved a workflow once, I want its next workflow
task to run on the target and the move to end there, so that the workflow then runs
by the behavior its new worker reports.

#### Acceptance Criteria

1. WHILE a One_Time_Override is Pending, THE run's effective behavior SHALL be
   `PINNED` and its effective deployment SHALL be the target
   (`ExtractVersioningBehaviorFromOverride`, `worker_versioning.go:691-700`;
   `service/history/workflow/util.go:180-221 @ v1.32.0`).
2. WHILE a One_Time_Override is Pending, THE run's `WorkerDeploymentName`, the
   `TemporalWorkerDeployment`, `TemporalWorkerDeploymentVersion` and
   `TemporalWorkflowVersioningBehavior` search attributes, and the `pinned:` entry of
   `BuildIds` SHALL read as for a pin to the target
   (`service/history/workflow/mutable_state_impl.go:3876, 6028-6034, 9661-9700 @ v1.32.0`).
3. WHEN a workflow task completes on the target's deployment name and build ID, THE
   kernel SHALL clear the override before it applies the completion's behavior and
   version, so the run's behavior and version become what the worker reported
   (`service/history/workflow/workflow_task_state_machine.go:1379-1387, 1438-1448 @ v1.32.0`;
   `tests/versioning_3_one_time_override_test.go:121-220`). Example: a run moved to
   v2 whose v2 worker reports `AUTO_UPGRADE` is auto-upgrade on v2 afterwards, and
   routes to a later current version on a future task.
4. WHEN a workflow task completes on any other version, THE override SHALL stay
   Pending (`tests/versioning_3_one_time_override_test.go:222-257`).
5. THE clearing SHALL add no history event: it is derived from the
   `WorkflowTaskCompleted` event, so replay reaches the same state
   (`workflow_task_state_machine.go:840-865 @ v1.32.0`).
6. WHEN a workflow task started before the override was set completes with a
   continue-as-new, retry-producing failure or completion command, THE kernel SHALL
   refuse the close with `INVALID_ARGUMENT` "UnhandledCommand", because the
   `WorkflowExecutionOptionsUpdated` event arrived while the task was started; the
   override stays Pending (`tests/versioning_3_one_time_override_test.go:259-313`).
7. THE override SHALL NOT be carried to a continue-as-new, retry or cron successor:
   only a pin whose behavior is `PINNED` is inherited there
   (`mutable_state_impl.go:2685-2700`; `service/history/workflow/retry.go:199-203 @ v1.32.0`;
   `tests/versioning_3_one_time_override_test.go:315-436`).
8. WHEN a run with a Pending override starts a child in the same namespace without an
   explicit child override, THE child SHALL inherit the One_Time_Override when the
   child's task queue is the parent's or belongs to the target, and SHALL NOT inherit
   it otherwise (`service/history/transfer_queue_active_task_executor.go:1003-1012 @ v1.32.0`;
   `tests/versioning_3_one_time_override_test.go:503-617`).
9. WHEN a reset reapplies the base run's `WorkflowExecutionOptionsUpdated` event, THE
   reset run SHALL carry the Pending override
   (`tests/versioning_3_one_time_override_test.go:438-501`).
10. WHILE a One_Time_Override is Pending, target-change notification SHALL treat the
    run as having an override (Requirement 7.3 step 1).
11. WHEN a run starts with a One_Time_Override or replaces its start pin with one,
    THE runtime SHALL use the target only while the move is pending. For example,
    with current build b2, a pin to b1 can become a one-time move to b1. If b1
    reports AUTO_UPGRADE, the next workflow task, the next activity and a
    continue-as-new run on that queue go to b2
    (`service/history/workflow/workflow_task_state_machine.go:1382-1390,1438-1447 @ v1.32.0`).
12. WHEN an options update changes the effective deployment or behavior, THE
    kernel SHALL clear stickiness and the version transition and replace delivery
    of a pending, unstarted, non-speculative workflow task in the same transition.
    For example, a task waiting on a sticky queue moves to the normal queue on
    the selected version with the same scheduled event. A started task can finish
    (`service/history/workflow/mutable_state_impl.go:6038-6075,9861-9892 @ v1.32.0`).
13. WHEN an options update changes the merged options or a workflow task
    completion changes the effective deployment or behavior, THE kernel SHALL
    replace delivery of every unstarted activity in the same fenced transition.
    For example, a waiting activity on b1 goes to current build b2 when a
    one-time move to b1 clears with AUTO_UPGRADE. A started activity finishes
    on its original worker. An unchanged options request leaves delivery intact
    (`service/history/api/updateworkflowoptions/api.go:158-167`,
    `service/history/workflow/mutable_state_impl.go:5885-5892,6086,9825-9856` and
    `service/history/workflow/workflow_task_state_machine.go:1382-1405 @ v1.32.0`).
14. WHEN a workflow task completes a deployment transition, THE kernel SHALL
    replace delivery of unstarted activities even if both effective values stay
    the same. For example, routing can return to b1 during a transition from b1,
    leaving a waiting activity without a delivery
    (`service/history/workflow/workflow_task_state_machine.go:1341-1355,1391-1405 @ v1.32.0`).

### Requirement 3: Pinned override with an unrecognised behavior value

**User Story:** As an SDK author sending a newer enum value, I want the server to
store and route it as `1.32.0` does, so that the same request behaves the same on both.

#### Acceptance Criteria

1. WHEN an Unrecognised_Pinned_Override carries a version, THE edge SHALL accept it
   and THE runtime SHALL apply the membership check to its version
   (`worker_versioning.go:762-774, 818-826 @ v1.32.0`).
2. WHILE an Unrecognised_Pinned_Override is stored, THE run's effective behavior SHALL
   be `PINNED` and it SHALL have no Override_Target: the effective deployment SHALL be
   the worker-reported version when the run has one, and none otherwise
   (`util.go:180-205`; `worker_versioning.go:654-700 @ v1.32.0`).
3. THE Unrecognised_Pinned_Override SHALL send no Reactivation, SHALL NOT be inherited
   by a child, continue-as-new, retry or cron run, and SHALL be returned by
   `DescribeWorkflowExecution` with its behavior value as sent.
4. WHEN a direct options update or one workflow of a batch options update carries
   a nonzero pinned behavior without a version, THE runtime SHALL fill the version
   from that run's effective deployment before structural validation, even when
   the mask names only priority. For example, behavior 42 on a run pinned to
   `d:b` supplies `d:b` for the membership check
   (`service/history/api/updateworkflowoptions/api.go:55-94` and
   `service/worker/batcher/activities.go:780-791 @ v1.32.0`).
5. IF that run's effective behavior is AutoUpgrade or Unspecified, THEN THE
   runtime SHALL return `FAILED_PRECONDITION` "must specify a specific pinned
   override version because workflow with id w has behavior AutoUpgrade and is
   not yet pinned to any version", substituting the workflow ID and effective
   behavior. For example, an unversioned run reports "Unspecified".
6. IF the run is pinned without an effective deployment, THEN THE options update
   SHALL fail structural validation with `INVALID_ARGUMENT` "must provide version
   if override is pinned." (`common/worker_versioning/worker_versioning.go:762-769 @ v1.32.0`).
7. IF the filled version is absent from the queue, THEN THE runtime SHALL answer
   a Membership_Refusal for both recognised and unrecognised pins. For example,
   the text for `d:b` and queue `q` is "Pinned version 'd:b' is not present in
   task queue 'q' of type 'Workflow'".
8. WHEN membership succeeds and the merge selects the override, THE runtime SHALL
   store `Pinned` for PINNED or `PinnedUnrecognised` with the original number for
   every other nonzero behavior, each with the filled version.
9. WHEN a pin omits its version outside these options updates, THE structural
   check SHALL refuse it with "must provide version if override is pinned."
   This includes start, signal-with-start, update-with-start, post-reset options
   and child commands (`common/worker_versioning/worker_versioning.go:762-769 @ v1.32.0`).

### Requirement 4: Partial override masks

**User Story:** As a client author, I want a mask path inside `versioning_override`
refused, so that nobody believes a nested field was updated on its own.

#### Acceptance Criteria

1. WHEN the merge reaches an `UpdateWorkflowExecutionOptions` mask path starting with
   `versioning_override.` other than `versioning_override.behavior` and
   `versioning_override.deployment`, THE merge SHALL refuse it with `INVALID_ARGUMENT`
   "error applying update_options: versioning_override doesn't support partial
   updates" (`updateworkflowoptions/api.go:153-157, 226-235 @ v1.32.0`). Example:
   mask `versioning_override.pinned` answers that text.
2. WHEN the mask names only one field of the deprecated pair, THE merge SHALL
   answer "error applying update_options: versioning_override fields must be updated
   together", and this fault is reported before the partial-update fault of 4.1
   (`api.go:210-235 @ v1.32.0`).
3. WHEN a batch options update names a partial path, THE batch SHALL start and
   evaluate the merge for each workflow that passes the preceding checks
   (`service/worker/batcher/activities.go:780-791 @ v1.32.0`).
4. WHEN frontend validation succeeds, THE options update SHALL check that the run is
   running, the implied-version precondition, override structure, membership,
   the deprecated pair and then partial override paths, in that order
   (`service/history/api/updateworkflowoptions/api.go:55-94,149-156,202-235 @ v1.32.0`).
   For example, a failed implied-version precondition wins over an invalid
   partial mask such as `versioning_override.pinned`.

### Requirement 5: Explicit child versioning override

**User Story:** As a workflow author, I want to choose the versioning of a child I
start, so that a child can run on another version than the parent it would inherit.

#### Acceptance Criteria

1. WHEN a child command carries a malformed override, THE kernel SHALL report
   `WORKFLOW_TASK_FAILED_CAUSE_BAD_START_CHILD_EXECUTION_ATTRIBUTES` with the
   validation text after namespace resolution, search attribute checks and other
   child attribute checks, before size checks or initiation. For example, an
   unknown namespace and an empty one-time override return namespace not found
   and leave the task open. An unknown search attribute with that override fails
   the task with `BAD_SEARCH_ATTRIBUTES`
   (`service/history/api/respondworkflowtaskcompleted/workflow_task_completed_handler.go:1156-1222`,
   `service/history/api/command_attr_validator.go:458-546 @ v1.32.0`).
2. WHEN the command's override passes the shape check, THE initiated event SHALL
   record it in the `v0.32` form, with deprecated fields converted to the `override`
   oneof (`service/history/historybuilder/event_factory.go:876`;
   `ConvertOverrideToV32`, `worker_versioning.go:1150-1185 @ v1.32.0`).
3. WHEN the child start carries an override, THE child SHALL start with that override
   and SHALL inherit no pinned version, auto-upgrade source, build ID or parent
   override (`transfer_queue_active_task_executor.go:946-1020, 1689-1716 @ v1.32.0`;
   `tests/versioning_3_test.go:2072`).
4. WHEN the child's pin or one-time version is missing from the child's task queue,
   including a pin with an unrecognised behavior, THE parent SHALL
   record `StartChildWorkflowExecutionFailed` with cause
   `START_CHILD_WORKFLOW_EXECUTION_FAILED_CAUSE_INVALID_VERSIONING_OVERRIDE`
   (`common/worker_versioning/worker_versioning.go:821-829`,
   `service/history/transfer_queue_active_task_executor.go:1113-1123 @ v1.32.0`).
   For example, a pin with behavior 42 and a missing version fails the child start.
   A present version passes membership but supplies no reactivation target.
   IF the registry is unavailable, THEN the runtime SHALL retry the start.
   A reserved child identity SHALL NOT bypass membership on a start attempt
   (`service/history/api/startworkflow/api.go:138-142 @ v1.32.0`).
5. WHEN a child start carries no override, THE inheritance rules of
   `.kiro/specs/worker-deployments/` SHALL apply unchanged, extended by Requirement 2.8.
6. WHEN a child starts with an override whose target is `INACTIVE` or `DRAINED`, THE
   runtime SHALL apply Reactivation as for any start (Requirement 6).

### Requirement 6: Version reactivation on by default

**User Story:** As an operator pinning work to an old version, I want that version
brought back to draining by default, so that its workers keep being counted and the
version is not deleted under the work.

#### Acceptance Criteria

1. THE Empty_Configuration SHALL enable Reactivation
   (`common/dynamicconfig/constants.go:3260-3266 @ v1.32.0`).
2. WHEN a start, signal-with-start, start of `ExecuteMultiOperation` or child start
   creates a run, or a reset commits post-reset options, THE runtime SHALL attempt
   Reactivation for each eligible Override_Target
   (`service/history/api/startworkflow/api.go:206-224`,
   `service/history/api/signalwithstartworkflow/api.go:73-94`,
   `service/history/api/resetworkflow/api.go:205-211 @ v1.32.0`).
   WHEN a direct or batch options change commits, THE runtime SHALL use the
   merged Override_Target unless validation of the requested override says to
   skip Reactivation. A request without an override permits Reactivation.
   For example, changing priority alone on a run pinned to a drained version
   moves it to `DRAINING`. Repeating the same priority makes no change and
   SHALL NOT trigger Reactivation
   (`common/worker_versioning/worker_versioning.go:814-829`,
   `service/history/api/updateworkflowoptions/api.go:85-125,174-188`,
   `service/worker/batcher/activities.go:780-791 @ v1.32.0`).
3. THE runtime SHALL NOT apply Reactivation when the target is `CURRENT`, `RAMPING` or
   `DRAINING` or is deleted. A failed membership check refuses the write and
   prevents Reactivation (`common/worker_versioning/worker_versioning.go:435-460`,
   `service/worker/workerdeployment/version_workflow.go:161-182 @ v1.32.0`).
4. THE runtime SHALL move a version at most once for each time it is found `INACTIVE`
   or `DRAINED`. WHEN a fresh observation finds another drain, THE runtime
   SHALL permit a new attempt. Temporal uses the version's data revision
   to identify repeated signals across routing changes
   (`service/worker/workerdeployment/client.go:2054-2123`,
   `proto/internal/temporal/server/api/deployment/v1/message.proto:52-59 @ v1.32.0`).
   For example, two pinned starts to a drained v1 move v1 to `DRAINING` once.
   When a fresh membership check finds v1 drained again, the next eligible
   start moves it again without a routing change.
5. THE runtime SHALL attempt Reactivation asynchronously after commit. A slow or
   failed attempt SHALL NOT delay child confirmation, first-task delivery,
   an update wait or the reply, or roll back the committed write.
   WHEN shutdown begins, THE runtime SHALL abandon pending attempts so
   they cannot delay shard release
   (`service/history/api/worker_versioning_util.go:56-61 @ v1.32.0`).
6. THE runtime SHALL run at most one attempt at a time per namespace, deployment
   and build per process. WHEN a start commits after a membership check,
   THE runtime SHALL use the generation that admission read for that start,
   even if another read replaces the queue entry
   (`service/history/api/startworkflow/api.go:138-142,206-224 @ v1.32.0`).
   WHEN an attempt moves the version or finds
   it active or draining, THE registry SHALL suppress only observations at or
   below the generation it stored or read. WHEN a committed start observes a
   newer drain during that attempt, THE runtime SHALL try again for that start.
   A failed attempt SHALL leave eligibility intact. THE runtime SHALL use no
   separate reactivation timer or `history.versionReactivationSignalCacheTTL`
   setting (`common/worker_versioning/worker_versioning.go:711-748`,
   `service/worker/workerdeployment/version_workflow.go:1200-1212,1343-1350`,
   `service/worker/workerdeployment/client.go:2075-2082,2114-2122 @ v1.32.0`).
7. THE registry SHALL cache at most 10,000 queue membership answers, including
   negative answers, and SHALL evict expired answers before live ones
   (`common/dynamicconfig/constants.go:3240-3250`,
   `service/history/fx.go:504-518 @ v1.32.0`). WHILE a cached membership read is
   pending, THE registry SHALL share it with other admissions for that
   version and queue. WHEN a shared read fails, THE registry SHALL return its
   error to every waiter and remove only that read so a new admission can retry.

### Requirement 7: Revision-based target-change notification

**User Story:** As an SDK user with pinned workflows, I want notification of a new
target to follow the newest routing answer, so that a stale answer or an inline task
never makes the workflow continue-as-new in a loop.

#### Acceptance Criteria

1. WHEN the runtime starts a workflow task through routing, THE kernel SHALL receive
   the Routing_Revision of the answer with the target; WHEN a task starts without
   routing, THE kernel SHALL receive No_Routing_Answer with the notification setting in
   force, not a disabled flag.
2. THE stored last-notified and declined targets SHALL each carry the Routing_Revision
   they were recorded at, and the continue-as-new successor's
   `declined_target_version_upgrade` SHALL carry it as `revision_number`
   (`proto/upstream/temporal/api/history/v1/message.proto:219-228`).
3. WHERE notification is enabled and the effective behavior is versioned, THE kernel
   SHALL decide in this order, with `seen` the larger of the last-notified and
   declined revisions and `r` the incoming revision
   (`workflow_task_state_machine.go:491-541 @ v1.32.0`):
   1. an override is set: clear both;
   2. auto-upgrade: change nothing;
   3. the target equals the effective version and `r ≥ seen`: clear both;
   4. a declined target exists and `r ≤` its revision: change nothing;
   5. `r < seen`: change nothing;
   6. otherwise: record the last-notified target at `r` and clear the declined one.
4. THE started event's `worker_deployment_version_changed` flag SHALL be true exactly
   when notification is enabled, the effective behavior is `PINNED`, and a
   last-notified target is stored after the decision
   (`workflow_task_state_machine.go:883-887 @ v1.32.0`). Example: a pinned run already
   notified of v3 that receives an inline task keeps the notification and reports
   `true` again.

### Requirement 8: Worker-poll deployment-options text

**User Story:** As a worker author, I want the `1.32.0` text for incomplete deployment
options, so that tooling matching on it works.

#### Acceptance Criteria

1. WHEN `PollWorkflowTaskQueue`, `PollActivityTaskQueue`, `PollNexusTaskQueue` or
   `RespondWorkflowTaskCompleted` reaches the options check with mode `VERSIONED` and
   an empty deployment name or build ID, THE edge SHALL refuse it with
   `INVALID_ARGUMENT` "Deployment name and build id must be set together."
   (`service/frontend/errors.go:57`; `workflow_handler.go:1084, 1223, 1358, 6329,
   6621-6635 @ v1.32.0`).
2. WHEN the mode is anything but `VERSIONED`, including a value unknown to `v1.63.5`,
   THE edge SHALL accept the options without validating the name or build ID
   (`workflow_handler.go:6625-6627 @ v1.32.0`).

### Requirement 9: Demotion signal stock posture

**User Story:** As a maintainer, I want the demotion path recorded, so that no one
adds a mechanism `1.32.0` keeps off.

#### Acceptance Criteria

1. THE Stock_Posture SHALL be the update-based demotion, because
   `matching.enableWorkerDeploymentVersionDemotionSignal` defaults to `false`
   (`constants.go:1508-1512`; `service/worker/workerdeployment/workflow.go`,
   `shouldUseVersionDemotionSignal @ v1.32.0`).
2. WHEN set-current or set-ramping demotes a version, THE registry SHALL commit the
   routing change and the demoted version's `DRAINING` status in one transition, which
   is the answer both `1.32.0` paths reach; this spec adds no signal.

### Requirement 10: Deployment registry responses

**User Story:** As an operator, I want to see who last changed routing, when
each version started serving traffic and why a requested update failed.

#### Acceptance Criteria

1. `ListWorkerDeployments` SHALL return each deployment at most once across a page
   (`client.go:749-815 @ v1.32.0`); Tokeira's one record per deployment gives this.
2. `DeleteWorkerDeploymentVersion` SHALL remove a version without depending on any
   per-version process (`service/worker/workerdeployment/activities.go:175-197 @ v1.32.0`);
   Tokeira's version is a field of its deployment record.
3. A property test SHALL pin each answer.
4. WHEN a poll starts a deployment, THE registry SHALL leave its last
   modifier empty. WHEN `CreateWorkerDeployment` starts it, THE registry
   SHALL record the creator. Version creation, metadata and compute changes
   SHALL leave the deployment modifier intact
   (`service/worker/workerdeployment/client.go:376-379,1207-1215,1537-1545`,
   `service/worker/workerdeployment/workflow.go:627-635,650-663` and
   `service/worker/workerdeployment/version_workflow.go:424,471-474 @ v1.32.0`).
5. WHEN a current, ramp or manager request repeats the target, applicable
   percentage and last modifier, THE registry SHALL return the previous
   values and existing token before validating a supplied token. For example,
   after the first poll, an empty identity setting current to unversioned
   or clearing the absent ramp keeps the token
   (`service/worker/workerdeployment/workflow.go:290-295,796-804,1250-1258,1303-1310`
   and `service/worker/workerdeployment/client.go:309-322,905-913,1022-1033 @ v1.32.0`).
6. WHEN a routing request differs, THE registry SHALL check the token,
   a ramp conflict with current, version existence unless creation is allowed,
   then the manager, in that order. An unset skips the existence check.
   For example, a non-manager requesting a missing build gets `NOT_FOUND`
   with a matching token and `FAILED_PRECONDITION` with a stale one
   (`service/worker/workerdeployment/workflow.go:796-823,1303-1319` and
   `service/worker/workerdeployment/client.go:406-410 @ v1.32.0`).
7. WHEN a user deletes a version, THE registry SHALL succeed for an absent
   version and reject a current or ramping one before checking the manager.
   THE registry SHALL check the manager before drainage and pollers.
   IF the caller omits its identity, THEN THE registry SHALL use the
   request UUID for the manager check and as the modifier on success.
   For example, a manager mismatch names the UUID
   (`service/worker/workerdeployment/workflow.go:1163-1206,1213-1215` and
   `service/worker/workerdeployment/client.go:1063-1070,1102-1109 @ v1.32.0`).
8. WHEN routing changes, THE registry SHALL update only the versions whose
   roles or ramp percentages change. Both Describe responses SHALL report
   the current change time for current, the ramp target and percentage
   change times for ramping, and the latest routing change for a demotion.
   For example, increasing a ramp keeps its start time and all times on
   the current version
   (`service/worker/workerdeployment/version_workflow.go:1005-1029` and
   `service/worker/workerdeployment/client.go:1720-1728,1832-1844 @ v1.32.0`).
9. WHEN a request would start a deployment in a namespace with at least
   100 deployments, THE registry SHALL return `RESOURCE_EXHAUSTED` with
   the namespace scope and worker deployment limits cause. For example,
   a poll can register another version of an existing deployment but
   cannot start a new deployment
   (`common/dynamicconfig/constants.go:1518-1522` and
   `service/worker/workerdeployment/client.go:376-382,398-403,1184-1202,1521-1535 @ v1.32.0`).
10. WHEN an update with `allow_no_pollers` fails after a start, THE registry
    SHALL keep the deployment or version it started and leave routing and
    the modifier unchanged. For example, a token mismatch can leave an
    empty deployment, and a failed queue check can leave a version that
    receives no traffic
    (`service/history/api/multioperation/api.go:344-374` and
    `service/worker/workerdeployment/workflow.go:869-888,946-965,1031-1049,1371-1406 @ v1.32.0`).
11. WHEN only a version's pollers can still stop its deletion, THE registry
    SHALL ask the home of each task queue registered for the version whether
    a worker of the version polled it in the last five minutes. Only a poll
    for a type of task that the version registered for that queue counts:
    workflow, activity or Nexus. THE registry SHALL ask all the homes at the
    same time and SHALL wait at most two seconds for them. For example, a
    version whose workers all poll node A cannot be deleted through node B,
    not even if they poll for Nexus tasks only
    (`service/worker/workerdeployment/version_activities.go:156-187` and
    `service/worker/workerdeployment/version_workflow.go:555-567,665-692 @ v1.32.0`).
12. IF a home reports a poll, THEN THE registry SHALL refuse the deletion with
    `FAILED_PRECONDITION`. IF a home does not answer and none reports a poll,
    THEN THE registry SHALL refuse it with `UNAVAILABLE`. Both SHALL leave the
    deployment as it was. A node that does not know the question, or that is
    not the queue's home, counts as one that does not answer.
13. WHEN the server deletes the oldest version to make room, THE registry
    SHALL pass over a version that was polled or whose homes did not all
    answer, and SHALL ask about all the versions that could go in one round
    (`service/worker/workerdeployment/workflow.go:1574-1590 @ v1.32.0`).
14. A workflow, activity or Nexus poll on a sticky queue SHALL register its
    version for the normal task queue that the poll names, and never for the
    sticky queue. For example, a version with 200 workers, each with its own
    sticky queue, has one workflow task queue. A poll on a sticky queue SHALL
    NOT stop the deletion of its version, because only polls of a registered
    queue count. A sticky queue that an earlier release stored with a version
    is still registered: until the version is deleted, it counts toward the
    limit of task queues and a recent poll of it stops the deletion
    (`service/matching/physical_task_queue_manager.go:820-822` and
    `common/tqid/task_queue_id.go:180-185,300-302 @ v1.32.0`).
15. WHEN a query is pinned to a drained version, THE runtime SHALL ask the
    home of the workflow's task queue for polls of that version for workflow
    tasks. THE runtime SHALL refuse the query as having no workers only if
    that home answers that there were none
    (`service/matching/task_queue_partition_manager.go:2418-2449 @ v1.32.0`).
16. IF a worker adds a task queue to a version while the homes are asked, THEN
    THE registry SHALL ask once more, about that queue and about every
    version that still lacks an answer. An answer to the second question
    SHALL count as one to the first. THE registry SHALL NOT ask a third time,
    and SHALL treat what is still open as a home that does not answer. One
    request therefore waits at most four seconds for the homes.
17. WHEN a worker of a version polls a sticky queue for activities or Nexus
    tasks, or polls its own queue for the server's commands, THE edge SHALL
    have the poll wait for that queue's unversioned tasks, because only a normal
    task queue keeps tasks for each version. THE runtime SHALL still start an
    activity on the worker's version
    (`service/matching/task_queue_partition_manager.go:747-763` and
    `common/tqid/task_queue_id.go:314,365 @ v1.32.0`).
    IF the worker's credentials limit it to one version, THEN THE edge SHALL have
    the poll wait for that version's tasks only. The credentials are checked
    against the normal queue that the poll names, so they don't cover what others
    put on the queue that it polls. v1.32.0 has no such credentials.

### Requirement 11: Version compute status

**User Story:** As an operator using compute configuration, I want a version summary to
report when the server last checked the version's compute provider and what that check
found, so that I can tell a provider that works from one that has stopped working.

`1.32.0` keeps one provider check result per version and reports it as
`WorkerDeploymentVersionSummary.compute_status.provider_validation`: the check's time
in `last_check_time`, and in `error_message` the reason it failed, or an empty string
when it passed (`service/worker/workerdeployment/compute_util.go:110-123 @ v1.32.0`).
The check runs when a configuration is stored, when a validate request names no
changes, and on a periodic timer with a six-hour default
(`go.temporal.io/auto-scaled-workers@v0.2.0-1.32.0.158.0`, `wci/workflow/workflow.go:32, 224-244, 280-330, 384-436, 524-558`;
`wci/client/config.go:86-90`). The status lives on the per-version controller and is
copied onto the version summary that `DescribeWorkerDeployment` and
`ListWorkerDeployments` return (`version_workflow.go:231-243, 1253-1278`,
`client.go:1830-1847`, `workflow.go:1865-1881 @ v1.32.0`).

Tokeira's Provider_Check is the smallest test that the configuration can be used by the
controller that will use it. It walks the scaling groups in ascending key order and stops
at the first that fails:

- a group whose provider names a `nexus_endpoint` passes when that endpoint is
  registered, and fails with `<key>: cannot connect to the compute provider: Nexus
  endpoint '<name>' is not registered`;
- a group whose provider names no endpoint fails with `<key>: Could not instantiate
  compute provider with type '<type>'`, the text `1.32.0` gives for a provider it does
  not run (`wci/workflow/activities.go:203-211`, `wci/workflow/compute_provider/registry.go:72-85`);
  Tokeira runs no in-process provider (`.kiro/specs/worker-compute-controller/requirements.md`,
  § Existing `ComputeProvider`);
- a group whose scaler is `rate-based` fails with `<key>: Could not instantiate scaling
  algorithm with type 'rate-based'` (`wci/workflow/activities.go:223-232`), because
  Tokeira's controller does not run that scaler.

For example, a version stores a configuration with one group `main` whose provider
names the endpoint `capacity` and whose scaler is `no-sync`. If `capacity` is
registered, the next describe reports `compute_status { provider_validation {
error_message: "" last_check_time: <the store's check time> } }`. If the operator then
deletes the endpoint, the check six hours later reports `error_message: "main: cannot
connect to the compute provider: Nexus endpoint 'capacity' is not registered"` with that
check's time.

The following checks run with worker compute enabled. When the controller
is disabled the registry accepts shape-valid configurations without starting
a service (`.kiro/specs/worker-compute-controller/design.md` § Startup policy and bootstrap).

#### Acceptance Criteria

1. WHEN a compute configuration with at least one scaling group is stored for a version,
   THE worker-compute controller SHALL run the Provider_Check against it and record the
   result within one catalog sweep interval of the store
   (`CATALOG_RECONCILE_INTERVAL` in `crates/tokeira-runtime/src/worker_compute/mod.rs`)
   even when the store's reconcile hint is dropped. Criterion 9 covers the
   exception for an identical restore after a failed removal write.
2. WHEN a `ValidateWorkerDeploymentVersionComputeConfig` request names no scaling group
   to add, change or remove, and the version's stored configuration has at least one
   scaling group, THE server SHALL run the Provider_Check against that configuration
   and record the result before it answers, as `1.32.0` does
   (`wci/workflow/workflow.go:312-328`). A failed check SHALL return
   `INVALID_ARGUMENT` with the recorded message. Without a stored configuration,
   the same request SHALL return `INVALID_ARGUMENT` without recording a result
   (`wci/client/client.go:340-357` and
   `service/worker/workerdeployment/client.go:2148-2160 @ v1.32.0`).
3. WHILE a version has a compute configuration with at least one scaling group, THE
   controller SHALL run the Provider_Check again six hours after the previous one. The
   six hours are a constant: Tokeira does not adopt
   `workercontroller.periodic_validation_interval_s`.
4. THE controller SHALL keep only the last result: the check's time and its error
   message, empty when the check passed. It SHALL keep it on the version's
   `WorkerComputeControllerRecord` (`crates/tokeira-storage/src/worker_compute.rs`),
   not on the deployment registry document, for every version with a stored compute
   configuration, including one whose groups the controller does not scale.
5. WHEN `DescribeWorkerDeployment` or `ListWorkerDeployments` returns a version summary,
   THE server SHALL set `compute_status.provider_validation` to the version's last
   result, with `last_check_time` set to the check's time and `error_message` to its
   error message.
6. WHILE a version has never had a Provider_Check result, THE server SHALL leave
   `compute_status` unset. A build registered again after deletion or eviction
   starts unchecked. For example, a poller registering `v1` again sees no
   result even if the previous `v1` failed validation
   (`service/worker/workerdeployment/util.go:449-473 @ v1.32.0`).
7. WHEN a version's compute configuration is replaced, THE controller SHALL check the
   new configuration and replace the last result; until that check is recorded, the
   summary reports the previous result.
8. WHEN a version's compute configuration is removed, THE controller SHALL stop
   checking it and SHALL keep the last result, which the summary goes on reporting, as
   `1.32.0` does. The configuration update writes only the configuration and
   modifier. The status changes on a validation signal or initial synchronization
   (`service/worker/workerdeployment/version_workflow.go:238-241,471-474,1261-1274 @ v1.32.0`).
   Removing every group deletes the controller and cancels its timer
   (`wci/workflow/workflow.go:370-382, 455-460`). A restore SHALL make a check
   due as in criterion 1, even if the identical configuration returns before
   the reconciler reads the version and a different node runs the sweep.
9. IF recording a result fails, THEN THE controller SHALL preserve the last
   committed result and retry a due check on the next sweep. A transient
   failure also preserves the status in `1.32.0`
   (`wci/workflow/workflow.go:541-552`). For an explicit validation before
   the deadline, THE server SHALL report the storage error and make a
   best-effort write to request a retry. If storage also rejects that write,
   the previous deadline still applies because no durable retry request exists.
   Recording a committed removal is also best effort. IF that write fails,
   THEN THE server SHALL log a warning and return success. A hint or sweep
   can still record the empty configuration. IF the same configuration
   returns before either observes the removal, THEN THE controller SHALL
   keep the previous deadline. For example, restoring `main` one hour after
   its last check can leave five hours until the next check.
10. WHEN a configuration is stored, or validated with changes, THE server SHALL answer
    from the configuration's shape alone and SHALL NOT refuse it for a failing
    Provider_Check; a store's check is recorded as criterion 1 states. `1.32.0`
    refuses such a store or validation with `INVALID_ARGUMENT` and leaves the last
    result unchanged (`wci/workflow/workflow.go:296-318,386-406`).
    Tokeira resolves the endpoint separately so that a version
    and its endpoint can be created in either order
    (`.kiro/specs/worker-compute-controller/requirements.md`, § Existing
    `ComputeProvider`). It is visible only with compute configuration in use, which
    `1.32.0` switches off by default (`wci/client/config.go:23-27, 48-52`).
11. A property test SHALL pin the Provider_Check's answer and the reported status
    across stores, replacements, removals, endpoint changes and elapsed time.

### Requirement 12: Final-release posture of Worker Versioning V1/V2

**User Story:** As a maintainer, I want the deprecated V1/V2 posture confirmed
unchanged, so that the campaign does not reverse a decision `1.32.0` kept.

#### Acceptance Criteria

1. THE V1/V2 build-ID and versioning-rule APIs SHALL keep the Stock_Rejection Tokeira
   returns at `1.31.0`, since `1.32.0` keeps them gated off by default
   (`tests/versioning_test.go @ v1.32.0`; umbrella out-of-scope list).
2. `TestVersioningFunctionalSuite` SHALL stay skipped by name in the fork's registry
   with the umbrella's cited reason.
3. `server_scaled_provider_cloud_run` SHALL stay advertised `false`.

### Requirement 13: Conformance setup and evidence

**User Story:** As a maintainer, I want every versioning leaf either run on public paths
or skipped by name with its reason, so that the suites measure what Tokeira serves.

#### Acceptance Criteria

1. `TestVersioning3FunctionalSuite/TestChildWorkflowExplicitAutoUpgradeOverrideTakesPrecedence`
   and `TestVersioning3OneTimeOverrideFunctionalSuite/TestChildWorkflowExplicitOverrideRoutesToTargetAndClears`
   SHALL be skipped by name in the fork's registry with the existing reason: they
   install internal task-queue routing revisions through
   `SyncDeploymentUserData`/`GetTaskQueueUserData`, which have no public API
   equivalent (`tests/versioning_test_env.go:544-612`; `tests/versioning_3_test.go
   @ v1.32.0`). No conformance RPC is added for them.
2. THE explicit child override those two tests reach SHALL be covered by Property 7 and
   by a Tokeira integration test that starts a child with an explicit override through
   public paths. The other eleven leaves of the one-time override suite SHALL run on
   public paths.
3. Tests that need a routing view no public path can produce, such as a rolled-back
   partition, SHALL be skipped by name with a cited reason.
4. WHEN this spec lands, `TestDeploymentVersionSuite`, `TestVersioning3FunctionalSuite`,
   `TestVersioning3OneTimeOverrideFunctionalSuite` and `TestWorkerDeploymentSuite`
   SHALL each run clean or classified three times on Conformance_Branch, and their
   Ledger rows SHALL record pass, fail and classified-skip counts.

### Requirement 14: Current and ramping version across deployments

**User Story:** As an operator who moves a task queue between deployments, I want the
task queue to follow the version `1.32.0` would pick, so that routing does not depend on
deployment names.

#### Acceptance Criteria

1. WHEN several deployments serve a queue, THE runtime SHALL select current
   from the configurations delivered to that queue name and type. Among named
   current builds serving it, the latest `current_version_changed_time` wins.
   If none qualify, the latest explicit unversioned current wins, or the queue
   defaults to unversioned with revision zero
   (`common/worker_versioning/worker_versioning.go:899-907,1013-1025,1039-1043 @ v1.32.0`).
2. WHEN selecting a ramp, THE runtime SHALL independently choose the serving
   ramp build with the latest `ramping_version_percentage_changed_time`.
   If none qualify, the latest percentage change with no ramp build supplies
   the unversioned ramp or clears it
   (`common/worker_versioning/worker_versioning.go:917-934,1027-1035,1044-1048 @ v1.32.0`).
3. IF a named target does not serve the queue name and type, THEN THE runtime
   SHALL exclude that target regardless of its change time.
4. WHEN a named target qualifies, THE runtime SHALL prefer it over a more
   recent unversioned setting for the same choice
   (`common/worker_versioning/worker_versioning.go:1013-1048 @ v1.32.0`).
5. WHEN routing, describing a queue or attributing its backlog, THE runtime
   SHALL use the same winning current and ramp. For example, both `a.v1` and
   `b.v1` serve `q`. If `a.v1` became current at 10:00 and `b.v1` at 11:00,
   all three operations choose `b.v1` as current
   (`service/matching/task_queue_partition_manager.go:1256-1282,1380-1409,2144-2165 @ v1.32.0`).

### Requirement 15: Workflow task completion version checks

**User Story:** As a worker author, I want a refusal before my commands take
effect when I complete a task with incompatible version information.

#### Acceptance Criteria

1. WHEN a worker completes a workflow task, THE runtime SHALL check the running
   execution and started task, then the paused-run forced-task restriction, then
   the following three refusals in order, before pagination, command namespace
   resolution or continue-as-new queue membership checks
   (`service/history/api/respondworkflowtaskcompleted/api.go:202-283 @ v1.32.0`).
2. IF the behavior is nonzero with neither a deprecated deployment nor VERSIONED
   options, THEN THE runtime SHALL return `INVALID_ARGUMENT` "versioning behavior
   cannot be specified without deployment options being set with versioned mode".
3. IF a run has an assigned build ID, no sticky queue and a completion stamp
   whose build differs from the started task's build, THEN THE runtime SHALL
   return `NOT_FOUND` with both builds in order, using an empty string for an
   absent stamp. For example, builds old and new give "this workflow task was
   dispatched to Build ID old, not new".
4. IF the previous stamp used versioning, the completion stamp does not, the
   options are not VERSIONED and the effective behavior is UNSPECIFIED, THEN THE
   runtime SHALL return `INVALID_ARGUMENT` "Workflow using versioning must
   continue to use versioning."
5. WHEN any of these refusals applies, THE runtime SHALL preserve the task,
   history, buffered queries and update waiters and record no workflow task
   completion outcome. The run and its derived effects stay unchanged except
   for the speculative sticky reset below. For example, the worker can retry a
   normal task with the same token
   (`service/history/api/respondworkflowtaskcompleted/api.go:221-272,348-355,487-501 @ v1.32.0`).
6. WHEN a version refusal occurs on a speculative task with a sticky queue,
   THE runtime SHALL attempt to clear sticky affinity without changing the
   refusal. IF a successor has replaced the speculative task, THEN THE runtime
   SHALL preserve the successor's affinity. For example, a delayed reset for a
   task on queue a leaves its successor on queue b
   (`service/history/api/respondworkflowtaskcompleted/api.go:166-197,1159-1173 @ v1.32.0`).
7. WHEN a completion commits a workflow task failure, THE edge SHALL deliver
   supplied query results before returning the error. For example, a worker can
   answer a query even when one of its commands fails validation
   (`service/history/api/respondworkflowtaskcompleted/api.go:510-513,768-780 @ v1.32.0`).

### Requirement 16: Routing received by each task queue

**User Story:** As an operator, I want each queue to use the routing it received
so that traffic and pinned workflow notifications agree.

#### Acceptance Criteria

1. WHEN a version first registers a queue name and type, THE registry SHALL deliver
   the deployment's full routing configuration to that queue. A repeat poll of
   the same type on the same version leaves the queue unchanged
   (`service/worker/workerdeployment/workflow.go:706-741` and
   `service/worker/workerdeployment/version_workflow.go:774-794,1446-1456,1531-1552 @ v1.32.0`).
2. WHEN current changes, THE registry SHALL deliver the resulting configuration
   to the queues of both the new and demoted builds. Promoting a ramp clears
   it in that delivery
   (`service/worker/workerdeployment/workflow.go:1433-1508 @ v1.32.0`).
3. WHEN a ramp changes, THE registry SHALL deliver to the queues of the new
   and displaced ramping builds. Setting or clearing a ramp to unversioned
   workers delivers through current. Moving that ramp to R delivers only
   through R. For example, a queue served only by C keeps its 10% unversioned
   ramp when R starts receiving 50% on other queues
   (`service/worker/workerdeployment/workflow.go:895-941,989-1005,1063-1126 @ v1.32.0`).
4. WHEN routing a task or comparing a pin with the queue's target, THE
   runtime SHALL use the newest configuration delivered to that queue for
   the deployment. A named build that does not serve the queue contributes
   no answer. An explicit unversioned target retains the delivered revision
   (`service/matching/matching_engine.go:2314-2323`,
   `common/worker_versioning/worker_versioning.go:844-870,899-907,917-934,1013-1048`
   and `service/matching/task_queue_partition_manager.go:2156-2172,2198-2209 @ v1.32.0`).
5. WHEN a version drains, THE registry SHALL retain its queues' routing.
   WHEN a version is removed, THE registry SHALL forget the routing only for
   queue names and types losing their last membership in that deployment
   (`service/worker/workerdeployment/version_workflow.go:588-640,1200-1212`
   and `service/matching/matching_engine.go:3857-3894 @ v1.32.0`).
6. WHEN a registration or change delivers routing, THE registry SHALL commit
   the deliveries and the change under the same registry generation. A workflow
   task uses only the registry read it already needs.
7. IF the deployment document has no queue records, THEN THE runtime SHALL
   preserve the routing answers implied by its versions and target revisions
   until each queue receives a configuration.
8. WHEN describing a queue or apportioning its backlog, THE runtime SHALL
   use the targets and percentage delivered to that type. For example, the
   activity queue can keep a 10% unversioned ramp while the workflow queue
   with the same name ramps to R
   (`service/matching/task_queue_partition_manager.go:1256-1282,1380-1409 @ v1.32.0`).
9. WHEN a successor requests the ramping version, THE runtime SHALL bypass
   the percentage split only for a named ramp. A ramp to unversioned workers
   uses the ordinary workflow ID split. The selected target and its revision
   travel together for dispatch and notification
   (`common/worker_versioning/worker_versioning.go:844-870` and
   `service/matching/task_queue_partition_manager.go:2156-2172 @ v1.32.0`).
10. WHEN an activity upgrades automatically or its workflow's pinned build
    does not serve the activity queue, THE runtime SHALL use that activity
    queue's routing. A dependent pinned activity stays on the pinned build
    (`service/matching/task_queue_partition_manager.go:2144-2165,2186-2239 @ v1.32.0`).
11. WHEN dispatching Nexus work to a worker endpoint, THE runtime SHALL
    use the endpoint's Nexus queue and the split for an empty workflow ID
    (`service/matching/task_queue_partition_manager.go:1118-1128,2144-2165`
    and `common/worker_versioning/worker_versioning.go:857-869,949-956 @ v1.32.0`).
12. IF the stored routing version is unknown, THEN THE reader SHALL warn and
    use the fallback for absent queue records. IF a known version contains
    a corrupt delivery, THEN THE reader SHALL reject it and identify the
    deployment when its key is readable.
13. WHEN a successful write reconstructs missing records for a deployment
    with registered queues and a positive routing revision, THE registry
    SHALL count the recovery and warn that a queue may have lost a retained
    ramp. The warning identifies the namespace, deployment and number of queues.
14. WHEN workflow, activity or Nexus dispatch reads routing, THE registry SHALL
    share a complete namespace listing for one second from completion unless
    a local write or a notice of another node's write invalidates it. THE
    registry SHALL keep the latest complete delivery in read start order for
    five minutes after use and while a reader holds that delivery. A
    completed initializer alone cannot extend that time. For example, two
    requests a minute apart can both reach C during an outage.
    WHEN a local write or deletion takes effect, THE registry SHALL clear
    the retry delay and detach the current read so the next lookup can start
    a shared read. Callers already waiting can finish with the old answer.
    IF the current read fails or is cancelled, THEN THE registry SHALL delay
    the next attempt by one second unless another local write intervenes.
    A detached read cannot set this delay. IF the budget passed to
    `wait_for_routing` is zero, THEN THE registry SHALL time out the call
    without starting a read, even with cached routing.
    WHEN a workflow root caller arrives after a local write, THE registry
    SHALL require a listing started after that write or return a retryable
    error. WHEN a non-root caller finds a delivery during a refresh or
    retry delay, THE registry SHALL return the latest delivery immediately,
    even when that caller starts the refresh. WHEN a workflow root caller goes
    away while the read that it began still runs, THE registry SHALL finish the
    read for the callers that wait for it. WHEN a detached success supplies the
    first delivery during a retry delay, THE registry SHALL wake the non-root
    initializer without waiting for the retry. For example, after promotion
    from C to R, an activity can start the read and dispatch to C while a
    workflow root waits for R
    (`service/matching/user_data_manager.go:164-177,193-214,237-256,266-275,314-350,560-576,861-865`,
    `service/matching/task_queue_partition_manager.go:2144-2156,2451-2457`,
    `common/dynamicconfig/constants.go:1320-1324 @ v1.32.0`).
15. WHEN the watcher observes changed routing for a live waiting Nexus task,
    THE broker SHALL select again under the original attempt deadline and
    keep the response token. WHEN adding a task, moving it to another build or
    selecting the same build again, THE broker SHALL report no-poller demand
    only if no worker is waiting and no named worker has polled that build
    on that queue in the last five seconds
    (`service/matching/task_queue_partition_manager.go:832-856,1133-1163`,
    `service/matching/physical_task_queue_manager.go:646-654` and
    `common/dynamicconfig/constants.go:1461-1465 @ v1.32.0`).
    WHILE a refresh is pending or failing, THE broker SHALL keep live tasks
    available at their last destination. WHEN the watcher refreshes an
    invalidated delivery and another caller is reading its replacement,
    THE watcher SHALL join that read. THE watcher SHALL wait at least one
    second from the end of one attempt to the start of its next attempt
    and stop if its check before a read finds no live tasks to watch
    (`service/matching/task_queue_partition_manager.go:1116-1156 @ v1.32.0`).
16. IF the encoded deployment exceeds the DSQL value limit, THEN THE store
    SHALL refuse the write and name the deployment, the limit and a remedy.
17. IF the first routing read fails with no delivery available, THEN THE
    registry SHALL return a retryable error to durable dispatch and to a
    workflow root description, including an enhanced description. WHEN a
    Nexus HTTP request or a description of an activity queue, Nexus queue
    or non-root workflow partition needs initial routing, THE caller SHALL
    wait for a delivery within the matching call
    (`service/matching/user_data_manager.go:164-176,224-240,266-275,320-341,357-367,398-416`,
    `service/matching/matching_engine.go:462-475,1438-1450,1593-1602,2645-2653 @ v1.32.0`).
    WHEN waiting for routing, THE service SHALL bound the wait by one
    minute and any earlier caller deadline. WHEN a Nexus HTTP request
    has no timeout header, THE edge SHALL set its dispatch deadline to
    one minute from dispatch.
    IF the wait expires, THEN a description SHALL return `DeadlineExceeded`
    and a Nexus HTTP request SHALL return HTTP 520 with `UPSTREAM_TIMEOUT`.
    For example, an activity description times out after two seconds with
    a two-second deadline and after one minute without a deadline
    (`client/matching/client.go:29-33,366-368,457-459`,
    `client/matching/client_gen.go:193-210`,
    `service/frontend/workflow_handler.go:3398-3404`,
    `common/nexus/failure.go:415-422` and
    `common/nexus/nexusrpc/server.go:158-159 @ v1.32.0`).
18. WHEN a queue's routing changes, THE runtime SHALL at once give each workflow
    task and each activity that waits there, on whichever node and under any
    version, to the version that it now routes to: a pinned task to its pin, any other task to the
    version selected for its workflow ID, or to unversioned workers when the
    routing names no version. For example, when green ramps to 25% over 40
    waiting unversioned tasks, green receives those whose workflow IDs the ramp
    selects and unversioned workers receive the rest. When blue then becomes
    current it receives the rest and green keeps its share
    (`service/matching/task_queue_partition_manager.go:889-950,2122-2267,2460-2487 @ v1.32.0`).
19. WHEN a poll takes a workflow task that no longer routes to the poll's
    version, THE runtime SHALL keep the poll waiting. IF the poll's node owns
    the run, THEN THE runtime SHALL offer the task at once to the version that
    it routes to. IF another node owns the run, THEN that node SHALL read the
    routing again before it refuses the start, and the poll's node SHALL then
    offer the task at once to the version that it routes to. A task offered to the worker that caches its
    run SHALL move only to another named version and only while the run is not
    pinned. For example, a cached task on blue goes to green's workers once
    green is current, and stays with blue when current is unset
    (`service/matching/task_queue_partition_manager.go:2168-2172,2214-2224,2263-2267 @ v1.32.0`).
20. WHEN moving waiting tasks, THE runtime SHALL read each waiting
    run at most once for each change of the queue's routing that a node
    observes, however many polls arrive, and SHALL NOT hold up polls, starts
    or the routing change while it reads. WHEN routing changes again before
    every task has moved, THE runtime SHALL route all the waiting tasks by the
    later change and stop applying the earlier one after at most one more run
    read. For example, when a ramp goes from 25% to 50% while the first tasks
    are moving, every task that 50% selects goes to the ramp's workers at once.
21. WHEN routing an activity of a pinned run, THE runtime SHALL keep it on the
    pin if that version's workers have polled the activity's queue, and
    otherwise route it as that queue's own current and ramping versions say. The
    first poll of the pin on that queue changes the queue's routing. WHEN an
    activity's run has a higher routing revision than the version that its
    queue selects, and that version belongs to the run's own deployment, THE
    runtime SHALL route the activity to the run's version with the run's
    revision. For example, the activities of a run that has just moved to green
    stay with green while their queue still names blue
    (`service/history/worker_versioning_util.go:213-225` and
    `service/matching/task_queue_partition_manager.go:2156-2240,2355-2374 @ v1.32.0`).
22. WHEN a node stores a change of a namespace's routing, THE node SHALL tell
    every other node of the placement, all at the same time, and SHALL answer the
    caller without waiting for them. THE node SHALL tell one that doesn't answer,
    or that can't read the routing, again after a second, three times in all. A
    node that is told SHALL read the stored routing at once, also when no task
    waits there, and SHALL route by it from then on. IF that read outlasts the
    half second that the message may take, THEN THE node SHALL finish it without
    being told again, and starts and polls that need the routing SHALL wait for
    it instead of being refused. IF a node hears nothing, THEN it SHALL follow at
    the next poll of a named version or at discovery, within about six seconds.
    For example, node A stores that green is current while tasks for blue wait on
    node B. Green's waiting poll on node B gets one at once
    (`service/matching/matching_engine.go:2200-2350` and
    `service/matching/user_data_manager.go:211-218,294-350,579-663 @ v1.32.0`).
23. WHEN a task arrives on a queue within two seconds after the queue's routing
    changed there, THE runtime SHALL check its route once, because the node that
    offers it may have read the routing before the change.

### Requirement 17: Worker Deployment conflict tokens

**User Story:** As an operator, I want a token from Describe to stay valid
while workers register so I can change routing without racing their polls.

#### Acceptance Criteria

1. WHEN a deployment starts, THE registry SHALL give it a nonempty public
   token. WHEN Create sees the same request ID or Describe reads the
   deployment, THE service SHALL return its current token
   (`service/worker/workerdeployment/workflow.go:281-295,538-552` and
   `service/worker/workerdeployment/client.go:635,1287-1292 @ v1.32.0`).
2. WHEN a successful current, ramp or manager update changes its target,
   ramp percentage or last modifier, THE registry SHALL replace and return
   the public token. For example, a second operator setting the same
   current build changes the token even when the routing revision stays put
   (`service/worker/workerdeployment/workflow.go:895-897,964-976,1291-1300,1410-1412,1531-1542 @ v1.32.0`).
3. WHEN a setter repeats the target, applicable percentage and last
   modifier, THE service SHALL return the existing token before checking
   the supplied bytes. IF a different request supplies nonempty bytes
   unequal to the token, THEN THE service SHALL return `FAILED_PRECONDITION`
   with `conflict token mismatch`. WHEN the supplied token is empty,
   THE service SHALL skip the comparison
   (`service/worker/workerdeployment/workflow.go:796-804,1250-1256,1305-1310`
   and `service/worker/workerdeployment/client.go:309-322,406-410,905-915,1022-1035 @ v1.32.0`).
4. WHEN versions or queues register, versions are removed, metadata,
   compute or drainage changes, or routing propagates, THE registry SHALL
   preserve an existing deployment's public token. For example, Describe,
   a poll on a new queue and SetCurrent with the described token succeed
   in that order
   (`service/worker/workerdeployment/workflow.go:188-238,650-693,718-757,1209-1217`
   and `service/worker/workerdeployment/version_workflow.go:395-433,471-474,774-794,1200-1212,1345-1368 @ v1.32.0`).
5. WHEN two writes use the same registry generation, THE repository SHALL
   accept at most one, even if both preserve the public token.
6. IF a record has no separate public token, THEN THE registry SHALL
   return and accept that record's generation. A version-only write SHALL
   preserve that value across restart.

### Requirement 18: Moving to unversioned workers

**User Story:** As an operator, I want to unset the current version so that
unpinned workflows can continue on unversioned workers.

#### Acceptance Criteria

1. WHEN a non-speculative workflow task starts on a different deployment
   from the unpinned workflow's effective deployment, THE runtime SHALL
   start or replace the transition with the poller's target. For example,
   after current is unset, an unversioned worker starts a task for a run on
   v1 and the transition targets unversioned workers
   (`service/history/api/recordworkflowtaskstarted/api.go:151-205 @ v1.32.0`).
2. WHEN a different activity poller matches the unpinned workflow queue's
   target, including when both are unversioned, THE runtime SHALL commit
   the transition and ensure a workflow task exists before refusing the
   activity start. WHILE a transition is pending, THE runtime SHALL refuse
   further activity starts in the same way
   (`service/history/api/recordactivitytaskstarted/api.go:71-91,198-248 @ v1.32.0`).
3. WHILE a workflow is pinned, THE runtime SHALL leave its deployment
   unchanged on a poll from a different deployment
   (`service/history/api/recordactivitytaskstarted/api.go:204-207` and
   `service/history/workflow/mutable_state_impl.go:9741-9748 @ v1.32.0`).
4. WHEN a transition starts, THE kernel SHALL clear sticky affinity and
   replace delivery of an unstarted non-speculative workflow task. WHILE
   the target is unversioned, THE kernel SHALL use auto-upgrade behavior
   with no effective deployment, including after snapshot recovery
   (`service/history/workflow/mutable_state_impl.go:9761-9789,9861-9892` and
   `service/history/workflow/util.go:180-189,216-225 @ v1.32.0`).
5. WHILE the transition targets unversioned workers, THE service SHALL
   return a present `version_transition` in Describe with no
   `deployment_version` and with `version` set to `__unversioned__`
   (`service/frontend/workflow_handler.go:3335` and
   `common/worker_versioning/worker_versioning.go:42,1124-1129,1210-1215 @ v1.32.0`).
6. WHEN a workflow task completes, THE kernel SHALL close a pending
   transition and reschedule waiting activities only if the completing
   worker matches its latest target. WHEN an unversioned worker completes
   with unspecified behavior, THE kernel SHALL clear the reported version
   in live execution and replay
   (`service/history/workflow/workflow_task_state_machine.go:1337-1405 @ v1.32.0`).
7. WHEN a workflow task completes with effective auto-upgrade behavior,
   THE kernel SHALL let the next task follow the queue's current routing.
   For example, removing the current version lets the task reach unversioned
   workers even if the first task ran eagerly
   (`service/history/worker_versioning_util.go:200-211` and
   `common/worker_versioning/worker_versioning.go:268-285 @ v1.32.0`).
8. WHEN a worker supplies a sticky queue on completion, THE kernel SHALL
   set it only if any assigned legacy build matches the worker's stamp and
   any transition remaining after the completed event matches the worker's
   deployment name and build ID from versioned deployment options. The event
   can finish a named move using the deprecated deployment. For example,
   a worker reporting only the deprecated `v1` keeps its sticky queue when
   completing a move to `v1`. During a move to unversioned workers it can
   also keep that queue because its versioned options are absent
   (`service/history/workflow/workflow_task_state_machine.go:826-838,1336-1352`,
   `common/worker_versioning/worker_versioning.go:234-242` and
   `service/history/api/respondworkflowtaskcompleted/api.go:222,337-365 @ v1.32.0`).
   Two unversioned deployments match. This applies to a recorded completion,
   a discarded speculative task and an expired heartbeat. For example, if
   an activity starts a move to unversioned workers while v1 runs a task,
   a completion with v1 in its options leaves the next task on the normal queue
   (`service/history/api/respondworkflowtaskcompleted/api.go:221-232,317-365` and
   `service/history/workflow/mutable_state_impl.go:9705-9720 @ v1.32.0`).
9. WHEN a transition replaces a waiting workflow task, THE runtime SHALL
   select its queue using the same auto-upgrade routing as recovery and
   forwarded start validation. For example, if current advances from v2
   to v3 before publication, the replacement goes to v3
   (`service/history/workflow/mutable_state_impl.go:9861-9892`,
   `service/history/workflow/util.go:216-225` and
   `service/matching/task_queue_partition_manager.go:2355-2374 @ v1.32.0`).
10. WHEN the poller matches the effective deployment, THE runtime SHALL
    skip the transition request for both workflow and activity starts.
    For example, a v2 poller during a move to v2 needs no second move
    (`service/history/api/recordworkflowtaskstarted/api.go:180-195` and
    `service/history/api/recordactivitytaskstarted/api.go:198-206 @ v1.32.0`).
11. IF asked to move an unpinned run to its effective deployment, THE
    kernel SHALL return an internal error without changing the run. Both local
    and forwarded starts SHALL report `INTERNAL`.
    For example, asking an unversioned run to move to unversioned workers
    leaves its sticky queue and revision intact
    (`service/history/workflow/mutable_state_impl.go:9741-9759 @ v1.32.0`).

### Requirement 19: Worker information on start, completion and Describe

**User Story:** As an operator, I want to see which build or deployment a
workflow and its pending activities used so I can identify the workers involved.

#### Acceptance Criteria

1. WHEN a client describes a run, THE service SHALL return its assigned and
   inherited build IDs independently. For example, a deployment build alone
   leaves both strings empty
   (`service/history/api/describeworkflow/api.go:136-141 @ v1.32.0`).
2. WHEN an activity starts on a deployment, THE service SHALL retain the
   last such version across retries and report it in `last_deployment_version`
   and `last_worker_deployment_version`. For example, deployment orders and
   build a.1 give the string orders.a.1. THE service SHALL leave
   `last_deployment` and `last_worker_version_stamp` absent
   (`service/history/workflow/mutable_state_impl.go:4379-4382` and
   `service/history/workflow/activity.go:100-112 @ v1.32.0`).
3. WHEN an activity requests the workflow build and its workflow has an
   assignment at schedule time, THE service SHALL report `use_workflow_build_id`.
   WHEN the activity has no workflow assignment, THE service SHALL return
   its last nonempty independent assignment or omit the oneof if absent
   (`service/history/workflow/mutable_state_impl.go:4262-4272,4455-4472` and
   `service/history/workflow/activity.go:106-112 @ v1.32.0`).
4. WHEN a start includes `eager_worker_deployment_options`, THE service SHALL
   ignore them for both admission and routing. For example, a missing build
   permits both ordinary and eager starts. An eager task starts without a
   worker deployment or stamp, even with a workflow override
   (`service/history/api/startworkflow/api.go:133-159,254-274` and
   `service/history/api/create_workflow_util.go:90-118 @ v1.32.0`).
5. WHEN a worker polls for a workflow, activity or Nexus task or completes
   a workflow task, THE frontend SHALL return the first `INVALID_ARGUMENT`
   in the design's order. A sticky queue needs a normal name if
   `use_versioning` is true or deployment options are present. The legacy
   capabilities or stamp need a build if `use_versioning` is true and
   may never exceed 255 build bytes. VERSIONED options need both fields,
   each at most 480 bytes and neither starting with `__`. The name may
   contain neither `.` nor `:`. Other modes skip only the options checks.
   For example, an unversioned worker with a 256-byte capability build
   cannot poll, even with valid deployment options
   (`service/frontend/workflow_handler.go:1084,1223-1230,1358,6329,6600-6635`,
   `common/dynamicconfig/constants.go:494-506` and
   `common/worker_versioning/worker_versioning.go:589-639 @ v1.32.0`).
6. WHEN a workflow task completes, THE service SHALL record the nonempty
   options name in any mode, falling back to the legacy series name. THE
   service SHALL select the version from VERSIONED options or a complete
   legacy pair. For example, unversioned options naming blue and a legacy
   red.a record the name blue and the version red.a
   (`service/history/workflow/workflow_task_state_machine.go:812-839` and
   `common/worker_versioning/worker_versioning.go:234-259 @ v1.32.0`).
7. WHEN a completion with a legacy deployment supplies options in any mode
   other than VERSIONED, THE service SHALL record UNSPECIFIED behavior.
   WHERE options are absent, THE service SHALL preserve the reported behavior
   on accepted completions. The missing-deployment check in Requirement 15 applies
   (`service/history/api/respondworkflowtaskcompleted/api.go:221-229` and
   `service/history/workflow/workflow_task_state_machine.go:818-839 @ v1.32.0`).
8. WHEN an authorized worker polls, THE frontend SHALL check the deadline
   first and the identity before versioning. THE frontend SHALL check the
   queue after versioning for workflow polls and before identity for activity
   and Nexus polls. THE Nexus handler SHALL accept authorized heartbeats
   after the identity check and before versioning. For example, a missing
   queue and a missing versioned build give the build error on a workflow
   poll and the queue error on the other two polls
   (`service/frontend/workflow_handler.go:1071-1105,1341-1369,6287-6335 @ v1.32.0`).
9. WHEN visibility records a run, THE service SHALL take
   `TemporalWorkerDeployment` from the override target, then the stored
   deployment version, then the worker deployment name. For example, an
   unversioned worker that reports the name orders makes the run searchable
   by orders with or without an inherited build
   (`service/history/workflow/mutable_state_impl.go:4061-4066,9665-9676 @ v1.32.0`).
10. IF the pending activity observations in a run's state extension are
    invalid, THEN storage SHALL discard them together, warn with the run ID,
    count the discard and preserve inheritance, history stamps, assignments,
    routing and fences. For example, a mismatched schedule can hide the
    deployment version in Describe. A run that inherits b still reports b
    and sends its first workflow task, any retry and a buffered query to b.
    If only a failed first poll assigned b, the retry follows assignment
    rules. An activity scheduled without a workflow assignment keeps
    where its pending attempt was offered
    (`common/worker_versioning/worker_versioning.go:286-295`,
    `service/history/api/queryworkflow/api.go:154-178,338-348` and
    `service/history/worker_versioning_util.go:200-236 @ v1.32.0`).

### Requirement 20: Worker versions in workflow history

**User Story:** As an operator, I want history and Describe to agree about a
pending activity's build after a workflow reset.

#### Acceptance Criteria

1. WHEN a worker schedules an activity, THE service SHALL copy the command's
   `use_workflow_build_id` into the scheduled event. For example, two commands
   in one completion can record true and false respectively
   (`service/history/historybuilder/event_factory.go:230-250 @ v1.32.0`).
2. WHEN a task starts through Matching, THE service SHALL record the poll
   stamp and legacy redirect counter on its start event. For example, a
   worker reporting build b without opting in records b and false, while a
   deployment worker supplies no stamp
   (`common/worker_versioning/worker_versioning.go:546-561` and
   `service/history/historybuilder/event_factory.go:136-149,264-275 @ v1.32.0`).
3. WHEN an activity start is transient, THE service SHALL materialize it
   with the terminal completion or failure stamp if present, otherwise with
   the last versioned build recorded for the activity. For example, after
   a worker on b starts a retryable activity, a timeout or cancellation
   records b and true even if the deployment observations are unreadable.
   An activity without a versioned build has no fallback stamp
   (`service/history/workflow/mutable_state_impl.go:4303-4343,4495,4544,4598,4809 @ v1.32.0`).
4. WHEN a workflow task completes, THE service SHALL record the response
   stamp independently of the stamp on the start. For example, an empty
   stamp on completion remains present even after an unstamped start
   (`service/history/workflow/workflow_task_state_machine.go:789-805,829-838 @ v1.32.0`).
5. WHEN rebuilding a history prefix, THE service SHALL restore each pending
   activity's assignment from its own schedule and start. For example, after
   reset a pending activity that selected an assigned workflow build still
   reports that choice in Describe
   (`service/history/workflow/mutable_state_rebuilder.go:311-330` and
   `service/history/workflow/mutable_state_impl.go:4262-4272,4451-4472 @ v1.32.0`).
6. WHEN a stored event lacks these fields, THE reader SHALL use false for
   the flag, no stamp and zero for the redirect count. For example, a
   scheduled activity in TKH2 has no workflow build assignment on replay.
7. WHEN a continue-as-new or child command is accepted, THE service SHALL
   record its `inherit_build_id` value in history. For example, a child
   with an explicit override still records true if requested
   (`service/history/historybuilder/event_factory.go:500,875 @ v1.32.0`).
8. IF the flag is true, the run has no assigned build and the command
   names a different nonempty queue, THEN THE service SHALL fail the
   workflow task with the command's bad attributes cause. For example,
   a worker stamp alone cannot authorize a change from orders to billing
   (`service/history/api/respondworkflowtaskcompleted/workflow_task_completed_handler.go:1081-1087,1208-1214 @ v1.32.0`).
9. WHEN a continue-as-new command or a child without an explicit override
   requests inheritance and the source has unspecified effective behavior,
   THE service SHALL use the current assignment or, if absent, the latest
   opted-in worker stamp. Otherwise THE service SHALL supply neither.
   For example, a child inherits the assignment at transfer even if its
   parent had a different assignment at initiation
   (`service/history/workflow/mutable_state_impl.go:2763-2790` and
   `service/history/transfer_queue_active_task_executor.go:949-979,1740-1744 @ v1.32.0`).
10. WHEN a retry or cron run starts, THE service SHALL copy the inherited
    build ID from the preceding start. Only a retry with no current
    assignment and unspecified effective behavior SHALL also take the
    latest opted-in stamp. For example, when a run inherits build `a`
    and times out on build `b`, its retry inherits build `a`
    (`service/history/workflow/retry.go:274-301 @ v1.32.0`).
11. WHEN a run starts or a reset replays its start, THE service SHALL
    apply the recorded build and stamp to the assignment, BuildIds,
    Describe, workflow task and query routing and completion checks.
    For example, a source stamp for b with versioning enabled directs the
    first task to b without assigning the run until a versioned poll.
    A reply from b that opts out without versioned deployment options
    receives InvalidArgument while the behavior remains unspecified
    (`service/history/workflow/mutable_state_impl.go:3176-3202,3742-3751`,
    `service/history/workflow/mutable_state_rebuilder.go:156-173`,
    `service/history/api/describeworkflow/api.go:136-138`,
    `service/history/api/queryworkflow/api.go:338-348`,
    `common/worker_versioning/worker_versioning.go:268-297` and
    `service/history/api/respondworkflowtaskcompleted/api.go:263-272 @ v1.32.0`).
12. WHEN the effective workflow behavior is unspecified, THE service SHALL
    route each activity attempt according to its scheduled
    `use_workflow_build_id` flag. A compatible activity uses the current
    assignment, then the latest worker stamp's build if the stamp opts in
    and the build is nonempty. An independent activity or one without
    either build follows its queue's routing. For example, a
    workflow with no assignment and an opted-in stamp for b sends a
    compatible activity to b and an independent activity to the queue's
    current version. WHEN a transition moves the build that a pending
    attempt of an activity scheduled without a workflow assignment
    resolves to, and that attempt was due by the time the transition's
    request was received, THE service SHALL keep offering the attempt
    where it resolved before, a build or unversioned workers, including
    after a restart or any other broker rebuild, until it starts or is
    replaced. For example, if a completion moves the opted-in stamp from
    b to c, the pending attempt stays on b without a redirect, and a
    retry due after the change uses c. An attempt that falls due after
    the request was received may be offered on either build, as in
    Temporal, where the retry timer and the completion race for the run
    (`service/history/workflow/mutable_state_impl.go:4262-4272`,
    `service/history/api/respondworkflowtaskcompleted/api.go:231-243`,
    `service/history/worker_versioning_util.go:213-236`,
    `service/history/timer_queue_active_task_executor.go:591-610` and
    `service/matching/task_queue_partition_manager.go:889-950,952-973,2214-2241,2278-2305,2338-2349 @ v1.32.0`).
    IF a workflow task start names a build other than the workflow's
    assignment after any workflow task has completed, THEN THE service
    SHALL refuse it with "dispatch build ID is not the workflow's current
    build ID", drop the offer and keep the poll waiting, whether or not
    the workflow has an assignment. A start before the first completion
    assigns its build
    (`service/history/workflow/mutable_state_impl.go:3658-3669`,
    `service/history/workflow/workflow_task_state_machine.go:224-241` and
    `service/matching/matching_engine.go:809-819 @ v1.32.0`).
