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
compute status, and the stock posture of the demotion signal and of the deprecated
Worker Versioning V1/V2 APIs.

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
  records that a version's compute status stays unset (Requirement 11).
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
- **Routing_Revision**: the `revision_number` of the deployment's routing config that
  routed a workflow task, as Tokeira's registry already records it
  (`.kiro/specs/worker-deployments/requirements.md`, Requirement 9).
- **No_Routing_Answer**: the revision value `-1` that `v1.32.0` passes for a workflow
  task started without asking routing: the inline task started by
  `RespondWorkflowTaskCompleted`, an eager start, and a reset's synthetic start
  (`service/history/api/respondworkflowtaskcompleted/api.go`,
  `service/history/api/create_workflow_util.go`,
  `service/history/ndc/workflow_resetter.go @ v1.32.0`).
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
  `1.32.0`'s; a version summary leaves its compute status unset, a difference visible
  only when compute configuration is in use.
- A task queue that belongs to versions of several deployments takes its current and
  ramping versions as `1.32.0` chooses them: the latest-changed one that includes the
  task queue.
- The demotion signal, list deduplication, deletion of a missing version, the V1/V2
  posture and the `server_scaled_provider_cloud_run` capability answer as `1.32.0`
  answers, each with a test that pins it.

## Evidence From Current Code

- **One-time override is read by the deprecated fields.** `one_time_legacy_fallback`
  ignores the target and lets the deprecated `behavior` and `deployment` decide
  (`crates/tokeira-edge/src/grpc/translate.rs:1289-1290, 1356-1400`). The edge enum
  has no one-time form (`crates/tokeira-edge/src/translate/mod.rs:44-58`), nor does the
  stored kernel enum (`crates/tokeira-kernel/src/state.rs:1477-1483`).
- **Auto-upgrade false is already refused** with "auto-upgrade override must be true"
  (`translate.rs:1286-1288`), matching `worker_versioning.go:757-761 @ v1.32.0`. This
  spec does not change it.
- **Pinned override with an unrecognised behavior** is stored as an ordinary pin and
  routes to its version (`translate.rs:1272-1284`; `state.rs:470-481`).
- **Partial override masks** are accepted and change nothing
  (`translate.rs:1578-1631`).
- **Child override**: the kernel command and the initiated event have no override
  (`crates/tokeira-kernel/src/command.rs:2389-2413`;
  `crates/tokeira-kernel/src/event.rs:405-425`); child versioning comes only from
  inheritance (`crates/tokeira-runtime/src/runtime/workflow_task.rs:507-560`;
  `crates/tokeira-runtime/src/publisher.rs:552-618`).
- **Reactivation is off** outside a conformance override, uses a ten-second TTL cache
  keyed by version, and skips versions other than `INACTIVE`/`DRAINED`
  (`crates/tokeira-runtime/src/deployment_registry.rs:58, 145-168, 493-571`).
- **Target-change lineage has no revision**: `VersionTarget` is a version or
  unversioned (`state.rs:1430-1444`); `apply_target_version_observation` compares
  versions only (`state.rs:537-582`); the inline task start passes
  `target_version_changed_enabled: false` (`crates/tokeira-kernel/src/kernel.rs:9140-9153`);
  `DeclinedTargetVersionUpgrade.revision_number` is always `0`
  (`crates/tokeira-edge/src/translate/history_serializer.rs:2190-2202`).
- **Poll deployment options** missing a name or build ID answer a missing-field text
  (`translate.rs:2159-2178`).
- **Compute status** is always unset (`translate.rs:3327`).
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
| `worker.reactivationSignalDedupCacheMaxSize` | `10000`, LRU size only | Not adopted: Tokeira keeps no reactivation cache (design § Reactivation) |
| `matching.enableWorkerDeploymentVersionDemotionSignal` | `false` (`constants.go:1508-1512 @ v1.32.0`) | Not adopted: internal mechanism, no observable change (Requirement 9) |
| `system.enableSendTargetVersionChanged` | `true`, unchanged | Unchanged |
| `frontend.globalNamespaceWorkerDeploymentReadBurstRatio` | `10` | Not adopted: Tokeira refuses only on load signals (umbrella policy) |

### Response fields owned by this spec

| Field | Requirement |
|-------|-------------|
| `VersioningOverride.one_time` on every override-bearing request and response | 1, 2 |
| `StartChildWorkflowExecutionCommandAttributes.versioning_override` (19) | 5 |
| `StartChildWorkflowExecutionInitiatedEventAttributes.versioning_override` (24) | 5 |
| `START_CHILD_WORKFLOW_EXECUTION_FAILED_CAUSE_INVALID_VERSIONING_OVERRIDE` (3) | 5 |
| `DeclinedTargetVersionUpgrade.revision_number` (2) | 7 |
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
    run as having an override (Requirement 7.4).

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

### Requirement 4: Partial override masks

**User Story:** As a client author, I want a mask path inside `versioning_override`
refused, so that nobody believes a nested field was updated on its own.

#### Acceptance Criteria

1. WHEN an `UpdateWorkflowExecutionOptions` mask names a path that starts with
   `versioning_override.` other than `versioning_override.behavior` and
   `versioning_override.deployment`, THE edge SHALL refuse it with `INVALID_ARGUMENT`
   "error applying update_options: versioning_override doesn't support partial
   updates" (`updateworkflowoptions/api.go:153-157, 226-235 @ v1.32.0`). Example:
   mask `versioning_override.pinned` answers that text.
2. THE deprecated pair SHALL keep its `1.31.0` rule: naming one without the other
   answers "error applying update_options: versioning_override fields must be updated
   together", and this fault is reported before the partial-update fault of 4.1
   (`api.go:210-235 @ v1.32.0`).
3. THE refusal SHALL apply to each workflow of a batch options update, which merges
   with the same function per workflow: the batch starts and each workflow's update
   fails, as `v132-batch-operations-and-workers` Requirement 16 states
   (`service/worker/batcher/activities.go:780-791 @ v1.32.0`).

### Requirement 5: Explicit child versioning override

**User Story:** As a workflow author, I want to choose the versioning of a child I
start, so that a child can run on another version than the parent it would inherit.

#### Acceptance Criteria

1. WHEN a `StartChildWorkflowExecution` command carries a `versioning_override` that
   fails the shape check of Requirement 1.1 or the existing pinned checks, THE kernel
   SHALL fail the workflow task with
   `WORKFLOW_TASK_FAILED_CAUSE_BAD_START_CHILD_EXECUTION_ATTRIBUTES` and that text,
   before the initiated event is written
   (`service/history/api/respondworkflowtaskcompleted/workflow_task_completed_handler.go:1204-1207 @ v1.32.0`).
2. WHEN the command's override passes the shape check, THE initiated event SHALL
   record it in the `v0.32` form, with deprecated fields converted to the `override`
   oneof (`service/history/historybuilder/event_factory.go:876`;
   `ConvertOverrideToV32`, `worker_versioning.go:1150-1185 @ v1.32.0`).
3. WHEN the child start carries an override, THE child SHALL start with that override
   and SHALL inherit no pinned version, auto-upgrade source, build ID or parent
   override (`transfer_queue_active_task_executor.go:946-1020, 1689-1716 @ v1.32.0`;
   `tests/versioning_3_test.go:2072`).
4. WHEN the child's override target is not in the child's task queue, THE parent SHALL
   record `StartChildWorkflowExecutionFailed` with cause
   `START_CHILD_WORKFLOW_EXECUTION_FAILED_CAUSE_INVALID_VERSIONING_OVERRIDE`
   (`transfer_queue_active_task_executor.go:1112-1121 @ v1.32.0`).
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
   (`constants.go:3252-3266 @ v1.32.0`; `tests/worker_deployment_version_test.go:2136-2703`).
2. WHEN a successful start, signal-with-start, start of `ExecuteMultiOperation`, options
   update, batch options update, post-reset options, or child start commits an
   override with an Override_Target, THE runtime SHALL apply Reactivation to that
   target if the target is `INACTIVE` or `DRAINED`
   (`service/history/api/worker_versioning_util.go:32-62`;
   `startworkflow/api.go:205-226`; `signalwithstartworkflow/api.go:92`;
   `resetworkflow/api.go:208`; `updateworkflowoptions/api.go:125 @ v1.32.0`).
3. THE runtime SHALL NOT apply Reactivation when the target is `CURRENT`, `RAMPING` or
   `DRAINING` (`ShouldSkipReactivation`, `worker_versioning.go:422-460 @ v1.32.0`), or
   is deleted (the version workflow drops the signal,
   `version_workflow.go:161-167 @ v1.32.0`). A target unknown to the task queue never
   reaches Reactivation, because the write is refused with a Membership_Refusal
   (Requirement 1.2).
4. THE runtime SHALL move a version at most once for each time it is found `INACTIVE`
   or `DRAINED`, so that concurrent or repeated writes against one status cause one
   move, and SHALL move it again once it has returned to `DRAINED`. `1.32.0` gets this
   by keying its deduplication on the version's own data revision, which changes with
   every status change and is not the routing config's revision
   (`service/worker/workerdeployment/client.go:2054-2123`;
   `proto/internal/temporal/server/api/deployment/v1/message.proto:52-59 @ v1.32.0`).
   Example: two pinned starts to a drained v1 move v1 to `DRAINING` once; after v1
   drains again, with no routing change, the next pinned start moves it again.
5. A Reactivation failure SHALL NOT fail or roll back the committed write.
6. THE ten-second time-to-live deduplication and the
   `history.versionReactivationSignalCacheTTL` key SHALL be retired.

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
   `RespondWorkflowTaskCompleted` carries deployment options with mode `VERSIONED` and
   an empty deployment name or build ID, THE edge SHALL refuse it with
   `INVALID_ARGUMENT` "Deployment name and build id must be set together."
   (`service/frontend/errors.go:57`; `workflow_handler.go:1084, 1223, 1358, 6329,
   6621-6635 @ v1.32.0`).
2. WHEN the mode is anything but `VERSIONED`, including a value unknown to `v1.63.5`,
   THE edge SHALL accept the options without reading the name or build ID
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

### Requirement 10: List deduplication and deletion of a missing version

**User Story:** As a maintainer, I want the two `1.32.0` fixes confirmed, so that their
absence in Tokeira is known to be correct rather than overlooked.

#### Acceptance Criteria

1. `ListWorkerDeployments` SHALL return each deployment at most once across a page
   (`client.go:749-815 @ v1.32.0`); Tokeira's one record per deployment gives this.
2. `DeleteWorkerDeploymentVersion` SHALL remove a version without depending on any
   per-version process (`service/worker/workerdeployment/activities.go:175-197 @ v1.32.0`);
   Tokeira's version is a field of its deployment record.
3. A property test SHALL pin each answer.

### Requirement 11: Version compute status

**User Story:** As an operator using compute configuration, I want to know what a
version summary's compute status means in Tokeira, so that I do not read an unset field
as a healthy provider.

#### Acceptance Criteria

1. `WorkerDeploymentVersionSummary.compute_status` SHALL stay unset for every version
   (`crates/tokeira-edge/src/grpc/translate.rs:3327`).
2. THIS SHALL be recorded as a difference that remains. `1.32.0` fills
   `compute_status.provider_validation` with the last provider check's time and its
   error message, a check its worker-controller workflow runs when a compute
   configuration is stored and then every six hours (`compute_util.go:110-123`;
   `version_workflow.go:231-243 @ v1.32.0`;
   `go.temporal.io/auto-scaled-workers@v0.2.0-1.32.0.158.0`,
   `wci/workflow/workflow.go:32, 224-242, 524-558`). Tokeira has no provider check:
   `ValidateWorkerDeploymentVersionComputeConfig` checks the configuration's shape only
   (`crates/tokeira-runtime/src/deployment_registry.rs:1740-1751`). The difference is
   visible only for a version that has a compute configuration; without one, `1.32.0`
   leaves the field unset too. No corpus assertion reads it.
3. A later amendment that adds the provider check SHALL keep the status on the
   worker-compute controller's own per-version record
   (`crates/tokeira-storage/src/worker_compute.rs:63`, which already carries a
   `format_version` and `last_failure_category`), not on the deployment registry
   document, so it needs no new registry layout.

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

1. WHEN versions of more than one deployment serve a task queue, THE current version
   the task queue routes to and reports SHALL be the current version of the deployment
   whose current version serves the task queue and whose `current_version_changed_time`
   is latest. WHEN no deployment's current version serves the task queue, THE task
   queue's current version SHALL be unversioned
   (`common/worker_versioning/worker_versioning.go:962-1066 @ v1.32.0`).
2. THE ramping version SHALL be chosen the same way, independently, by
   `ramping_version_changed_time`: the latest-changed ramping version that serves the
   task queue; otherwise the latest-changed deployment with no ramping version, whose
   ramp (to unversioned, or none) and percentage apply
   (`worker_versioning.go:1023-1048 @ v1.32.0`).
3. A deployment whose current or ramping version does not serve the task queue SHALL
   not take part in that choice, however recently it changed.
4. `1.32.0` changed this from `1.31.0`, where map order could let an unversioned
   routing config win over a versioned one that changed earlier (commit `440142497`,
   "Worker-Versioning: Bug fix … for fetching the right current/ramping version", in
   `v1.31.0..v1.32.0`).
5. Today Tokeira resolves against the lexicographically first deployment that has any
   version polling the task queue
   (`crates/tokeira-runtime/src/deployment_registry.rs:859-935`, and the same order in
   `workflow_task_routing_config` at `:943`), which differs whenever two deployments
   serve one task queue. Example: deployment `a` has current version `a.v1` set at
   10:00 and deployment `b` has current version `b.v1` set at 11:00, and both versions
   serve queue `q`. `1.32.0` routes `q` to `b.v1`; Tokeira today routes it to `a.v1`.
