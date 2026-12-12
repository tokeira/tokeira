# Design Document: v132 Worker Deployments

## Overview

`1.32.0` changes Worker Versioning in five places a client can see: a one-time
override, an explicit child override, reactivation on by default with a revision-keyed
skip, a revision rule for target-change notification, and two request checks. It also
chooses a task queue's current and ramping version across deployments as `1.32.0`
does, and reports a version's compute status from a check of its compute provider.
This design maps each onto Tokeira's existing seams: the edge override translation,
the kernel's per-run versioning state, the runtime's child and start paths, the
single-document deployment registry, and the worker-compute controller.

## Architecture departures

Tokeira reaches `1.32.0`'s answers with a different mechanism in five places. Each is
stated so it is not mistaken for an oversight.

1. **No version or deployment workflows.** `1.32.0` keeps each deployment and version
   in an internal workflow and changes them by signal and update
   (`service/worker/workerdeployment/version_workflow.go`, `workflow.go @ v1.32.0`).
   Tokeira keeps one CAS-guarded document per deployment
   (`crates/tokeira-storage/src/dsql/worker_deployment_repository.rs:1-6`). So:
   - Reactivation is a registry mutation, not a signal. Its deduplication is the
     mutation's status check, not a per-process cache plus a request ID. The answer is
     the same: one move to `DRAINING` each time the version is found `INACTIVE` or
     `DRAINED`.
   - Demotion is part of the set-current or set-ramping transition. Both `1.32.0` paths
     (update-based by default, signal-based behind a key that is off) end in the same
     routing config and `DRAINING` status, which Tokeira commits at once.
   - A list page cannot hold two runs of one deployment, and deleting a version cannot
     meet a missing version workflow, so the deduplication and delete-missing fixes
     have no Tokeira counterpart. Requirement 10 pins both answers with tests.
2. **History is authority** (`AGENTS.md` §3). A one-time override is set by the
   existing `WorkflowExecutionOptionsUpdated` event and cleared as a consequence of
   `WorkflowTaskCompleted`; no new event kind is added, and replay derives the same
   state. A child override is recorded on the initiated event, as `1.32.0` records it.
3. **The kernel stays pure** (`AGENTS.md` §2). The kernel gains two override forms,
   one optional field on the child command and event, and a revision on the
   notification lineage. Every mutable observation (membership, routing revision,
   status) is resolved by the runtime and passed in, as the existing versioning
   transitions do.
4. **Storage** (`crates/tokeira-storage/AGENTS.md`). Run state, history batches and
   the deployment document are postcard blobs, which are positional
   (`crates/tokeira-storage/src/codec.rs:1-45`; `crates/tokeira-storage/src/dsql/codec.rs:58-72`).
   A field appended to a stored struct leaves older blobs short, so this design adds
   stored data only in the three ways the codec allows, listed in § Data models:
   enum variants appended at the end, a state-extension section whose absence means
   the `1.31.0` behaviour, and the child override on the initiated event, which follows
   the umbrella's shared rule for stored history (`.kiro/specs/temporal-v1.32-compatibility/design.md` § Stored history across the delta specs): it joins the one new
   history-batch envelope version shared with `v132-gated-surfaces`. The worker-compute
   controller record, which is not run state, gains the provider check result as a
   value written after the record, under the record's own `format_version`
   (§ Compute status). No table, column or migration is added.
5. **Provider check in the controller.** `1.32.0` validates a compute configuration in
   a per-version controller workflow by calling the cloud provider's API for each
   group's provider type (`wci/workflow/activities.go:187-254`;
   `wci/workflow/compute_provider/aws_lambda.go:54-79`, for example). Tokeira asks a
   remote provider for capacity through a registered Nexus endpoint and runs no
   provider in-process, so its Provider_Check confirms what its controller needs: the
   endpoint is registered, and the provider and scaler are ones it can drive. The
   check's timing, its result and the summary's answer follow `1.32.0`; the check's
   content is Tokeira's (§ Compute status).

## Dependencies and non-goals

- Owned elsewhere: `update_time` on the options response
  (`.kiro/specs/v132-lifecycle-fidelity/`); `time_skipping_config` on the options
  update (`.kiro/specs/v132-gated-surfaces/`).
- Not adopted: `matching.enableWorkerDeploymentVersionDemotionSignal`,
  `worker.reactivationSignalDedupCacheMaxSize`,
  `workercontroller.periodic_validation_interval_s`,
  `frontend.globalNamespaceWorkerDeploymentReadBurstRatio` (requirements § Contract
  Policy). Tokeira adds no configuration option.
- Amended here, landed by task 5.8: `.kiro/specs/worker-compute-controller/` gains the
  Provider_Check and the record's result (§ Compute status).
- Out of scope: the V1/V2 APIs beyond their Stock_Rejection (umbrella).

## Components and interfaces

### Overrides at the edge

`versioning_override_to_edge` (`crates/tokeira-edge/src/grpc/translate.rs:1262-1354`)
gains two arms and loses `one_time_legacy_fallback`:

```text
one_time { target: None }            -> INVALID_ARGUMENT "must provide target deployment
                                        version if override is one-time."
one_time { target: Some(v) }         -> VersioningOverride::OneTime { v }
pinned { behavior: PINNED, version } -> VersioningOverride::Pinned { v }        (unchanged)
pinned { behavior: other ≠ 0, version: Some(v) }
                                     -> VersioningOverride::PinnedUnrecognised { v, behavior }
```

`checks_membership` (`crates/tokeira-edge/src/translate/mod.rs:61-66`) becomes true for
`Pinned`, `PinnedUnrecognised` and `OneTime`. The membership check and its cache are
unchanged; the Membership_Refusal text is the one Tokeira already builds for a pin.

`workflow_execution_options_change` (`translate.rs:1578-1631`) adds one fault after
the deprecated-pair check: any path with prefix `versioning_override.` other than the
pair answers "error applying update_options: versioning_override doesn't support
partial updates". The implied-pinned form is still detected only for
`behavior = PINNED`, so an Unrecognised_Pinned_Override with no version is refused by
the existing "must provide version if override is pinned." check, as `1.32.0` refuses
it (`worker_versioning.go:762-768 @ v1.32.0`).

`worker_deployment_version_from_options` (`translate.rs:2159-2178`) answers
"Deployment name and build id must be set together." and accepts every mode other
than `VERSIONED`, including unknown values.

### Per-run state in the kernel

`VersioningOverride` (`crates/tokeira-kernel/src/state.rs:1477-1483`) becomes:

```rust
pub enum VersioningOverride {
    Pinned { version: WorkerDeploymentVersionRef },
    AutoUpgrade,
    /// Routes like a pin until a workflow task completes on `target`.
    OneTime { target: WorkerDeploymentVersionRef },
    /// A pin whose behavior value is neither UNSPECIFIED nor PINNED.
    PinnedUnrecognised { version: WorkerDeploymentVersionRef, behavior: i32 },
}
```

| Form | Effective behavior | Override_Target | Inherited by child | Inherited by CaN/retry/cron |
|------|--------------------|-----------------|--------------------|-----------------------------|
| `Pinned` | PINNED | `version` | when the queue matches | when the queue matches |
| `OneTime` | PINNED | `target` | when the queue matches | never |
| `PinnedUnrecognised` | PINNED | none | never | never |
| `AutoUpgrade` | AUTO_UPGRADE | none | never | never |

- `effective_deployment` (`state.rs:470-481`) returns the Override_Target when there
  is one; otherwise, for a versioned behavior, the worker-reported version.
- `effective_behavior` (`state.rs:489-501`) maps the table above.
- `apply_wft_versioning` (`state.rs:589-615`) clears a `OneTime` override whose target
  equals the completed task's version **before** it records the reported behavior and
  version. Because the input is the completed event's own deployment, live
  application and replay agree.
- `set_versioning_override` (`state.rs:714-733`) sets `worker_deployment_name` from
  the Override_Target, so a one-time move updates it at once, as a pin does.
- Search attributes read through `effective_deployment` and `effective_behavior`, so
  they follow without a separate change.

The child command `StartChildWorkflow` (`crates/tokeira-kernel/src/command.rs:2389`)
and the event `StartChildWorkflowExecutionInitiated`
(`crates/tokeira-kernel/src/event.rs:405`) each gain
`versioning_override: Option<VersioningOverride>` (stored as § Data models states). The edge converts
the command's override with the same translation and records the deprecated forms in
the `v0.32` oneof when it serialises the event (`ConvertOverrideToV32`). A translation
error fails the workflow task with `BAD_START_CHILD_EXECUTION_ATTRIBUTES` through the
existing bad-attributes path.

### Target-change notification

The notification lineage gains a revision for each of its two targets
(`last_notified_target_version` and `declined_target_version_upgrade`,
`state.rs:1387`). The two revisions are held outside `WorkflowState`'s positional
layout, in one new state-extension section (`codec.rs:13-40`): a reader without the
section reads both revisions as `0`, which is exactly the `1.31.0` lineage, so the
section meets the codec's rule that its absence leaves behaviour as it was.

`StartWorkflowTaskRequest` gains `target_revision_number: i64`. The runtime fills it
from the routing answer it already resolves (`crates/tokeira-runtime/src/runtime/workflow_task.rs:2085-2099`);
the inline start (`crates/tokeira-kernel/src/kernel.rs:9140-9153`), the eager start
and the reset's synthetic start pass `-1` with the notification setting in force.
`apply_target_version_observation` (`state.rs:537-582`) implements the six-step order
of Requirement 7.3. The history serializer writes the declined revision into
`DeclinedTargetVersionUpgrade.revision_number`
(`crates/tokeira-edge/src/translate/history_serializer.rs:2190-2202`). An older stored
run reads revision `0`, which is what `1.31.0` stored.

### Child start in the runtime

`resolve_child_versioning` (`crates/tokeira-runtime/src/runtime/workflow_task.rs:507`),
called from `child_versioning_from_state` (`crates/tokeira-runtime/src/publisher.rs:552`),
first looks at the initiated event's override:

- Present: skip inheritance. If it has an Override_Target, check the target's
  membership in the child's workflow task queue; on a miss, record
  `StartChildWorkflowExecutionFailed` with cause
  `START_CHILD_WORKFLOW_EXECUTION_FAILED_CAUSE_INVALID_VERSIONING_OVERRIDE`
  (`transfer_queue_active_task_executor.go:1112-1121 @ v1.32.0`). Otherwise start the
  child with the override and no inherited version.
- Absent: the existing inheritance, extended so a parent's `OneTime` override is
  inherited under the same queue rule as `Pinned`
  (`transfer_queue_active_task_executor.go:1003-1012 @ v1.32.0`).

### Reactivation

`reactivate_pinned_version_with_policy`
(`crates/tokeira-runtime/src/deployment_registry.rs:515-571`) keeps its CAS mutation
and changes three things:

1. The enabled flag is the constant `true` outside the conformance override.
2. The ten-second `reactivation_cache` and its key are removed. The runtime attempts
   the CAS mutation only when the registry record it already reads for the membership
   check shows the target `INACTIVE` or `DRAINED`; the mutation re-checks the status
   and moves the version only then.
3. Callers pass any override with an Override_Target, so one-time, deprecated pinned
   forms and child starts reactivate; `PinnedUnrecognised` and auto-upgrade do not.

`1.32.0` deduplicates with a per-process cache keyed on the version's own data
revision and a request ID derived from it (`client.go:2054-2123 @ v1.32.0`). That
revision changes with every status change of the version
(`proto/internal/temporal/server/api/deployment/v1/message.proto:52-59 @ v1.32.0`), so
the cache only suppresses signals that would find the version already `DRAINING`. The
CAS status check gives the same answer with no cache: a second write against the same
status finds the version `DRAINING` and changes nothing, and a version that has drained
again is moved again. No stored field is added.

### Compute status

**Seam.** The worker-compute reconciler already runs when a compute configuration is
stored, through the registry's reconcile hint
(`crates/tokeira-runtime/src/deployment_registry.rs:1731`), and on every catalog sweep
(`crates/tokeira-runtime/src/worker_compute/service.rs:124-150`, once a minute per
`worker_compute/mod.rs:75`). The Provider_Check runs there, in
`reconcile_namespace` and `reconcile_key`
(`crates/tokeira-runtime/src/worker_compute/reconciliation.rs:86-134, 268-302`), for
every version whose stored configuration has at least one scaling group. It is due when
any of these holds:

- the record holds no result;
- the result's `config_digest` differs from the digest of the configuration now stored,
  which is how a replaced configuration is noticed even when the store's hint was
  dropped;
- six hours have passed since the result's `checked_at` (`PROVIDER_CHECK_INTERVAL`, a
  constant equal to `1.32.0`'s default, `wci/client/config.go:86-90`).

A configuration with no scaling groups is never due, so removal stops the checks and
keeps the last result (Requirement 11.8).

`check_compute_providers(config, is_registered)` is a pure function beside
`validate_compute_config` (`worker_compute/config.rs:158`). It walks the groups in
ascending key order and returns the first failure's message, or success. `1.32.0`
walks a Go map, whose order is unspecified (`wci/workflow/activities.go:199`), so
Tokeira's answer is one of the answers `1.32.0` can give. `is_registered` asks the
`NexusEndpointRegistry` the delivery path already resolves against
(`worker_compute/provider.rs:104`); the reconciler gains that handle in its
constructor. The check makes no network call. Endpoint registration is what
Tokeira's controller needs before it can deliver a capacity request, and it is the one
fact the controller can establish without the provider's cooperation: the provider's
`details` are opaque to Tokeira and are judged only by the provider
(`.kiro/specs/worker-compute-controller/requirements.md`, § Existing `ComputeProvider`).

The result is written with `record_provider_check(key, namespace_name,
expected_revision, check)`, a new repository method that compares the record's
revision and sets the result. It works for a record in any lifecycle and inserts an
`Inactive` record, holding no slot, when the version has none: a version whose groups
the controller does not scale has no record today
(`reconciliation.rs:102-118`), and Requirement 11.4 needs one. The existing paths keep
the result untouched: `inactivate_controller` returns an `Inactive` record unchanged
(`crates/tokeira-storage/src/worker_compute.rs:470-495`), and admission and scaling
decisions copy the record they were given. A revision mismatch drops the write; the
next sweep runs the check again (Requirement 11.9).

`ValidateWorkerDeploymentVersionComputeConfig` with no changes
(`deployment_registry.rs:1740-1751`) runs the same check against the stored
configuration and records it with the same method before answering (Requirement 11.2).

**Read path.** `VersionView` (`deployment_registry.rs:2371`) gains `provider_check:
Option<WorkerComputeProviderCheck>`. The registry's describe and list paths fill it
with `load_controller(key)`, a new point read, for each version they return: every
version on a describe, and the latest, current and ramping versions on a list page. A
failed read fails the request with the error a failed registry read gives; leaving the
field unset would report a checked version as never checked.
`worker_deployment_version_summary_from_edge`
(`crates/tokeira-edge/src/grpc/translate.rs:3321-3327`) maps it to
`ComputeStatus { provider_validation: { error_message, last_check_time } }`, and leaves
`compute_status` unset when it is `None`.

**Record change.** `WorkerComputeControllerRecord`
(`crates/tokeira-storage/src/worker_compute.rs:61-89`) gains

```rust
/// The last Provider_Check of the version's stored compute configuration.
pub struct WorkerComputeProviderCheck {
    pub checked_at: OffsetDateTime,
    /// Empty when the check passed.
    pub error_message: String,
    /// Digest of the whole configuration that was checked.
    pub config_digest: ConfigurationFingerprint,
}
```

as `provider_check: Option<WorkerComputeProviderCheck>`. `config_digest` comes from a
new `compute_config_digest(&ComputeConfig)` that hashes every group's key, task types,
provider and scaler under its own domain string, as `configuration_fingerprint` does
for one group (`worker_compute/config.rs:500-515`). The message is built from the
group key, provider type and endpoint name, each already bounded by the configuration's
own limits, so the record's size stays bounded.

**Stored format.** The record is a positional postcard blob
(`crates/tokeira-storage/src/dsql/codec.rs:75-83`), and today nothing reads its
`format_version`. A field appended inside the struct would leave every existing record
short. So the result is written after the record, as `codec.rs` writes a state
extension after `WorkflowState` (`crates/tokeira-storage/src/codec.rs:13-40`):

```text
WorkerComputeControllerRecord (postcard)   provider_check is #[serde(skip)]
[ Option<WorkerComputeProviderCheck> ]     present when format_version >= 2
```

`WORKER_COMPUTE_RECORD_FORMAT_VERSION` becomes `2`.
`encode_worker_compute_controller` writes the trailing value when the record's
`format_version` is `2`. `decode_worker_compute_controller` decodes the record with
`postcard::take_from_bytes` and then:

- for version `1`, sets `provider_check` to `None`;
- for version `2`, decodes the trailing value, which must use the rest of the bytes, or
  reads `None` when no bytes follow;
- for any later version, fails with an error that names the version. This is the record's
  first forward fence.

The in-memory repository holds the struct itself and needs no change. No table, column
or migration is added (`crates/tokeira-storage/AGENTS.md`).

**Rollback.** An older release decodes the record with `postcard::from_bytes`, which
ignores bytes after the value, so it reads every record this release writes. When it
rewrites a record it drops the trailing result. The summary then reports
`compute_status` unset until the next check, which runs within one sweep of this
release's return, because a missing result is due. No record becomes unreadable.

**Architecture.** `1.32.0` runs the check in a per-version controller workflow, signals
the version workflow with the result, and copies it into the deployment workflow's
summaries. Tokeira has no such workflows (§ Architecture departures, item 1). The
controller record is the one home, and both read paths take it from there. History is
not involved. The status is advisory, like the rest of the controller's state
(`worker_compute/mod.rs:1-6`), so no workflow transition depends on it. The kernel is
not touched.

### Conformance setup

No conformance RPC is added. The two corpus tests that install internal routing
revisions through `SyncDeploymentUserData` are skipped by name with the fork's existing
reason, "these topology mutations have no public API equivalent". The explicit child
override they reach is covered by Property 7 and a Tokeira integration test on public
paths. Tests that inject the matching hook for a rolled-back partition are skipped by
name: no public path can produce a stale partition in Tokeira.

### Task queues in several deployments

`task_queue_versioning_view` and `workflow_task_routing_config`
(`crates/tokeira-runtime/src/deployment_registry.rs:849-935, 943`) stop resolving
against the lexicographically first deployment. One pure function,
`choose_current_and_ramping(records, task_queue)`, takes every deployment record with a
version serving the task queue and picks, independently:

- the current version: among records whose current version serves the queue, the one
  with the latest `current_version_changed_time`; if there is none, unversioned;
- the ramping version: among records whose ramping version serves the queue, the one
  with the latest `ramping_version_changed_time`; if there is none, the latest-changed
  record with no ramping version, whose unversioned ramp and percentage apply.

This is `CalculateTaskQueueVersioningInfo`'s rule
(`common/worker_versioning/worker_versioning.go:962-1066 @ v1.32.0`). Equal times fall
back to the deployment name, so the answer stays deterministic; `1.32.0` keeps the
first seen on a tie, and its map order is not specified. The registry read is
unchanged: the records come from the same `list_all_for_namespace` call.

## Existing criteria this spec changes

| Spec and criterion | New wording |
|--------------------|-------------|
| `worker-deployments` Req 14.3 | "WHEN reactivation is enabled (stock on) AND a successful … commits an override with an Override_Target …"; adds child starts and one-time overrides. |
| `worker-deployments` Req 14.4 | Replaced by Requirement 6.4 of this spec: one move each time the version is found `INACTIVE` or `DRAINED`; the TTL cache and key are retired. |
| `worker-deployments` Req 14.5 | Adds `PinnedUnrecognised` and a deleted target to the no-change list. |
| `worker-deployments` Req 15.10 | Replaced by Requirement 7.3 of this spec: the declined check compares revisions, not versions. |
| `worker-deployments` Req 15.11 | The lineage also records the Routing_Revision of each target. |
| `edge-worker-versioning-transport` one-time interim | The interim legacy-field reading of `one_time` is removed. |

## Correctness Properties

*A property is a characteristic that holds across all valid executions — the bridge
between the specification and a machine-checkable guarantee.*

### Property 1: One-time override lifecycle

*For any* run state, One_Time_Override target `t`, and sequence of workflow-task
completions on versions `v1…vn` with reported behaviors, the override stays Pending
exactly until the first `vi = t`; at that completion the run's behavior and version
equal the reported ones; before it, effective behavior is PINNED and effective
deployment is `t`; replaying the same events yields the same state.

**Validates: Requirements 2.1, 2.3, 2.4, 2.5**

### Property 2: Override inheritance table

*For any* parent state with each override form, and any child or successor task
queue with membership `m`, inheritance follows the table in § Per-run state: child
inheritance of `Pinned` and `OneTime` iff same queue or `m`; CaN, retry and cron
inherit `Pinned` only; an explicit child override replaces every inherited field.

**Validates: Requirements 2.7, 2.8, 3.3, 5.3, 5.5**

### Property 3: Override admission

*For any* `VersioningOverride` message (oneof form, behavior value, version presence,
deprecated fields), the edge's answer equals the reference model of
`ValidateVersioningOverrideStructure` (`worker_versioning.go:751-805 @ v1.32.0`): the
same accept/refuse decision, the same text, and a stored form whose Override_Target
matches `GetOverrideTargetDeploymentVersion`.

**Validates: Requirements 1.1, 1.3, 3.1, 3.2, 5.1**

### Property 4: Partial mask refusal

*For any* mask over `WorkflowExecutionOptions` paths, the options update is refused
with the partial-update text iff some path has prefix `versioning_override.` and is
not one of the deprecated pair, and the deprecated pair rule is not violated; when
both faults apply, the pair rule's text is the answer.

**Validates: Requirements 4.1, 4.2, 4.3**

### Property 5: Reactivation once per drained period

*For any* interleaving of status changes and concurrent writes targeting one version,
the number of moves to `DRAINING` equals the number of distinct periods in which the
version was `INACTIVE` or `DRAINED` and some write targeted it; no write targeting a
`CURRENT`, `RAMPING`, `DRAINING` or deleted version moves it.

**Validates: Requirements 6.2, 6.3, 6.4**

### Property 6: Notification revision order

*For any* lineage (last-notified and declined targets with revisions), effective
version, behavior, override presence and incoming target with revision `r ∈ {-1} ∪ ℕ`,
the next lineage and the started flag equal the reference model of
`workflow_task_state_machine.go:491-541, 883-887 @ v1.32.0`. In particular an incoming
`-1` never changes the lineage unless an override is set, which clears it.

**Validates: Requirements 7.1, 7.3, 7.4**

### Property 7: Child override outcome

*For any* child start command with or without an override and any membership answer,
the outcome is exactly one of: a failed workflow task (malformed), a started child
carrying the override, a `StartChildWorkflowExecutionFailed` with the
invalid-override cause (target missing), or the inheritance outcome (no override).

**Validates: Requirements 5.1, 5.2, 5.3, 5.4**

### Property 8: Registry answers without per-version processes

*For any* sequence of create, delete and recreate operations on deployments and
versions, a listing returns each deployment name at most once, and deleting any
version recorded in a deployment removes it from that deployment's describe.

**Validates: Requirements 10.1, 10.2, 10.3**

### Property 9: Poll deployment options

*For any* deployment options (mode value, name, build ID), the poll is refused with
"Deployment name and build id must be set together." iff the mode is `VERSIONED` and
one of the two is empty.

**Validates: Requirements 8.1, 8.2**

### Property 10: Current and ramping version across deployments

*For any* set of deployment records, each with a current and ramping version, change
times and the task queues each version serves, and any task queue, the chosen current
version is the latest-changed current version that serves the queue, or unversioned if
none does; the chosen ramp is the latest-changed ramping version that serves the queue,
or else the latest-changed record with no ramping version; and renaming the deployments
changes neither choice unless two change times are equal.

**Validates: Requirements 14.1, 14.2, 14.3**

### Property 11: Compute status

*For any* sequence of operations on one version: stores of compute configurations
(groups with or without a `nexus_endpoint`, with a `no-sync` or `rate-based` scaler,
in any key order), removals, validate requests with no changes, endpoint registrations
and deletions, sweeps, failed result writes and clock advances, the reported
`compute_status` equals a reference model. The model holds the last recorded check:
unset until the first, replaced by each check of a configuration with at least one
group when that check is due, and unchanged by a removal or a failed write. Each
check's error message names the first group in key order whose endpoint is
unregistered, whose provider names no endpoint, or whose scaler is `rate-based`, and
is empty when there is none.

**Validates: Requirements 11.1, 11.2, 11.3, 11.4, 11.5, 11.6, 11.7, 11.8, 11.9**

## Data models

| Stored data | Change | How existing blobs read | How an older release reads new blobs |
|-------------|--------|-------------------------|--------------------------------------|
| Kernel `VersioningOverride` | variants `OneTime`, `PinnedUnrecognised` appended | unchanged: no old blob holds them | fails loudly on a run that holds one; reads every other run |
| Notification revisions | one new state-extension section | section absent: both revisions `0` | ignores the section, as the codec allows |
| `StartChildWorkflowExecutionInitiated` | `versioning_override` field | the shared new history-batch envelope version of the umbrella's stored-history rule; batches in today's layout decode through a frozen copy of the whole pre-change event enum, as `None` (today one type decodes both accepted versions, `codec.rs:694-704`), with frozen-bytes fixture tests. That frozen copy is a sizeable storage change, introduced once for every delta spec. A batch is written in the new version only when one of its initiated events carries an override; every other batch keeps today's layout | refuses a batch in the new version with `BlobFormatError`; reads every batch written in today's layout |
| `StartChildWorkflow` command | `versioning_override` field | only if the command is persisted: same rule as the event | same |
| `WorkerComputeControllerRecord` | `provider_check` written after the record; `format_version` `2` | version `1`: no result, so the check is due at once | reads the record and ignores the trailing result; drops it on rewrite |

Reactivation adds no stored data (§ Reactivation). The provider check result is
controller state, not run state or history, so the umbrella's rule for stored history
does not apply to it.

**Rollback.** After a rollback to the previous release, a run that holds a one-time or
unrecognised pinned override in its state or history fails loudly with a postcard decode
error, and a run with a batch holding a child start that carried an explicit override is
refused with `BlobFormatError`. A controller record keeps its provider check until the
previous release rewrites it; then the summary reports `compute_status` unset until the
next check after the release returns. The notification-revision section is dropped when the
previous release rewrites a run, which falls back to the `1.31.0` behaviour. Every other
run reads as before. The release note says so.
