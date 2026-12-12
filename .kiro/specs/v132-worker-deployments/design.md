# Design Document: v132 Worker Deployments

## Overview

`1.32.0` changes Worker Versioning in five places a client can see: a one-time
override, an explicit child override, reactivation on by default with a revision-keyed
skip, a revision rule for target-change notification, and two request checks. It also
chooses a task queue's current and ramping version across deployments as `1.32.0`
does, and records that a version's compute status stays unset. This design maps each onto Tokeira's existing seams:
the edge override translation, the kernel's per-run versioning state, the runtime's
child and start paths, and the single-document deployment registry.

## Architecture departures

Tokeira reaches `1.32.0`'s answers with a different mechanism in four places. Each is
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
   history-batch envelope version shared with `v132-gated-surfaces`. No table, column or
   migration is added.

## Dependencies and non-goals

- Owned elsewhere: `update_time` on the options response
  (`.kiro/specs/v132-lifecycle-fidelity/`); `time_skipping_config` on the options
  update (`.kiro/specs/v132-gated-surfaces/`).
- Not adopted: `matching.enableWorkerDeploymentVersionDemotionSignal`,
  `worker.reactivationSignalDedupCacheMaxSize`,
  `frontend.globalNamespaceWorkerDeploymentReadBurstRatio` (requirements § Contract
  Policy). Tokeira adds no configuration option.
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

`compute_status` stays unset (Requirement 11). Tokeira has no provider check today:
`ValidateWorkerDeploymentVersionComputeConfig` checks the configuration's shape only
and never contacts a provider (`crates/tokeira-runtime/src/deployment_registry.rs:1740-1751`;
`crates/tokeira-runtime/src/worker_compute/config.rs:158`). Building one would add
provider-facing behaviour to the worker-compute controller for a field no corpus
assertion reads and that differs only when compute configuration is in use. If that
changes, an amendment adds the check, run when a configuration is stored and then every
six hours (`auto-scaled-workers wci/workflow/workflow.go:32`), and keeps its result on
`WorkerComputeControllerRecord` (`crates/tokeira-storage/src/worker_compute.rs:63`),
the per-version record that already carries a `format_version`, where `1.32.0` keeps it
on its per-version controller (`version_activities.go:203-214 @ v1.32.0`). That home
needs no new registry document layout.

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

## Data models

| Stored data | Change | How existing blobs read | How an older release reads new blobs |
|-------------|--------|-------------------------|--------------------------------------|
| Kernel `VersioningOverride` | variants `OneTime`, `PinnedUnrecognised` appended | unchanged: no old blob holds them | fails loudly on a run that holds one; reads every other run |
| Notification revisions | one new state-extension section | section absent: both revisions `0` | ignores the section, as the codec allows |
| `StartChildWorkflowExecutionInitiated` | `versioning_override` field | the shared new history-batch envelope version of the umbrella's stored-history rule; batches in today's layout decode through a frozen copy of the whole pre-change event enum, as `None` (today one type decodes both accepted versions, `codec.rs:694-704`), with frozen-bytes fixture tests. That frozen copy is a sizeable storage change, introduced once for every delta spec. A batch is written in the new version only when one of its initiated events carries an override; every other batch keeps today's layout | refuses a batch in the new version with `BlobFormatError`; reads every batch written in today's layout |
| `StartChildWorkflow` command | `versioning_override` field | only if the command is persisted: same rule as the event | same |

Reactivation and compute status add no stored data (§ Reactivation, § Compute status).

**Rollback.** After a rollback to the previous release, a run that holds a one-time or
unrecognised pinned override in its state or history fails loudly with a postcard decode
error, and a run with a batch holding a child start that carried an explicit override is
refused with `BlobFormatError`. The notification-revision section is dropped when the
previous release rewrites a run, which falls back to the `1.31.0` behaviour. Every other
run reads as before. The release note says so.
