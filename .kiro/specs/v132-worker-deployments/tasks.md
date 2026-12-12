# Implementation Plan

Four groups, each one reviewable pull request on `compat/temporal-1.32`, landed in
order after this spec is approved. Every task cites the requirements it implements;
every design property has a property-test task carrying its tag. Corpus checkpoints
run the named suites on `tokeira/conformance-v1.32.0` three times against `tokeirad`
built with `--features conformance`.

- [ ] 1. Overrides: one-time, unrecognised pinned behavior, partial masks, poll text
  - [ ] 1.1 Kernel override forms
    - Add `OneTime { target }` and `PinnedUnrecognised { version, behavior }` to the
      kernel `VersioningOverride`; extend `effective_deployment`, `effective_behavior`
      and `set_versioning_override` per the design table; clear a matching `OneTime`
      in `apply_wft_versioning` before the reported state is applied.
    - _Requirements: 2.1, 2.2, 2.3, 2.4, 2.5, 3.2_
  - [ ] 1.2 Edge override translation
    - Replace `one_time_legacy_fallback` with the `OneTime` arm and its refusal text;
      add the `PinnedUnrecognised` arm; extend `checks_membership`; serialise both
      forms on describe and on history events.
    - _Requirements: 1.1, 1.2, 1.3, 1.4, 1.5, 3.1, 3.3_
  - [ ] 1.3 Partial override masks
    - Add the prefix fault to `workflow_execution_options_change`, after the
      deprecated-pair check (`updateworkflowoptions/api.go:210-235 @ v1.32.0`); a batch
      options update meets it per workflow, not at batch start.
    - _Requirements: 4.1, 4.2, 4.3_
  - [ ] 1.4 Successor inheritance
    - Continue-as-new, retry and cron inherit `Pinned` only; child inheritance adds
      `OneTime` under the same queue rule; `PinnedUnrecognised` is never inherited.
    - _Requirements: 2.7, 2.8, 3.3_
  - [ ] 1.5 Close commands after an options update
    - Confirm a close command from a task started before a
      `WorkflowExecutionOptionsUpdated` event is refused "UnhandledCommand" and leaves
      the override Pending; fix if not.
    - _Requirements: 2.6, 2.9_
  - [ ] 1.6 Poll deployment-options text
    - _Requirements: 8.1, 8.2_
  - [ ] 1.7 Property test: Property 1 — one-time override lifecycle
    - Tag: `// Feature: v132-worker-deployments, Property 1: one-time override lifecycle`
    - _Requirements: 2.1, 2.3, 2.4, 2.5_
  - [ ] 1.8 Property test: Property 2 — override inheritance table
    - Tag: `// Feature: v132-worker-deployments, Property 2: override inheritance table`
    - _Requirements: 2.7, 2.8, 3.3_
  - [ ] 1.9 Property test: Property 3 — override admission
    - Reference model: `ValidateVersioningOverrideStructure` and
      `GetOverrideTargetDeploymentVersion` @ v1.32.0.
    - Tag: `// Feature: v132-worker-deployments, Property 3: override admission`
    - _Requirements: 1.1, 1.3, 3.1, 3.2_
  - [ ] 1.10 Property test: Property 4 — partial mask refusal
    - Tag: `// Feature: v132-worker-deployments, Property 4: partial mask refusal`
    - _Requirements: 4.1, 4.2, 4.3_
  - [ ] 1.11 Property test: Property 9 — poll deployment options
    - Tag: `// Feature: v132-worker-deployments, Property 9: poll deployment options`
    - _Requirements: 8.1, 8.2_

- [ ] 2. Explicit child override and reactivation on by default
  - [ ] 2.1 Child command and initiated event carry the override
    - Optional field on the kernel command and event; edge translation with the
      bad-attributes failure; serialiser writes the `v0.32` form.
    - _Requirements: 5.1, 5.2_
  - [ ] 2.2 Runtime child start honours the override
    - Skip inheritance when present; membership check on the child queue; record the
      invalid-override cause on a miss.
    - _Requirements: 5.3, 5.4, 5.5_
  - [ ] 2.3 Reactivation once per drained period
    - Constant `true` default; remove the TTL cache, its map and the retired key;
      attempt the move only when the membership read finds the target `INACTIVE` or
      `DRAINED`; widen callers to every Override_Target, including child starts.
    - _Requirements: 5.6, 6.1, 6.2, 6.3, 6.4, 6.5, 6.6_
  - [ ] 2.4 Denominator amendments
    - `history.enableVersionReactivationSignals` default `true`;
      `history.versionReactivationSignalCacheTTL` removed;
      `worker.reactivationSignalDedupCacheMaxSize` and
      `matching.enableWorkerDeploymentVersionDemotionSignal` classified as not
      adopted with this spec as owner; `check-temporal` clean.
    - _Requirements: 6.1, 6.6, 9.1_
  - [ ] 2.5 Property test: Property 5 — reactivation once per drained period
    - Tag: `// Feature: v132-worker-deployments, Property 5: reactivation once per drained period`
    - _Requirements: 6.2, 6.3, 6.4_
  - [ ] 2.6 Property test: Property 7 — child override outcome
    - Tag: `// Feature: v132-worker-deployments, Property 7: child override outcome`
    - _Requirements: 5.1, 5.2, 5.3, 5.4_
  - [ ] 2.7 Amend `.kiro/specs/worker-deployments/requirements.md` Requirement 14 per
    the design table.
    - _Requirements: 6.1–6.6_

- [ ] 3. Revision-based target-change notification
  - [ ] 3.1 Lineage revisions and the start request
    - Add the two revision fields and `target_revision_number`; the runtime fills it
      from the routing answer; inline, eager and reset starts pass `-1` with the
      setting in force.
    - _Requirements: 7.1, 7.2_
  - [ ] 3.2 Six-step decision and the started flag
    - _Requirements: 7.3, 7.4, 2.10_
  - [ ] 3.3 `DeclinedTargetVersionUpgrade.revision_number` on the successor's
    started event.
    - _Requirements: 7.2_
  - [ ] 3.4 Property test: Property 6 — notification revision order
    - Reference model: `workflow_task_state_machine.go:491-541, 883-887 @ v1.32.0`.
    - Tag: `// Feature: v132-worker-deployments, Property 6: notification revision order`
    - _Requirements: 7.1, 7.3, 7.4_
  - [ ] 3.5 Amend `.kiro/specs/worker-deployments/requirements.md` Requirement 15 per
    the design table.
    - _Requirements: 7.3_

- [ ] 4. Compute status, kept answers, cross-deployment routing, conformance skips and evidence
  - [ ] 4.1 Compute status stays unset
    - Pin `compute_status` unset in a translate test; record the difference in the
      Ledger notes, naming compute configuration as the only case where it shows.
    - _Requirements: 11.1, 11.2_
  - [ ] 4.2 Property test: Property 8 — registry answers without per-version processes
    - Tag: `// Feature: v132-worker-deployments, Property 8: registry answers without per-version processes`
    - _Requirements: 10.1, 10.2, 10.3_
  - [ ] 4.3 Demotion and V1/V2 posture tests
    - A unit test that set-current and set-ramping commit the demoted version's
      `DRAINING` status with the routing change; a test that the V1/V2 APIs keep their
      Stock_Rejection and `server_scaled_provider_cloud_run` stays `false`.
    - _Requirements: 9.2, 12.1, 12.3_
  - [ ] 4.4 Skip the two routing-revision tests by name; cover the child override on public paths
    - Fork registry entries on the conformance branch, with the existing reason, for
      `TestVersioning3FunctionalSuite/TestChildWorkflowExplicitAutoUpgradeOverrideTakesPrecedence`
      and `TestVersioning3OneTimeOverrideFunctionalSuite/TestChildWorkflowExplicitOverrideRoutesToTargetAndClears`;
      a Tokeira integration test that starts a child with an explicit override.
    - _Requirements: 13.1, 13.2_
  - [ ] 4.4a Choose the current and ramping version across deployments
    - `choose_current_and_ramping` in `deployment_registry.rs`, used by
      `task_queue_versioning_view` and `workflow_task_routing_config`; cite
      `worker_versioning.go:962-1066 @ v1.32.0`.
    - _Requirements: 14.1, 14.2, 14.3, 14.5_
  - [ ] 4.4b Property test: Property 10 — current and ramping version across deployments
    - Tag: `// Feature: v132-worker-deployments, Property 10: current and ramping version across deployments`
    - _Requirements: 14.1–14.3_
  - [ ] 4.5 Skip registry
    - Skip by name, with a cited reason, each test that injects the
      rolled-back-partition hook; keep `TestVersioningFunctionalSuite` skipped with the
      umbrella's reason.
    - _Requirements: 12.2, 13.3_
  - [ ] 4.6 Checkpoint: bar green; `TestDeploymentVersionSuite`,
    `TestVersioning3FunctionalSuite`, `TestVersioning3OneTimeOverrideFunctionalSuite`
    and `TestWorkerDeploymentSuite` clean or classified three times; Ledger rows
    updated with pass, fail and classified-skip counts.
    - _Requirements: 13.4_

## Task Dependency Graph

```json
{
  "1.1": [], "1.2": ["1.1"], "1.3": [], "1.4": ["1.1"], "1.5": ["1.2"], "1.6": [],
  "1.7": ["1.1"], "1.8": ["1.4"], "1.9": ["1.2"], "1.10": ["1.3"], "1.11": ["1.6"],
  "2.1": ["1.2"], "2.2": ["2.1"], "2.3": ["1.2"], "2.4": ["2.3"], "2.5": ["2.3"],
  "2.6": ["2.2"], "2.7": ["2.3"],
  "3.1": ["1.1"], "3.2": ["3.1"], "3.3": ["3.1"], "3.4": ["3.2"], "3.5": ["3.2"],
  "4.1": [], "4.2": [], "4.3": [], "4.4": ["3.2"], "4.4a": [], "4.4b": ["4.4a"],
  "4.5": ["4.4"],
  "4.6": ["1.11", "2.7", "3.5", "4.1", "4.2", "4.3", "4.4b", "4.5"]
}
```

## Notes

- The kernel changes in groups 1 to 3 only as the design states: two override forms,
  one optional field on the child command and event, two lineage revisions and one
  request field. No transition kind is added.
- Stored data changes only as design § Data models states: appended override variants, one state-extension section, and the child override in the shared history-batch envelope version of the umbrella's § Stored history across the delta specs, written only for batches that need it. Whichever of this spec and `v132-gated-surfaces` lands first introduces that version and its frozen decoder; the other adds its field to it. There is no DDL and no registry layout change.
- The release note states the runs a rollback can no longer read (design § Data models).
