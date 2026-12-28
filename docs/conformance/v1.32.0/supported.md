# The Temporal v1.32.0 Surface (definition)

> Part of [the v1.32.0 conformance definition](./README.md). This page defines the **public API surface
> that conformance to Temporal v1.32.0 targets**, described entirely in Temporal's own terms: the RPCs
> and each feature's maturity as stated by Temporal (the release notes of v1.32.0 and the `v1.63.5`
> proto). It is **definitional, not a status report** — it says what v1.32.0 *is*, not how much has been
> built. Measured progress is tracked separately in
> [`../../readiness/conformance.md`](../../readiness/conformance.md).
>
> Features Temporal labels **experimental / pre-release**, the enabled form of features that v1.32.0
> ships turned off, internal surfaces, and deprecated surfaces are in [`excluded.md`](./excluded.md). No
> conformance-surface decision is currently open; future deliberation belongs to the owning feature spec.

## What "conforming at the API level" means

API-level conformance to v1.32.0 means a Temporal SDK, operator, or tool drives the public gRPC surface
and observes the **same behaviour** Temporal server v1.32.0 produces for the same input lineage:

- the **same RPCs** are admitted (the surface below),
- with the **same request-field semantics, defaulting, and validation**,
- producing the **same `HistoryEvent` sequence** and the **same response shapes**,
- and the **same error codes / status mapping** on the failure paths, **default refusals** included.

RPC presence is necessary but not sufficient; **field-level** fidelity is part of the bar (see
[below](#field-level-fidelity-is-part-of-the-surface)). The authority for every behaviour question is
what v1.32.0 does with its default settings, verified against ground truth — the `v1.63.5` proto for wire
shape and the v1.32.0 server source for behaviour.

## The two public services

Temporal SDKs and operators use two public services. At API `v1.63.5` (the proto Temporal server
v1.32.0 ships) these total **135 RPCs**:

| Service | RPCs | Role |
|---------|-----:|------|
| `WorkflowService` | 123 | SDK/client surface: workflow lifecycle, tasks, activities, signals, queries, updates, schedules, visibility, batch, Nexus task transport, Nexus operation executions, worker versioning, worker deployments. |
| `OperatorService` | 12 | Operator surface: search-attribute registration, namespace deletion, Nexus endpoint admin, remote-cluster registry. |

The count takes every RPC of the two services: those that v1.32.0 refuses by default, and those that
[`excluded.md`](./excluded.md) names, are in it.

## Feature areas and their v1.32.0 maturity

Each area below is part of the v1.32.0 surface. The maturity column quotes Temporal's own designation:
the release notes of v1.32.0 or the proto, and for an area that neither mentions, the designation it had
before. Areas Temporal labels experimental or pre-release are **not** here — see
[`excluded.md`](./excluded.md). No area is currently under decision.

| Feature area | Representative RPCs | v1.32.0 maturity (Temporal) |
|--------------|---------------------|-----------------------------|
| Workflow lifecycle | Start, SignalWithStart, RequestCancel, Terminate, Reset, Delete, ExecuteMultiOperation | GA |
| Workflow tasks | PollWorkflowTaskQueue, RespondWorkflowTaskCompleted/Failed, ResetStickyTaskQueue | GA |
| Activities (worker-dispatched) | PollActivityTaskQueue, RecordActivityTaskHeartbeat(/ById), RespondActivityTask{Completed,Failed,Canceled}(/ById) | GA; eager execution is now on by default |
| Workflow-scoped activity management | UpdateActivityExecutionOptions, PauseActivityExecution, UnpauseActivityExecution, ResetActivityExecution; and the older UpdateActivityOptions, PauseActivity, UnpauseActivity, ResetActivity | Public and served. The API comments say that the older four will be deprecated soon; nothing marks them deprecated yet |
| Workflow history & description | GetWorkflowExecutionHistory, GetWorkflowExecutionHistoryReverse, DescribeWorkflowExecution | GA |
| Signals | SignalWorkflowExecution | GA |
| Queries | QueryWorkflow, RespondQueryTaskCompleted | GA |
| Updates | UpdateWorkflowExecution, PollWorkflowExecutionUpdate | GA |
| Child & external workflows | (workflow commands: StartChild, SignalExternal, RequestCancelExternal) | GA |
| Workflow options | UpdateWorkflowExecutionOptions | GA |
| Schedules | Create/Describe/Update/Patch/Delete/List/CountSchedules, ListScheduleMatchingTimes | GA |
| Visibility | List/Count/ListOpen/ListClosedWorkflowExecutions, GetSearchAttributes | GA; the unified query converter is now the default — see [below](#visibility-queries). ListArchivedWorkflowExecutions is refused as [below](#default-refusals) |
| Search attributes (operator) | OperatorService Add/List/RemoveSearchAttributes | GA |
| Namespaces | Register/Describe/List/Update/DeprecateNamespace; OperatorService DeleteNamespace | GA |
| Batch operations | Start/Stop/Describe/ListBatchOperations | GA |
| Task queues, Priority & User Fairness | DescribeTaskQueue, ListTaskQueuePartitions, UpdateTaskQueueConfig; Priority fields on workflow/activity/child starts and option updates | GA |
| Cluster / system metadata | GetClusterInfo, GetSystemInfo | GA |
| Remote-cluster registry | OperatorService AddOrUpdateRemoteCluster/RemoveRemoteCluster/ListClusters (metadata CRUD only; replication behaviour is in [`excluded.md`](./excluded.md)) | GA |
| Worker inventory | RecordWorkerHeartbeat, ShutdownWorker, ListWorkers, DescribeWorker, CountWorkers | GA; CountWorkers is new, and ListWorkers now leaves out system workers unless `include_system_workers` is set |
| Workflow rules | Create/Describe/Delete/List/TriggerWorkflowRule | GA, default off — refused as [below](#default-refusals) |
| **Nexus** | PollNexusTaskQueue, RespondNexusTask{Completed,Failed}; OperatorService endpoint CRUD | **GA** — see [below](#nexus) |
| **Worker Deployments** | Describe/Delete/ListWorkerDeployment, SetWorkerDeploymentManager, Describe/Delete/Set{Current,Ramping}/UpdateMetadata Version | **GA** — see [below](#worker-deployments) |
| **Standalone Activities** | StartActivityExecution, Describe/Poll/List/Count/RequestCancel/Terminate/DeleteActivityExecution | **GA** — see [below](#standalone-activities) |
| **Authentication / authorization** | (no RPCs — a config-gated interceptor surface plus `HistoryEvent.principal`) | GA, default off — see [below](#authentication-and-authorization) |

## Default refusals

v1.32.0 also has RPCs that it refuses with its default settings. The refusal is part of the surface:
conformance means the same status, the same text, and the same place in the order of checks. Where
v1.32.0 can also turn such a feature on, the enabled form is in [`excluded.md`](./excluded.md), except for
workflow rules, which are part of the surface in both forms.

| RPCs | Setting that v1.32.0 ships turned off | Refusal |
|------|---------------------------------------|---------|
| The eight Nexus operation execution RPCs: StartNexusOperationExecution, DescribeNexusOperationExecution, PollNexusOperationExecution, ListNexusOperationExecutions, CountNexusOperationExecutions, RequestCancelNexusOperationExecution, TerminateNexusOperationExecution, DeleteNexusOperationExecution | `nexusoperation.enableStandalone` | `UNIMPLEMENTED`: "Standalone Nexus operation is disabled" |
| PollWorkflowExecutionTimeSkipping, and every request that sets a time-skipping configuration | `frontend.WorkflowTimeSkippingEnabled` | `UNIMPLEMENTED`: "The Time-Skipping feature is not enabled for namespace." |
| FetchWorkerConfig, UpdateWorkerConfig | `frontend.WorkerCommandsEnabled` | `UNIMPLEMENTED`: the name of the RPC and "command is not enabled." |
| UpdateActivityExecutionOptions, PauseActivityExecution, UnpauseActivityExecution, ResetActivityExecution on a standalone activity | `history.enableStandaloneActivityOperatorCommands` | `UNIMPLEMENTED`: "Standalone activity operator commands are disabled" |
| StartBatchOperation that cancels, terminates or deletes standalone activities | `frontend.enableBatchOperationsForStandaloneActivities` | `INVALID_ARGUMENT`: the operation type "is not supported for this namespace" |
| CreateWorkflowRule, DescribeWorkflowRule, DeleteWorkflowRule, ListWorkflowRules | `frontend.workflowRulesAPIsEnabled` | `UNIMPLEMENTED`: "method", the name of the RPC, "not supported" |
| PauseWorkflowExecution | `frontend.WorkflowPauseEnabled` | `UNIMPLEMENTED`: "workflow pause is not enabled for namespace: " and the name of the namespace |
| ListArchivedWorkflowExecutions | `archival.visibility.state` in the configuration file, off when it is left out | `INVALID_ARGUMENT`: "Cluster is not configured for visibility archival." A page size over 10,000 is refused first: "PageSize is larger than allowed 10000." |
| TriggerWorkflowRule | none; v1.32.0 always refuses it | `UNIMPLEMENTED`: "method TriggerWorkflowRule not supported" |
| UpdateWorkerBuildIdCompatibility, GetWorkerBuildIdCompatibility, UpdateWorkerVersioningRules, GetWorkerVersioningRules, GetWorkerTaskReachability | `frontend.workerVersioningDataAPIs`, `frontend.workerVersioningRuleAPIs` | `PERMISSION_DENIED` — see [below](#worker-deployments) |
| DescribeDeployment, ListDeployments, GetDeploymentReachability, GetCurrentDeployment, SetCurrentDeployment | none; v1.32.0 always refuses them | `UNIMPLEMENTED`: "Deployments are deprecated and no longer supported, use Worker Deployments instead" |

UnpauseWorkflowExecution has no setting. With pause turned off no workflow is paused, so it answers
`NOT_FOUND` for a workflow that does not run and `FAILED_PRECONDITION` for one that does.

A Temporal server that is started without a configuration file refuses ListArchivedWorkflowExecutions with
another message: "Namespace is not configured for visibility archival." The built-in configuration, which it
then uses, turns archival on for the cluster and leaves it off in every new namespace. Tokeira's message
names the cluster, because no namespace setting could turn archival on.

## Visibility queries

The release notes of v1.32.0 make the unified query converter the default
(`system.visibilityEnableUnifiedQueryConverter`). It gives the same answer for every visibility store and
refuses two kinds of query that some stores took before: a comparison of a search attribute with a value
of another type (the numeric types may be mixed), and a `Text` attribute compared with an empty string.
Conformance targets the unified converter. The older one is to go in the next release.

## Task Queue Priority and User Fairness

Temporal v1.32.0's priority-capable matcher is stock-default on
(`matching.useNewMatcher=true`). Priority key 1 is highest, key 5 lowest, and an absent or zero key
uses computed default 3. Higher bands are preferred before lower bands; work remains FIFO within an
equal `(priority, fairness-key)` group. Workflow Priority is durable history metadata, activities and
children inherit it unless explicitly overridden, and priority option updates fence stale offers.

Weighted User Fairness is a separate, optional within-band policy. Its stock default is disabled
(`matching.enableFairness=false`, `matching.autoEnableV2=false`). When enabled, non-sticky tasks with
the same priority share handout in proportion to their effective fairness weights; sticky queues stay
fairness-disabled. Task-queue weight overrides take precedence over positive task-carried weights,
which take precedence over 1.0.

`UpdateTaskQueueConfig` carries queue-wide handout rate, the activity/Nexus per-fairness-key default
rate, and fairness-weight override updates. These kind-isolated records commit through a dedicated
CAS repository before success is returned, survive process replacement, and hydrate into each
server's disposable delivery cache before traffic. `DescribeTaskQueue` echoes the effective stored
config and reports real `stats_by_priority_key`; absent bands are omitted and aggregate backlog is
the sum of the same band data. Ordering and fairness are best-effort delivery tendencies: already
handed-out and speculative tasks are not retroactively reordered.

## Nexus

Nexus is **GA** since v1.31.0 and always enabled. The release notes of v1.32.0 change how completion
callbacks are routed: by the scheme of their URL. A worker target always uses `temporal://system`;
routing by the older `Nexus-Callback-Source` header needs `callback.inspectSourceHeader`, which is off by
default. `callback.allowedAddresses` sets which other addresses a callback may name.

The v1.32.0 Nexus surface spans:

1. **Endpoint administration** — `OperatorService` `Create/Get/Update/Delete/ListNexusEndpoint`.
2. **Task transport** — `PollNexusTaskQueue`, `RespondNexusTaskCompleted`, `RespondNexusTaskFailed`: an
   external worker polls a scheduled Nexus operation and routes its result back to the caller workflow.
3. **Operation lifecycle within workflows** — scheduling and resolving Nexus operations as workflow
   commands, including schedule-to-start, start-to-close and schedule-to-close timeouts and async
   completion-callback delivery.

Nexus operations that a client starts without a workflow are a separate feature, a pre-release that is
off by default. In the surface they are [default refusals](#default-refusals).

## Worker Deployments

Worker Deployment APIs are **GA** since v1.31.0. The GA set:

`DescribeWorkerDeployment`, `DeleteWorkerDeployment`, `ListWorkerDeployments`,
`SetWorkerDeploymentManager`, `DescribeWorkerDeploymentVersion`, `DeleteWorkerDeploymentVersion`,
`SetWorkerDeploymentCurrentVersion`, `SetWorkerDeploymentRampingVersion`,
`UpdateWorkerDeploymentVersionMetadata`.

The release notes of v1.32.0 add or change:

- **One-time versioning overrides**: a workflow is routed to a named version until one workflow task
  completes there, and the override then clears itself.
- **Versioning overrides on child workflow starts**, independent of the parent's.
- **Version reactivation signals are on by default** (`history.enableVersionReactivationSignals`): a
  workflow that is pinned or moved to a drained or inactive version makes that version draining again.
- Deleting a version that is already gone succeeds, and removes its stale entry from the deployment.

The four worker-deployment APIs that Temporal labels experimental/pre-release
(`CreateWorkerDeployment`, `CreateWorkerDeploymentVersion`, `UpdateWorkerDeploymentVersionComputeConfig`,
`ValidateWorkerDeploymentVersionComputeConfig`) are in [`excluded.md`](./excluded.md).

The older deprecated **Worker Versioning V1/V2** RPCs (`UpdateWorkerBuildIdCompatibility`,
`GetWorkerBuildIdCompatibility`, `UpdateWorkerVersioningRules`, `GetWorkerVersioningRules`,
`GetWorkerTaskReachability`) are in-surface **only as their stock-default rejections**: a
default-configuration v1.32.0 server refuses all five with fixed `PERMISSION_DENIED` errors
(the gates `frontend.workerVersioningDataAPIs` / `frontend.workerVersioningRuleAPIs` default to
`false`), and conformance means reproducing those rejections exactly — message, status detail,
gate-before-validation ordering, and the reachability-RPC quirk. Their enabled-path semantics
are in [`excluded.md`](./excluded.md). The shared field machinery that stock serves regardless
(`WorkerVersionStamp`/`binary_checksum` echo, `worker_version_capabilities` poller validation,
`GetSystemInfo`'s `BuildIdBasedVersioning: true`, degenerate ENHANCED `DescribeTaskQueue`)
remains part of the field-fidelity bar of the areas above. Decision record:
[`.kiro/specs/worker-deployments/reference/v1-v2-conformance-decision.md`](../../../.kiro/specs/worker-deployments/reference/v1-v2-conformance-decision.md).

## Standalone Activities

The release notes of v1.32.0 state that Standalone Activities — activities that run independently of
workflows — are **GA**. They are on by default (`activity.enableStandalone`), and so is a delayed start
(`activity.startDelayEnabled`).

The RPC surface is `StartActivityExecution`, `DescribeActivityExecution`, `PollActivityExecution`,
`ListActivityExecutions`, `CountActivityExecutions`, `RequestCancelActivityExecution`,
`TerminateActivityExecution`, `DeleteActivityExecution`.

The same release adds operator commands for them (pause, unpause, reset, and update of options) and batch
operations that cancel, terminate, or delete many. Both are off by default, so in the surface they are
[default refusals](#default-refusals). The same operator commands on an activity *of a workflow* are
served. The answers to describing or listing batch operations now name the workflow kinds explicitly
(the `*_WORKFLOW` values of the enum) in place of the deprecated values.

A namespace in which an operator has turned Standalone Activities off refuses their RPCs with
`UNIMPLEMENTED`: "Standalone activity is disabled".

## Authentication and authorization

This surface has
**no gRPC service**: it is a server interceptor pair (a `ClaimMapper` and an `Authorizer`) selected
by configuration, plus **Principal Attribution** — the server-computed
`HistoryEvent.principal` (field 303). Its
[decision record](../../../.kiro/specs/authorization-foundation/reference/v1.31.0-conformance-decision.md)
was made for v1.31.0 and holds for v1.32.0. Conformance targets it in two layers:

1. **Stock default** — the zero-value `authorization` config selects the no-op pair: every caller
   is treated as a cluster admin, every call is allowed, and no event carries a principal. This is
   the out-of-the-box v1.32.0 behaviour and the baseline every other feature area above is
   measured against.
2. **Configured** — with `authorizer: "default"` / `claimMapper: "default"` and a JWKS key source,
   v1.32.0 validates `authorization: Bearer <JWT>` metadata (RS256/ES256), maps the `permissions`
   claim (`namespace:role` entries; `temporal-system` pseudo-namespace) onto a
   Worker/Reader/Writer/Admin role model, authorizes each RPC by its scope/access classification,
   denies with `PERMISSION_DENIED: "Request unauthorized."`, and — when
   `frontend.enablePrincipalPropagation` is enabled — stamps the authenticated
   `Principal{type, name}` onto the history events each request produces, spoof-proofed by
   unconditional inbound-header stripping.

The related dynamic-config keys (`frontend.enablePrincipalPropagation`,
`frontend.exposeAuthorizerErrors`, `frontend.enableTokenNamespaceEnforcement`,
`system.enableCrossNamespaceCommands`) are part of the configured layer's fidelity bar. mTLS-derived
identity at the edge and the Go claim-mapper/authorizer plugin points are outside the surface —
see [`excluded.md`](./excluded.md) and the decision record.

## Field-level fidelity is part of the surface

RPC presence is necessary but not sufficient. API-level conformance means each request/response **field**
behaves as v1.32.0 specifies — start reuse/conflict policy, completion callbacks, links, user metadata,
sticky/versioning metadata on workflow-task completion, `DescribeWorkflowExecution` pending-* population,
schedule timezone round-trip, update `update_ref`/`stage`, activity event linkage, batch options, and so
on. A field that is dropped or defaulted differently from v1.32.0 is a conformance gap even when the RPC
otherwise responds.

## Related pages

- [`excluded.md`](./excluded.md) — experimental/pre-release features, features that ship turned off,
  internal surfaces, and deprecated surfaces, each with Temporal's own designation as the reason.
- [`tokeira-configuration.md`](./tokeira-configuration.md) — current feature
  availability, defaults, enablement, and production configuration.
- [`../../readiness/conformance.md`](../../readiness/conformance.md) — measured progress toward this
  surface.
