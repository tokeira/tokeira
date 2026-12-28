# Outside the v1.32.0 Conformance Surface — exclusions and reasons

> Part of [the v1.32.0 conformance definition](./README.md). This page lists what is **outside** the
> conformance surface defined in [`supported.md`](./supported.md), with the reason for each. The reasons
> are factual: a feature Temporal labels **experimental / pre-release**, the enabled form of a feature
> that v1.32.0 **ships turned off**, a surface that is **internal** (not part of the public SDK/operator
> API), or one that is **deprecated**. It is **definitional, not a status report**.
>
> No conformance-surface decision is currently open. Future deliberation belongs
> to the owning feature spec before this authoritative record changes.

## 1. Experimental / pre-release features (Temporal-designated)

v1.32.0 ships these but labels them experimental or pre-release — their signatures and behaviour may
change. They are outside the conformance surface for that reason.

| Surface | Temporal v1.32.0 designation |
|---------|------------------------------|
| Workflow pause, enabled: `PauseWorkflowExecution` and `UnpauseWorkflowExecution` behind `frontend.WorkflowPauseEnabled` | "This is an experimental API and the behavior may change in a future release" (proto); off by default |
| Standalone Nexus Operations, enabled: the eight Nexus operation execution RPCs behind `nexusoperation.enableStandalone` | "Pre-release" (release notes); off by default |
| Workflow task completion pagination: one `RespondWorkflowTaskCompleted` split over several requests, behind `history.enableWorkflowTaskCompletionPagination` | "pre-release and disabled by default" (release notes) |
| Worker Deployment `CreateWorkerDeployment`, `CreateWorkerDeploymentVersion`, `UpdateWorkerDeploymentVersionComputeConfig`, `ValidateWorkerDeploymentVersionComputeConfig` | "Pre-Release… considered experimental and may see breaking changes" (release notes of v1.31.0); those of v1.32.0 do not change this, and the proto still calls them experimental |
| Serverless Workers, the AgentCore Runtime of v1.32.0 included | "pre-release" (release notes) |
| Custom history/visibility archiver factories | "experimental" server options |

What a server with its default settings answers to the RPCs of workflow pause and of Nexus operation
execution is inside the surface; see [`supported.md`](./supported.md#default-refusals).

## 2. Features that v1.32.0 ships turned off

Temporal does not call these experimental, but a server with its default settings refuses them or does
not run them. That default is in the surface. The enabled form is not.

| Feature | Setting (default off) | Default behaviour, in the surface |
|---------|-----------------------|-----------------------------------|
| Workflow time skipping, with `PollWorkflowExecutionTimeSkipping` | `frontend.WorkflowTimeSkippingEnabled` | Refused. The release notes do not name this feature |
| Worker commands: `FetchWorkerConfig`, `UpdateWorkerConfig`, and the cancellation of a running activity without a heartbeat | `frontend.WorkerCommandsEnabled`, `system.enableCancelActivityWorkerCommand` | The two RPCs are refused; a worker learns of a cancellation by its heartbeat |
| Operator commands on standalone activities | `history.enableStandaloneActivityOperatorCommands` | Refused |
| Batch operations on standalone activities | `frontend.enableBatchOperationsForStandaloneActivities` | Refused |
| Completion callbacks of a workflow update | `history.enableUpdateCallbacks` | The update is accepted, and its callbacks are not registered |
| Completion callbacks of a standalone activity | `activity.enableCallbacks` | Refused |
| Archival of histories and visibility records | `archival` in the configuration file, off when it is left out | A new namespace reports both as disabled, and ListArchivedWorkflowExecutions is refused |

## 3. Internal surfaces (not part of the public API)

These are Temporal-internal RPC boundaries and operational tooling, not part of the public
`WorkflowService` / `OperatorService` surface an SDK or operator targets:

- **`AdminService`** in its entirety — cluster/shard/membership administration, DLQ management, history
  manipulation, internal task add/list.
- **`HistoryService` / `MatchingService` driven directly** — internal boundaries between Temporal server
  roles.
- **Dead-letter-queue (DLQ) management** — `GetDLQMessages`, `PurgeDLQMessages`, `MergeDLQMessages` and
  the replication DLQ.
- **Multi-cluster replication, failover, and remote task routing** — the replication *behaviour* behind
  the remote-cluster registry. (The `OperatorService` remote-cluster registry RPCs themselves —
  `AddOrUpdateRemoteCluster`, `RemoveRemoteCluster`, `ListClusters` — exist as metadata CRUD but do not
  imply replication.)
- **CHASM framework internals** — internal to the engine, not a public API. In v1.32.0 Standalone
  Activities and Nexus callbacks run on it by default. What a client sees of them is in the surface; the
  framework is not.
- **Persistence / test-only inspection** used by Temporal's own test base.
- **Auth extension points** — the `ClaimMapper` / `Authorizer` / `JWTAudienceMapper` Go plugin
  seams (`temporal.WithClaimMapper` etc. server options) are server extension points, not API
  surface; a Rust binary cannot host them, and tokeira's extension seam is its own edge
  `Authenticator` trait. **mTLS-derived identity at the edge** is likewise out: tokeira is
  JWT-only at the edge with TLS terminated upstream (and even upstream, no shipped v1.32.0 claim
  mapper consumes the TLS peer certificate — mTLS claims require a custom plugin). The
  **configured JWT auth surface itself is in-surface** — see
  [`supported.md`](./supported.md#authentication-and-authorization) and the
  [decision record](../../../.kiro/specs/authorization-foundation/reference/v1.31.0-conformance-decision.md).

Read-only and delivery-layer RPCs (e.g. `QueryWorkflow`, `DescribeWorkflowExecution`,
`RecordActivityTaskHeartbeat`) are **not** excluded by being read-only — they are part of the public
surface and belong to [`supported.md`](./supported.md). Exclusion here is about features outside the
public conformance surface, not about whether an RPC mutates state.

## 4. RPCs absent from v1.32.0

None. The vendored proto (`v1.63.5`) is the one that Temporal server v1.32.0 ships. When a newer proto is
vendored, the RPCs that only it has are listed here. (See the README's two-pins note: the proto version
and the targeted server version move independently.)

## 5. Deprecated surfaces

v1.32.0 ships these but marks them **deprecated**; the GA replacements are in [`supported.md`](./supported.md).

| Surface | Replacement in v1.32.0 |
|---------|------------------------|
| Deployment v0 — `DescribeDeployment`, `ListDeployments`, `GetDeploymentReachability`, `GetCurrentDeployment`, `SetCurrentDeployment`. v1.32.0 answers all five with `UNIMPLEMENTED`, and that refusal is in the surface | GA Worker Deployments |
| Worker Versioning V1/V2 **enabled-path semantics** — version sets, versioning rules, rule-computed reachability behind `UpdateWorkerBuildIdCompatibility`, `GetWorkerBuildIdCompatibility`, `UpdateWorkerVersioningRules`, `GetWorkerVersioningRules`, `GetWorkerTaskReachability` | GA Worker Deployments |
| `ScanWorkflowExecutions` | `ListWorkflowExecutions` |

The release notes of v1.32.0 call it the final release with the first two groups; Temporal plans to
remove those ten RPCs in v1.33.

The V1/V2 enabled path is reachable only through non-default dynamic config
(`frontend.workerVersioningDataAPIs` / `frontend.workerVersioningRuleAPIs`, both default `false`);
the five RPCs themselves stay **in-surface as their stock-default rejections** — the exact
`PERMISSION_DENIED` errors a default-configuration v1.32.0 server produces. Decision record with the
full factual case:
[`.kiro/specs/worker-deployments/reference/v1-v2-conformance-decision.md`](../../../.kiro/specs/worker-deployments/reference/v1-v2-conformance-decision.md).

`UpdateActivityOptions`, `PauseActivity`, `UnpauseActivity`, and `ResetActivity` are deliberately absent
from this section. Temporal v1.32.0 serves all four beside their replacements
(`UpdateActivityExecutionOptions`, `PauseActivityExecution`, `UnpauseActivityExecution`,
`ResetActivityExecution`). Their API comments say that they “will be deprecated soon”, and their HTTP
bindings use an `activities-deprecated` path, but API `v1.63.5` does not mark them deprecated. They
therefore remain part of the v1.32.0 conformance surface; see [`supported.md`](./supported.md).

## Related pages

- [`supported.md`](./supported.md) — the v1.32.0 conformance surface.
- [`tokeira-configuration.md`](./tokeira-configuration.md) — current feature
  availability, defaults, enablement, and production configuration.
