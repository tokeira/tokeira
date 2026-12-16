# Edge UNIMPLEMENTED — work to be done

> A flat, current list of public-edge RPCs **in the v1.31.0 surface**
> ([`supported.md`](../conformance/v1.31.0/supported.md)) that answer `UNIMPLEMENTED` today — i.e. the
> remaining edge work. Generated from ground truth, not from a tracker. Intentionally-unimplemented RPCs
> (experimental, deprecated, internal, or absent from v1.31.0) are **not** work and are **not** here —
> see [`excluded.md`](../conformance/v1.31.0/excluded.md).
>
> **Source of truth:** `Status::unimplemented(...)` and the `deferred_unary!` macro in
> `crates/tokeira-edge/src/grpc/{workflow_service,operator_service}.rs`.
> **Regenerate:** grep those two files for `unimplemented` and `deferred_unary!`, then drop any RPC that
> `excluded.md` classifies as out-of-surface and any documented refusal that matches Temporal's default.

## Work to be done

GA or Public-Preview RPCs in the v1.31.0 surface that still return a stub response. **Spec implemented** is read
from the owning spec's `tasks.md` (checkbox state at this commit): _No spec_ = no `tasks.md` / placeholder
only; _No (n/N)_ = `tasks.md` exists, n of N tasks checked.

| RPC | Service | How it stubs | Owning spec | Spec implemented |
|-----|---------|--------------|-------------|------------------|
| `RemoveSearchAttributes` | Operator | `unimplemented` | — (no spec) | No spec |
| `AddOrUpdateRemoteCluster` | Operator | `unimplemented` | `api-conformance-remote-cluster` (registry only) | No (0/14) |
| `RemoveRemoteCluster` | Operator | `unimplemented` | `api-conformance-remote-cluster` (registry only) | No (0/14) |
| `ListClusters` | Operator | `unimplemented` | `api-conformance-remote-cluster` (registry only) | No (0/14) |

## Cross-reference with supported.md (minimality)

This list is **minimal and complete** when:

- **Complete** — it captures every in-surface public-edge RPC that still returns a stub.
  Exclude RPCs listed in `excluded.md` and documented refusals that match Temporal's
  defaults. RPCs that drop fields are `Partial` and tracked in `UNSUPPORTED_FIELDS.md`.
- **Minimal** — every row maps to a feature area in
  [`supported.md`](../conformance/v1.31.0/supported.md). Nothing out-of-surface is here.

| Entry | supported.md feature area |
|-------|---------------------------|
| `RemoveSearchAttributes` | Search attributes (operator) |
| `AddOrUpdateRemoteCluster`, `RemoveRemoteCluster`, `ListClusters` | Remote-cluster registry |

To re-verify, confirm each row still maps to a `supported.md` feature area and check the
reason for each in-surface `UNIMPLEMENTED` response omitted from this list.

## Notes

- [Worker configuration](../../.kiro/specs/v132-gated-surfaces/tasks.md) checks
  caller permissions and namespace state first. `FetchWorkerConfig` requires read
  access and `UpdateWorkerConfig` requires write access. With worker commands
  disabled by default, an admitted call returns `UNIMPLEMENTED` naming the command
  before validating its arguments (`service/frontend/fx.go:294-305`,
  `common/api/metadata.go:190-191`, `common/dynamicconfig/constants.go:3622-3626`
  and `service/frontend/workflow_handler.go:7491-7509 @ v1.32.0`).
- The eight [standalone activity RPCs](../../.kiro/specs/v132-standalone-activities/tasks.md)
  are implemented and enabled by default (`enable_standalone_activities = true`).
  Their [functional results](./conformance.md#standalone-activities-checkpoint)
  include the default refusals for optional operations.
- This is the **whole-RPC** view. Field-level gaps (RPCs that respond but drop fields) are in
  `crates/tokeira-edge/UNSUPPORTED_FIELDS.md`.
- Worker Deployment RPCs require a configured deployment registry and return
  `FAILED_PRECONDITION` without one. With worker compute enabled,
  `DescribeWorkerDeployment` and `ListWorkerDeployments` include the last
  provider check in each checked version's summary. See the
  [worker deployment results](./conformance.md#worker-deployments-checkpoint).
- `DescribeWorker` and `ListWorkers` are **not** here: Tier 8.42 implements them over the live,
  process-local heartbeat registry; `worker-heartbeat-observability` owns that inventory surface.
- The activity by-ID RPCs (`RecordActivityTaskHeartbeatById`, etc.) are **not** here — they were
  implemented via `api-conformance-activity-by-id`.
- Workflow-rule CRUD is no longer deferred. `TriggerWorkflowRule` is also absent because its exact
  `UNIMPLEMENTED` response is the behavior Temporal v1.31.0 itself serves, not remaining work.
- `ExecuteMultiOperation` is **not** here — implemented (Update-with-Start) via
  `api-conformance-multi-operation`.
