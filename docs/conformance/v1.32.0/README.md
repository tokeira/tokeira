# What "Tokeira targets Temporal v1.32.0" means

> **This is a definitional document, not a status report.** It describes *what conformance to Temporal
> v1.32.0 entails* — the surface and its maturity, stated in Temporal's own terms — so an operator, SDK
> user, or evaluator can understand the shape and bound of the target. It does **not** assert how much
> has been built. For measured progress, see
> [`../../readiness/conformance.md`](../../readiness/conformance.md).

## The goal, in one sentence

The goal is an original, from-scratch durable-execution engine whose **observable public API behaviour**
matches **Temporal server v1.32.0**, so that Temporal SDKs and tooling work against it unmodified. A few
decisions depart from it. [`differences.md`](./differences.md) lists those that a client or an operator is
likely to notice.

## The two pins that define the contract

`crates/tokeira-build-info/src/pinned.rs`:

- **`TEMPORAL_SERVER_COMPAT = 1.32.0`** — the Temporal server release whose **behaviour** is the
  authority for every API-behaviour question (field semantics, error/status mapping, defaulting,
  lifecycle ordering, inheritance). This is the behavioural contract.
- **`TEMPORAL_PROTO_VERSION = v1.63.5`** — the vendored `temporalio/api` proto tag built against (the
  **wire** shape). It is the API version that Temporal server 1.32.0 ships.

The two agree today, but they move independently: proto is wire compatibility; server-compat is
behavioural compatibility. When a newer proto is vendored, the RPCs that only it has are not part of
v1.32.0.

## What "conforming at the API level" means

Conformance is not "the RPC returns something". It is: a Temporal **SDK, operator, or tool** drives the
public gRPC surface and observes the **same behaviour** v1.32.0 produces for the same input lineage — the
same RPCs admitted, the same request-field semantics/defaulting/validation, the same `HistoryEvent`
sequence and response shapes, and the same error/status mapping on failure paths. RPC presence is
necessary but not sufficient; **field-level** fidelity is part of the bar.

The measure is v1.32.0 **with its default settings**. For a field of the configuration file, the default is
the value that applies when the file leaves it out. A feature that this release ships turned off is
conforming when it is refused in the same way, with the same status, text and order of checks. Workflow
pause is outside the claim: Tokeira refuses it as v1.32.0 does by default, and no setting turns it on.

The surface is defined across three companion pages, partitioned by Temporal's own designations:

- **[`supported.md`](./supported.md)** — the v1.32.0 surface that conformance targets: the
  `WorkflowService` + `OperatorService` RPCs (135 at API `v1.63.5`) by feature area, with each area's
  Temporal maturity, and the RPCs that v1.32.0 refuses by default. **Nexus**, **Worker Deployments**,
  and **Standalone Activities** (all GA) are called out.
- **[`excluded.md`](./excluded.md)** — what is outside the surface, with factual reasons: features
  Temporal labels **experimental / pre-release**, the enabled form of features that v1.32.0 ships turned
  off, **internal** (non-public) surfaces, and **deprecated** surfaces.
- **[`tokeira-configuration.md`](./tokeira-configuration.md)** — the current Feature Catalog,
  empty-configuration defaults, exact enablement actions, and every accepted production field.

No conformance-surface decision is currently open. Resolved deliberation lives with
the owning feature specs, while this folder retains the concise authoritative outcome.

## Empty Configuration guarantee

An empty `tokeirad` TOML document is valid. It selects the documented safe compatibility
posture: priority, Standalone Activities and eager activity execution are active, as in v1.32.0; User
Fairness remains disabled; authorization is a stock-compatible no-op until an identity source is
configured; and no emergency restriction is active. Tokeira accepts typed product policy, not Temporal's
raw dynamic-config key namespace. The complete operator contract and canonical example are in
[`tokeira-configuration.md`](./tokeira-configuration.md) and
[`../../../config.example.toml`](../../../config.example.toml).

## Resolved policy outcomes

- **Default refusals:** in-surface. Where v1.32.0 has an RPC and refuses it with its default settings,
  conformance means the same refusal. [`supported.md`](./supported.md#default-refusals) lists them.
- **Task Queue Priority and User Fairness:** in-surface. Priority uses the v1.32.0
  stock defaults. Weighted User Fairness is available through
  `[policy.task_queues] enable_fairness = true` and remains disabled under Empty
  Configuration. `UpdateTaskQueueConfig` policy is durable and kind-isolated.
- **Authentication and authorization:** in-surface as stock-default no-op parity plus
  configured bearer authentication, authorization, and Principal Attribution. TLS
  terminates upstream; AWS IAM bearer authorization is a Tokeira-native extension.
  The [decision record](../../../.kiro/specs/authorization-foundation/reference/v1.31.0-conformance-decision.md)
  was made for v1.31.0 and holds for v1.32.0.
- **Worker Versioning V1/V2:** the five deprecated RPCs conform only as their exact
  stock-default rejections; GA Worker Deployments are the supported replacement. Temporal plans to
  remove the five in v1.33.
  [Decision record](../../../.kiro/specs/worker-deployments/reference/v1-v2-conformance-decision.md).

## How the contract is established (ground truth)

Every behavioural decision is verified against v1.32.0 ground truth, never memory or SDK docs:

1. **Wire shape** — the vendored protos in `proto/upstream/` (authoritative; never generated artifacts).
2. **Runtime behaviour** — Temporal server source at tag `v1.32.0` (read from the pinned fork).
3. **Maturity** — the release notes of v1.32.0 for each feature's GA / public-preview /
   pre-release / deprecated designation. Where they say nothing about a feature, the designation of an
   earlier release and the proto's own comments hold.

The discipline (`AGENTS.md` §8): *reading* Temporal source to determine the contract is required;
*copying* its implementation is forbidden. The test of correctness is "does the response match what
v1.32.0 would return for the same execution lineage?"

Tier 1 [behavioural conformance](../../../.kiro/specs/conformance-harness/design.md)
checks an independent model against recorded v1.32.0 runs, then checks Tokeira through
direct service calls, generated interleavings, and invariants. Its [ledger](../behavioural-ledger.md)
records evidence per RPC, decision, and area. Tier 2 continues to
run the Go functional suites over gRPC; recordings of those suites on v1.32.0 can
also feed the Tier 1 corpus.

## Contents of this folder

- [`supported.md`](./supported.md) — the v1.32.0 surface conformance targets, default refusals
  included, in Temporal's terms.
- [`excluded.md`](./excluded.md) — what is outside the surface (experimental/pre-release, turned off by
  default, internal, deprecated), with reasons.
- [`differences.md`](./differences.md) — where Tokeira differs on purpose, and what it doesn't do yet when a
  namespace's retention period passes.
- [`temporal-configuration.md`](./temporal-configuration.md) — the verified complete
  v1.32.0 denominator: 683 source-aware dynamic declarations plus 12 relevant static groups.
- [`tokeira-configuration.md`](./tokeira-configuration.md) — Tokeira feature availability,
  defaults, enablement, live policy, and every strict production configuration field.

The measured outcome of replaying Temporal's functional suites against this surface is in
[`../../readiness/conformance.md`](../../readiness/conformance.md). The earlier claim is described in
[`../v1.31.0/README.md`](../v1.31.0/README.md).
