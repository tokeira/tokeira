# Design Document: Temporal v1.32.0 Compatibility

## Overview

This design moves Tokeira's compatibility claim from Temporal server `1.31.0` to
`1.32.0` as a sequenced campaign. It owns the shared foundation — the three pins, the
`v1.63.5` wire surface and its classified audit, the `v1.32.0` configuration
denominator, the `tokeira/conformance-v1.32.0` fork branch and its baseline — and the
final claim flip. It deliberately owns no workflow behaviour: every behavioural delta
is assigned to one of seven delta specs (Requirement 9) that are authored, approved,
and implemented on their own.

Wire shape is derived from `buf export buf.build/temporalio/api:v1.63.5` diffed against
the vendored `v1.62.11` tree (20 changed files, 4 added files, 6 added RPCs). Behaviour
is derived from the Temporal server source at tag `v1.32.0` in the reference fork.
Release notes are used for maturity labels only.

## Dependencies and Non-Goals

### Owning relationships

- `proto-upstream-sync` owns `tools/proto-sync` and the checked-in generated bindings;
  this design invokes the tool unchanged and records one tool gap (§ Components 3).
- `temporal-api-v1.62-sync` established the audit vocabulary, the deferred-stub
  pattern, the placeholder-directory rule, and the structural tests this design
  extends.
- `temporal-compatibility` governs when the claim may move (Req 5.4–5.5 there).
- `release-process` documents the manual bump protocol and the `Server-Compat-Bump:`
  trailer; its engine is unbuilt.
- `configuration-policy` owns the extractor, the denominator file format, and the
  verifier; this design re-runs them at the new tag.
- `conformance-harness`, `temporal-functional-conformance`, and
  `conformance-config-override` own the fork shim, the skip registry, and the
  override bridge; this design ports them to the new tag.
- `activity-executions-first-class` is absorbed by delta spec D1.

### Non-goals

- Any behaviour past tag `v1.32.0`.
- Implementing features Target_Release gates off by default; they appear only as
  their Stock_Rejection, owned by the delta specs.
- Changing the deprecated Worker Versioning V1/V2 posture (unchanged in `1.32.0`).
- The engine `0.4.0` release train (`release-engineering`).
- Modifying `tools/proto-sync`, `tools/temporal-config-audit`, or the kernel.

## Architecture

The campaign has one control path (the pins and the claim) and four evidence paths
that feed it. Phase 1 slices are disjoint by file set and run in parallel; delta specs
follow the proto resync because they consume the new generated types; the corpus
drive-to-green follows the delta specs; the claim flip follows everything.

```mermaid
flowchart LR
    subgraph P1["Phase 1 — foundation (parallel, disjoint files)"]
        F1["F1 proto resync v1.63.5<br/>proto/upstream, generated bindings,<br/>edge stubs + capabilities, TEMPORAL_PROTO_VERSION"]
        F2["F2 denominator v1.32.0<br/>settings + classification JSON,<br/>configuration.rs, temporal-configuration.md"]
        F3["F3 conformance-v1.32.0<br/>fork branch + shim port + baseline;<br/>TEMPORAL_SERVER_TARGET + pin gate"]
    end
    subgraph P2["Phase 2 — delta specs (approval-gated)"]
        D1["D1 standalone activities"] --- D2["D2 batch + workers"] --- D3["D3 query converter"] --- D4["D4 deployments"] --- D5["D5 nexus"] --- D6["D6 lifecycle"] --- D7["D7 gated surfaces"]
    end
    P3["Phase 3 — corpus drive-to-green<br/>regression sweep tiers 1.1–10.45,<br/>new tiers 11+"]
    P4["Phase 4 — claim flip<br/>TEMPORAL_SERVER_COMPAT = 1.32.0,<br/>docs/conformance/v1.32.0, matrix origin"]
    F1 --> P2
    F3 -->|FINDINGS-v1.32.0 assigns regressions| P2
    F2 -->|default flips assigned| P2
    P2 --> P3 --> P4
```

The three pins and what reads them:

```mermaid
flowchart TB
    PROTO["TEMPORAL_PROTO_VERSION = v1.63.5<br/>(moves in F1)"] --> GEN["generated bindings, OpenAPI docs,<br/>matrix RPC completeness"]
    TARGET["TEMPORAL_SERVER_TARGET = 1.32.0<br/>(added in F3)"] --> GATE["conformance pin gate<br/>fork tag == v{TARGET}"]
    TARGET --> DOCS["docs/conformance/v1.32.0<br/>temporal-configuration.md label"]
    COMPAT["TEMPORAL_SERVER_COMPAT = 1.31.0 → 1.32.0<br/>(moves in Phase 4 only)"] --> SYSINFO["GetSystemInfo.server_version,<br/>HTTP policy endpoint, ci module bumpTrailer check"]
```

## Components and Interfaces

### 1. Pins (`crates/tokeira-build-info/src/pinned.rs`)

```rust
pub const TEMPORAL_PROTO_VERSION: &str = "v1.63.5";   // F1
pub const TEMPORAL_SERVER_COMPAT: &str = "1.31.0";    // Phase 4 → "1.32.0"
/// The Temporal server release under compatibility campaign. Equals
/// `TEMPORAL_SERVER_COMPAT` when no campaign is running. Read by the
/// conformance pin gate and the documentation generator; never advertised.
pub const TEMPORAL_SERVER_TARGET: &str = "1.32.0";    // F3
```

The tracked-ahead doc comment (`pinned.rs:11-15`) is rewritten: at `v1.63.5` the vendored
surface equals the API version Target_Release ships, so nothing is tracked ahead.

Two tests join the existing pin tests in `tokeira-build-info`:

- `proto_pin_matches_upstream_version_file` — reads `proto/UPSTREAM_VERSION` relative to
  `CARGO_MANIFEST_DIR` and asserts equality with `TEMPORAL_PROTO_VERSION`; skips
  (documented) when the file is absent, because the published crate carries no
  workspace (same posture as the existing schema-contract parity tests).
- `server_target_is_not_behind_claim` — parses both constants as semver and asserts
  `TARGET >= COMPAT`.

`build.rs` and `lib.rs` expose the target pin the way they expose the other two.

### 2. Conformance pin gate (`crates/tokeira-edge/src/conformance/pin.rs`)

The expected tag becomes `format!("v{TEMPORAL_SERVER_TARGET}")`. `TagMismatch` and
`BranchRejected` semantics are unchanged; the message names the target pin so an
operator sees which constant the fork must match.

### 3. Proto resync (`tools/proto-sync`, one atomic commit)

`cargo run -p proto-sync -- v1.63.5` wipes `proto/upstream/`, exports the module, writes
`proto/UPSTREAM_VERSION`, and regenerates `crates/tokeira-proto/src/generated/`.

**Tool gap (recorded, not fixed here).** The wipe removes two Tokeira-owned trees that
are not part of the `buf` module:

- `proto/upstream/temporal/server/api/adminservice/v1/service.proto` — Tokeira's
  minimal AdminService. Restored from `HEAD` unchanged.
- `proto/upstream/temporalproto/openapi/{README.md,openapiv2.swagger.json,openapiv3.yaml}`
  — refreshed by copying `openapi/openapiv2.json` and `openapi/openapiv3.yaml` from
  `temporalio/api` at tag `v1.63.5`, with the README's SHA-256 table updated.

After the restore, `cargo run -p proto-sync -- generate` regenerates the AdminService
bindings and the OpenAPI copies, and `-- check` must report no diff. The gap is raised
to the `proto-upstream-sync` owner as a follow-up (preserve non-module paths across a
sync); this campaign does not modify the tool.

The `buf` export also refreshed `proto/upstream/google/api/{annotations,http}.proto` to
the googleapis revision the module now depends on; this is accepted as part of the
export.

### 4. Edge (`crates/tokeira-edge`)

- **Deferred stubs.** `grpc/workflow_service.rs` gains one bracketed block per owning
  delta spec, each handler returning `Status::unimplemented` with the message
  `"<Rpc> is deferred to spec <name>"` and `debug!`-level logging only, following the
  existing blocks. Six handlers: `count_workers` (D2); `pause_activity_execution`,
  `unpause_activity_execution`, `reset_activity_execution`,
  `update_activity_execution_options` (D1); `poll_workflow_execution_time_skipping` (D7).
- **Capabilities.** `grpc/translate.rs` writes every new flag verbatim per the
  Contract Policy table (all `false`), and the new `NamespaceInfo.Limits.workflow_task_completion_size_limit_error`
  as `0`. The `SystemCapabilities` DTO in `translate/mod.rs` gains
  `server_scaled_provider_cloud_run: bool`; `NamespaceCapabilities` gains the eight
  new booleans; construction sites set them explicitly.
- **Type-path moves.** Every reference to `workflow::v1::TimeSkippingConfig` becomes
  `common::v1::TimeSkippingConfig`; keep today's `INVALID_ARGUMENT` rejection of
  behavioural requests and the execution-options mask validation. The removed `bound`
  check maps to `fast_forward_config.is_some()` or `max_session_skip_count != 0`.
  Empty start/signal configs remain accepted. D7 owns the `UNIMPLEMENTED` rejection of
  every non-nil config (`service/frontend/workflow_handler.go:713` and `errors.go:118`
  @ `v1.32.0`).
- **Deprecated fields.** `poller_group_infos` on the four poll/describe responses and
  `StartBatchOperationRequest.executions` are now `[deprecated = true]`; the edge keeps
  reading and writing them under `#[allow(deprecated)]` with a comment naming D2 as the
  migration owner, exactly as the v1.62 sync handled `worker_version`.
- **Enum values.** Generated enums gain values; any exhaustive `match` on
  `BatchOperationType`, `WorkflowTaskFailedCause`, `ActivityExecutionStatus`, or
  `StartChildWorkflowExecutionFailedCause` gains arms that preserve today's behaviour
  (unknown-on-request → today's rejection; never emitted on response until the owning
  delta spec).
- **Inventory.** `UNSUPPORTED_FIELDS.md` lists every dropped new request field with its
  delta spec; `crates/tokeira-proto/tests/fixtures/binding-inventory.json` is
  regenerated; `crates/tokeira-proto/src/public.rs` OpenAPI comments cite `v1.63.5`.

### 5. Feature matrix (`crates/tokeira-compatibility/src/matrix.rs`)

Each of the six RPCs is owned by exactly one entry with `FeatureState::Stubbed`, an
evidence reference naming the owning delta spec directory, and the Target_Release
source path from the Contract Policy table. Entry shape (new entries or extension of
an existing `Stubbed` entry) is the implementer's call; the invariants are
`every_rpc_is_owned_once` and `matrix_classifies_every_upstream_rpc`. The `FeatureOrigin`
enum is untouched until Phase 4, when `TemporalV1_32` (label `temporal-v1.32.0`) is
added and every entry's origin and evidence are re-verified.

### 6. Configuration denominator (`tools/temporal-config-audit`, `crates/tokeira-compatibility`)

```sh
go -C tools/temporal-config-audit run . -repo <reference-fork> -tag v1.32.0 \
  -output ../../crates/tokeira-compatibility/data/temporal-v1.32.0-settings.json
```

The classification ledger `temporal-v1.32.0-classification.json` is authored by
diffing key sets against the `v1.31.0` ledger: unchanged keys carry their disposition
forward with re-verified evidence anchors; added keys get a fresh disposition; removed
and renamed keys are recorded in the ledger's change notes; keys whose default flipped
record both defaults and the owning delta spec. `configuration.rs` includes the
`v1.32.0` files; the `v1.31.0` files are deleted. `tools/compatibility-docs` renders
`docs/conformance/v1.32.0/temporal-configuration.md` with a header stating it is the
`TEMPORAL_SERVER_TARGET` denominator while the claim is still `1.31.0`.
Use `cargo run -p compatibility-docs --locked -- write-temporal` to render only
this inventory, and `check-temporal` to verify it. The existing `write` and `check`
modes still cover all three artifacts; the scoped modes preserve the separately
maintained v1.31.0 operator reference and canonical configuration example.

### 7. Conformance branch (fork) and baseline

- `git switch -c tokeira/conformance-v1.32.0 v1.32.0` on the reference fork, then
  cherry-pick or re-apply the Harness_Shim and fork tooling from
  `tokeira/conformance-v1.31.0`.
- Port points known from the `tests/testcore` delta: `WithTimeout` removed;
  `overrideDynamicConfig` split into `…ForClusterLifetime` and `…ForTest`;
  `dedicatedClusterGuard`; new `clients.go`, `shared_cluster_t.go`,
  `history_task_recorder.go`; `task_queue_recorder.go` removed; shard-salt bumps.
- Toolchain pinned to `go 1.26.8` per Target_Release `go.mod`.
- Baseline: the run-all executor over the whole corpus against an unchanged
  `tokeirad` (this campaign's `main`), distilled per suite into
  `reference/FINDINGS-v1.32.0.md` with the row shape in § Data Models.

### 8. Delta spec placeholders

F1 creates `.kiro/specs/v132-<name>/.placeholder.md` for the seven delta specs so
every Deferred audit row names an existing directory (the precedent's Step 0). Each
placeholder states the owner, the scope line from Requirement 9, and the corpus
anchors. Full specs replace the placeholders one at a time.

### 9. Claim flip (Phase 4)

A single PR: `pinned.rs` (`COMPAT = "1.32.0"`, target unchanged), the
`Server-Compat-Bump:` trailer, the evidence table in the PR body, the
`docs/conformance/v1.32.0/` folder, the matrix origin and evidence refresh, the
digests, and every doc cite in Requirement 11.5–11.6. No behaviour change rides in it.

### 10. Local cluster discovery and search attribute removal

The operator can list the running cluster and remove custom search attributes
from a namespace. The two requests use the existing operator authorization
path. Their wire fields are defined in
`proto/upstream/temporal/api/operatorservice/v1/request_response.proto:27-35,86-114`.

#### ListClusters

The engine supplies the local identity and placement to the same catalog as
`GetClusterInfo`. The frontend copies the eight fields from the cluster record
(`temporal/fx.go:785-809` and `service/frontend/operator_handler.go:734-750 @ v1.32.0`).
For example, an embedded cluster named `north` with eight shards reports
`north` for both identities, eight shards and empty addresses.

| Field | Source in a single-cluster deployment |
| --- | --- |
| `cluster_name` | Configured infrastructure cluster name |
| `cluster_id` | The same name as in `GetClusterInfo`, since the database ID identifies a different resource |
| `address` | Concrete frontend gRPC address, empty for wildcard hosts or port zero |
| `http_address` | Empty because metrics and Nexus callbacks are separate services |
| `initial_failover_version` | 1, as in a v1.32.0 cluster without peers, which refuses zero (`common/cluster/metadata.go:508-511 @ v1.32.0`) |
| `history_shard_count` | Effective placement shard count |
| `is_connection_enabled` | True for the active local cluster |
| `is_replication_enabled` | False because there are no replication peers |

A nil request fails before defaulting. A nonpositive size selects 100
(`service/frontend/operator_handler.go:719-729`, `service/frontend/errors.go:18`
and `service/frontend/admin_handler.go:77 @ v1.32.0`). A malformed token has the
SQL decoder's status and message prefix (`common/persistence/sql/cluster_metadata.go:26-31`
and `common/persistence/sql/common.go:93-100 @ v1.32.0`).

**Pagination decision.** A full page returns a token denoting the position
after the local cluster. Consuming it ends the listing, even at size one.
The SQL store takes its cursor from the final row's name
(`common/persistence/sql/cluster_metadata.go:51-58 @ v1.32.0`). PostgreSQL selects
data, encoding and version, leaving the row name empty. An empty cursor selects
the first page again (`common/persistence/sql/sqlplugin/cluster_metadata.go:13-18`
and `common/persistence/sql/sqlplugin/postgresql/cluster_metadata.go:21-24,84-107 @ v1.32.0`).
Tokeira uses an explicit end position so clients following tokens always finish.

#### RemoveSearchAttributes

A supplied namespace passes length, authorization and state checks before the
handler runs. An omitted namespace reaches the SQL check after the list check
(`service/frontend/fx.go:294-305`, `common/rpc/interceptor/namespace_validator.go:111-137,207-217,303-314`,
`common/persistence/sql/metadata.go:94-104`, `service/frontend/operator_handler.go:329-374,431-441`
and `service/frontend/errors.go:18,38,51 @ v1.32.0`). The handler checks each name
against custom aliases first. A known non-alias fails the whole request. Unknown
names and duplicates require no further change
(`service/frontend/operator_handler.go:443-467`, `service/frontend/errors.go:87`,
`common/searchattribute/name_type_map.go:141-172` and
`common/searchattribute/sadefs/constants.go:125-143,170-190,253-261,352-365 @ v1.32.0`).

Workflow commands use the registered type even when a payload has no type
metadata. For example, an upsert of `"another string"` to a Text attribute
matches a query for `'another'`. List and Describe return the complete string
with type `Text`. The edge keeps the original payload until it can look up
the child's target namespace or the current namespace for an upsert or a
continue-as-new command
(`service/history/api/respondworkflowtaskcompleted/workflow_task_completed_handler.go:1051-1075,1160-1191,1326-1348`,
`common/searchattribute/validator.go:155` and
`tests/advanced_visibility_test.go:1647-1655 @ v1.32.0`).

**Stored value decision.** A value belongs to its namespace and name. Removing
`Paid` and adding `Archived` cannot expose a payment flag as an archive flag.
Temporal SQL allocates the first free field of a matching type, clears its
alias on removal and maps stored fields to current aliases on reads
(`service/frontend/operator_handler.go:273-319,443-467,532-543`,
`service/frontend/namespace_handler.go:989-1009`,
`common/persistence/visibility/store/sql/visibility_store.go:787-827,881-924`,
`common/persistence/visibility/visibility_manager_impl.go:479-500` and
`common/searchattribute/mapper.go:153-182,200-222 @ v1.32.0`). If all three Boolean
fields are occupied and one is freed, the next Boolean name receives that field.
Tokeira uses a stable identifier for each namespace and name so that a
new name cannot disclose another name's data. It has no pool of fields to reuse.

The engine removes the requested registry keys together before updating the
in-memory catalog. DSQL uses the unique namespace and name index.
A namespace listing reads that index so that every frontend sees committed
removals, even when another frontend handled the request.

**Visibility writes and reads.** Every visibility write decodes the value
using the current definition. For example, a schedule action, a standalone
activity or a stored workflow can supply `"nightly report"` as a Keyword.
With `Report` registered as Text, the index contains the token `nightly` and
List returns the whole string as Text. Both stores use the same conversion.
A run's status and close time advance even if one attribute cannot be
indexed. If `Score` changes from Double to Int, a stored 3.0 becomes Int 3.
A stored 3.5 disappears from the index and List. History and run state keep
the original values.

**Decisions for typed visibility images.** Temporal decodes the original JSON
as an int64 (`common/searchattribute/sadefs/encode_value.go:59-60,110-119
@ v1.32.0`). Tokeira stores the decoded number, so JSON `3` and `3.0` have
the same Double representation. At projection only, both qualify as Int if
the number is integral and in the range from −2⁶³ inclusive to 2⁶³ exclusive.
Admission checks the original JSON and refuses `3.0` for Int.

Temporal returns a decode error before filtering nils
(`common/searchattribute/encode.go:91-100` and
`common/persistence/visibility/store/sql/visibility_store.go:800-826 @ v1.32.0`).
Each Tokeira transition supplies the complete typed image. Retrying an
incompatible value on every write would keep a closed run visible as open.
Both stores warn and omit only that value from List and the index. If the
run closes with `Score` equal to 3.5 under an Int definition, restoring the
Double definition cannot bring the value back into that closed row. There
is no later transition to publish it. Registry and storage errors still
fail the write.

**Empty keyword lists.** An exact `[]` clears a workflow key. The edge
checks the original bytes before decoding, so `[[]]` and `[ ]` each supply
a present empty KeywordList (`common/payload/payload.go:15-17,66-81,90-110`
and `common/searchattribute/sadefs/encode_value.go:65-66,110-129 @ v1.32.0`).
The SQL store removes nil values and re-encodes registered lists on read
(`common/persistence/visibility/store/sql/visibility_store.go:800-827,895-924`
and `common/persistence/sql/sqlplugin/postgresql/visibility.go:192-206 @ v1.32.0`).
Both stores return `Tags = []` in List for `Tags = [[]]`. DSQL keeps a cell
with no keyword so `Tags IS NOT NULL` matches and `Tags = ''` does not.

**Preserving a set through a read.** A client can send a returned workflow
attribute back without deleting it. For example, starting with `Tags = [[]]`
returns `Tags = [ ]` in Describe and the started event. Temporal retains the
original payload in these maps. Tokeira uses the key and its empty typed list
as the presence marker. The stored map has no field for JSON spelling.
Writing `[ ]` is the shortest way to preserve the empty list on another
write without changing durable history, snapshots or run state. List remains
a view of the decoded values.

| Surface | Present empty list | Exact `[]` |
| --- | --- | --- |
| Workflow description | Keep the key | Omit the key and retain the map |
| Workflow start, child initiation and continue-as-new events | Keep the key | Omit the key and omit the map if empty |
| Upsert event | Record a set | Record a clear |
| Child and successor starts | Use the command's list | Omit the key |
| Schedule description | Keep the key | Omit the key from the schedule and retain the clear in the authored action |

Start and continue-as-new events filter nil payloads. The child starts from
the initiation attributes. A workflow-requested successor uses the command
map, so omitting it does not copy the old run's keys
(`service/history/historybuilder/event_factory.go:71-74,495-499,869-873`,
`service/history/transfer_queue_active_task_executor.go:1708-1716` and
`service/history/workflow/mutable_state_impl.go:2738-2753,3102-3107 @ v1.32.0`).

An upsert event carries the command before merging. Temporal retains the
original clear payload. Tokeira stores a single clear operation for all nil
spellings and emits JSON `null` for it. This preserves the effect on replay
without adding a payload to each stored clear. Describe clones the resulting
map even when empty
(`service/history/historybuilder/event_factory.go:723-734`,
`service/history/workflow/mutable_state_impl.go:5257-5263,7596-7603` and
`service/history/api/describeworkflow/api.go:239-259 @ v1.32.0`).

The schedule's own attributes go through workflow start filtering.
The action remains a request until it fires. The in-memory action keeps
explicit clears separately so Describe can return them without setting
those keys on the scheduled run
(`service/frontend/workflow_handler.go:3666-3696,4556-4586` and
`service/worker/scheduler/workflow.go:1158-1162,1527,1586-1599 @ v1.32.0`).
DescribeSchedule fills in missing types on the action, including clears.
For example, a registered KeywordList sent as `Tags = []` with only
`encoding=json/plain` returns with `type=KeywordList` and the same `[]` data
(`service/frontend/workflow_handler.go:4510-4514,4573-4586,4612-4617` and
`common/searchattribute/search_attirbute.go:31-43 @ v1.32.0`).

If a definition is absent when an image arrives, the stored variant supplies
the type even before first registration, just as payload metadata can supply
a missing type (`common/searchattribute/encode.go:66-97` and
`common/searchattribute/sadefs/encode_value.go:45-50 @ v1.32.0`). The name
stays private until registered. List joins the current image
to the active definition by namespace, attribute ID and type in one snapshot.
Presence, comparison and aggregation use that same type. Restoring a matching
definition exposes retained cells. Registering `Report` as Text after removing
its Keyword definition leaves Keyword cells hidden. The next visibility write
for that execution indexes the string as Text.

**Describe.** Workflow Describe applies the type map before aliasing
(`service/frontend/workflow_handler.go:3320-3333`,
`common/searchattribute/search_attirbute.go:31-43` and
`common/searchattribute/mapper.go:153-175 @ v1.32.0`). Tokeira reads the
namespace definitions once for all custom names, omits missing mappings
and uses the registered type for metadata inferred from stored values.
The payload data and history stay intact. A workflow can therefore describe
`Report` as Text before the next visibility write. Standalone activity Describe
returns the original payload from the component
(`chasm/lib/activity/activity.go:199-203,1837-1839,1874` and
`chasm/visibility.go:236-242 @ v1.32.0`).

An undefined name such as `Paid` produces `INVALID_ARGUMENT` with
`invalid query: invalid search attribute: Paid`
(`common/persistence/visibility/store/query/resolve.go:51-84` and
`common/persistence/visibility/store/query/errors.go:18-35 @ v1.32.0`).

#### Search attribute admission

A worker sending `"many"` for an Int called `Score` fails its workflow task.
An upsert returns `INVALID_ARGUMENT` with
`BadSearchAttributes: invalid value for search attribute Score of type Int: many`.
The edge keeps the original map through namespace resolution. Mapping includes
nil-valued keys and precedes validation. The validator checks the key count,
reserved names and values before payload sizes
(`common/searchattribute/mapper.go:186-215`,
`common/namespace/namespace.go:365-370`,
`common/searchattribute/validator.go:79-170,237-255 @ v1.32.0`).

| Request | Validation and outcome |
| --- | --- |
| Upsert | Require the search attributes message and at least one indexed field. A nil value clears its key. |
| Start child | Resolve the child namespace, map names and check the namespace ID. Check required names, byte limits, timeouts, retry policy and cron before search attribute values and priority. |
| Continue as new | Check remaining buffered events, mapping, effective workflow type, effective queue, timeouts, retry policy and search attribute values in order. |
| Create a schedule | Compile the spec and check the action including its attributes. Add the scheduler division to the schedule's map before checking it. |
| Update a schedule | Check the action including its attributes, compile the spec, then check the schedule's own map before payload size and memo. An omitted map preserves the attributes and a present empty map clears them. |
| Start standalone activity | Validate the original payload before the size checks. Refuse the request without starting an activity. |

Mapping failures use the namespace error directly. The command handler adds
context to validation errors and the workflow task failure supplies the RPC
message (`service/history/api/command_attr_validator.go:350-367,402-453,483-531`,
`service/history/api/respondworkflowtaskcompleted/workflow_task_completed_handler.go:1047-1078,1156-1200,1320-1359,1555-1570,1614-1620`
and `service/history/api/respondworkflowtaskcompleted/api.go:486-512,776-780 @ v1.32.0`).
Schedule and activity requests return the first validation error without
storing the action. For example, with cron string `bogus` and an invalid
action attribute, create reports `Invalid schedule spec: CronString does not have 5-7 fields`
and update reports the attribute error
(`service/frontend/workflow_handler.go:3649-3669,3851-3871,3929-3978,4643-4696,6924-6943`,
`service/worker/scheduler/calendar.go:273-295`,
`chasm/lib/workflow/validator.go:141-146` and
`chasm/lib/activity/validator.go:297-319 @ v1.32.0`).

A schedule uses the registered type even if the payload lacks type metadata.
For example, Describe returns a registered Text value as Text. Workflow-backed
creation includes `TemporalNamespaceDivision` set to `TemporalScheduler` in
the count and encoded size. Both reads omit empty search attributes after
filtering. Only `DescribeSchedule` omits an empty memo. `ListSchedules`
keeps it on each entry, as specified in
[the schedule transport design](../edge-schedule-transport/design.md#proto-translation)
(`service/frontend/workflow_handler.go:3641-3655,3895-3902,4417-4426,4556-4568,4664-4680,5117,5128-5131,5219-5237,6962-6994`,
`service/worker/scheduler/fx.go:27`, `chasm/lib/workflow/validator.go:126-146`
and `common/searchattribute/validator.go:79-113,155-170,203-232 @ v1.32.0`).

An upsert needs at least one field. If the command omits its attributes,
the task failure names `UpsertWorkflowSearchAttributesCommandAttributes`.
An absent map reports
`BadSearchAttributes: SearchAttributes is not set on UpsertWorkflowSearchAttributesCommand.`
An empty map names `IndexedFields` instead. Each error fails the task at
the upsert's position in the completion and leaves history free of upsert events
(`service/history/api/command_attr_validator.go:355-367` and
`service/history/api/respondworkflowtaskcompleted/workflow_task_completed_handler.go:1328-1359 @ v1.32.0`).

A child needs an ID and a type. The edge checks their presence in that order,
then checks the resolved namespace, ID and type against the 1,000-byte limit.
For example, 501 copies of `é` take 1,002 bytes. Cron must parse and have a
next occurrence. A bad expression returns `invalid CronSchedule.` inside
the child failure with the workflow ID, type and effective namespace
(`service/history/api/command_attr_validator.go:467-535`,
`common/dynamicconfig/constants.go:494-499` and `common/backoff/cron.go:15-28 @ v1.32.0`).

The edge retains timing errors from the wire until name mapping succeeds.
A missing mapping therefore wins over a negative timeout. Continue-as-new
checks the effective workflow type before the queue. The runtime uses the
current run's immutable type when the command omits it or supplies an empty
name. The shared ID limit counts UTF-8 bytes. For example, 500 copies of
`é` followed by `x` fail with `BadContinueAsNewAttributes` and
`WorkflowType on ContinueAsNewWorkflowExecutionCommand exceeds length limit.`
followed by `WorkflowType=`, the full name and ` Length=1001 Limit=1000`.
This refusal carries no queue text. The lane checks the close for buffered
events and skips the requested queue on either a mapping or a type failure
(`service/history/api/respondworkflowtaskcompleted/workflow_task_completed_handler.go:1047-1078`,
`service/history/api/command_attr_validator.go:397-421` and
`common/dynamicconfig/constants.go:494-498 @ v1.32.0`).

The queue takes precedence over timeouts. For example, a workflow on a normal queue
that requests `temporal-sys-per-ns-private` and a run timeout of −1 second
gets the queue error (`service/history/api/command_attr_validator.go:418-433`,
`common/tqid/task_queue_validator.go:74-85` and
`common/primitives/task_queues.go:57-72 @ v1.32.0`).

Child starts and continue-as-new validate the retry policy after applying
defaults and before decoding search attribute values. A single allowed attempt
disables retries and skips policy validation. Otherwise a negative backoff
coefficient or attempt limit fails the task. The default maximum interval
is 100 times the initial interval in signed 64-bit nanoseconds. For example,
an initial interval of 100,000,000 seconds makes the default maximum wrap
to a negative duration and fails validation. A child reports
`BadStartChildExecutionAttributes` and a successor reports
`BadContinueAsNewAttributes` with the effective workflow type and queue
(`service/history/api/command_attr_validator.go:397-453,509-531,570-582`
and `common/retrypolicy/retry_policy.go:76-140 @ v1.32.0`).

An invalid child priority fails the workflow task after the search attribute
values pass. A priority key of −1 records
`BadStartChildExecutionAttributes: priority key can't be negative`.
If a registered Int also contains text, the task records `BadSearchAttributes`
instead (`service/history/api/command_attr_validator.go:529-535`,
`common/priorities/priority_util.go:15-17,51-62` and
`service/history/api/respondworkflowtaskcompleted/workflow_task_completed_handler.go:1555-1570 @ v1.32.0`).

A deferred continue-as-new refusal travels with the runtime's successor plan.
The lane applies the original close up to the failing check. A buffered signal
produces `UnhandledCommand` and the retry sees the mapping error. An earlier
timer cancellation can consume the last buffered event. Pending updates alone
do not block the close (`service/history/api/respondworkflowtaskcompleted/api.go:374-382`
and `service/history/api/respondworkflowtaskcompleted/workflow_task_completed_handler.go:934-944,1047-1060 @ v1.32.0`).
The tentative close supplies inherited names. The runtime discards the
transition before either run commits and follows normal task failure handling.

#### Commands targeting another namespace

A workflow can start a child, signal a workflow or request cancellation
in its own namespace. For example, a worker in `orders` can name `orders`
or leave the destination empty. A different name that resolves to the same
ID passes too. Tokeira has one cluster, so global namespaces and replication
are outside this contract.

The edge uses the same value of `system.enableCrossNamespaceCommands` for
target authorization and command validation throughout a completion. Its
default is false. Only the conformance registry can enable it. When enabled,
the edge authorizes each distinct destination and API pair first and
allows commands between registered local namespaces
(`common/authorization/interceptor.go:351-416`,
`common/dynamicconfig/constants.go:144-148` and
`service/history/api/command_attr_validator.go:585-614 @ v1.32.0`).

The edge resolves each destination at its command's position. Lookup errors
go directly to the caller. With the switch off, unequal IDs fail the task
with the command's cause and `cross namespace commands are not allowed`.
For example, a signal to `shipping` returns `INVALID_ARGUMENT` with
`BadSignalWorkflowExecutionAttributes: cross namespace commands are not allowed`
even with a malformed run ID. The first failed attempt records that message
and discards the completion, including earlier commands.

| Command | Check before comparing IDs | Failure prefix |
| --- | --- | --- |
| Start a child | Map search attribute names in the destination | `BadStartChildExecutionAttributes` |
| Signal an external workflow | Require the execution message | `BadSignalWorkflowExecutionAttributes` |
| Request external cancellation | Require the command attributes | `BadRequestCancelExternalWorkflowExecutionAttributes` |

A child with an unmapped attribute fails with `BadSearchAttributes`.
The worker's command retains the target name even when the signal omits
its execution or the run ID cannot be parsed. This lets authorization and
lookup run first. All three commands check the target workflow ID after the
namespace check. Signals and cancellations require a workflow ID, check the
namespace and workflow ID byte lengths in that order, then validate the run
ID. For example, an empty workflow ID and run ID `bad` report
`WorkflowId is not set` with `RunId=bad`. Errors preserve the run ID exactly
as sent, including the case of a valid UUID
(`service/history/api/command_attr_validator.go:263-295,308-345,467-505`,
`service/history/api/respondworkflowtaskcompleted/workflow_task_completed_handler.go:173-185,978-1006,1156-1201,1267-1295,1555-1570,1614-1620`
and `service/history/api/respondworkflowtaskcompleted/api.go:486-512,776-780 @ v1.32.0`).

#### Scheduled activity admission

An activity ID can supply both fairness fields. For example,
`x-temporal-internal-fairness-key[orders:2.5]send` sets key `orders` and
weight 2.5, preserving the entire ID and the numeric priority key. The
edge reads only an exact prefix at the start, takes the text up to the
first `]` and splits it at the first `:`. The key can be empty. The
whole weight must parse with Go's `strconv.ParseFloat` at 32 bits. Decimal
and hexadecimal values, digit separators, unsigned NaN and signed or
unsigned infinities follow that parser. An overflow or malformed hint
leaves the original priority untouched, including when absent. A valid
hint creates a priority if needed before validation. The scheduled event
carries the resulting priority
(`service/history/api/respondworkflowtaskcompleted/workflow_task_completed_handler.go:474-501`
and `service/history/historybuilder/event_factory.go:238-249 @ v1.32.0`,
`internal/strconv/atof.go:37-67,171-305,563-576,692-704` and
`internal/strconv/atoi.go:251-296` in Go 1.26.8).

An invalid activity priority fails the workflow task at the scheduling
command's position. For example, a key of −1 gives
`BadScheduleActivityAttributes: invalid priorities: priority key can't be negative`.
The edge keeps the failure with the command. Only a well-formed queue
reaches the check against the current run's queue. A name over 1,000 bytes
fails the length check even if it starts with `temporal-sys-per-ns-`. The
same limit applies to a sticky queue's normal name
(`common/tqid/task_queue_validator.go:74-85,106-117,136-145` and
`common/primitives/task_queues.go:57-71 @ v1.32.0`). Tokeira keeps this
API limit constant across deployments
(`common/dynamicconfig/constants.go:494-499 @ v1.32.0`).
Every schedule requires a queue and a nonempty queue name. The edge
checks the activity ID and type for presence, validates the defaulted retry
policy once, then checks the ID and type against the same 1,000-byte limit.
For example, a missing ID and a negative attempt limit give
`activityId is not set`. With a 1,001-byte ID the attempt limit wins.
A missing type gives `activityType is not set`. A 1,001-byte type with a
valid policy gives `activityType exceeds length limit. Length=1001 Limit=1000`
even with a negative timeout. Priority comes next and timeouts follow it
(`service/history/api/command_attr_validator.go:81-129`,
`chasm/lib/activity/validator.go:65-77,101-128` and
`common/tqid/task_queue_validator.go:74-117 @ v1.32.0`).

| First invalid priority field | Reason after `invalid priorities: ` |
| --- | --- |
| Negative priority key | `priority key can't be negative` |
| Fairness key longer than 64 UTF-8 bytes | `fairness key length exceeds limit` |
| Negative fairness weight | `must be greater than zero` |

Zero weight passes. On the first attempt, the server discards the completion,
records the cause and full message in `WorkflowTaskFailed` and returns the
same message with `INVALID_ARGUMENT`. A repeated failure on a later attempt
returns the error without another failure event
(`common/priorities/priority_util.go:10-17,51-62`,
`service/history/api/respondworkflowtaskcompleted/workflow_task_completed_handler.go:173-185,490-501,1555-1586,1614-1620`
and `service/history/api/respondworkflowtaskcompleted/api.go:486-520,776-780,1123-1141 @ v1.32.0`).

#### Reported workflow task problems

Describe and visibility use the same two keywords. For example, five
start-to-close timeouts give `category=WorkflowTaskTimedOut` and
`cause=WorkflowTaskTimedOutCauseStartToClose`. A failed task gives
`category=WorkflowTaskFailed` and `cause=WorkflowTaskFailedCause` followed
by the API cause name or the decimal value of an unknown cause
(`service/history/workflow/mutable_state_impl.go:7002-7046 @ v1.32.0`,
`enums/v1/failed_cause.pb.go:205-298` and `enums/v1/workflow.pb.go:731`
in go.temporal.io/api v1.63.5).

The namespace threshold defaults to five. A positive value enables
reporting and clearing. The conformance harness supplies the same threshold
to both readers. A sticky failure and a schedule-to-start timeout do not
increment the counter. Transient failures count but preserve the most
recent non-transient cause. Signals leave the report intact. The next
successful workflow task clears it
(`common/dynamicconfig/constants.go:368-373`,
`service/history/workflow/workflow_task_state_machine.go:256-264,873-878,930-952,1003-1019,1048-1093`
and `service/history/workflow/mutable_state_impl.go:7049-7066 @ v1.32.0`).

Production uses the default threshold. The conformance harness reads its
override on Describe and when building each visibility image so a test
can change the threshold mid-run without storing test policy in run state
(`.kiro/specs/conformance-config-override/`). For example, a zero override
hides the pair on Describe and in the next image. In Temporal, zero
prevents adding or clearing a pair, so a previously published pair stays
in place (`service/history/workflow/workflow_task_state_machine.go:873-878,1088-1093 @ v1.32.0`).

The projection reads the committed counter even when a retry adds no
history event. Each visibility image contains the current pair only while
the run reports a problem. A termination can fail a started task and keeps
any resulting report. A reset uses the rebuilt run's task state and its
reset failure. Continue-as-new follows a successful task and starts a
separate run with the command's attributes. No derived pair enters the
attributes inherited by another run
(`service/history/workflow/util.go:98-124`,
`service/history/ndc/workflow_resetter.go:301-317,341-350,587-630,698-710` and
`service/history/workflow/mutable_state_impl.go:2738-2752 @ v1.32.0`).

Both stores index the predefined KeywordList. For example, a single run
matching both entries of an `IN` list counts once. A missing pair matches
`IS NULL`, and a present pair matches `IS NOT NULL`. Count rejects
`GROUP BY TemporalReportedProblems`
(`common/searchattribute/sadefs/constants.go:165`,
`common/persistence/visibility/store/query/converter.go:84-91,117-122,292-304,420-424,467-481`
and `common/persistence/sql/sqlplugin/postgresql/query_converter.go:54-81,212-232 @ v1.32.0`).

#### Callback URL validation

The edge parses a callback URL before checking the scheme or address.
For example, `ftp://[` gives
`invalid callback url: parse "ftp://[": missing ']' in host`.
The length check comes first. Only the exact reserved URLs bypass parsing.
An unsupported scheme gives `invalid url: unknown scheme: <url>`, and
HTTP or HTTPS without a host gives `invalid url: missing host`. Rules see
the decoded host with its port and without user information. Delivery
keeps the input URL
(`chasm/lib/callback/validator.go:49-63` and
`chasm/lib/callback/config.go:100-149 @ v1.32.0`).

Go quotes the URL up to the fragment delimiter on a base parse failure and
the entire input on a fragment failure. A space in a host is invalid.
A path space displays as `%20`. A control byte before the fragment is
invalid, while the fragment escapes it. The raw query and opaque part
allow literal percent signs. Invalid escapes elsewhere quote up to three
input bytes. A bracketed host requires IPv6 and reports the address
parser's reason. HTTP and HTTPS ports accept any number of decimal digits,
including zero digits (`net/url/url.go:40,67-76,106-151,369-412,432-639,687-723,750-775,816-864`
and `net/netip/netip.go:114-190,205-341` in Go 1.26.8).

## Data Models

### Pins

| Constant | Contract source | F1 | F3 | Phase 4 |
|---|---|---|---|---|
| `TEMPORAL_PROTO_VERSION` | `proto/UPSTREAM_VERSION` | `"v1.63.5"` | — | — |
| `TEMPORAL_SERVER_TARGET` | integration-seat decision | — | `"1.32.0"` | `"1.32.0"` |
| `TEMPORAL_SERVER_COMPAT` | conformance evidence | `"1.31.0"` | `"1.31.0"` | `"1.32.0"` |

### `reference/FINDINGS-v1.32.0.md` row

| Suite | 1.31.0 Ledger state | v1.32.0 baseline (pass / fail / skip / unfinished) | Classification | Owner |
|---|---|---|---|---|

`Classification` is one of `unchanged-clean`, `regression`, `new-suite`,
`out-of-surface`, `expected-until-flip`; `Owner` is a delta spec name or
`registry-skip` with the cited reason.
`expected-until-flip` identifies a successor that fails only because the advertised
compatibility claim has not flipped and must be re-verified at Phase 4.

### Denominator files

The source format and active-key exactness contract remain those of
`configuration-policy` (`design.md` there, § Data Models). Classifications add optional
`added_in`, `removed_in`, `renamed_from` (a list, for consolidations),
`default_changed_from`, and `change_notes`. Changed defaults retain both source
expressions, explain effective values, and name the owning delta spec in `owner`.

Removed classifications live in a separate `removed_settings` collection, never in
the active denominator or disposition counts. Each requires `removed_in`, migration
notes, and historical evidence. Renames refer to these retirement records. The verifier
rejects active/retired overlap and validates every conformance-registry entry against
its active or explicitly retired classification. This preserves a strict cross-check
while behavior migrations remain owned by their delta specs: Tokeira still consults
`component.callbacks.allowedAddresses` (Nexus) and
`history.versionReactivationSignalCacheTTL` (worker deployments), although neither is
declared at `v1.32.0`. The latter has no TTL alias: target deduplication tracks the
highest signaled revision (`service/worker/workerdeployment/client.go:2054 @ v1.32.0`).

The complete extraction contains 683 settings (627 in `constants.go`, 56 elsewhere),
compared with 613 at `v1.31.0`: 84 added keys, 14 removed keys, and 12 changed default
expressions. The exact removed callback-URL toggle is
`component.nexusoperations.useSystemCallbackURL`. Source-expression changes include
activity long polling from 20 to 60 seconds and an unchanged one-second buffer
(`chasm/lib/activity/config.go` and `common/constants.go @ v1.32.0`).

### Placeholder spec file

`.kiro/specs/v132-<name>/.placeholder.md` — owner line, scope line, corpus anchors,
"replaced by the full spec" sentence.

## Surface_Audit (Req 2)

Every proto-level delta between the vendored `v1.62.11` tree and the `v1.63.5` export.
`Added In` is the API tag from the upstream release notes where it is unambiguous.
Classification meanings follow `temporal-api-v1.62-sync`. Target Spec names the delta
spec that owns the behaviour; a `—` means no follow-up is needed.

`Deferred` assigns the implementation to the named spec. For example,
`v132-worker-deployments` supplies `compute_status` on version summaries.
The [conformance ledger](../../../docs/readiness/conformance.md#worker-deployments-checkpoint)
records the served field and the validation policy.

### New RPCs on `WorkflowService`

| Kind | Qualified Name | Added In | Classification | Disposition | Target Spec |
|---|---|---|---|---|---|
| RPC | `WorkflowService.CountWorkers` | v1.62.14 | Deferred | Stub naming D2; Target_Release counts heartbeat-backed workers via matching (`workflow_handler.go:7416 @ v1.32.0`) | `v132-batch-operations-and-workers` |
| RPC | `WorkflowService.PauseActivityExecution` | v1.62.12 | Deferred | Stub naming D1; Target_Release serves embedded activities by `workflow_id` and gates the standalone path (`chasm/lib/activity/frontend.go:450-480 @ v1.32.0`) | `v132-standalone-activities` |
| RPC | `WorkflowService.UnpauseActivityExecution` | v1.62.12 | Deferred | Stub naming D1 (`frontend.go:486-510`) | `v132-standalone-activities` |
| RPC | `WorkflowService.ResetActivityExecution` | v1.62.12 | Deferred | Stub naming D1 (`frontend.go:516-540`) | `v132-standalone-activities` |
| RPC | `WorkflowService.UpdateActivityExecutionOptions` | v1.62.12 | Deferred | Stub naming D1 (`frontend.go:546-570`) | `v132-standalone-activities` |
| RPC | `WorkflowService.PollWorkflowExecutionTimeSkipping` | v1.63.5 | Deferred | Stub naming D7; Target_Release returns `errWorkflowTimeSkippingNotEnabled` after execution validation (`workflow_handler.go:7608-7625 @ v1.32.0`) | `v132-gated-surfaces` |

`OperatorService` is unchanged (12 RPCs). The deprecated `PauseActivity`,
`UnpauseActivity`, `ResetActivity`, `UpdateActivityOptions` remain served at
Target_Release and by Tokeira.

### New packages and files

| Kind | Qualified Name | Added In | Classification | Disposition | Target Spec |
|---|---|---|---|---|---|
| Package | `nexusannotations.v1` (`nexusannotations/v1/options.proto`, top-level path) | v1.62.13 | Ignore | Descriptor extensions `ServiceOptions` (8233) / `OperationOptions` (8234) on system Nexus services; compile only, no code consumes | — |
| File | `temporal.api.enums.v1.FastForwardPollingResult` (`enums/v1/time_skipping.proto`) | v1.63.5 | Deferred | Values 0–3; consumed only by `PollWorkflowExecutionTimeSkippingResponse` | `v132-gated-surfaces` |
| Message | `temporal.api.sdk.v1.ExternalStorageReference` (`sdk/v1/external_storage.proto`) | v1.62.12 | Deferred | `driver_name`, `claim_data`; no Tokeira consumer; payload external storage is out of surface | `v132-gated-surfaces` |
| Message | `temporal.api.sdk.v1.EventGroupMarker` (`sdk/v1/event_group_marker.proto`) | v1.62.14 | Deferred | `label` / `inbound_event` / `inbound_update` oneof; carried on commands and history events (below) | `v132-gated-surfaces` |

### Capability fields

| Kind | Qualified Name | Added In | Classification | Disposition | Target Spec |
|---|---|---|---|---|---|
| Field | `NamespaceInfo.Capabilities.worker_commands` (10) | v1.62.12 | Capability | Advertise `false` (`frontend.WorkerCommandsEnabled` default `false`) | `v132-gated-surfaces` |
| Field | `NamespaceInfo.Capabilities.standalone_nexus_operation` (11) | v1.62.12 | Capability | Advertise `false` (`nexusoperation.enableStandalone` default `false`) | `v132-nexus` |
| Field | `NamespaceInfo.Capabilities.workflow_update_callbacks` (12) | v1.62.13 | Capability | Advertise `false` (`history.enableUpdateCallbacks` default `false`) | `v132-lifecycle-fidelity` |
| Field | `NamespaceInfo.Capabilities.poller_autoscaling_auto_enroll` (13) | v1.63.0 | Capability | Advertise `false` (`frontend.pollerAutoscalingAutoEnroll` default `false`) | `v132-batch-operations-and-workers` |
| Field | `NamespaceInfo.Capabilities.workflow_task_completion_pagination` (14) | v1.63.2 | Capability | Advertise `false` (`history.enableWorkflowTaskCompletionPagination` default `false`) | `v132-gated-surfaces` |
| Field | `NamespaceInfo.Capabilities.standalone_activity_start_delay` (15) | v1.63.4 | Capability | Advertise `false` until D1 implements start delay (Target_Release stock `true`) | `v132-standalone-activities` |
| Field | `NamespaceInfo.Capabilities.standalone_activity_batch_operations` (16) | v1.63.4 | Capability | Advertise `false` (`frontend.enableBatchOperationsForStandaloneActivities` default `false`) | `v132-standalone-activities` |
| Field | `NamespaceInfo.Capabilities.standalone_activity_operator_commands` (17) | v1.63.4 | Capability | Advertise `false` (`history.enableStandaloneActivityOperatorCommands` default `false`) | `v132-standalone-activities` |
| Field | `NamespaceInfo.Limits.workflow_task_completion_size_limit_error` (3) | v1.63.5 | Capability | Emit `0` until `v132-gated-surfaces` lands; then `41943040`, the `history.workflowTaskCompletionBufferSizeLimit` default, advertised whether or not pagination is on (`namespace_handler.go:921 @ v1.32.0`) | `v132-gated-surfaces` |
| Field | `GetSystemInfoResponse.Capabilities.server_scaled_provider_cloud_run` (13) | v1.63.2 | Capability | Advertise `false` | `v132-worker-deployments` |

### Re-typed and deprecated shapes

| Kind | Qualified Name | Added In | Classification | Disposition | Target Spec |
|---|---|---|---|---|---|
| Message | `temporal.api.common.v1.TimeSkippingConfig` (moved from `workflow.v1`; `enabled` 1, `fast_forward_config` 2, `disable_propagation` moved 2 → 3, `max_session_skip_count` 4; `max_skipped_duration`, `max_elapsed_duration`, `max_target_time` removed) | v1.63.0 | No-op | Keeps today's `INVALID_ARGUMENT` rejection of behavioural requests (`enabled`, `disable_propagation`, present `fast_forward_config`, nonzero `max_session_skip_count`); empty start/signal configs remain accepted, execution-options masks remain rejected; D7 owns the stock rejection | `v132-gated-surfaces` |
| Message | `temporal.api.common.v1.FastForwardConfig` (`id`, `duration`) | v1.63.0 | Deferred | Nested in `TimeSkippingConfig` | `v132-gated-surfaces` |
| Message | `temporal.api.common.v1.TimeSkippingStatePropagation` (`initial_skipped_duration`, `fast_forward_target_time`, `initial_skip_count`) | v1.63.0 | Deferred | History and child-start carriers below | `v132-gated-surfaces` |
| Message | `temporal.api.common.v1.TimeSkippingInfo` / `TimeSkippingFastForwardInfo` | v1.63.5 | Deferred | Carried on `WorkflowExecutionExtendedInfo.time_skipping_info` (9); emit default | `v132-gated-surfaces` |
| Enum | `BatchOperationType` 1–6 `[deprecated]`; 13–18 `*_WORKFLOW`; 10–12 `*_ACTIVITY` | v1.63.4 | Deferred | Edge keeps today's values on responses and today's acceptance on requests; D2 migrates per `1.32.0` (release-note compatibility note) | `v132-batch-operations-and-workers` |
| Field | `StartBatchOperationRequest.executions` (5) `[deprecated]` → `target_executions` (22, `common.Execution`) | v1.63.4 | Deferred | Read the deprecated field under `#[allow(deprecated)]`; a request carrying only `target_executions` is refused as missing a selector until `v132-batch-operations-and-workers` lands | `v132-batch-operations-and-workers` |
| Message | `temporal.api.common.v1.Execution` (`type`, `business_id`, `run_id`) + enum `ExecutionType` | v1.63.4 | Deferred | Batch target addressing across workflows and activities | `v132-batch-operations-and-workers` |
| Field | `DescribeNamespaceResponse.poller_group_infos` (7), `PollWorkflowTaskQueueResponse.poller_group_infos` (18), `PollActivityTaskQueueResponse.poller_group_infos` (21), `PollNexusTaskQueueResponse.poller_group_infos` (5) `[deprecated]` | v1.63.2 | No-op | The namespace field is added already deprecated; the three poll fields become deprecated. Emit empty lists under `#[allow(deprecated)]` | `v132-batch-operations-and-workers` |
| Message | `temporal.api.taskqueue.v1.PollerGroupsInfo` (`version`, `poller_groups`) on `DescribeNamespaceResponse` (8), `PollWorkflowTaskQueueResponse` (19), `PollActivityTaskQueueResponse` (22), `PollNexusTaskQueueResponse` (6) | v1.63.2 | Deferred | Emit default | `v132-batch-operations-and-workers` |
| Field | `WorkflowExecutionTimeSkippingTransitionedEventAttributes.disabled_after_bound` (2) → `disabled_after_fast_forward` (2) | v1.63.0 | No-op | Rename of a field the edge never emits | `v132-gated-surfaces` |

### Wire-through field additions on request messages (dropped at the edge until owned)

| Kind | Qualified Name | Added In | Classification | Disposition | Target Spec |
|---|---|---|---|---|---|
| Field | `DescribeNamespaceRequest.weak_consistency` (3) | v1.62.12 | Deferred | No read-path branch; dropped | `v132-lifecycle-fidelity` |
| Field | `ListWorkersRequest.include_system_workers` (5), `CountWorkersRequest.*` | v1.62.12 / v1.62.14 | Deferred | System-worker exclusion is D2's behaviour | `v132-batch-operations-and-workers` |
| Field | `DescribeActivityExecutionRequest.include_heartbeat_details` (7), `.include_last_failure` (8) | v1.62.14 | Deferred | Standalone describe options | `v132-standalone-activities` |
| Field | `StartWorkflowExecutionRequest.time_skipping_config` (29), `SignalWithStartWorkflowExecutionRequest.time_skipping_config` (27), `WorkflowExecutionOptions.time_skipping_config` (3) — re-typed | v1.63.0 | No-op | Keeps today's `INVALID_ARGUMENT` rejection of behavioural requests; the removed bound maps to present `fast_forward_config` or nonzero `max_session_skip_count`. Execution-options mask validation is unchanged; D7 owns the stock rejection | `v132-gated-surfaces` |
| Field | `RespondWorkflowTaskCompletedRequest.page_number` (21), `.intermediate_page` (22) | v1.63.2 | Deferred | Completion pagination is off in stock `1.32.0`; D7 decides the rejection shape | `v132-gated-surfaces` |
| Field | `StartBatchOperationRequest.cancel_activities_operation` (19), `.terminate_activities_operation` (20), `.delete_activities_operation` (21) + messages `BatchOperationCancelActivities`, `BatchOperationTerminateActivities`, `BatchOperationDeleteActivities` | v1.63.4 | Deferred | Activity batch ops are gated off in stock `1.32.0` | `v132-standalone-activities` |
| Field | `PauseActivityRequest.request_id` (7) (deprecated RPC) | v1.62.13 | Deferred | Idempotency key on the served-but-deprecated RPC; D1 ground-truths | `v132-standalone-activities` |
| Message | `PauseActivityExecutionRequest`, `UnpauseActivityExecutionRequest`, `ResetActivityExecutionRequest`, `UpdateActivityExecutionOptionsRequest` and responses (full wire definitions in `workflowservice/v1/request_response.proto`) | v1.62.12–v1.63.5 | Deferred | Behind the D1 stubs | `v132-standalone-activities` |
| Message | `PollWorkflowExecutionTimeSkippingRequest` / `Response` | v1.63.5 | Deferred | Behind the D7 stub | `v132-gated-surfaces` |
| Field | `temporal.api.update.v1.Request.request_id` (3), `.completion_callbacks` (4), `.links` (5) | v1.62.13 | Deferred | D6 carries all three as sent on the worker's update request and in the update's accepted and admitted events, and owns the validation shape; callbacks are not registered, since update callbacks are off in stock `1.32.0` | `v132-lifecycle-fidelity` |
| Field | `StartChildWorkflowExecutionCommandAttributes.versioning_override` (19) | v1.63.4 | Deferred | An explicit override takes precedence over inheritance. A malformed override fails the workflow task (`service/history/api/respondworkflowtaskcompleted/workflow_task_completed_handler.go:1203-1206 @ v1.32.0`). | `v132-worker-deployments` |
| Field | `Command.event_group_markers` (302) | v1.62.14 | Deferred | Stored and served once `v132-gated-surfaces` lands: v1.32.0 copies a command's markers onto its event with no gate (`workflow_task_completed_handler.go:385-387 @ v1.32.0`); dropped until then | `v132-gated-surfaces` |
| Field | `temporal.api.activity.v1.ActivityOptions.start_delay` (8) | v1.63.2 | Deferred | Standalone start delay | `v132-standalone-activities` |

### Wire-through field additions on response and info messages (emit default until owned)

| Kind | Qualified Name | Added In | Classification | Disposition | Target Spec |
|---|---|---|---|---|---|
| Field | `StartWorkflowExecutionResponse.first_execution_run_id` (6), `SignalWithStartWorkflowExecutionResponse.first_execution_run_id` (4), `WorkflowExecutionAlreadyStartedFailure.first_execution_run_id` (3) | v1.63.3 | Deferred | Emit empty until D6 threads the chain's first run id | `v132-lifecycle-fidelity` |
| Field | `QueryWorkflowResponse.link` (3), `UpdateWorkflowExecutionResponse.link` (4) | v1.63.5 / v1.62.13 | Deferred | Emit default | `v132-lifecycle-fidelity` |
| Field | `UpdateWorkflowExecutionOptionsResponse.update_time` (2) | v1.63.x | Deferred | Emit default | `v132-lifecycle-fidelity` |
| Field | `WorkflowExecutionStartedEventAttributes.time_skipping_state_propagation` (43), `StartChildWorkflowExecutionInitiatedEventAttributes.time_skipping_config` (21, re-typed), `.time_skipping_state_propagation` (23), `WorkflowExecutionOptionsUpdatedEventAttributes.time_skipping_config_updated` (9) | v1.63.0 | Deferred | History serializer never emits them | `v132-gated-surfaces` |
| Field | `WorkflowExecutionStartedEventAttributes.initial_skipped_duration` (42), `StartChildWorkflowExecutionInitiatedEventAttributes.initial_skipped_duration` (22) removed and reserved | v1.63.0 | No-op | The history serializer never populated either field; propagation now has the separate fields in the preceding row | `v132-gated-surfaces` |
| Field | `StartChildWorkflowExecutionInitiatedEventAttributes.versioning_override` (24) | v1.63.4 | Deferred | History records the explicit child override (`service/history/historybuilder/event_factory.go:876 @ v1.32.0`). | `v132-worker-deployments` |
| Field | `WorkflowExecutionOptionsUpdatedEventAttributes.workflow_update_options` (8) + nested `WorkflowUpdateOptionsUpdate` (`update_id`, `attached_request_id`, `attached_completion_callbacks`) | v1.62.13 | Deferred | Update callbacks | `v132-lifecycle-fidelity` |
| Field | `HistoryEvent.event_group_markers` (304) | v1.62.14 | Deferred | History serializer emits default | `v132-gated-surfaces` |
| Field | `CallbackInfo.Trigger.update_workflow_execution_completed` (2) + nested `UpdateWorkflowExecutionCompleted` (`update_id`) | v1.62.13 | Deferred | Update callbacks | `v132-lifecycle-fidelity` |
| Field | `temporal.api.common.v1.Link.workflow` (5) + nested `Link.Workflow` (`namespace`, `workflow_id`, `run_id`, `reason`) | v1.62.13 | Deferred | Existing link variants remain supported. Reject this new variant with the pre-resync missing-variant error, except on an update's request, whose links D6 carries as sent; D6 owns its translation | `v132-lifecycle-fidelity` |
| Field | `VersioningOverride.one_time` (5) + nested `OneTimeOverride` (`target_deployment_version`) | v1.63.0 | Deferred | A one-time override routes the workflow to the named version until a workflow task completes there (`service/history/workflow/workflow_task_state_machine.go:1382-1386 @ v1.32.0`). | `v132-worker-deployments` |
| Field | `WorkerDeploymentVersionSummary.compute_status` (14) + `ComputeStatus` (`provider_validation`) + `ProviderValidationStatus` (`error_message`, `last_check_time`) | v1.63.0 | Deferred | Served by Describe and List. The last provider check supplies the time and any error. An unchecked version omits the field (`service/worker/workerdeployment/compute_util.go:112-122 @ v1.32.0`). See [compute status](../v132-worker-deployments/design.md#compute-status) for validation on store. | `v132-worker-deployments` |
| Field | `ActivityExecutionInfo.sdk_name` (35), `.sdk_version` (36), `.start_delay` (37), `.execution_time` (38); `ActivityExecutionListInfo.execution_time` (12); `ActivityExecutionOutcome.retry_state` (3) | v1.62.13–v1.63.5 | Deferred | Standalone describe/list fidelity | `v132-standalone-activities` |
| Field | `ScheduleInfo.state_size_bytes` (12), `ScheduleListInfo.state_size_bytes` (7) | v1.62.13 | Deferred | Scheduler-v2 field | `v132-lifecycle-fidelity` |
| Field | `NexusOperationExecutionInfo.state_size_bytes` (29), `NexusOperationExecutionListInfo.state_size_bytes` (12) | v1.62.13 | Deferred | Standalone Nexus operations | `v132-nexus` |
| Field | `TaskQueueStats.rate_limiting_active` (5) | v1.63.2 | Deferred | Rate-limit observability | `v132-batch-operations-and-workers` |
| Field | `DescribeBatchOperationResponse.query` (11), `.executions` (12, `common.Execution`) | v1.63.4 | Deferred | Emit default until D2 | `v132-batch-operations-and-workers` |
| Field | `BatchOperationInfo.operation_type` (5) | v1.63.4 | Deferred | Emit default until D2 | `v132-batch-operations-and-workers` |
| Field | `WorkflowExecutionExtendedInfo.time_skipping_info` (9) | v1.63.5 | Deferred | Emit default | `v132-gated-surfaces` |
| Field | `WorkerHeartbeat.environment` (25) + `EnvironmentInfo` (`runtimes`, `hosting_environments`, `platform`) and its enums | v1.63.5 | Wire through | Preserved inside the lossless heartbeat image the `HeartbeatStore` already retains; no code change | `v132-batch-operations-and-workers` |
| Message | `WorkflowTaskCompletionBufferLostFailure` (`errordetails`) | v1.63.2 | Deferred | Completion pagination failure detail | `v132-gated-surfaces` |

### Enum value additions

| Kind | Qualified Name | Added In | Classification | Disposition | Target Spec |
|---|---|---|---|---|---|
| Enum | `ActivityExecutionStatus.ACTIVITY_EXECUTION_STATUS_PAUSED` (7) | v1.63.4 | Deferred | Never emitted until D1 | `v132-standalone-activities` |
| Enum | `WorkflowTaskFailedCause.WORKFLOW_TASK_FAILED_CAUSE_EXTERNAL_STORAGE_FAILURE` (38) | v1.63.2 | Deferred | Never emitted | `v132-gated-surfaces` |
| Enum | `WorkflowTaskFailedCause.WORKFLOW_TASK_FAILED_CAUSE_WORKFLOW_PAUSE_REQUESTED_BEFORE_TASK_STARTED` (39) | v1.63.3 | No-op | Never emitted while pause is off. Target_Release emits it only when a pause lands on a workflow task that is scheduled and not started (`mutable_state_impl.go:3272-3289`), and only the pause API writes that event (`pauseworkflow/api.go:73`), behind `frontend.WorkflowPauseEnabled`, off by default (`workflow_handler.go:7554-7556`, `constants.go:3634-3638 @ v1.32.0`). Tokeira's production gate is always off (`v132-lifecycle-fidelity` Requirement 11), and the paused path is fixed outside this campaign | — |
| Enum | `WorkflowTaskFailedCause.WORKFLOW_TASK_FAILED_CAUSE_REQUEST_TOO_LARGE` (40) | v1.63.5 | Deferred | Completion pagination | `v132-gated-surfaces` |
| Enum | `StartChildWorkflowExecutionFailedCause.START_CHILD_WORKFLOW_EXECUTION_FAILED_CAUSE_INVALID_VERSIONING_OVERRIDE` (3) | v1.63.4 | Deferred | A pin to a version that does not serve the child's queue fails the child start with this cause (`service/history/transfer_queue_active_task_executor.go:1116-1118 @ v1.32.0`). | `v132-worker-deployments` |
| Enum | `ExecutionType` (`enums/v1/common.proto`) | v1.63.4 | Deferred | Batch target addressing | `v132-batch-operations-and-workers` |

### Invariants on the table

1. Every `Wire through` row has a row in the Implementation & Escalation Matrix with
   kernel impact `none` (Property 4).
2. Every `Deferred` row names a target spec directory that exists under `.kiro/specs/`
   (Property 3).
3. The table was authored from `diff -r` of the two trees, not from release notes; the
   implementer amends rows in the same commit as any fix (Req 2.4).

## Implementation & Escalation Matrix (Req 2.3)

| Qualified Name | Edge DTO Change | Kernel Impact | Runtime Impact | Projection Impact | Implementation Notes |
|---|---|---|---|---|---|
| `WorkerHeartbeat.environment` | none (lossless image) | none | none | none | In scope; the `HeartbeatStore` keeps the encoded heartbeat, so the field round-trips through `DescribeWorker` unchanged |
| `NamespaceInfo.Capabilities.*` (eight fields) | `NamespaceCapabilities` gains eight `bool`s | none | none | none | In scope; explicit `false` literals |
| `GetSystemInfoResponse.Capabilities.server_scaled_provider_cloud_run` | `SystemCapabilities` gains one `bool` | none | none | none | In scope; explicit `false` |
| `NamespaceInfo.Limits.workflow_task_completion_size_limit_error` | none | none | none | none | In scope; emit `0` |
| `common.v1.TimeSkippingConfig` path move | none | none | none | none | In scope; compile fix only |
| `BatchOperationType` new values | none | none | none | none | **Classified Deferred**. Migration semantics need `1.32.0` batch-handler ground truth; D2 |
| `StartBatchOperationRequest.target_executions` | none | none | none | none | **Classified Deferred**. Cross-execution-type addressing; D2 |
| `StartChildWorkflowExecutionCommandAttributes.versioning_override` | translate the override or validation error | child command and initiated event carry the override | check the child's queue membership | none | **Classified Deferred**. `v132-worker-deployments` serves explicit overrides and records them with the initiated event. |
| `Command.event_group_markers` / `HistoryEvent.event_group_markers` | none | history event shape | none | none | **Classified Deferred**. Stored and served, as v1.32.0 stores them with no gate: a kernel event field under § Stored history across the delta specs; owned by `v132-gated-surfaces` |
| `update.v1.Request.{request_id,completion_callbacks,links}` | update request gains callbacks and links | update events carry the admitted request | update registry holds the admitted request | none | **Classified Deferred**. Kernel history events; D6 carries the three fields as sent and leaves callback registration to D5 |
| `StartWorkflowExecutionResponse.first_execution_run_id` | none | none | chain first-run lookup | none | **Classified Deferred**. Runtime lineage read; D6 |
| `RespondWorkflowTaskCompletedRequest.{page_number,intermediate_page}` | none | none | completion buffering | none | **Classified Deferred**. Gated off in stock; D7 |
| `PauseActivityRequest.request_id` | none | none | idempotency store | none | **Classified Deferred**. D1 ground-truths against the served deprecated RPC |

**Kernel purity guardrail.** This spec adds no dependency and no `tokio`, `async_trait`,
`tonic`, or `prost` import to `crates/tokeira-kernel/`. Every row with kernel impact is
escalated to a delta spec.

## Classification Rationale (Req 2)

The five buckets keep the meanings from `temporal-api-v1.62-sync/design.md`. Two
campaign-specific rules apply on top:

- **No behaviour rides on the resync.** A field that Target_Release populates in stock
  configuration (for example `first_execution_run_id`) is still `Deferred` here, because
  the resync commit must be a pure wire-surface change; the delta spec that owns the
  behaviour lands the population with its ground-truth citation.
- **Gated-off features are in-surface as their Stock_Rejection, never as a Tokeira
  invention.** A capability flag is advertised `false` only when the delta spec has not
  yet landed the behaviour; once it lands, the flag must equal the Target_Release stock
  value.

## Correctness Properties

*A property is a characteristic that holds across all valid executions of the system —
the bridge between the specification and a machine-checkable guarantee.*

### Property 1: Proto pin parity

*For any* workspace checkout, `TEMPORAL_PROTO_VERSION` equals the exact contents of
`proto/UPSTREAM_VERSION`.

**Validates: Requirements 1.2, 1.7**

### Property 2: Target pin never trails the claim

*For any* pair of `TEMPORAL_SERVER_TARGET` and `TEMPORAL_SERVER_COMPAT` values in the
tree, `TARGET >= COMPAT` under semver ordering, and after Phase 4 they are equal.

**Validates: Requirements 8.2, 8.3, 8.5**

### Property 3: Every deferred surface has an owner directory

*For any* row in the Surface_Audit with classification `Deferred`, the target spec name
resolves to an existing directory under `.kiro/specs/`.

**Validates: Requirements 2.2, 9.1**

### Property 4: Wire-through rows are kernel-free

*For any* row in the Surface_Audit with classification `Wire through`, a row with the
same qualified name exists in the Implementation & Escalation Matrix and its kernel
impact is `none`; *for any* matrix row with non-`none` kernel impact, its notes start
with `**Classified Deferred**`.

**Validates: Requirements 2.3**

### Property 5: Every upstream RPC is owned exactly once

*For any* RPC declared in the vendored `WorkflowService` and `OperatorService` protos,
exactly one `FEATURE_MATRIX` entry lists it, and every entry's `state` is consistent with
whether a non-stub handler exists.

**Validates: Requirements 3.3, 3.5**

### Property 6: Deferred stubs answer uniformly

*For any* of the six stubbed RPCs and any request payload, the handler returns gRPC
`UNIMPLEMENTED` whose message names the owning delta spec, and logs at `debug` only.

**Validates: Requirements 3.1, 3.2**

### Property 7: Capability literals match the policy table

*For any* served `DescribeNamespace` and `GetSystemInfo` response, each new capability
field equals the value the Contract Policy table assigns, and no construction site uses
`..Default::default()` for a capability struct.

**Validates: Requirements 4.1, 4.2**

### Property 8: Denominator exactness at `v1.32.0`

*For any* permutation or mutation of the `v1.32.0` settings snapshot, the verifier
detects key-set drift from the classification ledger, and the sorted snapshot is
byte-identical across repeated extraction of the same tag.

**Validates: Requirements 6.1, 6.3, 6.7**

### Property 9: Generated bindings are reproducible

*For any* checkout at the resync commit, regenerating the bindings into a scratch
directory yields no diff against the checked-in tree.

**Validates: Requirements 1.4**

### Property 10: Finite local cluster listings

For any signed page size, following the returned tokens SHALL visit the
configured local cluster exactly once and terminate in at most two requests.

**Validates: Requirements 13.2, 13.3, 13.4, 13.5**

### Property 11: Retained search attribute identity

For any admitted keyword and later projection version, a different name
SHALL never expose that value. Restoring the Keyword definition SHALL expose
its retained cell. Registering the same name as Text SHALL hide the Keyword
cell and the next visibility write SHALL expose the string as Text.

**Validates: Requirements 14.7, 14.9, 14.10, 14.12, 14.13**

### Property 12: Visibility advances across a type change

For any stored whole or fractional Double in the signed 32-bit test range, a close
after re-registration as Int SHALL publish its status, close time and other
attributes. List SHALL include the converted value exactly when it is a
whole number within the signed 64-bit range.

**Validates: Requirements 15.6, 15.7**

### Property 13: Child workflow name limits

For any child workflow ID and type near the byte limit, admission SHALL
reject the first name over 1,000 UTF-8 bytes, checking ID before type.
A name of exactly 1,000 bytes passes that check.

**Validates: Requirements 15.15**

### Property 14: Effective workflow type length

For any requested and inherited workflow types, a missing mapping SHALL win
over either name. Otherwise the effective type SHALL fail before a timeout
exactly when it exceeds 1,000 UTF-8 bytes.

**Validates: Requirements 15.16**

### Property 15: Activity priority order

For any effective activity priority with valid preceding fields, the first invalid
field in priority key, fairness key and weight order SHALL determine the
task failure. A valid effective priority SHALL reach the activity command unchanged.

**Validates: Requirements 15.17**

### Property 16: Empty keyword lists survive readback

For any empty JSON array with optional whitespace or a single surrounding
array, writing the returned workflow attributes again SHALL preserve the
key exactly when the original bytes differed from `[]`.

**Validates: Requirements 15.9, 15.18, 15.19, 15.20, 15.21**

### Property 17: Fairness fields from the activity ID

For any nonnegative priority key, encodable fairness key of at most 64 bytes
and finite nonnegative float32 weight, a valid decimal hint SHALL replace
both fairness fields, preserve the priority key and leave the ID intact.

**Validates: Requirements 15.17, 15.26**

### Property 18: Reported problems belong to one run

For any consecutive count at or above five and a recorded failure or
timeout, the open image and a termination without a further task SHALL
contain the same pair. A fresh run and the deletion image SHALL omit it.

**Validates: Requirements 15.28, 15.29**

### Property 19: Callback URL error scope

For any malformed percent escape in a path or fragment, the error SHALL
quote the offending bytes and include the fragment in the quoted URL
exactly when the fragment fails.

**Validates: Requirements 15.31**

### Cross-spec invariant (owned by each delta spec)

*For any* request to a gated RPC under Empty_Configuration, the status and message equal
Target_Release's Stock_Rejection. Each delta spec states and tests this for the surfaces
it owns; this spec only records the citations (Target State).

## Stored history across the delta specs

Three delta specs change what a run's stored history holds. `v132-nexus` records a
Nexus cancellation failure. `v132-worker-deployments` adds the child workflow's
`versioning_override`, the workflow task start's routing revision and the notification
and decline revisions on execution start and continue-as-new.
`v132-gated-surfaces` adds event-group markers and
command `user_metadata` to every event a command records. History batches are postcard,
which is positional, read through a versioned envelope. Every delta spec that
changes stored history follows these four rules, so the campaign has one mechanism.
The module docs of `crates/tokeira-storage/src/codec.rs` are the binding text for the
layout. (`crates/tokeira-storage/AGENTS.md` governs DSQL migrations and says nothing of
blob layouts.)

1. **A new event kind** is appended as the last variant of `HistoryEventKind`. Delta
   specs that append variants append them in the order they land. A stored batch doesn't
   hold the new kind itself. It holds an event of a kind that release 0.9.1 has, and
   section 27 says what the event really is. `split` in
   `crates/tokeira-storage/src/codec/history_details.rs` decides both for every kind.
2. **A new field on an existing event kind, or on every event,** is left out of the frozen
   events of `history_v2`, which have 0.9.1's layout, and goes into section 27 as well. A
   workflow limit of zero goes into section 26. The sections follow the last event of the
   batch and name an event by its place. 0.9.1 doesn't look there. Once a release has
   shipped section 27, its details are closed, and the next field takes a section of its
   own.
3. **Every batch has the TKH2 envelope.** A batch that needs no section keeps the bytes
   and the History Size that 0.9.1 gives it. A section is needed for everything that
   0.9.1's events have no place for. Among others, that is a true activity
   `use_workflow_build_id`, a worker stamp or nonzero redirect counter on a workflow or
   activity task start, a nonzero routing revision, a child override, an event-group
   marker, command user metadata, a Nexus cancellation failure, an update's request and
   identity, callbacks attached to an update, the deadline that a run's start records and
   payload metadata that isn't UTF-8. `split` has the whole list. For example, a workflow
   task start at revision zero with no stamp or redirect needs none. Reporting build b
   with versioning off does. The reader also takes TKHB, and the TKH3 that builds between
   the two releases wrote.
4. **Release 0.9.1 beside this one.** A store in use goes from 0.9.1 to this
   release shard by shard while both serve. No writer stops for it and no
   operator gives a command (`.kiro/specs/online-upgrades/design.md`). A node
   of 0.9.1 never writes a run whose shard has moved, and no shard goes back,
   so it can't drop anything from such a run. It needs the run's history when
   it is home to the run's task queue. If it refused a batch, each poll there
   would fail until that home has moved too. Most runs that execute a
   workflow or activity task on this release hold something that 0.9.1
   doesn't have. For example, the Go SDK reports a build on both polls and
   defaults the activity build flag to true on the workflow's queue
   (`internal/internal_task_pollers.go:1150-1154,1407-1411` and
   `internal/worker_version_sets.go:365-377` in Go SDK v1.44.0). So 0.9.1
   can read every batch, and each delta spec says what it makes of that
   spec's own forms. Only a backup from before the upgrade leads back to
   0.9.1.

None of this changes the DSQL schema or adds a migration. The kernel gains only data
(AGENTS.md §2), and the history batch stays the authority (AGENTS.md §3).

## Error Handling

| Condition | Internal error | External status/code |
|---|---|---|
| Stubbed RPC called before its delta spec lands | — | `UNIMPLEMENTED`, message names the delta spec |
| Conformance run with fork not at `v{TEMPORAL_SERVER_TARGET}` | `PinError::TagMismatch { expected, found }` | run refused; operator message names the constant |
| Conformance run from fork `main` | `PinError::BranchRejected` | run refused |
| `buf` missing during resync | `proto-sync` `anyhow` context "failed to invoke buf" | tool exit non-zero |
| Extractor finds a duplicate or non-literal setting key | `temporal-config-audit` error, no partial output | tool exit non-zero |
| Ledger key set differs from snapshot | `configuration::LedgerError::KeySetMismatch` | workspace test failure |
| Claim commit lacks the trailer | the `bumpTrailer` check of the `ci` Dagger module raises, naming the commit and the trailer it needs (`.dagger/modules/ci/history.dang:174-182`) | `dagger check` fails |

## Testing Strategy

- **Property tests (required, ≥100 iterations where generative):** Properties 1, 2, 5,
  6, 7 in `tokeira-build-info`, `tokeira-compatibility`, and `tokeira-edge`; Property 8
  re-points the existing `configuration-policy` proptests at the `v1.32.0` files;
  Properties 3 and 4 extend `crates/tokeira-edge/tests/surface_audit_structure.rs` to
  parse this spec's `design.md`; Property 9 is `tools/proto-sync/tests/reproducible.rs`.
- **Unit tests:** stub handler messages for the six RPCs in
  `crates/tokeira-edge/tests/grpc_deferred_handlers.rs`; capability literal goldens in
  `translate.rs`; the target-pin doc test.
- **Integration:** the Tier-2 corpus on `tokeira/conformance-v1.32.0` is the campaign's
  integration test; the Baseline is its first run.
- **Bar:** every slice runs the §10.4 Enforced Commands bar on a devbox before push.

## Migration and Rollout

**Campaign branch.** All work lands on `compat/temporal-1.32`, created from `main` at
`271a9121`. Slice worktrees base on it (Codex: worktree from `main`, then
`git checkout -b agent/codex/<slug> compat/temporal-1.32`; tkw: `--base compat/temporal-1.32`)
and slice PRs target it. `main` keeps the `1.31.0` claim, pins, denominator, and docs
unchanged, so the `0.3.x` release line never carries a partial `1.32.0` state. The
integration seat keeps the branch current by merging `origin/main` into it (a merge,
never a rebase, once the branch is shared); this is the one sanctioned carve-out from
`AGENTS.md` §10.5, which forbids merging `main` into a *task* branch. The campaign's
last PR merges the branch into `main` with a merge commit, immediately ahead of the
`0.4.0` train.

1. **F1a — resync commit.** Proto tree, generated bindings, restored Tokeira-owned
   trees, refreshed OpenAPI documents, `UPSTREAM_VERSION`. Red workspace is expected.
2. **F1b — drift commit(s).** Type-path moves, deprecated-field allows, enum arms, six
   stubs, capability literals, `TEMPORAL_PROTO_VERSION`, parity test, matrix entries,
   inventory files, placeholder directories, structural tests. Green bar.
3. **F2 — denominator.** Independent of F1; lands in any order.
4. **F3 — conformance branch + target pin.** Independent of F1 for the fork work; the
   engine-side target pin and gate are a small PR.
5. **Delta specs** are drafted while 1–4 run and implemented after F1 merges and each
   is approved.
6. **Corpus drive-to-green** per tier as delta implementations land.
7. **Claim flip** as the last PR of the campaign.
