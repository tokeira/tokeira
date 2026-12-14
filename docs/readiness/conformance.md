# Conformance Readiness — Temporal v1.31.0

> **This is the single status surface for how far tokeira
> has progressed toward Temporal v1.31.0 compliance.** It is the *numerator*. The *denominator* — what
> full v1.31.0 compliance **means** — is defined in [`../conformance/v1.31.0/`](../conformance/v1.31.0/README.md).
>
> Supersedes the status tables previously scattered across `temporal-functional-conformance/reference/
> FINDINGS.md` (its Status ledger) and `api-conformance-tracker/tracker.md` (its progress counts). Those
> remain as **detail-by-reference**: FINDINGS for the deep per-cluster investigation + Implementer
> Mandate; tracker for the RPC→spec index.

**Target:** `TEMPORAL_SERVER_COMPAT = 1.31.0`, proto `v1.62.11` (`crates/tokeira-build-info/src/pinned.rs`).
**Last updated:** 2026-11-10 · **Contributors for status:** Kiro, Claude, Codex.

## How to read this

Every area carries one of three honest states — we do **not** assert compliance we have not measured:

- ✅ **Verified** — exercised and passing (unit/property/golden, or the Tier-2 functional corpus, or a
  cited end-to-end run). Evidence noted.
- 🟡 **Implemented, unverified** — code exists and the happy path works, but the full conformance
  surface has not been measured against the corpus.
- ⬜ **Outstanding** — not implemented / not started.
- ⏸ **Deferred** · ⛔ **Out of public scope** (depends on an internal surface tokeira does not front).

A green check in code is not compliance; a measured pass against v1.31.0 ground truth is. (See the
Implementer Mandate in FINDINGS — "a wrong guess behind a green check bakes in non-conformance.")

## The three conformance tiers

| Tier | What it proves | Owning spec | State |
|------|----------------|-------------|:-----:|
| Compatibility surface/metadata | The claim is explicit, queryable, pinned | `temporal-compatibility`, `temporal-compatibility-surface` | 🟡 |
| Tier-1 behavioural conformance | Independent model, recorded corpus, interleavings, invariants, and RPC coverage gate | [conformance-harness](../../.kiro/specs/conformance-harness/design.md) | 🟡 independent activity model and [decision ledger](../conformance/behavioural-ledger.md) exist; comparisons remain provisional, scenarios/corpus/gate outstanding |
| Tier-2 functional corpus | Temporal's own Go suites pass over gRPC | `temporal-functional-conformance` | 🟡 partial |

## Temporal v1.32.0 successor verification

The `v132-lifecycle-fidelity` execution-lineage and response-fidelity slice was
verified separately from the release evidence below; the advertised claim remains
`1.31.0`. The five initially completed suites were measured on 2026-09-15 from the
working tree based on engine
`2b9c47efb6ab7c811deff02c352a6a30f9b9b22a`, against conformance fork
`182b30086c399c1803ee3524810cca472864147e`. The server is built with
`cargo build -p tokeirad --features conformance --locked`, then preserved separately
from Cargo's output before repeat runs. Its SHA-256 is
`b77441a6244cf70e7812c7363183432f446628a676ff25563ee1d10c55845586`.

Each invocation uses `GOTOOLCHAIN=go1.26.8` and the suite runner:

```sh
TOKEIRA_BIN="<preserved-conformance-binary>" GOTOOLCHAIN=go1.26.8 \
  go run -tags test_dep ./tests/tokeira_conformance_runsuite/ -timeout 6m '^<Suite>$'
```

Counts are terminal Go leaf outcomes (pass / fail / skip), excluding parent nodes.
Existing registry exclusions remain in force. The original v1.32 baseline manifest
is preserved; the numbers here are an addendum.

Three consecutive fresh-process invocations of each completed suite produced
identical per-leaf outcomes with the preserved conformance binary. The SDK and
link suites retain seven executed D5 failures; all D6 leaves in these five suites
are clean. Update-with-start completed separately on 2026-09-29 with the fork's
metrics-capture correction, committed as
`5d6ceeed1e560a4e2c6f39a7d0377ea3a95fcc58`, with identical leaf outcomes across its
three runs.
The engine source is unchanged from the earlier verification; its rebuilt macOS
conformance binary has SHA-256
`5a8eb327c415640d12cadf11e44c304c22a90b4d0f38fcaa245b2947674360fb`,
verified unchanged after all three invocations.

| Suite | Before (P / F / S) | Each of final runs 1–3 (P / F / S) | Checkpoint status |
|---|---:|---:|---|
| `TestWorkflowTestSuite` | 29 / 9 / 0 | 38 / 0 / 0 | Clean |
| `TestContinueAsNewTestSuite` | 8 / 4 / 0 | 12 / 0 / 0 | Clean |
| `TestUpdateWithStartSuite` | 22 / 4 / 1 | 26 / 0 / 1 | Clean; existing exclusions retained |
| `TestUpdateWorkflowSdkSuite` | 5 / 1 / 0 | 5 / 1 / 0 | 5 D6 leaves clean; 1 D5 failure |
| `TestNilSearchAttributeSuite` | 4 / 2 / 0 | 6 / 0 / 0 | Clean |
| `TestLinksTestSuite` | 2 / 10 / 0 | 6 / 6 / 0 | 6 D6 leaves clean; 6 D5 failures |

The approved metrics-capture correction removes the update-with-start harness
deadlock: the correct total-update-limit rejection leaves one capture open until
cleanup, while the corpus immediately opens another in the same cluster
(`tests/update_workflow_test.go:4982, 5805-5807 @ v1.32.0`). The bridge now shares
the global isolation lock among that cluster's active windows, freezes each window
once, and releases the lock only after the final window freezes. Each window keeps
its own baseline and final scrape; other clusters' capture windows remain excluded.
No corpus body or skip registry changed. The four regression tests cover overlap,
concurrent starts and closes, concurrent snapshot/stop calls, and cross-cluster
exclusion; each passed 75 times under the race detector with shuffled ordering and
1, 4, and 8 logical CPUs. The full shim suites also passed under the race detector,
and `go vet -tags test_dep` passed for the shim and capture packages. The fork's
`make lint-code` also passed with automatic fixes disabled and the pre-change HEAD
as its lint baseline.

The captured skip remains `TestUpdateWithStartSuite/TestReturnUpdateInFlightLimitError`
(unwired `history.maxInFlightUpdates`). The existing
`TestUpdateWithStartSuite/TestUpdateIsAbortedByClosingWorkflow/return_retryable_error_after_retry`
exclusion requires an in-process retry hook and is filtered by the runner before a
terminal Go leaf outcome is emitted. Neither exclusion was added by this correction.

The SDK callback leaf is exactly
`TestUpdateWorkflowSdkSuite/TestUpdateSameRequestIDDeduplicatesCallbacks`.
The six D5 link leaves are the `SignalExistingWorkflow` and
`SignalStartsNewWorkflow` children of `TestSignalWithStartWorkflowExecution_LinksAttachedToEvent`,
`TestSignalWithStartWorkflowExecution_BufferedDuringWorkflowTask`, and
`TestSignalWithStartWorkflowExecution_BacklinkSurvivesReset` in `TestLinksTestSuite`. These remain
executed failures in the table, rather than new exclusions.

Build and property validation, plus the continue-as-new design wording correction
approved on 2026-09-29, are recorded in the [implementation task notes](../../.kiro/specs/v132-lifecycle-fidelity/tasks.md#phase-a-validation-and-review-checkpoint--2026-09-15).

### Reset checkpoint

The reset suites were measured on 2026-12-12 on macOS, against engine
`21de7d225a70ada9f900d584567753b855735283`, the reset change on the campaign branch
`2e28fe4d3cb418199371c772124f692789718240`, and conformance fork
`86a0f05e15b535287b350c4a1eac3255fcbe6a0e`. The server is built with
`cargo build -p tokeirad --features conformance --locked`. Its SHA-256 is
`71cbd8f276cadc61e9a0fc4914ccf5aedb7c1c7403802c152c221dbcf88f2557`, unchanged across
all runs. The Go toolchain is 1.26.8, the version the fork's `go.mod` names; no
`GOTOOLCHAIN` variable was set.

`TestResetWorkflowTestSuite`, `TestWorkflowResetWithChildTestSuite` and
`TestWorkflowAPIBatchResetClientTestSuite` ran against a `tokeirad` whose
configuration file holds the network settings and an `[emergency]` table with
`start_admission = "shadow"`. In that mode admission measures load but refuses no
start, so the counts show the reset behaviour alone. Each run used a fresh process,
which the suite runner reused through `TOKEIRA_CONFORMANCE_FRONTEND_ADDR`, with the
control, metrics and authorization-callback addresses passed as the runner expects:

```sh
TOKEIRA_CONFORMANCE_CONTROL_ADDR=<control-addr> \
TOKEIRA_CONFORMANCE_AUTH_CALLBACK_URL=<authorization-callback-url> \
  <preserved-conformance-binary> --config <config-file>

TOKEIRA_CONFORMANCE_FRONTEND_ADDR=<frontend-addr> \
TOKEIRA_CONFORMANCE_CONTROL_ADDR=<control-addr> \
TOKEIRA_CONFORMANCE_METRICS_ADDR=<metrics-addr> \
TOKEIRA_CONFORMANCE_AUTH_CALLBACK_URL=<authorization-callback-url> \
  go run -tags test_dep ./tests/tokeira_conformance_runsuite/ '^<Suite>$'
```

`TestWorkflowResetTestSuite` ran with start admission at its default, and no start
was refused in its three runs.

Counts are terminal Go leaf outcomes (pass / fail / skip), excluding parent nodes.
The "before" column is the recorded v1.32.0 baseline
(`.kiro/specs/temporal-v1.32-compatibility/reference/outcomes-v1.32.0.json`). Each
suite produced the same counts in all three runs.

| Suite | Before (P / F / S) | Each of final runs 1–3 (P / F / S) | Checkpoint status |
|---|---:|---:|---|
| `TestResetWorkflowTestSuite` | 16 / 1 / 0 | 17 / 0 / 0 | Clean |
| `TestWorkflowResetTestSuite` | 9 / 3 / 0 | 11 / 1 / 0 | 1 failure: `TestRepeatedResets_FailedWorkflowDoesNotDoubleCountFailedMetric` reads an in-process metric the harness cannot capture; the fork's skip registry now excludes it with that reason, cited under `v132-lifecycle-fidelity` ([query converter checkpoint](#query-converter-checkpoint)) |
| `TestWorkflowResetWithChildTestSuite` | 3 / 0 / 6 | 3 / 0 / 6 | Unchanged; existing exclusions retained |
| `TestWorkflowAPIBatchResetClientTestSuite` | 0 / 3 / 0 | 0 / 3 / 0 | Unchanged; the 3 failures need batch operation type `RESET_WORKFLOW` (17) in describe and the `target_executions` selector, owned by `v132-batch-operations-and-workers`. All three pass at the [batch operations checkpoint](#batch-operations-checkpoint) |

### Schedules checkpoint

The schedule suites were measured on 2026-12-12 on macOS, against engine
`1cfa5c5edeb334f5b490bbbd49fc1304149f2b7e`, the schedules change on the campaign
branch `022d2f3a05592be64d3b886738289e550e210089`, and conformance fork
`e5a7b2fa36fd9b3757872998716fcdefaf312a77`. The server is built with
`cargo build -p tokeirad --features conformance --locked`. Its SHA-256 is
`e443716662b941e4bfc6c770f41181302d6a12cec34e020546fb43efda5501a7`, the same binary
for every run. The Go toolchain is 1.26.8, the version the fork's `go.mod` names; no
`GOTOOLCHAIN` variable was set.

The `tokeirad` configuration file holds the network settings, the HTTP API's two
additional forwarded headers, and an `[emergency]` table with
`start_admission = "shadow"`. Each run used a fresh process, started and reached as
the [reset checkpoint](#reset-checkpoint) shows.

Counts are terminal Go leaf outcomes (pass / fail / skip), excluding parent nodes.
The "before" column is the recorded v1.32.0 baseline
(`.kiro/specs/temporal-v1.32-compatibility/reference/outcomes-v1.32.0.json`); for
`TestScheduleCHASM` it also gives the leaves that run did not finish. Each suite
produced the same counts in all three runs, and no leaf failed in any of them.

| Suite | Before (P / F / S) | Each of final runs 1–3 (P / F / S) | Checkpoint status |
|---|---:|---:|---|
| `TestScheduleV1` | 36 / 8 / 5 | 45 / 0 / 1 | Clean; v1.32.0's own skip and existing exclusions retained |
| `TestScheduleCHASM` | 4 / 13 / 1, 40 unfinished | 58 / 0 / 10 | Clean; v1.32.0's own skips and existing exclusions retained |
| `TestScheduleCountsVisibility` | 0 / 1 / 0 | 1 / 0 / 0 | Clean |
| `TestScheduleNextActionTimeVisibility` | 0 / 1 / 0 | 1 / 0 / 0 | Clean |
| `TestScheduleManyCalendars` | 0 / 1 / 0 | 1 / 0 / 0 | Clean |
| `TestScheduleFarFutureActionTimes` | 1 / 0 / 0 | 1 / 0 / 0 | Clean |

Three skips are v1.32.0's own, which v1.32.0 never runs either:
`Backfill/BufferOneOverlap` in both suites (`tests/schedule_test.go:4531 @ v1.32.0`)
and `TestScheduleCHASM/TestUpdateScheduleMemoOnly`
(`tests/schedule_test.go:4019 @ v1.32.0`).

Every other excluded leaf is a schedule entry in the fork's skip registry
(`tests/testcore/tokeira_conformance_skip.go`). The suite runner passes the deepest
entries to `go test -skip`, so those leaves never start and appear in no count; the
others start and report a skip. Grouped by the reason their entries give:

- **The internal `temporal-sys-scheduler` workflow.** `TestScheduleV1/TestRefresh`
  and `TestScheduleV1/TestNextTimeCache` read or signal it; Tokeira owns a native
  schedule store. Neither starts.
- **The internal scheduler client.** `TestScheduleV1/TestCreatesCHASMSentinel` and
  `TestScheduleV1/TestSkipsCHASMSentinelWhenDisabled` inspect CHASM migration
  sentinels through it, and `TestScheduleCHASM/TestMigrationCallbackAttach` seeds a
  scheduler from migration state through it; Tokeira has no internal scheduler
  service. The first two never start; the third reports a skip.
- **`scheduler.tweakables` overrides.** The seven `TestScheduleCHASM/IdleClose/*`
  leaves and `TestScheduleCHASM/PausedBehavior/DropsCatchup` shorten the idle time to
  3 s, and `TestScheduleCHASM/TestBufferOverrunDropsActions` shrinks the buffer to 2
  actions; Tokeira keeps configuration constant and takes no such override. The
  first eight never start; the ninth reports a skip.
- **Behaviour only the CHASM scheduler has.** v1.32.0 reaches that scheduler only
  through an experiment its default configuration allows for no namespace, and its
  default workflow-backed scheduler, like Tokeira, has none of these:
  `TestCreatesWorkflowSentinel` (the sentinel workflow that reserves the ID),
  `TestPatchRejectsExcessBackfillers` (the concurrent-backfiller limit),
  `TestResetWithAdditionalCallback_HSMCallbacks`,
  `TestResetWithAdditionalCallback_ChasmCallbacks` and
  `TestScheduledWorkflowContinueAsNewCompletion` (the scheduler's completion callback
  on the workflows it starts), and `TestUpdateScheduleMemo` (memo updates). All six,
  in `TestScheduleCHASM`, report a skip.

Against the recorded run, `TestScheduleCountsVisibility`,
`TestScheduleNextActionTimeVisibility` and `TestScheduleManyCalendars` now pass, as
do its eight `TestScheduleV1` failures and the nine `TestScheduleCHASM` failures
outside the registry. Every `TestScheduleCHASM` test the recorded run did not finish
now passes, other than the leaves the registry excludes and v1.32.0's own
`Backfill/BufferOneOverlap` skip.

`TestScheduleCountsVisibility` and `TestScheduleNextActionTimeVisibility` also
passed on the server used for the
[advanced visibility checkpoint](#advanced-visibility-checkpoint).

### Batch operations checkpoint

The batch operation suites were measured on 2026-12-12 on macOS, against engine
`3de74e2afc81f408b03ccaba57ea3b71f4a04381`, the batch change on the campaign branch
`cc14738fcb459d564b8ab551774ef5f8e147ba6b`, and conformance fork
`e5a7b2fa36fd9b3757872998716fcdefaf312a77`. The server is built with
`cargo build -p tokeirad --features conformance --locked`. Its SHA-256 is
`03104fb5d86d9e6b61a6fddd99369fd34acad528b6211b9b58680ad67b4960cb`, the same binary
for every run. The Go toolchain is 1.26.8, the version the fork's `go.mod` names; no
`GOTOOLCHAIN` variable was set.

The `tokeirad` configuration is the one the
[schedules checkpoint](#schedules-checkpoint) describes, and each run used a fresh
process, started and reached as the [reset checkpoint](#reset-checkpoint) shows.

Counts are terminal Go leaf outcomes (pass / fail / skip), excluding parent nodes.
The "before" column is the recorded v1.32.0 baseline
(`.kiro/specs/temporal-v1.32-compatibility/reference/outcomes-v1.32.0.json`). Each
suite produced the same counts in all three runs, and no leaf failed or was skipped
in any of them.

| Suite | Before (P / F / S) | Each of final runs 1–3 (P / F / S) | Checkpoint status |
|---|---:|---:|---|
| `TestWorkflowAPIBatchCancelClientTestSuite` | 0 / 3 / 0 | 3 / 0 / 0 | Clean |
| `TestWorkflowAPIBatchDeleteClientTestSuite` | 0 / 3 / 0 | 3 / 0 / 0 | Clean |
| `TestWorkflowAPIBatchResetClientTestSuite` | 0 / 3 / 0 | 3 / 0 / 0 | Clean |
| `TestWorkflowAPIBatchSignalClientTestSuite` | 1 / 4 / 0 | 5 / 0 / 0 | Clean |
| `TestWorkflowAPIBatchTerminateClientTestSuite` | 0 / 4 / 0 | 4 / 0 / 0 | Clean |
| `TestWorkflowAPIBatchUpdateOptionsClientTestSuite` | 0 / 3 / 0 | 3 / 0 / 0 | Clean |
| `TestClientMiscTestSuite` | 21 / 1 / 0 | 22 / 0 / 0 | Clean |

Against the recorded run, every test it failed now passes: the `Executions`,
`TargetExecutions` and `VisibilityQuery` cases of `TestWorkflowBatchCancel_Success`,
`TestWorkflowBatchDelete_Success`, `TestWorkflowBatchReset_Success`,
`TestWorkflowBatchSignal_Success`, `TestWorkflowBatchTerminate_Success` and
`TestWorkflowBatchUpdateOptions_Success`;
`TestWorkflowBatchSignal_SeparateJobsNotDeduped`;
`TestWorkflowBatchTerminate_TargetExecutionTypeMismatch`; and
`TestClientMiscTestSuite/TestListBatchOperations`. Among them,
`TestWorkflowAPIBatchResetClientTestSuite`, whose three failures the
[reset checkpoint](#reset-checkpoint) left to this work, now passes.

All six workflow batch suites repeated these counts, including every
`VisibilityQuery` leaf, on the server used for the
[advanced visibility checkpoint](#advanced-visibility-checkpoint).

### Query converter checkpoint

The visibility suites were measured on 2026-12-12 on macOS, against engine
`69bc7358e71086a937e17f836415594aa934487b`, the query converter change on the
campaign branch `b544aeb2d9bd6cc2c8bcc36ba611501e090b4c8f`, and conformance fork
`e5a7b2fa36fd9b3757872998716fcdefaf312a77`. The server is built with
`cargo build -p tokeirad --features conformance --locked`. Its SHA-256 is
`ec188c0db92e96842cc94319d0122d3b08305e4845a64e43498aa324dbbc0ff2`, the same binary
for every run. The Go toolchain is 1.26.8, the version the fork's `go.mod` names; no
`GOTOOLCHAIN` variable was set.

The `tokeirad` configuration is the one the
[schedules checkpoint](#schedules-checkpoint) describes, and each run used a fresh
process, started and reached as the [reset checkpoint](#reset-checkpoint) shows.

Counts are terminal Go leaf outcomes (pass / fail / skip), excluding parent nodes.
The "before" column is the recorded v1.32.0 baseline
(`.kiro/specs/temporal-v1.32-compatibility/reference/outcomes-v1.32.0.json`). Each
suite produced the same counts in all three runs, and no leaf failed or was skipped
in any of them.

| Suite | Before (P / F / S) | Each of final runs 1–3 (P / F / S) | Checkpoint status |
|---|---:|---:|---|
| `TestWorkflowVisibilityTestSuite` | 1 / 0 / 0 | 1 / 0 / 0 | Clean; unchanged from the recorded run |
| `TestWorkflowAliasSearchAttributeTestSuite` | 2 / 0 / 0 | 2 / 0 / 0 | Clean; unchanged from the recorded run |

`TestWorkflowResetTestSuite` ran once against the same server, fork and
configuration: 11 tests pass and none fails.
`TestRepeatedResets_FailedWorkflowDoesNotDoubleCountFailedMetric` never starts,
because the fork's skip registry (`tests/testcore/tokeira_conformance_skip.go`) now
excludes it, citing the in-process metric capture it reads
(`tests/workflow_reset_test.go:181-199 @ v1.32.0`); the suite runner passes the entry
to `go test -skip`.

#### Query converter after the merge of main

The four visibility suites ran three times each against `tokeirad` built with
`--features conformance --locked` at `52a5b45efc0f7d971ad504b3a60ae8b0456ccd99`,
with conformance fork `af21f04bdc4d134e44e5636489fc955d1635d053`. Each run used
in-memory storage. Counts are terminal tests (pass / fail / skip), excluding
parents. Every test had the same outcome in all three runs.

| Suite | Run 1 | Run 2 | Run 3 |
|---|---:|---:|---:|
| `TestAdvancedVisibilitySuite` | 21 / 0 / 1 | 21 / 0 / 1 | 21 / 0 / 1 |
| `TestAdvancedVisibilitySuiteLegacy` | 21 / 0 / 1 | 21 / 0 / 1 | 21 / 0 / 1 |
| `TestWorkflowVisibilityTestSuite` | 1 / 0 / 0 | 1 / 0 / 0 | 1 / 0 / 0 |
| `TestWorkflowAliasSearchAttributeTestSuite` | 2 / 0 / 0 | 2 / 0 / 0 | 2 / 0 / 0 |

Both advanced entrypoints passed `TestCountGroupByWorkflow` and
`TestCountGroupByNamespaceDivision`. The corpus skipped only
`TestListWorkflow_OrderBy`, which requires Elasticsearch
(`tests/advanced_visibility_test.go:639-643 @ v1.32.0`). The
[registry exclusions](#advanced-visibility-checkpoint) contribute no outcomes.

Both entrypoints used Tokeira's one converter. The harness reported
`TOKEIRA_CONFIG_TEST_UNHONOURED` for `system.visibilityEnableUnifiedQueryConverter`
on all 22 tests in each run. The ordinary entrypoint requests `true` and the
legacy one requests `false` (`tests/advanced_visibility_test.go:58-64,81 @ v1.32.0`).
Tokeira pins the default `true` (`common/dynamicconfig/constants.go:96-101 @ v1.32.0`).

`TestScheduleCountsVisibility` and `TestScheduleNextActionTimeVisibility` each
passed once (1 / 0 / 0 each). The six public workflow batch suites also passed
once each. Their `VisibilityQuery` cases are recorded in the
[batch operations checkpoint](#batch-operations-checkpoint).

The separate `TestAdminBatchRefreshWorkflowTasksTestSuite` run had 0 / 7 / 0
(eight failures including the parent). In
`TestStartAdminBatchOperation_RefreshWorkflowTasks_WithVisibilityQuery` the
visibility count succeeded. The test then expected
`AdminService.StartAdminBatchOperation` to succeed
(`tests/admin_batch_refresh_workflow_tasks_test.go:110-132 @ v1.32.0`).
Tokeira does not serve that RPC. The four argument checks received
`UNIMPLEMENTED` (12) where they expected `INVALID_ARGUMENT` (3)
(`tests/admin_batch_refresh_workflow_tasks_test.go:135-203 @ v1.32.0`). The
[functional test order](functional-test-order.md#out-of-public-scope--do-not-run)
classifies this suite as internal under “Admin / DLQ / internal task”.
The [v1.32.0 findings](../../.kiro/specs/temporal-v1.32-compatibility/reference/FINDINGS-v1.32.0.md#per-suite-comparison)
classify it as `out-of-surface` with disposition `registry-skip`. This run
executed the test and recorded a failure.

On live DSQL, all 190 `tokeira-projection` tests with `dsql-integration` passed
on the merge of main and all 190 passed again after the connection-share
change. Each run used a separate ephemeral cluster, deleted after the run.
Both passed `dsql_cancelled_visibility_start_preserves_next_write`, the sole
failure in the [advanced visibility checkpoint](#advanced-visibility-checkpoint).

### Advanced visibility checkpoint

Measured on 2026-12-12 on macOS against engine
`fcf33c1b079b51886947672ceb152a47f65f88c9` and conformance fork
`ad11d8536af27d18e73b69542304067e01f6e46c`. The server was built with
`cargo build -p tokeirad --features conformance --locked`. Its SHA-256 is
`7d9bd5e6f537bb7d041a6400741f6fbc6a3825c6ea9bebfa44fdc7d6e14052ad`, the same binary
for every run. The Go toolchain is 1.26.8, the version the fork's `go.mod` names.
No `GOTOOLCHAIN` variable was set.

The `tokeirad` configuration is the one the
[schedules checkpoint](#schedules-checkpoint) describes, and each run used a fresh
process, started and reached as the [reset checkpoint](#reset-checkpoint) shows.

Counts are terminal Go leaf outcomes (pass / fail / skip), excluding parent nodes.
The "before" column is the recorded v1.32.0 baseline
(`.kiro/specs/temporal-v1.32-compatibility/reference/outcomes-v1.32.0.json`). Each
suite produced the same counts in all three runs.

| Suite | Before (P / F / S) | Each of final runs 1–3 (P / F / S) | Checkpoint status |
|---|---:|---:|---|
| `TestAdvancedVisibilitySuite` | 19 / 2 / 12 | 21 / 0 / 1 | Clean with one corpus skip |
| `TestAdvancedVisibilitySuiteLegacy` | 19 / 2 / 12 | 21 / 0 / 1 | Clean with one corpus skip |
| `TestWorkflowVisibilityTestSuite` | 1 / 0 / 0 | 1 / 0 / 0 | Clean, unchanged |
| `TestWorkflowAliasSearchAttributeTestSuite` | 2 / 0 / 0 | 2 / 0 / 0 | Clean, unchanged |

Both entrypoints now pass `TestCountGroupByWorkflow` and
`TestCountGroupByNamespaceDivision`, the two failures in each recorded run.
The corpus skips `TestListWorkflow_OrderBy` outside Elasticsearch
(`tests/advanced_visibility_test.go:639-643 @ v1.32.0`). The other 11 recorded
skips per entrypoint cover build ID reachability, scavenging and indexing outside
the V1/V2 versioning scope. The runner passes those registry entries to
`go test -skip`, so they never start and contribute no outcomes.

The legacy entrypoint runs cleanly on the same converter. Tokeira does not honor
the override `system.visibilityEnableUnifiedQueryConverter = false`. The harness
reported `TOKEIRA_CONFIG_TEST_UNHONOURED` on all 22 tests in each legacy run.

In single runs on the same server the six `TestWorkflowAPIBatch*ClientTestSuite`
suites repeated the [batch operations checkpoint](#batch-operations-checkpoint)
counts (3, 3, 3, 5, 4 and 3 passes in table order, including every
`VisibilityQuery` leaf, no failures), and `TestScheduleCountsVisibility` and
`TestScheduleNextActionTimeVisibility` both passed.

The `tokeira-projection` DSQL integration tests ran on an ephemeral DSQL cluster
with the grouping change. All passed except
`dsql_cancelled_visibility_start_preserves_next_write`, which failed identically
without the change. The test asked for one ready connection, below the reservoir
minimum of five, so the store refused to start. It passed in
[both subsequent DSQL runs](#query-converter-after-the-merge-of-main).

### Worker registry checkpoint

Measured on 2026-12-12 on macOS against engine
`fcf33c1b079b51886947672ceb152a47f65f88c9` and conformance fork
`ad11d8536af27d18e73b69542304067e01f6e46c`. The server was built with
`cargo build -p tokeirad --features conformance --locked`. Its SHA-256 is
`7d9bd5e6f537bb7d041a6400741f6fbc6a3825c6ea9bebfa44fdc7d6e14052ad`, the same binary
for every run. The Go toolchain is 1.26.8, the version the fork's `go.mod` names.
No `GOTOOLCHAIN` variable was set.

The `tokeirad` configuration is the one the
[schedules checkpoint](#schedules-checkpoint) describes, and each run used a fresh
process, started and reached as the [reset checkpoint](#reset-checkpoint) shows.

Counts are terminal Go leaf outcomes (pass / fail / skip), excluding parent nodes.
The "before" column is the recorded v1.32.0 baseline
(`.kiro/specs/temporal-v1.32-compatibility/reference/outcomes-v1.32.0.json`). Each
suite produced the same counts in all three runs.

| Suite | Before (P / F / S) | Each of final runs 1–3 (P / F / S) | Checkpoint status |
|---|---:|---:|---|
| `TestWorkerRegistryTestSuite` | 6 / 1 / 0 | 7 / 0 / 0 | Clean |

`TestWorkerRegistry_CountWorkers`, the only failure in the recorded run, passed
in all three runs.

### Time-skipping checkpoint

Measured on 2026-12-12 on macOS against engine
`fcf33c1b079b51886947672ceb152a47f65f88c9` and conformance fork
`ad11d8536af27d18e73b69542304067e01f6e46c`. The server was built with
`cargo build -p tokeirad --features conformance --locked`. Its SHA-256 is
`7d9bd5e6f537bb7d041a6400741f6fbc6a3825c6ea9bebfa44fdc7d6e14052ad`, the same binary
for every run. The Go toolchain is 1.26.8, the version the fork's `go.mod` names.
No `GOTOOLCHAIN` variable was set.

The `tokeirad` configuration is the one the
[schedules checkpoint](#schedules-checkpoint) describes, and each run used a fresh
process, started and reached as the [reset checkpoint](#reset-checkpoint) shows.

Counts are terminal Go leaf outcomes (pass / fail / skip), excluding parent nodes.
The "before" column is the recorded v1.32.0 baseline
(`.kiro/specs/temporal-v1.32-compatibility/reference/outcomes-v1.32.0.json`). Each
suite produced the same counts in all three runs.

| Suite | Before (P / F / S) | Each of final runs 1–3 (P / F / S) | Checkpoint status |
|---|---:|---:|---|
| `TestTimeSkippingTestSuite` | 1 / 13 / 0 | 1 / 0 / 0 | Clean, 13 registry exclusions |
| `TestTimeSkippingFastForwardFunctionalSuite` | 0 / 10 / 0 | 0 / 0 / 0 | Passes empty, 10 registry exclusions |
| `TestTimeSkippingPropagationTestSuite` | 0 / 12 / 0 | 0 / 0 / 0 | Passes empty, 12 registry exclusions |

The corpus ran and passed `TestTimeSkipping_FeatureDisabled` each time. The
35 registry entries cite `frontend.WorkflowTimeSkippingEnabled`, off by default
(`common/dynamicconfig/constants.go:3639-3643 @ v1.32.0`). The runner passes
those entries to `go test -skip`. The other 13 tests in the first suite and all
10 and 12 tests in the other two never start, so none contributes a skip outcome.

### Completion pagination and worker commands checkpoint

Measured on 2026-12-14 against `tokeirad` built with `--features conformance`
at `ed94579a279dd2394fa37fc6252142ec1db3472c` and the v1.32.0 conformance
fork at `af21f04b`. Each suite produced the same results in three runs.

Counts are terminal Go test outcomes (pass / fail / skip). The
[v1.32.0 baseline](../../.kiro/specs/temporal-v1.32-compatibility/reference/outcomes-v1.32.0.json)
also has four unfinished tests in `TestWorkerCommandsTaskSuite`. No test
was unfinished in the three runs.

| Suite | Before (P / F / S) | Each of final runs 1–3 (P / F / S) | Checkpoint status |
|---|---:|---:|---|
| `TestWorkflowCompletionPaginationTestSuite` | 0 / 10 / 0 | 2 / 0 / 6 | Clean, six registry skips and three excluded subtests |
| `TestWorkerCommandsTaskSuite` | 0 / 3 / 0 | 0 / 0 / 0 | Passes empty, seven registry exclusions |
| `TestDispatchCancelToWorkerWithEagerActivity` | 0 / 1 / 0 | 0 / 0 / 0 | Excluded by the registry before it starts |

`TestPaginationDisabledRejected` and `TestBufferLimits` passed each time.
The fork's `tests/testcore/tokeira_conformance_skip.go:226-234` cites nine
tests that require `history.enableWorkflowTaskCompletionPagination`, off by
default (`common/dynamicconfig/constants.go:1808-1813 @ v1.32.0`). Six started
and reported skips. The three subtests of `TestBufferLimits` never started,
so the log counts one pass for `TestBufferLimits` and no skips for its children.

The seven worker command tests and the eager activity test require
`system.enableCancelActivityWorkerCommand`. With its default of `false`,
Temporal sends no cancellation command to the worker
(`common/dynamicconfig/constants.go:208-212` and
`service/history/workflow/task_generator.go:583-586 @ v1.32.0`).
The fork's registry excludes all eight before they start
(`tests/testcore/tokeira_conformance_skip.go:235-242`).

The three [time-skipping suites](#time-skipping-checkpoint) also matched
their recorded results in all three runs. Only `TestTimeSkipping_FeatureDisabled`
ran and passed. The registry excluded the same 35 tests.

### Standalone activities checkpoint

Each of three runs gave **465 pass / 1 fail / 6 skip / 0 unfinished**. The same
tests had the same outcomes in every run. Each suite ran against a fresh
`tokeirad` built with `--features conformance` at
`f7632349d053ad912fe883d307e8fee3b2f7a98a`, using the v1.32.0 conformance
fork at `af21f04b`.

Counts are **pass / fail / skip / unfinished** per run. Only terminal tests
count. A failing suite and its failing subtest contribute one failure. Tests
excluded before they start contribute no outcome. The baseline uses the same
rule on the [v1.32.0 outcomes](../../.kiro/specs/temporal-v1.32-compatibility/reference/outcomes-v1.32.0.json).

| Suite | Baseline | Each of three runs |
|---|---:|---:|
| `TestStandaloneActivityTestSuite` | 1 / 268 / 3 / 0 | 173 / 0 / 4 / 0 |
| `TestActivityParityTestSuite` | 24 / 60 / 1 / 99 | 206 / 0 / 1 / 0 |
| `TestActivityTestSuite` | 9 / 0 / 0 / 0 | 9 / 0 / 0 / 0 |
| `TestActivityClientTestSuite` | 5 / 0 / 0 / 0 | 5 / 0 / 0 / 0 |
| `TestActivityApiRulesClientTestSuite` | 4 / 0 / 0 / 0 | 4 / 0 / 0 / 0 |
| `TestActivityApiPauseClientTestSuite` | 8 / 9 / 1 / 0 | 17 / 0 / 1 / 0 |
| `TestActivityApiResetClientTestSuite` | 9 / 13 / 0 / 0 | 22 / 0 / 0 / 0 |
| `TestActivityApiUpdateClientTestSuite` | 4 / 4 / 0 / 0 | 8 / 0 / 0 / 0 |
| `TestActivityUpdateExecutionOptionsApi` | 0 / 4 / 0 / 0 | 4 / 0 / 0 / 0 |
| `TestActivityApiBatchUpdateOptionsClientTestSuite` | 2 / 1 / 0 / 0 | 3 / 0 / 0 / 0 |
| `TestActivityAPIBatchResetClientTestSuite` | 0 / 5 / 0 / 0 | 4 / 1 / 0 / 0 |
| `TestActivityApiBatchUnpauseClientTestSuite` | 4 / 0 / 0 / 0 | 4 / 0 / 0 / 0 |
| `TestActivityAPIBatchCancelClientTestSuite` | 0 / 4 / 0 / 0 | 1 / 0 / 0 / 0 |
| `TestActivityAPIBatchDeleteClientTestSuite` | 0 / 4 / 0 / 0 | 1 / 0 / 0 / 0 |
| `TestActivityAPIBatchTerminateClientTestSuite` | 0 / 9 / 0 / 0 | 3 / 0 / 0 / 0 |
| `TestActivityAPIBatchSecurityTestSuite` | 0 / 1 / 0 / 0 | 1 / 0 / 0 / 0 |
| `TestActivityApiPause_AttributesToActivityInContextMetadata` | 0 / 1 / 0 / 0 | 0 / 0 / 0 / 0 |

**Batch start validation.** `TestActivityBatchReset_Failed` expects
`INVALID_ARGUMENT` for a deletion batch with visibility query `()`
(`tests/activity_api_batch_reset_test.go:564-576 @ v1.32.0`). The measured
server accepted it. Temporal checks syntax before starting the batch
(`service/frontend/workflow_handler.go:5765-5772 @ v1.32.0`). This test passes
on the separate build with the syntax check in `validate_start_batch_request`
from [batch start validation](../../.kiro/specs/v132-batch-operations-and-workers/tasks.md).
The counts above keep the measured failure.

**Default refusals and reserved queues.** The cancel, delete and terminate
cases of `TestBatchOperationsForStandaloneActivitiesDisabled` and both cases of
`TestCallbacksDisabled` passed every time. The pass for
`TestScheduleActivityOnPerNSTQ_Blocked` belongs to the
[reserved per-namespace queue change](../../.kiro/specs/v132-lifecycle-fidelity/tasks.md).

**Metrics.** All 36 named [standalone and parity cases](../../.kiro/specs/v132-standalone-activities/tasks.md)
passed, including the seven `TestMetrics` and `TestScheduleToStartMetric` cases
for termination, timeouts and first and retry attempts with queue breakdown
on and off. The fork includes the metrics and tag mappings from `7f1e5624`.

**Skips and exclusions.** The standalone registry reports four skips for
`TestCallbacks`, `TestPauseActivityExecution`, `TestUnpauseActivityExecution`
and `TestResetActivityExecution`. These need callbacks or standalone operator
commands enabled (`chasm/lib/activity/config.go:37-47 @ v1.32.0`).
The corpus itself skips parity's `TestUnpauseWithoutPause/WorkflowActivity`
and the pause suite's `execution-api/TestActivityPauseApi_WithReset`
(`tests/activity_parity_test.go:529-534` and
`tests/activity_api_pause_test.go:551-555 @ v1.32.0`).
The registry excludes the context metadata entrypoint before it starts.
It needs `frontend.contextMetadataSetTrailer` enabled at startup, which defaults
to false (`tests/activity_api_pause_test.go:980-990`, `service/frontend/fx.go:521-526`
and `common/dynamicconfig/constants.go:869-873 @ v1.32.0`).

### Lifecycle and batch checkpoint

Every terminal test in the 43 suites had the same outcome in all three runs.
Each run had **754 pass / 8 fail / 26 skip / 11 unfinished**. Each suite
used a fresh `tokeirad` built with `--features conformance` at
`6ef121a60cfc5c03bcf5dc1941faefe293fb5f5a` and the v1.32.0 conformance
fork at `af21f04b`.

Counts are **pass / fail / skip / unfinished**. A test with subtests
contributes only its terminal descendants. A test that starts without a
result counts as unfinished. An exclusion before the test starts contributes
no outcome. The [v1.32.0 baseline](../../.kiro/specs/temporal-v1.32-compatibility/reference/outcomes-v1.32.0.json)
uses the same counting rule.

The eight schedule suites ran once more on `tokeirad` built with
`--features conformance` at `c4d6602c` with fork `af21f04b`. Every terminal
outcome matched the three runs below. Including parent tests, the runner
reported 50 passes for `TestScheduleV1`, 65 for `TestScheduleCHASM` and
one for each of the other six suites. The terminal counts were **109 pass /
0 fail / 11 skip / 0 unfinished**.

| Suite | Baseline | Each of three runs |
|---|---:|---:|
| `TestWorkflowTypeEncodingSuite` | 16 / 0 / 0 / 0 | 16 / 0 / 0 / 0 |
| `TestPrematureEosTestSuite` | 1 / 0 / 0 / 0 | 1 / 0 / 0 / 0 |
| `TestRelayTaskTestSuite` | 1 / 0 / 0 / 0 | 1 / 0 / 0 / 0 |
| `TestHttpApiTestSuite` | 5 / 3 / 0 / 2 | 9 / 1 / 0 / 0 |
| `TestNilSearchAttributeSuite` | 4 / 2 / 0 / 0 | 6 / 0 / 0 / 0 |
| `TestSignalWithStartFromWorkflowTestSuite` | 0 / 1 / 1 / 11 | 0 / 1 / 1 / 11 |
| `TestSignalWorkflowTestSuiteChasm` | 11 / 0 / 0 / 0 | 11 / 0 / 0 / 0 |
| `TestActivityAPIBatchSecurityTestSuite` | 0 / 1 / 0 / 0 | 1 / 0 / 0 / 0 |
| `TestScheduleV1` | 36 / 8 / 5 / 0 | 45 / 0 / 1 / 0 |
| `TestScheduleCHASM` | 4 / 13 / 1 / 40 | 58 / 0 / 10 / 0 |
| `TestScheduleCountsVisibility` | 0 / 1 / 0 / 0 | 1 / 0 / 0 / 0 |
| `TestScheduleNextActionTimeVisibility` | 0 / 1 / 0 / 0 | 1 / 0 / 0 / 0 |
| `TestScheduleFarFutureActionTimes` | 1 / 0 / 0 / 0 | 1 / 0 / 0 / 0 |
| `TestScheduleManyCalendars` | 0 / 1 / 0 / 0 | 1 / 0 / 0 / 0 |
| `TestMirroredIncludeExcludeSpec` | 0 / 1 / 0 / 0 | 1 / 0 / 0 / 0 |
| `TestMirroredIncludeExcludeSpecOnUpdate` | 0 / 1 / 0 / 0 | 1 / 0 / 0 / 0 |
| `TestPauseWorkflowExecutionSuite` | 1 / 23 / 0 / 0 | 2 / 5 / 0 / 0 |
| `TestStandaloneActivityTestSuite` | 1 / 268 / 3 / 0 | 173 / 0 / 4 / 0 |
| `TestActivityParityTestSuite` | 24 / 60 / 1 / 99 | 206 / 0 / 1 / 0 |
| `TestActivityTestSuite` | 9 / 0 / 0 / 0 | 9 / 0 / 0 / 0 |
| `TestActivityClientTestSuite` | 5 / 0 / 0 / 0 | 5 / 0 / 0 / 0 |
| `TestNexusAPIValidationTestSuite` | 15 / 1 / 0 / 0 | 15 / 1 / 0 / 0 |
| `TestQueryWorkflowSuite` | 8 / 0 / 1 / 0 | 8 / 0 / 0 / 0 |
| `TestTaskQueueSuite` | 6 / 3 / 8 / 0 | 7 / 0 / 4 / 0 |
| `TestPollerScalingFunctionalSuite` | 4 / 0 / 0 / 0 | 4 / 0 / 0 / 0 |
| `TestTaskQueueStats_Pri_Suite` | 0 / 12 / 0 / 7 | 7 / 0 / 1 / 0 |
| `TestPrioritySuite` | 3 / 0 / 0 / 0 | 3 / 0 / 0 / 0 |
| `TestFairnessSuite` | 1 / 0 / 4 / 0 | 1 / 0 / 0 / 0 |
| `TestFairnessAutoEnableSuite` | 1 / 0 / 4 / 0 | 1 / 0 / 1 / 0 |
| `TestWorkflowAPIBatchCancelClientTestSuite` | 0 / 3 / 0 / 0 | 3 / 0 / 0 / 0 |
| `TestWorkflowAPIBatchDeleteClientTestSuite` | 0 / 3 / 0 / 0 | 3 / 0 / 0 / 0 |
| `TestWorkflowAPIBatchResetClientTestSuite` | 0 / 3 / 0 / 0 | 3 / 0 / 0 / 0 |
| `TestWorkflowAPIBatchSignalClientTestSuite` | 1 / 4 / 0 / 0 | 5 / 0 / 0 / 0 |
| `TestWorkflowAPIBatchTerminateClientTestSuite` | 0 / 4 / 0 / 0 | 4 / 0 / 0 / 0 |
| `TestWorkflowAPIBatchUpdateOptionsClientTestSuite` | 0 / 3 / 0 / 0 | 3 / 0 / 0 / 0 |
| `TestActivityAPIBatchCancelClientTestSuite` | 0 / 4 / 0 / 0 | 1 / 0 / 0 / 0 |
| `TestActivityAPIBatchDeleteClientTestSuite` | 0 / 4 / 0 / 0 | 1 / 0 / 0 / 0 |
| `TestActivityAPIBatchResetClientTestSuite` | 0 / 5 / 0 / 0 | 5 / 0 / 0 / 0 |
| `TestActivityAPIBatchTerminateClientTestSuite` | 0 / 9 / 0 / 0 | 3 / 0 / 0 / 0 |
| `TestActivityApiBatchUnpauseClientTestSuite` | 4 / 0 / 0 / 0 | 4 / 0 / 0 / 0 |
| `TestActivityApiBatchUpdateOptionsClientTestSuite` | 2 / 1 / 0 / 0 | 3 / 0 / 0 / 0 |
| `TestDeploymentVersionSuite` | 60 / 5 / 1 / 0 | 65 / 0 / 0 / 0 |
| `TestWorkerDeploymentSuite` | 56 / 0 / 5 / 0 | 56 / 0 / 3 / 0 |

**Batch queries and schedules.** All 21 workflow batch tests passed.
`TestActivityBatchReset_Failed` also passed. The malformed deletion query
`()` gets `INVALID_ARGUMENT` at batch start
(`tests/activity_api_batch_reset_test.go:564-576` and
`service/frontend/workflow_handler.go:5761-5772 @ v1.32.0`).
Both mirrored-calendar tests passed with the requested limit of 1,000.
They check that listing matching times returns an error after creation
and after an update (`tests/schedule_test.go:5238-5267,5272-5314 @ v1.32.0`).

**HTTP.** All four basics tests passed with the fork's synchronized history
read. Each requires an `HTTPServiceRequests` sample of one for
`StartWorkflowExecution` with the test's namespace
(`tests/http_api_test.go:90-114 @ v1.32.0`). The only failure,
`TestHTTPAPIHeaders`, expects `1.32.0` and receives the advertised `1.31.0`
(`tests/http_api_test.go:361 @ v1.32.0`). The
[lifecycle requirement for the HTTP header](../../.kiro/specs/v132-lifecycle-fidelity/requirements.md#requirement-17-suites-kept-clean)
classifies it as `expected-until-flip`.

**Workflow pause.** `TestPauseWorkflowExecutionRequestValidation` and
`TestUnpauseWorkflowExecutionRequestValidation` passed. The five failures
all wait for the `TemporalPauseInfo` search attribute
(`tests/pause_workflow_execution_test.go:2290-2303 @ v1.32.0`).
The [lifecycle requirement for the paused path](../../.kiro/specs/v132-lifecycle-fidelity/requirements.md#requirement-11-pause-behaviour-outside-this-campaign)
leaves these fixes outside the compatibility claim.

- `TestPauseUnpauseWorkflowExecution`
- `TestPauseWorkflowAndActivity`
- `TestPauseWorkflowExecutionAlreadyPaused`
- `TestQueryWorkflowWhenPaused`
- `TestUnpauseWorkflowKeepsActivityPaused`

**Nexus.** Two failures belong to `v132-nexus`.

- `TestNexusStartOperation_WithNamespaceAndTaskQueue_NamespaceNotFound`
  gets the expected error. Its `nexus_requests` sample lacks
  `service_name=frontend`, required by the
  [namespace-not-found metric](../../.kiro/specs/v132-nexus/requirements.md#requirement-6-endpoint-not-found-answers)
  (`tests/nexus_api_validation_test.go:39-56 @ v1.32.0`).
- `TestIDReusePolicy_AllowDuplicateFailedOnly` gets
  `nexus endpoint not found: __temporal_system`. All three runs also report
  `history.enableSignalWithStartFromWorkflow` as an unsupported override. The
  [system endpoint command](../../.kiro/specs/v132-nexus/requirements.md#requirement-4-system_endpoint-at-command-time)
  bypasses the registry and [signal-with-start runs inside the engine](../../.kiro/specs/v132-nexus/requirements.md#requirement-5-sws_operation-at-execution-time)
  (`components/nexusoperations/workflow/commands.go:52-61` and
  `components/nexusoperations/executors.go:274-276 @ v1.32.0`).
  The test process panicked after the failure, leaving 11 siblings unfinished.
  The corpus skips `TestBothWorkflowsVisibleAfterSWSFromWorkflow` for its SDK
  dependency (`tests/signal_with_start_from_workflow_test.go:684 @ v1.32.0`).

**Task queues.** The four rate-limit skips and one fairness auto-enable skip
come from the corpus (`tests/task_queue_test.go:280,577,624,677` and
`tests/priority_fairness_test.go:847 @ v1.32.0`). The statistics suite
reports one cache-lifetime skip. The fork excludes seven scenarios that
force forwarding or asynchronous matching, both AdminService user-data
tests and one multiple-task statistics check before they start
(`tests/testcore/tokeira_conformance_skip.go:37-44,324-326` at `af21f04b`).
The check accepts the first queue matching either name or type. Two types
share a name, so Go map order can change which backlog a retry reads
(`tests/task_queue_stats_test.go:1505-1523` and
`service/worker/workerdeployment/client.go:1746-1754 @ v1.32.0`).

**Other skips and exclusions.** The [schedule](#schedules-checkpoint) and
[standalone activity](#standalone-activities-checkpoint) results account for
11 schedule skips, four standalone skips and one parity skip. The worker
deployment suite has three native skips
(`tests/worker_deployment_test.go:321,2169,3853 @ v1.32.0`).
The fork excludes `TestQueryWorkflow_NonStickyMultiPageHistory` before it
starts, accounting for the absent baseline skip. All eight active query tests
pass. The two schedule pause interaction suites are registry exclusions
outside the 43 measured suites (`tests/testcore/tokeira_conformance_skip.go:118,173-174`
at `af21f04b`).

## Tier-2 functional corpus — cluster status

From the canonical run (corpus @ v1.31.0; 100 entrypoints; 1501 per-test outcomes: 1194 fail / 267
unfinished / 19 pass / 21 skip at the 2026-06-09 baseline, then targeted fixes below).

| Cluster | Area | State | Measured | What remains |
|---------|------|:-----:|:--------:|--------------|
| C4a | Nexus endpoint admin CRUD | ✅ | Tier 7.35: 54 corpus outcomes pass, 0 fail, 0 skip; 13 edge tests | Author proptests P1–P4. |
| C5a | Completion-callback admission validation | ✅ | `TestCallbacksSuiteHSM` validation leaves 6/6 green twice | Conformance overrides exercise `allowedAddresses`; production address-policy configuration remains an explicit bounded deviation. |
| C5b | Other admission validators (links, …) | ✅ | done | Residuals driven by a corpus re-run. |
| C6 | Over-rejection (cron, nil/empty SA+memo) | ✅ | done | Full corpus re-run pending. |
| C1 | Standalone / first-class activity RPCs | ✅ | Tier 6.33: **174 pass / 0 fail / 0 native skips / 0 unfinished**, with 3 existing registry exclusions; CHASM stage 16 rerun on 2026-09-17 | Input-size and cancellation/termination reason-size override cases remain excluded until the suite is rerun; `payload-admission-limits` now enforces `limit.blobSize.error` and wires its override for the harness. |
| C2 | Worker deployment / versioning | ✅ | Tier 8.39 `TestWorkerDeploymentSuite`: 57 pass / 0 fail / 3 corpus-native skips; Tier 8.40 `TestDeploymentVersionSuite`: 64 active methods pass / 0 fail / 1 exact classified exclusion; Tier 8.41 `TestVersioning3FunctionalSuite`: 319 pass / 0 fail / 4 corpus-native skips plus 33 exact internal-topology exclusions; Tier 8.42 `TestWorkerRegistryTestSuite`: 7 pass / 0 fail / 0 skip; all clean twice | The 406-test `TestVersioningFunctionalSuite` enabled path is out of surface per the resolved V1/V2 decision (`.kiro/specs/worker-deployments/reference/v1-v2-conformance-decision.md`); stock-default rejection behavior is covered separately. |
| C3 | Visibility list/query + search attributes | ✅ | Advanced Visibility unified + legacy: 40 active leaves pass, 0 fail, 2 corpus-native skips; 22 deprecated enabled-path exclusions | Tier 4.24 clean twice consecutively in both converter modes. `ORDER BY` self-skips because the corpus limits it to Elasticsearch. The 11 V1/V2 enabled-path methods per mode are excluded by the resolved stock-default Worker Versioning decision; shared `WorkerVersionStamp`/`BuildIds` fidelity remains active and passes. |
| C4b | Nexus operation execution / task transport | ✅ | Tier 7.37 `TestNexusWorkflowTestSuite` clean twice; Tier 7.38 both `TestNexusApiTestSuite` failure modes clean twice with 39 outcomes each, 0 fail | Full corpus re-run pending. |
| C7 | Lifecycle / describe `NotFound` | ⏸ | — | Re-triage after C1–C4 (many are cascades). |
| C9 | `unfinished` panic siblings | ⬜ | 0/267 | Fix the entrypoint panic; 267 siblings then resolve to real pass/fail. |
| C8 | Internal-surface / admin-service tests | ⛔ | — | Out of public scope by construction. |

**Biggest unknown (unmeasured denominator):** C9 (267 unfinished). Until these are measured, the
overall conformance percentage is **not** known — establishing that real denominator is the next
audit priority.

**Order of attack:** C3 (cheap re-run) → C9 (panic fix, reclassifies 267) → C7 (re-triage).
Done within their recorded scope: C1, C2, C4a, C4b, C5a, C5b, C6.

## Drive-to-green ledger (suite-by-suite, per `functional-test-order.md`)

Fix-to-green campaign (`docs/HANDOVER-functional-conformance.md`, retired to git history): a suite is **clean** when every
test is green or a classified skip with a cited registry reason — zero unclassified non-pass.

**2026-09-06 dependency-update verification:** All 45 previously CLEAN tiers were rerun.
Against the [v0.1.0 release baseline](corpus-evidence.md), all 64 test-bearing entrypoints
match their recorded outcome totals: 1,261 Go pass outcomes, 22 corpus-native skips,
106 existing registry exclusions, and zero fail or unfinished outcomes. The measured engine
was `632b46a87c702e69ff76ef41ec9cfe420ce36b91`; the comparison uses the release baseline's
scope and counting conventions.

**2026-09-17 CHASM extension stage 16 verification:** `TestStandaloneActivityTestSuite`
was rerun against engine `28d0b3afdaac280556e59a5fbb464d26293a4f5b` (the merged
native-visibility slice), built with `cargo build -p tokeirad --features conformance
--locked`. The isolated corpus export was conformance-fork commit
`423ae614e3f471de696e2c890ff0cb05236b0a88`, with Go 1.26.2. The suite file is
unchanged from Temporal v1.31.0: Git blob
`e04cf84f26c556929d259affc66d4e2f37ac80e8` in both the tag and the fork.
The existing runner bootstrap supplied a fresh in-memory server for every run,
with default policy gates and its usual HTTP forwarded-header configuration.
The upstream suite enabled CHASM/standalone activities through the existing live
override bridge; the standalone-activity callback gate stayed at its default.

Both consecutive runs with `TOKEIRA_CONFORMANCE_WIRE_COVERAGE=1` returned
**174 pass / 0 fail / 0 native
skips / 0 unfinished**, with identical test identities/outcomes and the same **52
observed RPC/status pairs**; poll/describe call counts varied. Two preceding runs
also returned the identical 174 passing outcomes, but did not enable wire capture.
The tested binary's SHA-256 is
`34037c760b52a77e9ecec52ed9183d76a8511b8456102ccc6f64fffabc691852`.
Raw events, distilled outcomes, server logs, wire records, runner source, and run
metadata are retained locally under `artifacts/chasm-stage16-20260917/` (gitignored).
The evidence manifest `evidence-sha256.json` has SHA-256
`27f20885fb24a92e15a144b3010245ddd67daf167435ee58c390eb9037799305`.

The JSON-capturing wrapper used the shared runner's bootstrap and teardown and the
unchanged `ConformanceSkipRegexp`, invoking `go test ./tests/ -tags test_dep -count=1
-parallel=1 -timeout 8m -json -run '^TestStandaloneActivityTestSuite$' -skip <registry-regexp>`.
The existing `tokeira_conformance_ledger` distiller accounts for parent tests and
nested subtests, so **174 is an outcome count, not a count of leaf methods**. The
three unchanged registry exclusions are `TestStart/RequestValidations/InputTooLarge`,
`TestRequestCancel/RequestValidations/ReasonTooLong`, and
`TestTerminate/RequestValidations/ReasonTooLong`, all under that suite. They require
the `limit.blobSize.error` override, which was unenforced for this run; the
`payload-admission-limits` spec has since wired it for the harness, and the leaves
stay excluded until the suite is rerun with it. Excluded leaves emit no test outcome and
are counted separately from native skips, matching the [release evidence](corpus-evidence.md).
This rerun covers the public standalone-activity corpus on in-memory storage;
live DSQL and embedded snapshot recovery are outside its evidence.

The [lifecycle and batch checkpoint](#lifecycle-and-batch-checkpoint) reports
three runs on server `6ef121a6` and fork `af21f04b` for rows 1.3,
2.10, 4.29, 5.30, 6.33, the batch update in 6.34, 7.36, 8.39–40, 9.43,
10.45, 11.46–47, 11.68–71, 12.54–56, 13.61–62, 13.73, 14.63–64, 14.75
and 15.66. Each of these rows gives the combined terminal counts per run.
The additional run on `c4d6602c` confirmed rows 5.30 and 12.54–56.

| Tier | Suite | Result | Date | Notes |
|------|-------|--------|------|-------|
| 15.66 | `TestSignalWithStartFromWorkflowTestSuite` | **0 pass / 1 fail / 1 skip / 11 unfinished** | — | `TestIDReusePolicy_AllowDuplicateFailedOnly` cannot find `__temporal_system` (`v132-nexus`). The test process panics and leaves 11 siblings unfinished. |
| 14.75 | `TestActivityAPIBatchResetClientTestSuite` + `TestActivityApiBatchUnpauseClientTestSuite` | **9 pass / 0 fail / 0 skip / 0 unfinished** | — | All five reset and four unpause tests pass, including `TestActivityBatchReset_Failed` with its malformed query. |
| 14.64 | `TestActivityAPIBatchCancelClientTestSuite` + `TestActivityAPIBatchDeleteClientTestSuite` + `TestActivityAPIBatchTerminateClientTestSuite` | **5 pass / 0 fail / 0 skip / 0 unfinished** | — | The three default refusals pass. Termination passes two more tests. |
| 14.63 | `TestActivityParityTestSuite` | **206 pass / 0 fail / 1 skip / 0 unfinished** | — | The seven named metrics cases pass. The corpus skips `TestUnpauseWithoutPause/WorkflowActivity`. |
| 13.74 | `TestActivityApiPauseClientTestSuite` | **17 pass / 0 fail / 1 skip / 0 unfinished** | — | The execution API has no reset flag on unpause. The corpus skips that [case](#standalone-activities-checkpoint). |
| — | `TestActivityApiPause_AttributesToActivityInContextMetadata` | **0 pass / 0 fail / 0 skip / 0 unfinished** | — | The [registry exclusion](#standalone-activities-checkpoint) for the startup trailer setting prevents this test from starting. |
| 13.73 | `TestActivityAPIBatchSecurityTestSuite` | **1 pass / 0 fail / 0 skip / 0 unfinished** | — | `TestScheduleActivityOnPerNSTQ_Blocked` passes under the [reserved queue rule](../../.kiro/specs/v132-lifecycle-fidelity/requirements.md). |
| 13.62 | `TestWorkflowAPIBatchResetClientTestSuite` + `TestWorkflowAPIBatchSignalClientTestSuite` + `TestWorkflowAPIBatchUpdateOptionsClientTestSuite` | **11 pass / 0 fail / 0 skip / 0 unfinished** | — | Reset, signal and update options pass three, five and three tests respectively. |
| 13.61 | `TestWorkflowAPIBatchCancelClientTestSuite` + `TestWorkflowAPIBatchDeleteClientTestSuite` + `TestWorkflowAPIBatchTerminateClientTestSuite` | **10 pass / 0 fail / 0 skip / 0 unfinished** | — | Cancel, delete and terminate pass three, three and four tests respectively. |
| 13.60 | `TestActivityUpdateExecutionOptionsApi` | **4 pass / 0 fail / 0 skip / 0 unfinished** | — | All four execution options tests pass in each [run](#standalone-activities-checkpoint). |
| 13.59 | `TestTimeSkippingPropagationTestSuite` | **0 pass / 0 fail / 0 skip** | 2026-12-14 | Three [repeat runs](#completion-pagination-and-worker-commands-checkpoint) match the [time-skipping checkpoint](#time-skipping-checkpoint). The registry excludes all 12 tests before they start. |
| 12.58 | `TestTimeSkippingFastForwardFunctionalSuite` | **0 pass / 0 fail / 0 skip** | 2026-12-14 | Three [repeat runs](#completion-pagination-and-worker-commands-checkpoint) match the [time-skipping checkpoint](#time-skipping-checkpoint). The registry excludes all 10 tests before they start. |
| 12.57 | `TestScheduleCHASMWorkflowPauseInteraction` + `TestScheduleV1WorkflowPauseInteraction` | **0 pass / 0 fail / 0 skip / 0 unfinished** | — | The fork excludes both entrypoints before they start under the [workflow pause policy](../../.kiro/specs/v132-lifecycle-fidelity/requirements.md#requirement-11-pause-behaviour-outside-this-campaign). Neither is among the 43 measured suites. [Checkpoint](#lifecycle-and-batch-checkpoint). |
| 12.56 | `TestScheduleCountsVisibility` + `TestScheduleNextActionTimeVisibility` | **2 pass / 0 fail / 0 skip / 0 unfinished** | — | Both schedule visibility filters pass. |
| 12.55 | `TestScheduleFarFutureActionTimes` + `TestScheduleManyCalendars` | **2 pass / 0 fail / 0 skip / 0 unfinished** | — | The distant action and many-calendar cases both pass. |
| 12.54 | `TestMirroredIncludeExcludeSpec` + `TestMirroredIncludeExcludeSpecOnUpdate` | **2 pass / 0 fail / 0 skip / 0 unfinished** | — | Listing matching times returns an error for mirrored calendars on create and update. |
| 11.71 | `TestTaskQueueStats_Pri_Suite` | **7 pass / 0 fail / 1 skip / 0 unfinished** | — | All seven active statistics tests pass. The cache test reports a skip. Seven forced matching scenarios and one order-dependent queue check are excluded before they start. |
| 11.70 | `TestPauseWorkflowExecutionSuite` | **2 pass / 5 fail / 0 skip / 0 unfinished** | — | Both request validation tests pass. Five tests wait for `TemporalPauseInfo` on the paused path, outside the `v132-lifecycle-fidelity` claim. |
| 11.69 | `TestPrematureEosTestSuite` + `TestRelayTaskTestSuite` | **2 pass / 0 fail / 0 skip / 0 unfinished** | — | The history pagination and relay retry tests both pass. |
| 11.68 | `TestNilSearchAttributeSuite` | **6 pass / 0 fail / 0 skip / 0 unfinished** | — | All nil search attribute cases pass. |
| 11.52 | `TestTimeSkippingTestSuite` | **1 pass / 0 fail / 0 skip** | 2026-12-14 | Three [repeat runs](#completion-pagination-and-worker-commands-checkpoint) match the [time-skipping checkpoint](#time-skipping-checkpoint). Only `TestTimeSkipping_FeatureDisabled` runs and passes. The registry excludes 13 tests. |
| 11.51 | `TestDispatchCancelToWorkerWithEagerActivity` | **0 pass / 0 fail / 0 skip** | 2026-12-14 | In all three [runs](#completion-pagination-and-worker-commands-checkpoint), the registry excludes this test before it starts because worker cancellation commands are disabled by default. |
| 11.50 | `TestWorkerCommandsTaskSuite` | **0 pass / 0 fail / 0 skip** | 2026-12-14 | In all three [runs](#completion-pagination-and-worker-commands-checkpoint), the registry excludes all seven tests before they start. |
| 11.49 | `TestWorkflowCompletionPaginationTestSuite` | **2 pass / 0 fail / 6 skip** | 2026-12-14 | `TestPaginationDisabledRejected` and `TestBufferLimits` pass in all three [runs](#completion-pagination-and-worker-commands-checkpoint). Six tests report registry skips. Three buffer limit subtests never start. |
| 11.47 | `TestSignalWorkflowTestSuiteChasm` | **11 pass / 0 fail / 0 skip / 0 unfinished** | — | All CHASM signal delivery cases pass. |
| 11.46 | `TestWorkflowTypeEncodingSuite` | **16 pass / 0 fail / 0 skip / 0 unfinished** | — | All workflow type encoding cases pass. |
| 10.45 | `TestPrioritySuite` + `TestFairnessSuite` + `TestFairnessAutoEnableSuite` | **5 pass / 0 fail / 1 skip / 0 unfinished** | — | Priority passes three tests. Each fairness suite passes one. The corpus skips one auto-enable case. |
| 9.44 | `TestClientMiscTestSuite` + `TestClientDataConverterTestSuite` | ✅ **CLEAN — 26 pass / 0 fail / 3 corpus-native skips** (2× consecutive fresh-process runs) | 2026-07-23 | Ground truth from `common/dynamicconfig/constants.go`, `service/history/api/respondworkflowtaskcompleted/workflow_size_checker.go`, `service/history/api/command_attr_validator.go`, `service/history/api/recordworkflowtaskstarted/api.go`, `service/history/workflow/workflow_task_state_machine.go`, `service/history/workflow/mutable_state_impl.go`, `service/history/transfer_queue_active_task_executor.go`, `service/matching/matching_engine.go`, and `service/worker/batcher/activities.go @ v1.31.0` established five distinct fixes. WFT completion now receives live, explicit limits for pending child workflows, activities, external signals, and cancellation requests; the pure stateless kernel checks provisional transition-builder state, rejects atomically at the exact boundary, and authors the four exact failure causes through the existing runtime invalid-command seam. ScheduleActivity timeout and task-queue normalization moved from the edge into the pure kernel so history, state, dispatch, and timeout tracking share one deterministic decision. Sticky affinity no longer expires from elapsed wall time or mutating storage reads: storage derives both destinations, the volatile broker uses recent/active poller observations for immediate normal fallback, and affinity clears only when a fallback task actually starts on another queue; query deadlines are freshly derived at enqueue. Successful WFT completions durably evolve the current run's first-observation auto-reset points on both hot apply and replay, Describe exposes every field in order, and batch reset resolves the requested current-run build point rather than substituting the current build or first WFT; cross-run point rollover remains separately classified. Retry-policy activity starts remain transient until a terminal result materializes start then result, while retryable failures persist neither event. The Shape-2 harness forwards only the four suite-global limit keys and supplies one read-only `GetWorkflowExecution` view through `DescribeMutableState`; no corpus test body changed. Ten ≥100-case properties, fixed regressions, focused crate suites, and both corpus runs pass. The three `TestClientDataConverterTestSuite` methods remain skips authored by the upstream v1.31.0 corpus, with no Tokeira skip-registry entries. |
| 9.43 | `TestHttpApiTestSuite` | **9 pass / 1 fail / 0 skip / 0 unfinished** | — | All four basics cases verify the namespace tag. `TestHTTPAPIHeaders` is `expected-until-flip` (`v132-lifecycle-fidelity`). |
| 8.42 | `TestWorkerRegistryTestSuite` | ✅ **CLEAN — 7 pass / 0 fail / 0 skip** (2× consecutive fresh-process runs) | 2026-07-21 | Baseline was 0 pass / 7 fail because `DescribeWorker` and `ListWorkers` were deferred and the Nexus poll translator discarded its piggyback heartbeat batch. Ground truth from `service/frontend/workflow_handler.go`, `service/matching/handler.go`, `service/matching/workers/registry_impl.go`, `service/matching/workers/worker_query_engine.go`, and `common/dynamicconfig/constants.go @ v1.31.0` established a volatile per-process registry: lossless latest heartbeat per namespace/key, five-minute TTL, immediate shutdown-status removal, dual full/summary list fields, worker-query filtering, and key-cursor pagination. Tokeira now preserves the complete heartbeat protobuf as an edge-owned opaque image while runtime retains compact liveness/query fields; no Temporal proto enters runtime. All four registry RPCs pass the authorization seam with v1.31.0 namespace/read-write classification. `DescribeWorker` and `ListWorkers` read the live store, return complete counters/nested data, evaluate the bounded query grammar without a SQL dependency, and paginate compatibly. Nexus-piggybacked observations are inserted after namespace admission and before blocking; failure is best effort. Compatibility ownership moves inventory from unsupported worker configuration to implemented worker heartbeats. The suite-level `WorkerHeartbeatsEnabled=true` override is intentionally unwired because v1.31.0 and Tokeira both pin the stock default true. Lossless/property, shutdown, query, pagination, Nexus-failure, surface-audit, and focused crate tests pass. No kernel, storage, projection, dependency, or Temporal-fork change. Clean in each of three runs against v1.32.0 with 7 pass / 0 fail / 0 skip ([worker registry checkpoint](#worker-registry-checkpoint)). |
| 8.41 | `TestVersioning3FunctionalSuite` | ✅ **CLEAN — 319 pass / 0 fail / 4 corpus-native skips, plus 33 exact internal-topology exclusions** (2× consecutive fresh-process runs) | 2026-08-24 | Deployment routing now follows v1.31.0's observable V3 contract across target-change notification, Continue-as-New, retry and child inheritance, pinned/AutoUpgrade transitions, revision no-bounce rules, speculative/transient WFTs, activity-triggered transitions, and stale sticky migration. The kernel remains a stateless pure transition evaluator: runtime resolves mutable routing/policy/membership operands, kernel persists only deterministic per-run state/events and emits declarative dispatch effects, and replay reproduces the decision without registry or I/O access. A transition that finds an unstarted non-speculative WFT fences its disposable offer and emits a history-free replacement; speculative tasks remain timeout-driven. Sticky envelopes with missing coordinates hydrate from committed run state before comparison, and stale targets move to the normal physical Version queue. Poll admission rejects an empty sticky `normal_name` with v1.31.0's exact error. Drained-query liveness is recorded before durable Version registration and retained per physical Deployment Version, so one SDK identity polling v1 and v2 cannot overwrite v1's still-live history; absent-poller blackhole protection remains green. Public history preserves inherited Version information, target-change notification, and unknown Continue-as-New behavior values. The fork supplies scoped read-only `GetMutableState` and task-queue user-data projections through public Tokeira APIs; the 33 excluded methods directly mutate or assert Temporal's private matching topology and carry exact cited registry reasons. Properties 22–25 and focused kernel/runtime/edge tests are green. The 2026-08-24 EV1 audit exposed a namespace-wide scan in the fork adapter and two engine regressions hidden behind its timeout: drained priority bands disappeared after activity migration, and modern versioned sticky polls did not satisfy the unversioned physical sticky queue's availability check. The adapter now projects one task queue through `DescribeTaskQueue`; the runtime retains zero-count observed priority bands through drain/migration and keys sticky availability to the physical queue plus worker, matching `matching_engine.go`, `physical_task_queue_manager.go`, and `task_queue_partition_manager.go @ v1.31.0`. The exact suite is clean twice again with the unchanged 319/0/4 tally. |
| 8.40 | `TestDeploymentVersionSuite` | **65 pass / 0 fail / 0 skip / 0 unfinished** | — | Version descriptions pass. The registry excludes `TestForceCAN_WithOverrideState` before it starts. |
| 8.39 | `TestWorkerDeploymentSuite` | **56 pass / 0 fail / 3 skip / 0 unfinished** | — | All active worker deployment tests pass. The corpus skips three. |
| 7.38 | `TestNexusApiTestSuiteWithTemporalFailures` + `TestNexusApiTestSuiteWithLegacyErrorPaths` | ✅ **CLEAN — 46 active leaves / 0 fail / 2 exact deprecated-versioning exclusions** (39 passing outcomes including parents per suite; 2× consecutive fresh-process runs for each mode) | 2026-07-18 | Both v1.31.0 Nexus failure representations now pass the complete Start/Cancel dispatch, claims, timeout, operation-error, handler-error, and telemetry matrix. The edge strips the caller-only `Temporal-Nexus-Failure-Support` capability before worker dispatch, maps claim-conversion failure to Nexus `UNAUTHENTICATED` independently of authorization denial, and emits normal `service_requests` alongside Nexus terminal/latency telemetry. Worker task admission metrics carry v1.31.0's namespace, operation, client-name, and internal-request dimensions for Poll and both Respond RPCs. The conformance-only authorization bridge forwards bearer/extra auth material through the corpus's exact `SetOnGetClaims` and `SetOnAuthorize` closures; the metrics bridge aliases genuine Tokeira counters and histogram observation counts without fabricating samples. Shape-2 dedicated clusters share Tokeira's correctly global endpoint catalog, so `TestEnv` cleanup removes only endpoints targeting that leaf's generated namespace before the pooled slot is reused, restoring the corpus topology's catalog isolation without weakening production uniqueness or editing a corpus test. The two namespace/task-queue Worker Versioning V1 enabled-path leaves are excluded by exact name under the resolved stock-default V1/V2 decision. No kernel change. Focused edge and harness tests pass. |
| 7.37 | `TestNexusWorkflowTestSuite` | ✅ **CLEAN — 19 active leaves / 0 fail / 0 skips** (23 passing outcomes including parents; 2× consecutive fresh-process runs) | 2026-07-18 | Nexus cancellation now has a durable child lifecycle attached to each authoritative pending operation. A pre-start request remains undispatched until the handler's `Started` outcome supplies its token; successful delivery emits `NexusOperationCancelRequestCompleted`, non-retryable delivery emits `NexusOperationCancelRequestFailed`, and retryable delivery backs off without a history event or workflow task before the runtime scanner re-dispatches it. Describe exposes the cancellation state/attempt/failure/deadline fields and orders pending operations by immutable scheduled-event ID for stable output. The parent Nexus operation remains pending after cancellation acknowledgement, matching v1.31.0. External HTTP response admission enforces both the 2 MiB raw-body cap and the decoded public Payload protobuf-size cap, and terminal call errors retain the v1.31.0 outer Nexus-operation failure chain. Kernel work is limited to deterministic serializable state, event emission, replay, fencing, and derived dispatch; HTTP, retry classification/backoff, clocks, and scanning remain runtime-owned. Focused kernel/runtime/edge tests and clippy pass. |
| 7.36 | `TestNexusAPIValidationTestSuite` | **15 pass / 1 fail / 0 skip / 0 unfinished** | — | `TestNexusStartOperation_WithNamespaceAndTaskQueue_NamespaceNotFound` lacks the `service_name=frontend` label (`v132-nexus`). |
| 7.35 | `TestNexusEndpointsFunctionalSuite` | ✅ **CLEAN — 42 active leaves / 0 fail / 0 skips** (54 passing outcomes including parents; 2× consecutive fresh-process runs) | 2026-07-16 | Tokeira's existing OperatorService endpoint implementation passed every public create/get/update/delete/list validation and fidelity assertion without a product change. The initial 15-pass/13-fail baseline was a Shape-2 harness defect: the corpus's shared setup and Matching/Common leaves call Temporal's private MatchingService and persistence-manager views, while the out-of-process shim embedded a nil generated client. The Temporal fork now translates those views onto the real Tokeira OperatorService registry, preserving v1.31.0's ID-ordered internal pagination, endpoint/table versions, long-poll wakeup, error typing, persistence ordering, namespace-ID representation, and non-nil internal HLC projection. Only the private matching-owner table-version/notification metadata is kept in the harness because the public API has no representation for it; all endpoint records and mutations remain authoritative in Tokeira. Cluster-global endpoints retain their registered namespace IDs across per-suite cluster teardown through a process-scoped identity catalog, without widening per-cluster metric scope. Focused Shape-2 adapter tests pass. No Tokeira code, kernel, skip-registry, or corpus-test change. |
| 6.34 | `TestActivityApiResetClientTestSuite` + `TestActivityApiUpdateClientTestSuite` + `TestActivityApiBatchUpdateOptionsClientTestSuite` + `TestActivityApiRulesClientTestSuite` | **37 pass / 0 fail / 0 skip / 0 unfinished** | — | Batch update repeats its three passes here. The [standalone checkpoint](#standalone-activities-checkpoint) supplies the other 34 passes for reset, direct update and rules. |
| 6.33 | `TestStandaloneActivityTestSuite` | **173 pass / 0 fail / 4 skip / 0 unfinished** | — | All active cases pass. The four [standalone skips](#standalone-activities-checkpoint) require callbacks or operator commands. |
| 5.32 | `TestCallbacksSuiteHSM` + `TestCallbacksSuiteCHASM` | ✅ **CLEAN — 11 active HSM leaf passes / 0 fail / 1 classified top-level CHASM exclusion** (2× consecutive fresh-process final-binary HSM runs) | 2026-07-13 | Combined baseline: 6 pass / 22 fail. The edge now applies v1.31.0 callback count, URL, header, scheme/host, wildcard-address, and `AllowInsecure` validation with exact messages; the conformance bridge carries the three scalar overrides plus structured `allowedAddresses` JSON. Continuation closes no longer fire callbacks: continue-as-new and retry-in-progress failure/timeout preserve `Standby` callbacks for the successor, while chain-terminal closes still dispatch. Callback attempts now record a one-based count and completion timestamp for every result, clear prior failure on success, decode Nexus handler errors to v1.31.0's public error text, and expose the complete state through Describe. The retry scanner dispatches due callbacks independently, eliminating a deterministic multi-callback head-of-line deadlock. Kernel involvement is limited to the authoritative continuation-vs-terminal eligibility clamp and attempt-state transition; all HTTP/config work remains runtime/edge. CHASM is an exact registry exclusion because the suite requires the stock server's internal CHASM feature mode, already outside the campaign scope. Each final HSM runner tally was 14 pass / 0 fail / 0 skip including parents. Production external-callback allow-list configuration remains OPEN: feature-off Tokeira retains accept-after-shape-validation rather than v1.31.0's empty-list rejection default. |
| 5.31 | `TestLinksTestSuite` | ✅ **CLEAN — 4 active leaf passes / 0 fail / 0 skips** (2× consecutive fresh-process final-binary runs) | 2026-07-13 | Baseline 2/4: SignalWorkflow and SignalWithStart already preserved links, while RequestCancel and Terminate validated their links with the shared v1.31.0 count/size/type/identity rules but dropped them before the transition. The corrected `grpc-edge-transport` spec now requires lifecycle-link preservation. The edge maps validated ordered links into the existing internal model, the pure kernel carries them as deterministic request/event data on `WorkflowExecutionCancelRequested` and `WorkflowExecutionTerminated`, and the history serializer emits them on the outer `HistoryEvent.links` field. Internal lifecycle producers explicitly author empty link lists. Generated edge round-trip and kernel event-pass-through properties plus a 100-case serializer property prove ordered equality for both operations. The kernel change is data-shape only: no I/O, async, storage, metrics, or new transition decision. Each final runner tally was 5 pass / 0 fail / 0 skip including the suite parent. No Temporal-fork change. |
| 5.30 | `TestScheduleV1` + `TestScheduleCHASM` | **103 pass / 0 fail / 11 skip / 0 unfinished** | — | V1 has 45 passes and one skip. CHASM has 58 passes and ten skips. See the [schedule exclusions](#schedules-checkpoint). |
| 4.29 | `TestTaskQueueSuite` + `TestPollerScalingFunctionalSuite` | **11 pass / 0 fail / 4 skip / 0 unfinished** | — | Seven queue tests and four poller scaling tests pass. Four native skips. Both AdminService tests are excluded before they start. |
| 4.28 | `TestNamespaceSuite` + `TestNamespaceInterceptorTestSuite` | ✅ **CLEAN — 7 active leaf passes / 0 fail / 2 classified skips** (2× consecutive final-binary runs) | 2026-07-12 | Baseline exposed two real public gaps. `RespondWorkflowTaskCompleted` trusted the token but did not enforce equality with a non-empty request namespace; it now resolves the token's authoritative run namespace and returns v1.31.0's exact `INVALID_ARGUMENT` before consuming query results or invoking runtime mutation. `OperatorService.DeleteNamespace` was stubbed, and its owning spec incorrectly required rejection when open workflows existed and prohibited history deletion. Ground truth from `service/frontend/operator_handler.go`, `service/worker/deletenamespace/{workflow.go,activities.go,reclaimresources/workflow.go}`, `common/rpc/interceptor/namespace_validator.go`, and `common/dynamicconfig/constants.go @ v1.31.0` corrected the spec: validate name xor ID, mark `DELETED`, atomically rename to `<name>-deleted-<id-prefix>` while preserving stable ID, return immediately, asynchronously enumerate authoritative namespace runs and delete each through the existing fenced runtime/storage path, apply visibility tombstones, then remove the namespace tombstone after the explicit delay or zero default. `DescribeNamespace` by ID observes the interim deleted state; final absence now carries `NamespaceNotFoundFailure`, so SDKs reconstruct typed `serviceerror.NamespaceNotFound`. The five public deletion leaves, empty upstream TODO leaf, and interceptor leaf pass. Classified skips: `WithMissingWorkflows` directly reaches the unavailable in-process `ExecutionManager`; `Protected` requires a per-test random `[]string` dynamic-config override not representable by the conformance override protocol. Required selector/name/delay/reclaim/token properties and focused wire tests pass. No kernel change. Final combined runner tally: 9 pass / 0 fail / 2 skip including suite parents. |
| 4.27 | `TestUserMetadataSuite` | ✅ **CLEAN — 3 active leaf passes / 0 fail / 0 skips** (2× consecutive final-binary runs) | 2026-07-12 | Baseline 0/3: Start, Signal-with-Start, and ExecuteMultiOperation all successfully created the workflow, but `DescribeWorkflowExecution.execution_config.user_metadata` was always nil. The authoritative state and start history already retained and replayed both payloads; only the read model hardcoded `None`, and its DTO incorrectly modeled metadata as one payload instead of the API's `{summary, details}` pair. Ground truth: v1.31.0 fetches the start event and copies `startEvent.UserMetadata` into `WorkflowExecutionConfig` (`service/history/api/describeworkflow/api.go:98-110`). The store-backed resolver now maps committed start metadata into the Describe DTO, and gRPC translation preserves both payloads and their metadata/data bytes. Focused payload-exact translation test passes. Both final runs reported runner tally 5 pass / 0 fail / 0 skip including the parallel-suite parents; the MultiOperation leaf remained active and passed without a harness exclusion. No kernel or Temporal-fork change. |
| 4.26 | `TestWorkflowAliasSearchAttributeTestSuite` | ✅ **CLEAN — 2 active leaf passes / 0 fail / 0 skips** (2× consecutive final-binary runs) | 2026-07-12 | Baseline aborted before assertions because Shape-2 exposed no matching client and the suite's `CheckTaskQueueVersionMembership` helper dereferenced nil. The Temporal fork now adapts that one matching read to the equivalent public `DescribeWorkerDeploymentVersion` projection, resolving the namespace ID learned during registration and checking deployment-version task-queue membership without manufacturing readiness. Once exposed, both leaves failed because the edge dropped the modern `VersioningOverride.override` oneof and visibility lacked Worker Deployment system attributes. The edge now preserves modern pinned/auto-upgrade overrides (while retaining deprecated-field reads); storage derives `TemporalWorkflowVersioningBehavior`, `TemporalWorkerDeployment`, and `TemporalWorkerDeploymentVersion` from committed versioning state into projection snapshots without mutating history/user search attributes. The query compiler mirrors v1.31.0's exact-name-first then add/remove-`Temporal` prefix fallback (`common/persistence/visibility/store/query/resolve.go`), so an explicitly registered custom `WorkflowVersioningBehavior` wins while the canonical system attribute remains independently queryable. Focused edge, storage, projection, and harness tests pass; both final runs reported runner tally 3 pass / 0 fail / 0 skip including the suite parent. No kernel change. Clean in each of three runs against v1.32.0 with the query converter ([query converter checkpoint](#query-converter-checkpoint)). At `52a5b45e`, each of [three more runs](#query-converter-after-the-merge-of-main) recorded 2 pass / 0 fail / 0 skip (terminal tests). |
| 4.25 | `TestWorkflowMemoTestSuite` | ✅ **CLEAN — 2 active leaf passes / 0 fail / 0 skips** (single clean baseline run; green with no fix) | 2026-07-12 | Green at baseline — no engine or harness change. Both `StartWorkflowExecution` and `SignalWithStartWorkflowExecution` preserve the `Memo{Info: "memo-value"}` payload through every client-observable representation the suite checks: the initial `WorkflowExecutionStarted` history event; open visibility; `DescribeWorkflowExecution` while running; exact completed history (`Started → [Signaled] → WFT Scheduled/Started/Completed → WorkflowExecutionCompleted`); Describe immediately after close but before visibility convergence; closed visibility; and Describe after close visibility settles. Runner tally was 3 pass / 0 fail / 0 skip including the suite parent. Marked from one clean baseline, following Tier 4.23's no-fix convention rather than spending the fix-driven 2× stress budget. |
| 4.24 | `TestAdvancedVisibilitySuite` + `TestAdvancedVisibilitySuiteLegacy` | ✅ **CLEAN — 40 active leaf passes / 0 fail / 2 corpus-native skips + 22 classified V1/V2 enabled-path exclusions** (2× consecutive isolated final-binary runs per converter mode) | 2026-07-12 | Baseline across both converters was 5 pass / 57 fail / 2 corpus-native Elasticsearch-only skips. Landed the v1.31.0 visibility contract in four slices. **Durable workflow-property semantics:** workflow-task memo and search-attribute upserts now author replayable kernel events with null-as-delete patches; invalid search-attribute keys fail the WFT with `BadSearchAttributes`. **Projection/query fidelity:** typed SA normalization, complete List payloads, parent/root lineage, nanosecond time fields, case-insensitive Boolean grouping/parentheses, Text token-set equality, `IS NULL`, `NOT STARTS_WITH`, exact-full-page tokens, Count `GROUP BY ExecutionStatus`, and schedule-list filtering before pagination. `ScheduleId` follows v1.31.0's synthetic-field rule: a custom SA of the same name takes precedence, otherwise the real schedule ID is used (`common/searchattribute/sadefs/constants.go @ v1.31.0`). **History-derived system attributes:** the pure kernel records typed `WorkerVersionStamp` + `binary_checksum`, reconstructs ordered per-run `BuildIds` and the most-recent stamp on replay, and accumulates external-payload count/declared bytes from committed events; storage projects those server-managed values without placing them in inheritable user SAs. The retained `Test_BuildIdIndexedOnCompletion_UnversionedWorker` passes accumulation, continue-as-new isolation, close-time indexing, and visibility queries. **Worker Versioning boundary:** 11 methods per mode require the non-default deprecated V1/V2 enabled path and are classified by the fork registry under `.kiro/specs/worker-deployments/reference/v1-v2-conformance-decision.md`; the stock-default five-RPC rejection behavior is implemented and tested separately. Each final run reported runner tally 21 pass / 0 fail / 1 skip (parent included); `TestListWorkflow_OrderBy` is the sole corpus-native skip. Focused replay/external-payload/schedule tests pass; kernel, runtime, storage, projection, edge, and tokeirad affected test targets all compile; formatting and both-repository diff checks are clean. Clean in each of three runs against v1.32.0 with 21 pass / 0 fail / 1 corpus skip per entrypoint ([advanced visibility checkpoint](#advanced-visibility-checkpoint)). At `52a5b45e`, each of [three more runs](#query-converter-after-the-merge-of-main) recorded 21 pass / 0 fail / 1 corpus skip per entrypoint, with the legacy converter override labelled unhonoured (terminal tests). |
| 4.23 | `TestWorkflowVisibilityTestSuite` | ✅ **CLEAN — 2 pass / 0 fail / 0 skips** (single clean baseline run; green with no fix) | 2026-07-12 | Green at baseline — no engine change. The suite has one leaf, `TestVisibility`: it starts two workflows, completes one via a real `TaskPoller`, long-polls `GetWorkflowExecutionHistory` for the close event, then asserts the legacy standard-visibility list surface — `ListClosedWorkflowExecutions` (StartTime + WorkflowType filter → 1 closed, `historyLength == 5`, single page) and `ListOpenWorkflowExecutions` (→ 1 open, single page). Basic list path only; the rich query surface (ORDER BY / BETWEEN / keyword IN / search attributes / Count) is Tier 4.24 `AdvancedVisibilitySuite` (32 methods × 2 toggles). The `TestVisibilityTestSuite` named in `functional-test-order.md` is a `tests/xdc/` cross-cluster suite, out of public scope. Marked from a single clean baseline (zero baseline failures, nothing to fix) rather than the 2× stress the fix-driven tiers cite. Clean in each of three runs against v1.32.0 with the query converter ([query converter checkpoint](#query-converter-checkpoint)). At `52a5b45e`, each of [three more runs](#query-converter-after-the-merge-of-main) recorded 1 pass / 0 fail / 0 skip (terminal tests). |
| 3.22 | `TestWFTFailureReportedProblemsTestSuite` | ✅ **CLEAN — 5 pass / 0 fail / 0 skips** (2× consecutive final-binary runs, post-adversarial-review) | 2026-07-12 | Baseline 1/4 (only `_NotClearedBySignals` passed). Diagnosis (`docs/findings-tier322-reported-problems.md`, retired to git history): the Go SDK (v1.41.1) sends `RespondWorkflowTaskFailed` only when `PollWorkflowTaskQueueResponse.attempt == 1` (`internal_task_pollers.go:558-563` — "subsequent failure on the same workflow task will timeout"); attempts ≥2 are dropped client-side and retried by the server's start-to-close timer, and the runtime-local problem tracker counted only the RPC path, so the counter stalled at 1 < threshold 2. Landed: **`AttemptsSinceLastSuccess` moved into kernel state** (`WorkflowState.workflow_task_attempts_since_last_success` + `last_workflow_task_problem`, the persisted `LastWorkflowTaskFailure` analog), advancing under exactly v1.31.0's `failWorkflowTask` guard (`workflow_task_state_machine.go:1010-1027`): non-sticky failures AND non-sticky StartToClose timeouts count (transient included), ScheduleToStart never counts, completion clears both; the problem identity is written only when the event persists (non-transient), so a threshold crossed by a transient timeout still reports the attempt-1 cause — the exact contract the suite asserts. Includes the **sticky raise S4** (deferred since Tier 1.4): a failure with the real sticky queue set clears the affinity and retries a fresh attempt-1 normal-queue task with NO attempt/counter increment (`:1012-1015`), and the poll-side hint no longer clobbers real sticky at start. Buffered-limit/terminate force-closes count through the same funnel; replay arms mirror; server-decided WFT failures (invalid-command/bad-update/reset) now count by construction since they submit `Command::WorkflowTaskFailed`. Describe derives from committed state (the volatile-tracker OPEN is retired) and renders the `TimedOut` category pair (`mutable_state_impl.go:6486-6491`). Regression: `TestStickyTqTestSuite` 3/0/0, `TestTransientTaskSuite` 3/0/1 (pre-existing skip), `TestMaxBufferedEventSuite` 2/0/1 (pre-existing skip), `cargo test --workspace` green (126 suites), 9 new kernel counting tests. Override delivery positively confirmed: control listener bound, no bridge fallback for the threshold key, and leaf 4's 15s phase-2 window is unreachable at the pinned default 5. |
| 3.21 | `TestDescribeTestSuite` | ✅ **CLEAN — 2 pass / 0 fail / 0 skips** (2× consecutive final-binary runs) | 2026-07-10 | Baseline 0/2. **DescribeWorkflowExecution:** `history_size_bytes` was always zero. Temporal v1.31.0 reads the field from its denormalized execution-statistics history-size counter (`service/history/api/describeworkflow/api.go:126`); Tokeira instead derives it on read from the full committed authoritative history using the same protobuf representation returned by `GetWorkflowExecutionHistory`. This deliberately avoids a drift-prone counter while keeping the value client-meaningful; the corpus asserts positivity, not byte-for-byte equality. The existing history read is shared with external-payload statistics. **DescribeTaskQueue:** the edge registry modeled only currently open long polls and removed each identity when its RAII guard dropped, but v1.31.0's matching layer retains a deduplicated identity history for the five-minute `PollerHistoryTTL` (`service/matching/poller_history.go`, `service/matching/physical_task_queue_manager.go`, and `common/dynamicconfig/constants.go:479`). Poll admission and non-cancelled completion now refresh `last_access_time`; a poll ended by client/worker cancellation does not refresh, mirroring v1.31.0's `ctx.Err() != context.Canceled` guard (`service/matching/task_queue_partition_manager.go:617-621`). Describe prunes at the TTL boundary. Tokeira additionally sorts pollers by identity for stable output; v1.31.0 iterates its poller cache in unspecified order and guarantees none. Tokeira does not yet expose v1.31.0's matching-internal `CancelOutstandingWorkerPolls` shutdown signal (`service/matching/matching_engine.go:1194-1206`), so a stopped worker may remain visible for at most five minutes; the Kiro requirements/design/tasks explicitly record this bounded diagnostic deviation. No kernel change. Focused evidence: edge all-target check; four deterministic poller tests plus the 100-case TTL/dedup property; Describe projection and public-history serialization properties; tokeirad all-target check; and the production-shaped start/Describe/reflection roundtrip. |
| 3.20 | `TestSizeLimitFunctionalSuite` | ✅ **CLEAN — 0 pass / 0 fail / 4 classified skips** (2×) | 2026-07-10 | Baseline 0/4: every leaf expected a test-only dynamic-config threshold that the out-of-process Shape-2 seam cannot deliver. Ground truth from `tests/sizelimit_test.go` and `common/dynamicconfig/constants.go @ v1.31.0` shows the exact unreachable premises: history-count error 20 vs default `50*1024` events; blob error 1,000 bytes vs 2MiB; mutable-state error 1,100 bytes vs 8MiB; history-size error 9,000 bytes vs 50MiB. Temporal fork commit `3669a431f` classifies all four leaves individually through the cited `WithDynamicConfig` skip registry, with generated-regexp unit coverage; no corpus body was edited. No Tokeira production change was made: lowering release-pinned limits merely to trigger a test would violate the established config-as-constant convention. These classified skips describe harness reachability and do not claim that default-threshold force-termination behavior is independently proven by this suite. |
| 3.19 | `TestWorkflowDeleteExecutionSuite` | ✅ **CLEAN — 3 pass / 0 fail / 0 skips** (2× consecutive final-binary runs; accumulated Tiers 1.1–3.19: 29/29 entrypoints) | 2026-07-10 | Baseline 0/3: the visibility-only handler returned success while mutable state and history remained readable. Ground truth from `service/frontend/workflow_handler.go`, `service/frontend/validators.go`, `service/history/api/deleteworkflow/api.go`, `service/history/transfer_queue_task_executor_base.go`, `service/history/shard/context_impl.go`, and `service/history/consts/const.go @ v1.31.0` established exact validation, terminate-before-delete, identity, and purge semantics. **(1) Authoritative exact-run deletion.** Runtime now terminates an open target with reason `Delete workflow execution` and identity `history-service`, reloads it, and performs an OCC- and execution-home-epoch-fenced storage purge; closed runs skip the termination transition. In-memory and DSQL storage atomically author the deletion projection tombstone and remove mutable state, history, current pointer only when it names the target, dedupe, activity, timer, dispatch, backlog, audit, and shard rows. **(2) No retargeting.** Omitted `run_id` resolves the current pointer exactly once; deletion never falls back to an older surviving run, and OCC retry reloads only that resolved run. **(3) Monotonic derived removal.** Visibility retains a versioned non-queryable Deleted high-water row, clears search indexes, subtracts rollups, and rejects delayed older snapshots so projection replay cannot resurrect the execution; synchronous direct and batch deletion share the same runtime coordinator and tombstone operation. **(4) Wire fidelity.** Missing execution, empty workflow id, and malformed non-empty run id map to v1.31.0 INVALID_ARGUMENT messages; missing/deleted runs return NOT_FOUND. Focused suites are green: storage 68, projection 58, runtime 339, edge 292, and tokeirad 25 tests, including 100+ case Properties 5/10/11/12 and DSQL deletion guards. The accumulated regression selection used the fork's classified-skip registry and completed all 29 top-level entrypoints through Tier 3.19 with zero failures. The pure kernel is unchanged: deletion is operational cleanup and only reuses the existing Terminate command for open runs. |
| 3.18 | `TestEagerWorkflowTestSuite` | ✅ **CLEAN — 6 pass / 0 fail / 0 skips** (3× stress) | 2026-07-09 | Baseline 0/6: every leaf omitted `eager_workflow_task`. Ground truth from `service/history/api/startworkflow/api.go`, `service/history/historybuilder/event_factory.go`, and `service/history/api/create_workflow_util.go @ v1.31.0` showed that the API handler pre-gates the request, then run creation durably records the accepted flag while atomically authoring WES / WFT Scheduled / WFT Started. **(1) Durable agreement.** `StartRequest` now carries the runtime-owned `eager_execution_accepted` candidate; the pure kernel only clamps it false unless that same transition starts the first WFT inline. New histories use append-only `WorkflowExecutionStartedV2` because postcard enum payloads are positional; the legacy variant remains decode-only, with genuine pre-change bytes proving V1 decodes as false and V2 round-trips the bool. **(2) Correct admission and delivery.** The runtime pins v1.31.0's enabled default, applies cron/start-delay backoff before admission, identifies the request caller as the inline worker, and builds the response from committed state without requiring `PollerRegistry` liveness or publishing/reclaiming through the broker. **(3) Idempotent retry.** A repeated request id reconstructs event-3 attempt-1 only while its start-to-close deadline is live; elapsed/completed/timed-out tasks are omitted without another transition. **(4) Capability truth.** System and namespace capabilities now advertise eager workflow start, and the compatibility matrix is Implemented with corpus evidence. The tier closed with 5 pass and 1 classified skip: `TestEagerWorkflowStart_TerminateDuplicate` was skipped as needing `OverrideDynamicConfig(WorkflowIdReuseMinimalInterval=0)`. It doesn't need it. v1.31.0 applies that interval to a restart only when `history.enableWorkflowIdReuseStartTimeValidation` is on, and that is off by default; otherwise both start paths pass a zero start time, so the restart is allowed (`service/history/api/startworkflow/api.go:418-422` and `service/history/api/signalwithstartworkflow/signal_with_start_workflow.go:145-148` @ v1.31.0). The conformance fork stopped skipping it at commit `a1efa3557`: it runs without the refused override, labelled, and passes three runs in three against `44bafc3a`. |
| 3.17 | `TestResetWorkflowTestSuite` + `TestWorkflowResetTestSuite` + `TestWorkflowResetWithChildTestSuite` | ✅ **CLEAN — 31 pass / 0 fail / 8 classified skips** (full regression sweep of Tiers 1.1–3.16 + 3.18 unregressed: 258 pass / 0 fail / 24 classified skips; `cargo test --workspace` 118 binaries green) | 2026-07-10 | Owning spec `.kiro/specs/workflow-reset/` (committed `d7ed3358`). Baseline 0/14 active. Grounded in v1.31.0 `resetworkflow/api.go` + `ndc/workflow_resetter.go` + `mutable_state_impl.go`. **Slice 1 — reset logic (`c33e3e19` + `e7efdb8c`):** closed-run fork (CM4, no parent-close on reset), fork-point WFT failure authored on the SUCCESSOR (marker on the base is terminal; the successor's boundary failure is non-terminal + re-enqueues pending activities — the F11 "no tasks" hang), synthesize-started for a scheduled-not-started fork WFT (F5), range-based reset-point resolution (CM2), FirstRunId lineage (F3). **AdminService + CM5 (`5619b8dc`, `e79ae397`):** minimal wire-compatible `AdminService.DescribeMutableState` (self-contained proto, field numbers match the real adminservice/persistence protos), reset lineage links (`reset_run_id` base→new, `original_execution_run_id` new→origin), base/current split — the OPEN current (current-open pointer, NOT `find_latest_run`) is terminated after the fork iff distinct from the base. **Slices 2+3 — reapply engine:** the lane reads the base's post-fork history (paged — the DSQL store clamps unbounded limits) and collects reapply-eligible events per v1.31.0 `reapplyEvents`: `WorkflowExecutionOptionsUpdated` ALWAYS (even under `RESET_REAPPLY_TYPE_NONE`), `Signaled` unless excluded, `UpdateAccepted`→NEW appended postcard kind `WorkflowExecutionUpdateAdmitted` (origin REAPPLY) unless excluded, `UpdateAdmitted` passed through (repeated resets); the exclude set from `GetResetReapplyExcludeTypes` (type SIGNAL→{UPDATE}, NONE→{SIGNAL,UPDATE}, explicit excludes unioned) rides the committed `Command::Reset` — NOT the persisted `WorkflowTaskFailed` marker, whose postcard-positional shape is frozen (an in-place field addition broke persisted-history decode; caught by pre-commit multi-agent review, reverted). The kernel emits reapplied events BETWEEN the fork-point `WorkflowTaskFailed` and the fresh `WorkflowTaskScheduled`, mirroring the cold-replay state mutations (admitted-updates registry, request-id infos + workflow-scoped dedupe re-point — the re-sent attach start dedupes to the successor with no new event — callbacks/links/versioning). Buffered events flush onto the base right after its reset marker ("fails then flushes", util.go:26), which is what makes a buffered signal reapplyable (or droppable under NONE). The reset RPC is synchronous like upstream: bounded wait for the successor's `WorkflowTaskFailed(ResetWorkflow)` boundary at/after the fork point. Successor timeout windows RESTART at reset (`RefreshExpirationTimeoutTask`, mutable_state_impl.go:8417): materialization stamps `started_at`/`first_run_started_at` = now in BOTH stores — replayed prefix timestamps left the successor born-expired (`TestResetWorkflowAfterTimeout` raced its own run-timeout). Conformance-forced relaxation: update-acceptance validation no longer rejects NEGATIVE `accepted_request_sequencing_event_id` (the corpus sends `-1` as a deliberate fake; v1.31.0 records it verbatim) — the F5 owner amendment survives as the forward-reference rejection only. A reapply-read failure FAILS the reset RPC (same posture as materialization failure) instead of degrading to an empty reapply. **Slice 4 — reset-with-child:** child non-init events on the base's tail reapply onto the successor when it still holds the matching pending child (initiated inside the copied prefix) — `reapplyChildEvents` (workflow_resetter.go:1039): Started stamps the pending child (skip if already started), the five terminals + StartChildFailed retire it and deliver the resolution; Initiated is NOT reapplied (phase-2's terminate-and-start producer is commented out upstream, hence the 6 upstream-skipped leaves). A live child's later close follows the terminated parent's `reset_run_id` lineage to the successor (bounded 100 hops — recordchildworkflowcompleted/api.go:47-54): the lane's child-resolution delivery redirects when the recorded parent run is closed with a reset link. Skips: 6 upstream phase-2 child leaves + 2 OptionsUpdate matching-RPC registry class; the 2 worker-deployment-versioning leaves (nil MatchingClient SIGSEGV) are fork-skipped (`55f77ec33`). |
| 3.16 | `TestCronTestSuite` + `TestCronTestClientSuite` | ✅ **CLEAN — 5 pass / 0 fail / 0 skips** (3× stress; Tiers 1.1–3.15 re-verified unregressed — CaN/Child/Timer/Failures/Buffered 20/0/0; `cargo test --workspace` 118 binaries green) | 2026-07-08 | Baseline 2/5. The tier that overturned tokeira's cron model, grounded in v1.31.0 `respondworkflowtaskcompleted/workflow_task_completed_handler.go` (`handleCron` → `AddCompletedWorkflowEvent(…, newExecutionRunID)`) + `common/backoff/cron.go` (`GetBackoffForNextSchedule`) + `mutable_state_impl.go` (ExecutionTime = StartTime + FirstWorkflowTaskBackoff). **(1) Cron close = real outcome, not ContinueAsNew.** tokeira wrongly closed each cron run with `WorkflowExecutionContinuedAsNew` (status CONTINUED_AS_NEW). v1.31.0 closes with the run's REAL terminal event — `WorkflowExecutionCompleted`/`Failed`/`TimedOut` — carrying `NewExecutionRunId`, and the successor is a SEPARATE new run started with `CONTINUE_AS_NEW_INITIATOR_CRON_SCHEDULE`. Added `new_execution_run_id` to the `WorkflowExecutionCompleted` event; the runtime starts the cron successor as a derived post-commit effect (same posture as the retry successor — the close stands even if the successor start fails, dedup on a deterministic `cron-successor:*` request id), retiring `emit_cron_continue_as_new`. `TestCronWorkflowCompletionStates` now observes COMPLETED/FAILED/TIMED_OUT closes instead of CONTINUED_AS_NEW. **(2) `WorkflowExecutionStarted.Initiator`** threaded edge→command→WES = CRON_SCHEDULE for cron starts/successors (landed in the tier checkpoint `59f6e4c7`, with the failed-cron `LastCompletionResult` carry-forward — a failed run carries the last SUCCESS forward, independent of its own failure). **(3) Visibility `ExecutionTime`.** `ListOpenWorkflowExecutions` returned an unset `ExecutionTime` (epoch) so `ExecutionTime − StartTime` was garbage instead of the 3s cron backoff (`TestCronWorkflow`). The durable write already stored `execution_time = started_at + workflow_start_delay` (v1.31.0's StartTime + FirstWorkflowTaskBackoff); the read path dropped it — carried it through `WorkflowExecutionSummary` → `workflow_execution_info_from_summary` (was hardcoded `None`). **(4) Timeout `RetryState`.** A cron run with no retry policy that times out reports `RETRY_STATE_RETRY_POLICY_NOT_SET` (5), not `IN_PROGRESS` — the scanner's InProgress override now gates on a RETRY successor, not any successor (a cron successor is orthogonal to retry state). **(5) Run-timeout anchor = EXECUTION time.** In v1.31.0 the run does not begin (and its WES is not written) until the first-WFT backoff elapses, so the run timeout is measured from the execution time. tokeira creates the run eagerly and delays the first WFT, so the timeout entry now carries `workflow_start_delay` and anchors the run timeout on `started_at + workflow_start_delay` (threaded through the durable `WorkflowTimeoutSweepEntry` so it survives shard recovery); without it the 5s run timeout on `CompletionStates`' third run fired ~3s early. **(6) Cron backoff = `GetBackoffForNextSchedule`.** Replaced the fixed-interval `@every` backoff with Temporal's phase-anchored computation: start from the closing run's scheduled (execution) time, advance `Schedule.Next()` past `now`, round the remainder UP to whole seconds. A run that outlived one or more intervals (the timed-out third run) now lands on the schedule's phase rather than `now + interval`. The timeout successor anchors on the precise run-timeout DEADLINE (execution start + run timeout), not the ≤1s-jittery periodic scan instant, so the next fire is deterministic. OPEN (not corpus-visible): the cron successor's `WorkflowExecutionStarted` time is wall-clock for a completion successor vs the deadline for a timeout successor (both correct for their path); `first_run_started_at` (execution-timeout anchor) still omits the first run's own backoff — no cron execution-timeout leaf pins it. Atomic successors now writes the cron successor with its close; only an explicit storage size refusal uses a separate start. |
| 3.15 | `TestContinueAsNewTestSuite` | ✅ **CLEAN — 8 pass / 0 fail / 0 skips** (3× stress; Tiers 1.1–3.14 re-verified unregressed; `cargo test --workspace` green) | 2026-07-08 | Baseline 1/8. Seven leaves, grounded in v1.31.0 `command_attr_validator.go` (ValidateContinueAsNew / ValidateStartChild) + `mutable_state_impl.go` (ContinueAsNewMinBackoff) + `transfer_queue_active_task_executor.go` (parent-close terminate). **(1) CaN header** threaded edge→command→`WorkflowExecutionContinuedAsNew` event→successor `WorkflowExecutionStarted` (new `header` on the CaN command + event; the CaN event proto itself has no header — it authors the successor's). **(2) Inherited task queue / workflow type / execution timeout**: a CaN or child command that omits `task_queue` (and CaN also `workflow_type`) inherits it from the current / parent run (v1.31.0 "Inherit … from previous execution if not provided"); the edge passes empty through and the kernel defaults it. The workflow EXECUTION timeout is always inherited from the chain's first run (the CaN command has no such field) so the deadline spans the whole chain — without it `TestContinueAsNewRunExecutionTimeout` never timed out. **(3) ContinueAsNewMinBackoff**: a rapid CaN is throttled so each generation lives ≥ `WorkflowIdReuseMinimalInterval` (1s default) — the successor's first WFT is delayed by `min_interval − lifetime`, lifetime measured from the run's EXECUTION time (start + its own first-WFT backoff, not start) so each generation gets a fresh backoff; a generation terminated during that window shows only `WorkflowExecutionStarted` (no scheduled WFT), which both `TestChildWorkflowWithContinueAsNewParentTerminate` and the run-execution-timeout leaf depend on. **(4) Child-CaN resolution fidelity**: the parent's `ChildWorkflowExecution*` event now references the FINAL run of the child's CaN chain (new `resolved_run_id` on `ChildResolvedRequest`, the resolving run's id, not the started run); and a parent-close-policy terminate/cancel targets the child's CURRENT execution (resolve by workflow id, not the stale started run id) so a child that continued-as-new is actually terminated (v1.31.0 targets `{WorkflowId}` with `FirstExecutionRunId` as an across-runs guard). **(5) Monotonic event task_id**: tokeira has no shard task-id generator, so each event's `TaskId` is synthesized from `happened_at`(nanos) + `event_id` — strictly increasing within a run and jumping across CaN generations (the min-backoff guarantees the gap), satisfying `TestWorkflowContinueAsNewTaskID`'s cross-run monotonicity. **(6) Internal-tq CaN block**: a CaN targeting the reserved internal per-namespace queue fails the WFT with a new `BadContinueAsNewAttributes` cause (appended LAST, postcard) via the K4 seam, mirroring the child leaf. |
| 3.14 | `TestChildWorkflowSuite` | ✅ **CLEAN — 8 pass / 0 fail / 0 skips** (3× stress, byte-stable; Tiers 1.1–2.13 re-verified unregressed; `cargo test --workspace` 118 binaries / 2099 tests green) | 2026-07-07 | Baseline 0/8 (one leaf hung to 300s). Seven leaves, grounded in v1.31.0 `transfer_queue_active_task_executor.go` (processStartChildExecution / startWorkflow) + `api/workflow_id_dedup.go` (ResolveDuplicateWorkflowID). **(1) Child WES parent/root/header fidelity** — the child's `WorkflowExecutionStarted` now authors `parent_workflow_namespace` (the NAME, carried on a new `parent_namespace_name` field resolved by the child orchestrator via `resolve_namespace_name`, since tokeira hashes the id one-way) + `root_workflow_execution` (was ignored — `root_workflow_id: _`); the parent's `ChildWorkflowExecutionStarted` event gained `namespace_id`/`namespace`/`header` (the sibling child resolution events already carried namespace) fed from a new `ChildWorkflowState.header`. **(2) Edge namespace default** — a child command that omits its own namespace inherits the WFT-completing worker's namespace NAME (`proto_command_to_workflow_command` gained a `default_namespace` param), else the empty name hashed to a bogus id and left every downstream `ChildWorkflowExecution*.Namespace/NamespaceId` empty. **(3) Namespace-id reconciliation** — tokeira's `DescribeNamespace` now reports its real (hash-derived) id instead of the unset stored id, and the conformance adapter (`tokeira_conformance_cluster.go` `CreateNamespace` + `functional_test_base.go` `RegisterNamespace`) adopts tokeirad's assigned id as `s.NamespaceID()` rather than the harness's throwaway UUID, so `event.NamespaceId == s.NamespaceID()` holds (fork change — the harness's arbitrary id is not part of the public contract). **(4) Retry/cron/CaN parent inheritance** — a child that retries (`build_retry_successor_start`) or continues-as-new/cron-restarts (lane successor) now propagates the full parent linkage (`parent_*`, root) to the successor run instead of hardcoding `None`, so each attempt's WES authors ParentWorkflowNamespace/Execution; and the parent child-resolution notify is guarded by `!close_continues_into_successor(...)` so a retrying child's non-final failure does NOT resolve the parent's future until `NewExecutionRunId==""` (MaximumAttemptsReached, transfer_queue_active_task_executor.go:387,422). **(5) Conflict-aware child start** — the publisher's `handle_start_child_workflow` now mirrors `ResolveWorkflowIDConflictPolicy`: a running same-id conflict under the default FAIL policy records `StartChildWorkflowExecutionFailed(WORKFLOW_ALREADY_EXISTS)`, while TERMINATE_IF_RUNNING (migrated to a TERMINATE_EXISTING conflict) terminates the running incumbent (`terminate_conflicting_incumbent`, `CurrentExecutionConflict` is reported only while the incumbent is open) and retries the start for a fresh run (`terminateWorkflowAction`, workflow_id_dedup.go:202-231). LEAF 7 (`TestStartChildWorkflowWithInternalTaskQueue_Blocked`) landed earlier via `BadStartChildExecutionAttributes` on the K4 seam. |
| 2.13 | `TestWorkflowBufferedEventsTestSuite` + `TestMaxBufferedEventSuite` | ✅ **CLEAN — 3 pass / 0 fail / 0 skips + 1 pass / 0 fail / 1 classified skip** (3× stress each; Tiers 1.1–2.12 re-verified unregressed; `cargo test --workspace` green) | 2026-07-07 | Baseline 0/5. Landed the **event-buffering Phase 2 activity slice** — the accepted `kernel-event-buffering` spec deferred Phase 2 "until a completion-during-started-WFT leaf demands it", and this tier is that demand (spec tasks 2.1–2.3, engine `<this commit>`; fork skip `<fork>`). (1) **`should_buffer` extended** to activity started + resolution events (`ActivityTaskStarted/Completed/Failed/TimedOut/Canceled`) and `WorkflowExecutionOptionsUpdated`, matching v1.31.0's whitelist-complement `bufferEvent` (event_store.go:263-318). Kernel emits route through a new `emit_or_buffer` (real id, or the shared `BUFFERED_EVENT_ID = -123` sentinel when a WFT is started). **The live activity-start path is the RUNTIME's direct-construct `start_activity_task` (the kernel `apply_activity_started` is vestigial), so it also had to become buffer-aware** — it buffers the `ActivityTaskStarted` (sentinel started id) when a WFT is started, dispatching the task anyway since its token is keyed on the scheduled event id. (2) **`flush_buffered` rewritten** with v1.31.0's `reorderBuffer` (stable two-way partition — resolution-class events flush AFTER all others, so a `*Started` always precedes its `*Completed`) + `wireEventIDs` (each resolution's `started_event_id` back-patched from the real id its buffered `*Started` received, keyed on the shared scheduled id; plus a durable back-fill of the activity's started id so a resolution arriving after the flush still wires). A buffered `WorkflowExecutionOptionsUpdated` flips its `RequestIdInfo` from `{buffered:true, event_id:0}` to the real id on flush (Describe assertion in `TestBufferedEvents`). (3) **Count limit** (`enforce_buffered_event_limit`, `MAX_BUFFERED_EVENTS`=100, the v1.31.0 default — not an override): the 101st buffered signal force-fails the started WFT with exactly one `WorkflowTaskFailed(FORCE_CLOSE_COMMAND)`, flushes, and reschedules a fresh normal task that redelivers all 101 signals; the workflow survives (`TestMaxBufferedEventsLimit`, `TestRateLimitBufferedEvents` → NotFound "Workflow task not found." on the stale completion). Skip: `TestBufferedEventsMutableStateSizeLimit` — needs `OverrideDynamicConfig(MutableStateSizeLimitError=410KB)` so 100KB signals exhaust mutable state at a test-sized threshold; unreachable at the v1.31.0 default 8MB and undeliverable out-of-process, so the size-limit terminate is deliberately not implemented (established OverrideDynamicConfig-class skip; the sibling count-limit leaf passes on the default). OPEN (Phase-2 remainder, not corpus-demanded here): child-workflow / Nexus / external resolution buffering (their tiers — the flush machinery is already general); dedicated kernel goldens for the activity-reorder spine (corpus is the byte-stable 3× verification). |
| 2.12 | `TestUpdateWorkflowSdkSuite` + `TestWorkflowUpdateSuite` + `TestUpdateWithStartSuite` | ✅ **CLEAN — 6 pass / 0 fail / 0 skips + 69 pass / 0 fail / 11 classified skips + 37 pass / 0 fail / 5 classified skips** (3× stress each, byte-stable; Tiers 1.1–2.11 re-verified unregressed; `cargo test --workspace` green) | 2026-07-07 | Biggest tier of the campaign (103+ leaves; baseline functional 8 pass under a panic mask). Landed as five waves. **Wave A** (`d2df062d`): send-once update delivery + accepted-set dedupe, `UpdateRejected` event removed (rejections are traceless — the event poisoned SDK replay with a TMPRL1100 nondeterminism panic loop), WFT-timeout zero-normalization (present-zero SDK durations defeated the 10s default → local-activity heartbeat busy-loop), unreferenced-message splice, abort taxonomy (AbortedByClosingWorkflow NotFound / ErrWorkflowClosing retryable / AcceptedUpdateCompletedWorkflow failure outcome). **Wave B** (`05798cb1`): `ExecuteMultiOperation` decision ladder (accepted multi-op spec). **Wave C — the speculative-WFT model** (accepted spec `.kiro/specs/speculative-wft/`, kernel pre-authorized; K+E `cff206f9`, R.2/3/4 `87d2ce05`, R.1 `d1f49d7f`, M.1 `3d9109a9`, close-out `10710ec1`; fork skips `9a9bd7bcb` + metrics bridge `b4befe147`): **(K)** `WORKFLOW_TASK_TYPE_SPECULATIVE` — attempt-1 no-trace tasks with virtual event ids; drop predicate (rejection-only ∧ ¬heartbeat ∧ events-window 0/10 by `discard_speculative_workflow_task_with_events`) rewinds the SDK via `ResetHistoryEventId`; late materialization otherwise; convert-to-normal on buffered signal / new-events-at-start; `BadUpdateWorkflowExecutionMessage` cause (appended LAST, postcard) + resurrect-from-AcceptedRequest; failure-capable `WorkflowExecutionUpdateCompletedV2` (old variant decode-only). **(R)** precise per-run in-memory timers (`SpeculativeTimerSet`) for the pinned 5s normal-queue STS + sticky STS + start-to-close — the 1s WFT-timeout sweep can't meet the corpus's ~100ms firing margin; poll discards superseded broker entries (Invariant I.1); stale completions → NotFound "Workflow task not found."; sticky-first dispatch with immediate normal-queue fallback when no sticky poller waits (`StickyWorkerUnavailable` swap, updateworkflow/api.go:224-233); server-decided WFT failures abort Sent waiters with WorkflowNotReady "…unexpected workflow task failure." while explicit `RespondWorkflowTaskFailed` keeps the update admitted + redelivers; RejectUnprocessed auto-rejects delivered-but-ignored updates with `unprocessedUpdateFailure` (kernel prunes via `delivered_update_ids` before the K7 follow-up decision, keeping admitted-set consistency); updates drain in admission order (`admitted_seq`). **(M)** namespace-labelled `speculative_workflow_task_commits`/`_rollbacks` + timer `task_requests`/`start_to_close_timeout` tagged `TimerActiveTaskSpeculativeWorkflowTaskTimeout`, kernel-signalled via metric dispatch ops, bridged in the fork. **Close-out** (`10710ec1`): worker rejection WINS over close-abort when one completion both rejects + closes (waiters pre-claimed before commit so the lane's close-drain can't abort first); consistent-query buffer pinned to v1.31.0's `MaxBufferedQueryCount` default **1** (was an invented 256) with typed `ErrConsistentQueryBufferExceeded` (RESOURCE_EXHAUSTED, BUSY_WORKFLOW/NAMESPACE) — tokeira needs no "clear WF context" analogue since the admitted update + pending speculative task are durable and delivery resumes without re-admission; empty sticky `worker_task_queue` tolerated as clear-stickiness; `WorkflowTaskScheduled` serializes `TaskQueue.Kind=NORMAL`. Recorded owner deviations (implementer-response.md): unknown-update NotFound implemented per accepted spec Req 6.2 (v1.31.0 wraps it in InvalidArgument at the frontend; corpus passes either way); never-admitted `Completed` takes the wasn't-found path. Skips: 11 functional + 5 UWS, all established registry classes (OverrideDynamicConfig / fault-injection / terminate-timing). OPEN (spec T/D phases, not corpus-visible): F2 re-arm-on-load (needs sweep queries to carry task_type/deadlines; single-node corpus never reloads mid-test), T.1 P1-P6/G1/G2 coverage audit + T.2 runtime/edge tests (goldens (a)-(e) + timeout shapes landed with K), broker grace-demotion exemption for speculative tasks (the precise timer reclaims a lost task before the 5s grace window), D.1 architecture-doc amendments. |
| 2.11 | `TestCancelWorkflowSuite` | ✅ **CLEAN — 5 pass / 0 fail / 0 skips** (3× stress; Tiers 1.1–2.10 re-verified unregressed) | 2026-07-05 | Baseline 1/4 (only `TargetNotFound` passed). Ultracode pattern (3-agent map + 3-lens adversarial review; the review found 1 real blocker — fixed — plus concerns, the cheap ones fixed, the rest documented here). (1) **Cancel of a closed or already-cancel-requested run is a success NO-OP** — no event, no WFT, RPC returns OK ("the request to cancel this workflow is a success even if the target workflow has already finished" + the `IsCancelRequested` short-circuit, requestcancelworkflow/api.go:44-53,74-81): kills the duplicate `WorkflowExecutionCancelRequested` on repeat cancels AND turns cancel-external-against-a-finished-target into the source's `ExternalWorkflowExecutionCancelRequested` SUCCESS event (the `TargetFinished` leaf) since the publisher's Applied maps to success. **Review blocker fixed alongside**: the lane's close side-effects (parent `ChildResolved` notify, CaN successor materialization) keyed on `new_state.closed_at` — the new noop commit against a closed run would re-fire them, and `apply_child_resolved` is keyed by child workflow id with no run fence, so a cancel hitting a closed child could resolve the parent's REUSED child id with the old incarnation's result; the close branch now requires a terminal event authored by THIS transition. (2) **`ExternalInitiatedEventId` threading**: the delivered cancel carries the initiator's initiated event id + `history-service` identity (transfer_queue_active_task_executor.go:1544-1567) — the target's `WorkflowExecutionCancelRequested` now shows `ExternalInitiatedEventId`/`ExternalWorkflowExecution` (the `TargetRunning` leaf asserted 5, got 0); direct-RPC cancels now record the caller's identity too (event_factory.go:578-590). (3) **`CancelWorkflow` command `Details` pass-through** onto `WorkflowExecutionCanceled` (was a unit variant; translate discarded the payload; event_factory.go:592-604). (4) **Start+RequestCancel same-child-same-WFT rejection** (K4 invalid-command seam, fifth cause): new `WorkflowTaskFailedCause::BadRequestCancelExternalWorkflowExecutionAttributes` (appended LAST — the enum is embedded in postcard-persisted `WorkflowTaskFailed` events and postcard discriminants are positional; NOTE Tier 1.7 inserted `BadRecordMarkerAttributes` mid-enum, a pre-existing upgrade-decode debt for pre-1.7 histories) + the exact v1.31.0 messages for the pair check and WorkflowId-not-set (command_attr_validator.go:250-293; batch-local children discriminated by `initiated_event_id > workflow_task_completed_event_id`, exactly v1.31.0's `initiatedChildExecutionsInBatch`). Atomicity was already right: one TransitionBuilder per completion, so the reject discards the StartChild event + dispatch — the child never exists (leaf asserts Describe→NotFound). (5) **`workflow not found for ID: <id>`** NotFound message (GetCurrentExecution rewrite, execution_manager.go:855-859; repo-wide grep found no consumer of the old `{ns}/{wf}` text). (6) **Publisher fidelity**: self-cancel guard (ns+wfid both match → pre-delivery Failed, transfer_queue_active_task_executor.go:546-559 — run id deliberately ignored), canonical `EXTERNAL_WORKFLOW_EXECUTION_NOT_FOUND` cause string (the Failed event's cause enum serialized UNSPECIFIED before), nil target namespace now inherits the source namespace (handler default; also closes a self-cancel-guard bypass). (7) **Transient-suffix on an EMPTY final history page**: the synthesized attempt>1 `WorkflowTaskScheduled` suffix keyed on the page's last event id and vanished when the real events exactly filled `MaximumPageSize` (the leaf's 5-event history vs the harness's page size 5); the suffix now keys on the reader's position (token fallback), matching v1.31.0's append-on-last-page (get_history_util.go:236-248,438-457). OPEN (review-noted, not corpus-visible): cancel-external attribute validation is partial (no RunId-UUID/length checks, no cross-namespace gate — v1.31.0's `system.enableCrossNamespaceCommands` defaults FALSE and the suite overrides it TRUE; tokeira allows cross-ns unconditionally, matching the enabled state); command `Reason`/`ChildWorkflowOnly` still dropped at translate (delivery-time parent check unimplemented; delivered reason stays synthesized); run-id-pinned lookups reuse the current-execution NotFound message and the direct cancel RPC ignores `run_id`/`first_execution_run_id`; the success-noop still commits a seq-bumping state rewrite (v1.31.0's `Noop:true` writes nothing — `StateTransitionCount` could diverge if a future leaf pins it); missing-namespace failures render `EXTERNAL_WORKFLOW_EXECUTION_NOT_FOUND` not `NAMESPACE_NOT_FOUND` (hash-derived namespace ids can't distinguish). |
| 2.10 | `TestQueryWorkflowSuite` | **8 pass / 0 fail / 0 skip / 0 unfinished** | — | All active queries pass. The registry excludes `TestQueryWorkflow_NonStickyMultiPageHistory` before it starts. |
| 2.9 | `TestSignalWorkflowTestSuite` | ✅ **CLEAN — 11 pass / 0 fail / 0 skips** (3× stress + 4× flake-hunt; Tiers 1.1–1.8 re-verified unregressed) | 2026-07-05 | Baseline 3/9. Six fixes, adversarially reviewed by a 3-lens workflow before landing (the review found 2 real blockers, both fixed). (1) **Run-scoped request-id dedupe**: the durable dedupe table treated (namespace, workflow_id, request_id) as globally unique; v1.31.0's request ids live in each run's mutable state, so a request id reused against a NEW run (signal-with-start after the prior run closed — the corpus reuses one RequestId across sequential calls) is fresh (mutable_state_impl.go:2361-2398). Both stores fixed (memory + DSQL, whose INSERT became a takeover upsert). **Review blocker fixed alongside**: the closed-incumbent retry dedup that the old global check accidentally provided is now explicit — `resolve_conflict` consults the closed latest run's `request_id_infos` (STARTED-authored ids) before reuse policy, returning DedupRetried exactly like v1.31.0's handleConflict. (2) **`workflowCloseAttempted` gate**: an UnhandledCommand-bounced close sets a runtime-local bit (the in-memory mirror of v1.31.0's volatile ms field, set AFTER the WFT-failed persist per the review's race finding); signals arriving while the retry WFT is STARTED get v1.31.0's `ErrWorkflowClosing` — RESOURCE_EXHAUSTED, cause BUSY_WORKFLOW, scope NAMESPACE, exact message, typed detail on the wire (signal_workflow_util.go:63-70, consts/const.go:62-67). Gate self-heals stale bits on closed runs. SCOPE (review-noted, not corpus-visible — **v1.31.0-faithful, do NOT "harden"**): the node-local bit mirrors v1.31.0's *volatile* in-memory `workflowCloseAttempted` — a plain `MutableStateImpl` struct field (mutable_state_impl.go:191), NOT persisted, reset to false on every mutable-state reload/failover/cache-eviction; tokeira's owner-local bit is the same model, not weaker. Internally/kernel-dispatched external signals bypass the gate, also matching v1.31.0: its `ValidateSignal` gate runs only on the client-facing SignalWorkflowExecution / SignalWithStart / Update paths (signalworkflow/api.go:55, signalwithstartworkflow, updateworkflow/api.go:148) — never on internally-delivered signal-external. Making the bit durable or gating internal delivery would DIVERGE from v1.31.0. Safety is unaffected regardless: history is authority, so a bypassed signal is buffered and re-evaluated by the retry close WFT. (3) **First-WFT backoff respected by signals**: `apply_signal` no longer schedules a WFT while the start-delay timer is armed (cron initial interval / client start delay) — `CreateWorkflowTask := !IsWorkflowPendingOnWorkflowTaskBackoff` (signalworkflow/api.go:70-74); the backoff timer's fire schedules the first WFT. Kernel spec-completion of the accepted start-delay machinery. Review-noted divergence (not corpus-visible): v1.31.0's signal-with-start on an EXISTING backing-off run skips the delay. (4) **External-signal command fidelity**: the command's header now travels on the dispatch and lands on the target's `WorkflowExecutionSignaled` event; delivered identity is `history-service`; a SELF-signal (same namespace + workflow id, run id irrelevant) fails with `SignalExternalWorkflowExecutionFailed` before delivery (transfer_queue_active_task_executor.go:683-697, 1574-1604). (5) **Typed closed-run + reject errors**: `KernelRejected(RunClosed)` → NotFound "workflow execution already completed" (ErrWorkflowCompleted, consts/const.go:51) for every closed-run mutation; start/signal-with-start policy rejections now render v1.31.0's exact `WorkflowExecutionAlreadyStarted` messages per reason (running / reject-duplicate / allow-failed-only, workflow_id_dedup.go:95-129). (6) **Projection idle-backoff flake** (caught by stress: 2-of-3 failures at exactly 4.02s): the projection worker's idle backoff capped at 5s — longer than the corpus's 4s `WaitForESToSettle` visibility budget — so a long-idle partition slept through the ListOpen assert; cap now 1s. Also fixed en passant: Tier 1.8's `skip_serializing_if` on `Payload.external_payloads` broke the DSQL postcard codec's encode/decode symmetry (positional format) — caught by workspace-level codec proptests; attribute removed. |
| 1.8 | `TestGetHistoryFunctionalSuite` + `TestRawHistorySuite` + `TestRawHistoryClientSuite` | ✅ **CLEAN — 6 pass / 0 fail (×2 transition-history variants) + 0 pass / 0 fail / 1 classified skip + 2 pass / 0 fail** (3× stress each; Tiers 1.1–1.7 re-verified unregressed) | 2026-07-04 | Baseline 0/6 + 0/1 + 1/1. Five fixes. (1) **Backlog fairness livelock** (gated `_All` and any late-arriving poller): the control loop re-seeds a queue's drain budget as `share × completed polls in window`, but a PARKED long-poll counts only at completion — a queue whose first poller arrived after its task aged into the durable backlog (5s grace) sat at budget 0 forever (no drain → poll never completes → no polls counted → budget 0). Each parked poller now floors the effective drain budget (`workflow_waiter_counts`); unit test pins the zero-budget drain. (2) **Close-filter token override**: the gRPC translation force-emptied `next_page_token` for close-event-filtered responses; v1.31.0 keeps the token live while the run is open so the client keeps long-polling until the close event (getworkflowexecutionhistory/api.go:488) — the edge core's token semantics now pass through. Long-poll hold aligned to v1.31.0's 20s `HistoryLongPollExpirationInterval` (was 60s). (3) **Reset successor materialization** (gated `TestGetHistoryReverse_MultipleBranches`; the successor previously hung to run-timeout): the fork cut copied history INCLUSIVE of the WFT-finish fork event while dropping its command events (incoherent state, nothing pending, nothing dispatched); v1.31.0 rebuilds to `WorkflowTaskFinishEventId - 1` (resetworkflow/api.go:119) — the cut is now exclusive in both stores (memory + DSQL), and the lane's reset block submits `WorkflowTaskFailed(ResetWorkflow)` to the successor off-lane (`AddWorkflowTaskFailedEvent` w/ RESET_WORKFLOW, workflow_resetter.go), which authors the failure and re-dispatches a fresh task through the ordinary path. NOTE: v1.31.0 also clears the WFT attempt for RESET_WORKFLOW (workflow_task_state_machine.go:924-926 — real scheduled event, not transient); not pinned by these leaves, kernel-frozen, noted for the reset-suite tier's raise. (4) **External payloads carried end-to-end**: the domain `Payload` gained `external_payloads` (dropped at every proto boundary before — silent data loss for external-payload round-trips); `ExternalPayloadsEnabled` defaults TRUE in v1.31.0 so the stats are unconditional: Describe derives `ExternalPayloadCount`/`SizeBytes` from committed history via a serde-tree fold mirroring `proxy.VisitPayloads` (external_payload_size.go; search attributes naturally excluded — typed, never `Payload`). (5) Skip: `TestGetWorkflowExecutionHistory_GetRawHistoryData` — requires suite-level `SendRawWorkflowHistory=true` (default false), and the raw path REPLACES parsed History with blobs (api.go:101), so it cannot be honored unconditionally; established OverrideDynamicConfig-class registry skip (fourth of its class). |
| 1.7 | `TestWorkflowFailuresTestSuite` | ✅ **CLEAN — 3 pass / 0 fail / 0 skips** (3× stress; Tiers 1.1–1.6 re-verified unregressed) | 2026-07-04 | Baseline 0/3 (harness panic + missing validation + visibility parse error). Landed four fixes. (1) **Partial-history license**: `is_sticky_match` now requires sticky-QUEUE dispatch (dispatch queue ≠ run queue), not worker-identity affinity — the degraded empty-queue hint armed on every WFT start made a transient retry's normal-queue redelivery attach suffix-only history, and the harness panicked slicing `events[PreviousStartedEventId:]` (13 vs 7 attached); v1.31.0 trims only when the run's sticky queue is set (`setHistoryForRecordWfTaskStartedResp`, recordworkflowtaskstarted/api.go:272-278; `IsStickyTaskQueueSet`, api.go:418). The reserved-start sync-match path also stopped claiming sticky. (2) **Req B.6 timestamp fidelity**: late-materialized transient Scheduled/Started events stamp the task's ACTUAL schedule/start times via new `emit_at` — the leaf asserts the persisted started time equals the poll-observed one, ≥1s before the close event (`workflowTask.ScheduledTime/StartedTime` in `AddWorkflowTaskCompletedEvent`, workflow_task_state_machine.go:768-800). (3) **RecordMarker validation + wire-message model**: empty MarkerName fails the WFT with new `BAD_RECORD_MARKER_ATTRIBUTES` (`ValidateRecordMarkerAttributes`, command_attr_validator.go:194-211); kernel `Reject::InvalidCommandAttributes.message` became `Option<String>` mirroring v1.31.0's nullable `causeErr`, the runtime composes the wire message (`"{cause}: {causeErr}"` / bare cause per `workflowTaskFailedCause.Message()`) and persists it as the WFT-failed event's `ServerFailure` — the corpus asserts `"BadRecordMarkerAttributes: MarkerName is not set on RecordMarkerCommand."` verbatim while Tier 1.6's bare `"UnhandledCommand"` still holds. (4) **Visibility filter conjunction**: `split_top_level` is now quote- and BETWEEN-aware — the legacy list-closed conversion emits `CloseTime BETWEEN 'a' AND 'b' AND WorkflowId = 'x'` and the old `split_once(" AND ")` ate the range connective ("unsupported filter expression"). Sticky S4 (fail clears sticky, no attempt increment — workflow_task_state_machine.go:1010-1015) located but NOT demanded: these leaves never arm a real sticky queue; stays open. |
| 1.6 | `TestTransientTaskSuite` | ✅ **CLEAN — 2 pass / 0 fail / 1 classified skip** (3× stress; Tiers 1.1–1.5 re-verified unregressed) | 2026-07-04 | Baseline 1/2. Landed the **UnhandledCommand contract**: a close command (Complete/Fail/Cancel/ContinueAsNew) with buffered events REJECTS the completion; the runtime persists the `WorkflowTaskFailed(UNHANDLED_COMMAND)` transition (unless a transient attempt keeps failing on another cause — dropped to time out) and errors the call with `INVALID_ARGUMENT("UnhandledCommand")` — mirroring v1.31.0's handler/API split (`hasBufferedEventsOrMessages` close guards + respondworkflowtaskcompleted/api.go:455-485,739-742). This REVISED the K4 seam: the kernel no longer converts internally — it rejects with the cause, the lane boundary now preserves typed rejects (`KernelRejected` wrapper, display-compatible with every existing string matcher), and `complete_workflow_task` runs the persist-then-error contract; the invalid-cancel goldens moved to the reject contract and buffering property P5 now models worker-close-past-buffer as impossible. The buffered flush resets the retry to a real attempt-1 task (Tier-1.2 rule (i)) — the leaf's `WithExpectedAttemptCount(1)` pins it. Skip: `TestTransientWorkflowTaskHistorySize` — requires `OverrideDynamicConfig(HistorySizeSuggestContinueAsNew=20KB)`; established OverrideDynamicConfig-class registry skip (fork). |
| 1.5 | `TestUserTimersTestSuite` + `TestWorkflowTimerTestSuite` | ✅ **CLEAN — 1 pass / 0 fail + 2 pass / 0 fail, 0 skips** (3× stress each; Tiers 1.1–1.4 re-verified unregressed) | 2026-07-04 | Baseline: UserTimers already clean; WorkflowTimer 1/1 — `TestCancelTimer_CancelFiredAndBuffered` died on `kernel rejected command: unknown timer` (the timer fired mid-WFT, was appended immediately and removed from state, so the same WFT's CancelTimer found nothing). Landed the **event-buffering Phase 2 timer slice** (spec `kernel-event-buffering`; the deferral trigger — "until a completion-during-started-WFT leaf demands it" — met by this leaf): `TimerFired` now buffers during a started WFT (`should_buffer`), and `CancelTimer` on a fired-and-buffered timer DELETES the buffered `TimerFired` so only `TimerCanceled` reaches history (`GetAndRemoveTimerFireEvent` in `AddTimerCanceledEvent`, mutable_state_impl.go @ v1.31.0); with the buffer emptied the close-flush emits nothing and no spurious follow-up WFT is scheduled. A truly-unknown CancelTimer now FAILS THE WORKFLOW TASK with the new `BAD_CANCEL_TIMER_ATTRIBUTES` cause via the K4 invalid-command seam (previously a gRPC-level command reject). Two golden pins added (buffered-fired cancel spine; unknown-cancel WFT failure). |
| 1.4 | `TestStickyTqTestSuite` | ✅ **CLEAN — 2 pass / 0 fail / 0 skips** (3× stress; Tiers 1.1–1.3 re-verified unregressed) | 2026-07-04 | Baseline 0/2 (both leaves waited for a `WorkflowTaskTimedOut {SCHEDULE_TO_START}` event tokeira could never write). Landed the **sticky task-queue model** (raise `docs/HANDOVER-sticky-taskqueue.md` — retired to git history — S1–S3+S5 as one gating unit per Kiro's in-doc §7; S4 deferred to Tier 1.6): `StickyAffinity` carries the sticky queue + per-dispatch schedule-to-start timeout (the edge validated the queue name and discarded it); sticky-held WFTs dispatch ONTO the sticky queue with `PendingWorkflowTask.schedule_to_start_deadline` (attempt-1-guarded; empty-name pre-S1 encodings degrade to the sync-match hint); `WorkflowTaskTimeoutType::ScheduleToStart` accepted on an UNSTARTED task — real timed-out event, sticky cleared, attempt NOT incremented (`ApplyWorkflowTaskTimedOutEvent`, workflow_task_state_machine.go:263-268), fresh attempt-1 reschedule on the normal queue; `Command::ResetSticky` (real `ResetStickyTaskQueue` RPC) clears affinity while the dispatched task's deadline survives (leaf 2's exact pin). Runtime: the WFT timeout scanner gained a `ScheduleToStart` kind (lane post-commit tracks unstarted deadlines; recovery unchanged semantics). Two integration bugs found by the bar: `commit.rs` removed unstarted pending tasks from timeout tracking (start-to-close-era logic erasing the S2S entry), and the `ReturnNewWorkflowTask` eager-return claimed from the normal queue while the WFT sat on the sticky queue (broke Tier 1.2's heartbeating leaf until fixed — claims now follow the actual dispatch queue). |
| 1.3 | `TestActivityTestSuite` + `TestActivityClientTestSuite` | **14 pass / 0 fail / 0 skip / 0 unfinished** | — | All nine activity and five client tests pass, including worker replies. |
| 1.2 | `TestWorkflowTaskTestSuite` | ✅ **CLEAN — 8 pass / 0 fail / 1 classified skip** (3× stress; Tier 1.1 re-verified unregressed 3×) | 2026-07-03 | Baseline 4/5/0, no hangs (Tier-1.1 groundwork carried the regular-WFT + raw-history cases). Landed: the **transient-WFT model** (spec `transient-wft`, Req 0 accepted — supersedes Feature-2's per-attempt-event design): attempt>1 WFTs live off-history with virtual ids (`mutable_state_impl.go:2250`, `workflow_task_state_machine.go:322-597`), only attempt-1 fail/timeout persists its event, transient force-close writes nothing (`workflow/util.go:118-120`), buffered-flush + new-events-by-start conversions reset to attempt-1 real events, success materializes Scheduled+Started late, and poll/GetHistory synthesize the virtual suffix (CLI/UI excluded, `get_history_util.go:427`). Phase A (buffered-flush-resets-retry) by Kiro; Phase B kernel completion + runtime/edge synthesis by Claude. Remaining skip: `TestWorkflowTaskHeartbeatingWithEmptyResult` — permanent `OverrideDynamicConfig` out-of-scope (WFT heartbeat timeout; owner decision, no knob). |
| 1.1 | `TestWorkflowTestSuite` | ✅ **CLEAN — 32 pass / 0 fail / 2 classified skips** (3× stress) | 2026-07-03 | Session-start baseline: suite could not finish (history-pagination infinite loop read as a hang), then 5 pass / 29 fail. Landed: history empty-page-token (corpus-wide unblock), start-response status/link fidelity, request-id dedup + terminate-on-conflict, per-NS-TQ rejection, activity retry defaults, incremental eager-WFT history (`20388323`, `d3fd2b7a`, `2d534260`), kernel event-buffering Phase 1 + force-close ordering (`4f70f6dc`, spec `kernel-event-buffering`), OnConflictOptions attach history fidelity, RunKey/run-id wire split, search-attribute wire codec + banned-predefined admission. 2026-07-03: the workflow retry chain landed (spec `workflow-retry-chain`, implemented by Kiro; harness confirmation surfaced 4 conformance fixes — ServerFailureInfo retryability per retry.go:115, execution_time = start + first-WFT backoff in projection AND Describe, and the FixFollowEvents legacy-client rewrite the corpus exercises via a simulated 1.3.1 Java SDK) — `TestWorkflowRetry`/`TestWorkflowRetryFailures` unskipped and GREEN. Remaining skips: `multiOp` (MultiOperation deferred → `api-conformance-multi-operation`), `OnConflictOptions_failed_max_callbacks` (OverrideDynamicConfig class). |

## Tier-1 + compatibility infra — outstanding

- **[Behavioural conformance](../../.kiro/specs/conformance-harness/design.md)** has an independent
  activity model and a [behavioural ledger](../conformance/behavioural-ledger.md) with executed
  decision comparisons, source citations, correction commits and explicit branch gaps. These
  comparisons are provisional; the two source-only boundary rules retain their catalog reasons.
  Local mutation evidence measures the named comparisons’ sensitivity and retains survivors as
  oracle gaps unless equivalence is explained. It supplies no calibrated behavioural coverage;
  the ledger check rejects catalog calibration claims before the corpus directory exists.
  All 121 target RPCs and eight newer wire methods are enumerated separately, with no scenario,
  corpus or Tier 2 evidence imported yet. Direct-service scenarios, the scripted worker,
  interleavings, corpus calibration and the state-aware coverage gate remain outstanding.
  Tier 2 results above remain separate.
- **`temporal-compatibility`** (tasks.md, 9 top-level tasks open): matrix-completeness properties (3),
  kernel `cfg_feature!` adoption (4), edge `dispatch_rpc` adoption (5), the Buffa/connect-rust
  compatibility service (7), the `tkr compat` CLI (8), the CI checks (9), the Dagger compatibility module
  (10) + versioned build/lockfile policy (11), final verification (14). Release-process aspects feed
  [`infra.md`](./infra.md).
- **`temporal-compatibility-surface`**: ✅ complete — the queryable matrix spine both tiers consume.

## Active conformance specs (detail-by-reference)

- [`functional-test-order.md`](./functional-test-order.md) — the order to drive Temporal's functional
  suites (Tier-2) against `tokeirad`, in/deferred/out partition, plus the in-process metrics-capture
  analysis.
- [`edge-unimplemented.md`](./edge-unimplemented.md) — current flat indicator of public-edge RPCs
  answering `UNIMPLEMENTED`, split into in-scope gaps vs intentional. Generated from the edge handlers.
- `nexus-async-completion` — async Nexus completion (C4b blocker for Odori's durable path); Wave 0 done,
  Wave 1 handed to Claude (`docs/HANDOVER-nexus-async-completion.md`, retired to git history).
- `workflow-id-conflict-policy-concurrency` — done (conflict-policy concurrency; `TestNexusWorkflowTestSuite`).
- `temporal-functional-conformance/reference/FINDINGS.md` — deep per-cluster investigation, ground-truth
  citations, and the Implementer Mandate. **Status lives here; investigation detail lives there.**
