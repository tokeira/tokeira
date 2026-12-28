# Functional conformance — suite test order

> The order in which to drive Temporal's functional Go test suites (the Tier-2 corpus) against
> `tokeirad`. The first ten tiers follow the [v1.31.0 scope](../conformance/v1.31.0/README.md).
> For v1.32.0, rows 4.24, 5.30 and 5.32 pair additional entrypoints with their original suites.
> Tiers 11–15 cover the other suites marked `new-suite` in the
> [per-suite comparison](../../.kiro/specs/temporal-v1.32-compatibility/reference/FINDINGS-v1.32.0.md#per-suite-comparison).
> A tier identifies the suite and its owner. The fork's skip registry can exclude individual
> tests or an entire entrypoint. [`conformance.md`](./conformance.md) records the results.

Counts are **pass / fail / skip / unfinished** for terminal tests per run,
in suite order. The [lifecycle and batch checkpoint](./conformance.md#lifecycle-and-batch-checkpoint)
covers 43 suites, each run three times on server `6ef121a6` with fork
`af21f04b`. The [standalone activities checkpoint](./conformance.md#standalone-activities-checkpoint)
on `f7632349` with the same fork supplies the other activity counts in
rows 6.34, 13.74 and 13.60 and the context metadata exclusion.
The [Nexus checkpoint](./conformance.md#nexus-checkpoint) supplies the
callback, link, Nexus, signal and update SDK counts from three runs on
`913246b3`. The [worker deployments checkpoint](./conformance.md#worker-deployments-checkpoint)
repeats those results and supplies the deployment, versioning and queue
counts from three runs. The [successor mappings](../../.kiro/specs/temporal-v1.32-compatibility/reference/FINDINGS-v1.32.0.md#successor-mappings)
keep renamed and split suites under their original numbers.

## Ordering principle

Foundational suites gate everything else. A broken start / workflow-task / activity path cascades into
every later suite's *setup*, so the corpus's failures collapse into a few root causes (FINDINGS). Fix and
verify the foundation first; each tier assumes the tiers above it pass. Within a tier, order is by
dependency then cost. Run the rows in table order. Their numbers stay fixed so the Ledger can cite them.

## In-scope — run in this order

### Tier 1 — Core execution (everything depends on these)

| # | Suite | Exercises |
|---|-------|-----------|
| 1 | `TestWorkflowTestSuite` | Start → WFT → complete; the spine. |
| 2 | `TestWorkflowTaskTestSuite` | WFT lifecycle, completion commands, failures. |
| 3 | `TestActivityTestSuite`, `TestActivityClientTestSuite` | Scheduling, worker replies, heartbeats and timeouts. Both suites match the standalone checkpoint test for test. 9 / 0 / 0 / 0 and 5 / 0 / 0 / 0. |
| 4 | `TestStickyTqTestSuite` | Sticky task-queue replay boundary. 2 / 0 / 0 / 0. |
| 5 | `TestUserTimersTestSuite`, `TestWorkflowTimerTestSuite` | Timer start/fire/cancel. |
| 6 | `TestTransientTaskSuite` | Transient WFT / retry. |
| 7 | `TestWorkflowFailuresTestSuite` | Failure propagation + `Failure` object fidelity. |
| 8 | `TestGetHistoryFunctionalSuite`, `TestRawHistorySuite`, `TestRawHistoryClientSuite` | History read + pagination + long-poll. |

### Tier 2 — Messaging & control

| # | Suite | Exercises |
|---|-------|-----------|
| 9 | `TestSignalWorkflowTestSuite`, `TestSignalWorkflowTestSuiteLegacy` | The unsuffixed name matches no test. The legacy suite checks signal delivery, headers and links. 0 / 0 / 0 / 0 and 11 / 0 / 0 / 0. |
| 10 | `TestQueryWorkflowSuite` | Query dispatch and queries on idle workflows. The registry excludes the non-sticky multi-page history test before it starts. 8 / 0 / 0 / 0. |
| 11 | `TestCancelWorkflowSuite` | Cooperative cancel. |
| 12 | `TestWorkflowUpdateSuite`, `TestUpdateWorkflowSdkSuite`, `TestUpdateWithStartSuite` | Update lifecycle, long polling and update-with-start. Only the SDK suite ran at the Nexus checkpoint. It excludes one case requiring registered callbacks. 5 / 0 / 0 / 0. |
| 13 | `TestWorkflowBufferedEventsTestSuite`, `TestMaxBufferedEventSuite` | Signal/event buffering during WFT. |

### Tier 3 — Composition & lifecycle

| # | Suite | Exercises |
|---|-------|-----------|
| 14 | `TestChildWorkflowSuite` | Child start/resolve, parent-close policy. |
| 15 | `TestContinueAsNewTestSuite` | CAN linkage + carry-over. |
| 16 | `TestCronTestSuite`, `TestCronTestClientSuite` | Cron scheduling. |
| 17 | `TestResetWorkflowTestSuite`, `TestWorkflowResetTestSuite`, `TestWorkflowResetWithChildTestSuite` | Reset + reapply. |
| 18 | `TestEagerWorkflowTestSuite` | Eager workflow start. |
| 19 | `TestWorkflowDeleteExecutionSuite` | Post-close delete. |
| 20 | `TestSizeLimitFunctionalSuite` | Payload/history size limits. |
| 21 | `TestDescribeTestSuite` | `DescribeWorkflowExecution` pending-* population. |
| 22 | `TestWorkflowTaskReportedProblemsTestSuite` (`TestWFTFailureReportedProblemsTestSuite`) | WFT failure reporting. |

### Tier 4 — Visibility, metadata, namespaces, task queues

| # | Suite | Exercises |
|---|-------|-----------|
| 23 | `TestWorkflowVisibilityTestSuite` | List/Count, basic query surface. |
| 24 | `TestAdvancedVisibilitySuite`, `TestAdvancedVisibilitySuiteLegacy` | ORDER BY, BETWEEN, STARTS_WITH, keyword IN and null close times. Both entrypoints exercise the same converter (`v132-visibility-query-converter`). |
| 25 | `TestWorkflowMemoTestSuite` | Memo round-trip. |
| 26 | `TestWorkflowAliasSearchAttributeTestSuite` | Search-attribute aliasing. |
| 27 | `TestUserMetadataSuite` | `user_metadata` threading. |
| 28 | `TestNamespaceSuite`, `TestNamespaceInterceptorTestSuite` | Namespace CRUD + admission guard. |
| 29 | `TestTaskQueueSuite`, `TestPollerScalingFunctionalSuite` | Queue descriptions, partition checks and poller scaling (`v132-batch-operations-and-workers`). The registry excludes four matching cases and two AdminService reads. 7 / 0 / 4 / 0 and 4 / 0 / 0 / 0. |

### Tier 5 — Schedules, links, callbacks

| # | Suite | Exercises |
|---|-------|-----------|
| 30 | `TestScheduleV1`, `TestScheduleCHASM` | Schedule creation, description, updates, patches, deletion, listing and calendar/cron round-trips in both modes (`v132-lifecycle-fidelity`). 45 / 0 / 1 / 0 and 51 / 7 / 10 / 0. The [seven failures](conformance.md#the-default-schedulers-answers) expect the CHASM scheduler. |
| 31 | `TestLinksTestSuite` | Event links, including seven signal-with-start cases. 12 / 0 / 0 / 0. |
| 32 | `TestCallbacksSuiteHSM`, `TestCallbacksSuiteCHASM` | Completion callback admission and delivery (`v132-nexus`). Each mode excludes one token migration case. 11 / 0 / 0 / 0 each. |

### Tier 6 — Standalone activities and workflow activity controls

| # | Suite | Exercises |
|---|-------|-----------|
| 33 | `TestStandaloneActivityTestSuite` | Standalone execution, description, links, worker replies and callback refusals. The registry reports four skips for callbacks and operator commands. 173 / 0 / 4 / 0. |
| 34 | `TestActivityApiResetClientTestSuite`, `TestActivityApiUpdateClientTestSuite`, `TestActivityApiBatchUpdateOptionsClientTestSuite`, `TestActivityApiRulesClientTestSuite` | Workflow activity reset, direct update, batch update and rules. Only batch update ran again at the lifecycle and batch checkpoint. 22 / 0 / 0 / 0, 8 / 0 / 0 / 0, 3 / 0 / 0 / 0 and 4 / 0 / 0 / 0. |

### Tier 7 — Nexus

| # | Suite | Exercises | Note |
|---|-------|-----------|------|
| 35 | `TestNexusEndpointsCommonSuite`, `TestNexusEndpointsMatchingSuite`, `TestNexusEndpointsOperatorSuite` | Endpoint list ordering, matching and administration. 1 / 0 / 0 / 0, 13 / 0 / 0 / 0 and 28 / 0 / 0 / 0. | `v132-nexus` |
| 36 | `TestNexusAPIValidationTestSuite` | Request validation, including `service_name=frontend` on unknown-namespace requests. 16 / 0 / 0 / 0. | `v132-nexus` |
| 37 | `TestNexusWorkflowTestSuiteHSM` | Workflow operations in HSM. The corpus skips two standalone activity tests. The registry excludes 16 baseline leaves under 11 names. 24 / 0 / 2 / 0. | `v132-nexus` |
| 38 | `TestNexusApiTestSuiteWithLegacyErrorPaths`, `TestNexusApiTestSuiteWithTemporalFailures` | Task transport and completion in both error modes. Each excludes one deprecated versioning case. 23 / 0 / 0 / 0 each. | `v132-nexus` |

> The [metrics bridge](#in-process-metrics-capture-for-the-functional-tests)
> reads frontend request counts, errors and latency and the caller's
> operation outcomes and latency from Tokeira. The [Nexus results](./conformance.md#nexus-checkpoint)
> distinguish corpus skips from tests excluded by the registry.

### Tier 8 — Worker Deployments (GA)

| # | Suite | Exercises |
|---|-------|-----------|
| 39 | `TestWorkerDeploymentSuite` | Worker deployment creation, routing, version summaries and deletion. Three corpus skips and two registry exclusions. 56 / 0 / 3 / 0. |
| 40 | `TestDeploymentVersionSuite` | Deployment version descriptions, queue statistics and current and ramping versions. One registry exclusion. 65 / 0 / 0 / 0. |
| 41 | `TestVersioning3FunctionalSuite` | Deployment-based routing, pins, transitions and inheritance. Four corpus skips and 42 excluded methods. Each [15-minute run](./conformance.md#worker-deployments-checkpoint) counts terminal tests only. 287 / 0 / 4 / 0. |
| 42 | `TestWorkerRegistryTestSuite` | Worker heartbeat/registry (worker inventory). |

### Tier 9 — Edges of the public surface

| # | Suite | Exercises |
|---|-------|-----------|
| 43 | `TestHttpApiTestSuite` | HTTP API and namespace-tagged request metrics (`v132-lifecycle-fidelity`). Only `TestHTTPAPIHeaders` fails (`expected-until-flip`). 9 / 1 / 0 / 0. |
| 44 | `TestClientMiscTestSuite`, `TestClientDataConverterTestSuite` | Client-visible misc + data-converter passthrough. |

### Tier 10 — Task-queue delivery policy

| # | Suite | Exercises |
|---|-------|-----------|
| 45 | `TestPrioritySuite`, `TestFairnessSuite`, `TestFairnessAutoEnableSuite` | Priority ordering and fairness with explicit and automatic enrollment (`v132-batch-operations-and-workers`). 3 / 0 / 0 / 0, 1 / 0 / 0 / 0 and 1 / 0 / 1 / 0. |

### Tier 11 — Workflow requests, delivery and task queue statistics

| # | Suite | Exercises |
|---|-------|-----------|
| 46 | `TestWorkflowTypeEncodingSuite` | Workflow type names on the wire (`v132-lifecycle-fidelity`). 16 / 0 / 0 / 0. |
| 47 | `TestSignalWorkflowTestSuiteChasm` | Signal delivery through CHASM (`v132-lifecycle-fidelity`). 11 / 0 / 0 / 0. |
| 48 | `TestVersioning3OneTimeOverrideFunctionalSuite` | One-time deployment overrides (`v132-worker-deployments`). The registry excludes one child override method that installs an internal routing revision. 12 / 0 / 0 / 0. |
| 49 | `TestWorkflowCompletionPaginationTestSuite` | Workflow task completion pagination (`v132-gated-surfaces`). |
| 50 | `TestWorkerCommandsTaskSuite` | Delivery of worker commands (`v132-gated-surfaces`). |
| 51 | `TestDispatchCancelToWorkerWithEagerActivity` | Cancellation on an eager activity dispatch (`v132-gated-surfaces`). |
| 52 | `TestTimeSkippingTestSuite` | Workflow time skipping and the disabled feature response (`v132-gated-surfaces`). |
| 68 | `TestNilSearchAttributeSuite` | Filtering nil memo and search attribute values on workflow start and describe (`v132-lifecycle-fidelity`). 6 / 0 / 0 / 0. |
| 69 | `TestPrematureEosTestSuite`, `TestRelayTaskTestSuite` | History pagination when a signal arrives between pages and workflow task attempts after a relay timeout (`v132-lifecycle-fidelity`). 1 / 0 / 0 / 0 and 1 / 0 / 0 / 0. |
| 70 | `TestPauseWorkflowExecutionSuite` | Pause and unpause validation pass. The five tests of paused workflows fail waiting for `TemporalPauseInfo`. [`v132-lifecycle-fidelity`](../../.kiro/specs/v132-lifecycle-fidelity/requirements.md#requirement-11-pause-behaviour-outside-this-campaign) leaves those fixes outside the claim. 2 / 5 / 0 / 0. |
| 71 | `TestTaskQueueStats_Pri_Suite` | `DescribeTaskQueue` statistics with default matching, empty queues and non-root partition validation (`v132-batch-operations-and-workers`). 7 / 0 / 1 / 0. |

In row 11.71 the cache lifetime test reports a skip. The registry excludes
[seven forced matching scenarios](../../.kiro/specs/temporal-v1.32-compatibility/reference/FINDINGS-v1.32.0.md#exact-registry-additions)
and the [order-dependent multiple-task check](../../.kiro/specs/v132-batch-operations-and-workers/requirements.md#requirement-15-registry-ledger-and-kept-clean-suites)
before they start.

### Tier 12 — Callbacks, standalone Nexus, schedules and fast-forward

| # | Suite | Exercises |
|---|-------|-----------|
| 72 | `TestCallbacksMigrationSuite` | Callback delivery when the callback mode changes during a workflow (`v132-nexus`). 3 / 0 / 0 / 0. |
| 53 | `TestNexusStandaloneTestSuite` | List and count reject unknown namespaces with standalone operations disabled (`v132-nexus`). The registry accounts for 41 reported skips and 15 exclusions before startup. 2 / 0 / 41 / 0. |
| 54 | `TestMirroredIncludeExcludeSpec`, `TestMirroredIncludeExcludeSpecOnUpdate` | Matching-time limits with identical include and exclude calendars on create and update (`v132-lifecycle-fidelity`). 1 / 0 / 0 / 0 and 1 / 0 / 0 / 0. |
| 55 | `TestScheduleFarFutureActionTimes`, `TestScheduleManyCalendars` | Calendar limits and distant action times (`v132-lifecycle-fidelity`). 1 / 0 / 0 / 0 and 1 / 0 / 0 / 0. |
| 56 | `TestScheduleCountsVisibility`, `TestScheduleNextActionTimeVisibility` | Filtering by schedule counts and next action time (`v132-lifecycle-fidelity`). 0 / 1 / 0 / 0 and 0 / 1 / 0 / 0: v1.32.0's default scheduler [doesn't publish](conformance.md#the-default-schedulers-answers) these attributes. |
| 57 | `TestScheduleCHASMWorkflowPauseInteraction`, `TestScheduleV1WorkflowPauseInteraction` | Schedule interaction with paused workflows in both scheduler modes (`v132-lifecycle-fidelity`). The registry excludes both entrypoints before they start. |
| 58 | `TestTimeSkippingFastForwardFunctionalSuite` | Fast-forwarding a workflow clock (`v132-gated-surfaces`). |

### Tier 13 — Clock propagation, activity controls and workflow batches

| # | Suite | Exercises |
|---|-------|-----------|
| 59 | `TestTimeSkippingPropagationTestSuite` | Propagation of time skipping across executions (`v132-gated-surfaces`). |
| 73 | `TestActivityAPIBatchSecurityTestSuite` | `TestScheduleActivityOnPerNSTQ_Blocked` passes at both checkpoints for the reserved per-namespace queue refusal in `v132-lifecycle-fidelity`. 1 / 0 / 0 / 0. |
| 74 | `TestActivityApiPauseClientTestSuite` | Pausing and unpausing workflow activities through the legacy and execution APIs (`v132-standalone-activities`). 17 / 0 / 1 / 0. |
| 60 | `TestActivityUpdateExecutionOptionsApi` | Updating activity execution options (`v132-standalone-activities`). 4 / 0 / 0 / 0. |
| 61 | `TestWorkflowAPIBatchCancelClientTestSuite`, `TestWorkflowAPIBatchDeleteClientTestSuite`, `TestWorkflowAPIBatchTerminateClientTestSuite` | Cancelling, deleting and terminating workflows by target or query (`v132-batch-operations-and-workers`). 3 / 0 / 0 / 0, 3 / 0 / 0 / 0 and 4 / 0 / 0 / 0. |
| 62 | `TestWorkflowAPIBatchResetClientTestSuite`, `TestWorkflowAPIBatchSignalClientTestSuite`, `TestWorkflowAPIBatchUpdateOptionsClientTestSuite` | Resetting, signalling and updating selected workflows (`v132-batch-operations-and-workers`). 3 / 0 / 0 / 0, 5 / 0 / 0 / 0 and 3 / 0 / 0 / 0. |

The registry excludes `TestActivityApiPause_AttributesToActivityInContextMetadata`
before it starts because it requires `frontend.contextMetadataSetTrailer` enabled at
startup. This separate entrypoint has 0 / 0 / 0 / 0.

### Tier 14 — Activity parity, activity batches and Nexus operations

| # | Suite | Exercises |
|---|-------|-----------|
| 63 | `TestActivityParityTestSuite` | Comparing workflow and standalone retries, operator actions and metrics (`v132-standalone-activities`). The corpus skips `TestUnpauseWithoutPause/WorkflowActivity`. 206 / 0 / 1 / 0. |
| 75 | `TestActivityAPIBatchResetClientTestSuite`, `TestActivityApiBatchUnpauseClientTestSuite` | Resetting and unpausing activities selected by query (`v132-standalone-activities`). The batch syntax check in `v132-batch-operations-and-workers` covers `TestActivityBatchReset_Failed`. 5 / 0 / 0 / 0 and 4 / 0 / 0 / 0. |
| 64 | `TestActivityAPIBatchCancelClientTestSuite`, `TestActivityAPIBatchDeleteClientTestSuite`, `TestActivityAPIBatchTerminateClientTestSuite` | All three default refusals pass for standalone batch cancellation, deletion and termination (`v132-standalone-activities`). 1 / 0 / 0 / 0, 1 / 0 / 0 / 0 and 3 / 0 / 0 / 0. |
| 65 | `TestNexusWorkflowTestSuiteCHASM` | Workflow operations in CHASM (`v132-nexus`). The corpus skips four framework tests. The registry excludes eight leaves. 25 / 0 / 4 / 0. |

### Tier 15 — Workflow signals and updates through Nexus

| # | Suite | Exercises |
|---|-------|-----------|
| 66 | `TestSignalWithStartFromWorkflowTestSuite` | Signal-with-start through `__temporal_system` with the conformance override enabled (`v132-nexus`). The corpus skips one SDK visibility case. 12 / 0 / 1 / 0. |
| 67 | `TestNexusWorkflowUpdateTestSuite` | Workflow updates through Nexus (`v132-nexus`). The registry excludes nine cases requiring registered callbacks. 6 / 0 / 0 / 0. |

## Deferred — in v1.31.0 but blocked on a decision/research

No public v1.31.0 functional suite is currently deferred on a surface decision. Task Queue Priority
and Fairness moved into Tier 10 after the delivery-plane decision; its internal matcher-topology
leaves are classified individually rather than deferring the public ordering surface.

`TestVersioningFunctionalSuite` (406 tests) is no longer deferred — it is **out of surface** by the
resolved V1/V2 decision (`.kiro/specs/worker-deployments/reference/v1-v2-conformance-decision.md`): the suite only passes
against stock after flipping non-default dynamic config
(`frontend.workerVersioningDataAPIs`/`frontend.workerVersioningRuleAPIs`), a surface a
default-configuration v1.31.0 server refuses and tokeira, by design, does not expose. The five V1/V2
RPCs conform as stock-default `PERMISSION_DENIED` rejections instead.

## Out of public scope — do not run

Reason in parentheses; see [`excluded.md`](../conformance/v1.31.0/excluded.md).

- **Multi-cluster / replication** (internal): `TestNDCFuncTestSuite`, `TestStreamBasedReplicationTestSuite`,
  `TestHistoryReplicationSignalsAndUpdatesTestSuite`, `TestHistoryReplicationDLQSuite`,
  `TestActivityApiStateReplicationSuite`, `TestUserDataReplicationTestSuite`,
  `TestDeleteExecutionReplicationTestSuite`, `TestReplicationEnableTestSuite`,
  `TestNexusRequestForwardingTestSuite`, `TestNexusStateReplicationTestSuite`,
  `TestFuncClustersTestSuite`, `TestFuncClustersWithRedirectionTestSuite`,
  `TestScheduleMigrationTestSuite`,
  `TestWorkflowTaskReportedProblemsReplicationSuite`, `TestVisibilityTestSuite` (all `tests/xdc/`, `tests/ndc/`).
- **Admin / DLQ / internal task** (internal): `TestAddTasksSuite`,
  `TestAdminBatchRefreshWorkflowTasksTestSuite`, `TestDLQSuite`, `TestPurgeDLQTasksSuite`.
- **Experimental / out** : `TestArchivalSuite` (needs an archive, which Tokeira doesn't have),
  `TestTLSFunctionalSuite` (transport/auth — TBD), `TestChasmSuite`,
  `TestChasmTestSuite` (framework internals).
- **Harness self-tests** (test Temporal's own harness, not the API): `TestFunctionalTestBaseSuite`,
  `TestMetricCaptureSuite`.

> The skip/expect-fail decisions are applied through the conformance fork's skip registry
> (`tests/testcore/tokeira_conformance_skip.go`), each with a cited reason — never by editing a corpus
> test body (see `docs/testing/functional-conformance-harness.md`).

---

## In-process metrics capture for the functional tests

### The problem: corpus metric assertions vs an out-of-process server

Several in-scope suites assert on **server metrics** through Temporal's in-process capturing
`metrics.Handler` (`common/metrics/metricstest`): a test calls
`s.GetTestCluster().Host().CaptureMetricsHandler().StartCapture()`, drives RPCs, then asserts on
`capture.Snapshot()[name]`. This is installed at server construction in the test cluster
(`tests/testcore/test_cluster.go`), so it captures the **in-process** server's emissions.

The functional suites call a separate `tokeirad` process over gRPC and
HTTP. The fork reads that process's metrics to check the effects of the
requests it sends.

### The solution: a scrape-backed `CaptureMetricsHandler` shim

`tokeira-observability` exposes the process-wide Prometheus recorder at
`/metrics`. This lets the test choose the start and end of its capture window.

The fork's `CaptureMetricsHandler` scrapes `/metrics` when capture begins
and again when the test asks for a snapshot. It maps counter and histogram
count changes to Temporal metric names and carries the Prometheus labels
through as tags.

### Bounded Temporal → tokeira mapping

The bridge maps the following metrics.

| Temporal metric | Area | Tokeira source |
|----------------------------|---------|----------------|
| `nexus_requests` | nexus_workflow, nexus_api | inbound requests, including unknown namespaces |
| `nexus_request_errors` | nexus_api | unsuccessful starts and cancellations after namespace lookup |
| `nexus_operation_success`, `nexus_operation_fail`, `nexus_operation_cancel`, `nexus_operation_timeout` | nexus_workflow | committed caller outcomes |
| `nexus_operation_schedule_to_start_latency`, `nexus_operation_start_to_close_latency`, `nexus_operation_schedule_to_close_latency` | nexus_workflow | caller latency histogram counts |
| `nexus_latency` (histogram) | nexus_workflow, nexus_api | inbound Nexus handler latency |
| `nexus_task_requests` | nexus_api | Nexus task dispatch counter |
| `nexus_outbound_requests` | nexus_workflow | caller-side Nexus op counter |
| `nexus_completion_requests` | nexus_workflow | async completion delivery (`nexus-async-completion`) |
| `nexus_request_preprocess_errors` | nexus_api | admission/preprocess error counter |
| `task_dispatch_latency` (histogram) | task_queue | matching/dispatch latency |
| `http_service_requests` (`metrics.HTTPServiceRequests`) | http_api | HTTP gateway request counter |

The workflow suites assert `nexus_operation_success` and
`nexus_operation_schedule_to_close_latency` directly
(`tests/nexus_workflow_test.go:606-619 @ v1.32.0`).

The request and error counters carry `namespace`, `method`, `outcome`,
`nexus_endpoint` and `service_name=frontend`. The caller's outcome counters
and timers carry `namespace`, `nexus_endpoint`, `workflowType` and
`service_name=history`. Timeouts add `timeout_type` and both timers ending
at close add `outcome` (`service/frontend/nexus_handler.go:106-111,361-375`,
`tests/nexus_api_validation_test.go:47-56` and
`components/nexusoperations/metrics.go:22-115 @ v1.32.0`).

### Honesty boundary (non-negotiable)

A metric assertion passes **only where tokeira genuinely emits the equivalent signal**:

- tokeira already emits it (check `PROCESS_METRIC_MANIFEST` / the manifest) → map name + tags, pass.
- For a missing observable, instrument the operation in Tokeira and register the metric
  in the manifest before adding a mapping.
- No honest equivalent, or a pure Temporal server-internal with no behavioural meaning → **skip that
  assertion** via the skip registry with a cited reason. Never fabricate a value to turn a test green —
  "a wrong guess behind a green check bakes in non-conformance."
- **A test that also asserts internal *representation* (not just a metric) → keep skipped, reclassify.**
  For example, the [workflow suites](./conformance.md#nexus-checkpoint)
  exclude tests that construct or inspect Temporal's internal completion
  tokens. A metric cannot verify the token encoding.

`TestMetricCaptureSuite` and `TestFunctionalTestBaseSuite` remain harness self-tests
outside the public scope.

### Why not the Go OTel SDK `ManualReader`, and why not OTLP

`ManualReader` only observes a Go `MeterProvider` in the same process; tokeirad is a separate Rust
process, so the harness must observe tokeira's emissions, not Go's. The scrape shim is that observer. An
OTLP collector would also observe out-of-process emissions, but it is async, depends on tokeira's deferred
OTLP push, and bloats the fork — so it is the wrong tool for the synchronous capture contract.
