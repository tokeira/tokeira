# Tokeira configuration and feature availability

> This is the canonical operator-facing configuration reference for the Temporal v1.32.0 compatibility profile. The Feature Catalog and strict typed configuration schema generate it; hand-maintained test outcomes do not define feature availability.

## Empty Configuration guarantee

An empty TOML document is valid. It selects Tokeira's documented safe defaults: Temporal priority bands remain active, Standalone Activities and eager activity execution are enabled as in Temporal v1.32.0, User Fairness is disabled, authentication/authorization is a stock-compatible no-op until an identity source is configured, and no emergency restriction is active. Production accepts typed Tokeira fields only—never raw Temporal dynamic configuration keys.

## Operational warnings

- **JWT issuer routing is exact.** Each configured `policy.authorization.jwt.issuers[].issuer` must exactly match the signed token's `iss` value; a friendly provider name is not a substitute.
- **Workers never connect to the Nexus callback address.** They get `temporal://system` as the callback of an operation. The node that has the result posts it to `policy.nexus_completion.system_callback_url`, on the port of `http_addr`, so the loopback default also serves workers on other hosts. An address of your own has to lead from every node to a node of the fleet. Operations that 0.9.x started keep [the address they were given](../../operations/upgrades.md#keep-the-old-callback-address).
- **Priority and User Fairness are distinct.** Omitting `[policy.task_queues]` preserves five priority bands and default key 3 while leaving weighted User Fairness disabled. Enable it with `[policy.task_queues] enable_fairness = true`.
- **Conformance overrides are not production configuration.** A conformance build may receive selected Temporal keys from the test bridge; stock production builds expose no such input path.

## Defaults that Temporal v1.32.0 turned on

With an empty configuration Tokeira has each of these on, as v1.32.0 has.

| Default | Temporal setting | How to turn it off |
|---|---|---|
| Standalone Activities | `activity.enableStandalone` (`chasm/lib/activity/config.go:11-15 @ v1.32.0`) | `policy.compatibility.enable_standalone_activities = false` |
| A start delay for a standalone activity | `activity.startDelayEnabled` (`chasm/lib/activity/config.go:31-35 @ v1.32.0`) | No setting of its own |
| Eager activity execution | `system.enableActivityEagerExecution` (`common/dynamicconfig/constants.go:203-207 @ v1.32.0`) | `policy.compatibility.enable_activity_eager_execution = false` |
| The unified converter for visibility queries | `system.visibilityEnableUnifiedQueryConverter` (`common/dynamicconfig/constants.go:96-101 @ v1.32.0`) | No setting |
| Version reactivation signals | `history.enableVersionReactivationSignals` (`common/dynamicconfig/constants.go:3260-3266 @ v1.32.0`) | No setting |

With the unified converter, `GROUP BY TemporalNamespaceDivision` counts the workflows of each division and returns the empty string for the default division.

## External Nexus operations

Set `policy.nexus_completion.callback_url_template` to a frontend address the external handler can reach. Without it, all external starts wait for configuration, including synchronous calls. The publisher retries with backoff until the operation can start, times out or is cancelled. Worker and system endpoints use `temporal://system` independently of this setting.

```toml
[policy.nexus_completion]
callback_url_template = "https://frontend.example/namespaces/{{.NamespaceName}}/nexus/callback"
```

For namespace `demo`, the example sends `https://frontend.example/namespaces/demo/nexus/callback`. Only `{{.NamespaceName}}` and `{{.NamespaceID}}` expand. An unknown or unfinished expression prevents startup. Restart the server after setting the template. Both [Temporal callback settings](temporal-configuration.md) map to this field.

## Feature catalog

| Feature | State | Conformance | Temporal maturity | Temporal default | Empty Configuration | Enablement | Scope / mutability |
|---|---|---|---|---|---|---|---|
| `activity-executions` — Activity execution management | implemented | in-surface | general-availability | enabled | enabled | toml: `policy.compatibility.enable_standalone_activities = true` | namespace / startup-static |
| `activity-management` — Workflow-scoped activity management | implemented | in-surface | general-availability | enabled | enabled | none | not-applicable / immutable |
| `activity-task-lifecycle` — Activity task lifecycle | partial | in-surface | general-availability | enabled | enabled | none | not-applicable / immutable |
| `archived-visibility` — Archived visibility | implemented | in-surface | general-availability | disabled | disabled | unavailable | cluster / immutable |
| `authorization` — Authentication, authorization, and principal attribution | implemented | in-surface | general-availability | disabled | disabled | toml: `policy.authorization` | cluster / startup-static |
| `aws-iam-bearer-authorization` — AWS IAM bearer authorization | implemented | not-applicable | not-applicable | not-applicable | disabled | toml: `policy.authorization.aws_iam` | cluster / startup-static |
| `batch-operations` — Batch operations | experimental | in-surface | general-availability | enabled | enabled | none | not-applicable / immutable |
| `cluster-info` — Cluster and system metadata | partial | in-surface | general-availability | enabled | enabled | none | not-applicable / immutable |
| `compatibility-metadata` — Tokeira compatibility metadata service | implemented | not-applicable | not-applicable | not-applicable | enabled | none | cluster / immutable |
| `deployment-v0` — Deployment v0 (deprecated) | implemented | in-surface | deprecated | disabled | disabled | unavailable | cluster / immutable |
| `eager-workflow-start` — Eager workflow start | implemented | in-surface | general-availability | enabled | enabled | none | not-applicable / immutable |
| `http-json-api` — Temporal HTTP/JSON API gateway | implemented | in-surface | general-availability | enabled | enabled | none | not-applicable / immutable |
| `legacy-visibility` — Legacy visibility | unsupported | out-of-surface | deprecated | conditional | unavailable | unavailable | not-applicable / not-applicable |
| `multi-operation` — Multi-operation execution | implemented | in-surface | general-availability | enabled | enabled | none | not-applicable / immutable |
| `namespace-management` — Namespace management | partial | in-surface | general-availability | enabled | enabled | none | not-applicable / immutable |
| `nexus-admin` — Nexus endpoint administration | implemented | in-surface | general-availability | enabled | enabled | none | not-applicable / immutable |
| `nexus-operation-executions` — Nexus operation executions | implemented | in-surface | experimental | disabled | disabled | unavailable | namespace / immutable |
| `nexus-task-transport` — Nexus task transport | implemented | in-surface | general-availability | enabled | enabled | none | not-applicable / immutable |
| `remote-cluster` — Remote cluster administration | partial | in-surface | general-availability | enabled | conditional | none | not-applicable / immutable |
| `reported-problems-search-attribute` — Workflow task reported problems | implemented | in-surface | general-availability | enabled | enabled | none | not-applicable / immutable |
| `schedules` — Schedules | partial | in-surface | general-availability | enabled | enabled | none | not-applicable / immutable |
| `scoped-worker-authorization` — Scoped Worker authorization | implemented | not-applicable | not-applicable | not-applicable | disabled | toml: `policy.authorization.jwt.issuers[].worker_scopes or policy.authorization.aws_iam.worker_scopes` | worker, namespace, task-queue / startup-static |
| `search-attributes` — Search attributes | implemented | in-surface | general-availability | enabled | enabled | none | not-applicable / immutable |
| `task-queue-management` — Task queue management, priority, and fairness | implemented | in-surface | general-availability | enabled | enabled | public-api: `WorkflowService.UpdateTaskQueueConfig` | task-queue / durable-live-api |
| `user-fairness` — Task queue User Fairness | implemented | in-surface | general-availability | disabled | disabled | toml: `policy.task_queues.enable_fairness = true` | cluster, task-queue / startup-static |
| `v132-activity-execution-operators` — Activity execution operators | implemented | in-surface | general-availability | enabled | enabled | none | not-applicable / immutable |
| `v132-count-workers` — Worker count | implemented | in-surface | general-availability | enabled | enabled | none | not-applicable / immutable |
| `v132-time-skipping-poll` — Workflow time-skipping poll | implemented | in-surface | experimental | disabled | disabled | unavailable | namespace / immutable |
| `visibility` — Workflow visibility | partial | in-surface | general-availability | enabled | enabled | none | not-applicable / immutable |
| `worker-compute-controller` — Worker Compute Controller | experimental | out-of-surface | experimental | disabled | disabled | toml: `policy.worker_compute.enabled = true` | cluster / startup-static |
| `worker-config` — Worker configuration | implemented | in-surface | general-availability | disabled | disabled | unavailable | namespace / immutable |
| `worker-deployments` — Worker deployments | implemented | in-surface | general-availability | enabled | enabled | none | not-applicable / immutable |
| `worker-deployments-pre-release` — Worker deployments pre-release additions | experimental | out-of-surface | experimental | conditional | enabled | none | not-applicable / immutable |
| `worker-heartbeats` — Worker heartbeats and live inventory | implemented | in-surface | general-availability | enabled | enabled | none | not-applicable / immutable |
| `worker-versioning-v1-v2` — Worker versioning v1/v2 (deprecated) | implemented | in-surface | deprecated | disabled | disabled | unavailable | cluster / immutable |
| `workflow-cancel-terminate` — Workflow cancel and terminate | partial | in-surface | general-availability | enabled | enabled | none | not-applicable / immutable |
| `workflow-history` — Workflow history reads | partial | in-surface | general-availability | enabled | enabled | none | not-applicable / immutable |
| `workflow-pause` — Workflow pause | implemented | in-surface | experimental | disabled | disabled | unavailable | namespace / immutable |
| `workflow-query` — Workflow query | partial | in-surface | general-availability | enabled | enabled | none | not-applicable / immutable |
| `workflow-reset` — Workflow reset | partial | in-surface | general-availability | enabled | enabled | none | not-applicable / immutable |
| `workflow-rules` — Workflow rules | partial | in-surface | general-availability | disabled | unavailable | conformance-only: `frontend.workflowRulesAPIsEnabled` | namespace / conformance-only |
| `workflow-signal` — Workflow signal | partial | in-surface | general-availability | enabled | enabled | none | not-applicable / immutable |
| `workflow-start` — Workflow start | partial | in-surface | general-availability | enabled | enabled | none | not-applicable / immutable |
| `workflow-task-lifecycle` — Workflow task lifecycle | partial | in-surface | general-availability | enabled | enabled | none | not-applicable / immutable |
| `workflow-update` — Workflow updates | experimental | in-surface | general-availability | enabled | enabled | none | not-applicable / immutable |

## Feature details

### Activity execution management (`activity-executions`)

Standalone activities and delayed starts are enabled by default (chasm/lib/activity/config.go:11-15,31-35 @ v1.32.0). The server-wide policy accepts an explicit opt-out. Disabled requests return UNIMPLEMENTED (chasm/lib/activity/frontend.go:41,97-100 @ v1.32.0).

- Guidance: Standalone activities are enabled by default. To disable them, set [policy.compatibility].enable_standalone_activities = false and restart tokeirad.
- Prerequisites: none
- Evidence: manual-review `chasm/lib/activity/config.go:11-15,31-35 @ v1.32.0`

### Workflow-scoped activity management (`activity-management`)

UpdateActivityOptions, PauseActivity, UnpauseActivity, and ResetActivity implement the served v1.32.0 workflow-scoped activity lifecycle, including id/type/all targeting, retry-policy and restore-original option updates, reset/pause heartbeat flags, and paused-retry parking. Their API comments announce a future deprecation in favour of the ActivityExecution commands. v1.32.0 serves both.

- Guidance: Enabled with an empty production configuration.
- Prerequisites: none
- Evidence: test `Temporal functional corpus TestActivityApiResetClientTestSuite @ v1.32.0: 22 pass / 0 fail / 0 skip (3 consecutive runs)`; test `Temporal functional corpus TestActivityApiUpdateClientTestSuite @ v1.32.0: 8 pass / 0 fail / 0 skip (3 consecutive runs)`; test `Temporal functional corpus TestActivityApiBatchUpdateOptionsClientTestSuite @ v1.32.0: 3 pass / 0 fail / 0 skip (3 consecutive runs)`

### Activity task lifecycle (`activity-task-lifecycle`)

Activity polling, heartbeats, and terminal responses exist, but strict Temporal conformance remains partial until SDK matrix coverage is complete.

- Guidance: Enabled with an empty production configuration.
- Prerequisites: none
- Evidence: manual-review `docs/conformance/v1.32.0/{supported.md,excluded.md}; docs/readiness/conformance.md`

### Archived visibility (`archived-visibility`)

The default refusal only. After namespace validation ListArchivedWorkflowExecutions returns INVALID_ARGUMENT with ‘Cluster is not configured for visibility archival.’, as Temporal v1.32.0 does on a cluster without visibility archival. A page size over 10000 is refused first, with ‘PageSize is larger than allowed 10000.’.

- Guidance: Visibility archival is not available. There is no setting to enable it.
- Prerequisites: none
- Evidence: test `crates/tokeira-edge/src/grpc/workflow_service/tests/visibility.rs::archived_listing_is_refused_without_reading_the_store`; manual-review `service/frontend/workflow_handler.go:2768-2784 @ v1.32.0`; manual-review `common/archiver/archival_metadata.go:155-163,188-192 @ v1.32.0`

### Authentication, authorization, and principal attribution (`authorization`)

Presence-enabled JWT authentication, authorization, namespace/task-queue access classification, and durable principal attribution match the configured v1.32.0 behavior.

- Guidance: Configure [policy.authorization] with at least one identity source and grant, then restart tokeirad.
- Prerequisites: `Configured JWT issuer or AWS IAM verifier`
- Evidence: test `Temporal functional corpus TestNexusAPIValidationTestSuite @ v1.32.0: 16 pass / 0 fail / 0 skip (3 consecutive runs)`; test `crates/tokeira-edge/tests/grpc_new_endpoints/authorization_order.rs`; test `crates/tokeira-edge/tests/grpc_new_endpoints/namespace_call_authorization.rs`

### AWS IAM bearer authorization (`aws-iam-bearer-authorization`)

Tokeira-native AWS IAM bearer verification composes with the same typed grant and authorization model and is outside the Temporal compatibility claim.

- Guidance: Configure [policy.authorization.aws_iam] grants together with authorization, then restart tokeirad.
- Prerequisites: `AWS identity verification and configured authorization grants`
- Evidence: manual-review `.kiro/specs/authorization-foundation`

### Batch operations (`batch-operations`)

Batch APIs are visible but remain an experimental operator surface pending compatibility evidence.

- Guidance: Enabled with an empty production configuration.
- Prerequisites: none
- Evidence: manual-review `docs/conformance/v1.32.0/{supported.md,excluded.md}; docs/readiness/conformance.md`

### Cluster and system metadata (`cluster-info`)

Cluster metadata and GetSystemInfo responses preserve the existing SDK-visible baseline while the matrix records conservative conformance state.

- Guidance: Enabled with an empty production configuration.
- Prerequisites: none
- Evidence: test `apps/tokeirad/tests/grpc_roundtrip.rs`

### Tokeira compatibility metadata service (`compatibility-metadata`)

Tokeira's separate compatibility service publishes build pins, feature ownership, SDK evidence, and stable digests without altering Temporal services.

- Guidance: Enabled as a Tokeira metadata extension; clients may ignore the separate service.
- Prerequisites: none
- Evidence: test `crates/tokeira-compatibility-service/src/lib.rs::compatibility_response_contains_static_matrices`

### Deployment v0 (deprecated) (`deployment-v0`)

The refusal only. The five RPCs return UNIMPLEMENTED with ‘Deployments are deprecated and no longer supported, use Worker Deployments instead’, as Temporal v1.32.0 always does.

- Guidance: The five deployment RPCs are always refused. Use Worker Deployments.
- Prerequisites: none
- Evidence: test `crates/tokeira-edge/src/grpc/workflow_service.rs::deployment_handlers_return_unimplemented_messages`; manual-review `service/frontend/workflow_handler.go:3981-4010 @ v1.32.0`

### Eager workflow start (`eager-workflow-start`)

StartWorkflowExecution atomically commits and returns the first WFT when eager execution is requested and no first-WFT backoff applies. Fresh and immediate request-id retry responses derive from authoritative started-task state; the v1.32.0 enabled default is pinned as a constant rather than an operator knob.

- Guidance: Enabled with an empty production configuration.
- Prerequisites: none
- Evidence: test `Temporal functional corpus TestEagerWorkflowTestSuite @ v1.32.0: 6 pass / 0 fail / 0 skip (1 run)`; test `crates/tokeira-edge/src/workflow_service.rs::eager_start_does_not_require_registered_poller`; test `crates/tokeira-storage/src/dsql/codec.rs::legacy_workflow_started_fixture_decodes_and_v2_round_trips`

### Temporal HTTP/JSON API gateway (`http-json-api`)

WorkflowService and OperatorService google.api.http annotations are discovered from the pinned descriptor set and transcoded on the existing listener into the ordinary Tonic service stack. Host/header policy, protobuf JSON, Temporal payload shorthand, v2/v3 OpenAPI documents, gRPC status translation, and admitted-request metrics match v1.32.0 without adding workflow semantics or another internal service.

- Guidance: Enabled with an empty production configuration.
- Prerequisites: none
- Evidence: test `Temporal functional corpus TestHttpApiTestSuite @ v1.32.0: 10 pass / 0 fail / 0 skip (1 run)`; test `crates/tokeira-edge/src/http_api: Properties 1-7 and 9-11; apps/tokeirad/src/http_api_transport.rs: Property 8 and layer integration tests`

### Legacy visibility (`legacy-visibility`)

The deprecated ScanWorkflowExecutions RPC is excluded; the still-served ListOpen and ListClosed RPCs belong to the ordinary visibility feature.

- Guidance: Excluded because Temporal v1.32.0 marks this surface deprecated and provides a GA replacement.
- Prerequisites: none
- Evidence: manual-review `docs/conformance/v1.32.0/{supported.md,excluded.md}; docs/readiness/conformance.md`

### Multi-operation execution (`multi-operation`)

ExecuteMultiOperation implements Update-with-Start ([Start, Update] only, per v1.32.0): atomic fresh-start admission via Command::StartAndUpdate, attach/dedup/already-completed paths, and the structured MultiOperationExecutionFailure error with the Aborted sibling.

- Guidance: Enabled with an empty production configuration.
- Prerequisites: none
- Evidence: test `crates/tokeira-edge/src/grpc/translate.rs::multi_operation_shape_gate_rejects_non_start_update_pairs`; test `crates/tokeira-edge/src/grpc/translate.rs::multi_operation_start_conflict_keeps_already_exists_and_typed_detail`; test `crates/tokeira-edge/src/grpc/translate.rs::multi_operation_response_serializes_ordered_start_update_pair`

### Namespace management (`namespace-management`)

Namespace APIs exist but remain partial because upstream namespace semantics are broader than the current implementation.

- Guidance: Enabled with an empty production configuration.
- Prerequisites: none
- Evidence: manual-review `docs/conformance/v1.32.0/{supported.md,excluded.md}; docs/readiness/conformance.md`

### Nexus endpoint administration (`nexus-admin`)

Nexus endpoint CRUD, optimistic update, pagination, validation, and namespace-safe callback routing implement the v1.32.0 GA operator surface.

- Guidance: Enabled with an empty production configuration.
- Prerequisites: none
- Evidence: test `Temporal functional corpus Nexus endpoint admin coverage: Tier 7.35`

### Nexus operation executions (`nexus-operation-executions`)

The default refusal only. After namespace validation the eight RPCs return UNIMPLEMENTED with ‘Standalone Nexus operation is disabled’, as Temporal v1.32.0 does by default.

- Guidance: Nexus operation executions are disabled in every namespace. There is no setting to enable them.
- Prerequisites: none
- Evidence: manual-review `docs/conformance/v1.32.0/{supported.md,excluded.md}; docs/readiness/conformance.md`

### Nexus task transport (`nexus-task-transport`)

The three Nexus worker transport RPCs and workflow operation lifecycle are implemented; the eight operation-execution RPCs are classified separately.

- Guidance: Enabled with an empty production configuration.
- Prerequisites: none
- Evidence: test `Temporal functional corpus @ v1.32.0: TestNexusWorkflowTestSuiteHSM 24 pass / 0 fail / 2 skip; TestNexusWorkflowTestSuiteCHASM 25 pass / 0 fail / 4 skip; TestNexusApiTestSuiteWithLegacyErrorPaths 23 pass / 0 fail / 0 skip; TestNexusApiTestSuiteWithTemporalFailures 23 pass / 0 fail / 0 skip (3 consecutive runs)`

### Remote cluster administration (`remote-cluster`)

ListClusters returns the configured local cluster. Adding, updating and removing remote clusters are unsupported.

- Guidance: ListClusters returns the local cluster. AddOrUpdateRemoteCluster and RemoveRemoteCluster return UNIMPLEMENTED.
- Prerequisites: none
- Evidence: test `tokeira-engine list_clusters_uses_the_running_engines_configuration, service/frontend/operator_handler.go:714-750 @ v1.32.0`

### Workflow task reported problems (`reported-problems-search-attribute`)

Describe, List and Count share the TemporalReportedProblems KeywordList. Five consecutive counted workflow task failures or start-to-close timeouts expose the last non-transient category and cause. A successful task clears the pair (service/history/workflow/workflow_task_state_machine.go:873-878,1048-1093 @ v1.32.0).

- Guidance: Enabled with an empty production configuration.
- Prerequisites: none
- Evidence: test `crates/tokeira-runtime/src/runtime/mod.rs::reported_problem_appears_at_default_threshold_and_carries_latest_cause`; test `crates/tokeira-engine/src/manual/tests/attributes.rs::reported_problems_match_describe_list_and_count_until_success`

### Schedules (`schedules`)

The public v1.32.0 schedule behavior is conformance-tested. Schedules are stored durably, and any node serves and drives them, through restarts too.

- Guidance: Enabled with an empty production configuration.
- Prerequisites: none
- Evidence: test `Temporal functional corpus TestScheduleV1 @ v1.32.0: 45 pass / 0 fail / 1 skip (3 consecutive runs)`

### Scoped Worker authorization (`scoped-worker-authorization`)

Tokeira-native, presence-activated credential attenuation limits a standard SDK Worker to one exact namespace, an allowlist of normal task queues, one exact Deployment Version, and a fixed Worker RPC matrix. Server-authored durable token provenance prevents a scoped credential from completing work it was not authorized to receive.

- Guidance: Configure one exact subject or verified-ARN Worker scope and restart tokeirad; the standard SDK supplies that external bearer on every Worker RPC.
- Prerequisites: `Configured JWT issuer or AWS IAM verifier`, `Exact Worker Deployment and Build ID`
- Evidence: test `.kiro/specs/scoped-worker-authorization`

### Search attributes (`search-attributes`)

Operators can add, list and remove custom search attributes by namespace. Values stay with their name. Visibility writes and workflow Describe use the current registered type.

- Guidance: Enabled with an empty production configuration.
- Prerequisites: none
- Evidence: test `tokeira-engine remove_search_attributes_controls_queries_and_returned_values, service/frontend/operator_handler.go:412-467 @ v1.32.0`

### Task queue management, priority, and fairness (`task-queue-management`)

Priority-aware workflow, activity, child, sticky, and durable-backlog handout follows the v1.32.0 stock defaults. Optional User Fairness, auto-enable, queue/per-key rate shaping, atomic kind-isolated task-queue config updates, and real per-priority statistics are implemented in Tokeira's delivery runtime without matching/history service objects. Public task-queue policy commits through a dedicated CAS repository, survives process replacement, and is hydrated before traffic without becoming workflow history or kernel state.

- Guidance: Use UpdateTaskQueueConfig for queue/per-key rates and fairness-weight overrides; priority delivery needs no activation.
- Prerequisites: none
- Evidence: test `crates/tokeira-edge/tests/grpc_new_endpoints.rs::priority_orders_workflow_polls_and_projects_real_band_stats_via_grpc`; test `crates/tokeira-runtime/src/task_ordering.rs property tests`; test `Temporal functional corpus @ v1.32.0: TestPrioritySuite 3 pass / 0 fail / 0 skip; TestFairnessSuite 1 pass / 0 fail / 0 skip; TestFairnessAutoEnableSuite 1 pass / 0 fail / 1 skip (3 consecutive runs)`

### Task queue User Fairness (`user-fairness`)

Weighted within-priority handout is disabled by default, preserves metadata while disabled, excludes sticky queues, and composes queue overrides over task-carried weights.

- Guidance: Set [policy.task_queues].enable_fairness = true and restart tokeirad; use UpdateTaskQueueConfig for per-key weights and rates.
- Prerequisites: `Priority-aware delivery (enabled by default)`
- Evidence: test `crates/tokeira-edge/tests/grpc_new_endpoints.rs::priority_orders_workflow_polls_and_projects_real_band_stats_via_grpc`; test `crates/tokeira-runtime/src/task_ordering.rs property tests`; test `Temporal functional corpus @ v1.32.0: TestPrioritySuite 3 pass / 0 fail / 0 skip; TestFairnessSuite 1 pass / 0 fail / 0 skip; TestFairnessAutoEnableSuite 1 pass / 0 fail / 1 skip (3 consecutive runs)`

### Activity execution operators (`v132-activity-execution-operators`)

Workflow activities support pause, unpause, reset and options updates. Standalone requests receive the v1.32.0 default refusal.

- Guidance: Supply a workflow ID to operate on a workflow activity. Standalone operator commands are disabled.
- Prerequisites: none
- Evidence: manual-review `.kiro/specs/v132-standalone-activities/`; manual-review `chasm/lib/activity/frontend.go:450-570 @ v1.32.0`

### Worker count (`v132-count-workers`)

Counts live workers matching the ListWorkers query and system-worker selection before paging.

- Guidance: Enabled with an empty production configuration.
- Prerequisites: none
- Evidence: manual-review `.kiro/specs/v132-batch-operations-and-workers/`; manual-review `service/frontend/workflow_handler.go:7416-7435 @ v1.32.0`

### Workflow time-skipping poll (`v132-time-skipping-poll`)

Stock v1.32.0 rejection only. After execution and namespace checks the poll returns UNIMPLEMENTED because frontend.WorkflowTimeSkippingEnabled defaults to false.

- Guidance: Workflow time skipping is disabled in every namespace. There is no setting to enable it.
- Prerequisites: none
- Evidence: manual-review `.kiro/specs/v132-gated-surfaces/`; manual-review `service/frontend/workflow_handler.go:7608-7625 @ v1.32.0`; manual-review `common/dynamicconfig/constants.go:3639-3643 @ v1.32.0`

### Workflow visibility (`visibility`)

Visibility list/count/describe APIs are backed by projection, but strict Temporal query compatibility remains partial.

- Guidance: Enabled with an empty production configuration.
- Prerequisites: none
- Evidence: manual-review `docs/conformance/v1.32.0/{supported.md,excluded.md}; docs/readiness/conformance.md`

### Worker Compute Controller (`worker-compute-controller`)

The opt-in controller activates only remote Nexus providers with the no-sync scaler and invoke-worker operation. Rate-based scaling, direct cloud providers, worker-set desired-size updates, scale-down, and proof of worker poll readiness are unavailable. Provider delivery is at least once; providers must deduplicate Action_Request_ID.

- Guidance: Set [policy.worker_compute].enabled = true and restart tokeirad; configured Nexus providers may create billable external capacity.
- Prerequisites: `Configured remote Nexus endpoint implementing invoke-worker`
- Evidence: test `.kiro/specs/worker-compute-controller; provider-neutral lifecycle Properties 1–17`

### Worker configuration (`worker-config`)

FetchWorkerConfig and UpdateWorkerConfig return UNIMPLEMENTED with the command name before request validation, as Temporal v1.32.0 does with worker commands disabled.

- Guidance: Worker commands are disabled in every namespace. There is no setting to enable them.
- Prerequisites: none
- Evidence: manual-review `.kiro/specs/v132-gated-surfaces/`; manual-review `service/frontend/workflow_handler.go:7491-7503 @ v1.32.0`; manual-review `common/dynamicconfig/constants.go:3622-3626 @ v1.32.0`

### Worker deployments (`worker-deployments`)

The nine GA Worker Deployment RPCs are implemented, including version membership, routing, drainage, limits, metadata, and manager/current/ramping transitions. Deprecated and pre-release companions are cataloged separately.

- Guidance: Enabled with an empty production configuration.
- Prerequisites: none
- Evidence: test `crates/tokeira-edge/src/grpc/workflow_service.rs::worker_deployment_handlers_are_no_longer_deferred`; test `crates/tokeira-edge/src/grpc/workflow_service.rs::deployment_handlers_return_unimplemented_messages`; test `crates/tokeira-runtime/src/runtime/activity.rs::activity_deployment_transition_lifecycle`

### Worker deployments pre-release additions (`worker-deployments-pre-release`)

Temporal v1.32.0 labels these four Worker Deployment additions pre-release. Tokeira implements them through the same registry but excludes them from the compatibility claim.

- Guidance: Implemented as an experimental Tokeira surface but excluded from the v1.32.0 compatibility claim.
- Prerequisites: none
- Evidence: test `crates/tokeira-edge/src/grpc/workflow_service.rs::worker_deployment_handlers_are_no_longer_deferred`; test `crates/tokeira-edge/src/grpc/workflow_service.rs::deployment_handlers_return_unimplemented_messages`; test `crates/tokeira-runtime/src/runtime/activity.rs::activity_deployment_transition_lifecycle`

### Worker heartbeats and live inventory (`worker-heartbeats`)

RecordWorkerHeartbeat, shutdown removal, Nexus-piggyback admission, and lossless DescribeWorker/ListWorkers inventory reads match Temporal v1.32.0's volatile registry behavior.

- Guidance: Enabled with an empty production configuration.
- Prerequisites: none
- Evidence: test `crates/tokeira-edge/src/grpc/workflow_service.rs::worker_inventory_round_trips_complete_heartbeats`; test `crates/tokeira-edge/src/worker_inventory.rs::pagination_is_ordered_and_duplicate_free`

### Worker versioning v1/v2 (deprecated) (`worker-versioning-v1-v2`)

Conformant as stock-default rejections: a default-config Temporal v1.32.0 server refuses all five deprecated RPCs with PERMISSION_DENIED (the versioning gates default off), and tokeira reproduces those exact errors. The enabled-path semantics are out of surface; the owning decision record is .kiro/specs/worker-deployments/reference/v1-v2-conformance-decision.md.

- Guidance: Only v1.32.0 stock-default rejection behavior is supported; the deprecated enabled path is excluded.
- Prerequisites: none
- Evidence: manual-review `docs/conformance/v1.32.0/{supported.md,excluded.md}; docs/readiness/conformance.md`

### Workflow cancel and terminate (`workflow-cancel-terminate`)

DeleteWorkflowExecution is proven against the v1.32.0 functional corpus with authoritative state/history purge and monotonic visibility tombstones. The group remains Partial until cancel and terminate independently have broader failure-mode conformance evidence.

- Guidance: Enabled with an empty production configuration.
- Prerequisites: none
- Evidence: test `Temporal functional corpus TestWorkflowDeleteExecutionSuite @ v1.32.0: 3 pass / 0 fail / 0 skip (1 run)`; test `crates/tokeira-storage/src/memory.rs::authoritative workflow deletion Property 5`; test `crates/tokeira-projection/src/visibility_sink.rs::visibility tombstone monotonicity Property 11`; test `crates/tokeira-runtime/src/runtime/lifecycle.rs::running_workflow_deletion_terminates_then_purges`

### Workflow history reads (`workflow-history`)

History reads are core SDK surfaces, but the audit classifies them as partial until field-level completeness is proven.

- Guidance: Enabled with an empty production configuration.
- Prerequisites: none
- Evidence: test `apps/tokeirad/tests/grpc_roundtrip.rs`

### Workflow pause (`workflow-pause`)

The default behaviour only. PauseWorkflowExecution returns UNIMPLEMENTED with ‘workflow pause is not enabled for namespace: ’ and the name, before it checks the request, as Temporal v1.32.0 does by default. UnpauseWorkflowExecution has no switch; no workflow is paused, so it answers NOT_FOUND or FAILED_PRECONDITION.

- Guidance: Workflow pause is disabled in every namespace. There is no setting to enable it.
- Prerequisites: none
- Evidence: test `crates/tokeira-edge/tests/grpc_new_endpoints.rs::pause_is_refused_before_validation_while_the_gate_is_off`; test `crates/tokeira-edge/tests/grpc_new_endpoints.rs::workflow_pause_capability_follows_the_gate_that_admits_pause`; manual-review `service/frontend/workflow_handler.go:7554-7556 @ v1.32.0`; manual-review `common/dynamicconfig/constants.go:3634-3638 @ v1.32.0`

### Workflow query (`workflow-query`)

Query APIs are present but remain partial until ordering, consistency, and SDK behavior are covered.

- Guidance: Enabled with an empty production configuration.
- Prerequisites: none
- Evidence: manual-review `docs/conformance/v1.32.0/{supported.md,excluded.md}; docs/readiness/conformance.md`

### Workflow reset (`workflow-reset`)

Reset has an edge surface but remains partial until full reset semantics are verified.

- Guidance: Enabled with an empty production configuration.
- Prerequisites: none
- Evidence: manual-review `docs/conformance/v1.32.0/{supported.md,excluded.md}; docs/readiness/conformance.md`

### Workflow rules (`workflow-rules`)

The default-off v1.32.0 gate, CRUD surface, target-conformant TriggerWorkflowRule rejection, ActivityType equality predicate, and ActivityPause evaluation at initial and retry dispatch are implemented. Rules are stored durably. Automatic evaluation does not yet implement the complete visibility/activity predicate language.

- Guidance: The configured enabled path is currently available only to the conformance harness; production exposes no activation setting.
- Prerequisites: none
- Evidence: test `Temporal functional corpus TestActivityApiRulesClientTestSuite @ v1.32.0: 4 pass / 0 fail / 0 skip (3 consecutive runs)`

### Workflow signal (`workflow-signal`)

Signal delivery is part of the core workflow surface, but the audit classifies the broader compatibility state as partial.

- Guidance: Enabled with an empty production configuration.
- Prerequisites: none
- Evidence: manual-review `docs/conformance/v1.32.0/{supported.md,excluded.md}; docs/readiness/conformance.md`

### Workflow start (`workflow-start`)

Start and signal-with-start are accepted as core surfaces, but the server compatibility claim remains conservative.

- Guidance: Enabled with an empty production configuration.
- Prerequisites: none
- Evidence: test `apps/tokeirad/tests/grpc_roundtrip.rs`

### Workflow task lifecycle (`workflow-task-lifecycle`)

Workflow task polling and completion are core SDK paths. Completion-owned eager activities use the deployment-wide policy.compatibility.enable_activity_eager_execution setting, on by default, with no per-response limit. The current matrix shape records sdk_metadata as the primary capability; upsert_memo is preserved by the baseline until multi-capability matrix entries are introduced.

- Guidance: Enabled with an empty production configuration.
- Prerequisites: none
- Evidence: test `apps/tokeirad/tests/grpc_roundtrip.rs`

### Workflow updates (`workflow-update`)

Workflow updates are visible but remain experimental until protocol-level SDK conformance evidence is added.

- Guidance: Enabled with an empty production configuration.
- Prerequisites: none
- Evidence: manual-review `docs/conformance/v1.32.0/{supported.md,excluded.md}; docs/readiness/conformance.md`

## Production TOML fields

All accepted production leaves are listed below. Fields are startup-static; changing one requires a `tokeirad` restart. Optional live task-queue policy is not a TOML field and is described separately.

| Field | Class | Default | Required in optional section | Restart | Owning feature | Guidance |
|---|---|---|---|---|---|---|
| `capacity.performance.target_p99_wft_latency_ms` | capacity | `50` | no | yes | — | Capacity-planning workflow-task p99 latency target. |
| `capacity.performance.target_workflow_starts_per_second` | capacity | `1000` | no | yes | — | Capacity-planning workflow-start target. |
| `emergency.cap_poll_admission` | emergency | `<unset>` | no | yes | — | Emergency-only cap on concurrent poll admission. |
| `emergency.disable_stickiness` | emergency | `false` | no | yes | — | Emergency-only restriction that disables sticky execution. |
| `emergency.freeze_projection` | emergency | `false` | no | yes | — | Emergency-only restriction that freezes projection advancement. |
| `emergency.start_admission` | emergency | `"on"` | no | yes | — | Start admission that follows load: `on` refuses new-run starts while the engine is overloaded, `shadow` only reports the limit it would apply, `off` reads no load signals. |
| `infrastructure.cluster_name` | infrastructure | `"tokeira-local"` | no | yes | — | Stable cluster label used in operator output and telemetry. |
| `infrastructure.dsql.admin_role_arn` | infrastructure | `<unset>` | no | yes | — | Provisioning identity for DSQL administrative operations. |
| `infrastructure.dsql.conn_lease_table` | infrastructure | `<unset>` | no | yes | — | No longer used; still accepted so existing configurations load, ignored with a warning at startup. |
| `infrastructure.dsql.endpoint` | infrastructure | `<unset>` | yes | yes | — | Required when storage is dsql; normally written by the provisioner. |
| `infrastructure.dsql.migration_policy` | infrastructure | `<unset>` | no | yes | — | On a served DSQL store, unset or automatic prepares missing migrations. validate_only refuses to start if any are missing. Create empty stores with tkr schema setup. |
| `infrastructure.dsql.rate_limiter_table` | infrastructure | `<unset>` | no | yes | — | DynamoDB table holding the fleet's DSQL connection ledger, in the cluster's Region; unset, {cluster_name}-dsql-rate-limiter. Key pk (string), time to live on ttl_epoch. The engine needs dynamodb:GetItem, dynamodb:UpdateItem and dynamodb:BatchGetItem on it; a node that has never read it starts but opens no DSQL connections. It also needs servicequotas:GetServiceQuota on the DSQL connection quota, and a hard open-file limit of at least 65,536 to hold its fair share of the cluster's connections; see What the Engine Needs Where It Runs in docs/architecture/060-connection-management.md. |
| `infrastructure.dsql.readonly_role_arn` | infrastructure | `<unset>` | no | yes | — | Read-only identity for inspection tooling. |
| `infrastructure.dsql.region` | infrastructure | `<unset>` | no | yes | — | Optional DSQL signing region; defaults to infrastructure.region. |
| `infrastructure.dsql.runtime_role_arn` | infrastructure | `<unset>` | no | yes | — | Runtime identity for authoritative DSQL reads and writes. |
| `infrastructure.network.grpc_addr` | infrastructure | `"0.0.0.0:7233"` | no | yes | — | Temporal gRPC listener address. |
| `infrastructure.network.metrics_addr` | infrastructure | `"0.0.0.0:9090"` | no | yes | — | Prometheus metrics listener address. |
| `infrastructure.observability.alert_thresholds.autoscaler_metric_staleness_seconds` | infrastructure | `30` | no | yes | — | Autoscaler metric-staleness alert threshold. |
| `infrastructure.observability.alert_thresholds.dsql_occ_conflict_rate_per_sec` | infrastructure | `10.0` | no | yes | — | OCC-conflict alert rate. |
| `infrastructure.observability.alert_thresholds.dsql_reservoir_exhaustion_ratio` | infrastructure | `0.9` | no | yes | — | DSQL connection-reservoir alert ratio. |
| `infrastructure.observability.alert_thresholds.projection_checkpoint_lag_seconds` | infrastructure | `60` | no | yes | — | Projection checkpoint-lag alert threshold. |
| `infrastructure.observability.dashboard_provisioning_enabled` | infrastructure | `true` | no | yes | — | Provision bundled observability dashboards. |
| `infrastructure.observability.leak_detection_deadline_ms` | infrastructure | `30000` | no | yes | — | Deadline used by task-leak detection. |
| `infrastructure.observability.log_filter` | infrastructure | `"info"` | no | yes | — | Tracing filter applied at process startup. |
| `infrastructure.observability.log_format` | infrastructure | `"text"` | no | yes | — | Structured json or human-readable text logs. |
| `infrastructure.observability.metrics_enabled` | infrastructure | `true` | no | yes | — | Enable the Prometheus metrics endpoint. |
| `infrastructure.observability.otlp_enabled` | infrastructure | `false` | no | yes | — | Enable OTLP trace export. |
| `infrastructure.observability.otlp_endpoint` | infrastructure | `"http://localhost:4317"` | no | yes | — | OTLP trace collector endpoint. |
| `infrastructure.observability.otlp_metrics.enabled` | infrastructure | `false` | no | yes | — | Enable OTLP metrics export. |
| `infrastructure.observability.otlp_metrics.endpoint` | infrastructure | `<unset>` | yes | yes | — | Collector endpoint required when OTLP metrics are enabled. |
| `infrastructure.observability.otlp_metrics.max_buffered_batches` | infrastructure | `1024` | no | yes | — | Maximum metrics batches buffered before backpressure. |
| `infrastructure.observability.otlp_metrics.protocol` | infrastructure | `"grpc"` | no | yes | — | OTLP metrics transport protocol. |
| `infrastructure.observability.otlp_protocol` | infrastructure | `"grpc"` | no | yes | — | OTLP trace transport protocol. |
| `infrastructure.observability.smoke_test_timeout_ms` | infrastructure | `30000` | no | yes | — | Observability smoke-test timeout. |
| `infrastructure.observability.trace_sample_rate` | infrastructure | `1.0` | no | yes | — | Base trace sampling ratio from zero through one. |
| `infrastructure.peer.path` | infrastructure | `<unset>` | no | yes | — | Absolute path to the private peer credential file, including its verifier profile. Required for controller-managed runtimes; generate with tokeirad peer-credential generate and install the same file on every node while all nodes are stopped. |
| `infrastructure.placement.bundle_count` | infrastructure | `1` | no | yes | — | Placement bundle count; must equal shard_count. Unequal counts fail startup; automatic repartitioning is not supported. |
| `infrastructure.placement.controller_endpoint` | infrastructure | `<unset>` | no | yes | — | Placement-controller endpoint; absence selects the single-node path. |
| `infrastructure.placement.hash_version` | infrastructure | `1` | no | yes | — | Pinned placement hash algorithm version. |
| `infrastructure.placement.heartbeat_interval_ms` | infrastructure | `5000` | no | yes | — | Time between a node's heartbeats to its placement controller; above 5000 it acts as 5000. |
| `infrastructure.placement.node_host` | infrastructure | `"127.0.0.1"` | no | yes | — | Advertised node host; TOKEIRA_NODE_HOST may supply a per-pod value. |
| `infrastructure.placement.node_port` | infrastructure | `<unset>` | no | yes | — | Advertised node port; defaults to the gRPC listener port. |
| `infrastructure.placement.partition_count` | infrastructure | `16` | no | yes | — | Storage partition count; the DSQL profile promotes the legacy default to 4. |
| `infrastructure.placement.reconnect_base_delay_ms` | infrastructure | `1000` | no | yes | — | Initial controller reconnection delay. |
| `infrastructure.placement.reconnect_max_delay_ms` | infrastructure | `30000` | no | yes | — | Maximum controller reconnection delay. |
| `infrastructure.placement.routing_max_retries` | infrastructure | `3` | no | yes | — | Maximum retries after a stale placement route. |
| `infrastructure.placement.shard_count` | infrastructure | `1` | no | yes | — | Logical shard count; must equal bundle_count. The DSQL profile promotes both legacy defaults to 32 together; preserve the existing durable placement count when configuring explicit values. |
| `infrastructure.region` | infrastructure | `"us-east-1"` | no | yes | — | AWS region used by regional infrastructure integrations. |
| `infrastructure.storage` | infrastructure | `"in-memory"` | no | yes | — | Select in-memory development storage or Aurora DSQL. |
| `policy.authorization.aws_iam.grants[].grant` | Tokeira native | `[]` | yes | yes | `aws-iam-bearer-authorization` | Temporal namespace:role grants for matching AWS identities. |
| `policy.authorization.aws_iam.grants[].match_arn` | Tokeira native | `""` | yes | yes | `aws-iam-bearer-authorization` | Full-string STS caller-ARN glob. |
| `policy.authorization.aws_iam.worker_scopes[].build_id` | Tokeira native | `""` | yes | yes | `scoped-worker-authorization` | Exact Worker Build ID paired with deployment_name. |
| `policy.authorization.aws_iam.worker_scopes[].deployment_name` | Tokeira native | `""` | yes | yes | `scoped-worker-authorization` | Exact Worker Deployment name. |
| `policy.authorization.aws_iam.worker_scopes[].match_arn` | Tokeira native | `""` | yes | yes | `scoped-worker-authorization` | Full-string verified STS caller-ARN glob for one exact Worker scope. |
| `policy.authorization.aws_iam.worker_scopes[].namespace` | Tokeira native | `""` | yes | yes | `scoped-worker-authorization` | Exact namespace name authorized for the scoped AWS identity. |
| `policy.authorization.aws_iam.worker_scopes[].task_queues` | Tokeira native | `[]` | yes | yes | `scoped-worker-authorization` | Non-empty exact normal task-queue allowlist for the scoped AWS identity. |
| `policy.authorization.expose_authorizer_errors` | configured parity | `false` | no | yes | `authorization` | Expose authorizer implementation failures instead of generic denial. |
| `policy.authorization.jwt.issuers[].audience` | configured parity | `""` | no | yes | `authorization` | Optional exact audience; blank disables audience validation. |
| `policy.authorization.jwt.issuers[].grants[].grant` | configured parity | `[]` | yes | yes | `authorization` | Temporal namespace:role grants for matching JWT subjects. |
| `policy.authorization.jwt.issuers[].grants[].match_sub` | configured parity | `""` | yes | yes | `authorization` | Full-string subject glob for supplemental grants. |
| `policy.authorization.jwt.issuers[].issuer` | configured parity | `""` | yes | yes | `authorization` | Exact signed iss value; issuer routing is case-sensitive and exact. |
| `policy.authorization.jwt.issuers[].jwks_uri` | configured parity | `""` | yes | yes | `authorization` | JWKS document URI for this exact issuer. |
| `policy.authorization.jwt.issuers[].name` | configured parity | `""` | yes | yes | `authorization` | Stable operator label for one issuer profile. |
| `policy.authorization.jwt.issuers[].permissions_claim` | configured parity | `"permissions"` | no | yes | `authorization` | JWT array claim containing Temporal namespace:role grants. |
| `policy.authorization.jwt.issuers[].refresh_interval` | configured parity | `<unset>` | no | yes | `authorization` | Optional positive JWKS refresh duration using ms, s, m, or h. |
| `policy.authorization.jwt.issuers[].worker_scopes[].build_id` | Tokeira native | `""` | yes | yes | `scoped-worker-authorization` | Exact Worker Build ID paired with deployment_name. |
| `policy.authorization.jwt.issuers[].worker_scopes[].deployment_name` | Tokeira native | `""` | yes | yes | `scoped-worker-authorization` | Exact Worker Deployment name. |
| `policy.authorization.jwt.issuers[].worker_scopes[].match_sub` | Tokeira native | `""` | yes | yes | `scoped-worker-authorization` | Full-string JWT subject glob for one exact Worker scope. |
| `policy.authorization.jwt.issuers[].worker_scopes[].namespace` | Tokeira native | `""` | yes | yes | `scoped-worker-authorization` | Exact namespace name authorized for the scoped Worker. |
| `policy.authorization.jwt.issuers[].worker_scopes[].task_queues` | Tokeira native | `[]` | yes | yes | `scoped-worker-authorization` | Non-empty exact normal task-queue allowlist; sticky aliases are not configured. |
| `policy.authorization.principal_attribution` | configured parity | `false` | no | yes | `authorization` | Write the authenticated principal to server-authored history metadata. |
| `policy.compatibility.enable_activity_eager_execution` | configured parity | `true` | no | yes | `workflow-task-lifecycle` | Enable eager activity execution for every namespace; on by default. |
| `policy.compatibility.enable_standalone_activities` | configured parity | `true` | no | yes | `activity-executions` | Enable standalone activities by default as in chasm/lib/activity/config.go:11-15 @ v1.32.0. |
| `policy.compatibility.enable_standalone_activity_callbacks` | configured parity | `false` | no | yes | `activity-executions` | Enable standalone-activity callbacks; requires standalone activities. |
| `policy.default_retention_days` | stock parity | `30` | no | yes | `namespace-management` | Default workflow-history retention for newly created namespaces. |
| `policy.http_api.additional_forwarded_headers` | configured parity | `[]` | no | yes | `http-json-api` | Additional exact or trailing-star header rules forwarded to gRPC. |
| `policy.http_api.allowed_hosts` | stock parity | `["*"]` | no | yes | `http-json-api` | Case-sensitive host patterns admitted by the HTTP/JSON gateway. |
| `policy.namespace_creation` | configured parity | `"open"` | no | yes | `namespace-management` | Choose open or controlled namespace creation. |
| `policy.nexus_completion.callback_url_template` | configured parity | `<unset>` | no | yes | `nexus-task-transport` | Set a frontend URL reachable by external Nexus handlers, such as https://frontend.example/namespaces/{{.NamespaceName}}/nexus/callback. Only {{.NamespaceName}} and {{.NamespaceID}} expand. Without it, even synchronous external operations cannot start. |
| `policy.nexus_completion.http_addr` | Tokeira native | `"127.0.0.1:7253"` | no | yes | `nexus-task-transport` | Inbound Nexus completion-callback listener. |
| `policy.nexus_completion.retry_backoff_coefficient` | stock parity | `2.0` | no | yes | `nexus-task-transport` | Asynchronous Nexus completion retry multiplier. |
| `policy.nexus_completion.retry_initial_interval_ms` | stock parity | `1000` | no | yes | `nexus-task-transport` | Initial asynchronous Nexus completion retry interval. |
| `policy.nexus_completion.retry_max_attempts` | Tokeira native | `0` | no | yes | `nexus-task-transport` | Zero preserves v1.32.0's unbounded retry horizon; positive values impose a safety cap. |
| `policy.nexus_completion.retry_max_interval_ms` | stock parity | `3600000` | no | yes | `nexus-task-transport` | Maximum asynchronous Nexus completion retry interval. |
| `policy.nexus_completion.system_callback_url` | Tokeira native | `"http://127.0.0.1:7253"` | no | yes | `nexus-task-transport` | Address to which a node posts the results of Nexus operations that workers handle, on the port of http_addr. Workers never connect to it, so loopback also serves workers on other hosts. |
| `policy.nexus_endpoint_limits.description_max_size` | stock parity | `20000` | no | yes | `nexus-admin` | Maximum encoded Nexus endpoint description size in bytes, at most 983,040. |
| `policy.nexus_endpoint_limits.external_url_max_length` | stock parity | `4096` | no | yes | `nexus-admin` | Maximum external Nexus URL length in bytes, at most 983,040. |
| `policy.nexus_endpoint_limits.list_default_page_size` | stock parity | `100` | no | yes | `nexus-admin` | Default Nexus endpoint list page size. |
| `policy.nexus_endpoint_limits.list_max_page_size` | stock parity | `1000` | no | yes | `nexus-admin` | Maximum Nexus endpoint list page size. |
| `policy.nexus_endpoint_limits.name_max_length` | stock parity | `200` | no | yes | `nexus-admin` | Maximum Nexus endpoint name length. |
| `policy.nexus_endpoint_limits.task_queue_max_length` | stock parity | `1000` | no | yes | `nexus-admin` | Maximum Nexus worker task-queue name length in bytes, at most 983,040. |
| `policy.quotas.max_signal_payload_bytes` | configured parity | `4194304` | no | yes | `workflow-signal` | Maximum admitted signal payload size. |
| `policy.quotas.max_workflow_timeout_seconds` | configured parity | `315360000` | no | yes | `workflow-start` | Maximum admitted workflow execution timeout. |
| `policy.snapshot.interval_ms` | Tokeira native | `<unset>` | yes | yes | — | Positive cadence for refreshing the embedded-engine snapshot file. |
| `policy.snapshot.location` | Tokeira native | `<unset>` | yes | yes | — | Embedded-engine snapshot file; the optional section is disabled when absent. |
| `policy.task_queues.enable_fairness` | configured parity | `false` | no | yes | `user-fairness` | Opt in to weighted User Fairness; priority remains enabled. |
| `policy.worker_compute.enabled` | Tokeira native | `false` | no | yes | `worker-compute-controller` | Enable the experimental remote Worker Compute Controller; configured providers may create billable capacity. |
| `runtime.successor` | Tokeira native | `false` | no | yes | — | Wait without a limit for the process that holds the store, and take over as soon as it has stopped. Without it a start beside another process gives up after 80 seconds. It may stay set: a process that finds nobody starts as usual. But a second process that was started by mistake then waits too, and takes over when the first one stops, which upgrades the store if the second is newer. Only on DSQL and without infrastructure.placement.controller_endpoint. Remove the section before you go back to a release before 1.32, which refuses it. |

## Scoped Worker authorization

`scoped-worker-authorization` is a Tokeira-native, presence-activated attenuation for standard Temporal SDK Workers. Tokeira does not mint, rotate, or distribute the bearer: an external IdP, workload-identity system, or Worker Compute provider owns that lifecycle. When the verified credential carries or maps to a Worker scope, ordinary Temporal roles cannot widen it.

The fixed signed JWT claim is `tokeira_worker_scope`:

```json
{
"version": 1,
"namespace": "payments",
"task_queues": ["payments-worker"],
"deployment_name": "payments",
"build_id": "2026-07-28.1"
}
```

Alternatively, map a verified JWT subject or AWS STS caller ARN in TOML:

```toml
[[policy.authorization.jwt.issuers.worker_scopes]]
match_sub = "system:serviceaccount:workers:payments-*"
namespace = "payments"
task_queues = ["payments-worker"]
deployment_name = "payments"
build_id = "2026-07-28.1"

[[policy.authorization.aws_iam.worker_scopes]]
match_arn = "arn:aws:sts::123456789012:assumed-role/payments-worker-*"
namespace = "payments"
task_queues = ["payments-worker"]
deployment_name = "payments"
build_id = "2026-07-28.1"
```

Every resource comparison is exact and case-sensitive. Polls must use VERSIONED Worker Deployment mode with both the configured deployment name and build ID. The fixed Worker RPC surface is `PollWorkflowTaskQueue`, `PollActivityTaskQueue`, `PollNexusTaskQueue`, `RespondWorkflowTaskCompleted`, `RespondWorkflowTaskFailed`, `RespondQueryTaskCompleted`, `RespondActivityTaskCompleted`, `RespondActivityTaskFailed`, `RespondActivityTaskCanceled`, `RecordActivityTaskHeartbeat`, `RespondNexusTaskCompleted`, `RespondNexusTaskFailed`, `RecordWorkerHeartbeat`, `ShutdownWorker`, and queue-scoped `DescribeTaskQueue`. Universal `Health/Check` and `GetSystemInfo` remain available independently of Worker scope. A scoped worker may call `DescribeNamespace` for its own namespace by exact name.

Activity By-ID aliases, standalone Activities, unversioned or deprecated Worker Versioning, Worker inventory, visibility/history reads, Workflow starts, `DescribeNamespace` by ID or for another namespace, and other namespace-wide APIs are denied for a scoped identity. Sticky Workflow polls authorize the request's stable `normal_name`; sticky aliases are never configured as resources.

The Go SDK can refresh an externally issued bearer through its standard credentials callback; return the token without a `Bearer ` prefix because the SDK adds it:

```go
c, err := client.Dial(client.Options{
HostPort:  "tokeira.example:7233",
Namespace: "payments",
Credentials: client.NewAPIKeyDynamicCredentials(
func(ctx context.Context) (string, error) {
return credentialSource.Token(ctx)
},
),
})
```

## Durable live task-queue policy

`UpdateTaskQueueConfig` authors durable policy independently for each `(namespace, task queue, task kind)`. Queue rate limits, the default per-fairness-key rate, and fairness-weight overrides commit through compare-and-swap storage before the API returns success. Every server hydrates its disposable cache before admitting traffic and refreshes remote revisions internally. This public API policy therefore survives process replacement without becoming workflow history or kernel state.

## What Tokeira does not configure

Temporal's file-backed dynamic-config loader, separate frontend/history/matching/worker service topology, plugin persistence selection, multi-cluster redirection, and excluded feature controls are not Tokeira production configuration surfaces. See [`temporal-configuration.md`](./temporal-configuration.md) for the complete denominator and the treatment of every source declaration.
