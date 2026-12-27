# Requirements Document: v132 Batch Operations and Workers

## Introduction

This delta spec of the Temporal `1.32.0` campaign
(`.kiro/specs/temporal-v1.32-compatibility/`, Requirement 9.1) owns the differences
between Temporal server `1.31.0` and `1.32.0` in batch operations, the worker registry
and task-queue statistics that are visible through the public `WorkflowService` API:
the `*_WORKFLOW` batch operation types, the `target_executions` selector, what
`DescribeBatchOperation` echoes back, how a batch treats a failed item, system-worker
exclusion in `ListWorkers` and `CountWorkers`, `EnvironmentInfo` in worker heartbeats,
`PollerGroupsInfo`, `TaskQueueStats.rate_limiting_active` and the other live statistics,
the poller auto-enroll capability, and worker-commands queues on polls.

The compatibility authority is Temporal server at tag `v1.32.0` in the reference fork
(`AGENTS.md` §8) and the API module `v1.63.5`. Every behavioural claim cites
`path:line @ v1.32.0`. Corpus assertions cite `tests/<file>.go:line @ v1.32.0`. Tokeira
anchors cite the campaign branch `compat/temporal-1.32` at `2e28fe4d`.

Baseline evidence: `../temporal-v1.32-compatibility/reference/FINDINGS-v1.32.0.md` and
`reference/baseline-v1.32.0.json`. This spec owns these suites:
`TestWorkerRegistryTestSuite` (Tier 8.42), `TestClientMiscTestSuite` (Tier 9.44, the
batch leaf), `TestTaskQueueSuite` and `TestPollerScalingFunctionalSuite` (Tier 4.29),
the six `TestWorkflowAPIBatch*ClientTestSuite` suites (new), `TestTaskQueueStats_Pri_Suite`
(new, its public default scenario), and the already-clean `TestPrioritySuite`,
`TestFairnessSuite` and `TestFairnessAutoEnableSuite` (Tier 10.45).

This spec is a fidelity delta on implemented features. It adds no crate, no dependency,
no kernel transition kind and no configuration option. Batches live in the store, in two
tables of their own, so that they outlive the node that accepted them (Requirement 17).
The worker-heartbeat store and the task broker are process-local and reconstructible.

### Sibling work this spec builds on or defers to

- `.kiro/specs/edge-batch-operations-transport/` implements batch operations; this spec
  adds the `1.32.0` operation types, selector, echo, start validation texts, list paging
  and per-item retry.
- The worker-heartbeat registry (Ledger Tier 8.42) implements `RecordWorkerHeartbeat`,
  `DescribeWorker` and `ListWorkers`; this spec adds system-worker classification,
  `CountWorkers` and the query evaluation rule.
- The task-queue work recorded at Ledger Tier 4.29 implements live backlog statistics,
  queue and fairness-key rate limits and poller scaling; this spec adds rates, the
  rate-limiting flag, per-version statistics, a scaling decision that follows them and
  the root-partition rule.
- `v132-standalone-activities` owns the activity batch operations
  (`TerminateActivitiesOperation`, `DeleteActivitiesOperation`,
  `CancelActivitiesOperation`), which are a Stock_Rejection at `1.32.0`.
- `v132-worker-deployments` owns versioning, routing and dispatch. This spec owns
  the statistics that each describe reports for a version.
- `v132-gated-surfaces` owns worker commands (`NamespaceInfo.Capabilities.worker_commands`)
  and what a Nexus poll on a worker-commands queue may receive; this spec owns the
  partition and task-type checks on all three polls (workflow, activity and Nexus) on
  those queues.

## Glossary

Terms defined in the umbrella spec (Target_Release, Stock_Rejection, Stock_Posture,
Deferred_Stub, Conformance_Branch, Harness_Shim, Ledger, Tier, Delta_Spec) are used as
defined there. This spec adds:

- **Workflow_Batch_Type**: one of the six non-deprecated workflow operation types
  `TERMINATE_WORKFLOW` (13), `CANCEL_WORKFLOW` (14), `SIGNAL_WORKFLOW` (15),
  `DELETE_WORKFLOW` (16), `RESET_WORKFLOW` (17) and
  `UPDATE_WORKFLOW_EXECUTION_OPTIONS` (18)
  (`temporal/api/enums/v1/batch_operation.proto @ v1.63.5`).
- **Legacy_Batch_Type**: the deprecated values `TERMINATE` (1) through
  `UPDATE_EXECUTION_OPTIONS` (6).
- **Target_Selector**: one of the three ways to name a batch's targets:
  `visibility_query`, the deprecated `executions` (5), or `target_executions` (22).
- **Batch_Item**: one target execution of a running batch.
- **Retryable_Item_Error**: an error from one Batch_Item attempt that `1.32.0` retries:
  any error that is not a NOT_FOUND answer and not in the Non_Retryable_Set.
- **Non_Retryable_Set**: for a workflow batch, two errors: an update-options error whose
  message contains `is not present in task queue`
  (`service/worker/batcher/activities.go:848-883`;
  `common/worker_versioning/worker_versioning.go:47 @ v1.32.0`), and a reset by type
  that finds no workflow task to reset to, "unable to find any scheduled or completed
  task" (`activities.go:1108-1111, 1149-1152`, raised as a non-retryable application
  error that `isRetryableTaskError` honours, `activities.go:924-930 @ v1.32.0`).
- **Batch_Record**: a batch as the store holds it: the request that started it, which
  never changes, and its progress, which does.
- **Working_Node**: the one node that applies a running batch's operation to its
  targets, for as long as it holds the batch's lease.
- **Batch_Page**: up to 1,000 targets of a batch, listed by one call to visibility or
  taken from the request's explicit list (`service/worker/batcher/activities.go:40
  @ v1.32.0`).
- **Shared_Pace**: 50 attempts a second for all the batches one node works, in force
  while that node is overloaded, with or without a limit on its starts
  (`.kiro/specs/load-driven-admission/`, Requirement 9).
- **Item_Attempt_Limit**: 50 retries after the first attempt, the batcher's default
  `AttemptsOnRetryableError`, which a public start never overrides
  (`service/worker/batcher/workflow.go:24, 339-342 @ v1.32.0`).
- **System_Worker**: a heartbeat-registered worker that `ListWorkers` and `CountWorkers`
  leave out unless `include_system_workers` is set.
- **Internal_Task_Queue**: a task queue whose name starts with `temporal-sys-`
  (`common/primitives/task_queues.go:41-43 @ v1.32.0`).
- **Stats_Window**: the 30-second sliding window, in 5-second buckets, over which
  `1.32.0` measures task add, dispatch and rate-limit events per physical queue
  (`service/matching/matching_engine.go:3820-3822`;
  `service/matching/task_tracker.go:51-110 @ v1.32.0`).
- **Rate_Limited_Match**: a moment when a queue holds a ready task and a waiting poller
  but its rate limiter delays the handout
  (`service/matching/matcher_data.go:530-548 @ v1.32.0`).

## Target State

1. `DescribeBatchOperation` and `ListBatchOperations` report every workflow batch as a
   Workflow_Batch_Type. Example: a cancellation batch is reported as
   `BATCH_OPERATION_TYPE_CANCEL_WORKFLOW` (14), not `CANCEL` (2).
2. `StartBatchOperation` accepts exactly one Target_Selector, including
   `target_executions`, and refuses requests with the `1.32.0` texts.
3. `DescribeBatchOperation` echoes the `query` or the `executions` the batch was started
   with; the other is empty.
4. `ListBatchOperations` with `page_size` 0 returns up to 1000 jobs.
5. A failed Batch_Item is retried in place up to the Item_Attempt_Limit before it
   counts as a failure; a NOT_FOUND answer counts as a success. Inside each attempt, a
   load refusal is retried with `1.32.0`'s client timings. A refusal under load is
   therefore a normal, retried answer.
6. `ListWorkers` and `CountWorkers` leave out System_Workers by default. `CountWorkers`
   answers instead of returning its Deferred_Stub.
7. A worker query naming an unknown field matches no worker; it is not an error.
8. `DescribeTaskQueue` with `report_stats` reports add and dispatch rates and
   `rate_limiting_active` over the Stats_Window.
9. `PollerGroupsInfo` and the poller auto-enroll capability keep their stock values.
10. A workflow or activity poll, or a non-Nexus `DescribeTaskQueue`, on a
    worker-commands queue is refused, and so is a Nexus poll on a non-root partition of
    one.
11. A batch terminate sends the batch's `reason` to each workflow, and an options batch
    whose options the merge refuses starts and fails each workflow, as `1.32.0` does.
12. A batch survives a restart. Every node describes, lists and stops it, another node
    continues it when its Working_Node goes away, and a target is applied on the node
    that owns its workflow.

## Evidence From Current Code

| Area | Current Tokeira behaviour | Anchor | Status |
|---|---|---|---|
| Batch type on the wire | Emits Legacy_Batch_Type values | `crates/tokeira-edge/src/translate/batch.rs:424-441` | differs |
| Start translation | Refuses `target_executions` as "missing required field: visibility_query or executions"; texts carry Tokeira prefixes | `crates/tokeira-edge/src/translate/batch.rs:20-28, 65-82` | differs |
| Describe echo | `query` and `executions` always empty | `crates/tokeira-edge/src/translate/batch.rs:391-394` | differs |
| List paging | `page_size` 0 becomes 1, so a default list returns one job | `crates/tokeira-edge/src/translate/batch.rs:386`; `crates/tokeira-runtime/src/batch.rs:309-337` | differs |
| Item outcome | One attempt per item; every error, NOT_FOUND included, counts as a failure | `crates/tokeira-edge/src/batch_engine.rs:69-89` | differs |
| Batch entry | Keeps `visibility_query`, `executions` (as `WorkflowExecutionRef`), `reason`, `identity` | `crates/tokeira-runtime/src/batch.rs:181-198` | matches; reused |
| Batch durability | A batch lives in the memory of the node that accepted it; a restart loses it, and no other node can describe, list or stop it. A target on another node fails | `crates/tokeira-runtime/src/batch.rs:234-338`; `crates/tokeira-edge/src/batch_engine.rs:24-215` | differs |
| `ListWorkers` | Live store, query filter, key-cursor paging; no system-worker classification | `crates/tokeira-edge/src/grpc/workflow_service.rs:3418-3466`; `crates/tokeira-edge/src/worker_inventory.rs:286-351` | differs |
| `CountWorkers` | Deferred_Stub naming this spec | `crates/tokeira-edge/src/grpc/workflow_service.rs:3680-3686` | missing |
| Worker query | Unknown field refused at parse time with `INVALID_ARGUMENT` | `crates/tokeira-edge/src/worker_inventory.rs:63-81` | differs |
| Heartbeat image | Lossless protobuf image kept per worker; `environment` (25) round-trips with the `v1.63.5` bindings | `crates/tokeira-types/src/worker_heartbeat.rs:39-44` | matches |
| `poller_groups_info` | Protobuf default on every poll response and on `DescribeNamespace` | `crates/tokeira-edge/src/grpc/translate.rs:4452, 5225, 7486`; `crates/tokeira-edge/src/translate/nexus.rs:167` | matches |
| Task-queue rates | `tasks_add_rate`, `tasks_dispatch_rate` and `rate_limiting_active` always zero/false | `crates/tokeira-edge/src/grpc/translate.rs:3405-3417, 5574-5586` | differs |
| Rate limiter | Queue and fairness-key handout pacing with `Ready`/`At`/`Blocked` eligibility, inspected only at the activity broker's take | `crates/tokeira-runtime/src/dispatch_rate_limit.rs:13-75`; `crates/tokeira-runtime/src/broker.rs:3728-3766` | matches; reused |
| Worker rate | The poller's `max_tasks_per_second` paced at the edge, before the broker take, when no API rate is set | `crates/tokeira-edge/src/workflow_service.rs:1625-1634, 7802-7836` | matches; reused |
| Non-root stats | No root-partition check | — | missing |
| Auto-enroll capability | Advertised `false` | `crates/tokeira-edge/src/grpc/translate.rs:5184`; `crates/tokeira-edge/tests/capability_policy.rs:33-48` | matches |

## Contract Policy

### Surfaces owned by this spec

| Surface | Target_Release behaviour | Tokeira policy |
|---|---|---|
| `BatchOperationType` on describe/list | Workflow_Batch_Type for every workflow batch (`service/frontend/workflow_handler.go:7035-7068 @ v1.32.0`) | Implement |
| `StartBatchOperationRequest.target_executions` (22) | Third Target_Selector (`service/worker/batcher/workflow.go:178-232 @ v1.32.0`) | Implement |
| `DescribeBatchOperationResponse.query` (11), `.executions` (12) | Echo of the start selector (`workflow_handler.go:6146-6175 @ v1.32.0`) | Implement |
| `CountWorkers` | Heartbeat count, System_Workers excluded by default (`service/matching/handler.go:664-677 @ v1.32.0`) | Implement; replaces the Deferred_Stub |
| `ListWorkersRequest.include_system_workers` (5), `CountWorkersRequest.include_system_workers` (3) | Include System_Workers when true (`service/matching/workers/registry_impl.go:145-167 @ v1.32.0`) | Implement |
| `WorkerHeartbeat.environment` (25) | Stored and returned unread (`registry_impl.go:92-140 @ v1.32.0`) | Already preserved; pin with a test |
| `poller_groups_info` (four messages), `poller_group_id` on poll requests | Never populated by the server; the request field only feeds a routing-key extractor (`common/rpc/interceptor/routing_key_extractor_gen.go:64-110 @ v1.32.0`) | Protobuf default; accept and ignore the request field |
| Enhanced `versions`, `task_queue_types`, `report_stats`, `report_pollers` | Each selected version and type has its own entry, including empty queues. The two flags independently request statistics and pollers. | Read only |
| `DescribeWorkerDeploymentVersion.report_task_queue_stats` | Each member queue has the selected version's total and priority bands when requested. | Read only |
| `TaskQueueStats.rate_limiting_active` (5) | True when a Rate_Limited_Match occurred within the Stats_Window (`service/matching/physical_task_queue_manager.go:677-703 @ v1.32.0`) | Implement over Tokeira's enforced limits |
| `NamespaceInfo.Capabilities.poller_autoscaling_auto_enroll` (13) | `frontend.pollerAutoscalingAutoEnroll`, default `false` (`common/dynamicconfig/constants.go:3628-3632`; `service/frontend/namespace_handler.go:915 @ v1.32.0`) | Advertise `false` |

### Out of scope, with the answer Tokeira gives

| Surface | Reason | Answer |
|---|---|---|
| Activity batch operations (`*ActivitiesOperation` for terminate, delete, cancel) | Stock_Rejection; owned by `v132-standalone-activities` | `INVALID_ARGUMENT` "The operation type *workflowservice.StartBatchOperationRequest_TerminateActivitiesOperation is not supported for this namespace" (and the matching type names) (`workflow_handler.go:5749-5759 @ v1.32.0`) |
| `TestTaskQueueSuite/TestAdminGetTaskQueueUserData_*` | AdminService, outside the umbrella's public surface | Registry skip citing `tests/task_queue_test.go @ v1.32.0` |
| `TestTaskQueueStats_Pri_Suite/TestAddMultipleTasks_ValidateStats_Cached` and the seven forced-forwarding scenario groups | Already exact registry exclusions in the umbrella's addendum | Unchanged |

## Requirements

### Requirement 1: Workflow batch operation types

**User Story:** As an operator, I want a batch's type reported with the
non-deprecated workflow values, so that clients built against `1.32.0` read the type
they expect.

#### Acceptance Criteria

1. WHEN `DescribeBatchOperation` or `ListBatchOperations` reports a workflow batch, THE
   `operation_type` SHALL be the Workflow_Batch_Type for its operation: termination →
   `TERMINATE_WORKFLOW`, cancellation → `CANCEL_WORKFLOW`, signal → `SIGNAL_WORKFLOW`,
   deletion → `DELETE_WORKFLOW`, reset → `RESET_WORKFLOW`, update workflow options →
   `UPDATE_WORKFLOW_EXECUTION_OPTIONS` (`workflow_handler.go:7035-7068 @ v1.32.0`;
   `tests/workflow_api_batch_terminate_test.go:51-95`; `tests/client_misc_test.go:1149-1172, 1217, 1227`).
   `1.31.0` reported the Legacy_Batch_Type values.
2. WHEN a batch is an unpause-activities or update-activity-options batch, THE
   `operation_type` SHALL remain `UNPAUSE_ACTIVITY` (8) or `UPDATE_ACTIVITY_OPTIONS` (9)
   (`workflow_handler.go:7050-7055 @ v1.32.0`).
3. THE edge SHALL never emit a Legacy_Batch_Type. A Batch_Record holds Tokeira's own
   operation type, so no stored legacy value needs the dual mapping `1.32.0` applies to
   batches recorded by older servers (`workflow_handler.go:7037-7040 @ v1.32.0`).

### Requirement 2: Target selectors and start validation

**User Story:** As an SDK user, I want to name a batch's targets with
`target_executions` and get the `1.32.0` refusal for a malformed request, so that one
request shape works against Tokeira and the targeted release.

#### Acceptance Criteria

1. WHEN `StartBatchOperation` carries non-empty `target_executions` and no other
   Target_Selector, THE edge SHALL admit the batch and apply its operation to each
   execution's `business_id` and `run_id` as a workflow ID and run ID
   (`service/worker/batcher/activities.go:257-283 @ v1.32.0`;
   `tests/workflow_api_batch_terminate_test.go:178-186`).
2. WHEN the request has no operation, an empty `reason`, an empty `namespace`, or no
   Target_Selector, THE edge SHALL refuse it with `INVALID_ARGUMENT` "must provide
   required parameters: BatchType,Reason,Namespace, AND one of (Query OR Executions OR
   TargetExecutions)" (`service/worker/batcher/workflow.go:178-196 @ v1.32.0`). `1.31.0`'s
   text was "must provide required parameters: BatchType/Reason/Namespace/Query/Executions".
3. WHEN that check passes and `job_id` is empty, THE edge SHALL refuse with
   `INVALID_ARGUMENT` "JobId is not set on request." (`workflow.go:198-200`).
4. WHEN more than one Target_Selector is set, THE edge SHALL refuse with
   `INVALID_ARGUMENT` "visibility query, executions, and target executions are mutually
   exclusive" (`workflow.go:207-209`). `1.31.0` returned an untyped error here.
5. WHEN a workflow operation's `target_executions[i]` has a `type` other than
   `EXECUTION_TYPE_WORKFLOW`, THE edge SHALL refuse with `INVALID_ARGUMENT`
   "target_executions[<i>] has type <TYPE>, but operation <go type> requires Workflow",
   where `<TYPE>` is the Go short name of the execution type (`Unspecified`, `Activity`,
   or the number for a value the API does not define) and `<go type>` is the operation's
   Go type name (`workflow.go:210-228 @ v1.32.0`;
   `go.temporal.io/api@v1.63.5/enums/v1/common.pb.go:698-708`). Example: an activity
   target on a termination batch is refused with "target_executions[0] has type
   Activity, but operation
   *workflowservice.StartBatchOperationRequest_TerminationOperation requires Workflow"
   (`tests/workflow_api_batch_terminate_test.go:232-256`).
6. WHEN the operation-specific checks fail, THE refusal SHALL carry the exact `1.32.0`
   text with no prefix: "must provide signal name", "must provide UpdateOptions", "must
   provide UpdateMask", "reset operation is not set", "batch reset missing target",
   "unknown batch reset type <type>", and the unpause and update-activity-options texts
   (`workflow.go:236-332 @ v1.32.0`).
7. WHEN `visibility_query` is set, THE edge SHALL refuse a query that is not valid SQL
   syntax as the condition of `select * from dummy where <query>` with
   `INVALID_ARGUMENT` "invalid visibility query: <parser error>" before counting open
   batches (`workflow_handler.go:5765-5771`; `common/sqlquery/query.go:14 @ v1.32.0`).
   This check is syntax only: a query naming an unknown search attribute passes it. The
   `<parser error>` part is Tokeira's own parser text.
8. THE checks SHALL run in this order: the batch-API gate, the activity-operation gate,
   criteria 2–6, criterion 7, then the concurrent-batch limit
   (`workflow_handler.go:5745-5791 @ v1.32.0`). Tokeira has neither the batch-API gate,
   which `1.32.0` leaves on by default, nor the concurrent-batch limit (criterion 10).
9. WHEN `visibility_query` holds only whitespace, THE edge SHALL count it as a
   selector. With executions it fails the mutual exclusion check. As the sole
   selector it fails the syntax check with `INVALID_ARGUMENT` and
   `invalid visibility query: <parser error>`. For example, a terminate operation
   with reason `cleanup` and query `"   "` leaves the SQL condition empty
   (`service/worker/batcher/workflow.go:178-189,204-209`,
   `service/frontend/workflow_handler.go:5761-5771` and
   `common/sqlquery/query.go:14 @ v1.32.0`).
10. THE edge SHALL NOT limit how many batches run at once in one namespace. This is a
    deliberate difference: `1.32.0` refuses a start while
    `frontend.MaxConcurrentBatchOperationPerNamespace` batches are open, 1 by default,
    with `RESOURCE_EXHAUSTED`, cause `CONCURRENT_LIMIT`, scope `NAMESPACE`, "Max
    concurrent batch operations is reached" (`workflow_handler.go:5773-5791
    @ v1.32.0`). Tokeira refuses no batch, and no part of a batch's work, for load.
    Each batch is paced instead, and while a node is overloaded its batches share one
    batch's pace (Requirement 17, criteria 14–17). Example: two terminate batches started
    one after the other in one namespace both start on Tokeira; while the first runs,
    `1.32.0` refuses the second.
11. WHEN `StartBatchOperation` is called, THE edge SHALL check the namespace
    name's byte length before authentication. For example, a 1,001-byte name
    yields `INVALID_ARGUMENT` with `Namespace length exceeds limit.` before
    policy runs (`service/frontend/fx.go:294-305,679-684`,
    `common/dynamicconfig/constants.go:494-496`,
    `common/rpc/interceptor/namespace_validator.go:37,111-137 @ v1.32.0`).
    WHEN the name fits the limit and authentication succeeds, THE edge SHALL
    authorize the method and request namespace, then resolve the namespace and
    check its state before validating the batch
    (`common/authorization/interceptor.go:160-184`,
    `common/rpc/interceptor/namespace_validator.go:202-217,315-320 @ v1.32.0`).
    For example, a batch without a job ID in an unknown namespace yields
    `PERMISSION_DENIED` for a denied caller and `NOT_FOUND` for an allowed caller.

### Requirement 3: Describe echoes the selector

**User Story:** As an operator, I want `DescribeBatchOperation` to show which workflows
a batch targeted, so that I can audit it.

#### Acceptance Criteria

1. WHEN a batch was started with `visibility_query`, THE describe response SHALL carry
   that query in `query` and an empty `executions` (`workflow_handler.go:5883-5885,
   6146-6155 @ v1.32.0`; `tests/client_misc_test.go:1228`).
2. WHEN a batch was started with `target_executions`, THE describe response SHALL carry
   them unchanged in `executions` and an empty `query` (`workflow_handler.go:6008-6011`).
3. WHEN a batch was started with the deprecated `executions`, THE describe response SHALL
   carry one `Execution` per entry with `type` `EXECUTION_TYPE_WORKFLOW`, `business_id`
   the workflow ID and `run_id` the run ID, in request order
   (`workflow_handler.go:6012-6031`; `tests/workflow_api_batch_terminate_test.go:112-123, 168-176`).
4. THE describe response SHALL carry the start request's `reason` unchanged
   (`tests/client_misc_test.go:1229`).

### Requirement 4: Batch list paging

**User Story:** As an operator, I want a default `ListBatchOperations` call to return
my recent batches, not one.

#### Acceptance Criteria

1. WHEN `page_size` is zero, negative, or above 1000, THE list SHALL use a page size of
   1000, `frontend.visibilityMaxPageSize`'s stock value (`workflow_handler.go:6229-6232`;
   `common/dynamicconfig/constants.go` @ v1.32.0). Example: three batches started in a
   namespace and a list with `page_size` 0 return all three
   (`tests/client_misc_test.go:1189-1210`).
2. THE 1000 bound SHALL reuse the edge's existing `FRONTEND_VISIBILITY_MAX_PAGE_SIZE`
   (`crates/tokeira-edge/src/grpc/translate.rs:138`), not a new constant.
3. THE list SHALL show running batches first, then finished ones by close time, the
   latest first. Batches that this leaves equal SHALL follow by start time, the latest
   first, and then by job ID
   (`common/persistence/visibility/store/elasticsearch/visibility_store.go:103-106
   @ v1.32.0`).
4. WHEN a list carries a page token that no list gave, THE edge SHALL refuse it with
   `INVALID_ARGUMENT`.

### Requirement 5: A failed item is retried before it counts

**User Story:** As an operator, I want a batch to retry an item that was refused for a
transient reason, so that a short spell of load does not mark items failed.

#### Acceptance Criteria

1. WHEN a Batch_Item attempt fails with a Retryable_Item_Error and the batch is not
   stopped, THE batch SHALL retry that item, up to the Item_Attempt_Limit: at most 51
   attempts in all (`service/worker/batcher/activities.go:886-930 @ v1.32.0`).
2. WHEN an attempt answers NOT_FOUND, THE item SHALL count as complete, not failed
   (`activities.go:962-984 @ v1.32.0`). Example: terminating a workflow that closed after
   the batch listed it counts as complete.
3. WHEN an attempt fails with an error in the Non_Retryable_Set, or the item reaches the
   Item_Attempt_Limit, THE item SHALL count as one failure.
4. Tokeira's load refusals (`EdgeError::WorkflowBusy`, `WorkflowClosing`,
   `LaneOverloaded`, `ResourceExhausted`, `ConcurrentLimitExceeded`,
   `PersistenceLimitExceeded` and `ServiceUnavailable`) and its answer to a store that
   fails (`StoreUnavailable`; all in `crates/tokeira-edge/src/errors.rs`) SHALL be
   Retryable_Item_Errors. A refusal under load is a normal answer the batch retries; it is
   not a failure until the Item_Attempt_Limit is spent.
5. EACH attempt, first or retry, SHALL wait for the batch's pace of 50 attempts a second,
   as each `1.32.0` attempt waits on the batch rate limiter (`activities.go:962-969`).
   The wait is part of the attempt. THE edge SHALL ignore the request's
   `max_operations_per_second`, which nothing in `1.32.0` reads
   (`activities.go:448-450`; `common/dynamicconfig/constants.go:3438-3442 @ v1.32.0`).
6. THE batch's completion and failure counters SHALL count items, not attempts.
7. `1.31.0` had the same contract with a re-queue instead of an in-place retry
   (`service/worker/batcher/activities.go:640-668 @ v1.31.0`); the observable counts are
   the same.
8. EVERY attempt for one Batch_Item SHALL carry the same request ID, on whichever node it
   is made, and one that no other batch job uses, so two batch jobs signalling the same run
   both deliver. A signal's and a reset's IDs are those `1.32.0` derives from the job ID
   (`activities.go:608-615, 698-699, 743-744 @ v1.32.0`;
   `tests/workflow_api_batch_signal_test.go:56-85`). A reset by build ID of a target without
   a run ID SHALL use the run of the reset point it finds, in the ID and in every later
   attempt that the same node makes (`activities.go:726, 743-744, 1181 @ v1.32.0`). WHEN an
   attempt follows one that was
   carried out but whose answer was lost, or that a node made which no longer works the
   batch, THE second SHALL have the effect it has in `1.32.0`:
   - each run applies a signal once;
   - a reset is recognised as long as the run that it made is still the workflow's current
     one (`service/history/api/resetworkflow/api.go:87-100, 125-132 @ v1.32.0`). WHERE the
     batch was started with a query, a run that one of its own resets made is reset too if a
     page lists it: the first page, when it is listed again, or a later one, when the run has
     closed;
   - a terminate, a cancel or a delete that names a run finds nothing left to do;
   - a call that names no run reaches the workflow's current run, which may have started in
     between. Example: a delete by workflow ID is carried out, its answer is lost, a client
     starts the workflow again, and the second attempt deletes the new run;
   - a change to a workflow's options or to its activities is carried out again, because
     `1.32.0` sends it without an ID (`activities.go:753-840 @ v1.32.0`). Example: an
     unpause is sent, its answer is lost, somebody pauses the activity again, and the
     second attempt unpauses it.
9. WHEN one attempt's call is refused with an answer its `1.32.0` client retries, THE
   batch SHALL retry that call inside the same attempt, as that client retries it, with fixed
   delays and no configuration. The deadline for retries is 30 seconds. A call in flight
   at the deadline is not cut short on the node that applies it, as described in
   [Architecture departures](design.md#architecture-departures)
   (`service/worker/batcher/activities.go:45,568-573,634-635 @ v1.32.0`).
   - a terminate or cancel attempt goes through the Go SDK client
     (`activities.go:682, 687 @ v1.32.0`), which retries any `RESOURCE_EXHAUSTED` or
     `UNAVAILABLE` answer. It does not retry `INTERNAL`, because `1.32.0` advertises
     `InternalErrorDifferentiation` (`service/frontend/workflow_handler.go:3488
     @ v1.32.0`; `internal/internal_workflow_client.go:1607` at sdk v1.44.0). It waits 400 ms before its first retry and doubles each wait,
     never waiting longer than one tenth of the time the call had left when it began nor
     less than 200 ms, until the attempt's 30 seconds are spent
     (`go.temporal.io/sdk@v1.44.0/internal/internal_retry.go:12-41`;
     `internal/internal_utils.go:101-103`;
     `internal/common/retry/interceptor.go:105-165`; the retrier numbers its first retry
     1, `github.com/grpc-ecosystem/go-grpc-middleware/v2@v2.3.3/interceptors/retry/retry.go:38-39, 255-259`).
     Example: a terminate refused with `RESOURCE_EXHAUSTED` `BUSY_WORKFLOW` for 5 seconds
     is retried after about 400 ms, 800 ms and 1.6 s, then after 3 s (one tenth of the
     30 seconds the call began with), succeeds on its fifth call within that one attempt,
     and counts as complete;
   - every other workflow operation goes through the frontend client, which retries once
     after 200 ms, and only an `INTERNAL` or `UNAVAILABLE` answer or a
     `RESOURCE_EXHAUSTED` answer scoped to the system (`common/resource/fx.go:292-299`; `common/util.go:42-43,
     169-172, 204-209, 338-374 @ v1.32.0`). A refusal scoped to the namespace, such as a
     busy workflow, ends that attempt at once. Example: a signal answered `INTERNAL`
     once and then accepted is sent twice within one attempt and counts as complete.

   WHEN the store fails a call, whatever the operation, THE attempt SHALL go on with a
   terminate's waits until its 30 seconds end, as it does without an owner
   ([Requirement 17.12](#requirement-17-a-batch-survives-a-restart-and-is-visible-from-every-node)).
   A node that holds no connection to the store any more answers `RESOURCE_EXHAUSTED`,
   scoped to the system, after a second
   ([how long an operation waits](../dsql-healthy-connections/design.md)). EACH client SHALL
   retry that answer as listed above. Example: DSQL drops its connections for 10 seconds. A
   signal whose call broke off with its connection is sent again within the same attempt.
   Once the node holds no connection, an attempt makes two calls and fails after about two
   seconds. So a target uses about five of its 51 attempts, and none of the batch's
   workflows counts as a failure. Only when an attempt's calls are spent does it fail and
   criterion 1 apply.
10. WHERE a target names no run, each call SHALL act on the workflow's current run, open or
    closed, and SHALL look for it anew. A workflow that isn't there answers `NOT_FOUND`.
    WHEN the run that the call found closes, and a new one has taken its place before the
    call could change it, THE call SHALL be made on the new run
    (`service/history/api/consistency_checker.go:187-198, 236-272 @ v1.32.0`). Examples: a
    listed workflow continues as new while a batch terminates it, and the new run is
    terminated. A batch deletes a listed workflow that is closed, and its last run is gone.
    A batch resets one, and it starts again from the chosen point. WHERE a target names a
    run, the calls SHALL keep to that run. A reset by build ID SHALL look for its point on
    the current run and then keep to the run the point is on. WHERE the batch sets
    `current_run_only`, such a reset SHALL fail for a point of another run than the target
    names, and so always for a target that names none
    (`service/worker/batcher/activities.go:1156-1186 @ v1.32.0`).
11. WHEN a batch, or a client, updates some fields of a workflow's priority, THE fields that
    the mask doesn't name SHALL keep the values they have at the moment of the change
    (`service/history/api/updateworkflowoptions/api.go:89, 142-161, 239-262 @ v1.32.0`).
    Example: a batch sets the priority key while a client sets the fairness key. The
    workflow ends with both.

### Requirement 6: System workers in the registry

**User Story:** As an operator, I want `ListWorkers` and `CountWorkers` to show my
workers and not the server's own, unless I ask for them.

#### Acceptance Criteria

1. WHEN a heartbeat is recorded and the request carries a propagated principal, THE
   worker SHALL be a System_Worker exactly when the principal's type is `temporal`
   (`service/matching/workers/registry_impl.go:527-532`;
   `common/authorization/principal.go:7 @ v1.32.0`).
2. WHEN a heartbeat is recorded without a propagated principal, THE worker SHALL be a
   System_Worker exactly when its `task_queue` is an Internal_Task_Queue. A principal is
   propagated only when `frontend.enablePrincipalPropagation` is on (default `false`), so
   the queue rule decides under the Stock_Posture.
3. THE classification SHALL be re-evaluated on every heartbeat for the same worker key
   (`registry_impl.go:121-127`).
4. WHEN `ListWorkers` or `CountWorkers` has `include_system_workers` false, THE answer
   SHALL leave out System_Workers before the query and paging apply; when true, it
   SHALL include them (`registry_impl.go:145-167, 427-444`).
5. `DescribeWorker` SHALL return a System_Worker by its key; it has no exclusion
   (`registry_impl.go:169-184`).
6. WHEN a node receives a heartbeat or a worker read, THE edge SHALL
   use the same registry for that namespace across nodes. For example,
   after a heartbeat on one node, another node lists, counts and describes
   that worker (`client/matching/client_gen.go:139,256,450,470 @ v1.32.0`).
7. WHEN the selected node has no observations for the namespace, THE edge
   SHALL return an empty list, a zero count and a namespace-not-found error
   on describe. After the namespace receives a batch, an unknown worker
   returns worker-not-found (`service/matching/workers/registry_impl.go:98-115,153-166,169-183,436-443 @ v1.32.0`).
8. WHEN a registry call crosses nodes, THE edge SHALL bound it by the
   earlier of the caller deadline and the outbound delivery timeout.
   Direct heartbeats and reads propagate the failure. A missing owner or
   a second hop returns `UNAVAILABLE`. An expired deadline returns
   `DEADLINE_EXCEEDED`.
9. WHEN a shutdown heartbeat reaches the registry, THE registry SHALL
   remove the worker's key immediately.
   Under normal capacity the one-minute maintenance pass removes entries
   older than five minutes (`service/matching/workers/registry_impl.go:108-116,193-205,341-345,354-360`
   and `common/dynamicconfig/constants.go:1674-1697 @ v1.32.0`).
10. WHEN a shutdown includes a heartbeat, THE edge SHALL cancel polls and
    unload the sticky queue concurrently with recording the heartbeat and
    wait for all three before responding. A failed observation does not
    fail shutdown (`service/frontend/workflow_handler.go:3017-3064 @ v1.32.0`).
11. WHEN a Nexus poll includes authorized heartbeats, THE edge SHALL proceed
    without waiting for the registry owner. For example, a scoped worker
    can receive a task even if its heartbeat times out
    (`service/frontend/workflow_handler.go:6306-6340 @ v1.32.0`).
12. WHEN a heartbeat crosses nodes, THE owner SHALL authorize the receiving
    method with the caller's credentials in the requested namespace.
    A shutdown uses `ShutdownWorker`. A Nexus observation uses
    `RecordWorkerHeartbeat` until the release floor guarantees that every
    owner understands an observation under `PollNexusTaskQueue`.
    The entry node checks the poll and each scoped observation first
    (`common/authorization/interceptor.go:160-172 @ v1.32.0`).
13. WHEN forwarding a Nexus observation, THE edge SHALL never start a
    second poll, even if the owner ignores the forwarding marker. For
    example, a task waiting on the owner stays available to a worker
    (`service/frontend/workflow_handler.go:6305-6326 @ v1.32.0`).

### Requirement 7: `CountWorkers`

**User Story:** As an operator, I want to count workers matching a query.

#### Acceptance Criteria

1. WHEN `CountWorkers` names a namespace, THE response SHALL carry `count` equal to the
   number of live heartbeat-registered workers in that namespace that pass
   Requirement 6.4 and the `query` (`service/matching/handler.go:664-677`;
   `registry_impl.go:436-444 @ v1.32.0`).
2. WHEN `query` is empty, THE count SHALL include every such worker.
3. Example (`tests/worker_registry_test.go:249-325`): workers on queues `q1`, `q2` and
   `temporal-sys-per-ns-tq` give 2 by default, 3 with `include_system_workers`, 1 for
   `TaskQueue='q1'`, 0 for `WorkerInstanceKey='nonexistent'`, and 0 for
   `InvalidField='foo'`.
4. WHEN the namespace is unknown, THE call SHALL fail as `ListWorkers` does for an
   unknown namespace (`workflow_handler.go:7416-7424 @ v1.32.0`).
5. `CountWorkers` SHALL pass the edge's authorization seam with the same read
   classification as `ListWorkers`.
6. THE Feature_Matrix SHALL move `CountWorkers` from deferred to implemented.

### Requirement 8: Worker query evaluation

**User Story:** As an operator, I want a worker query that names a field the server
cannot evaluate to answer as the targeted release does: the call succeeds, and a worker
whose evaluation reaches that field does not match.

#### Acceptance Criteria

1. WHEN a worker query does not parse, THE `ListWorkers` or `CountWorkers` call SHALL
   fail with `INVALID_ARGUMENT` "malformed query: <reason>"; WHEN it parses but uses a
   form the engine refuses before evaluation, for example a `limit` clause, THE call
   SHALL fail with `INVALID_ARGUMENT` "operation is not supported: <reason>"
   (`service/matching/workers/worker_query_engine.go:32-33, 84-95, 156-181 @ v1.32.0`).
2. WHEN a query parses but evaluating it for a worker fails, for example the evaluation
   reaches a predicate that names an unknown field, THE worker SHALL not match and the
   call SHALL succeed (`registry_impl.go:413-426`;
   `worker_query_engine.go:150-153, 290-295, 341 @ v1.32.0`).
   Example: `InvalidField='foo'` counts 0, not an error.
3. THE evaluation SHALL run left to right and stop as soon as the result is decided or a
   predicate fails: `AND` stops at a false or failed left side, `OR` at a true or failed
   left side, and a failure ends that worker's evaluation with no match
   (`worker_query_engine.go:238-259 @ v1.32.0`). So the order of the two sides matters.
   Example, for one worker on task queue `q1`: `InvalidField='foo' OR TaskQueue='q1'`
   counts 0, and `TaskQueue='q1' OR InvalidField='foo'` counts 1.
4. THE supported fields SHALL remain `WorkerInstanceKey`, `WorkerIdentity`, `HostName`,
   `TaskQueue`, `DeploymentName`, `BuildId`, `SdkName`, `SdkVersion`, `StartTime`,
   `HeartbeatTime`, `WorkerStatus` and `status` (`worker_query_engine.go:15-28`).
5. WHEN a filter contains an unsupported operand, THE engine SHALL fail
   evaluation only for a worker that reaches it. For example, a worker on
   `q` matches `TaskQueue = 'q' OR LENGTH(HostName) = 1`. A worker on
   another queue reaches the function and does not match. The same rule
   applies to arithmetic, a range with a computed bound, a `CASE` expression
   and prefix `NOT` (`service/matching/workers/worker_query_engine.go:208-259,302-312,345-365`
   and `service/matching/workers/registry_impl.go:413-425 @ v1.32.0`).
6. WHEN the parser reaches the 200th nested opening parenthesis or prefix
   `NOT` in any combination, THE call SHALL fail with `INVALID_ARGUMENT`
   and the complete parser diagnostic. For example, 200 opening parentheses
   give `malformed query: max nesting level reached at position 228`.
   Repeating `NOT ` 200 times before a field gives
   `malformed query: max nesting level reached at position 827 near 'not'`.
   WHEN the parsed statement reaches depth 1000, THE call SHALL fail with
   `INVALID_ARGUMENT` and `malformed query: max ast depth reached`
   (`service/matching/workers/worker_query_engine.go:169-173,191-205 @ v1.32.0`,
   `github.com/temporalio/sqlparser` v0.1.0 `sql.go:22-28,4772-4777,6215-6220`,
   `token.go:434-441` and `ast.go:44-67,113-129`).
7. THE engine SHALL compare a string field with the literal as the `1.32.0` parser
   prints it back, without its outer quotes and without unescaping it
   (`common/sqlquery/query.go:35-40`; `worker_query_engine.go:316 @ v1.32.0`).
   - Example: `TaskQueue='it''s'` matches no worker on task queue `it's`.
8. WHEN a query starts with `where ` or `select `, in any case, THE call SHALL fail with
   `UNKNOWN`, its message masked as the frontend masks unknown errors by default:
   "something went wrong, please retry (<hash>)"
   (`worker_query_engine.go:192-200`;
   `common/rpc/interceptor/mask_internal_error.go:67-88`;
   `common/dynamicconfig/constants.go:864-868 @ v1.32.0`).
9. THE engine SHALL accept any whitespace between the tokens of a query, including tabs
   and newlines, and SHALL accept and ignore an `ORDER BY` clause
   (`worker_query_engine.go:169-186 @ v1.32.0`).
   THE parser SHALL skip SQL comments between tokens and after the filter.
   For example, `TaskQueue = 'q' -- note` and `TaskQueue = 'q' /* c */`
   both select workers on `q` (`github.com/temporalio/sqlparser` v0.1.0
   `token.go:420-430,517-535`).
10. WHEN the parser reports a syntax error, THE call SHALL include the byte
    position in the prepared SQL statement and any token the parser names.
    For example, `TaskQueue IS wrong` gives
    `malformed query: syntax error at position 46 near 'wrong'`
    (`service/matching/workers/worker_query_engine.go:169-173,191-205 @ v1.32.0`
    and `github.com/temporalio/sqlparser` v0.1.0 `token.go:434-441`).

### Requirement 9: Environment info in heartbeats

**User Story:** As an operator, I want the runtime and hosting details a worker reports
returned unchanged.

#### Acceptance Criteria

1. WHEN a heartbeat carries `environment`, THE `DescribeWorker` response and every
   `ListWorkers` `workers_info` entry SHALL return it unchanged, including unknown enum
   values (`registry_impl.go:92-140`; `service/matching/handler.go:629-639 @ v1.32.0`).
2. THE `ListWorkers` `workers` summary SHALL not carry it; `WorkerListInfo` has no such
   field (`temporal/api/worker/v1/message.proto @ v1.63.5`; `handler.go:646-662`).

### Requirement 10: Poller groups

**User Story:** As an SDK author, I want poll responses and namespace descriptions to
carry the same poller-group information the targeted release sends.

#### Acceptance Criteria

1. THE `poller_groups_info` and deprecated `poller_group_infos` fields of
   `DescribeNamespaceResponse` and the workflow, activity and Nexus poll responses SHALL
   be the protobuf default. `1.32.0` never populates them.
2. WHEN a poll carries `poller_group_id`, THE edge SHALL accept the poll and route it as
   if the field were empty.

### Requirement 11: Task-queue statistics by version and priority

**User Story:** As an operator, I want `DescribeTaskQueue` to show how fast tasks arrive
and leave and whether a rate limit is holding them back.

#### Acceptance Criteria

1. WHEN a default `DescribeTaskQueue` has `report_stats`, THE `stats.tasks_add_rate` and
   `stats.tasks_dispatch_rate` SHALL be the number of tasks added to, and handed out
   from, the queue in the Stats_Window divided by the measured seconds
   (`physical_task_queue_manager.go:677-703`; `task_tracker.go:91-110 @ v1.32.0`).
   Example: ten tasks added in the last 5 seconds of a queue that has existed for a
   minute give an add rate between 10/35 and 10/30 per second: 10 divided by 30 seconds
   plus the time elapsed in the current 5-second bucket.
2. THE measured seconds SHALL be the smaller of the time since the queue's counters
   started and the Stats_Window plus the time elapsed in the current bucket.
3. THE `stats.rate_limiting_active` SHALL be true exactly when at least one
   Rate_Limited_Match was recorded for the queue within the Stats_Window
   (`physical_task_queue_manager.go:550-555, 695-701`; `matcher_data.go:530-548 @ v1.32.0`).
   Example (`tests/task_queue_test.go:386-438`): a queue limit of 1 per second set through
   `UpdateTaskQueueConfig`, ten activity tasks and a waiting worker report true within
   seconds.
4. THE limits that produce a Rate_Limited_Match SHALL be the ones Tokeira enforces: the
   effective queue rate (the `UpdateTaskQueueConfig` rate, or else the
   worker-advertised `max_tasks_per_second`, the precedence `1.32.0` applies in
   `service/matching/ratelimit_manager.go:140-167`) and the fairness-key rate, each
   including a zero rate. `1.32.0` also caps every partition at a stock system dispatch
   rate of 1000 per second (`admin.matchingNamespaceTaskqueueToPartitionDispatchRate`);
   Tokeira uses [load-driven admission](design.md#architecture-departures), so
   crossing that rate alone leaves the flag false.
5. WHEN stats are reported per priority, THE add and dispatch rates SHALL be measured
   per priority key and `rate_limiting_active` SHALL carry the queue's flag on every
   key (`physical_task_queue_manager.go:687-701`).
6. WHEN stats from several sources merge (priority keys into the queue total, or
   unversioned backlog into a current or ramping version), THE rates SHALL add and the
   flag SHALL be the logical OR (`common/taskqueue/stats.go:9-18`;
   `task_queue_partition_manager.go:1792-1805 @ v1.32.0`).
7. THE window SHALL use `1.32.0`'s fixed 5-second buckets and 30-second span, not a
   configuration option.
8. WHEN `report_stats` is false, THE response SHALL carry no `stats` and, unless
   `include_task_queue_status` is set, no `task_queue_status`
   (`tests/task_queue_stats_test.go:1390-1396`).

9. WHEN an enhanced `DescribeTaskQueue` selects versions, THE response SHALL give each
   distinct selection its own `versions_info` entry with the requested `types_info`.
   An omitted selection uses the default build, empty for a queue without assignment
   rules. Omitted types select workflow and activity. For example, requesting
   `unversioned` and `orders:blue` twice for activity returns keys `""` and
   `orders:blue`, each with just activity, even on an empty queue
   (`service/frontend/workflow_handler.go:3373-3379`,
   `service/matching/matching_engine.go:1451-1454,1466-1477,1551-1589,1795-1805`,
   `service/matching/reachability.go:281-288 @ v1.32.0`).
10. WHEN enhanced mode requests statistics, THE response SHALL put each version's
    statistics on its type entry only. For example, with four pinned workflow tasks
    and two unversioned tasks and no current or ramping version, the two entries
    report four and two. A pollers-only request has the same entries without stats
    (`service/matching/matching_engine.go:1498-1510,1551-1589 @ v1.32.0`).
11. WHEN a describe reports a version's backlog, THE count SHALL include its own
    pinned tasks and its share of the unversioned backlog for that queue type.
    Unpinned tasks, including auto-upgrade activities, contribute to the unversioned
    source regardless of their dispatch target. For example, with a single current
    version, two pinned tasks and five unpinned tasks, current reports seven and
    unversioned reports zero. An inactive version keeps only its own tasks
    (`service/matching/task_queue_partition_manager.go:1371-1409,1447-1477,2186-2206,2227-2239 @ v1.32.0`).
12. WHEN a ramp is active, THE statistics SHALL round each versioned share up
    independently per priority and subtract only those shares from unversioned,
    with a floor of zero. Each nonempty share keeps the oldest age. A zero count
    has zero age. Rates split in proportion without rounding to task counts.
    For example, five tasks at 30% give four to current and two to ramping.
    With an unversioned current, three remain unversioned. With an unversioned
    ramp, one remains unversioned
    (`service/matching/task_queue_partition_manager.go:1453-1477,1750-1822,1850-1863 @ v1.32.0`).
13. WHEN statistics are requested, THE default queue describe SHALL combine each
    version and the remaining unversioned statistics once, and the deployment
    version describe SHALL return just that version's bands and their total.
    For example, with 20 unpinned tasks of one priority and a 30% ramp, the
    default describe reports 20 and the two deployment versions report 14 and 6
    (`service/matching/matching_engine.go:1615-1618,1631-1696,1744-1768`,
    `service/worker/workerdeployment/client.go:1746-1768,1780-1803 @ v1.32.0`).
14. WHEN a describe reports the pollers of a type, THE response SHALL list the workers
    that polled the queue for that type in the last five minutes and no others, for
    workflow, activity and Nexus alike. A default describe SHALL list every version's
    pollers together, and an enhanced one SHALL list each version's under its own entry
    when `report_pollers` is set. A Nexus worker SHALL be listed even when registering
    its version is then refused. For example, a Nexus worker of `orders:blue` waits on
    queue `billing`. Describing `billing` for Nexus lists it with its deployment
    options, and describing `billing` for workflow does not
    (`service/matching/task_queue_partition_manager.go:832-835,1176-1196,1411-1450`,
    `service/matching/matching_engine.go:1438-1589,2742-2755 @ v1.32.0`).
15. THE `rate_per_second` of an activity poller SHALL be the `max_tasks_per_second` that
    its latest poll sent, including 0. For an activity poll that sent none, and for
    every workflow and Nexus poller, it SHALL be 100000
    (`service/matching/poller_history.go:49-78`,
    `service/matching/task_queue_partition_manager.go:59`,
    `service/matching/matching_engine.go:705-712,981-989,2748-2754 @ v1.32.0`).
    THE `deployment_options` and `worker_version_capabilities` of every poller SHALL be
    those of its latest poll, unchanged, and absent when it sent none. For example, a
    worker that opts out of versioning sends mode `UNVERSIONED` with deployment `orders`
    and build `blue`. It is listed with those options, among the pollers of the default
    queue (`service/matching/poller_history.go:60-71 @ v1.32.0`).
16. WHEN a describe reports statistics of a Nexus queue, THE response SHALL give its add
    and dispatch rates and its rate-limit flag under priority key 3, by the same rules
    of versions and ramps as the other types. THE backlog count and age SHALL be zero,
    because Nexus work goes straight to a poller and is never stored. The deployment
    version describe SHALL report the same for the version's Nexus queues. For example,
    two Nexus tasks arrive for `orders:blue` and a worker takes one. `orders:blue`
    then reports an add rate twice its dispatch rate, with no backlog
    (`service/matching/physical_task_queue_manager.go:617-624,663-705,963-990`,
    `service/matching/matching_engine.go:1744-1768 @ v1.32.0`).
17. WHEN `DescribeWorkerDeploymentVersion` reports statistics, THE rates, the
    rate-limit flag and the tasks that aren't stored SHALL come from the home of each
    queue, whichever node serves the call. THE serving node SHALL ask all the homes at
    the same time and SHALL wait at most two seconds for them. IF a home gives no
    answer, THEN its queues SHALL show their stored backlog without rates, and the call
    SHALL succeed. For example, node A is home to `billing`, and three tasks a second
    arrive there for `orders:blue`. Describing `orders:blue` through node B shows that
    rate. `1.32.0` asks the queues' owners too, and fails the whole call if one of them
    fails (`service/matching/matching_engine.go:1724-1773`,
    `service/worker/workerdeployment/client.go:1736-1811 @ v1.32.0`).

### Requirement 11a: Poller scaling decisions

**User Story:** As a worker owner, I want the server to ask for more pollers only when
my version of the worker has work waiting.

#### Acceptance Criteria

1. WHEN a poll gets a task, THE answer's poller scaling decision SHALL follow the first
   of these rules that applies
   (`service/matching/physical_task_queue_manager.go:880-942`,
   `common/dynamicconfig/constants.go:1539-1562 @ v1.32.0`):
   - The poll waited one second or more. The decision is one poller fewer.
   - The polled queue has used its budget of ten decisions a second for each recent
     poller. There is no decision.
   - The version's statistics have a task older than 200 ms. The decision is one poller
     more.
   - The version's statistics have an add rate above 1.2 times the dispatch rate. The
     decision is one poller more.
   - There is no decision.

   v1.32.0 skips the rate rule on a normal partition that isn't the root, which sees only
   part of the queue's work (`service/matching/physical_task_queue_manager.go:924-929
   @ v1.32.0`). That case can't arise in Tokeira. A queue has one partition, the root, and
   both servers refuse a poll that names another
   (`common/tqid/task_queue_validator.go:44-65,144-146 @ v1.32.0`).
2. THE version's statistics SHALL be its own queue's, plus its share of the default
   queue's by the rules of 11.11 and 11.12. THE default queue SHALL keep what those
   shares leave. For example, a task that isn't pinned waits for two seconds. With
   `orders:blue` current and no ramp, a poll of `orders:blue` is told to add a poller
   and an unversioned poll is not, whichever of them takes the task. With a 30% ramp to
   `orders:green`, polls of both versions are told to add one
   (`service/matching/task_queue_partition_manager.go:864-886,1384-1477 @ v1.32.0`).
3. THE backlog SHALL be what waited when the poll was matched. THE task that the poll
   took SHALL be part of it, unless the poll was already waiting when the task arrived.
   A task's age SHALL run from when it could first be dispatched, so an activity that is
   offered again keeps its age (`service/matching/pri_task_reader.go:139-153`,
   `service/matching/task_queue_partition_manager.go:848-851 @ v1.32.0`).
4. THE queue that a task counts on SHALL be decided when the task is offered, and SHALL
   stay the same when the task moves to another version's pollers. A pinned task counts
   on its version's queue, and a pinned activity does so only where that version polls.
   A task with a legacy build counts on that build's queue. Every other task counts on
   the default queue
   (`service/matching/task_queue_partition_manager.go:2122-2265 @ v1.32.0`).
5. THE rates SHALL count an add on the queue that the task was routed to at the time,
   and a dispatch on the queue that was polled. For example, four tasks arrive before
   `orders:blue` becomes current. Their adds count in the rates of `orders:blue`
   afterwards, as part of the default queue's
   (`service/matching/physical_task_queue_manager.go:532,607-624,722 @ v1.32.0`).
6. WHEN the poll is on a sticky queue, THE statistics SHALL be the sticky queue's,
   divided by the routing of the normal queue that the poll names. With a current
   version and no ramp, nothing is left and the poll is never told to add a poller.
   With no current and no ramping version, or with no normal queue named, the sticky
   queue keeps all of its work (`service/matching/user_data_manager.go:277-290`,
   `service/matching/task_queue_partition_manager.go:1396-1409 @ v1.32.0`).
7. WHEN the poll is on the queue of a legacy build that belongs to no deployment, THE
   statistics SHALL be that queue's own, less the shares that the default queue gives to
   versions (`service/matching/physical_task_queue_key.go:162-170`,
   `service/matching/task_queue_partition_manager.go:1434-1465 @ v1.32.0`).
8. WHEN the poll is a Nexus poll, THE decision SHALL use the rates alone, divided in the
   same way, because Nexus work has no backlog
   (`service/matching/physical_task_queue_manager.go:617-624 @ v1.32.0`).
9. THE decision SHALL read no storage and SHALL wait for no read. It uses the routing
   that the node holds, even past its refresh time. A node that holds none divides
   nothing.

### Requirement 12: Describes of partitions and sticky queues

**User Story:** As an SDK user, I want a describe that needs a whole queue refused on a
partition or a sticky queue, as the targeted release refuses it.

#### Acceptance Criteria

1. WHEN a default `DescribeTaskQueue` has `report_stats` and the task queue name is a
   non-root partition name `/_sys/<base>/<n>` with `n` > 0, THE call SHALL fail with
   `INVALID_ARGUMENT` "DescribeTaskQueue stats are only supported for the root partition"
   (`service/matching/matching_engine.go:1607-1610 @ v1.32.0`;
   `tests/task_queue_stats_test.go:109-125`).
2. WHEN the same request omits `report_stats`, THE call SHALL succeed.
3. WHEN one of these rules applies to the task queue of an enhanced `DescribeTaskQueue`,
   THE call SHALL fail with `INVALID_ARGUMENT` and the text of the first that applies,
   with or without `report_stats`
   (`service/frontend/workflow_handler.go:3364-3396`,
   `service/frontend/errors.go:58-60`, `common/tqid/task_queue_validator.go:87-150`,
   `common/tqid/task_queue_id.go:167-199 @ v1.32.0`):
   - There is no task queue: "taskQueue is not set".
   - The name is empty: "missing task queue name".
   - The name is over 1,000 bytes: "taskQueue length exceeds limit".
   - The name starts with `/_sys/`, as every partition name does: "task queue name
     cannot start with reserved prefix /_sys/".
   - The kind is sticky and the normal name is over 1,000 bytes: "taskQueue length
     exceeds limit".
   - The request is over the limit of 12.5, with its text.
   - The kind is sticky: "Enhanced DescribeTaskQueue is not valid for a sticky queue,
     use api_mode=UNSPECIFIED or a normal queue."
   - The kind is worker-commands, or a queue that isn't sticky has a normal name: "Task
     Queue Partition invalid, use a different Task Queue or Task Queue Type".
4. WHEN a default `DescribeTaskQueue` names a sticky queue, THE call SHALL succeed and
   list its pollers.
5. WHEN `DescribeTaskQueue` has `report_task_reachability` and more than five
   `versions.build_ids`, THE call SHALL fail with `INVALID_ARGUMENT` "Too many build ids
   queried at once with ReportTaskReachability==true, limit: 5". Repeated IDs count, and
   `unversioned` doesn't. Both modes check the queue's name first and make every other
   check afterwards. The name checks of a default describe are those of 12.3 without the
   reserved prefix. For example, a request with six build IDs for a sticky queue gets
   this text in both modes (`service/frontend/workflow_handler.go:3364-3396`,
   `common/dynamicconfig/constants.go:581-586 @ v1.32.0`).
6. WHEN an enhanced `DescribeTaskQueue` has `report_task_reachability`, THE
   `task_reachability` of each version in the reply that isn't a deployment version
   (12.8) SHALL be that of the first row that applies
   (`service/matching/reachability.go:109-156`,
   `service/matching/matching_engine.go:1551-1590 @ v1.32.0`):

   | The version | Reachability |
   |---|---|
   | The unversioned queue | `REACHABLE` |
   | A build ID with a running workflow on this queue assigned to it | `REACHABLE` |
   | A build ID that processed a workflow on this queue that isn't running | `CLOSED_WORKFLOWS_ONLY` |
   | Any other build ID | `UNREACHABLE` |

7. WHEN a request omits `report_task_reachability`, or uses the default mode, THE call
   SHALL read no visibility for it. An enhanced reply then has
   `BUILD_ID_TASK_REACHABILITY_UNSPECIFIED` for every version.
8. THE `task_reachability` of a worker deployment version SHALL be
   `BUILD_ID_TASK_REACHABILITY_UNSPECIFIED`, which means "not reported". A version is a
   deployment version in either of these cases:
   - It is written `<deployment>:<build ID>`, as in `orders:blue`. The reply names each
     version that polls a requested task type of the queue this way, also when the request
     wrote `orders.blue`. If `orders.blue` was the only ID in the request, the reply also
     has an entry with that name; `unversioned: true` counts as another ID. The entry has
     no task types when the version polls every requested type
     (`service/matching/matching_engine.go:1473-1489,1551-1585 @ v1.32.0`).
   - It is written `<deployment>.<build ID>`, as in `orders.blue`, and the namespace has a
     Worker Deployment with the name before the first dot. Without one, as with `1.0.3`,
     it is an old-style build ID. Finding out SHALL write nothing and SHALL not depend on
     the compute provider checks.
9. WHEN a visibility read for 12.6 fails, THE call SHALL fail with the error that
   `CountWorkflowExecutions` gives for the same failure. WHEN the read of a deployment for
   12.8 fails, THE call SHALL fail with `UNAVAILABLE`, or with `RESOURCE_EXHAUSTED` if the
   store's admission limit refused it. It SHALL never answer as if the deployment didn't
   exist.
10. THE server SHALL reuse the answer about running workflows for one minute and the answer
    about the others for ten minutes
    (`common/dynamicconfig/constants.go:587-596 @ v1.32.0`). It SHALL keep at most 10,000
    answers of each kind in all, SHALL never answer for one namespace from another, and
    SHALL use an answer only after it has authorized the caller for the namespace. A poll or
    a start SHALL never wait for these reads.

### Requirement 13: Poller auto-enroll capability

**User Story:** As an SDK user, I want the namespace to advertise the auto-enroll
default the targeted release advertises.

#### Acceptance Criteria

1. THE `DescribeNamespace` capability `poller_autoscaling_auto_enroll` SHALL be `false`,
   the Stock_Posture of `frontend.pollerAutoscalingAutoEnroll`
   (`common/dynamicconfig/constants.go:3628-3632`;
   `service/frontend/namespace_handler.go:915 @ v1.32.0`).
2. THE capability `poller_autoscaling` SHALL remain `true`
   (`namespace_handler.go:914`).
3. THE classification ledger SHALL record `frontend.pollerAutoscalingAutoEnroll` as a
   stock-default constant owned by this spec.

### Requirement 14: Worker-commands queues on polls

**User Story:** As an SDK user, I want a workflow or activity poll on a worker-commands
queue refused, as the targeted release refuses it.

#### Acceptance Criteria

1. WHEN `PollWorkflowTaskQueue` or `PollActivityTaskQueue` names a task queue of kind
   `TASK_QUEUE_KIND_WORKER_COMMANDS` whose name is not a non-root partition name, THE
   call SHALL fail with `INVALID_ARGUMENT` "worker-commands partitions must have nexus
   task type, got: <TYPE>. base name: <name>", where `<TYPE>` is the Go short name
   `Workflow` or `Activity` (`common/tqid/task_queue_id.go:186-194`;
   `service/matching/matching_engine.go:701, 972 @ v1.32.0`;
   `go.temporal.io/api@v1.63.5/enums/v1/task_queue.pb.go:146-156`). Example: an activity
   poll on worker-commands queue `wc` is refused with "worker-commands partitions must
   have nexus task type, got: Activity. base name: wc".
2. WHEN such a poll names a non-root partition `/_sys/<base>/<n>` with `n` > 0, THE call
   SHALL fail with `INVALID_ARGUMENT` "worker-commands partitions cannot have non-zero
   partition ID. base name: <base>"; this check runs before the task-type check
   (`task_queue_id.go:186-189 @ v1.32.0`).
3. WHEN a default `DescribeTaskQueue` names a task queue of kind
   `TASK_QUEUE_KIND_WORKER_COMMANDS` with `task_queue_type` workflow, activity or
   unspecified (which the frontend treats as workflow), THE call SHALL fail with the
   texts of criteria 1 and 2
   (`service/frontend/workflow_handler.go:3373-3375`;
   `client/matching/client_gen.go:199-202`; `matching_engine.go:1593-1596 @ v1.32.0`).
4. WHEN `PollNexusTaskQueue` names a task queue of kind
   `TASK_QUEUE_KIND_WORKER_COMMANDS` and a non-root partition `/_sys/<base>/<n>` with
   `n` > 0, THE call SHALL fail with the text of criterion 2. A Nexus poll on the root
   partition passes both checks, because the task type is Nexus
   (`service/matching/matching_engine.go:2744`; `common/tqid/task_queue_id.go:186-192
   @ v1.32.0`). Example: a Nexus poll on `/_sys/wc/2` of kind worker-commands is refused
   with "worker-commands partitions cannot have non-zero partition ID. base name: wc";
   a Nexus poll on `wc` is served as a normal Nexus poll. `v132-gated-surfaces` owns
   what such a poll may receive: with worker commands off, no command is ever dispatched.
5. Polls and describes of other kinds SHALL be unchanged.

### Requirement 15: Registry, ledger and kept-clean suites

**User Story:** As the integration seat, I want every suite this spec owns measured and
every skip recorded where the campaign records them.

#### Acceptance Criteria

1. THE `TestTaskQueueSuite/TestAdminGetTaskQueueUserData_RootPartition` and
   `_NonRootPartition` leaves SHALL be registry skips citing AdminService
   (`tests/task_queue_test.go @ v1.32.0`).
2. THE skip-registry entries the umbrella records for `TestTaskQueueStats_Pri_Suite`
   SHALL be carried forward unchanged.
3. `TestPrioritySuite`, `TestFairnessSuite`, `TestFairnessAutoEnableSuite` and
   `TestPollerScalingFunctionalSuite` SHALL stay clean.
4. WHEN each group of this spec lands, THE suites it names SHALL run clean three times on
   Conformance_Branch and their Ledger rows SHALL be updated, per the umbrella's
   Requirement 10.
5. THE six `TestWorkflowAPIBatch*ClientTestSuite` suites and `TestTaskQueueStats_Pri_Suite`
   SHALL be appended to `docs/readiness/functional-test-order.md` as tiers naming this
   spec. The activity-operation leaves of the batch suites, if any enable stock-disabled
   activity batches, SHALL be registry skips naming `v132-standalone-activities`.
6. THE registry SHALL skip
   `TestTaskQueueStats_Pri_Suite/TestVersioningSuite/NoTaskForwardNoPollForwardAllowSyncSuite/TestMultipleTasks_ValidateStats`
   (`tests/testcore/tokeira_conformance_skip.go:326` on fork `af21f04b`).
   The helper takes the first entry satisfying `info.Name == tqName || info.Type == tqType`
   (`tests/task_queue_stats_test.go:1512 @ v1.32.0`). For example, when workflow
   and activity queues share a name, the activity check can read the workflow
   backlog. The response follows Go map iteration order, so a retry can pass
   solely because the activity entry comes first
   (`service/worker/workerdeployment/client.go:1746-1754,1798-1810` and
   `tests/task_queue_stats_test.go:1505-1523 @ v1.32.0`).

### Requirement 16: What each item receives

**User Story:** As an operator, I want each workflow in a batch to receive what the
targeted release sends it, so that its history and the batch's counts read the same.

#### Acceptance Criteria

1. WHEN a terminate batch applies its operation to a workflow, THE termination SHALL carry
   the batch request's `reason` as its reason, as `1.32.0` passes
   `batchOperation.Request.Reason` to `TerminateWorkflow`
   (`service/worker/batcher/activities.go:680-684 @ v1.32.0`); `1.31.0` did the same.
   Example: a terminate batch started with reason "cleanup after deploy" terminates each
   workflow with reason "cleanup after deploy", not a fixed text.
2. WHEN an update-options batch carries options and a mask that the single-workflow
   options merge refuses (for example the deprecated-pair fault, a partial
   `versioning_override` path, or a path inside `time_skipping_config`), THE edge SHALL
   start the batch, not refuse it. `1.32.0`'s start checks only that the options and the
   mask are present (`service/worker/batcher/workflow.go:246-252 @ v1.32.0`); each item
   then calls `UpdateWorkflowExecutionOptions` with the batch's options and mask
   (`activities.go:780-791 @ v1.32.0`), which answers `INVALID_ARGUMENT` with the merge's
   text.
3. THAT refusal SHALL be a Retryable_Item_Error, because it is neither a non-retryable
   application error nor in the Non_Retryable_Set (`activities.go:848-860, 924-930
   @ v1.32.0`). Each item therefore spends the Item_Attempt_Limit and counts as one
   failure. Example: an options batch over three workflows with mask
   `versioning_override.pinned` starts, and `DescribeBatchOperation` reports three
   failures and no completions once it finishes.

### Requirement 17: A batch survives a restart and is visible from every node

**User Story:** As an operator, I want a batch I started to finish, and to be able to
follow and stop it, whichever node I reach and whichever nodes restart meanwhile.

`1.32.0` runs a batch as a workflow of its own, which gives it these properties
(`service/frontend/workflow_handler.go:5800-5931 @ v1.32.0`). Tokeira runs no system
workflows. It keeps a Batch_Record, and one node at a time works it under a lease.

#### Acceptance Criteria

**The record**

1. WHEN `StartBatchOperation` answers success, THE batch SHALL be in the store with its
   whole request, however large a request the edge accepts. WHEN the store can't record
   it, THE start SHALL answer `UNAVAILABLE`, or `RESOURCE_EXHAUSTED` on a node that has no
   connection to the store left. The client may then start the job again: if
   the first call was recorded after all, the second is refused as a repeated job ID.
2. WHEN `DescribeBatchOperation`, `ListBatchOperations` or `StopBatchOperation` reaches
   any node, THE answer SHALL come from the Batch_Record. Example: a batch started
   through one node is listed by another at once.
3. WHILE a batch runs, THE describe response SHALL carry the number of targets counted
   when it began and the counts of its finished Batch_Pages. WHEN the batch has
   completed, `total_operation_count` SHALL be the sum of its completions and failures.
   WHEN it was stopped, THE counts SHALL stay as they were last recorded, and WHEN it
   failed by itself they SHALL be zero (`workflow_handler.go:6112-6199 @ v1.32.0`).
4. WHEN a describe or a stop names a job that does not exist, THE edge SHALL answer
   `NOT_FOUND` "workflow not found for ID: <job id>"
   (`common/persistence/execution_manager.go:898-901 @ v1.32.0`).

**Stopping**

5. WHEN a running batch is stopped, THE batch SHALL be reported as `FAILED` with a close
   time from then on (`workflow_handler.go:6036-6078, 7018-7029 @ v1.32.0`). THE
   Working_Node SHALL begin no further attempt later than about one second after that,
   whichever node took the stop, and whether its targets are running, being retried or
   waiting for their pace. What is already applied stays applied.
6. WHEN a finished batch is stopped, THE edge SHALL answer `NOT_FOUND` "workflow
   execution already completed" (`service/history/consts/const.go:50-51 @ v1.32.0`).

**Continuing**

7. AT most one node SHALL work a batch at a time. The lease lasts 30 seconds by the
   store's clock and is renewed every 10, however long a target or a page takes. THE
   Working_Node SHALL begin no attempt in the lease's last 10 seconds by its own clock,
   and no write by an earlier Working_Node SHALL change the Batch_Record.
8. WHEN a Working_Node dies, THE batch SHALL be continued by another node within about 31
   seconds of the last renewal: 30 until the lease lapses, as for a workflow, and up to one
   until a node looks again. WHEN it shuts down in order, THE batch SHALL be continued
   within about a second, since the lease is free and another node only has to look.
   Neither time SHALL grow with the number of finished batches in the store, and a batch
   whose record a node can't read SHALL NOT keep it from taking over the others.
9. WHEN a batch is continued, it SHALL begin at the first Batch_Page that was not
   finished. THE counts and the place of the next page SHALL be written together, and
   only once every target of a page has ended (`recordCompletedPages`,
   `service/worker/batcher/activities.go:146-154, 421-428 @ v1.32.0`). Targets of an
   unfinished page are listed again, and one that was already done receives the request
   ID it had before.
10. WHERE a batch was started with a query, a target of the unfinished page that no
    longer matches SHALL NOT be counted, so the total can end below the number counted
    at the beginning. `1.32.0` does the same. Example: a node dies after terminating 300
    of a page's 1,000 workflows; the next node lists the 700 that are still running, and
    the batch reports 700 completions for that page. WHERE a batch was started with an
    explicit list, every target SHALL be counted.
11. WHEN visibility refuses the batch's query as invalid, THE batch SHALL fail. WHEN it
    fails for any other reason, THE batch SHALL ask again after 10 seconds, and then
    after waits 1.7 times as long each, up to 5 minutes, for as long as the batch lasts
    (`activities.go:187-199, 475-484`; `service/worker/batcher/workflow.go:123-135
    @ v1.32.0`).

**What it does to a target**

12. WHEN another node owns a target's workflow, THE Working_Node SHALL have that node
    apply the operation. THE other node SHALL first check in the store that the batch is
    running, is the same life of that job ID, and is worked under the lease the call
    names. The call names the batch and the target and says nothing about the operation,
    which comes from the store. The other node SHALL NOT check that the target belongs to
    the batch: it trusts the Working_Node with that, as any peer of the cluster. WHILE no
    node answers as the workflow's owner, THE attempt SHALL look for the owner again until
    its 30 seconds end, whatever the operation, with the waits of Requirement 5.9 for a
    terminate. It then fails with a Retryable_Item_Error. Example: a node dies, and its
    shards belong to nobody for 30 seconds. A signal batch that meets their workflows
    waits, and none of them counts as a failure. WHEN the other node refuses the
    Working_Node's credential, THE attempt SHALL fail as it does for a node that is too
    busy, without the longer wait, and the log SHALL say so once for the batch.
13. A batch SHALL act with the authority checked when it was started, with no further
    check. WHERE events carry principals, those of a batch SHALL name the server itself
    (type `temporal`, name `internal`), as `1.32.0`'s batcher calls through the internal
    frontend (`common/authorization/claim_mapper.go:73`;
    `common/authorization/principal.go:7-8`;
    `service/history/workflow/mutable_state_impl.go:7694-7711 @ v1.32.0`).

**Pace**

14. A batch SHALL apply its operation to five targets at a time and begin at most 50
    attempts a second (`common/dynamicconfig/constants.go:3438-3447 @ v1.32.0`).
15. WHILE a node is overloaded, THE batches it works SHALL together begin at most 50
    attempts a second, retries included, and SHALL take turns, one attempt each. WHEN the
    node has recovered, each batch SHALL go on at its own pace. Example: while the node is
    overloaded, two batches begin 25 attempts a second each; once it has recovered, 50
    each. Batches alone can overload a node on which no client starts anything, and then
    share the pace although no start is limited.
16. THE wait for the Shared_Pace SHALL use up none of an attempt's 30 seconds and none of
    an item's retries, and SHALL end at once when the batch is stopped, its lease is lost
    or the node shuts down. Example: 400 batches that share the pace each wait 8 seconds
    between attempts, and no target fails for it.
17. THE Shared_Pace SHALL apply when load admission is `on` and when it is `shadow`,
    because it refuses nothing. With load admission `off` a node has no load signals and
    each batch SHALL keep its own pace. A target that another node applies counts for the
    Working_Node.

**Going away**

18. WHEN the namespace's retention has passed since a batch closed, THE batch SHALL be
    deleted within about 10 minutes, plus one second for every 1,000 batches in the store.
    A new job may then have its ID. `1.32.0` deletes a closed workflow at a random time in
    the 30 minutes after its retention
    (`service/history/workflow/task_generator.go:354-355`;
    `common/dynamicconfig/constants.go:2216-2220 @ v1.32.0`).
19. WHEN a namespace is deleted, its batches SHALL be deleted with it, and a running one
    SHALL begin no further attempt later than about one second after that.

**Responsiveness**

20. A batch SHALL hold no lock and no database connection while it waits, and none of its
    waits SHALL delay another batch, a client's call or a node's shutdown.

**While the cluster is upgraded**

21. WHILE the node that owns a target's workflow doesn't know the call of criterion 12,
    THE target SHALL give up its place to the next target of the page and SHALL NOT use
    up an attempt. THE Working_Node SHALL try it again when the workflow has another
    owner, and otherwise ask that node again every 5 seconds, without a limit. The other
    targets of the page SHALL go on meanwhile. A stop SHALL end the batch as it does at
    any other time. Example: in a rolling upgrade that takes two hours, a batch finishes
    after the last node has been replaced, and counts no target as a failure.
