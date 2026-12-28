# Requirements Document: v132 Standalone Activities

## Introduction

This is a delta spec of the Temporal `1.32.0` campaign
(`.kiro/specs/temporal-v1.32-compatibility/`, Requirement 9.1). It owns the activity
differences between Temporal server `1.31.0` and `1.32.0` that the public
`WorkflowService` API shows and the `v1.32.0` functional corpus measures:

- standalone activities, which `1.32.0` turns on by default;
- start delay on a standalone activity, also on by default;
- the four operator RPCs `PauseActivityExecution`, `UnpauseActivityExecution`,
  `ResetActivityExecution` and `UpdateActivityExecutionOptions`, which serve a
  workflow's activity and refuse a standalone one by default;
- `ACTIVITY_EXECUTION_STATUS_PAUSED`;
- the workflow-activity pause, reset, unpause and options-update changes the
  activity API suites measure;
- batch cancel, terminate and delete of standalone activities, which `1.32.0` refuses
  by default (a Stock_Rejection);
- the order and texts of the standalone start's task-queue checks;
- standalone links, worker replies, heartbeat accounting, poll fields and metrics;
- the open tasks of `.kiro/specs/activity-executions-first-class/`, which this spec
  absorbs (umbrella Requirement 9.1).

The compatibility authority is Temporal server at tag `v1.32.0` in the reference fork
(`AGENTS.md` §8) and the API module `go.temporal.io/api v1.63.5`. Every behavioural
claim cites `path:line @ v1.32.0`. Corpus assertions cite `tests/<file>.go:line @
v1.32.0`. Tokeira anchors cite the campaign branch `compat/temporal-1.32` at
`2e28fe4d` and describe the code this spec changes.

Baseline evidence: `../temporal-v1.32-compatibility/reference/FINDINGS-v1.32.0.md`.
This spec owns these suites: `TestStandaloneActivityTestSuite` (Tier 6.33),
`TestActivityParityTestSuite`, `TestActivityApiPauseClientTestSuite`,
`TestActivityApiResetClientTestSuite`, `TestActivityApiUpdateClientTestSuite`,
`TestActivityUpdateExecutionOptionsApi`, `TestActivityApiBatchUpdateOptionsClientTestSuite`,
`TestActivityAPIBatchResetClientTestSuite`, `TestActivityApiBatchUnpauseClientTestSuite`,
`TestActivityAPIBatchCancelClientTestSuite`, `TestActivityAPIBatchDeleteClientTestSuite`,
`TestActivityAPIBatchTerminateClientTestSuite`, `TestActivityAPIBatchSecurityTestSuite`,
`TestActivityApiPause_AttributesToActivityInContextMetadata`, and the clean suites
`TestActivityApiRulesClientTestSuite`, `TestActivityTestSuite` and
`TestActivityClientTestSuite` (Tier 1.3), which stay clean.

The spec adds no crate and no dependency. It changes the kernel in three places, all
deterministic and all stated in the design: the pause request id a paused activity
remembers, the reset that clears a pause on a started activity, and the text of the
schedule-activity timeout refusal. The standalone activity retains the delay, worker
SDK name and version, closing retry state and last attempt failure. Heartbeat counts
and links belong to the execution. The run's state keeps the pause request id in a
state-extension section. There is no storage schema change.

### Sibling work this spec depends on or defers to

- `.kiro/specs/activity-executions-first-class/` built the standalone activity
  (current-run pointer, worker identity, token validation, describe fidelity). Its
  open tasks move here (Requirement 13); that spec is then closed.
- `.kiro/specs/chasm-foundation/` and `tokeira-chasm-activity` hold the activity
  component and its state machine.
- `.kiro/specs/conformance-config-override/` owns the override store and the fork's
  bridge. This spec states how the standalone switch behaves under it
  (Requirement 2) and changes neither.
- `v132-lifecycle-fidelity` owns eager activity execution, which `1.32.0` also
  turns on by default (umbrella Requirement 12.2). Tokeira already defaults
  `policy.compatibility.enable_activity_eager_execution` to `true`
  (`crates/tokeira-config/src/lib.rs:903-909`).
- `v132-batch-operations-and-workers` owns the `BatchOperationType` migration and
  `target_executions`. This spec owns only the refusal of the three standalone-activity
  batch operations.
- `v132-nexus` owns the completion-callback cap and callback routing. This spec
  owns only the refusal of callbacks on a standalone start while
  `activity.enableCallbacks` is at its default.
- `.kiro/specs/v132-lifecycle-fidelity/` states the refusal of reserved per-namespace
  task queues on the activity surfaces, the standalone start among them. This spec
  states where that refusal sits among the standalone start's other task-queue checks
  (Requirement 16).

## Glossary

The umbrella's terms apply unchanged: Target_Release, Stock_Rejection, Deferred_Stub,
Empty_Configuration, Stock_Posture, Conformance_Branch, Ledger, Tier, Feature_Matrix,
Denominator, Delta_Spec.

- **Standalone_Activity**: an activity started with `StartActivityExecution`, stored as
  a CHASM execution of archetype `activity.activity` and addressed by
  `(activity_id, run_id)`.
- **Workflow_Activity**: an activity scheduled by a workflow task's
  `ScheduleActivityTask` command, addressed by `(workflow_id, run_id, activity_id)`.
- **Standalone_Switch**: Tokeira's `policy.compatibility.enable_standalone_activities`
  (`crates/tokeira-config/src/lib.rs:910-915`), the counterpart of Temporal's
  `activity.enableStandalone`.
- **Operator_RPC**: one of `PauseActivityExecution`, `UnpauseActivityExecution`,
  `ResetActivityExecution`, `UpdateActivityExecutionOptions`.
- **Standalone_Path**: an Operator_RPC request whose `workflow_id` is empty.
- **Embedded_Path**: an Operator_RPC request whose `workflow_id` is set; it acts on a
  Workflow_Activity.
- **Legacy_RPC**: the workflow-activity RPCs `PauseActivity`, `UnpauseActivity`,
  `ResetActivity`, `UpdateActivityOptions`, which Tokeira already serves.
- **First_Dispatch_Time**: `schedule_time + start_delay` of a Standalone_Activity
  (`chasm/lib/activity/activity.go:1503-1505 @ v1.32.0`).
- **All_Selector**: the `match_all` field of `ResetActivityRequest` and
  `UpdateActivityOptionsRequest`, the `unpause_all` field of `UnpauseActivityRequest`,
  and the `match_all` field of the three activity batch operations
  (`workflowservice/v1/request_response.proto:2169, 2302, 2371`;
  `batch/v1/message.proto:140, 176, 207` in API `v1.63.5`).
- **Pause_Request_Id**: the request id of the pause that paused a Workflow_Activity,
  kept while the activity stays paused.

## Target State

- An empty `tokeirad` configuration serves standalone activities and delayed
  standalone starts in every namespace, as `1.32.0` does with its default dynamic
  configuration (`chasm/lib/activity/config.go:11-15, 31-35 @ v1.32.0`).
- A standalone start checks its task queue right after the start delay, with the
  checks and texts a client's workflow start uses: presence, name, the 1000-byte
  length limit, the `/_sys/` prefix, a sticky queue's normal name, then the reserved
  per-namespace queues.
- The four Operator_RPCs are real handlers. The Embedded_Path validates the request
  as `1.32.0` does and acts on the Workflow_Activity through the Legacy_RPC
  machinery; the Standalone_Path answers the Stock_Rejection.
- Workflow-activity pause, reset, unpause and options update answer as `1.32.0`
  does: a second pause with a different request id is refused, All_Selectors select
  every pending activity, and a reset clears a pause unless asked to keep it.
- Batch cancel, terminate and delete of standalone activities answer the
  Stock_Rejection.
- `NamespaceInfo.Capabilities` advertises `standalone_activities = true` and
  `standalone_activity_start_delay = true` by default, and
  `standalone_activity_operator_commands = false` and
  `standalone_activity_batch_operations = false` always.
- `TestActivityParityTestSuite` and `TestStandaloneActivityTestSuite` give the same
  results on every run.

Out of scope, each because Target_Release refuses it by default and Tokeira gives
the same refusal:

- Pausing, unpausing, resetting or updating the options of a Standalone_Activity
  (`history.enableStandaloneActivityOperatorCommands` default `false`,
  `chasm/lib/activity/config.go:43-47 @ v1.32.0`). The component's paused,
  pause-requested and reset-requested states are therefore not built; the status
  `ACTIVITY_EXECUTION_STATUS_PAUSED` is carried on the wire but never produced
  (Requirement 11).
  - *Cost.* The corpus tests that turn the setting on are skipped by name
    (Requirement 14.1): about 100–105 leaves of `tests/activity_standalone_test.go
    @ v1.32.0` (`TestPauseActivityExecution` 33, `TestResetActivityExecution` 29,
    `TestUpdateActivityExecutionOptions` 21, `TestUnpauseActivityExecution` 13,
    `TestStartDelay` up to 7, `TestListActivityExecutions` 1–3), a few parity leaves
    (`activity_parity_test.go:290-300`) and the positive batch tests.
  - *How the refusal would be replaced.* Building the commands means the component's
    paused, pause-requested and reset-requested states (`1.32.0` adds nine transitions
    for them, `chasm/lib/activity/statemachine.go:463-620 @ v1.32.0`), the
    Standalone_Path of Requirement 5 served instead of refused, the
    `standalone_activity_operator_commands` capability read from the switch, and the
    registry entries removed. The suite turns the setting on with two namespace
    constraints (`activity_standalone_test.go:108-118 @ v1.32.0`), so those leaves pass
    only once `.kiro/specs/conformance-config-override/` delivers two-constraint
    values. Nothing else in this spec waits on that choice: every other surface here
    is built now.
- Batch cancel, terminate and delete of standalone activities
  (`frontend.enableBatchOperationsForStandaloneActivities` default `false`,
  `common/dynamicconfig/constants.go:1140-1144 @ v1.32.0`).
- Completion callbacks on a standalone start (`activity.enableCallbacks` default
  `false`, `chasm/lib/activity/config.go:37-41 @ v1.32.0`). Tokeira's existing
  `enable_standalone_activity_callbacks` option keeps serving them when an operator
  turns it on.
- `TestActivityApiPause_AttributesToActivityInContextMetadata`, already skipped by
  name: it needs the startup-only `frontend.contextMetadataSetTrailer`, default
  `false` (findings, registry-skip row).

## Evidence From Current Code

- **Standalone_Switch defaults off.** `CompatibilityConfig::default` sets
  `enable_standalone_activities: false` (`crates/tokeira-config/src/lib.rs:925-931`);
  `ActivityConfig::default` sets `enable_standalone: false`
  (`crates/tokeira-chasm-activity/src/config.rs:59-67`). With it off every standalone
  RPC answers `UNIMPLEMENTED "Standalone activity is disabled"`
  (`crates/tokeira-edge/src/chasm_activity.rs:806-815`).
- **The override reads live and falls back to the configured value**
  (`crates/tokeira-edge/src/chasm_activity.rs:80-92`). The override store is
  process-wide and keyed by setting key only
  (`crates/tokeira-conformance/src/lib.rs:589-641`). The fork's bridge sends a value
  with one namespace constraint and drops a value with two
  (`tests/testcore/tokeira_dynamic_config_bridge.go:100-115` on Conformance_Branch),
  and clears the key at each test's cleanup. `TestActivityParityTestSuite` runs its
  tests in parallel (`common/testing/parallelsuite/suite.go:92 @ v1.32.0`) and sets
  `activity.enableStandalone` with one constraint (`tests/activity_parity_test.go:35-46
  @ v1.32.0`), so one test's cleanup turns standalone off under its neighbours.
  `TestStandaloneActivityTestSuite` sets it with two constraints
  (`tests/activity_standalone_test.go:104-120 @ v1.32.0`), so the bridge never
  delivers it and every test meets "Standalone activity is disabled" (1 pass / 300
  fail in the Baseline).
- **Start delay is ignored.** The standalone start never reads `start_delay`
  (`crates/tokeira-edge/src/grpc/workflow_service.rs:3775-3880`); `ActivityState` has
  no delay field (`crates/tokeira-chasm-activity/src/state.rs:191-370`); describe
  computes `expiration_time` from `schedule_time` alone and leaves `execution_time`
  unset (`crates/tokeira-edge/src/grpc/workflow_service.rs:752-830`); list leaves
  `execution_time` unset (`crates/tokeira-edge/src/grpc/translate.rs:5076-5077`). The
  capability `standalone_activity_start_delay` is hard-coded `false`
  (`translate.rs:5186`).
- **Operator_RPCs are Deferred_Stubs** (`grpc/workflow_service.rs:3688-3713`).
- **The pause request id is dropped at the edge.** `pause_activity_to_edge` copies
  every field of `PauseActivityRequest` except `request_id`
  (`crates/tokeira-edge/src/grpc/translate.rs:7878-7895`).
- **Describe returns too much and too little.** Describe always returns
  `heartbeat_details` and `last_failure` (`grpc/workflow_service.rs:798-801`), never
  sets `sdk_name` or `sdk_version`, and answers `retry_state = 0` on a failed outcome
  (`grpc/workflow_service.rs:718-721`); `ActivityState` stores none of the three
  (`crates/tokeira-chasm-activity/src/state.rs:191-378`).
- **Callbacks are dropped, not refused.** With the callback gate off the start
  ignores `completion_callbacks` (`grpc/workflow_service.rs:3848-3854`).
- **Timeout text is the `1.31.0` text** in both the standalone validator
  (`crates/tokeira-chasm-activity/src/validator.rs:161-165`) and the kernel's
  schedule-activity check (`crates/tokeira-kernel/src/kernel.rs:5677-5685`).
- **The standalone start checks its task queue late, with one test and one text.**
  The only check is the activity validator's: a name that is empty after trimming
  answers "task queue is not set"
  (`crates/tokeira-chasm-activity/src/validator.rs:74-78`). It runs after the request
  id and identity lengths, the input size, the search attributes and the ID policies
  (`crates/tokeira-edge/src/grpc/workflow_service.rs:3794-3830`). An absent queue and
  an empty name both get that text, a name of spaces is refused, and nothing checks
  the length, the `/_sys/` prefix or a sticky queue's normal name. The workflow start
  already makes `1.32.0`'s checks with `validate_user_task_queue`
  (`crates/tokeira-edge/src/grpc/translate.rs:2962-2990`), against the same 1000-byte
  limit (`translate.rs:2809`; `crates/tokeira-engine/src/lib.rs:3181`).
- **No user-metadata limit on the standalone start.** No check names
  `user_metadata.summary` anywhere in the edge or the activity crate.
- **All_Selectors answer not-found.** `activity_control_target` maps `MatchAll` to
  `NotFound` to match `1.31.0` (`crates/tokeira-edge/src/workflow_service.rs:233-255`),
  although the kernel already has `ActivityControlTarget::All`
  (`crates/tokeira-kernel/src/command.rs:1092-1099`).
- **Pause is idempotent by state.** A pause of an already-paused activity is a no-op
  whatever its request id, and the runtime's per-run request dedupe answers a reused
  request id from its table (`crates/tokeira-kernel/src/kernel.rs:1525-1560`).
- **Standalone activity batches are refused before other batch validation.**
  For example, a cancel operation with no job ID names `CancelActivitiesOperation`
  in the `INVALID_ARGUMENT` response (`crates/tokeira-edge/src/translate/batch.rs:169-184`,
  `service/frontend/workflow_handler.go:5749-5762 @ v1.32.0`).
- **Already matching `1.32.0`:** the standalone RPC surface built by
  `activity-executions-first-class` (start, describe, poll, list, count, cancel,
  terminate, delete, worker responses, by-id responses, typed already-started error);
  the Legacy_RPCs for Id and Type selectors (Tier 6.34 clean at `1.31.0`); the
  capability values `standalone_activity_operator_commands = false` and
  `standalone_activity_batch_operations = false`.

## Contract Policy

### Settings and capabilities owned by this spec

| Temporal setting (default at `v1.32.0`) | Tokeira | Capability |
|---|---|---|
| `activity.enableStandalone` (`true`, `config.go:11-15`) | Standalone_Switch, default `true` | `standalone_activities` = switch |
| `activity.startDelayEnabled` (`true`, `config.go:31-35`) | always on; no option | `standalone_activity_start_delay` = switch (`namespace_handler.go:907 @ v1.32.0`) |
| `history.enableStandaloneActivityOperatorCommands` (`false`, `config.go:43-47`) | always off; Stock_Rejection | `standalone_activity_operator_commands` = `false` |
| `frontend.enableBatchOperationsForStandaloneActivities` (`false`, `constants.go:1140-1144`) | always off; Stock_Rejection | `standalone_activity_batch_operations` = `false` |
| `activity.enableCallbacks` (`false`, `config.go:37-41`) | existing option, default `false`; refusal fidelity here | none |

Of these five settings only `activity.enableStandalone` is a Wired conformance key.
The other four stay unknown to the override store. The conformance cases for link
limits and task queue metrics also exercise `chasm.maxLinksPerComponent` and
`metrics.breakdownByTaskQueue`. Neither requires a new server option.

### Stock_Rejections stated by this spec

| Request | Answer |
|---|---|
| Operator_RPC, Standalone_Path, switch on | `UNIMPLEMENTED` "Standalone activity operator commands are disabled" (`chasm/lib/activity/frontend.go:43, 457 @ v1.32.0`) |
| Operator_RPC, Standalone_Path, switch off | `UNIMPLEMENTED` "Standalone activity is disabled" (`frontend.go:41, 454`) |
| `StartBatchOperation` with `cancel_activities_operation`, `terminate_activities_operation` or `delete_activities_operation` | `INVALID_ARGUMENT` "The operation type *workflowservice.StartBatchOperationRequest_<Name> is not supported for this namespace" (`service/frontend/workflow_handler.go:5750-5759 @ v1.32.0`) |
| Standalone start with `completion_callbacks`, callbacks off | `INVALID_ARGUMENT` "completion callbacks are not enabled for this namespace" (`frontend.go:417-419`) |

## Requirements

### Requirement 1: Standalone activities on by default

**User Story:** As an operator running `tokeirad` with an empty configuration, I want
standalone activities served, as Temporal `1.32.0` serves them by default.

Example: with an empty configuration, `StartActivityExecution` for a new activity
returns `started = true` and a run id.

#### Acceptance Criteria

1. THE Standalone_Switch SHALL default to `true` in `CompatibilityConfig` and in
   `ActivityConfig` (`chasm/lib/activity/config.go:11-15 @ v1.32.0`), and its doc
   comment SHALL cite the `1.32.0` default.
2. WHEN the Standalone_Switch is `false`, THE standalone RPCs SHALL answer
   `UNIMPLEMENTED` "Standalone activity is disabled"
   (`frontend.go:41, 98 @ v1.32.0`).
3. THE Standalone_Switch SHALL NOT gate the Embedded_Path of an Operator_RPC
   (`frontend.go:454, 489, 519, 549 @ v1.32.0` test `workflow_id == ""` first).
4. `GetNamespace`, `DescribeNamespace` and `ListNamespaces` SHALL advertise
   `standalone_activities` equal to the effective Standalone_Switch.
5. THE Denominator classification row for `activity.enableStandalone` SHALL record
   that Tokeira follows the `1.32.0` default.
6. THE Feature_Matrix entry `activity-executions`
   (`crates/tokeira-compatibility/src/matrix.rs:895-912`) SHALL move from
   `FeatureState::Experimental` to `FeatureState::Implemented`, because `1.32.0` ships
   standalone activities on by default. That entry, its disabled reason
   (`crates/tokeira-compatibility/src/dispatch.rs:129-135`), `config.example.toml`
   and the behavioural ledger's `*ActivityExecution` rows SHALL state the default
   `true` and cite `1.32.0`.
7. WHEN the Standalone_Switch is `false`, THE standalone RPCs SHALL answer
   `UNIMPLEMENTED` only for a call the server admits: a call naming an unknown
   namespace SHALL answer `NOT_FOUND`, and a call the authorizer denies SHALL answer
   `PERMISSION_DENIED`, as with the switch on. `1.32.0` resolves the namespace and
   authorizes in its interceptors and checks the switch in the handler
   (`common/rpc/interceptor/namespace_validator.go:259-320`;
   `chasm/lib/activity/frontend.go:178-184, 238-244 @ v1.32.0`).
   - Example: with the switch off, `ListActivityExecutions` for an unknown namespace
     → `NOT_FOUND`, not `UNIMPLEMENTED`.
   - The switch is checked before the request's query is read
     (`chasm/lib/activity/frontend.go:238-250 @ v1.32.0`). Example: with the switch
     off, `CountActivityExecutions` with `GROUP BY ActivityType` → `UNIMPLEMENTED`,
     or `NOT_FOUND` for an unknown namespace, not `INVALID_ARGUMENT`.
8. WHEN the Standalone_Switch is `false`, `RecordActivityTaskHeartbeat` with the task
   token of a standalone activity SHALL answer `UNIMPLEMENTED` "Standalone activity is
   disabled", as the worker's other calls for that activity do
   (`service/frontend/workflow_handler.go:1456-1458 @ v1.32.0`). A token issued in
   another namespace than the request's SHALL first answer `INVALID_ARGUMENT`
   "Operation requested with a token from a different namespace.", as with the switch
   on (`common/rpc/interceptor/namespace_validator.go:39, 244-249, 355-363`;
   `common/dynamicconfig/constants.go:914-918 @ v1.32.0`).
9. WHEN a worker heartbeats a Workflow_Activity, THE server SHALL use the workflow
   activity path with either switch value. Only a task token with a component
   reference or a by-ID request with an empty workflow id selects the standalone
   path (`service/frontend/workflow_handler.go:1445-1458,1517-1549 @ v1.32.0`).
   - Example: a worker sends progress `page 3` by token or by workflow and activity
     id, then fails retryably without further details. Attempt two receives `page 3`
     (`service/history/api/recordactivitytaskheartbeat/api.go:82-90`,
     `service/history/workflow/mutable_state_impl.go:2101-2112`,
     `service/history/api/respondactivitytaskfailed/api.go:87-95` and
     `service/history/api/recordactivitytaskstarted/api.go:286-289 @ v1.32.0`).
10. WHEN a worker request carries an empty task token, or one that is neither a
    workflow token nor a standalone token, THE edge SHALL answer `INVALID_ARGUMENT`
    "Task token not set on request." or "Error deserializing task token.", whatever
    the standalone switch (`common/rpc/interceptor/namespace_validator.go:38,40,324-353 @ v1.32.0`,
    with the same rule at `v1.31.0`).
    - Example: `RecordActivityTaskHeartbeat` with token bytes `invalid-token-data` →
      `INVALID_ARGUMENT` "Error deserializing task token."
11. WHEN such a request leaves `namespace` empty, THE edge SHALL answer before it
    authorizes the request, because v1.32.0 reads the namespace from the token first
    (`common/rpc/interceptor/namespace_validator.go:111-155`,
    `service/frontend/fx.go:294-305 @ v1.32.0`).

### Requirement 2: The standalone switch under the conformance override

**User Story:** As a maintainer, I want the activity suites to give the same result on
every run, so that a Ledger row means what it says.

Example: in `TestActivityParityTestSuite`, test A finishes and its cleanup clears
`activity.enableStandalone`; test B, still running, keeps getting standalone
activities, because the cleared key falls back to the default `true`.

#### Acceptance Criteria

1. WHILE no override is set for `activity.enableStandalone`, THE effective switch SHALL
   be the configured value, which is `true` in the conformance `tokeirad`.
2. WHEN an override is set, THE effective switch SHALL be the override's value, read
   live on each request.
3. WHEN the override is cleared, THE effective switch SHALL return to the configured
   value on the next request.
4. THE keys `activity.startDelayEnabled`,
   `history.enableStandaloneActivityOperatorCommands`,
   `frontend.enableBatchOperationsForStandaloneActivities` and `activity.enableCallbacks`
   SHALL stay absent from `KEY_CLASSIFICATION`, so the store refuses them and the
   bridge's cleanup for them is a no-op.
5. WHEN `TestActivityParityTestSuite` and `TestStandaloneActivityTestSuite` each run
   three times, THE pass, fail and skip counts SHALL be the same on every run.

### Requirement 3: Start delay on a standalone start

**User Story:** As an SDK user, I want `start_delay` on `StartActivityExecution` to defer
the first attempt, as Temporal `1.32.0` does by default.

Example: a start at 10:00:00 with `start_delay = 5s` and `schedule_to_close_timeout =
60s` is not offered to a poller before 10:00:05; describe shows `start_delay = 5s`,
`execution_time = 10:00:05` and `expiration_time = 10:01:05`.

#### Acceptance Criteria

1. WHEN `start_delay` is negative, or its seconds and nanos have different signs, THE
   start SHALL answer `INVALID_ARGUMENT` "invalid StartDelay: negative duration" or
   "invalid StartDelay: duration has seconds and nanos with different signs", before
   any other option check (`chasm/lib/activity/validator.go:131-136`,
   `frontend.go:383-385`, `common/primitives/timestamp/duration.go:15-16, 67-85 @
   v1.32.0`). A delay over 100 years SHALL be capped to 100 years.
2. THE activity SHALL store the delay and SHALL make its first attempt available for
   dispatch at First_Dispatch_Time, not before
   (`chasm/lib/activity/statemachine.go:50-53, 76-83 @ v1.32.0`).
3. THE schedule-to-start deadline of the first attempt SHALL be First_Dispatch_Time
   plus `schedule_to_start_timeout` (`statemachine.go:55-64`).
4. THE schedule-to-close deadline SHALL be First_Dispatch_Time plus
   `schedule_to_close_timeout` (`activity.go:1669-1675`), and describe's
   `expiration_time` SHALL equal it (`activity.go:1846-1850`).
5. THE start-to-close and heartbeat deadlines SHALL be unaffected by the delay
   (`statemachine.go:50-51`).
6. A retry attempt SHALL NOT be delayed by `start_delay`
   (`activity/v1/message.proto:71` in API `v1.63.5`; `activity.go:1606-1614`).
7. `DescribeActivityExecution` SHALL return `start_delay` and `execution_time =
   First_Dispatch_Time`; while the first attempt waits for its delay,
   `next_attempt_schedule_time` SHALL be First_Dispatch_Time (`activity.go:362-370,
   396-406, 1849, 1870`).
8. `ListActivityExecutions` SHALL return `execution_time = First_Dispatch_Time`, read
   from the activity's visibility record (`activity.go:2250-2256`;
   `frontend.go:225-227`).
9. WHEN a cancel or terminate arrives during the delay, THE activity SHALL close as it
   does for any scheduled activity, and no attempt SHALL be dispatched afterwards.
10. THE capability `standalone_activity_start_delay` SHALL equal the effective
    Standalone_Switch (`service/frontend/namespace_handler.go:907 @ v1.32.0`).
11. WHEN `tokeirad` restarts while a first attempt waits for its delay, THE attempt
    SHALL be offered to pollers from First_Dispatch_Time, as with no restart: `1.32.0`
    keeps the dispatch as a task due at First_Dispatch_Time
    (`statemachine.go:76-83 @ v1.32.0`). The same holds for a retry waiting for its
    backoff.
    - Example: a start with `start_delay = 60s` and `schedule_to_start_timeout = 5s`,
      and a restart 10s later; a worker polling from 60s receives the task, and the
      activity does not time out at 65s.

### Requirement 4: Standalone start admission text and order

**User Story:** As an SDK user, I want a refused standalone start to give the `1.32.0`
message, so that client code matching it keeps working.

Example: a start with neither `start_to_close_timeout` nor `schedule_to_close_timeout`
answers "a valid StartToCloseTimeout or ScheduleToCloseTimeout must be set on the
activity. ActivityId=a1 ActivityType=t1".

#### Acceptance Criteria

1. WHEN neither timeout can be deduced, THE standalone start SHALL answer
   `INVALID_ARGUMENT` "a valid StartToCloseTimeout or ScheduleToCloseTimeout must be
   set on the activity. ActivityId=<id> ActivityType=<type>"
   (`chasm/lib/activity/validator.go:192-196 @ v1.32.0`).
2. WHEN a workflow task's `ScheduleActivityTask` command lacks both timeouts, THE
   workflow task failure message SHALL carry the same text, because `1.32.0` validates
   embedded activities with the same function (`validator.go:54-89`;
   `service/history/api/command_attr_validator.go:117 @ v1.32.0`).
3. WHEN `user_metadata.summary` is larger than 400 bytes, THE start SHALL answer
   `INVALID_ARGUMENT` "user_metadata.summary exceeds size limit. Length=<n>
   Limit=400"; WHEN `user_metadata.details` is larger than 20000 bytes, "…details…
   Limit=20000" (`validator.go:416-432`; `common/dynamicconfig/constants.go:3550-3558
   @ v1.32.0`). The sizes SHALL be the encoded payload sizes.
4. THE user-metadata check SHALL run after the input-size check and before the
   search-attribute check (`validator.go:389-410`).
5. WHEN `completion_callbacks` is non-empty and standalone callbacks are off, THE
   start SHALL answer `INVALID_ARGUMENT` "completion callbacks are not enabled for
   this namespace" (`frontend.go:417-419`) instead of dropping them. The check runs
   after the checks of criteria 3 and 4 (`frontend.go:406-419`).
6. WHEN a component of the engine starts an activity, THE limits, texts and order of
   criteria 3 and 4 SHALL apply as for a client, because `1.32.0` checks both kinds
   of start with the same function. A start over a limit SHALL fail for good: the
   component gets the text of criterion 3 as a failure that isn't retried.
   - Example: a component starts `child` with a summary of 401 encoded bytes. No
     activity `child` exists afterwards, and the component gets
     "user_metadata.summary exceeds size limit. Length=401 Limit=400".
   - Exception: Tokeira `0.9.1` didn't check these starts, and an engine that takes
     over a component repeats its pending starts. WHEN the current run of the activity
     is the one that this start created, THE repeated start SHALL leave it alone, and
     the component SHALL get the activity's own outcome.

### Requirement 5: Operator RPCs refuse a standalone activity

**User Story:** As an operator, I want the four Operator_RPCs to refuse a standalone
activity exactly as Temporal `1.32.0` does by default.

Example: `PauseActivityExecution{namespace: "ns", activity_id: "a1"}` answers
`UNIMPLEMENTED` "Standalone activity operator commands are disabled".

#### Acceptance Criteria

1. WHEN an Operator_RPC arrives on the Standalone_Path AND the effective
   Standalone_Switch is off, THE RPC SHALL answer `UNIMPLEMENTED` "Standalone activity
   is disabled" (`frontend.go:454-456, 489-491, 519-521, 549-551 @ v1.32.0`).
2. WHEN an Operator_RPC arrives on the Standalone_Path AND the switch is on, THE RPC
   SHALL answer `UNIMPLEMENTED` "Standalone activity operator commands are disabled"
   (`frontend.go:457-459, 492-494, 522-524, 552-554`).
3. THE Standalone_Path checks SHALL run before any request-field validation, so a
   request with an empty `activity_id` on the Standalone_Path gets the Stock_Rejection,
   not "activity ID is required".
4. THE Standalone_Path SHALL make no state change and SHALL not look up the activity.

### Requirement 6: Operator RPCs serve a workflow's activity

**User Story:** As an operator, I want the four Operator_RPCs to act on a workflow's
activity, as Temporal `1.32.0` does, so that one API covers both kinds of activity.

Example: `PauseActivityExecution{namespace: "ns", workflow_id: "w1", activity_id:
"a1", request_id: "r1"}` pauses activity `a1` of the current run of `w1`, exactly as
`PauseActivity` with `execution.workflow_id = "w1"`, `id = "a1"`, `request_id = "r1"`
would.

#### Acceptance Criteria

1. WHEN an Operator_RPC arrives on the Embedded_Path, THE edge SHALL validate it in
   this order and answer `INVALID_ARGUMENT` with the `1.32.0` text on the first
   failure (`validator.go:503-645, 716-754, 756-782, 784-810, 812-828 @ v1.32.0`):
   1. `request_id` longer than the ID length limit: "request ID exceeds length limit.
      Length=<n> Limit=<n>" (an empty `request_id` is replaced by a new UUID);
   2. empty `activity_id`: "activity ID is required";
   3. `activity_id` too long: "activity ID exceeds length limit. Length=<n> Limit=<n>";
   4. `identity` too long: "identity exceeds length limit. Length=<n> Limit=<n>";
   5. a non-empty `run_id` that is not a UUID: "invalid run id: must be a valid UUID";
   6. pause only: `reason` over the blob size limit: "reason exceeds length limit";
   7. reset and unpause only: a negative `jitter`, or one whose seconds and nanos
      have different signs: "invalid jitter: <reason>";
   8. options update only: the mask and option checks of `validator.go:533-645`
      ("Both UpdateMask and RestoreOriginal are provided", "ActivityOptions are not
      provided", "UpdateMask is not provided", "UpdateMask must specify at least one
      path", "unsupported update_mask path: \"<path>\"", the per-timeout "invalid
      <Name>Timeout: <reason>" texts, the priority checks and the retry-policy
      checks).
2. WHEN validation passes, THE request SHALL act on the Workflow_Activity selected by
   `activity_id` in the run named by `workflow_id` and `run_id` (an empty `run_id`
   means the current run), with the outcome and errors of the matching Legacy_RPC
   (`chasm/lib/activity/handler.go:377-398, 413-433, 449-472, 492-520 @ v1.32.0`).
3. THE pause SHALL carry `reason`, `identity` and `request_id`; the unpause SHALL carry
   `jitter` and `identity` and no request id and no `reset_attempts`/`reset_heartbeat`;
   the reset SHALL carry `reset_heartbeat`, `restore_original_options`, `keep_paused`,
   `jitter` and `identity`; the options update SHALL carry `activity_options`,
   `update_mask`, `restore_original` and `identity` (`handler.go:381-391, 418-426,
   454-466, 497-506`).
4. `UpdateActivityExecutionOptions` SHALL return `activity_options` equal to the
   options the Legacy_RPC returns (`frontend.go:571-575`; `handler.go:513-518`).
5. THE Embedded_Path SHALL be served whether or not the standalone bridge is
   configured.
6. THE four Deferred_Stubs SHALL be removed, and their Feature_Matrix rows and the
   deferred-stub test SHALL be updated to the implemented state.

### Requirement 7: A paused activity remembers who paused it

**User Story:** As an operator, I want a second, different pause of an already-paused
activity refused, and a retried pause accepted, as Temporal `1.32.0` does.

Example: `PauseActivity(request_id: "r1")` pauses `a1`; a retry with `"r1"` answers OK;
`PauseActivity(request_id: "r2")` answers `FAILED_PRECONDITION` "activity is already
paused".

#### Acceptance Criteria

1. WHEN a pause targets an activity that is already paused AND the request's
   `request_id` equals the activity's Pause_Request_Id, THE pause SHALL succeed and
   change nothing (`service/history/workflow/activity.go:260-263 @ v1.32.0`).
2. WHEN a pause targets an activity that is already paused AND the request ids
   differ, THE pause SHALL answer `FAILED_PRECONDITION` "activity is already paused"
   and change nothing (`activity.go:264`).
3. THE comparison SHALL use the request id as the Legacy_RPC received it: an empty
   `request_id` on `PauseActivity` stays empty, so two pauses without a request id
   are both accepted (`service/history/api/pauseactivity/api.go:58-67 @ v1.32.0`);
   the Embedded_Path has already replaced an empty one with a UUID.
4. A pause made by an activity rule SHALL record an empty Pause_Request_Id
   (`ActivityMatchWorkflowRules`,
   `service/history/workflow/mutable_state_impl.go:9949-9958 @ v1.32.0`). A rule
   pauses only an activity that is not already paused, so it never meets the refusal
   of criterion 2.
5. WHEN a pause selects several activities by type, THE first activity that refuses
   SHALL refuse the whole request, and no activity SHALL be paused by it.
6. WHEN an activity is unpaused, by an unpause or by a reset, THE Pause_Request_Id
   SHALL be cleared (`activity.go:380-389`).
7. A pause SHALL NOT be answered from the runtime's per-run request dedupe table;
   its idempotency is the comparison above, so a pause reusing an earlier request id
   after an unpause pauses the activity again, as `1.32.0` does.

### Requirement 8: All-activities selectors

**User Story:** As an operator, I want `match_all` and `unpause_all` to act on every
pending activity, as Temporal `1.32.0` does.

Example: `ResetActivity{execution: {workflow_id: "w1"}, match_all: true}` resets both
pending activities of `w1`. `1.31.0` answered `NOT_FOUND` here.

#### Acceptance Criteria

1. WHEN `ResetActivity`, `UnpauseActivity` or `UpdateActivityOptions` carries an
   All_Selector, THE request SHALL select every pending activity of the run
   (`service/history/api/resetactivity/api.go:52-55`;
   `unpauseactivity/api.go:93-96`; `updateactivityoptions/api.go:266-269 @ v1.32.0`).
2. WHEN an All_Selector selects no activity, THE request SHALL answer `NOT_FOUND`
   "Can't find pending activity with such ID. Invalid activityID or activity already
   completed" (`service/history/consts/const.go:47 @ v1.32.0`).
3. WHEN a batch unpause, reset or options update carries `match_all = true`, THE
   batch SHALL apply the same All_Selector to each workflow it targets.
4. THE edge SHALL map an All_Selector to the kernel's existing
   `ActivityControlTarget::All`; no kernel command SHALL change for this.

### Requirement 9: Reset, unpause and closed workflows

**User Story:** As an operator, I want reset and unpause of a workflow's activity to
behave as in Temporal `1.32.0`.

Example: an activity is started, then paused, then reset with `keep_paused = false`:
it is no longer paused, and describe shows `paused = false`, where `1.31.0` left it
paused.

#### Acceptance Criteria

1. WHEN a reset targets a paused activity AND `keep_paused` is false, THE activity
   SHALL be unpaused, whether or not an attempt is running
   (`service/history/workflow/activity.go:316, 344-346 @ v1.32.0`).
2. WHEN a reset targets an activity that is running, or that stays paused, THE reset
   SHALL not schedule a new attempt (`activity.go:349-351`).
3. WHEN an activity is unpaused, THE timeouts that were due while it was paused SHALL
   be armed again, so the earliest one fires (`activity.go:380-389`).
4. WHEN a pause, unpause, reset or options update targets a workflow that has closed,
   THE request SHALL answer `NOT_FOUND` "workflow execution already completed"
   (`consts/const.go:51`; `pauseactivity/api.go:37-39`; `resetactivity/api.go:37-39`;
   `unpauseactivity/api.go:78-80`; `updateactivityoptions/api.go:133-135 @ v1.32.0`).

### Requirement 10: Options update and pending-activity fields

**User Story:** As an operator, I want an options update and a workflow's pending
activity list to report what Temporal `1.32.0` reports.

An operator can replace a retry policy or edit individual fields. For example,
setting only the maximum interval to 1s fails if the activity retries after 10s
and allows three attempts.

#### Acceptance Criteria

1. WHEN the mask selects retry settings, THE workflow activity update SHALL apply
   the following checks.
   1. WHEN `UpdateActivityExecutionOptions` selects `retry_policy`, THE edge SHALL
      fill in defaults and validate the replacement before changing the activity.
      For example, an initial interval of 10s, maximum of 1s, coefficient of 2 and
      three attempts give `INVALID_ARGUMENT` "MaximumInterval cannot be less than
      InitialInterval on retry policy." (`chasm/lib/activity/validator.go:612-621`,
      `common/retrypolicy/retry_policy.go:76-140 @ v1.32.0`).
   2. WHEN `UpdateActivityExecutionOptions` selects individual retry fields, THE
      edge SHALL check each selected value before forwarding the request. For
      example, selecting a coefficient of 0 gives `INVALID_ARGUMENT` even if the
      activity allows only one attempt (`chasm/lib/activity/validator.go:622-641 @ v1.32.0`).
   3. WHEN `UpdateActivityOptions` selects `retry_policy` without a path beneath it,
      THE legacy API SHALL accept a supplied replacement without defaulting or
      validating it. For example, the same 10s initial interval, 1s maximum,
      coefficient of 2 and three attempts succeed (`service/frontend/workflow_handler.go:7118-7154`,
      `common/activityoptions/merge.go:77-82`, `service/history/api/updateactivityoptions/api.go:204-212`,
      `common/util/proto.go:50-65 @ v1.32.0`).
   4. WHEN either API selects a path beneath `retry_policy`, THE kernel SHALL
      validate each merged policy in the same transition and reject the whole
      update with the validator's `INVALID_ARGUMENT` if any fails. For example,
      setting only `retry_policy.maximum_interval` to 1s on two activities with
      initial intervals of 1s and 10s and three attempts changes neither activity
      (`service/history/api/updateactivityoptions/api.go:157-168,204-212`,
      `common/util/proto.go:50-65`, `service/history/api/update_workflow_util.go:70-74,112-114 @ v1.32.0`).
2. WHEN a workflow's pending activity is scheduled, has a retry policy, and is paused,
   THE `PendingActivityInfo` SHALL leave `next_attempt_schedule_time` and
   `current_retry_interval` unset (`service/history/workflow/activity.go:117-134 @
   v1.32.0`).
3. WHEN it is scheduled, has a retry policy, is not paused and waits for its retry,
   THE `current_retry_interval` SHALL be `next_attempt_schedule_time` minus
   `last_attempt_complete_time` (`activity.go:123-127`).

### Requirement 11: The paused status

**User Story:** As an SDK user, I want `ACTIVITY_EXECUTION_STATUS_PAUSED` understood on
the wire, even though a standalone activity cannot be paused by default.

Example: `ListActivityExecutions` with `ExecutionStatus = 'Paused'` answers an empty
page, not an error.

#### Acceptance Criteria

1. THE edge SHALL map the visibility status keyword `Paused` to
   `ACTIVITY_EXECUTION_STATUS_PAUSED` (value 7, `enums/v1/activity.proto:56` in API
   `v1.63.5`; `chasm/lib/activity/activity.go:1753-1777 @ v1.32.0`).
2. A query filtering on `ExecutionStatus = 'Paused'` SHALL be accepted.
3. A Standalone_Activity SHALL never report the paused status, because the only way
   into it, the Standalone_Path pause, is refused (Requirement 5;
   `enums/v1/activity.proto:54-55`).

### Requirement 12: Standalone-activity batch operations refused

**User Story:** As an operator, I want batch cancel, terminate and delete of standalone
activities refused exactly as Temporal `1.32.0` refuses them by default.

Example: `StartBatchOperation{terminate_activities_operation: {}, visibility_query:
"ActivityType = 't'"}` answers `INVALID_ARGUMENT` "The operation type
*workflowservice.StartBatchOperationRequest_TerminateActivitiesOperation is not
supported for this namespace".

#### Acceptance Criteria

1. WHEN `StartBatchOperation` carries `cancel_activities_operation`,
   `terminate_activities_operation` or `delete_activities_operation`, THE request
   SHALL answer `INVALID_ARGUMENT` "The operation type
   *workflowservice.StartBatchOperationRequest_<Field> is not supported for this
   namespace", where `<Field>` is `CancelActivitiesOperation`,
   `TerminateActivitiesOperation` or `DeleteActivitiesOperation`
   (`service/frontend/workflow_handler.go:5750-5759 @ v1.32.0`).
2. THE refusal SHALL come before any other batch validation; `1.32.0` checks only
   `frontend.enableBatcher`, default `true`, ahead of it
   (`workflow_handler.go:5745-5761`; `common/dynamicconfig/constants.go:1130-1132 @
   v1.32.0`).
3. THE refusal SHALL hold whatever the Standalone_Switch says.
4. THE Denominator row for `frontend.enableBatchOperationsForStandaloneActivities`
   SHALL name this spec as owner.

### Requirement 13: Work carried over from activity-executions-first-class

**User Story:** As a maintainer, I want the open tasks of the absorbed spec finished
here, so that one spec owns standalone activities.

#### Acceptance Criteria

1. THE current-run pointer and the execution node SHALL never disagree under
   concurrent starts of the same activity id, and a start or describe without a run id
   SHALL resolve to the most recent run across every reuse and conflict outcome.
2. `DeleteActivityExecution` of a missing activity, delete without a run id, and
   describe without a run id SHALL answer as `1.32.0` does
   (`tests/activity_standalone_test.go`, `TestDelete` and `TestDescribe` @ v1.32.0).
3. A worker response with a stale token, a stale attempt, a token for another
   component, or a token from another namespace SHALL answer as `1.32.0` does
   (`TestComplete`, `TestFail`, `TestRequestCancel` and `TestHeartbeat` token leaves
   @ v1.32.0).
4. THE `activity-executions-first-class` tasks file SHALL record that its open tasks
   moved to this spec.

### Requirement 14: Corpus, registry and Ledger

**User Story:** As the integration seat, I want every activity suite either clean or
classified with a cited reason.

#### Acceptance Criteria

1. THE fork's skip registry SHALL skip by name each corpus test that needs
   `history.enableStandaloneActivityOperatorCommands`,
   `frontend.enableBatchOperationsForStandaloneActivities` or `activity.enableCallbacks`
   turned on to pass, citing the setting's default at `v1.32.0`, and no other test.
2. The tests that assert the default refusals SHALL pass:
   `TestBatchOperationsForStandaloneActivitiesDisabled`
   (`tests/activity_api_batch_terminate_test.go:319-366 @ v1.32.0`) and the
   standalone suite's `TestCallbacksDisabled` (`tests/activity_standalone_test.go`
   @ v1.32.0).
3. THE suites listed in the Introduction SHALL each be clean or classified, three
   runs in a row, and the Ledger rows and `docs/readiness/functional-test-order.md`
   SHALL record the counts.
4. `TestActivityApiRulesClientTestSuite`, `TestActivityTestSuite` and
   `TestActivityClientTestSuite` SHALL stay clean.
5. `TestActivityAPIBatchSecurityTestSuite/TestScheduleActivityOnPerNSTQ_Blocked`
   SHALL be recorded against the separate reserved-queue change, not against this
   spec.

### Requirement 15: Describe and outcome fidelity

**User Story:** As an SDK user, I want `DescribeActivityExecution` and
`PollActivityExecution` to return the fields Temporal `1.32.0` returns, no more and no
less.

Example: a describe without `include_heartbeat_details` returns no heartbeat details,
even when the activity has heartbeated; after an activity is started by a Go SDK worker,
describe shows `sdk_name = "temporal-go"`; an activity that ran out of attempts reports
`outcome.retry_state = RETRY_STATE_MAXIMUM_ATTEMPTS_REACHED`
(`tests/activity_standalone_test.go:3411, 3871 @ v1.32.0`).

#### Acceptance Criteria

1. THE describe SHALL return `info.heartbeat_details` only WHEN
   `include_heartbeat_details` is true, and `info.last_failure` only WHEN
   `include_last_failure` is true (`chasm/lib/activity/activity.go:1879-1884 @
   v1.32.0`).
2. WHEN an attempt starts, THE activity SHALL record the client-name and
   client-version request headers of the worker's call, and describe SHALL return them
   as `sdk_name` and `sdk_version`, empty when the headers are absent
   (`statemachine.go:150-151`; `activity.go:1860-1861`).
3. WHEN an activity closes with a failure, THE outcome SHALL carry the retry state the
   activity recorded when it closed (`activity.go:2002-2007`), in describe and in poll.
4. WHEN a start-to-close or heartbeat timeout ends an attempt, THE attempt's failure
   SHALL be a timeout failure of that type with the message "activity StartToClose
   timeout" or "activity Heartbeat timeout". WHEN a retry follows, it SHALL carry
   nothing more (`chasm/lib/activity/activity_tasks.go:195-220, 278-302`;
   `activity.go:1436-1453, 1677-1697 @ v1.32.0`). WHEN no retry follows, it SHALL also
   carry the last heartbeat's details and, as its cause, the failure of the attempt
   before it (`statemachine.go:418-427`). Describe returns the attempt's failure as
   `last_failure`; WHEN no retry follows, poll and describe return it as the outcome
   failure too, unless criterion 5 applies (`activity.go:2011-2022`).
   - Example: maximum attempts 1 and heartbeat timeout 1s; the worker heartbeats with
     details `"progress before timeout"`, then stops → the outcome failure has timeout
     type `HEARTBEAT` and those details as `last_heartbeat_details`
     (`tests/activity_standalone_test.go:5835-5893 @ v1.32.0`).
   - Example: attempt 1 fails with an application failure; attempt 2 heartbeats, then
     hits its heartbeat timeout, and a retry fits → describe with
     `include_last_failure` returns a `HEARTBEAT` timeout failure with no heartbeat
     details and no cause, and the activity has no outcome.
5. WHEN that timeout leaves no retry because the next attempt cannot start before the
   schedule-to-close deadline (retry state `RETRY_STATE_TIMEOUT`), THE outcome failure
   SHALL instead be a `SCHEDULE_TO_CLOSE` timeout failure with the message "Not enough
   time to schedule next retry before activity ScheduleToClose timeout, giving up
   retrying", the last heartbeat's details and the same cause; the attempt's failure
   stays as criterion 4 says (`statemachine.go:435-447`; `common/util.go:97 @
   v1.32.0`).
   - Example: `schedule_to_close_timeout = 10s`, `heartbeat_timeout = 1s`, retry
     initial interval 30s and maximum attempts 2; a worker takes the task and never
     heartbeats → poll's outcome failure has timeout type `SCHEDULE_TO_CLOSE` and that
     message, and describe with `include_last_failure` returns a `HEARTBEAT` timeout
     failure (`tests/activity_standalone_test.go:5788-5833 @ v1.32.0`).
6. WHEN a schedule-to-start or schedule-to-close timeout closes the activity, THE
   outcome failure SHALL be a timeout failure of that type with the message "activity
   ScheduleToStart timeout" or "activity ScheduleToClose timeout", carrying the last
   heartbeat's details and the last attempt's failure as its cause, and the attempt's
   failure SHALL stay as it was: describe's `last_failure` is the last attempt's
   failure, or absent when no attempt failed (`statemachine.go:409-417`;
   `activity.go:1325-1351, 1882-1884`; `common/util.go:95 @ v1.32.0`).
7. WHEN a worker reports a failure that passes admission, THE standalone activity
   SHALL decide whether the outer failure permits a retry by the rules below.
   A permitted retry still needs time and attempts left in the policy
   (`chasm/lib/activity/activity.go:626-643,1430-1441` and
   `common/retrypolicy/retry_policy.go:21-63 @ v1.32.0`). The token RPC requires
   application failure information for a supplied failure. The by-ID RPC accepts
   other kinds (`service/frontend/workflow_handler.go:1847-1853,1924-1958,2028-2033
   @ v1.32.0`).
   - A missing failure permits a retry. With maximum attempts 3, an empty failure
     response on attempt one schedules attempt two. With maximum attempts 1, both
     the last failure and the outcome carry "activity task failed without failure
     details" and the retry state is `MAXIMUM_ATTEMPTS_REACHED`
     (`chasm/lib/activity/statemachine.go:250-267 @ v1.32.0`).
   - A terminated or canceled failure ends retries. For example, either one ends
     attempt one even with two attempts left.
   - A start-to-close or heartbeat timeout permits a retry unless the policy lists
     `TemporalTimeout:StartToClose` or `TemporalTimeout:Heartbeat` respectively.
     For example, excluding only the latter still permits a start-to-close retry.
     Every other timeout ends retries, including schedule-to-start,
     schedule-to-close and an unspecified timeout.
   - A server failure permits a retry unless marked `non_retryable`. For example,
     an unmarked server failure on attempt one can schedule attempt two.
   - An application failure permits a retry unless marked `non_retryable` or its
     exact type is excluded. For example, excluding `Quota` stops `Quota` and
     permits `quota`. A permitted `next_retry_delay` overrides the interval.
   - All other failures permit a retry. For example, a message with no failure
     information and an activity failure wrapping a cancellation both permit one.
     Reset-workflow, child-workflow, Nexus operation and Nexus handler failures
     also permit a retry.
8. WHEN an attempt will retry, THE runtime SHALL keep failures up to and
   including 4 KiB unchanged. For a larger encoded failure it SHALL keep a
   server failure with the message `Failure exceeds size limit.` and
   `non_retryable` false. The original failure gets the full 4 KiB as its
   cause, following [the shared rule](../v132-lifecycle-fidelity/requirements.md#requirement-26-the-cause-of-an-oversized-failure-gets-the-full-limit).
   An attempt that closes the activity keeps its failure whole
   (`chasm/lib/activity/activity.go:1374-1378,1396-1410`,
   `common/dynamicconfig/constants.go:457-462` and `common/util.go:101 @ v1.32.0`).
   For example, when an application failure has an empty type and a 5 KiB
   ASCII message, a describe with `include_last_failure` during retry returns
   the server failure with 4,088 message bytes in its cause.
9. WHEN a caller describes a standalone execution, THE response SHALL report the
   execution's approximate persisted size in `info.state_size_bytes`, including
   after close (`chasm/lib/activity/activity.go:1820-1824,1870-1874`,
   `chasm/context.go:192-196` and
   `service/history/workflow/mutable_state_impl.go:2542-2548 @ v1.32.0`).
   - Example: a scheduled execution and its completed execution each report a
     positive size without requesting input or outcome.
10. WHEN a heartbeat is accepted, THE activity SHALL increment
    `info.total_heartbeat_count` once across all attempts, even with no details or
    heartbeat timeout. A failed response carrying `last_heartbeat_details` also
    counts once. Describe SHALL return the total independently of the details flag
    (`chasm/lib/activity/activity.go:629-635,1714-1736,1853-1854 @ v1.32.0`).
    - Example: a heartbeat on attempt one, details with its failure and a heartbeat
      by ID on attempt two give a count of three.
11. WHEN a worker polls a standalone attempt, THE `PollActivityTaskQueue` response
    SHALL include the activity's effective `retry_policy`, including defaults
    (`chasm/lib/activity/frontend.go:379-381,391-398,446`,
    `chasm/lib/activity/validator.go:108-110,138-148`,
    `common/retrypolicy/retry_policy.go:76-100`,
    `chasm/lib/activity/activity.go:213,331-338`,
    `service/matching/matching_engine.go:3438-3442` and
    `service/frontend/workflow_handler.go:1426-1429 @ v1.32.0`).
    - Example: with no policy on start, poll returns a one-second initial interval,
      a coefficient of 2, a 100-second maximum interval and maximum attempts 0
      (`common/dynamicconfig/constants.go:2655-2658 @ v1.32.0`).
    - Example: an initial interval of 190,000,000 seconds and no maximum. 100 times
      that overflows signed 64-bit nanoseconds and becomes 553,255,926.290448384
      seconds. The start accepts this as the maximum. So the activity never waits
      longer than that between two attempts, and describe and poll return it
      (`common/retrypolicy/retry_policy.go:89-95,114-122 @ v1.32.0`).
12. WHILE a `PollActivityExecution` waits for the outcome, or a
    `DescribeActivityExecution` with a token for the next state, THE Edge SHALL answer
    empty one second before the caller's deadline, and after 29 seconds at the latest.
    `1.32.0` sets the longest wait to 60 seconds (`activity.longPollTimeout`), and that
    takes no effect: its frontend passes the call on with a limit of 30 seconds, and
    the wait ends one second before that (`chasm/lib/activity/config.go:17-29`,
    `chasm/lib/activity/gen/activitypb/v1/service_client.pb.go:179`,
    `client/history/client.go:34`, `common/contextutil/deadline.go:32-38 @ v1.32.0`).
    WHILE standalone activities are disabled, THE Edge SHALL say so whatever the
    deadline is (`chasm/lib/activity/frontend.go:126-128,155-157 @ v1.32.0`).
    - Example: a caller with 10 seconds left gets the empty answer after 9 seconds.
      One with 60 seconds left, and one that names no deadline, get it after 29.
    - Example: a caller with one second left gets the empty answer at once, also when
      the activity has closed or doesn't exist.
13. THE caller's deadline SHALL count from the arrival of the call, and the wait SHALL
    run once. A change that is not what the call waits for SHALL NOT start it again,
    and a store that doesn't answer SHALL NOT prolong it
    (`chasm/lib/activity/handler.go:209-244,267-293 @ v1.32.0`).
    - Example: a poll arrives, a worker takes the task after 10 seconds and heartbeats
      after 20; the poll still answers empty after 29.
14. THE empty answer SHALL be a success with no field set, the run ID included
    (`chasm/lib/activity/handler.go:239-244,287-292 @ v1.32.0`).
15. WHEN the activity closes or changes on the node that holds the waiting call, THE
    call SHALL be answered at once. WHEN that happens on another node, THE call SHALL
    be answered within ten seconds, because it reads the activity that often. WHEN the
    store refuses such a read, THE call SHALL wait on. WHEN the store refuses the read
    that follows a commit on the call's own node, THE call SHALL return that error, as
    in `1.32.0` (`service/history/chasm_engine.go:736-742 @ v1.32.0`).
    - Example: the store refuses all reads from the fifth second of a wait on. If the
      activity doesn't change, the call still answers empty after 29 seconds.
16. WHEN a node begins to stop, THE node SHALL answer every such call empty at once.

### Requirement 16: Standalone start task-queue checks

**User Story:** As an SDK user, I want a standalone start with a bad task queue refused
with the message and in the order Temporal `1.32.0` uses, so that client code matching
the message keeps working and a request with two faults names the same one.

A standalone start checks its task queue right after the start delay and before any
other field of the request. The name may be at most 1000 bytes, `1.32.0`'s default ID
length limit (`limit.maxIDLength`, `common/dynamicconfig/constants.go:494-499 @
v1.32.0`). Every refusal is `INVALID_ARGUMENT`, and no activity is created.

| `task_queue` sent | Answer |
|---|---|
| absent | "taskQueue is not set" |
| `{name: ""}` | "missing task queue name" |
| `{name: "  "}` | accepted: a name of spaces is not empty |
| `{name: <1001 bytes>}` | "taskQueue length exceeds limit" |
| `{name: "/_sys/orders"}` | "task queue name cannot start with reserved prefix /_sys/" |
| `{name: "orders", kind: STICKY, normal_name: <1001 bytes>}` | "taskQueue length exceeds limit" |
| `{name: "temporal-sys-per-ns-tq"}` | "cannot use internal per-namespace task queue:temporal-sys-per-ns-tq" |
| `{name: "temporal-sys-per-ns-" + 990 × "x"}` (1010 bytes) | "taskQueue length exceeds limit", not the reserved-queue refusal |
| `{name: ""}` with a 1001-byte `request_id` | "missing task queue name": the queue is checked before the request id |
| `{name: ""}` with an empty `activity_id` | "missing task queue name": the queue is checked before the activity id |

#### Acceptance Criteria

1. THE standalone start SHALL make its checks in this order and answer the first that
   fails: the Standalone_Switch, the namespace lookup, the start delay (Requirement
   3.1), the task-queue checks of criteria 2 to 7 in their order, and only then the
   activity id and type, the retry policy, the priority, the timeouts (Requirement
   4.1), the request
   id and identity lengths, the ID reuse and conflict policies, the input size, the
   user metadata (Requirement 4.3), the search attributes and the callbacks
   (Requirement 4.5) (`chasm/lib/activity/frontend.go:97-108, 383-419`;
   `chasm/lib/activity/validator.go:28-50, 92-130, 367-415 @ v1.32.0`).
2. WHEN `task_queue` is absent, THE start SHALL answer "taskQueue is not set"
   (`common/tqid/task_queue_validator.go:93-95 @ v1.32.0`).
3. WHEN `task_queue.name` is empty, THE start SHALL answer "missing task queue name";
   a standalone start has no default queue to fall back on
   (`task_queue_validator.go:99-104`; `chasm/lib/activity/validator.go:39`). A name
   that is not empty SHALL pass this check whatever characters it holds.
4. WHEN `task_queue.name` is longer than 1000 bytes, THE start SHALL answer "taskQueue
   length exceeds limit" (`task_queue_validator.go:106-108, 140-142`). The limit SHALL
   be the ID length limit the standalone start already uses for its other ids, and the
   length SHALL be counted in bytes.
5. WHEN `task_queue.name` begins `/_sys/`, THE start SHALL answer "task queue name
   cannot start with reserved prefix /_sys/" (`task_queue_validator.go:144-146`).
6. WHEN `task_queue.kind` is `TASK_QUEUE_KIND_STICKY` and `task_queue.normal_name` is
   not empty, THE start SHALL check `normal_name` against criterion 4's limit and
   answer "taskQueue length exceeds limit" when it is longer; the normal name SHALL NOT
   be checked for the `/_sys/` prefix (`task_queue_validator.go:110-118`).
7. WHEN `task_queue.name` names a queue reserved for a per-namespace system worker, THE
   start SHALL answer "cannot use internal per-namespace task queue:<name>"
   (`NormalizeAndValidateUserDefined`, `task_queue_validator.go:74-85`;
   `common/primitives/task_queues.go:45-72 @ v1.32.0`). This check SHALL run after
   criteria 2 to 6, so a reserved name longer than 1000 bytes answers criterion 4's
   message. The refusal itself and its text are stated by
   `.kiro/specs/v132-lifecycle-fidelity/` (reserved per-namespace task queues on the
   activity surfaces); this criterion fixes its place in the order.
8. THE task-queue checks and their texts SHALL be the same as those a client's
   `StartWorkflowExecution` makes on its task queue, because `1.32.0` judges both with
   `NormalizeAndValidateUserDefined` and no parent queue
   (`service/frontend/workflow_handler.go:645 @ v1.32.0`).

### Requirement 17: Links on a standalone activity

**User Story:** As a caller, I want the link to the execution I started or reused
and the links contributed by each request, so I can trace related work.

#### Acceptance Criteria

1. WHEN a start succeeds, THE response SHALL include a `Link.Activity` with the
   request namespace, the activity id and the returned run id
   (`chasm/lib/activity/handler.go:166-178 @ v1.32.0`).
   - Example: starting `ship` in `orders` with `USE_EXISTING` returns the existing
     run's link even when `started` is false.
2. WHEN a start supplies links, THE server SHALL validate the request count, encoded
   size per link and variant fields after callbacks and before conflict options.
   A new execution SHALL keep the accepted links under the request id. Describe
   SHALL return all attached links in `info.links`
   (`chasm/lib/activity/frontend.go:417-432`, `chasm/lib/activity/link_validator.go:33-35`,
   `common/links/validator.go:14-65`, `chasm/lib/activity/handler.go:96-102` and
   `chasm/lib/activity/activity.go:1853 @ v1.32.0`).
   - Example: two valid workflow event links appear on describe. An activity link
     without a run id gives `INVALID_ARGUMENT` "activity link must not have an empty run ID field".
3. WHEN a start uses an existing run, THE server SHALL add its links only with
   `on_conflict_options.attach_links`. It SHALL keep each request's full list,
   including duplicates, once per request id. A repeat of an attached request
   succeeds even after close. A new attachment after close gives
   `FAILED_PRECONDITION` "cannot attach links to a closed activity"
   (`chasm/lib/activity/handler.go:133-164`, `chasm/lib/activity/activity.go:498-522`,
   `chasm/context.go:163-169,272-275` and `chasm/tree.go:1478-1515 @ v1.32.0`).
   - Example: one request adds `[L]` and another attaches `[L, L]`. Describe returns
     three copies even if the second request is repeated. Order across requests
     is unspecified.
4. WHEN creation or attachment would exceed the execution's link limit, THE server
   SHALL refuse it with `FAILED_PRECONDITION` and leave the execution unchanged.
   The default is 2,000 links, counting duplicates
   (`chasm/lib/activity/config.go:91-96`, `common/dynamicconfig/constants.go:1115-1119`,
   `chasm/lib/activity/activity.go:516-522` and
   `chasm/lib/activity/link_validator.go:39-49 @ v1.32.0`).
   - Example: with `chasm.maxLinksPerComponent = 2`, creating an activity with
     three links returns "cannot attach more than 2 links to an activity (0 links already attached)".

### Requirement 18: Standalone worker replies by ID, cancellation, termination and deletion

**User Story:** As a worker, I want a reply addressed by activity id to apply to the
current attempt and a stale worker token to remain fenced. As a client, I want to
repeat a cancel or terminate call whose answer I lost, and to learn whether the
activity did what I asked.

#### Acceptance Criteria

1. WHEN a worker completes, fails, cancels or heartbeats a standalone activity by
   ID, THE server SHALL use attempt zero to address the current attempt. It SHALL
   still check the component namespace and any applicable stamp. A numbered worker
   token must match the current attempt
   (`service/frontend/workflow_handler.go:1549,1747,1958,2162` and
   `chasm/lib/activity/activity.go:76,2040-2076 @ v1.32.0`).
   - Example: after attempt two starts, heartbeat by ID succeeds. A heartbeat with
     the attempt-one token gets `NOT_FOUND`.
2. WHEN a standalone activity is scheduled and no worker has started it, THE server
   SHALL accept completion by ID, record the start and completion at the time of
   completion and return the supplied result (`chasm/lib/activity/activity.go:586-605`
   and `chasm/lib/activity/statemachine.go:192-225 @ v1.32.0`).
   WHEN no attempt is in progress, THE server SHALL return `NOT_FOUND`
   "activity not found for ID: <id>" for a failure, cancellation or heartbeat by
   ID or for any reply using a numbered worker token. Both references carry the
   activity ID, so CHASM names the activity in the public error
   (`chasm/lib/activity/activity.go:153-163,590-592,617-619,670-672,1714-1717,2046-2051`,
   `service/history/handler.go:276-288,403-417,454-468,505-519` and
   `service/history/chasm_engine.go:520-528,1335-1355 @ v1.32.0`).
   - Example: complete by ID with result `ready` before the first pickup. Poll
     returns `ready` and the worker cannot pick up the closed execution.
3. WHEN a worker reports cancellation for a started attempt without a cancellation
   request, THE server SHALL answer `INVALID_ARGUMENT` "unable to mark activity as
   canceled without activity being request canceled first" by token and by ID
   (`chasm/lib/activity/activity.go:666-675`,
   `chasm/lib/activity/statemachine.go:355-359` and
   `service/history/consts/const.go:49 @ v1.32.0`).
   - Example: a worker polls and immediately reports cancellation. The attempt
     remains started and can still complete.
4. WHEN `RequestCancelActivityExecution` or `TerminateActivityExecution` carries no
   `request_id`, THE server SHALL make a new one for that call and keep it with the
   activity. Two calls without an ID are therefore two requests
   (`chasm/lib/activity/validator.go:450,685,812-821 @ v1.32.0`). Both calls SHALL
   check the activity ID, the request ID, the identity, the run ID and the reason, in
   this order (`validator.go:434-479,669-714 @ v1.32.0`).
   - Example: two cancel calls without an ID reach a running activity. The second
     gets "cancellation already requested with request ID <the first call's ID>".
5. WHEN a cancel request arrives, THE server SHALL give the first answer that fits
   (`chasm/lib/activity/activity.go:954-967 @ v1.32.0`):
   1. The activity has recorded a cancel request with this ID: success, and nothing
      changes. This holds after the activity has closed, in any status.
   2. The activity is closed: `FAILED_PRECONDITION` "activity is in terminal state
      <status>". The status is one of `Completed`, `Failed`, `Canceled`, `Terminated`
      and `TimedOut` (`activity_state.pb.go:121-153 @ v1.32.0`).
   3. The activity has recorded a cancel request with another ID:
      `FAILED_PRECONDITION` "cancellation already requested with request ID <id>".
   4. Otherwise the activity records the request and its ID.
   - Example: a client cancels `ship` with ID `a`, the worker acknowledges, and the
     client repeats the call because it lost the answer. ID `a` succeeds. ID `b` gets
     "activity is in terminal state Canceled".
6. WHEN no worker holds the activity at a cancel request, THE activity SHALL close as
   canceled in the same transition, with one detail: the request's reason as a JSON
   string, in a payload with encoding `json/plain`. An empty reason gives `""`.
   Describe, Poll, the completion that a waiting Nexus operation gets and the outcome
   that a component gets SHALL carry this detail
   (`chasm/lib/activity/activity.go:979-997`, `chasm/lib/activity/statemachine.go:355-383`,
   `common/payload/payload.go:20-24 @ v1.32.0`).
   - Example: a client cancels `ship` before a worker takes it, with the reason
     `wrong order`. The outcome is "Activity canceled" with the detail
     `"wrong order"`.
7. WHEN a terminate request arrives at a terminated activity, THE server SHALL answer
   success for the ID that terminated it, and otherwise `FAILED_PRECONDITION`
   "already terminated with request ID <id>". WHEN the activity is closed in another
   way, THE answer SHALL be `FAILED_PRECONDITION` "invalid transition from <status>"
   (`chasm/lib/activity/activity.go:694-720`, `chasm/statemachine.go:14,71 @ v1.32.0`).
   - Example: terminating a completed activity gets "invalid transition from
     Completed", and the result stays.
8. WHEN an activity closes while a cancel or terminate request is being decided, THE
   request SHALL get the answer for the closed activity.
9. WHERE Tokeira `0.9.1` stored a cancel request and stopped before it closed the
   activity, no worker can take the activity any more. WHEN the same request is
   repeated, THE server SHALL close the activity as criterion 6 says. `0.9.1` also
   stored cancel requests without an ID. While such an activity isn't closed, THE
   server SHALL take any cancel request for a repeat of the stored one. An activity
   that `0.9.1` canceled without a worker SHALL keep its outcome without a detail.
10. WHEN `DeleteActivityExecution` names an activity that is not closed, THE server
    SHALL terminate it before it deletes it, with the reason "Delete activity
    execution", no identity and no request ID, and count one termination
    (`chasm/lib/activity/handler.go:296-317`,
    `service/history/chasm_engine.go:583-624`,
    `chasm/lib/activity/statemachine.go:296-319 @ v1.32.0`). THE server SHALL give the
    completion callbacks of the activity that are being sent on the same server up to
    one second to read its outcome, and then delete it without waiting for a receiver.
    A callback that has read the outcome goes out once, and its result is not kept. A
    callback that has not is lost with the activity: its address is busy or stopped, its
    next attempt is due later, or another server closed the activity a moment ago
    (`chasm/lib/callback/tasks.go:118-150`,
    `service/history/transfer_queue_task_executor_base.go:213-289 @ v1.32.0`).
    - Example: a caller polls `ship` for its outcome and an operator deletes `ship`.
      The caller gets a terminated failure with the message "Delete activity
      execution", or `NOT_FOUND` if it reads `ship` too late. A Nexus operation that
      waits for `ship` gets the same failure.
11. WHEN an activity is deleted while a call waits for it to change on the same
    server, THE call SHALL end at once: with the outcome if it reads the activity
    before it is gone, and otherwise with `NOT_FOUND`
    (`service/history/chasm_engine.go:707-746 @ v1.32.0`). A call that waits on
    another server gets an answer without an outcome at its deadline, and `NOT_FOUND`
    when it is repeated.

### Requirement 19: Standalone activity metrics

**User Story:** As an operator, I want standalone activity counters and latencies
to describe the attempts workers actually run.

#### Acceptance Criteria

1. WHEN an attempt starts, THE server SHALL record one `task_schedule_to_start_latency`
   sample from that attempt's dispatch time. Its history tags include the namespace,
   `RecordActivityTaskStarted` operation, activity task type, `__normal__` partition
   and task queue name. With task queue breakdown disabled the queue is `__omitted__`
   (`chasm/lib/activity/activity.go:291-317,362-380`, `common/metrics/metric_defs.go:377,937`,
   `common/metrics/task_queues.go:7-39,64-79`, `common/tqid/task_queue_id.go:406-410`
   and `common/dynamicconfig/constants.go:1361-1364 @ v1.32.0`).
   - Example: an initial pickup and a retry give two samples. Neither start delay
     nor backoff counts as queue wait.
2. WHEN the activity accepts a heartbeat or receives heartbeat details with a
   failure, THE server SHALL increment `activity_heartbeat_count` under
   `RecordActivityTaskHeartbeat` with `has_details` set from the encoded size.
   A positive size also increments `activity_payload_size` by that many bytes
   (`chasm/lib/activity/activity.go:629-635,1714-1736,2080-2082,2123-2138` and
   `common/metrics/metric_defs.go:340,977-978 @ v1.32.0`).
   - Example: a heartbeat with no details adds one with `has_details=false`
     and no payload bytes.
3. WHEN an activity times out, THE server SHALL increment `activity_task_timeout`
   with the fired `timeout_type`. Only a terminal timeout also increments
   `activity_timeout` and records schedule-to-close latency
   (`chasm/lib/activity/activity_tasks.go:205-220,293-302`,
   `chasm/lib/activity/statemachine.go:402-409,435-449`,
   `chasm/lib/activity/activity.go:2107-2110,2211-2220` and
   `common/metrics/metric_defs.go:971,976 @ v1.32.0`).
   - Example: a start-to-close timeout followed by a retry and a second such
     timeout that closes the execution give two task timeouts and one terminal
     timeout tagged `StartToClose`.
4. WHEN a standalone activity is terminated, THE server SHALL increment
   `activity_terminate` once without a completion latency sample. Termination and
   timeout metrics carry the activity tags, including the namespace, activity type,
   workflow type `__temporal_standalone_activity__` and unspecified versioning behavior
   (`chasm/lib/activity/activity.go:71,711-719,2085-2104,2182-2188`,
   `chasm/lib/activity/statemachine.go:315`, `common/metrics/activity.go:9-29` and
   `common/metrics/metric_defs.go:351,970 @ v1.32.0`).
   - Example: terminating a started `ship` activity records one termination under
     `ActivityTerminated` for activity type `ship`.
5. WHEN the conformance fork captures these metrics, THE metrics bridge SHALL
   map Tokeira's counters and timer samples to the names and tags above, preserving
   counter values and timer sample counts
   (`tests/activity_metrics_parity_test.go:72-95,313-320 @ v1.32.0`).
   The fork change is separate from server emission.
   - Example: two real pickups appear as two samples in the capture for
     `TestActivityParityTestSuite/TestScheduleToStartMetric`.

### Requirement 20: Completion callbacks go out beside the commits

**User Story:** As an operator, I want no call, timeout or start of a server to wait
for a receiver that doesn't answer, and one such receiver to hold up no callback to
another address.

#### Acceptance Criteria

1. WHEN a completion callback of a standalone activity is due, THE server SHALL send
   it in the background. No call, timeout, start of a server or takeover of a shard
   SHALL wait for a receiver
   (`service/history/outbound_queue_factory.go:85-160 @ v1.32.0`).
   - Example: a server starts with 1,000 pending callbacks to an address that never
     answers. It serves as soon as it has read them, before one attempt is over, and an
     activity whose timeout is due meanwhile times out on time.
2. WHEN a change to an activity is committed, THE server SHALL wake the calls that
   wait for it on the same server before it does anything else for that change that
   can take long.
3. THE server SHALL make at most 100 attempts at once to one address in one namespace
   (`common/dynamicconfig/constants.go:2368-2372 @ v1.32.0`), at most 250 in one
   namespace and at most 500 in all. It SHALL hold at most 1,024, 2,048 and 4,096
   callbacks in memory for the same three. The rest stay in the store until there is
   room.
   - Example: one address takes 100 callbacks and answers none. A callback to another
     address goes out at once.
4. WHEN six attempts in a row to one address in one namespace have failed, THE server
   SHALL send nothing more to it for a minute, and then one callback. WHEN that one is
   answered, THE others SHALL follow. A callback that waited for this has used up no
   attempt (`common/circuitbreaker/circuitbreaker.go:54-70`,
   `chasm/lib/callback/invocable_outbound.go:31-36 @ v1.32.0`).
5. WHEN a receiver doesn't answer, THE attempt SHALL end after 10 seconds, or after 11
   seconds within an embedded engine, and count as failed
   (`chasm/lib/callback/config.go:23-27 @ v1.32.0`).
6. WHEN a server stops, THE server SHALL begin no more attempts, give up those that
   wait for an answer, and record those that have one. A callback without a recorded
   outcome SHALL go out again from the server that has the store next. A receiver can
   therefore get a callback twice, with the same token.

### Requirement 21: An activity's ID is free once the activity has closed

**User Story:** As a caller, I want to start an activity with the ID of one that has
closed, whatever its callbacks still do.

#### Acceptance Criteria

1. WHEN `StartActivityExecution` names an ID whose latest run has closed, THE server
   SHALL decide at once by the reuse policy and that run's outcome, whatever its
   callbacks do. The conflict policy SHALL count only while the latest run is open
   (`chasm/lib/activity/activity.go:166-178`,
   `service/history/chasm_engine.go:1005-1009 @ v1.32.0`).
   - Example: `ship` is terminated, and its callback waits for a receiver that doesn't
     answer. A start of `ship` with the default policies gives a new run. So does one
     with `USE_EXISTING`, and callbacks that come with it belong to the new run. With
     `REJECT_DUPLICATE` the caller gets `ActivityExecutionAlreadyStarted`.
2. WHEN a new run takes an ID, THE server SHALL go on sending the callbacks of the
   earlier runs as before, also after a restart and from another server. WHEN a run is
   deleted, THE callbacks of the other runs SHALL stay.
   - Example: `ship` is started and completed five times within a second, while the
     receiver is down. Then the fifth run is deleted. The receiver comes back and gets
     the callbacks of the other four.
3. WHERE a component of the server started the activity, its ID SHALL stay taken until
   the component has recorded the outcome. The component recognizes the activity that
   it started by the latest run of the ID. No receiver outside the server is asked.
   `1.32.0` makes no such difference.
