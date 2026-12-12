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
schedule-activity timeout refusal. It adds four fields
to the standalone activity's stored state (`start_delay_nanos`, the worker's SDK name
and version, and the closing retry state), keeps the pause request id in a new
state-extension section of the run's stored state, and changes no storage schema.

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
- **Standalone-activity batch operations answer a missing-field error**
  (`crates/tokeira-edge/src/translate/batch.rs:325-331`).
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

Only `activity.enableStandalone` is a Wired conformance key. The other four keys stay
unknown to the override store, so the bridge's set is refused and its cleanup does
nothing.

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

Example: an options update setting `retry_policy.maximum_interval` below the policy's
`initial_interval` is refused with the retry-policy validation error.

#### Acceptance Criteria

1. WHEN an options update's mask names `retry_policy` or a path under it, THE merged
   retry policy SHALL be validated and a failure SHALL answer its `INVALID_ARGUMENT`
   (`service/history/api/updateactivityoptions/api.go:205-212 @ v1.32.0`).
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
