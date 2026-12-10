# Requirements Document

## Introduction

This spec completes field-level conformance for `StartWorkflowExecution` and `SignalWithStartWorkflowExecution`. Both RPCs are Partial. The fields currently documented in `crates/tokeira-edge/UNSUPPORTED_FIELDS.md` become implemented start semantics, except the server-internal continue-as-new fields that remain invalid for external callers.

## Glossary

- **Start attributes:** The upstream request fields that become `WorkflowExecutionStarted` history and initial run state.
- **Start field:** A Temporal start-request proto field that must either become durable workflow state/history or, for server-internal fields, be rejected as invalid external input.
- **Signal-with-start:** An RPC that either signals the current run or starts a new run with initial signal metadata.

## Target State

`Implemented`. All externally-authored start fields are translated, committed,
and exposed through history/describe behavior. Server-internal continue-as-new
fields remain `INVALID_ARGUMENT` for normal clients.

## Evidence From Current Code

- Proto messages inspected against the vendored v1.62.11 surface (`proto/upstream/temporal/api/workflowservice/v1/request_response.proto`): `StartWorkflowExecutionRequest` (29 fields) and `SignalWithStartWorkflowExecutionRequest` (26 fields — field numbers run to 27 but number 21 is `reserved`). Behaviour verified against Temporal server [tag `v1.31.0`](https://github.com/temporalio/temporal/tree/v1.31.0) per AGENTS.md §8.
- Current handlers: `start_workflow_execution`, `signal_with_start_workflow_execution`.
- Existing translation: `to_internal::start_request` and signal-with-start helpers.
- Unsupported-field entry: `StartWorkflowExecutionRequest` in `UNSUPPORTED_FIELDS.md` (currently missing the v1.62 additions `on_conflict_options`, `priority`, `eager_worker_deployment_options`, `time_skipping_config`; this spec re-anchors the accounting to the proto).
- Runtime/kernel: `StartRequest`, `SignalWithStartRequest`, `WorkflowExecutionStarted`.

## Start Field Policy

| Proto field | Current state | Target policy | Error if invalid | Persistence/history impact |
|---|---|---|---|---|
| `namespace`, `workflow_id`, `workflow_type`, `task_queue`, `input` | Supported | Preserve | `INVALID_ARGUMENT` with the v1.31.0 text of Requirement 6 | Start state/history |
| `workflow_id_reuse_policy` | Not supported | Map to kernel current-run conflict handling | `INVALID_ARGUMENT` for unknown enum | Current-run conflict handling |
| `workflow_id_conflict_policy` | Not supported | Map to kernel current-run conflict handling | `INVALID_ARGUMENT` for unknown enum | Current-run conflict handling |
| `request_eager_execution` | Supported | Preserve existing eager path | n/a | Runtime eager dispatch |
| `workflow_execution_timeout`, `workflow_run_timeout`, `workflow_task_timeout` | Supported | Validate signs and cap at 100 × 365 days (Requirement 5) | Field-specific INVALID_ARGUMENT | Capped start state/history and Describe |
| `retry_policy.initial_interval`, `retry_policy.maximum_interval` | Supported | Validate and cap when retries are enabled (Requirement 5) | Retry-policy-specific INVALID_ARGUMENT | Capped policy in state/history |
| `workflow_start_delay` | Not supported | Validate and cap; commit delayed-start state and durable first-WFT timer | `INVALID_ARGUMENT` for invalid duration | Delayed start state/timer |
| `completion_callbacks` | Not supported | Persist callback registrations with representable fields (callback spec/URL, trigger, registration time, state, attempt/failure data) and fire on terminal transition | validation errors for malformed callback targets | Callback state/effects; rendered by `DescribeWorkflowExecution.callbacks` |
| `user_metadata` | Not supported | Thread into start history and describe response | validation errors only | Start history/projection |
| `links` | Not supported | Thread into start history | validation errors only | Start history |
| `versioning_override` | Not supported | Persist routing override and apply to WFT dispatch | validation errors for unsupported enum values | Start state/dispatch routing |
| `on_conflict_options` | Not supported | Apply to the running workflow under `WORKFLOW_ID_CONFLICT_POLICY_USE_EXISTING`; nil/empty is a no-op, set adds a history event to the running workflow | validation errors only | Running-workflow history event |
| `priority` | Not supported | Persist on start and thread into `WorkflowExecutionInfo.priority` | validation errors only | Start state/history; describe/projection |
| `cron_schedule` | Server-managed | Register durable client-authored recurring-start policy | validation errors for invalid cron | Cron state/next-fire timer |
| `eager_worker_deployment_options` | Not supported | Empty until worker-deployment versioning exists | n/a | Owned by `worker-deployments`; relevant only when `request_eager_execution = true` |
| `time_skipping_config` | Not supported | Reject or ignore; test-server time-skipping is not a production feature | `INVALID_ARGUMENT` if a behavioural change is requested | None — out of scope, documented as unsupported |
| `continued_failure`, `last_completion_result` | Internal-only | Reject normal client values | `INVALID_ARGUMENT` | Continue-as-new/schedule internals |
| `control` (SignalWithStart, deprecated) | Deprecated | Ignore | n/a | None — deprecated upstream field |

## Requirements

### Requirement 1: Start Field Accounting

**User Story:** As an SDK client, I want Temporal start fields preserved and enforced, so that workflow start behavior matches SDK expectations.

#### Acceptance Criteria

1. WHEN `workflow_id_reuse_policy` or `workflow_id_conflict_policy` is supplied, THE Edge SHALL map it to kernel current-run conflict handling. For `StartWorkflowExecution`, an unset conflict policy SHALL default to `WORKFLOW_ID_CONFLICT_POLICY_FAIL` (SignalWithStart differs — see Requirement 2.5).
2. WHEN `request_eager_execution` is true, THE existing eager/sync-match path SHALL continue to request eager workflow task delivery.
3. WHEN `workflow_start_delay` is non-zero, THE runtime SHALL commit the workflow in a delayed-start state and SHALL NOT schedule the first workflow task until the durable delay timer fires.
4. WHEN `completion_callbacks` are supplied, THE kernel SHALL persist callback registrations with representable fields (callback spec/URL, trigger, registration time, state, attempt count, last-attempt failure) and THE runtime SHALL dispatch them exactly once after a terminal workflow transition.
5. WHEN `user_metadata` is supplied, THE Edge SHALL thread it into start history and describe/projection metadata.
6. WHEN `links` are supplied, THE Edge SHALL thread them into the start history event.
7. WHEN `versioning_override` is supplied, THE kernel SHALL persist it and THE runtime SHALL apply it to workflow task routing/dispatch decisions.
8. WHEN client-supplied `cron_schedule` is supplied, THE runtime SHALL register durable recurring-start state using the timer/schedule machinery.
9. WHEN `on_conflict_options` is supplied with `workflow_id_conflict_policy = WORKFLOW_ID_CONFLICT_POLICY_USE_EXISTING`, THE Edge SHALL apply the options to the running workflow; a nil or all-default `on_conflict_options` SHALL be a no-op, and a set value SHALL add a history event to the running workflow.
10. WHEN `priority` is supplied, THE kernel SHALL persist it and THE Edge SHALL thread it into `WorkflowExecutionInfo.priority` for describe/projection.
11. WHERE `eager_worker_deployment_options` is supplied, THE Edge SHALL leave worker-deployment routing default until `worker-deployments` lands; this field is owned by that feature and is only meaningful with `request_eager_execution = true`.
12. WHEN `time_skipping_config` requests a behavioural change, THE Edge SHALL return `INVALID_ARGUMENT`; time-skipping is a test-server feature and is not implemented.
13. THE Edge SHALL ignore the deprecated `control` field on `SignalWithStartWorkflowExecutionRequest`.
14. WHEN server-internal `continued_failure` or `last_completion_result` is supplied by a normal client start, THE Edge SHALL return `INVALID_ARGUMENT` unless the request is produced by an internal continue/schedule path.
15. WHEN a non-empty malformed field requires parsing, THE Edge SHALL return `INVALID_ARGUMENT`.

### Requirement 2: SignalWithStart Field Parity

**User Story:** As an SDK client using signal-with-start, I want the start portion to behave exactly like `StartWorkflowExecution`, so that the combined RPC does not drop start metadata.

#### Acceptance Criteria

1. WHEN `SignalWithStartWorkflowExecution` starts a new run, THE start attributes SHALL follow all criteria in Requirement 1, EXCEPT the conflict-policy default and validation in criterion 5 below.
2. WHEN it signals an existing run, THE signal attributes SHALL follow the `api-conformance-signal-headers` contract.
3. WHEN the start portion contains Temporal start fields, THE RPC SHALL apply the same translation, persistence, and validation behavior as `StartWorkflowExecution`, subject to criterion 5.
4. WHEN the signal portion is invalid, THE RPC SHALL fail before starting a new run.
5. WHEN `workflow_id_conflict_policy` is unset on `SignalWithStartWorkflowExecution`, THE Edge SHALL default it to `WORKFLOW_ID_CONFLICT_POLICY_USE_EXISTING` (not `FAIL`), and THE Edge SHALL reject `WORKFLOW_ID_CONFLICT_POLICY_FAIL` as `INVALID_ARGUMENT`, matching Temporal v1.31.0 where `FAIL` is an invalid option for this RPC.

### Requirement 3: History and State Fidelity

**User Story:** As an operator, I want accepted start fields to be durable in history/state, so that describe/history reads can reconstruct the original request.

#### Acceptance Criteria

1. WHEN a supported field is accepted, THE kernel transition SHALL persist it in deterministic state or history.
2. THE Edge SHALL NOT store start semantics in transient queues or projection-only state.
3. THE start response SHALL preserve run id and eager task response semantics already supported by the existing handler.
4. Delayed-start, cron, callback, and versioning override state SHALL survive process restart and continue from durable state.

### Requirement 4: Callback Describe Rendering

**User Story:** As an operator, I want registered completion callbacks to appear in `DescribeWorkflowExecution`, so that I can audit where a workflow will report its terminal outcome.

#### Acceptance Criteria

1. THE kernel `CompletionCallback` type SHALL carry representable fields sufficient to build a Temporal `CallbackInfo`: the callback spec (e.g. URL/header for an HTTP callback), trigger, registration time, state, attempt count, and last-attempt failure when present.
2. WHEN a run has one or more registered completion callbacks, `DescribeWorkflowExecution` SHALL emit one `CallbackInfo` per registered callback derived from durable callback state.
3. WHEN a run has no registered completion callbacks, `DescribeWorkflowExecution` SHALL emit an empty `callbacks` list and SHALL NOT fabricate placeholder entries.
4. THE callback describe rendering SHALL be derived from the same run snapshot used by the rest of the `DescribeWorkflowExecution` response, consistent with the `api-conformance-workflow-describe` single-snapshot contract.
5. Registered callback state SHALL survive process restart so describe reads remain consistent after reload.

### Requirement 5: Duration admission

**User Story:** As an operator, I want client and stored durations handled without overflow, so that validation and recovery remain reliable.

Ground truth: `common/primitives/timestamp/duration.go:67-88`, `common/retrypolicy/retry_policy.go:65-77`, `service/frontend/workflow_handler.go:808-818,3837-3843,6623-6672`, and `service/frontend/errors.go:24-26 @ v1.31.0`. The constant is 100 × 365 days, despite the stale 250-year comment. Other timeout normalization, task-timeout maxima and run-to-execution capping are unchanged.

#### Acceptance Criteria

1. WHEN a supplied duration has opposing nonzero seconds and nanos signs, THE Edge SHALL reject it with `duration has seconds and nanos with different signs` before testing negativity.
2. WHEN a supplied duration is negative, THE Edge SHALL reject it with `negative duration`.
3. WHEN an accepted duration exceeds 3,153,600,000 seconds, THE Edge SHALL record 3,153,600,000 seconds and zero nanos; WHEN a duration is absent, THE Edge SHALL treat it as zero for validation while retaining existing unset/default semantics.
4. WHEN StartWorkflowExecution or SignalWithStart supplies an invalid execution, run, task timeout or start delay, THE Edge SHALL return INVALID_ARGUMENT with `An invalid <Field>Seconds is set on request. cause: <error>`, where Field is WorkflowExecutionTimeout, WorkflowRunTimeout, WorkflowTaskTimeout or WorkflowStartDelay.
5. WHEN an ExecuteMultiOperation start is invalid, THE Edge SHALL preserve the same text in the existing per-operation failure and abort the sibling operation; WHEN a schedule action contains a start, THE Edge SHALL validate and cap its workflow timeouts before persisting the action.
6. WHEN a retry policy is validated and maximum_attempts is not one, THE Edge SHALL reject invalid InitialInterval or MaximumInterval using `invalid <Field> set on retry policy: <error>` and record accepted capped intervals. A start's retry policy is defaulted first and then validated in full, as Requirement 6.4 states, so an initial interval whose derived maximum (100 times the initial interval) overflows is refused as an invalid MaximumInterval.

### Requirement 6: Start request checks

**User Story:** As an SDK client, I want a malformed start refused with the error Temporal gives, so that my error handling sees the same first fault.

Ground truth: `service/frontend/workflow_handler.go:593-687, 2269-2360, 6594-6697`, `service/frontend/errors.go:9-63, 113`, `common/tqid/task_queue_validator.go:63-145`, `common/primitives/task_queues.go:30-45` and `common/dynamicconfig/constants.go:423-428 @ v1.31.0`. The ID length limit is 1,000 bytes; a length is a byte count and only a longer value is refused. Every refusal is a plain `INVALID_ARGUMENT`.

#### Acceptance Criteria

1. THE Edge SHALL check a `StartWorkflowExecution` request, and the start operation of `ExecuteMultiOperation`, in this order: the workflow ID; the retry policy; the start delay; the cron schedule; the workflow type; the task queue; the execution, run and task timeouts; the request ID; the reuse and conflict policies and the on-conflict options; the search attributes; then the priority, the completion callbacks and the links, followed by the input and memo size limits and then the versioning override (criterion 9), which v1.31.0's history service checks after them (`service/history/api/create_workflow_util.go:212-316`; `service/history/api/startworkflow/api.go:133-142 @ v1.31.0`). The first fault in that order is the one reported. The start operation of `ExecuteMultiOperation` makes the checks up to the links in this order; what follows them there is stated by `api-conformance-multi-operation` criterion 1.6.
2. THE Edge SHALL check a `SignalWithStartWorkflowExecution` request in this order: the cron schedule's syntax, `invalid CronSchedule.`; the workflow ID; the signal name; the workflow type; the task queue; the request ID; the timeouts; the retry policy; the start delay; the reuse and conflict policies; the `WORKFLOW_ID_CONFLICT_POLICY_FAIL` refusal; the search attributes; then the priority and the links (`service/frontend/workflow_handler.go:2345`; `chasm/lib/workflow/validator.go:148-221 @ v1.32.0`), followed by the start's input and memo size limits, the versioning override (criterion 9), its pinned version's presence in the task queue included, and then the signal input's size limit (`service/history/api/signalwithstartworkflow/api.go:67-76`; `service/history/api/signalwithstartworkflow/signal_with_start_workflow.go:106-115, 319-326 @ v1.32.0`).
3. THE Edge SHALL refuse a workflow ID over the limit, on Start, the start operation of `ExecuteMultiOperation` and signal-with-start, with `WorkflowId exceeds maximum allowed length (<length>/<limit>)`, the length in bytes; for example a 1,001-byte ID with the default limit answers `WorkflowId exceeds maximum allowed length (1001/1000)` (`chasm/lib/workflow/validator.go:51-61`; `service/frontend/workflow_handler.go:620 @ v1.32.0`). Signal-with-start SHALL word its own faults as v1.32.0's validator for it does: an empty signal name, `signal not set`; one over the limit, `signal name exceeds maximum allowed length (<length>/<limit>)`; an absent or empty workflow type, `workflow type not set`; one over the limit, `workflow type name exceeds maximum allowed length (<length>/<limit>)`; a request ID over the limit, `Request ID exceeds maximum allowed length (<length>/<limit>)` (`chasm/lib/workflow/validator.go:157-183 @ v1.32.0`). Start and Signal keep the texts that follow. THE Edge SHALL refuse with these texts: an empty workflow ID, `WorkflowId is not set on request.`; an absent or empty workflow type, `WorkflowType is not set on request.`; one over the limit, `WorkflowType length exceeds limit.`; an empty signal name, `SignalName is not set on request.`; one over the limit, `SignalName length exceeds limit.`; a request ID over the limit, `RequestId length exceeds limit.`; a cron schedule together with a start delay, a zero delay included, `CronSchedule and WorkflowStartDelay may not be used together.`; and `WORKFLOW_ID_CONFLICT_POLICY_FAIL` on signal-with-start, `Invalid WorkflowIDConflictPolicy: WORKFLOW_ID_CONFLICT_POLICY_FAIL is not supported for this operation.`; and on-conflict options that attach completion callbacks without attaching the request ID, `attaching request ID is required for attaching completion callbacks` (`service/frontend/errors.go:14-31`; `chasm/lib/workflow/validator.go:23, 29`; `service/frontend/workflow_handler.go:6534-6540 @ v1.32.0`)
4. WHEN a start carries a retry policy, THE Edge SHALL apply the v1.31.0 defaults to it and then validate it as it validates an activity's retry policy; an absent policy SHALL stay absent. History SHALL record the defaulted, capped policy.
5. THE Edge SHALL check a start's task queue in this order: absent, `taskQueue is not set`; an empty name, `missing task queue name`; a name over the limit, `taskQueue length exceeds limit`; a name starting `/_sys/`, `task queue name cannot start with reserved prefix /_sys/`; for a sticky queue with a non-empty normal name, that name's length only; then a queue reserved for a per-namespace system worker, `cannot use internal per-namespace task queue:<name>`. A queue is reserved when its name starts with `temporal-sys-per-ns-` or is exactly `temporal-sys-worker-controller-per-ns-tq` (`common/primitives/task_queues.go:14-17, 45-49 @ v1.32.0`); for example `temporal-sys-per-ns-tq` and `temporal-sys-per-ns-anything` are reserved, and `my-temporal-sys-per-ns-tq` is not. The same names are reserved for a schedule's start-workflow action (`service/frontend/workflow_handler.go:645, 3950 @ v1.32.0`). A continue-as-new or child workflow command that names a reserved queue, or inherits one, SHALL fail its workflow task unless the issuing run's own queue is reserved too, the cause being `BAD_CONTINUE_AS_NEW_ATTRIBUTES` or `BAD_START_CHILD_EXECUTION_ATTRIBUTES` and the message v1.32.0's: `error validating ContinueAsNewWorkflowExecutionCommand TaskQueue: cannot use internal per-namespace task queue:<name> (in parent component task queue: <run's queue>). WorkflowType=<type> TaskQueue=<queue as protobuf text>`, or `invalid TaskQueue on StartChildWorkflowExecutionCommand: cannot use internal per-namespace task queue:<name> (in parent component task queue: <run's queue>). WorkflowId=<id> WorkflowType=<type> Namespace=<namespace> TaskQueue=<queue as protobuf text>` (`common/primitives/task_queues.go:57-72`; `service/history/api/command_attr_validator.go:418-421, 543-546 @ v1.32.0`). For example a run on `temporal-sys-per-ns-tq` continues as new without naming a queue and its successor runs there, while a run on `orders` that names `temporal-sys-per-ns-tq` fails its task. An unspecified kind SHALL count as normal. Differences from v1.32.0 that remain: v1.32.0 also refuses a reserved queue on an activity schedule command, a standalone activity start, and workflow and standalone activity options updates (`service/history/api/command_attr_validator.go:117`; `service/history/api/updateactivityoptions/api.go:215, 241`; `chasm/lib/activity/validator.go:38, 65, 563 @ v1.32.0`), where Tokeira makes no such check.
6. THE Edge SHALL check a start's search attributes as `payload-admission-limits` criterion 2.3 states, once the namespace is admitted. A fault among the checks that follow the search attributes in criteria 1 and 2 SHALL be reported only after them.
7. THE namespace checks (authorization, the name's length, existence and state) SHALL run after the request checks that do not need the namespace, as they do today; v1.31.0 runs them first.
8. Tokeira's own refusals SHALL come after every v1.31.0 check of the request, the ID policies included, and SHALL apply only where the call is about to start a run, before anything is written. They are those of fields it does not serve (criteria 1.12 and 1.14), and that of malformed `eager_worker_deployment_options`, which v1.31.0 does not check on a start; on `SignalWithStartWorkflowExecution`, that of criterion 1.12. A run is about to be started when there is no workflow, when the latest run is closed and may be reused, and before `WORKFLOW_ID_CONFLICT_POLICY_TERMINATE_EXISTING` terminates and starts: the refusal SHALL then leave the running workflow as it is. A call that only uses an existing workflow SHALL NOT be refused over them and SHALL be answered as v1.31.0 answers it: on `StartWorkflowExecution`, a request ID the current run already records, `WORKFLOW_ID_CONFLICT_POLICY_USE_EXISTING` on a running workflow, and a conflict or reuse policy's rejection; on `SignalWithStartWorkflowExecution`, a running workflow that is signalled. v1.31.0's history service makes its own checks of a start (criteria 1 and 2) on every path of these two calls (`service/history/api/startworkflow/api.go:119-142, 182-189`; `service/history/api/signalwithstartworkflow/api.go:68-77 @ v1.31.0`). The start operation of `ExecuteMultiOperation` follows the same rule, as `api-conformance-multi-operation` criterion 1.6 states.
9. THE Edge SHALL check a versioning override as v1.31.0's `ValidateVersioningOverride` checks it (`common/worker_versioning/worker_versioning.go:514-530, 587-596, 626-725, 1103-1128 @ v1.31.0`), each fault an `INVALID_ARGUMENT` unless stated:
   - `auto_upgrade = true` is accepted.
   - A `pinned` message without a version: `must provide version if override is pinned.`; then one whose behavior is `PINNED_OVERRIDE_BEHAVIOR_UNSPECIFIED`: `must specify pinned override behavior if override is pinned.` Any other behavior value is accepted, and the version's names are not checked: an empty deployment name or build ID goes on to the task queue check.
   - Otherwise, `auto_upgrade = false` included, the deprecated fields are read. With `behavior` `VERSIONING_BEHAVIOR_PINNED`: a `deployment` with an empty `series_name`, `deployment name cannot be empty`; one whose `series_name` holds `.` or `:`, `deployment name cannot contain '.' or ':'`; one with an empty `build_id`, `deployment build ID cannot be empty`; with no `deployment`, a `pinned_version` that is not `<deployment_name>.<build_id>` with both parts non-empty, `invalid version string "<value>", expected format is "<deployment_name>.<build_id>"`, the value quoted as Go's `%q` quotes it; with neither, `must provide deployment (deprecated) or pinned version if behavior is 'PINNED'`. A `pinned_version` is split at its first `.`, or at its first `:` when it holds both and the `:` comes first; one that holds a `:` and no `.` is refused. With `behavior` `VERSIONING_BEHAVIOR_AUTO_UPGRADE`: a `deployment`, `only provide deployment if behavior is 'PINNED'`; a `pinned_version`, `only provide pinned version if behavior is 'PINNED'`. With `behavior` unspecified: `override behavior is required`. With any other value: `override behavior <number> not recognized`.
   - A pinned version, from the `pinned` message or from `pinned_version`, SHALL then be present in the workflow task queue: otherwise `FAILED_PRECONDITION`, `Pinned version '<deployment_name>:<build_id>' is not present in task queue '<task_queue>' of type 'Workflow'`. The deprecated `deployment` form is not checked against the task queue.
   - On a start, v1.31.0 stores the override converted to the oneof alone and reports what it stored (`common/worker_versioning/worker_versioning.go:1020-1055`; `service/history/historybuilder/event_factory.go:80`; `service/history/workflow/mutable_state_impl.go:2907-2911 @ v1.31.0`): the deprecated `behavior` `VERSIONING_BEHAVIOR_AUTO_UPGRADE` becomes `auto_upgrade = true`; the deprecated `behavior` `VERSIONING_BEHAVIOR_PINNED` becomes a `pinned` message with `PINNED_OVERRIDE_BEHAVIOR_PINNED`, its version taken from `pinned_version` or, without one, from `deployment`; a request that sets the oneof keeps it as sent, so a `pinned` message keeps its behavior value and `auto_upgrade = false` stays `auto_upgrade = false`, the deprecated fields beside it unread. An options change stores the oneof as sent, then, the oneof set or not, writes over it from the deprecated fields the request carries: from `VERSIONING_BEHAVIOR_AUTO_UPGRADE`, then from a `deployment`, then from a `pinned_version`, so the last of these present wins (`service/history/workflow/mutable_state_impl.go:5491-5536 @ v1.31.0`). Tokeira stores each accepted pin as one pinned version and differs in three ways. It reports `PINNED_OVERRIDE_BEHAVIOR_PINNED` for every accepted pin, where v1.31.0 reports the behavior value sent in a `pinned` message. On a start, it pins a workflow whose request set `auto_upgrade = false` beside the deprecated pinned fields, where v1.31.0 stores `auto_upgrade = false`; on an options change both pin it. For a `pinned` message whose behavior is neither unspecified nor `PINNED_OVERRIDE_BEHAVIOR_PINNED`, v1.31.0 stores the message as sent and routes the workflow's tasks as pinned to its version (`service/history/workflow/util.go:213-218, 251-257 @ v1.31.0`), but every check that asks `OverrideIsPinned` (`common/worker_versioning/worker_versioning.go:598-602 @ v1.31.0`) finds it not pinned: v1.31.0 does not reactivate that version (`service/history/api/worker_versioning_util.go:40-48`), pass the pin on to a continue-as-new run, a retry or cron run, or a child (`service/history/workflow/mutable_state_impl.go:2512`; `service/history/workflow/retry.go:240`; `service/history/transfer_queue_active_task_executor.go:940`), or report it in the execution's deployment name and the deployment search attributes (`service/history/workflow/mutable_state_impl.go:5538, 8972, 8993, 9015 @ v1.31.0`). Tokeira treats it as any other pin. Tokeira refuses a `pinned_version` of `__unversioned__` as an invalid version string; v1.31.0 passes it to the task queue check as no version, which that check does not handle.
   - A pinned version is reactivated only where the call starts a run: for StartWorkflowExecution a new workflow, a closed run reused or a running workflow terminated and replaced, and not a running workflow the call uses nor a repeated request ID (`service/history/api/startworkflow/api.go:212-217, 224 @ v1.31.0`); for SignalWithStartWorkflowExecution not a running workflow it only signals (`service/history/api/signalwithstartworkflow/api.go:92-94 @ v1.31.0`).
10. THE Edge SHALL accept a `NexusOperation` link whose namespace, operation ID and run ID are all set, and an `Activity` link whose namespace, activity ID and run ID are all set, on Start, the start operation of `ExecuteMultiOperation`, signal-with-start, Signal, RequestCancel and Terminate, and SHALL record it on the call's history event as it records a `WorkflowEvent` link. An empty field SHALL be refused with `INVALID_ARGUMENT` and, in that order of fields, `nexus operation link must not have an empty namespace field`, `nexus operation link must not have an empty operation ID field` or `nexus operation link must not have an empty run ID field`, and for an activity link `activity link must not have an empty namespace field`, `activity link must not have an empty activity ID field` or `activity link must not have an empty run ID field`. A link with no variant, or with the `workflow` variant, SHALL be refused with `unsupported link variant` (`common/links/validator.go:14-65`; `service/frontend/workflow_handler.go:695, 2250, 2295, 2359, 2454 @ v1.32.0`).
