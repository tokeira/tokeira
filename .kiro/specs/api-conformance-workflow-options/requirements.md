# Requirements Document

## Introduction

This spec implements `UpdateWorkflowExecutionOptions` and the shared mutation used by
batch updates and post-reset operations. It owns the durable, serialized update of
mutable workflow execution options, including `versioning_override`.

## Glossary

- **Workflow execution options:** Mutable per-execution options exposed by Temporal after workflow start.
- **Versioning override:** Worker versioning override attached to a workflow execution.
- **Implied pinned override:** The v0.32 pinned form whose version is omitted and must be
  resolved from the target run's effective pinned deployment.
- **Options updated event:** Durable history event recording a change to execution options.

## Target State

`Implemented`. Workflow option changes commit as per-run transitions, update
deterministic run state, and emit `WorkflowExecutionOptionsUpdated` history
events that name the versioning override and the Priority the run has afterwards.

## Evidence From Current Code

- Proto message inspected: `UpdateWorkflowExecutionOptionsRequest`.
- The direct RPC, batch operation, post-reset operation, kernel event, replay path, and
  history serialization are implemented.
- Temporal resolves an implied pinned override while holding the target workflow lease,
  then validates, merges, applies, and persists the concrete value in the same serialized
  mutation (`service/history/api/updateworkflowoptions/api.go @ v1.31.0`).
- `mergeWorkflowExecutionOptions` treats an empty field mask as a successful no-op;
  `MergeAndApply` emits no event when the merged options equal current state
  (`service/history/api/updateworkflowoptions/api.go @ v1.31.0`). It compares the
  request's override as it was sent with the stored one, which never has the older fields
  `behavior`, `deployment` and `pinned_version`, so an override that has one of them always
  writes an event (`service/history/api/updateworkflowoptions/api.go:158`,
  `service/history/workflow/mutable_state_impl.go:5969-6035 @ v1.32.0`).

## Option Field Policy

| Proto field/group | Current state | Target policy | Error if invalid | History impact |
|---|---|---|---|---|
| Execution reference | Implemented | Validate and resolve | `INVALID_ARGUMENT` / `NOT_FOUND` | n/a |
| Request identity/id fields | Implemented | Preserve identity when present; this RPC has no request id | field-specific validation | event identity |
| `versioning_override` | Implemented | Persist concrete Set/Clear changes and apply them to workflow-task routing | `INVALID_ARGUMENT` for malformed values; `FAILED_PRECONDITION` for an implied pin on a non-pinned run or explicit pin outside the task queue | `WorkflowExecutionOptionsUpdated` when state changes, and always for an override in the older fields |
| `priority` | Implemented | Persist the masked fields and apply them to waiting tasks | `INVALID_ARGUMENT` for malformed values, except in a reset | `WorkflowExecutionOptionsUpdated` only when state changes |
| Other supported options | Tracked separately | Account for each field before accepting it | field-specific | `WorkflowExecutionOptionsUpdated` when supported and changed |
| Empty update mask | Implemented | Successful no-op returning current options | none | none |

## Requirements

### Requirement 1: UpdateWorkflowExecutionOptions

**User Story:** As an operator or SDK client, I want to update supported workflow execution options, so that runtime routing/versioning behavior can be adjusted safely.

#### Acceptance Criteria

1. WHEN the target execution exists, THE RPC SHALL update supported options by committing a per-run transition.
2. WHEN `versioning_override` is supplied, THE kernel SHALL persist it, THE runtime SHALL apply it to workflow task routing, and THE history serializer SHALL emit it.
3. WHEN future option fields are added to the proto, THE handler SHALL account for them in the field policy before accepting the request.
4. IF an option value is structurally malformed, THEN THE Edge SHALL return
   `INVALID_ARGUMENT` before submission. IF an explicit pinned version is not a member
   of the run's workflow task queue, THEN THE runtime SHALL return
   `FAILED_PRECONDITION` before committing the run transition.
5. WHEN the update mask is empty, THE RPC SHALL return the run's current workflow
   execution options as a successful no-op and SHALL NOT append history.
6. WHEN a pinned override requests PINNED behavior but omits its version, THE pure kernel
   transition SHALL resolve the concrete version from the run's effective deployment in
   lane order. IF the run's effective behavior is not PINNED or no effective deployment
   exists, THEN the transition SHALL reject with `FAILED_PRECONDITION` and the exact
   v1.31.0 reason naming the workflow id and effective behavior.
7. WHEN an implied pinned override succeeds, THE response, committed state, and history
   event SHALL contain the concrete resolved pinned version, not the unresolved marker.
   WHEN the mask selects the override, THE response SHALL carry it as the request sent it,
   with the older fields if it had them and with the resolved version filled in. Otherwise
   THE response SHALL carry the run's own override. For example, a client that sends
   `behavior = PINNED` and `pinned_version = "d.b1"` gets these two fields back, while the
   event and `DescribeWorkflowExecution` carry `pinned`
   (`service/history/api/updateworkflowoptions/api.go:64-94, 207-235 @ v1.32.0`).
8. WHEN the requested concrete option state equals the current option state, THE RPC
   SHALL return current options as a successful no-op and SHALL NOT append history, except
   that a selected override with one of the older fields (`behavior`, `deployment` or
   `pinned_version`) SHALL append its event each time. Such an event SHALL leave a waiting
   workflow task where it is and SHALL dispatch the waiting activities again. A batch's
   options operation and a reset's post-reset options SHALL do the same. For example, a
   client that sends `behavior = AUTO_UPGRADE` twice finds two events, and one that sends
   `auto_upgrade` twice finds one (`service/history/api/updateworkflowoptions/api.go:158`,
   `service/history/workflow/mutable_state_impl.go:5969-6086 @ v1.32.0`).
9. State-dependent implied-pin resolution SHALL occur inside the serialized per-run
   transition. The Edge SHALL NOT resolve it from a separately loaded snapshot.
10. WHEN a reset carries post-reset options, alone or in a batch, THE new run SHALL take
    the override and the Priority fields that each mask selects, in request order and
    merged as an update merges them, before its first workflow task is scheduled. THE
    override of the request SHALL be checked against the task queue even when the mask
    leaves it out. For example, a reset whose options are `priority = {priority_key: 2}`
    with the mask `priority.priority_key` gives the new run priority key 2 and keeps the
    fairness key that the base run had at the reset point
    (`service/history/ndc/workflow_resetter.go:1393-1406`,
    `service/history/api/resetworkflow/api.go:79-84, 272-301 @ v1.32.0`).
11. WHEN the mask names `priority` and the request has no value for it, THE update or reset
    SHALL remove the run's Priority and append one event, and doing it again SHALL append
    none. For example, a run started with priority key 2 then runs with the default key 3,
    and `DescribeWorkflowExecution` shows no Priority. This is a deliberate difference.
    v1.32.0 answers that the run has no Priority but goes on dispatching with the old one,
    and appends an event each time
    (`service/history/api/updateworkflowoptions/api.go:94, 158, 239-241`,
    `service/history/workflow/mutable_state_impl.go:5939 @ v1.32.0`). The cost is that the
    event can't say that the Priority was removed, because the API has a reader ignore an
    absent one (`temporal/api/history/v1/message.proto`). A reader of the history alone
    therefore sees no change of the Priority.
12. WHEN a request sends override fields that contradict each other, THE run SHALL take the
    new field before the older ones, and `pinned_version` before `deployment`
    (`common/worker_versioning/worker_versioning.go:1150-1183 @ v1.32.0`). For example,
    `deployment = {d, b1}` with `pinned_version = "d.b2"` pins the run to `b2`. A
    `deployment` SHALL still be the only older field that is validated when it is present,
    and SHALL still skip the check against the task queue (`:779-801, 829-835`). IF the
    `pinned_version` beside it names no version, THEN THE run SHALL take the `deployment`,
    where v1.32.0 stores a pin without a version. The same holds for a start.

### Requirement 2: Validation and Error Behavior

**User Story:** As an SDK client, I want invalid option updates rejected consistently, so that update calls are safe and debuggable.

#### Acceptance Criteria

1. Malformed non-empty `run_id` SHALL return `INVALID_ARGUMENT` with the text `RunId is not
   valid UUID.`, once the request's own checks and the namespace's admission have passed
   (`service/history/workflow/cache/cache.go:427-429 @ v1.31.0`).
2. Missing target execution SHALL return `NOT_FOUND`. An empty workflow ID, an absent
   execution included, SHALL return `INVALID_ARGUMENT` with the text `WorkflowId is not set on
   request.`; the workflow ID SHALL be taken as sent, without trimming. Then an absent update
   mask SHALL return `INVALID_ARGUMENT` with the text `UpdateMask is required`, and absent
   options `WorkflowExecutionOptions is required`, before the mask's paths and the priority
   are checked. A mask that is present and empty is not absent: criterion 1.5 applies
   (`service/frontend/workflow_handler.go:6799-6830 @ v1.31.0`).
   Then every path of the mask SHALL be a path of
   `temporal.api.workflow.v1.WorkflowExecutionOptions`: each dot-separated segment the proto
   name of a field of the message the segment before it named. An empty segment, a lowerCamel
   name and a segment after a scalar field are not. The first such path SHALL return
   `INVALID_ARGUMENT` with the text `error parsing UpdateMask: proto: invalid path "<path>" for
   message "temporal.api.workflow.v1.WorkflowExecutionOptions"`, the path quoted as Go's `%q`
   quotes it (exactly for control characters, quotes and backslashes; other code points Go
   escapes are written as they are). protobuf-go writes U+0020 or U+00A0 after `proto:`, chosen
   by a hash of the server's binary; Tokeira always writes U+0020. Then the options' priority
   SHALL be checked, whatever the mask names. The message is go.temporal.io/api v1.63.5's, the
   one v1.32.0's frontend checks the mask against, so the paths under
   `versioning_override.one_time` and `time_skipping_config` are paths of it
   (`service/frontend/workflow_handler.go:7089 @ v1.32.0`). A path of the message that the
   merge does not use (for example `versioning_override.pinned`,
   `versioning_override.auto_upgrade`, `versioning_override.pinned_version`,
   `versioning_override.one_time` and `time_skipping_config`) SHALL be accepted and SHALL
   change nothing; the merge uses `versioning_override`, `versioning_override.behavior` with
   `versioning_override.deployment`, `priority`, `priority.priority_key`,
   `priority.fairness_key` and `priority.fairness_weight`
   (`service/history/api/updateworkflowoptions/api.go:198-262 @ v1.32.0`). v1.32.0 itself
   refuses a path under `versioning_override` other than `behavior` and `deployment`, and a
   path under `time_skipping_config`
   (`service/history/api/updateworkflowoptions/api.go:226-235, 282-287 @ v1.32.0`); those
   refusals belong to `v132-worker-deployments` and `v132-gated-surfaces`
   (`temporal-v1.32-compatibility/reference/FINDINGS-v1.32.0.md`). The HTTP API
   reads a JSON mask's lowerCamel paths into proto names and refuses a JSON path holding `_`,
   as protojson does.
   Once the request's own checks and the namespace's admission have passed, the checks SHALL
   run in this order: a workflow that is not found (criterion 1's run ID check included); a
   workflow that is not running, `NOT_FOUND` `workflow execution already completed`, also for a
   mask that names nothing; the requested versioning override's validation, whatever the mask
   names, with a pinned version checked against the task queue; and last the two deprecated
   override paths named apart, `INVALID_ARGUMENT` `error applying update_options:
   versioning_override fields must be updated together`
   (`service/history/api/updateworkflowoptions/api.go:35-90, 189-203 @ v1.31.0`). The
   requested override SHALL be validated as `api-conformance-start-fields` criterion 6.9 states.
   v1.31.0 first fills in a pinned override that names a behavior and no version from the
   workflow's own pinned version, or refuses it as criterion 1.6 states, whatever the mask names
   (`service/history/api/updateworkflowoptions/api.go:60-79 @ v1.31.0`). Tokeira does that only
   when the mask names the override; when it does not, Tokeira makes no check of such an
   override and changes nothing.
   A reset's post-reset options operation SHALL be checked as v1.31.0's history service checks
   it: the requested override first, whatever the mask names and with no version filled in;
   then the mask's paths, with the text `error applying update_options: proto: invalid path
   ...`; then the two deprecated paths named apart. Its options are not required and its
   priority is not checked (`service/history/api/resetworkflow/api.go:222-240`;
   `service/history/ndc/workflow_resetter.go:1181-1193 @ v1.31.0`). In v1.31.0 an operation
   without a mask reaches `util.ParseFieldMask` with no mask, which that function does not
   handle, and the reset fails (`service/history/api/updateworkflowoptions/api.go:183-187`;
   `common/util/proto.go:38-48 @ v1.31.0`). Tokeira checks such an operation's override,
   accepts the operation and changes nothing. A batch's options
   operation SHALL require its options and its mask (`service/worker/batcher/workflow.go:188-195
   @ v1.31.0`) and SHALL make the call's checks of them once, when the batch is started.
3. Stale or duplicate request ids SHALL follow existing request-dedupe behavior if the RPC carries a request id.
4. The handler SHALL not use `EdgeError::Internal` for expected validation failures.
5. A kernel rejection for an unresolved implied pin SHALL map to gRPC
   `FAILED_PRECONDITION`; it SHALL NOT be collapsed into `INTERNAL` or
   `INVALID_ARGUMENT`.

### Requirement 3: History Fidelity

**User Story:** As a history consumer, I want option updates visible in workflow history, so that replay and diagnostics can observe changes.

#### Acceptance Criteria

1. Every successful update that changes option state, or that criterion 1.8 records,
   SHALL append `WorkflowExecutionOptionsUpdated`; successful no-ops SHALL append no event.
2. The event SHALL name both options as they are after the update: the versioning override,
   or `unset_versioning_override` when the run has none, and the Priority when the run has
   one. For example, a change of the priority alone on a pinned run names the pin too, and
   on a run without an override sets `unset_versioning_override`
   (`service/history/api/updateworkflowoptions/api.go:163-167`,
   `service/history/historybuilder/event_factory.go:401-429 @ v1.32.0`).
3. Default fields SHALL not be serialized as fake authored values. The event of a start that
   attaches to the running workflow SHALL name neither option
   (`service/history/api/startworkflow/api.go:731-741 @ v1.32.0`).
4. Updated option state SHALL survive process restart and affect subsequent workflow task dispatch.
5. `WorkflowExecutionOptionsUpdated.identity` SHALL carry the initiating identity for
   direct and batch updates; reset-authored operations use the identity supplied by the
   reset contract.
