# Design Document: Workflow Options API Conformance

## Overview

`UpdateWorkflowExecutionOptions` commits mutable workflow execution options through a
per-run transition. Direct, batch, and post-reset callers share the same durable
mutation shape. A concrete `versioning_override` affects workflow-task routing; the
v0.32 implied-pinned form is an unresolved command intent that the pure kernel resolves
against authoritative run state in lane order.

## Dependencies and Non-Goals

- Depends on the start-field versioning override model from `api-conformance-start-fields`.
- Does not implement worker deployment administration; it stores and applies the per-workflow override value carried by this RPC.
- Must remain consistent with start-field versioning override semantics.

## History Event Contract

`WorkflowExecutionOptionsUpdated` is emitted for committed option changes, and for an
override that the client sent in the older fields even when the run has it already. The
event names both options as they are after the update. `versioning_override` holds the
run's override in the new form, and the unset flag says that the run has none. `priority`
holds the run's Priority, and is absent when the run has none. The event of a start that
attaches to the running workflow names neither. Empty masks and other value-equivalent
updates are successful no-ops and emit no event. An implied pinned command is resolved
before event construction, so history always records the concrete pinned version.

The kernel event has the same shape as before, so its stored form doesn't change:
`versioning_override: FieldChange<VersioningOverride>` is `Set` or `Clear`, and
`priority: FieldChange<Priority>` is `Set`, or `Unchanged` when the run has none.

`Clear` for the priority means that a mask named it without a value, in an update or a
reset, and it really removes the priority. This is a deliberate choice. v1.32.0 answers
that the run has no priority and keeps dispatching with the old one, so its answer
contradicts its own state. In Tokeira the answer, `DescribeWorkflowExecution` and the
dispatch agree. The cost is in the wire event, which has no field for a removed priority.
The API says of an absent one that it is ignored, so a reader of the history alone sees no
change, while `DescribeWorkflowExecution` shows no priority.

Tokeira 0.9.1 reads an event that names both options when the override is a pin or
auto-upgrade, the two kinds that it has. It has no form for a one-time override, or for a
pin whose behavior isn't recognised, so it can't read an event with one. The upgrade from
0.9.1 writes a substitute for these two that 0.9.1 can read.

## Architecture

```mermaid
flowchart LR
    Client --> Grpc["update_workflow_execution_options"]
    Grpc --> Edge["validate shape; validate explicit membership"]
    Edge --> Runtime["submit per-run command"]
    Runtime --> Kernel["serialized UpdateExecutionOptions"]
    Kernel --> Resolve{"resolve change against current state"}
    Resolve -->|changed, or sent in the older fields| History["WorkflowExecutionOptionsUpdated with both options"]
    Resolve -->|unchanged| Noop["successful no-op; no event"]
    Resolve -->|implied pin unavailable| Reject["FAILED_PRECONDITION"]
```

## Components and Interfaces

- `crates/tokeira-edge/src/grpc/workflow_service.rs`: replace stub with handler.
- `crates/tokeira-edge/src/grpc/translate.rs`: add free request/response translation functions.
- `crates/tokeira-edge/src/workflow_service.rs`: resolve execution and submit command.
- `crates/tokeira-kernel/src/command.rs`: carry a versioning change intent with
  `Unchanged`, concrete `Set`, `SetImpliedPinned`, and `Clear` variants. `SetAndRecord`
  and `SetImpliedPinnedAndRecord` are the two that write an event even for an equal
  value; the Edge chooses them when the request has one of the older fields.
  `PostResetOptions` pairs this intent with the Priority change for a reset's new run.
- `crates/tokeira-kernel/src/state.rs`: persist execution options including versioning override.
- `crates/tokeira-runtime`: apply changed options to subsequent dispatch/routing decisions.
- `crates/tokeira-edge/src/translate/history_serializer.rs`: serialize the option fields
  that the event names.

### An equal override keeps the run's route

An event that names both options sets the run's override again when only the priority
changed. A start pinned to a build gives its first workflow task an exact route to that
build, and a new override releases this route. `set_versioning_override` therefore
releases it only when the override differs from the run's current one. A one-time move to
the build that a pin already names differs, so it still releases the route. The waiting
workflow task is dispatched again only when the priority or the effective route changed;
the waiting activities are dispatched again on every such event
(`service/history/workflow/mutable_state_impl.go:5885-5892, 6038-6086 @ v1.32.0`).

### Serialized implied-pinned resolution

Temporal resolves an omitted pinned version while holding the workflow lease, before
`MergeAndApply` persists the update (`service/history/api/updateworkflowoptions/api.go
@ v1.31.0`). Tokeira preserves the observable ordering without importing Temporal's
service architecture: the Edge translates the wire value to `SetImpliedPinned`, the
runtime submits that intent to the run's lane, and the pure kernel resolves it from the
authoritative `WorkflowState` inside the transition. The kernel performs no I/O.

If `effective_behavior()` is PINNED and `effective_deployment()` is present, the kernel
converts the intent to a concrete pinned `VersioningOverride`, compares it with current
state, and authors that concrete value if changed. Otherwise it rejects with the exact
v1.31.0 failed-precondition reason. Explicit pinned values continue to use the runtime's
task-queue membership validation before submission; the implied version was established
by a completed versioned workflow task and is already part of authoritative run state.

The Edge reloads the post-commit run snapshot for the response. An override that the mask
selected is answered as the request sent it, and an implied pin takes its version from
that snapshot. The Edge never echoes the unresolved request marker or resolves the marker
from a pre-submit read, which would be racy with a concurrent workflow-task completion.

## Correctness Properties

### Property 1: Options Commit Fidelity

For any current options and any supported option subset, the committed state has exactly
those changes, and the emitted history event names the versioning override and the Priority
of that state. Replay of the event gives the same options. A reset's new run follows the
same rule for each of its post-reset options.

**Validates:** Requirements 1.1, 1.10, 1.11, 3.1, 3.2.

### Property 2: Versioning Override Fidelity

For any authored `versioning_override`, committed state, emitted history, and subsequent routing metadata reflect the requested value. Fields that contradict each other give one override, the new field first, then `pinned_version`, then `deployment`.

**Validates:** Requirements 1.2, 1.3, 1.4, 1.12.

### Property 3: Expected Error Mapping

Malformed run id, missing execution, malformed options, and an unavailable implied pin
map to their documented gRPC statuses; an empty mask is not an error.

**Validates:** Requirements 1.4, 1.5, 1.6, 2.1, 2.2, 2.4, 2.5.

### Property 4: Serialized implied-pin ordering

For any ordering of an implied-pinned update and a workflow-task completion that makes
the run pinned, the committed result equals the lane order: update-before-completion
rejects without mutation, while completion-before-update resolves and records that
completion's concrete deployment version. Replay restores the same concrete override.

**Validates:** Requirements 1.6, 1.7, 1.9, 3.2, 3.4.

### Property 5: No-op fidelity

For any current options, an empty mask or a requested value equal to current state
returns those current options without changing transition sequence or appending a
history event, unless the selected override has one of the older fields. Then the update
appends one event, changes no option and leaves a waiting workflow task where it is.

**Validates:** Requirements 1.5, 1.8, 3.1.

## Error Handling

| Condition | Error | gRPC status |
|---|---|---|
| Malformed run id | bad request | `INVALID_ARGUMENT` |
| Missing execution | workflow not found | `NOT_FOUND` |
| Empty mask or value-equivalent update | successful no-op | `OK` |
| Value-equivalent override in the older fields | success with one event | `OK` |
| Incompatible option value | failed precondition | `FAILED_PRECONDITION` |
| Implied pin on a non-pinned run | kernel rejection | `FAILED_PRECONDITION` |

## Testing Strategy

- Translator tests for every request field.
- Kernel tests for options state and event emission.
- Serializer tests for `WorkflowExecutionOptionsUpdated`.
- gRPC tests for missing execution, malformed run id, empty-mask no-op, and incompatible option values.
- Restart/recovery tests for persisted option state and dispatch behavior.
- Kernel property tests for implied-pin serialization, concrete event/replay fidelity,
  exact no-mutation rejection, and empty/value-equivalent no-ops.
- gRPC tests for the event count, the event's two options and the answer of each form of an
  override, and for the options that a reset and a batch of resets bring.
- A storage test that reads the event with the layout of Tokeira 0.9.1.
