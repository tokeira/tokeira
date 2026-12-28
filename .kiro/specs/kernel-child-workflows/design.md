# Design Document: Child Workflows (Feature 5)

## Overview

This feature adds child workflow lifecycle support to `tokeira-kernel`. It depends on Features 1 (foundation), 3 (cancel/terminate), and 4 (continue-as-new/timeout) — all complete. It introduces:

- **StartChildWorkflow** records and dispatches each admitted initiation independently.
- **ChildStartConfirmed** checks the initiating event before applying the first result. A repeated confirmation of the same run is a no-op. A conflicting result gives `ChildStartAlreadyConfirmed`.
- **ChildResolved** checks any supplied outbound identity before recording the outcome and retiring the child. A missing task is scheduled to deliver the outcome.
- **Parent Close Policy** shared helper on `TransitionBuilder`: iterates children, emits `DispatchOp::TerminateChild` or `CancelChild` for started non-Abandon children, clears children map. Called from ALL close paths.

Neither `ChildStartConfirmed` nor `ChildResolved` carry `RequestContext` or emit `RequestDedupeOp`. They are internal runtime machinery.

This feature is both additive (new types, commands, methods) and invasive: it modifies the behavior of all 6 existing close paths (Terminate, WorkflowExecutionTimedOut, CompleteWorkflow, FailWorkflow, CancelWorkflow, ContinueAsNew) to apply Parent Close Policy, and it adds a new field (`children`) to durable `WorkflowState`.

## Architecture

```mermaid
graph TD
    subgraph "Workflow Commands in WFT Completed"
        SCW[StartChildWorkflow] --> V0{Command checks pass?}
        V0 -->|Yes| E1[Record initiation]
        V0 -->|No| F1[Return the first command error]
        E1 --> CS1[Insert by initiated event ID]
        CS1 --> D1[Dispatch this start]
    end

    subgraph "Top-Level: ChildStartConfirmed"
        CSC[ChildStartConfirmed] --> EO1[expect_open]
        EO1 --> V2{child known? event_id matches?}
        V2 -->|Unknown| R2[Reject::UnknownChild]
        V2 -->|Stale| R3[Reject::StaleChildConfirmation]
        V2 -->|Same run confirmed| NO[No change]
        V2 -->|Conflicting confirmation| RC[ChildStartAlreadyConfirmed]
        V2 -->|First success| E2[Record ChildWorkflowExecutionStarted]
        E2 --> U1[update child: run_id + started_event_id]
        V2 -->|Failed| E3[emit StartChildWorkflowExecutionFailed]
        E3 --> RM1[remove child from map]
        U1 --> WFT1{WFT pending?}
        RM1 --> WFT1
        WFT1 -->|No| S1[schedule_workflow_task]
        WFT1 -->|Yes| NOOP1[coalesce]
    end

    subgraph "Top-Level: ChildResolved"
        CR[ChildResolved] --> EO2[expect_open]
        EO2 --> V3{child known?}
        V3 -->|No| R4[Reject::UnknownChild]
        V3 -->|Yes| VF{Supplied identity matches or absent?}
        VF -->|No| RS[StaleChildResult]
        VF -->|Yes| E4[Record terminal event]
        E4 --> RM2[remove child from map]
        RM2 --> WFT2{WFT pending?}
        WFT2 -->|No| S2[schedule_workflow_task]
        WFT2 -->|Yes| NOOP2[coalesce]
    end

    subgraph "Parent Close Policy Helper"
        PCP[apply_parent_close_policy] --> ITER[iterate children]
        ITER --> CHK{child_run_id Some?}
        CHK -->|Yes + Terminate| DT[push DispatchOp::TerminateChild]
        CHK -->|Yes + RequestCancel| DC[push DispatchOp::CancelChild]
        CHK -->|Yes + Abandon| SKIP[skip]
        CHK -->|None| SKIP
        ITER --> CLR[clear children map]
    end

```

### Close Path Integration

The `close()` method on `TransitionBuilder` already handles clearing pending WFT, sticky, and emitting `ProjectionOp::CloseExecution`. The Parent Close Policy helper is called AFTER `close()` but BEFORE `finish()` on every close path:

- **Terminate**: emit event → `close(Terminated)` (takes the timers; activities stay) → `apply_parent_close_policy()` → `finish()`
- **WorkflowExecutionTimedOut**: emit event → `close(TimedOut)` (takes the timers; activities stay) → `apply_parent_close_policy()` → `finish()`
- **CompleteWorkflow**: emit event → `close(Completed)` → `apply_parent_close_policy()` → return true
- **FailWorkflow**: emit event → `close(Failed)` → `apply_parent_close_policy()` → return true
- **CancelWorkflow**: emit event → `close(Cancelled)` → `apply_parent_close_policy()` → return true
- **ContinueAsNew**: emit event → `close(ContinuedAsNew)` → `apply_parent_close_policy()` → return true

Closing the parent releases timers and retains pending activities for Describe. Parent close policy applies separately to each active initiation. The [read-only copy for Describe](../v132-child-workflow-ids/design.md#describe-after-close) preserves the pending child rows after the active map is cleared.

## Components and Interfaces

### New Types in `state.rs`

```rust
#[derive(Clone, Debug, PartialEq)]
pub struct ChildWorkflowState {
    pub child_workflow_id: WorkflowId,
    pub namespace_id: NamespaceId,
    pub namespace: Option<String>,
    pub workflow_type: WorkflowType,
    pub header: Option<Headers>,
    pub child_run_id: Option<RunId>,
    pub initiated_event_id: i64,
    pub started_event_id: Option<i64>,
    pub parent_close_policy: ParentClosePolicy,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ParentClosePolicy {
    Terminate,
    RequestCancel,
    Abandon,
}
```

### WorkflowState Extension

```rust
pub children: BTreeMap<i64, ChildWorkflowState>,
#[serde(skip)]
pub closed_children_for_describe: Option<Vec<ChildAtClose>>,
```

Each run starts with an empty active map and no copy. The
[state and snapshot format](../v132-child-workflow-ids/design.md#state-and-snapshot)
stores the five fields of each `ChildAtClose` separately.

### New Types in `command.rs`

```rust
#[derive(Clone, Debug, PartialEq)]
pub struct ChildStartConfirmedRequest {
    pub child_workflow_id: WorkflowId,
    pub initiated_event_id: i64,
    pub result: ChildStartResult,
    pub now: OffsetDateTime,
}

#[derive(Clone, Debug, PartialEq)]
pub enum ChildStartResult {
    Started { child_run_id: RunId, workflow_type: WorkflowType },
    Failed { cause: String },
}

#[derive(Clone, Debug, PartialEq)]
pub struct ChildResolvedRequest {
    pub child_workflow_id: WorkflowId,
    pub resolved_run_id: Option<RunId>,
    pub resolution: ChildResolution,
    pub now: OffsetDateTime,
}

#[derive(Clone, Debug, PartialEq)]
pub enum ChildResolution {
    Completed { result: Payloads },
    Failed { failure: Payload },
    Canceled,
    Terminated,
    TimedOut,
}
```

### Child commands

A terminal event identifies the child run that finished. For example, when a child continues as new, the completion can name a different run from the start. The kernel uses the supplied final run ID or falls back to the recorded start. A failed child passes its failure payload through to history (`proto/upstream/temporal/api/history/v1/message.proto:841-854`, `service/history/api/recordchildworkflowcompleted/api.go:126-152 @ v1.32.0`, `service/history/workflow/mutable_state_impl.go:6595-6604 @ v1.32.0`).

```rust
ChildStartConfirmed(ChildStartConfirmedRequest),
ChildResolved(ChildResolvedRequest),
ChildResolvedV2 { request: ChildResolvedRequest, metadata: ChildOutcomeMetadata },
```

### New WorkflowCommand Variant

```rust
// Add to WorkflowCommand enum:
StartChildWorkflow {
    child_workflow_id: WorkflowId,
    namespace_id: NamespaceId,
    workflow_type: WorkflowType,
    task_queue: TaskQueueName,
    input: Payloads,
    parent_close_policy: ParentClosePolicy,
},
```

### New HistoryEventKind Variants

```rust
StartChildWorkflowExecutionInitiated {
    child_workflow_id: WorkflowId,
    workflow_type: WorkflowType,
    task_queue: TaskQueueName,
    input: Payloads,
    namespace_id: NamespaceId,
    parent_close_policy: ParentClosePolicy,
},
ChildWorkflowExecutionStarted {
    child_workflow_id: WorkflowId,
    child_run_id: RunId,
    workflow_type: WorkflowType,
},
StartChildWorkflowExecutionFailed {
    child_workflow_id: WorkflowId,
    initiated_event_id: i64,
    cause: String,
},
ChildWorkflowExecutionCompleted {
    child_workflow_id: WorkflowId,
    result: Payloads,
},
ChildWorkflowExecutionFailed {
    child_workflow_id: WorkflowId,
    failure: Payload,
},
ChildWorkflowExecutionCanceled {
    child_workflow_id: WorkflowId,
},
ChildWorkflowExecutionTerminated {
    child_workflow_id: WorkflowId,
},
ChildWorkflowExecutionTimedOut {
    child_workflow_id: WorkflowId,
},
```

### New DispatchOp Variants

```rust
StartChildWorkflow {
    child_workflow_id: WorkflowId,
    namespace_id: NamespaceId,
    workflow_type: WorkflowType,
    task_queue: TaskQueueName,
    input: Payloads,
},
TerminateChild {
    child_workflow_id: WorkflowId,
    child_run_id: RunId,
    reason: String,
},
CancelChild {
    child_workflow_id: WorkflowId,
    child_run_id: RunId,
    reason: String,
},
```

### Reusing a pending child ID

Each start has its own entry. For example, a failure for event 12 leaves
event 7 pending even when both name `invoice`. The
[child workflow ID contract](../v132-child-workflow-ids/design.md)
defines selection, start delivery, replay and reset.

### Child message rejections

```rust
ChildStartAlreadyConfirmed(WorkflowId),
StaleChildResult,
#[error("unknown child: {0:?}")]
UnknownChild(WorkflowId),
#[error("stale child confirmation for {child_workflow_id:?}: expected initiated_event_id {expected_initiated_event_id}")]
StaleChildConfirmation {
    child_workflow_id: WorkflowId,
    expected_initiated_event_id: i64,
},
```

### New Kernel Methods

```rust
fn apply_child_start_confirmed(&self, loaded: LoadedRun, req: ChildStartConfirmedRequest) -> Result<Transition, Reject>;
fn apply_child_resolved(&self, loaded: LoadedRun, req: ChildResolvedRequest, metadata: Option<ChildOutcomeMetadata>) -> Result<Transition, Reject>;
```

### Parent Close Policy Helper on TransitionBuilder

The common close path captures the Describe rows before this helper
takes the active map. Policy decisions use only the active map.

```rust
impl TransitionBuilder {
    fn apply_parent_close_policy(&mut self) {
        let children = std::mem::take(&mut self.state.children);
        for (_, child) in children {
            if let Some(child_run_id) = child.child_run_id {
                match child.parent_close_policy {
                    ParentClosePolicy::Terminate => {
                        self.dispatch_ops.push(DispatchOp::TerminateChild {
                            child_workflow_id: child.child_workflow_id,
                            child_run_id,
                            reason: "parent closed".into(),
                        });
                    }
                    ParentClosePolicy::RequestCancel => {
                        self.dispatch_ops.push(DispatchOp::CancelChild {
                            child_workflow_id: child.child_workflow_id,
                            child_run_id,
                            reason: "parent closed".into(),
                        });
                    }
                    ParentClosePolicy::Abandon => {}
                }
            }
            // Children with child_run_id None: no dispatch op, just removed
        }
        // children map is already empty from std::mem::take
    }
}
```

### Rejection Paths

| Condition | Reject Variant | Applies To |
|---|---|---|
| Confirmation conflicts with a confirmed run | `ChildStartAlreadyConfirmed(id)` | ChildStartConfirmed |
| No identifiable child | `UnknownChild(id)` | ChildStartConfirmed, ChildResolved |
| Missing initiation with one matching workflow ID | `StaleChildConfirmation { .. }` | ChildStartConfirmed |
| Ambiguous resolution without initiation | `StaleChildResult` | ChildResolved |
| `LoadedRun::Absent` | `MissingRun` | ChildStartConfirmed, ChildResolved |
| Run is closed | `RunClosed(status)` | ChildStartConfirmed, ChildResolved |

## Data Models

`WorkflowState` holds active children and the separate Describe copy.
The copy supplies no work to recovery, delivery, reset or close policy.

### State Mutations Summary

| Field | Admitted StartChildWorkflow | First ChildStartConfirmed(Started) | First ChildStartConfirmed(Failed) | ChildResolved |
|---|---|---|---|---|
| `status` | Unchanged | Unchanged | Unchanged | Unchanged |
| `children` | +1 entry | Entry updated (run_id, started_event_id) | Entry removed | Entry removed |
| `pending_workflow_task` | Unchanged | Unchanged or new WFT | Unchanged or new WFT | Unchanged or new WFT |
| `last_event_id` | Advances for the initiation | Advances when events are appended | Advances when events are appended | Advances when events are appended |
| `transition_seq` | +1 (part of WFT) | +1 | +1 | +1 |

### Downstream Breakage

Adding new variants to these enums will break exhaustive matches in downstream crates:
- `WorkflowCommand` — `tokeira-edge` `translate.rs`, `grpc_properties.rs`
- `Command` — `BasicKernel::apply` match
- `Reject` — any match on Reject
- `DispatchOp` — runtime dispatch handling
- `HistoryEventKind` — event serialization/display

`WorkflowState` gains `children` field — all construction sites must be updated. Feature is complete only after `cargo check --workspace` passes.

## Correctness Properties

*A property is a characteristic or behavior that should hold true across all valid executions of a system — essentially, a formal statement about what the system should do. Properties serve as the bridge between human-readable specifications and machine-verifiable correctness guarantees.*

### Property 1: StartChildWorkflow creates child entry, emits event, and emits dispatch op

*For any* admitted child start on a parent that stays open, the kernel SHALL record its initiation, store the unstarted entry with its policy under that event ID and emit a start dispatch with the matching identity and attributes.

**Validates: Requirements 2.1, 7.4.1, 8.1, 8.2**

### Property 2: Two starts for one workflow ID have independent answers

*For any* two admitted starts with the same workflow ID, the kernel SHALL track both initiations independently as specified in the [child workflow ID contract](../v132-child-workflow-ids/design.md).

**Validates: Requirements 2.2, 8.11**

### Property 3: ChildStartConfirmed(Started) emits started event and updates child entry

*For any* valid open WorkflowState with an unconfirmed child whose `initiated_event_id` matches, when `ChildStartConfirmed(Started)` is applied: (a) the kernel SHALL append or buffer a `ChildWorkflowExecutionStarted` event with the child_workflow_id, child_run_id, and workflow_type; (b) `next_state.children` SHALL contain the child entry with `started_event_id: Some` and `child_run_id: Some`.

**Validates: Requirements 3.1, 7.4.2, 8.3**

### Property 4: ChildStartConfirmed(Failed) emits failed event and removes child

*For any* matching failure of an unconfirmed start, the kernel SHALL append or buffer `StartChildWorkflowExecutionFailed` with the initiation, workflow ID and cause and remove only that initiation.

**Validates: Requirements 3.2, 7.4.3, 8.4**

### Property 5: ChildStartConfirmed WFT coalescing

*For any* valid open WorkflowState with a matching, unconfirmed child and no pending WFT, when ChildStartConfirmed is applied, `next_state` SHALL have a pending WFT and `dispatch_ops` SHALL contain one `EnqueueWorkflowTask`. Conversely, *for any* valid open WorkflowState with a matching, unconfirmed child and a pending WFT, when ChildStartConfirmed is applied, `dispatch_ops` SHALL NOT contain an `EnqueueWorkflowTask`.

**Validates: Requirements 3.1.3, 3.1.4, 3.2.3, 7.3.1, 8.3**

### Property 6: ChildStartConfirmed fencing rejects stale initiated_event_id

*For any* workflow ID with exactly one pending entry, a confirmation naming a missing initiation SHALL give `StaleChildConfirmation` with the expected initiation. An ambiguous miss SHALL leave all entries untouched.

**Validates: Requirements 3.3.2, 8.9**

### Property 7: ChildResolved event matches resolution variant

*For any* valid open WorkflowState with a known child and *for any* `ChildResolution` variant, when ChildResolved is applied, the emitted event SHALL match the resolution: Completed → `ChildWorkflowExecutionCompleted`, Failed → `ChildWorkflowExecutionFailed`, Canceled → `ChildWorkflowExecutionCanceled`, Terminated → `ChildWorkflowExecutionTerminated`, TimedOut → `ChildWorkflowExecutionTimedOut`.

**Validates: Requirements 4.1.1–4.1.5**

### Property 8: ChildResolved removes child

*For any* matching `ChildResolution`, the kernel SHALL remove only the resolved initiation from `next_state.children`.

**Validates: Requirements 4.1.6, 7.4.4, 8.5**

### Property 9: ChildResolved WFT coalescing

*For any* valid open WorkflowState with a known child and no pending WFT, when ChildResolved is applied, `next_state` SHALL have a pending WFT. Conversely, *for any* valid open WorkflowState with a known child and a pending WFT, when ChildResolved is applied, `dispatch_ops` SHALL NOT contain an `EnqueueWorkflowTask`.

**Validates: Requirements 4.1.7, 4.1.8, 7.3.2, 8.6**

### Property 10: Parent Close Policy on all close paths

*For any* valid close transition (Terminate, WorkflowExecutionTimedOut, CompleteWorkflow, FailWorkflow, CancelWorkflow, ContinueAsNew) with N open children: (a) `next_state.children` SHALL be empty; (b) the number of `DispatchOp::TerminateChild` ops SHALL equal the number of children with `ParentClosePolicy::Terminate` and `child_run_id: Some` in the input state; (c) the number of `DispatchOp::CancelChild` ops SHALL equal the number of children with `ParentClosePolicy::RequestCancel` and `child_run_id: Some`; (d) no `TerminateChild` or `CancelChild` SHALL be emitted for children with `Abandon` policy or `child_run_id: None`.

**Validates: Requirements 5.1–5.7, 7.5, 7.6, 8.7, 8.8**

### Property 11: No RequestDedupeOp for child commands

*For any* valid ChildStartConfirmed or ChildResolved transition, `request_dedupe_ops` SHALL be empty.

**Validates: Requirements 3.1.5, 4.1.9, 7.7, 8.10**

### Property 12: Structural invariants hold for child transitions (via arb_valid_pair extension)

*For any* state-changing child transition, event IDs SHALL be contiguous and the transition sequence SHALL increment once. A repeated confirmation of the same run SHALL leave both sequences unchanged. Closed parents SHALL have no pending workflow task. Parent close policy may dispatch child termination or cancellation.

**Validates: Requirements 7.1, 7.2, 7.3**

### Property 13: Start initializes children to empty

*For any* valid Start transition, `next_state.children` SHALL be empty.

**Validates: Requirements 1.3, 6.4**

## Error Handling

| Condition | Reject Variant | Applies To |
|---|---|---|
| `LoadedRun::Absent` | `MissingRun` | ChildStartConfirmed, ChildResolved |
| Run is closed | `RunClosed(status)` | ChildStartConfirmed, ChildResolved |
| Start for a pending workflow ID | No command rejection | The new initiation has its own outcome if the parent stays open. |
| No identifiable child | `UnknownChild(id)` | ChildStartConfirmed, ChildResolved |
| Missing initiation with one matching workflow ID | `StaleChildConfirmation { child_workflow_id, expected_initiated_event_id }` | ChildStartConfirmed |
| Ambiguous resolution without initiation | `StaleChildResult` | ChildResolved |
| Confirmation conflicts with a recorded run | `ChildStartAlreadyConfirmed(id)` | ChildStartConfirmed |
| Supplied initiation or first run conflicts with the child | `StaleChildResult` | ChildResolved |
| Child start after a close | `CommandsAfterClose { index }` for direct kernel input | On the wire the invalid sequence gives `InvalidArgument` before applying any command. |

`expect_open` checks the run before lookup. The kernel checks the initiation before comparing confirmed runs. A valid result can arrive before confirmation, in which case the kernel records the start before the terminal event.

## Testing Strategy

The tests below live under `crates/tokeira-kernel/tests/`. A rejection returns only an error. Comparing the whole result with `Err` checks that there is no transition to commit, including no history, buffered events or dispatch.

### Generated cases and the parent close matrix

| Property | Test | What it checks |
|---|---|---|
| 1 | `property_33_start_child_workflow_happy_path` (`property_tests.rs:5635`) | The entry and dispatch name the initiation. The child has the requested policy and no run or started event yet. |
| 2 | [Repeated workflow IDs](../v132-child-workflow-ids/design.md#testing-strategy) | Each start dispatches and receives its own answer. |
| 3, 4, 5 | `child_confirmation_records_the_outcome_and_coalesces_tasks` (`property_tests.rs:5722`) | Success records the run and started event. Failure records the cause and removes the entry. Either preserves a scheduled task or schedules one if absent. |
| 6 | `child_start_confirmed_stale_fencing` (`property_tests.rs:5766`) | An earlier initiation gives `StaleChildConfirmation` with the workflow ID and expected initiation, even when the child already has a run. |
| 7, 8, 9 | `property_40_child_resolved_removes_child` (`property_tests.rs:5788`) | Each of the five outcomes records its matching event, removes the child and preserves or schedules one task. |
| 7, 8 | `child_terminal_identity_and_attributes_survive_buffering` (`support/outbound.rs:61`) | Results with outbound metadata preserve the final run and started event through buffering. Conflicting identities are rejected. |
| 10 | `property_42_parent_close_policy_all_paths` (`property_tests.rs:6116`) | A fixed matrix crosses termination, timeout, completion, failure, cancellation and continue-as-new with all three policies. Each case includes a started and an unstarted child. Both leave the map. Only a started child can receive a termination or cancellation, and the action names its run. |
| 11 | `property_10_request_dedup_correctness` (`property_tests.rs:3458`) | Child confirmations and resolutions produce no request deduplication entries. |
| 12 | `property_4_event_id_contiguity` (`property_tests.rs:3319`) and `property_8_last_event_id_consistency` (`property_tests.rs:3410`) | Event IDs follow the prior history and the run tracks the last ID. |
| 12 | `property_5_transition_sequence_increment` (`property_tests.rs:3331`) and `property_7_closed_workflow_no_schedule` (`property_tests.rs:3397`) | A state change advances the sequence once. A closed run has no pending task. |
| 12 | `repeated_confirmation_is_event_free_and_buffered_proof_waits_for_flush` (`support/outbound.rs:276`) | A repeated success leaves the state and history unchanged. A conflicting failure is rejected. |
| 13 | `property_1_start_field_pass_through` (`property_tests.rs:2349`) | A fresh run has no pending children. |

### Golden cases

| Scenario | Test |
|---|---|
| A start leaves the parent running and dispatches the new child | `start_child_workflow_happy_path` (`golden_tests.rs:7970`) |
| A pending ID is reused, including alongside an inline task or reset | [Child workflow ID cases](../v132-child-workflow-ids/design.md#testing-strategy) |
| Replay retains a new start beside the previous child's buffered outcome | `replay_keeps_a_child_started_again_beside_its_holders_buffered_outcome` (`golden_tests.rs:8866`) |
| A start confirmation schedules a task on an idle parent | `child_start_confirmed_started_no_wft` (`golden_tests.rs:9029`) |
| A completed child leaves the map and wakes the parent | `child_resolved_completed` (`golden_tests.rs:9072`) |
| An unknown workflow ID gives `UnknownChild` on confirmation or resolution | `child_start_confirmed_unknown_child` (`golden_tests.rs:8925`) and `child_resolved_unknown_child` (`golden_tests.rs:8950`) |
| Termination targets the started child with the terminate policy | `terminate_applies_parent_close_policy_to_started_children` (`golden_tests.rs:9111`) |
| The completion refers to the actual initiation, started event and child run, and wakes the parent again | `child_workflow_full_lifecycle_e2e` (`golden_tests.rs:8974`) |
