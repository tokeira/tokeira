# Design Document: Child Workflows (Feature 5)

## Overview

This feature adds child workflow lifecycle support to `tokeira-kernel`. It depends on Features 1 (foundation), 3 (cancel/terminate), and 4 (continue-as-new/timeout) — all complete. It introduces:

- **StartChildWorkflow** records each valid initiation. Only the first pending start for an ID gets a child entry and a start dispatch.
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
        E1 --> V1{Child workflow ID free?}
        V1 -->|Yes| CS1[Create ChildWorkflowState]
        CS1 --> D1[Dispatch start]
        V1 -->|No| R1[Keep pending child and defer start failure]
        R1 --> V4{Parent still open after completion?}
        V4 -->|Yes| F2[Append or buffer WORKFLOW_ALREADY_EXISTS]
        V4 -->|No| F3[Omit failure]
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

Closing the parent releases timers and retains pending activities for Describe. Parent close policy applies to the pending children. A start that reused an ID has no separate entry to close.

## Components and Interfaces

### New Types in `state.rs`

```rust
#[derive(Clone, Debug, PartialEq)]
pub struct ChildWorkflowState {
    pub child_workflow_id: WorkflowId,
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
// Add to WorkflowState struct:
pub children: BTreeMap<WorkflowId, ChildWorkflowState>,
```

Initialized to `BTreeMap::new()` in `apply_start`.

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

A successful completion records each valid initiation. For example, if two valid starts name `child-a`, only the first is dispatched. The second counts toward the child limit and blocks a cancel of that ID later in the same completion. If the parent stays open, its failure follows the completion's other events, including any inline task start. The kernel buffers the failure while a task runs and requests a task if none is pending.

Temporal keys pending children by initiated event and applies the reuse policy at start time (`service/history/workflow/mutable_state_impl.go:6386-6409 @ v1.32.0`, `service/history/transfer_queue_active_task_executor.go:1125-1140,1710 @ v1.32.0`). Tokeira stores one pending child per workflow ID. Replacing the entry would lose the identity of the first child. The kernel keeps that entry and fails the second start even with `TERMINATE_IF_RUNNING`. [`.kiro/specs/v132-visibility-query-converter/`](../v132-visibility-query-converter/design.md) covers the policy and ordering decisions.

Replay and reset match both workflow ID and initiated event ID. A buffered outcome for an older child cannot remove a later start with the same ID. Event numbers can repeat across runs, so reset reapplies a start failure only once and only when both IDs match. For each such initiation in the copied prefix still awaiting its failure, reset records `WORKFLOW_ALREADY_EXISTS` after scheduling the new task.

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
| Unknown child_workflow_id | `UnknownChild(id)` | ChildStartConfirmed, ChildResolved |
| Stale initiated_event_id | `StaleChildConfirmation { .. }` | ChildStartConfirmed |
| `LoadedRun::Absent` | `MissingRun` | ChildStartConfirmed, ChildResolved |
| Run is closed | `RunClosed(status)` | ChildStartConfirmed, ChildResolved |

## Data Models

No new standalone data model types beyond those listed in Components. `WorkflowState` gains the `children` field. `Transition` struct is unchanged.

### State Mutations Summary

| Field | StartChildWorkflow with a free ID | First ChildStartConfirmed(Started) | First ChildStartConfirmed(Failed) | ChildResolved |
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

*For any* valid open WorkflowState and *for any* valid StartChildWorkflow command with a unique child_workflow_id, when applied within a completion that leaves the parent open: (a) `next_state.children` SHALL contain an entry for the child_workflow_id with `child_run_id: None`, `started_event_id: None`, the correct `initiated_event_id`, and the specified `parent_close_policy`; (b) `history_events` SHALL contain a `StartChildWorkflowExecutionInitiated` event with matching fields; (c) `dispatch_ops` SHALL contain a `DispatchOp::StartChildWorkflow` with matching child_workflow_id, namespace_id, workflow_type, task_queue, and input.

**Validates: Requirements 2.1, 7.4.1, 8.1, 8.2**

### Property 2: A second initiation preserves the pending child

*For any* valid completion with a start for an ID held by a pending child, the kernel SHALL record the new initiation without dispatching it. If the parent stays open, the pending entry SHALL be unchanged and the new initiation SHALL have a `WORKFLOW_ALREADY_EXISTS` failure in history or the buffer. If the completion closes the parent, it SHALL omit that failure.

**Validates: Requirements 2.2, 8.11**

### Property 3: ChildStartConfirmed(Started) emits started event and updates child entry

*For any* valid open WorkflowState with an unconfirmed child whose `initiated_event_id` matches, when `ChildStartConfirmed(Started)` is applied: (a) the kernel SHALL append or buffer a `ChildWorkflowExecutionStarted` event with the child_workflow_id, child_run_id, and workflow_type; (b) `next_state.children` SHALL contain the child entry with `started_event_id: Some` and `child_run_id: Some`.

**Validates: Requirements 3.1, 7.4.2, 8.3**

### Property 4: ChildStartConfirmed(Failed) emits failed event and removes child

*For any* valid open WorkflowState with an unconfirmed child whose `initiated_event_id` matches, when `ChildStartConfirmed(Failed)` is applied: (a) the kernel SHALL append or buffer a `StartChildWorkflowExecutionFailed` event with the child_workflow_id and cause; (b) `next_state.children` SHALL NOT contain the child_workflow_id.

**Validates: Requirements 3.2, 7.4.3, 8.4**

### Property 5: ChildStartConfirmed WFT coalescing

*For any* valid open WorkflowState with a matching, unconfirmed child and no pending WFT, when ChildStartConfirmed is applied, `next_state` SHALL have a pending WFT and `dispatch_ops` SHALL contain one `EnqueueWorkflowTask`. Conversely, *for any* valid open WorkflowState with a matching, unconfirmed child and a pending WFT, when ChildStartConfirmed is applied, `dispatch_ops` SHALL NOT contain an `EnqueueWorkflowTask`.

**Validates: Requirements 3.1.3, 3.1.4, 3.2.3, 7.3.1, 8.3**

### Property 6: ChildStartConfirmed fencing rejects stale initiated_event_id

*For any* valid open WorkflowState with a known child, when ChildStartConfirmed is applied with an `initiated_event_id` that does not match the child entry's `initiated_event_id`, the Kernel SHALL reject with `StaleChildConfirmation` carrying the child_workflow_id and the expected initiated_event_id.

**Validates: Requirements 3.3.2, 8.9**

### Property 7: ChildResolved event matches resolution variant

*For any* valid open WorkflowState with a known child and *for any* `ChildResolution` variant, when ChildResolved is applied, the emitted event SHALL match the resolution: Completed → `ChildWorkflowExecutionCompleted`, Failed → `ChildWorkflowExecutionFailed`, Canceled → `ChildWorkflowExecutionCanceled`, Terminated → `ChildWorkflowExecutionTerminated`, TimedOut → `ChildWorkflowExecutionTimedOut`.

**Validates: Requirements 4.1.1–4.1.5**

### Property 8: ChildResolved removes child

*For any* valid open WorkflowState with a known child and *for any* `ChildResolution` variant, when ChildResolved is applied, `next_state.children` SHALL NOT contain the child_workflow_id.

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
| child_workflow_id not in children map | `UnknownChild(id)` | ChildStartConfirmed, ChildResolved |
| initiated_event_id mismatch | `StaleChildConfirmation { child_workflow_id, expected_initiated_event_id }` | ChildStartConfirmed |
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
| 2 | `pending_child_ids_survive_duplicate_starts_and_reset` (`golden_tests.rs:8631`) | Generated batches mix fresh and reused IDs under all four reuse policies. Each free ID dispatches once. Each later initiation has its own failure if the parent stays open. |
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

The generated duplicate-ID test uses the workflow task, replay and reset helpers in `golden_tests.rs`. For example, when a second start names `child-a` beside an inline task, the failure waits in the buffer. Completing the task writes it once. Resetting to the inline task reapplies the failure or supplies it after scheduling the reset task. Both paths keep the first child. The [child ID and reset decisions](../v132-visibility-query-converter/design.md) explain why the failure belongs to the second initiation.

### Golden cases

| Scenario | Test |
|---|---|
| A start leaves the parent running and dispatches the new child | `start_child_workflow_happy_path` (`golden_tests.rs:7970`) |
| A second initiation counts toward the limit, blocks a same-batch cancel and fails after completion unless the parent closes | `a_start_for_a_pending_childs_workflow_id_fails_after_the_completion` (`golden_tests.rs:8148`) |
| `TERMINATE_IF_RUNNING` preserves the pending child | `terminate_if_running_still_fails_a_start_for_a_pending_childs_workflow_id` (`golden_tests.rs:8740`) |
| An inline task delays the failure until it closes | `a_refused_start_beside_an_inline_task_fails_when_the_task_closes` (`golden_tests.rs:8782`) |
| Reset supplies a missing failure and ignores another child's failure for the same event number | `reset_fails_a_refused_start_the_reapply_leaves_unanswered` (`golden_tests.rs:8445`) |
| Reset answers each of two refused starts exactly once | `reset_answers_two_refused_starts_for_one_workflow_id_independently` (`golden_tests.rs:8489`) |
| Replay retains a new start beside the previous child's buffered outcome | `replay_keeps_a_child_started_again_beside_its_holders_buffered_outcome` (`golden_tests.rs:8866`) |
| A start confirmation schedules a task on an idle parent | `child_start_confirmed_started_no_wft` (`golden_tests.rs:9029`) |
| A completed child leaves the map and wakes the parent | `child_resolved_completed` (`golden_tests.rs:9072`) |
| An unknown workflow ID gives `UnknownChild` on confirmation or resolution | `child_start_confirmed_unknown_child` (`golden_tests.rs:8925`) and `child_resolved_unknown_child` (`golden_tests.rs:8950`) |
| Termination targets the started child with the terminate policy | `terminate_applies_parent_close_policy_to_started_children` (`golden_tests.rs:9111`) |
| The completion refers to the actual initiation, started event and child run, and wakes the parent again | `child_workflow_full_lifecycle_e2e` (`golden_tests.rs:8974`) |
