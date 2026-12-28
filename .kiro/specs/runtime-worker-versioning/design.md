# Design Document: Worker Versioning and Deployment Routing

## Overview

This feature threads deployment and build_id version metadata through the Tokeira runtime's poll and dispatch paths, enabling the existing exact-match broker routing to deliver tasks only to compatible workers.

The `InMemoryBroker` and `InMemoryActivityBroker` already key their ready queues by full `QueueKey` (which includes `deployment: Option<DeploymentId>` and `build_id: Option<BuildId>`). The core gaps are:

1. No worker registration mechanism to record version metadata.
2. Poll APIs construct `QueueKey` with hardcoded `None` for deployment/build_id.
3. The kernel's `DispatchOp` emissions hardcode `None` for deployment/build_id.
4. The edge layer's `poll_request` translation ignores deployment/build_id from gRPC requests.
5. Activity retry in `runtime.rs` hardcodes `None` for deployment/build_id in the retry `QueueKey`.

The design adds a `WorkerRegistry` that remembers each version's recent pollers, propagates version fields from `WorkflowState` through kernel dispatch ops, and updates the edge translation layer.

## Architecture

```mermaid
flowchart TD
    subgraph Edge["tokeira-edge"]
        GRPC["gRPC Handler"]
        TR["to_internal::poll_request"]
    end

    subgraph Runtime["tokeira-runtime"]
        WR["WorkerRegistry"]
        RT["TokeiraRuntime"]
        PUB["RuntimeDispatchPublisher"]
        WB["InMemoryBroker"]
        AB["InMemoryActivityBroker"]
    end

    subgraph Kernel["tokeira-kernel"]
        K["BasicKernel"]
        TB["TransitionBuilder"]
    end

    GRPC -->|"PollRequest + deployment/build_id"| TR
    TR -->|"QueueKey(deployment, build_id)"| RT
    GRPC -->|"a poll that names a version"| WR
    RT -->|"poll(QueueKey)"| WB
    RT -->|"poll(QueueKey)"| AB
    K -->|"DispatchOp(QueueKey with deployment/build_id)"| PUB
    PUB -->|"publish(task)"| WB
    PUB -->|"publish(task)"| AB
    TB -->|"reads state.deployment/build_id"| K
```

The data flow is:

1. Worker polls, providing optional deployment/build_id.
2. Edge layer translates gRPC fields into `QueueKey` with deployment/build_id.
3. Edge layer records a poll that names a version in `WorkerRegistry`, under that version's queue.
4. Runtime polls the broker with the `QueueKey` it was given.
5. Kernel reads `WorkflowState.deployment`/`build_id` when emitting dispatch ops.
6. Broker matches tasks to pollers by exact `QueueKey` equality (already implemented).

## Components and Interfaces

### 1. WorkerRegistry (`tokeira-runtime`)

The recent pollers of each deployment version, by the queue they polled and the type of task. Clones share one `Arc<Mutex<...>>`, and nothing awaits while holding the lock.

```rust
/// One deployment version's queue of one type, as its workers poll it.
pub struct WorkerVersionQueue {
    pub namespace_id: NamespaceId,
    pub task_queue: TaskQueueName,
    pub task_class: WorkerTaskClass,
    pub deployment: DeploymentId,
    pub build_id: BuildId,
}

impl WorkerRegistry {
    /// Record that `worker` polled `queue` at `now`.
    pub fn register(&self, queue: WorkerVersionQueue, worker: WorkerIdentity, now: OffsetDateTime);

    /// Forget a worker after an explicit shutdown.
    pub fn remove_worker(&self, namespace_id: NamespaceId, task_queue: &TaskQueueName, worker: &WorkerIdentity);

    /// Whether any worker of a version polled within `recent_window`.
    /// A second query narrows this to one queue and type of task.
    pub fn has_recent_poller_for_deployment_version(/* version, now, recent_window */) -> bool;
}
```

Both readers ask about versions only, so an unversioned poll isn't recorded. Neither looks further back than the five minutes in which a poller counts as active. `register` therefore drops older polls from its own queue on each call and from every queue once in five minutes, because a queue whose workers have gone may never be polled again. A queue at 1,000 identities drops its oldest one, which can't change an answer, because the rest are more recent.

The registry is observational and local to the node: it never decides where a task goes. Routing is request-carried — the edge layer builds the QueueKey from the poll request's deployment/build_id fields.

### 2. TokeiraRuntime changes (`tokeira-runtime/src/runtime.rs`)

- `TokeiraRuntime` owns the `WorkerRegistry` and shares it with the edge layer, which records polls, and with the deployment registry, which reads it.
- `poll_workflow_task` and `poll_activity_task` already accept `QueueKey` — no signature change needed. The caller (edge layer) is responsible for constructing the correct `QueueKey`. Routing is request-carried, not registry-derived.
- `retry_activity_task`: change the hardcoded `deployment: None, build_id: None` to read from the existing `ActivityState`'s associated `QueueKey` or from `WorkflowState`.

### 3. StartRequest changes (`tokeira-kernel/src/command.rs`)

Add two fields to `StartRequest`:

```rust
/// Optional deployment for versioned task routing.
pub deployment: Option<DeploymentId>,
/// Optional build identifier for versioned task routing.
pub build_id: Option<BuildId>,
```

The edge layer propagates these from the `StartWorkflowExecutionRequest` gRPC message.

### 3. WorkflowState changes (`tokeira-kernel/src/state.rs`)

Add two fields to `WorkflowState`:

```rust
/// Optional deployment for versioned task routing.
pub deployment: Option<DeploymentId>,
/// Optional build identifier for versioned task routing.
pub build_id: Option<BuildId>,
```

These are set at workflow start time from the `StartRequest` and remain immutable for the lifetime of the run (matching Temporal's semantics where a workflow is pinned to a deployment).

### 4. ActivityState changes (`tokeira-kernel/src/state.rs`)

Add two optional fields to `ActivityState`:

```rust
/// Optional deployment override for this activity.
pub deployment: Option<DeploymentId>,
/// Optional build_id override for this activity.
pub build_id: Option<BuildId>,
```

When `None`, the kernel falls back to the workflow run's values.

### 5. Kernel TransitionBuilder changes (`tokeira-kernel/src/kernel.rs`)

All sites that construct `QueueKey` in dispatch ops currently hardcode `deployment: None, build_id: None`. These change to:

- `schedule_workflow_task()`: read `self.state.deployment.clone()` and `self.state.build_id.clone()`.
- `EnqueueActivityTask` sites: read from `ActivityState.deployment`/`build_id`, falling back to `self.state.deployment`/`self.state.build_id`.

This is a mechanical change across ~7 call sites in `kernel.rs`.

### 6. Edge Layer changes (`tokeira-edge`)

#### PollWorkflowTaskQueueRequest

Add optional fields:

```rust
pub deployment: Option<String>,
pub build_id: Option<String>,
```

#### to_internal::poll_request

Map the new fields into `QueueKey`:

```rust
deployment: req.deployment.map(DeploymentId),
build_id: req.build_id.map(BuildId),
```

#### gRPC translation

`poll_request_to_edge` extracts `worker_versioning_capabilities` or `deployment_id`/`build_id` from the proto `PollWorkflowTaskQueueRequest` and maps them to the edge-layer struct fields.

### 7. RuntimeDispatchPublisher (no changes)

The publisher already forwards `DispatchOp` queue fields verbatim to the broker. Once the kernel populates deployment/build_id in the `QueueKey`, the publisher propagates them automatically.

### 8. InMemoryBroker / InMemoryActivityBroker (no changes)

Both brokers already use `HashMap<QueueKey, VecDeque<...>>` where `QueueKey` derives `Eq + Hash` including deployment/build_id. Exact-match routing is already correct. No broker code changes are needed.

## Data Models

### WorkerVersionQueue

| Field | Type | Description |
|-------|------|-------------|
| namespace_id | NamespaceId | Namespace of the task queue |
| task_queue | TaskQueueName | Name the worker polled, which is the sticky name for a sticky poll |
| task_class | WorkerTaskClass | Workflow, activity or Nexus |
| deployment | DeploymentId | Deployment the worker belongs to |
| build_id | BuildId | Build the worker runs |

### WorkflowState additions

| Field | Type | Description |
|-------|------|-------------|
| deployment | Option\<DeploymentId\> | Deployment pinned at workflow start |
| build_id | Option\<BuildId\> | Build ID pinned at workflow start |

### ActivityState additions

| Field | Type | Description |
|-------|------|-------------|
| deployment | Option\<DeploymentId\> | Activity-specific deployment override |
| build_id | Option\<BuildId\> | Activity-specific build_id override |


## Correctness Properties

*A property is a characteristic or behavior that should hold true across all valid executions of a system — essentially, a formal statement about what the system should do. Properties serve as the bridge between human-readable specifications and machine-verifiable correctness guarantees.*

### Property 1: Bounds never change an answer

*For any* sequence of polls by any workers for any versions, at any times, the WorkerRegistry SHALL say that a version has a recent poller exactly when a complete list of the polls holds one for that version in the last five minutes.

**Validates: Requirements 1.2, 1.3, 1.4**

### Property 2: Poll QueueKey reflects the request's version

*For any* poll, with or without a version, when the edge layer constructs a `QueueKey` for a poll request, the resulting `QueueKey.deployment` and `QueueKey.build_id` SHALL equal the values provided in the poll request's deployment and build_id fields.

**Validates: Requirements 2.1, 2.2, 2.3, 2.4**

### Property 3: Edge translation preserves deployment and build_id

*For any* `PollWorkflowTaskQueueRequest` with arbitrary `Option<String>` deployment and build_id fields, `to_internal::poll_request` SHALL produce a `QueueKey` whose deployment equals `req.deployment.map(DeploymentId)` and whose build_id equals `req.build_id.map(BuildId)`. The same SHALL hold for activity poll request translation.

**Validates: Requirements 3.1, 3.2, 3.3**

### Property 4: Broker routing isolation

*For any* two distinct `QueueKey` values that differ only in their deployment or build_id fields, a task published to one QueueKey SHALL never be delivered to a poller waiting on the other QueueKey. This SHALL hold for both `InMemoryBroker` (workflow tasks) and `InMemoryActivityBroker` (activity tasks).

**Validates: Requirements 4.1, 4.2, 4.5, 7.1, 7.2, 7.3, 7.4**

### Property 5: Versioned task holding and delivery

*For any* versioned task published to the broker when no compatible poller is waiting, the task SHALL be held in the ready queue. When a poller with a matching QueueKey subsequently arrives, the broker SHALL deliver the held task. This SHALL hold for both workflow and activity brokers.

**Validates: Requirements 5.1, 5.2, 5.4**

### Property 6: Kernel dispatch op version propagation

*For any* `WorkflowState` with arbitrary `(Option<DeploymentId>, Option<BuildId>)`, when the kernel emits a `DispatchOp::EnqueueWorkflowTask`, the QueueKey SHALL carry the workflow state's deployment and build_id. For `DispatchOp::EnqueueActivityTask`, the QueueKey SHALL carry the activity's deployment and build_id when present, falling back to the workflow state's values otherwise.

**Validates: Requirements 6.1, 6.2, 6.3**

### Property 7: Activity retry version preservation

*For any* activity whose original dispatch carried a non-None deployment and/or build_id, when the runtime re-dispatches the activity for retry, the retry QueueKey SHALL carry the same deployment and build_id as the original dispatch.

**Validates: Requirements 8.1, 8.2**

## Error Handling

| Scenario | Handling |
|----------|----------|
| Worker polls without a deployment or build_id | Unversioned: `QueueKey` gets `(None, None)` for deployment/build_id, and the registry records nothing. No error. |
| One worker identity polls for two versions | Each poll uses the `QueueKey` it was given, and both versions have a recent poller. |
| Edge layer receives empty string for deployment/build_id | Treated as `None` (empty string → `None` mapping in translation). |
| Kernel encounters WorkflowState with no deployment/build_id | Already the default. QueueKey gets `(None, None)`. No error. |
| Versioned task published but no compatible poller exists | Task held in broker ready queue indefinitely (current behavior). Future: durable backlog fallback after grace window. |
| Activity retry for a run that has been terminated | Existing `validate_activity_token` catches this and returns an error before retry dispatch. No change needed. |

## Testing Strategy

### Property-Based Tests (proptest)

The project already uses `proptest` (visible in `runtime.rs` tests). All property tests will use `proptest` with a minimum of 100 iterations per property.

Each property test will be tagged with a comment referencing the design property:

```
// Feature: runtime-worker-versioning, Property N: <title>
```

**Property tests to implement:**

1. **WorkerRegistry bounds** (Property 1): Generate polls by several workers for several versions with random gaps. After each one, compare the registry's answer for every version with the answer from the complete list.

2. **Edge translation preservation** (Property 3): Generate random `PollWorkflowTaskQueueRequest` with arbitrary `Option<String>` deployment/build_id. Call `to_internal::poll_request`, verify QueueKey fields match.

3. **Broker routing isolation** (Property 4): Generate two QueueKeys sharing namespace/task_queue/task_kind but with different deployment/build_id. Publish a task to one, poll on the other, verify no delivery. Poll on the matching key, verify delivery.

4. **Versioned task holding** (Property 5): Generate a versioned QueueKey and task. Publish without a waiting poller. Then poll with matching key, verify the held task is delivered.

5. **Kernel dispatch version propagation** (Property 6): Generate a `WorkflowState` with random deployment/build_id. Run the kernel through a workflow task schedule path, verify the emitted `DispatchOp` QueueKey carries the state's values. For activity dispatch, generate activity-level overrides and verify fallback logic.

6. **Activity retry version preservation** (Property 7): Generate an activity with non-None deployment/build_id in its QueueKey. Fail it, trigger retry, verify the retry dispatch QueueKey preserves the original values.

### Unit Tests (example-based)

- Edge layer: empty-string deployment/build_id maps to `None`.
- Broker: unversioned task not delivered to versioned poller (and vice versa) — concrete example with specific deployment values.
- Kernel: workflow with `None` deployment produces `None` in dispatch op (regression guard for the current behavior).
- Activity retry: verify the specific bug fix where `retry_activity_task` previously hardcoded `deployment: None, build_id: None`.

### Integration Tests

- End-to-end: start a versioned workflow, poll with matching deployment/build_id, complete the workflow task, schedule an activity, poll activity with matching key, complete it. Verify the full lifecycle works with version metadata threaded through.
- Isolation: start two workflows on the same task queue but different deployments. Verify each worker only receives tasks for its deployment.
