# Design Document: Edge Batch Operations Transport

## Overview

This design implements the Batch Operations Transport layer for Tokeira — 4 gRPC handlers for Temporal's batch operations feature, plus what they need of the stored batch and its execution engine. Batch operations allow operators to perform bulk actions (terminate, cancel, signal, delete, reset) on workflow executions matching a visibility query or an explicit execution list.

Batches are stored by `tokeira-storage`. Proto translation and the execution engine live in `tokeira-edge`. The engine needs `VisibilityApi` (for workflow discovery) and `WorkflowService` (for the operations themselves), both of which are edge-layer types, so placing it in the runtime would create a crate cycle.

The stored record, the lease under which one node works a batch, the page loop, the pace and the way targets reach other nodes are designed in [v132 Batch Operations and Workers](../v132-batch-operations-and-workers/design.md#durable-batches-requirement-17). This document covers the handlers and the operations.

### Phased Delivery

| Phase | Scope | Handlers |
|-------|-------|----------|
| 1 | Batch store, start handler, proto translation | `start_batch_operation` |
| 2 | Execution engine (visibility iteration, operation dispatch, progress tracking, rate limiting) | — |
| 3 | Lifecycle handlers | `stop_batch_operation`, `describe_batch_operation`, `list_batch_operations` |

## Architecture

```mermaid
graph TD
    SDK["SDK Client"] -->|gRPC| GH["gRPC Handlers<br/>(workflow_service.rs)"]

    subgraph "tokeira-edge"
        GH
        PT["Proto Translation<br/>(batch.rs)"]
        GH -->|translate| PT
        BEE["BatchHost and its jobs<br/>(one task per batch worked here)"]
        BEE -->|operations| WS["WorkflowService"]
        BEE -->|list and count workflows| VIS["VisibilityApi"]
        GH -->|start, stop, describe, list| BEE
    end

    subgraph "tokeira-runtime"
        RT["TokeiraRuntime"]
        WS -->|delegates| RT
    end

    subgraph "tokeira-storage"
        BS["BatchOperationRepository"]
    end

    BEE -->|request, progress, lease| BS
```

### Key Design Decisions

1. **A stored batch** — a batch is a row in the store and outlives the node that accepted it. Any node starts, stops, describes and lists it.

2. **One task per batch** — the node that works a batch runs one task for it, which ends with the batch or when the node lets go of it.

3. **A stop is a write** — `stop_batch_operation` ends the batch in the store. The node that works it sees that at its next write or within a second, and starts nothing more.

4. **Progress by page** — the counts move when a page of targets has been finished, together with the place of the next page.

5. **A fixed pace** — a batch begins at most 50 operations a second. `max_operations_per_second` is ignored, as `1.32.0` ignores it (`service/worker/batcher/activities.go:448-450 @ v1.32.0`).

6. **Operations through internal dispatch methods** — the engine calls internal `WorkflowService` batch-dispatch methods for terminate, cancel, signal, delete, and reset. They are separate from the public gRPC-facing methods, so they reuse the checks made when the batch was started and honor explicit run IDs.

7. **Discovery through `WorkflowService`** — the engine pages through the edge's own workflow list. For explicit execution lists, it iterates the stored list directly.

8. **Internal dispatch context (no re-authentication)** — each call takes a `BatchDispatchContext` built from the stored batch: the namespace, the starter's identity, the principal that its events carry, and the request ID that every attempt at this target shares. The methods don't call `interceptors.begin` again. They perform only the operation-specific run-resolution and mutation work.

## Components and Interfaces

### The stored batch

`BatchOperationRepository` (`crates/tokeira-storage/src/batch_operation.rs`) is the store. `BatchHost` (`crates/tokeira-edge/src/batch_engine/host.rs`) is what the handlers call:

| Method | Description |
|--------|-------------|
| `start` | Stores a new batch and begins to work it. Answers whether the job ID was free. |
| `stop` | Ends a running batch with the caller's reason and identity. Answers whether there was one to stop. |
| `describe` | The batch's `BatchOperationSnapshot`, or none. |
| `list` | One page of a namespace's batches and the token of the next. |

`BatchOperationSnapshot` and `BatchOperationInfo` (`crates/tokeira-runtime/src/batch.rs`) are the views that translation reads.

### Operation dispatch

`apply_operation` (`crates/tokeira-edge/src/batch_engine.rs`) makes one call for one workflow. It matches on `BatchOperationParams` and calls the operation's `*_workflow_batch_internal` method with the dispatch context, the exact `WorkflowExecutionRef` and the operation's own parameters. For a reset by type it first resolves the event to reset to, from that run's history.

### Proto Translation

New file: `crates/tokeira-edge/src/translate/batch.rs`

| Function | Direction | Description |
|----------|-----------|-------------|
| `start_batch_request_to_edge()` | proto → domain | Parse `StartBatchOperationRequest` into creation params |
| `describe_batch_response_to_proto()` | domain → proto | Build `DescribeBatchOperationResponse` from `BatchOperationSnapshot` |
| `list_batch_response_to_proto()` | domain → proto | Build `ListBatchOperationsResponse` from `Vec<BatchOperationInfo>` |
| `batch_operation_type_to_proto()` | domain → proto | Map internal `BatchOperationType` to proto enum |
| `batch_operation_state_to_proto()` | domain → proto | Map internal `BatchOperationState` to proto enum |

### Integration with WorkflowService

`WorkflowService` holds an `Arc<BatchHost>`, which the engine builds with the node's store, name, start limit and connection to its peers. The `start_batch_operation` handler:
1. Translates the proto request
2. Validates inputs (non-empty job_id, presence of query/executions, presence of operation variant)
3. Stores the batch, or answers `ALREADY_EXISTS`
4. Begins to work it
5. Returns success

## Data Models

The stored forms are in [Durable batches](../v132-batch-operations-and-workers/design.md#the-record).

### BatchOperationState Lifecycle

```mermaid
stateDiagram-v2
    [*] --> Running: start_batch_operation
    Running --> Completed: all workflows processed
    Running --> Failed: stop_batch_operation
    Running --> Failed: visibility refuses the query
    Completed --> [*]: the namespace's retention passes
    Failed --> [*]: the namespace's retention passes
```


## Correctness Properties

*A property is a characteristic or behavior that should hold true across all valid executions of a system — essentially, a formal statement about what the system should do. Properties serve as the bridge between human-readable specifications and machine-verifiable correctness guarantees.*

### Property 1: Batch store CRUD correctness

*For any* store of batches: (a) creating a batch and then describing it returns a snapshot with matching job_id, namespace_id, operation_type, state, identity, and reason; (b) creating a batch with an existing (namespace_id, job_id) returns `ALREADY_EXISTS`; (c) describing or stopping a non-existent (namespace_id, job_id) returns `NOT_FOUND`.

**Validates: Requirements 1.1, 1.3, 1.4**

### Property 2: Progress counter accuracy

*For any* batch operation that processes N workflows where S succeed and F fail (S + F = N), after the engine completes: `total_operation_count` SHALL equal N, `complete_operation_count` SHALL equal S, and `failure_operation_count` SHALL equal F.

**Validates: Requirements 1.5, 4.8, 4.9, 4.10**

### Property 3: Proto translation round-trip for batch types

*For any* two different internal `BatchOperationType` values, or `BatchOperationState` values, their proto values SHALL differ and SHALL be the ones the API defines for them. *For any* valid `BatchOperationSnapshot`, converting to a `DescribeBatchOperationResponse` proto SHALL preserve all modeled fields (job_id, state, start_time, close_time, counters, identity, reason).

**Validates: Requirements 3.1, 3.2, 3.3, 3.5, 3.6**

### Property 4: Proto validation rejects invalid inputs

*For any* `StartBatchOperationRequest` proto with an empty job_id, or missing operation variant, or missing both visibility_query and executions, the translation function SHALL return an error rather than silently defaulting.

**Validates: Requirements 3.4**

### Property 5: Pagination completeness

*For any* set of batch operations in a namespace and *for any* page size, iterating through all pages using `next_page_token` SHALL return every batch operation exactly once with no duplicates and no omissions. Each `BatchOperationInfo` SHALL include `job_id`, `state`, `start_time`, and `close_time`.

**Validates: Requirements 9.1, 9.2, 9.3, 9.4, 9.5**

### Property 6: Only a running batch can be stopped

*For any* batch operation in a terminal state (`Completed` or `Failed`), calling `stop` SHALL return `NOT_FOUND` and change nothing.

**Validates: Requirements 7.3**

## Error Handling

### Batch Store Errors

| Error | gRPC Status | Trigger |
|-------|-------------|---------|
| Batch operation already exists | `ALREADY_EXISTS` | `start_batch_operation` with existing job_id in namespace |
| Batch operation not found | `NOT_FOUND` | describe/stop on non-existent (namespace_id, job_id) |
| Batch operation already ended | `NOT_FOUND` | stop on a batch in a terminal state |
| A call to the store fails | `UNAVAILABLE` | any of the four handlers |
| The node has no connection to the store left | `RESOURCE_EXHAUSTED` | any of the four handlers, after a second |

### Handler Validation Errors

| Handler | Error | gRPC Status |
|---------|-------|-------------|
| `start_batch_operation` | Empty job_id | `INVALID_ARGUMENT` |
| `start_batch_operation` | Missing visibility_query and executions | `INVALID_ARGUMENT` |
| `start_batch_operation` | Missing operation variant | `INVALID_ARGUMENT` |
| `describe_batch_operation` | Missing namespace or job_id | `INVALID_ARGUMENT` |
| `stop_batch_operation` | Missing namespace or job_id | `INVALID_ARGUMENT` |

### Execution Engine Errors

| Error | Behavior |
|-------|----------|
| Individual operation fails | Retry it, then count it in `failure_operation_count` and continue. A workflow that no longer exists counts as complete |
| Visibility refuses the query as invalid | Set state to `Failed`, record `close_time` |
| Visibility fails otherwise | Wait and ask again |
| The batch was stopped or deleted, or the node lost its lease | Begin nothing more. The record is already as it should be |

## Testing Strategy

| Tests | What they cover |
|-------|-----------------|
| `crates/tokeira-edge/src/translate/batch.rs` | Properties 3 and 4, and the wire form of each operation and of the list |
| `crates/tokeira-edge/src/batch_engine/tests.rs` | Properties 2 and 5: counts, retries, request IDs, pages and their order |
| `crates/tokeira-edge/tests/batch_operations.rs` | Properties 1 and 6 and each operation through the gRPC handlers, with one node and with several that share a store |
| `crates/tokeira-storage/src/batch_operation/tests.rs` | The store's contract, in memory and against DSQL |

Property-based tests use `proptest`, already a project dependency, with at least 100 cases each.
