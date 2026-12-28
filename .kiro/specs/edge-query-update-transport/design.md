# Design Document: Edge Query & Update Transport

## Overview

This design wires the runtime's existing query dispatch and update lifecycle through the edge/gRPC layer so that queries and updates flow end-to-end between SDK clients and workers via the standard Temporal protocol.

The core correctness invariant: **once a state-mutating operation (signal, update, etc.) has been acknowledged to the client, a subsequent consistent query must not be evaluated against pre-mutation workflow state.** This is enforced by a run-local consistent-query registry with a read barrier, matching Temporal's `QueryRegistry` on mutable state.

### What Exists Today (Implemented)

The following transport plumbing is already implemented and working:

- `PendingQueryStore` — retains the oneshot senders of query tasks between poll and completion, keyed by task token then query ID
- Edge DTO extensions — `queries`, `messages`, `query_results` fields on poll/completion DTOs
- Proto translation — `queries` map (field 14), `query_results` (field 8), `messages` (field 15/11) serialization and deserialization
- Query draining from broker during poll response construction
- Query result routing from `RespondWorkflowTaskCompleted`
- Legacy `RespondQueryTaskCompleted` support
- Update message construction and response routing
- `PollWorkflowExecutionUpdate` long-poll
- `RespondWorkflowTaskCompletedResponse.workflow_task` field for eager WFT return

### What Needs to Change

The current implementation buffers queries in the broker's query queue, where any poller can drain them independently. This is architecturally wrong — it allows queries to be evaluated against stale state when a WFT is in progress. The fix is to replace broker-based query buffering with a **run-local `BufferedQueryRegistry`** that enforces a read barrier on each query.

## Architecture

### Query Flow (Target)

```mermaid
sequenceDiagram
    participant Client
    participant Edge as Edge Layer
    participant Runtime
    participant Registry as BufferedQueryRegistry
    participant Worker

    Client->>Edge: QueryWorkflow(query_type, args)
    Edge->>Runtime: query_workflow(execution, query_type, args)
    Runtime->>Runtime: Read run state, capture required_barrier = last_event_id

    alt No pending/started WFT (run is quiescent)
        Runtime->>Runtime: Dispatch through direct query-only path
        Runtime-->>Edge: awaits query result
    else WFT pending or started
        Runtime->>Registry: buffer(run_key, query_id, payload, required_barrier, response_tx)
        Runtime->>Runtime: Read run state again, dispatch directly if the WFT has ended
        Runtime-->>Edge: awaits oneshot rx
    end

    Worker->>Edge: PollWorkflowTaskQueue
    Edge->>Runtime: poll_workflow_task → real WFT
    Edge->>Registry: copy queries where required_barrier ≤ task history barrier
    Edge-->>Worker: PollResponse{queries: {qid: WorkflowQuery}, history, messages}

    Worker->>Edge: RespondWorkflowTaskCompleted{query_results: {qid: result}}
    Edge->>Runtime: complete_workflow_task(completion, answers)
    Runtime->>Runtime: the run's lane commits
    Runtime->>Registry: send the answers to their callers

    alt Run quiescent, no new WFT
        Runtime->>Registry: drain remaining queries with satisfied barriers
        Runtime->>Runtime: dispatch through direct query-only path
    else New WFT created
        Note over Registry: Queries stay buffered for next WFT
    end

    Edge-->>Runtime: oneshot delivers result
    Runtime-->>Client: QueryResult
```

### Update Flow (Unchanged)

```mermaid
sequenceDiagram
    participant Client
    participant Edge as Edge Layer
    participant Runtime
    participant Registry as UpdateRegistry
    participant Worker

    Client->>Edge: UpdateWorkflowExecution(update_id, name, input)
    Edge->>Runtime: update_workflow(execution, update_id, ...)
    Runtime->>Registry: register(run_key, update_id, complete_tx)
    Runtime-->>Edge: awaits oneshot rx

    Worker->>Edge: PollWorkflowTaskQueue
    Edge->>Registry: drain pending updates for run_key
    Edge->>Edge: construct protocol.v1.Message with update.v1.Request body
    Edge-->>Worker: PollResponse{messages: [Message{update.v1.Request}]}

    Worker->>Edge: RespondWorkflowTaskCompleted{messages: [Message{update.v1.Response}]}
    Edge->>Edge: extract protocol_instance_id = update_id
    Edge->>Registry: notify(run_key, update_id, resolution)
    Registry-->>Runtime: oneshot delivers UpdateResolution
    Runtime-->>Client: UpdateOutcome
```

### Design Decisions

1. **Consistent queries live with the run, not in the broker.** A broker is a good abstraction for workflow tasks, activity tasks, and delivery. It is a bad abstraction for consistent query waiters. Consistent queries need a run-local registry with a waiter/future, the query payload, a required state barrier, delivery status, and cancellation cleanup. This matches Temporal's `QueryRegistry` on mutable state.

2. **Each buffered query carries a `required_barrier`.** When a query is accepted, the runtime captures `required_barrier = current last_event_id`. A query may only be delivered on a task whose worker-visible state is guaranteed to include at least that barrier. This makes the consistency rule crisp: if the delivery task's history snapshot is too old, do not deliver the query; if it is new enough, piggybacking is safe; if no task is new enough yet, keep buffering.

3. **Piggybacking is only safe when the WFT hasn't been started.** Piggybacking a query onto a real WFT is safe only if that WFT has not already been handed to a worker. If a WFT has already been started and is executing on a worker, the server cannot retroactively add the query to that in-flight task payload. In that case, the query must remain buffered until the WFT completes.

4. **Eager return is gated by authoritative run state.** After WFT completion, if the run is quiescent (no pending/started WFT) and `return_new_workflow_task` is true, the edge may return an inline query-only WFT with empty history and `started_event_id=0`. If a new WFT was created by the completion (e.g., from a signal), queries stay buffered — they ride on the next real WFT. The decision is based on authoritative run state, not broker visibility.

5. **Direct query dispatch when quiescent.** When no WFT is pending/started and the run has completed at least one WFT, queries can be dispatched directly through the query-only path. The worker evaluates against cached state (sticky) or replays full history (non-sticky). This matches Temporal's "unblocked" query path.

6. **`ScheduleQueryTask` is a design smell.** Temporal's API surface suggests two query delivery modes: piggyback on an existing WFT (`queries`), or deliver a separate query-only task (`query` via `RespondQueryTaskCompleted`). Neither requires minting new WFT history events. The current `ScheduleQueryTask` kernel command creates unnecessary history churn and should be replaced incrementally. For now, the `BufferedQueryRegistry` + direct dispatch path avoids this for the common case.

7. **Update messages use `google.protobuf.Any` wrapping.** (Unchanged from current implementation.)

8. **Result routing is by ID, tolerant of missing channels.** (Unchanged from current implementation.)

9. **Legacy query replies.** Only the first reply with a live waiter succeeds. Replaying the same token at another node forwards it once and returns `NOT_FOUND`, “query task not found, or already expired” (`service/matching/matching_engine.go:1190-1208 @ v1.32.0`). A permanent claim failure reaches the caller without issuing a token. A transient claim failure drops its sender and permits another normal attempt.

10. **Direct query tokens.** A token identifies the namespace, poll queue and a fresh task ID. It stays with the queue home that matched the worker. Tokeira reads its opaque token at the two UUID boundaries so a queue such as `orders:west` remains intact. Missing bytes, unreadable bytes and a decoded token missing a queue or task ID have distinct invalid argument errors (`common/rpc/interceptor/namespace_validator.go:324-341`, `service/frontend/workflow_handler.go:2924-2930`, `service/frontend/errors.go:8-9 @ v1.32.0`).

### Query deadlines

A query with no caller deadline has thirty seconds. A two-second deadline gives it two seconds. A ninety-second deadline gives it thirty. The frontend passes its context to history and reports deadline expiry as “query timed out before a worker could process it” (`service/frontend/workflow_handler.go:3280-3291 @ v1.32.0`). History adds a thirty-second timeout and normal matching inherits it with a one-minute cap (`client/client_bean.go:60,242`, `client/history/client_gen.go:747-756`, `client/history/client.go:34,287-289`, `client/matching/client.go:31,326-329,457-459 @ v1.32.0`). Every retry uses the remaining time.

The sticky worker gets its own window (`common/rpc/context.go:35-38`, `service/history/api/queryworkflow/api.go:362-398 @ v1.32.0`). A caller can time out at one second while a worker answers at two. The matching client limits the attempt to one minute even if the worker asks for longer (`common/resource/fx.go:336-341`, `client/client_bean.go:242`, `client/matching/client.go:31,326-329,457-459 @ v1.32.0`). An answer before the sticky deadline preserves the affinity. Silence through that deadline triggers a guarded reset. Shutdown ends the attempt immediately. A caller still waiting receives `UNAVAILABLE` with “buffered query cleared, please retry”. Only a live caller can start normal delivery.

The home checks for a poll one second before the matching deadline. This also applies to sticky offers that pass the initial availability check but still lack a match. Sticky queues have no forwarder (`common/tqid/task_queue_id.go:308-315`, `service/matching/physical_task_queue_manager.go:242-255 @ v1.32.0`). For example, a query with two seconds and no recent worker receives `FAILED_PRECONDITION` at one second. A query with half a second can match a waiting worker first, even if the poll began 25 seconds ago. Otherwise it checks at once. The selected physical queue must have seen a poll start in the last twenty seconds, including exactly twenty seconds ago. A recent poll or a claim leaves the entire remaining time for the answer. A new home knows only its own polls. A home on 0.9.1 cannot report this error and the call can reach its deadline (`service/matching/pri_matcher.go:452-479,496-500`, `service/matching/matcher_data.go:281-307,322-328,603-607`, `service/matching/physical_task_queue_manager.go:41`, `common/dynamicconfig/constants.go:1456-1460`, `service/matching/matcher.go:50 @ v1.32.0`). Other queues keep answering. Startup and takeover do no additional work.

## Key Invariants

### Barrier-Release Condition (Single Sentence)

A buffered query with `required_barrier = B` may be delivered to a worker if and only if the delivery task's worker-visible history includes event `B`, AND no started-but-not-yet-completed workflow task exists whose completion could produce events that the query's caller would expect to observe.

In other words: the query is released when `observable_last_event_id ≥ required_barrier` AND `started_wft_count == 0` for the run at the moment of attachment. A pending-but-not-started WFT is fine — the query will be attached when that WFT is started (poll response built). A started WFT blocks release because its completion may produce new events the query should see.

### Lifecycle and Cleanup Rules for BufferedQueryRegistry Entries

| Event | Behavior |
|---|---|
| **Query caller timeout / cancellation** | The `query_workflow` future is cancelled or the deadline expires. The runtime removes the entry from the `BufferedQueryRegistry` via `remove(run_key, query_id)`. The oneshot `response_tx` is dropped, which causes the caller's `response_rx` to resolve with a channel-closed error (translated to a timeout error by the runtime). |
| **Run close (completed / failed / terminated / cancelled / continued-as-new / timed out)** | After the commit that closes the run, its lane sends each buffered query to a worker through the direct query-only path. The worker answers it from the closed run's history, as in Temporal. If no workflow task has ever completed, no worker can answer. The caller then gets `UNAVAILABLE`, and `Workflow execution closed before WorkflowTaskStarted event` when it asks again. |
| **Worker crash / WFT timeout** | The started WFT times out and the runtime schedules a new WFT (or the run becomes quiescent if no retry). If a new WFT is scheduled, buffered queries stay in the registry and ride on it. If none is, the commit sends them to a worker directly. No special cleanup is needed because queries are not tied to a specific WFT; they are tied to the run. |
| **Abandoned poll (poller disconnects before completion)** | The queries of a WFT stay in the `BufferedQueryRegistry` while a worker has it. If the worker never completes the WFT (abandoned poll / network failure), the WFT times out, and the next one carries them. |
| **The worker hangs up during its completion** | The run's lane finishes the commit and settles the queries, whether or not the worker's call still waits. Answered queries get their answers, and the others follow the rules of this table. |
| **Deletion** | A query still waiting for a workflow task returns `NOT_FOUND` with the workflow ID and the resolved run ID when deletion clears the buffer. A direct offer stays with matching. A worker claiming it after deletion gets an empty poll and the caller gets the same `NOT_FOUND` ([query dispatch](../runtime-query-dispatch/design.md)). |
| **The run's shard leaves the server** | The caller's wait ends at once with `UNAVAILABLE`, `buffered query cleared, please retry`, and the entry is removed. That includes a query that a worker already has. The worker's later answer to it is discarded (`runtime-sweeper-recovery` Requirement 15). |
| **Server restart** | The `BufferedQueryRegistry` is in-memory and non-durable. On restart, all buffered queries are lost. Query callers experience timeouts and retry. This matches Temporal's behavior — the `QueryRegistry` is also in-memory on mutable state and lost on shard movement. |

### Fast-Path Preservation for Idle Runs

Phase 2 **preserves** the query-only fast path for fully idle runs. The decision tree at query acceptance time is:

1. Read authoritative run state.
2. If `pending_workflow_task.is_none()` AND `started_workflow_task.is_none()` AND the run has completed at least one WFT:
   → **Fast path**: dispatch the query directly through the broker's query-only delivery (legacy `query` field or direct matching). The query does NOT enter the `BufferedQueryRegistry`. This is the common case for queries on idle workflows.
3. Otherwise:
   → **Buffered path**: place the query in the `BufferedQueryRegistry` with `required_barrier = last_event_id`. The query waits for a WFT whose history satisfies the barrier.

The fast path is safe because: if no WFT is pending or started, no in-flight mutation can produce events the query should observe. The run's `last_event_id` at query acceptance time IS the latest committed state, and the worker (if sticky-cached) or the full history (if non-sticky) will reflect exactly that state.

The `BufferedQueryRegistry` is only used when there is an in-flight or pending WFT that could produce events between the query's acceptance and its evaluation. Once all queries go through the registry, they are subject to the barrier-release condition above.

## Components and Interfaces

### 1. BufferedQueryRegistry (New)

A run-local in-memory registry of consistent query waiters.

```rust
/// A buffered consistent query waiting for delivery.
pub struct BufferedQuery {
    pub query_id: String,
    pub query_type: String,
    pub query_args: Payloads,
    /// The minimum last_event_id the delivery task must observe.
    pub required_barrier: i64,
    /// One-shot response channel back to the QueryWorkflow caller.
    pub response_tx: oneshot::Sender<anyhow::Result<QueryResult>>,
}

/// Run-local registry of buffered consistent queries.
pub struct BufferedQueryRegistry {
    inner: Arc<Mutex<HashMap<RunKey, VecDeque<BufferedQuery>>>>,
}

impl BufferedQueryRegistry {
    pub fn new() -> Self { ... }

    /// Buffer a query for a run. Returns Err if the per-run limit is exceeded.
    pub fn buffer(
        &self,
        run_key: RunKey,
        query: BufferedQuery,
    ) -> Result<(), BufferedQuery> { ... }

    /// Drain queries whose required_barrier is satisfied by the given barrier.
    /// Returns the drained queries; leaves unsatisfied queries in the registry.
    pub fn drain_satisfied(
        &self,
        run_key: RunKey,
        observable_barrier: i64,
    ) -> Vec<BufferedQuery> { ... }

    /// Drain ALL remaining queries for a run (e.g., for direct dispatch
    /// when the run is quiescent and the barrier is satisfied).
    pub fn drain_all(&self, run_key: RunKey) -> Vec<BufferedQuery> { ... }

    /// Remove a specific query (e.g., on timeout/cancellation).
    pub fn remove(&self, run_key: RunKey, query_id: &str) -> Option<BufferedQuery> { ... }

    /// Check if any queries are buffered for a run.
    pub fn has_buffered(&self, run_key: RunKey) -> bool { ... }
}
```

The registry is held by the runtime (or the `WorkflowService`). It replaces the broker's query queue for consistent query buffering.

### 2. PendingQueryStore

Retains the oneshot senders of query tasks between poll response construction and `RespondQueryTaskCompleted`. Keyed by task token bytes, then by query ID. The queries that a workflow task carries are not here. They stay in the `BufferedQueryRegistry` until the run's lane settles them, so a worker's call that is lost takes no query along.

```rust
pub struct PendingQueryStore {
    inner: Arc<Mutex<PendingQueries>>,
}

struct PendingQueries {
    tasks: HashMap<Vec<u8>, HashMap<String, QueryResponseSender>>,
    left: usize, // callers that have left since the last sweep
}
```

Each matching attempt owns its waiter until the worker replies or the attempt ends (`service/matching/matching_engine.go:1137-1140 @ v1.32.0`). When the worker takes a task, the edge registers the token and gives the matching attempt a `WaitingCaller` guard. The guard outlives the reply receiver, including when a sticky attempt continues after the public call ends. Its release counts one departure and allows a sweep to collect closed channels.

- **Cost.** A sweep looks at every entry, so it runs once the departures since the last one reach a sixteenth of the tasks in the store. Each departure pays for about sixteen looks, however many callers wait.
- **Bound.** Each attempt leaves at most one entry behind, so those left over never pass a sixteenth of the store. When no attempt waits, the store is empty.
- **An attempt that ends first.** The home skips registration if the channel is closed because the last sweep may already have run.

### 3. Edge DTO Extensions (Existing, Extended)

#### RespondWorkflowTaskCompletedResponse

```rust
pub struct RespondWorkflowTaskCompletedResponse {
    pub transition_seq: u64,
    pub last_event_id: i64,
    pub execution_status: ExecutionStatus,
    pub new_run_id: Option<RunId>,
    pub was_duplicate: bool,
    /// Inline query-only WFT for eager return (empty history + queries).
    pub workflow_task: Option<PollWorkflowTaskQueueResponse>,
}
```

All other DTOs remain as currently implemented.

### 4. WorkflowService Changes

#### query_workflow (Runtime)

```
1. Resolve the run
2. Read authoritative run state
3. Capture required_barrier = current last_event_id
4. If no pending/started WFT and run has completed ≥1 WFT:
     → dispatch through direct query-only path
5. Else:
     → buffer in BufferedQueryRegistry
     → read the run again; if step 4 now holds, take the query out and dispatch it directly
     → await oneshot response
```

The second read closes the gap between the first one and the buffer. A commit that ends the task inside that gap finds no query to settle. v1.32.0 reads and buffers under the workflow's lock (`service/history/api/queryworkflow/api.go:190-204 @ v1.32.0`).

#### poll_workflow_task_queue (Edge)

```
1. Poll runtime for a real WFT (no query-only tasks from broker)
2. Build poll response with history
3. Determine observable_barrier = last event ID in the response history
4. Snapshot BufferedQueryRegistry: queries where required_barrier ≤ observable_barrier
5. Add each to the response queries map under its query ID; its response_tx stays in the registry
6. Drain UpdateRegistry for pending updates → messages
7. Return response
```

#### respond_workflow_task_completed (Edge)

```
1. Translate query_results into answers by query ID
2. Route update messages to UpdateRegistry
3. If query-only completion (logical_seq=0): skip command processing, return
4. Commit WFT completion via runtime, which takes the answers along
```

#### Rejection at admission

The caller can ask to learn the run's status instead of waiting for a worker. For example, `NOT_OPEN` on a terminated run returns `TERMINATED` even before its first poll. Edge carries field 4 to the runtime. Only the two named rejection values select closed runs, and pause always rejects. There is no additional read, write or wait (`service/history/api/queryworkflow/api.go:88-119 @ v1.32.0`).

The resolved run and the decision stay fixed. A second read to catch a missed commit checks readiness and pause. A query already admitted with `NOT_OPEN` can still receive a worker's answer after completion, including when the worker that completed the run left the query unanswered (`service/history/api/queryworkflow/api.go:211-260 @ v1.32.0`).

#### Settling the queries after a commit (Runtime)

The run's lane does this after every commit, before it answers the command. The state that it has just committed is the authoritative one.

```
1. If the commit ended the started WFT: send each answer to the caller of its query ID
2. If the run has a pending/started WFT: the other queries stay buffered
3. Else if the run has completed ≥1 WFT:
     → dispatch the queries through direct query-only path, in a task of its own
4. Else if the run is closed: drop the queries, so that their callers ask again
5. Else: the queries wait for the run's first WFT
```

v1.32.0 does this when a worker completes its task (`handleBufferedQueries`, `service/history/api/respondworkflowtaskcompleted/api.go:768,1018-1112 @ v1.32.0`). Here every commit counts, because a timeout, a termination or a reset can also leave a run without a WFT.

### 5. Update Message Construction (Existing, Unchanged)

(Same as current implementation — `build_update_request_message` and `extract_update_resolution`.)

## Data Models

| Type | Location | Purpose |
|---|---|---|
| `BufferedQueryRegistry` | `tokeira-runtime` | Run-local registry of consistent query waiters with barriers |
| `BufferedQuery` | `tokeira-runtime` | A single buffered query entry with payload and barrier |
| `QueryAnswers` | `tokeira-runtime` | A worker's answers to the queries of its workflow task, by query ID |
| `PendingQueryStore` | `tokeira-edge` | Retains the oneshot senders of query tasks between poll and completion |
| `WorkflowQueryDto` | `tokeira-edge/translate` | Edge DTO for a query in the poll response |
| `QueryResultDto` | `tokeira-edge/translate` | Edge DTO for a query result in the completion |
| `ProtocolMessageDto` | `tokeira-edge/translate` | Edge DTO for a protocol message (update request/response) |

## Correctness Properties

### Property 1: Query barrier consistency

*For any* query accepted with `required_barrier = B`, the query SHALL NOT be delivered on any task whose observable history barrier is less than `B`. *For any* task with observable barrier `≥ B`, the query MAY be delivered.

**Validates: Requirements 1.1, 2.1, 2.2, 2.3**

### Property 2: Query attachment preserves fields

*For any* set of `BufferedQuery` entries with arbitrary `query_type` strings and `query_args` payloads, when attached to a poll response, the resulting `queries` map SHALL contain an entry for each query whose `WorkflowQuery` has the exact same `query_type` and `query_args`.

**Validates: Requirements 2.5, 8.1**

### Property 3: PendingQueryStore insert/take round-trip

*For any* set of query IDs and oneshot senders inserted into the `PendingQueryStore`, taking each query ID back SHALL return the original sender while its matching attempt waits. *For any* order in which attempts end, no live attempt SHALL lose its entry, and the store SHALL be empty once none waits.

**Validates: Requirements 2.6, 2.8, 3.1**

### Property 4: Query result routing delivers correct results

*For any* set of `QueryResultDto` entries (mix of `Answered` with arbitrary payloads and `Failed` with arbitrary error messages), when routed by query ID, each retained oneshot channel SHALL receive the corresponding `QueryResult` with matching variant and content. Entries with no matching channel SHALL be silently discarded.

**Validates: Requirements 3.1, 3.2, 3.3, 3.5**

### Property 5: Post-completion quiescence check

*For any* WFT completion that creates a new pending WFT, buffered queries SHALL NOT be dispatched eagerly or directly. *For any* WFT completion that leaves the run quiescent, buffered queries with satisfied barriers SHALL be dispatchable.

**Validates: Requirements 4.1, 4.2, 4.3, 5.4**

### Property 6: Update message construction preserves fields

*For any* update with arbitrary `update_id`, `update_name`, and `input` payloads, the constructed `protocol.v1.Message` SHALL have `protocol_instance_id` equal to the `update_id`, and the `body` SHALL unpack to an `update.v1.Request` whose `Meta.update_id` and `Input.name` and `Input.args` match the original values.

**Validates: Requirements 6.1, 6.2**

### Property 7: Update response routing delivers correct resolution

*For any* update response `protocol.v1.Message` (Acceptance, Rejection with arbitrary failure message, or Response with arbitrary success payloads or failure), when routed through the `UpdateRegistry` by `protocol_instance_id`, the waiting caller SHALL receive the correct `UpdateResolution` variant with matching content. Messages with no matching registry entry SHALL be silently discarded.

**Validates: Requirements 7.1, 7.2, 7.3, 7.4, 7.5**

### Property 8: Query proto round-trip

*For any* valid query ID, query type, and payloads, serializing a `WorkflowQueryDto` into the proto `queries` map and then deserializing a matching `WorkflowQueryResult` back into a `QueryResultDto` SHALL preserve the query ID, result type, and answer payloads.

**Validates: Requirements 10.1, 10.2, 10.3, 10.4**

### Property 9: Update message proto round-trip

*For any* valid update ID and protocol instance ID, serializing a `ProtocolMessageDto` into a proto `protocol.v1.Message` and deserializing it back SHALL preserve the `id`, `protocol_instance_id`, `body` bytes, and `sequencing_event_id`.

**Validates: Requirements 11.1, 11.2, 11.3, 11.4**

## Error Handling

| Scenario | Behavior |
|---|---|
| Query caller times out before worker responds | `BufferedQueryRegistry` entry removed; `PendingQueryStore` entry dropped; worker's `query_results` entry silently discarded |
| Buffered query count exceeds per-run limit | Query rejected with error |
| Update caller times out before worker responds | The caller is taken off the `UpdateRegistry` entry; the update stays, and the worker's response is recorded |
| The run's shard leaves the server while a caller waits | An accepted update answers with its stage; any other update, and a buffered query, answers `UNAVAILABLE` at once (`runtime-sweeper-recovery` Requirement 15) |
| Worker returns `query_results` for unknown query ID | Silently discarded |
| Worker returns update response for unknown update ID | Silently discarded |
| `query_results` entry has `QUERY_RESULT_TYPE_FAILED` | Translated to `QueryResult::Failed { message }` |
| Update response message has `outcome::Value::Failure` | Translated to `UpdateResolution::Rejected { failure }` |
| Proto deserialization failure on `protocol.v1.Message` body | Log warning, skip the message |
| `RespondQueryTaskCompleted` for timed-out query | Return success (empty response) |
| Completion with `query_results` but no commands | Query-only completion; skip command processing |

## Testing Strategy

### Property-based tests (proptest, 100 iterations each)

1. **Property 1** — Generate random `(required_barrier, observable_barrier)` pairs. Verify `drain_satisfied` only returns queries where `required_barrier ≤ observable_barrier`.

2. **Property 2** — Generate random query payloads. Attach to poll response. Verify all fields preserved.

3. **Property 3** — Generate random query IDs. Insert/take round-trip through `PendingQueryStore`. Verify senders are usable.

4. **Property 4** — Generate random `QueryResultDto` entries. Route them by query ID. Verify correct delivery and silent discard of orphans.

5. **Property 5** — Generate random completion outcomes (with/without new WFT). Verify buffered queries are dispatched only when quiescent.

6-9. — (Same as current property tests for update message construction, update response routing, query proto round-trip, update message proto round-trip.)

### Integration tests

- Signal → Query ordering: signal(5) then query(get_counter) returns 5 (the core invariant)
- End-to-end query on idle workflow
- End-to-end update (completed, rejected, accepted wait policy)
- A query handler leaves the workflow unchanged. A separate cache reset adds no history event.
- Buffered query count limit enforcement
