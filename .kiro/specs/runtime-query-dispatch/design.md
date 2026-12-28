# Design Document: Query Dispatch

## Overview

Evaluating a query leaves workflow state and history unchanged. For example, a worker can return the current order status without a transition. Clearing the affinity of an unresponsive worker is a separate command.

The flow is:

1. Caller invokes `runtime.query_workflow(execution_ref, query_type, query_args, timeout)`.
2. Runtime resolves `ExecutionRef → RunKey` via the repository. Without a `run_id`, that is the workflow's latest run, open or closed.
3. Runtime loads the run state to obtain the task queue and sticky affinity.
4. Runtime creates a `QueryTask` with a oneshot response channel.
5. Runtime offers the `QueryTask` through the broker, first to the sticky worker if the run has one, and then on the normal queue.
6. Worker receives the `QueryTask`, evaluates the query, sends the result through the channel.
7. Runtime awaits the channel with timeout, returns the result to the caller.

Query tasks are transient: not deduplicated, not persisted to backlog, not swept on restart, and not recorded in history.

## Architecture

```mermaid
sequenceDiagram
    participant Caller
    participant Runtime
    participant Repo
    participant Broker
    participant Worker

    Caller->>Runtime: query_workflow(exec_ref, type, args, timeout)
    Runtime->>Repo: lookup_run(namespace, workflow_id, run_id?)
    Repo-->>Runtime: RunKey
    Runtime->>Repo: load_run(run_key)
    Repo-->>Runtime: LoadedRun::Existing(state)
    Note over Runtime: Build QueueKey from state.task_queue<br/>Read state.sticky for affinity
    Runtime->>Runtime: create oneshot channel
    Runtime->>Broker: offer_query(task, listing, sticky, hold)
    Broker->>Worker: deliver QueryTask (sticky-preferred)
    Worker->>Worker: evaluate query (read-only)
    Worker-->>Broker: send QueryResult via oneshot
    Broker-->>Runtime: QueryResult on receiver
    Runtime-->>Caller: Ok(QueryResult) or timeout error
```

### Design Decisions

**One worker poll for both kinds of work.** A worker waiting for a workflow task can also take a direct query (`service/matching/matching_engine.go:726-755 @ v1.32.0`). For example, the same poll can receive an order workflow's next task or a query for its current status. The queue wakes its polls for either kind of work. Query offers stay outside the workflow backlog and deduplication set.

**Deletion.** A buffered query of a deleted run returns `NOT_FOUND` with both IDs. For example, a query of workflow `order` without a run ID names the run it first found, even if a new run has started. Temporal fills in the run ID before buffering the query. Deletion removes the run and clears its context. The registry fails the query with `ErrBufferedQueryCleared`, and the history interceptor calls the handler again with that same run ID (`service/history/api/queryworkflow/api.go:52-73,261-270`, `service/history/deletemanager/delete_manager.go:184-203`, `service/history/workflow/context.go:145-151`, `service/history/workflow/query_registry.go:154-165`, `service/history/api/retry_util.go:12-18`, `service/history/fx.go:264-269`, `common/persistence/execution_manager.go:474-481 @ v1.32.0`).

Tokeira returns that answer directly when the termination for deletion commits. Waiting for removal would let the ordinary close path send the query to a worker. Only the operation that takes the entry from the buffer decides its answer. If the query enters after the lane cleared the buffer, its second read can find the run missing and return both IDs. An ordinary termination still releases the query to a worker. A direct offer stays with matching until the attempt ends or a worker claims it. A worker that claims it after deletion gets an empty poll and the caller gets `NOT_FOUND` with both IDs (`service/matching/matching_engine.go:726-742,1150-1156 @ v1.32.0`).

**One reply per attempt.** Matching keeps the reply channel and the worker token alive for the same window. A worker receives no token if the run was deleted or the home cannot decode the stored state or history. The caller receives the error and the worker receives an empty poll (`service/matching/matching_engine.go:734-755,1150-1156 @ v1.32.0`). If shutdown cancels a sticky attempt while the caller waits, the caller gets `UNAVAILABLE` with “buffered query cleared, please retry”. A dropped claim sender without a permanent error allows normal delivery to retry. A moved shard, unavailable store or lagging snapshot can recover at another attempt, so Tokeira retries these within the original time.

**Sticky query routing.** Only the named worker can claim the sticky offer. Its window is independent of the caller's deadline (`service/history/api/queryworkflow/api.go:362-398`, `common/rpc/context.go:35-38 @ v1.32.0`). The window is the affinity's schedule-to-start timeout, at most one minute, from when the offer is made (`common/resource/fx.go:336-341`, `client/client_bean.go:242`, `client/matching/client.go:31,326-329,457-459 @ v1.32.0`). A run that has been idle for a day can still have its affinity, because an affinity doesn't expire with time. A tracked task owns the offer and any peer permits until the worker replies, the attempt fails, the window expires or the process stops. Only a waiting caller can start a normal offer. A refusal, missing home or older release preserves affinity. A silent address can consume the window and trigger a reset. A later recorded task protects renewed affinity. A discarded speculative task or a late completion can renew it without changing that number.

**Waiting for a match.** The broker checks the selected queue's last poll start one second before the matching deadline. A sticky queue has one record across builds. A normal queue has one per physical version (`common/tqid/task_queue_id.go:308-315`, `service/matching/task_queue_partition_manager.go:1032-1045,1069-1073 @ v1.32.0`). If less time remains, an immediate match gets the first chance. An eligible worker still waiting, a poll start within twenty seconds or an existing claim leaves the entire remaining time. Otherwise the broker withdraws the offer under the claim lock and reports no recent poller (`service/matching/pri_matcher.go:452-479`, `service/matching/matcher_data.go:281-307,322-328,603-607`, `common/dynamicconfig/constants.go:1456-1460 @ v1.32.0`). A new home starts with no observations. No queue waits for a scan at startup or takeover.

**A closed run answers like an open one.** Resolution uses `lookup_run`, which returns the named run or, without a `run_id`, the workflow's latest run, open or closed (`service/history/api/queryworkflow/api.go:52-73 @ v1.32.0`). It doesn't use `resolve_execution`, which finds only an open run when `run_id` is `None`. A worker without the run in its cache replays the history and then answers. Without a worker that takes it and answers, the query ends as for an open run, with the no-poller error or at its deadline. Two closed runs give no answer from a worker: one that the caller's reject condition covers, and one that closed before any of its workflow tasks had completed (`service/history/api/queryworkflow/api.go:88-119 @ v1.32.0`).

**Guarded affinity reset.** A running workflow loses its affinity when the sticky home reports no recent worker or the worker misses the sticky window (`service/history/api/queryworkflow/api.go:362-398 @ v1.32.0`). The owner submits a separate `ResetSticky` command to the run’s lane. On every attempt the lane checks that the run is open, the previous started event ID still identifies the same completed workflow task and the affinity still matches. A newer task can renew the cache even on the same worker.

The [queue owner](../queue-home-delivery/design.md) waits up to five seconds for the reset in the background. An admitted write can finish later. Normal delivery proceeds immediately so a slow store cannot consume the worker’s remaining time. The reset adds no startup or takeover work and causes no serving gap.

## Components and Interfaces

### New Types (`tokeira-runtime`)

```rust
/// A query dispatched to a worker for evaluation.
pub struct QueryTask {
    /// Durable storage key for the target run.
    pub run_key: RunKey,
    /// Query type name (maps to a handler on the worker).
    pub query_type: String,
    /// Serialized query arguments.
    pub query_args: Payloads,
    /// Task queue for routing to compatible workers.
    pub queue: QueueKey,
    /// Worker with cached state, on the sticky offer.
    /// `None` on the offer to the normal queue.
    pub sticky_preferred: Option<WorkerIdentity>,
    /// Channel for the worker to send the result.
    pub response_tx: tokio::sync::oneshot::Sender<QueryResult>,
}

/// Result of a query evaluation by a worker.
pub enum QueryResult {
    /// Query succeeded with a serialized result payload.
    Completed { result: Payloads },
    /// Query evaluation failed with an error message.
    Failed { message: String },
}
```

### Broker matching (`InMemoryBroker`)

`offer_query` records the task under the versioned normal key in `query_ready`. It wakes that queue and, for a sticky attempt, the worker's sticky queue. The matching attempt holds a `QueryOffer` so that cancellation withdraws exactly its own offer.

`poll_workflow_activation` returns a `WorkflowPollResult`. A parked poll checks for workflow work first, then for a direct query. It can take the query only while it owns its waiter. The broker takes the offer and removes that waiter under the same lock. The internal `poll_query_task` helper uses the same queue notification.

`withdraw_unpolled_query` checks both poll starts and eligible waiters under that lock. A poll awakened by the offer remains eligible even when its start has aged out. The check also applies to a new offer after the selected version changes. No worker waits for a storage read under the broker lock.

### Runtime Method (`TokeiraRuntime`)

```rust
impl<R: RunRepository + 'static> TokeiraRuntime<R> {
    /// Dispatch a read-only query to a workflow execution.
    ///
    /// Resolves the execution, builds a QueryTask with
    /// sticky affinity, publishes it to the broker, and
    /// awaits the response channel with timeout.
    pub async fn query_workflow(
        &self,
        execution: ExecutionRef,
        query_type: String,
        query_args: Payloads,
        timeout: Duration,
    ) -> Result<QueryResult>;
}
```

Implementation sketch:

1. `lookup_run(namespace_id, &workflow_id, run_id)` → `RunKey` (or error).
2. `load_run(run_key)` → `WorkflowState` (or error if `Absent`).
3. Build `QueueKey` from `state.task_queue`, `state.namespace_id`, `state.deployment`, `state.build_id`, `TaskKind::Workflow`.
4. Read `state.sticky`. If `Some(affinity)`, offer a `QueryTask` with `sticky_preferred = Some(affinity.worker_identity)` on its sticky queue until `now + min(affinity.schedule_to_start_timeout, 1 minute)`, whatever the caller's deadline is.
5. If that offer ended without an answer or a permanent error, or there was none, and the caller still waits, offer a `QueryTask` without `sticky_preferred` on the normal queue for the remaining time.
6. Each offer goes through `broker.offer_query(task, listing, sticky, hold)` and has a `oneshot::channel()` of its own, whose sender travels in `QueryTask { run_key, query_type, query_args, queue, sticky_preferred, response_tx: tx }`.
7. Map the answer, the error or the end of the caller's time, counted from the start of the call, to `Result<QueryResult>`.

### Interactions with Existing Systems

| System | Interaction |
|---|---|
| Kernel | Query evaluation bypasses the kernel. A separate `ResetSticky` command can clear affinity without appending history. |
| Lanes | The lane checks the run, completed task and affinity on each reset attempt. |
| History | None. No events are appended. |
| Backlog / Grace Scanner | None. Query tasks are not persisted. |
| Sweeper | None. Query tasks are not recovered. |
| Dedup set (`enqueued`) | None. Query tasks do not enter the dedup set. |

## Data Models

No new durable state. Query dispatch is entirely in-memory.

The only new data structures are `QueryTask` and `QueryResult`, both transient. `QueryTask` lives in the broker's `query_ready` until it is polled or its offer is withdrawn. `QueryResult` travels through a oneshot channel and is never persisted.

The `BrokerState` struct gains one new field, `query_ready: Arc<StdMutex<QueryOffers>>`, and one waiter counter, `query_waiter_counts`. `QueryOffers` keeps the tasks of each queue in the order of their offer IDs, in `HashMap<QueueKey, BTreeMap<u64, QueryTask>>`, and beside them the routing snapshot that an offer follows and the hold on its queue. It has a lock of its own so that a dropped `QueryOffer` can withdraw its task without waiting for the broker's lock. Only the broker takes both locks, its own first. None of this is serialized or persisted.

## Correctness Properties

*A property is a characteristic or behavior that should hold true across all valid executions of a system — essentially, a formal statement about what the system should do. Properties serve as the bridge between human-readable specifications and machine-verifiable correctness guarantees.*


### Property 1: Query evaluation leaves the workflow unchanged

*For any* query, evaluation submits no command, commits no transition, appends no history event and produces no dispatch operations. In isolation, both `transition_seq` and `last_event_id` stay unchanged. A separate guarded reset can advance `transition_seq` while leaving `last_event_id` and the entire history unchanged. Closure, a different affinity or a later recorded task prevents the reset.

**Validates: Requirements 1.4, 1.5, 5.3, 7.1**

### Property 2: QueryTask carries correct metadata from run state

*For any* query dispatch to a run with known state, the resulting `QueryTask` SHALL carry the same `run_key` as the resolved key, the caller-provided `query_type` and `query_args`, and a `QueueKey` constructed from the run's `namespace_id`, `task_queue`, `TaskKind::Workflow`, `deployment`, and `build_id`.

**Validates: Requirements 2.1, 2.2**

### Property 3: Sticky affinity is correctly reflected on QueryTask

*For any* query dispatch, if the target run has a `StickyAffinity`, however old, and isn't moving to another worker version, the first `QueryTask.sticky_preferred` SHALL equal `Some(affinity.worker_identity)`. If the run has no sticky affinity, and on the offer to the normal queue, `sticky_preferred` SHALL be `None`.

**Validates: Requirements 3.1, 3.2, 3.3**

### Property 4: Query result round-trip

*For any* `QueryResult` sent by a worker through the oneshot channel before the timeout expires, the caller SHALL receive that exact `QueryResult` — `Completed { result }` or `Failed { message }` — without modification.

**Validates: Requirements 4.3, 4.4, 4.5**

### Property 5: Timeout enforcement

*For any* query still waiting without an answer or refusal at the caller's deadline, the runtime SHALL return a timeout error. The deadline counts from the arrival of the `query_workflow` call, so the time that passes before the `QueryTask` is offered counts too. A sticky attempt retains its own window. An offer that still waits for a match in its final second SHALL fail the no-poller check if no eligible poll is waiting and no poll started on its queue in the preceding twenty seconds.

**Validates: Requirements 5.1, 5.2, 8.2**

### Property 6: Concurrent queries are independent

*For any* set of N concurrent `query_workflow` calls targeting the same `RunKey`, each call SHALL have its own independent oneshot channel and timeout. Completing, failing, or timing out one query SHALL NOT affect any other concurrent query to the same run.

**Validates: Requirements 6.1, 6.2, 6.3**

### Property 7: Query tasks bypass dedup

*For any* sequence of N query tasks published to the broker for the same `RunKey`, all N tasks SHALL be delivered to pollers. The broker's `enqueued` dedup set SHALL NOT contain entries for query tasks, and no query task SHALL be silently suppressed.

**Validates: Requirements 6.4, 7.2**

### Property 8: Queries to closed executions are not rejected at dispatch

*For any* `ExecutionRef` that resolves to a run in a terminal `ExecutionStatus` (Completed, Failed, Cancelled, Terminated, ContinuedAsNew, TimedOut), by its `run_id` or as the workflow's latest run, the runtime SHALL create and publish a `QueryTask` to the broker without returning an error at the dispatch level, if the run has completed a workflow task and the caller's reject condition doesn't cover its status.

**Validates: Requirements 8.1, 8.3, 8.4**

## Error Handling

| Condition | Behavior |
|---|---|
| `ExecutionRef` not found | `lookup_run` returns `None` → `query_workflow` returns `KernelRejected(Reject::MissingRun)`, which the edge answers as a missing execution |
| Run closed before any of its workflow tasks had completed | `query_workflow` returns `WorkflowNotReady` with "Workflow execution closed before WorkflowTaskStarted event" |
| `load_run` returns `Absent` | `query_workflow` returns an error (run was deleted between resolve and load) |
| `load_run` I/O failure | Error propagated to caller |
| Broker publish failure | Error propagated to caller (should not happen with in-memory broker) |
| The home finds a deleted run or undecodable state or history before offering or at claim | The error ends the query without consuming another poll. |
| Claim drops its sender without a permanent failure | The owner retries normal delivery within the original deadline. |
| No match and no recent poll at the start of the last second | The caller receives `FAILED_PRECONDITION`. |
| Caller deadline expires | The caller receives a timeout. A sticky attempt keeps its own deadline. |
| Worker query evaluation failure | Worker sends `QueryResult::Failed { message }` → propagated to caller |

An evaluation failure or caller timeout alone changes neither run state nor broker deduplication. Only a separate guarded reset can clear the affinity after a missing worker or an expired sticky window.

## Testing Strategy

### Property-Based Tests (proptest)

Property-based tests validate the correctness properties above. Each test runs a minimum of 100 iterations with randomly generated inputs.

- **Library:** `proptest` (already used in `broker.rs` tests)
- **Minimum iterations:** 100 per property
- **Tag format:** `Feature: runtime-query-dispatch, Property N: <title>`

Generated inputs include:
- Random `ExecutionRef` values (namespace, workflow_id, optional run_id)
- Random query type strings and `Payloads`
- Runs with and without a `StickyAffinity`
- Random `ExecutionStatus` values for closed-execution tests
- Random timeout durations
- Random concurrency levels (1–16 concurrent queries)

### Unit Tests (example-based)

- `query_workflow` returns error when `ExecutionRef` cannot be resolved (Req 1.3)
- `QueryTask` struct does not have a `logical_seq` field (Req 2.4, compile-time)
- Each attempt releases its channel at its own deadline (Req 5.4)
- `query_workflow` accepts a per-call timeout parameter (Req 5.5, compile-time)

### Integration Tests

- End-to-end: runtime dispatches query → broker delivers to mock worker → worker sends result → caller receives it (Req 4.1, 4.2)
- Worker query handler cannot produce workflow commands (Req 7.5)
- Grace scanner does not persist query tasks to backlog (Req 7.3)
- Sweeper does not recover query tasks after restart (Req 7.4)
