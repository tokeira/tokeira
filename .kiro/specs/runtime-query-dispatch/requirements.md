# Requirements Document: Query Dispatch

## Introduction

Evaluating a query leaves the workflow unchanged. For example, reading the current order status adds no history event. If the cached worker stops answering, the owner can clear its affinity with a separate guarded command.

The query dispatch mechanism reuses the existing workflow task delivery infrastructure. The runtime creates a query task, dispatches it to the broker (preferring a sticky worker that already has the workflow state cached), and waits for the worker to return a result via a oneshot channel. A configurable timeout prevents unresponsive workers from blocking callers indefinitely.

Key architectural constraints:
- The worker evaluates the query without a kernel command.
- The lane guards any separate cache reset against a newer workflow task or a closed run.
- Queries are routed to workers via the existing broker, preferring sticky affinity.
- Query dispatch is a request-response pattern with a configurable timeout.
- Multiple concurrent queries to the same run are independent and do not interfere with each other.

Depends on: Feature 1 (Lane OCC Retry).

The authoritative specifications are [040-delivery-broker](../../../docs/architecture/040-delivery-broker.md) and [010-history-as-authority](../../../docs/architecture/010-history-as-authority.md).

## Glossary

- **Runtime**: The execution shell (`TokeiraRuntime`) that orchestrates command routing, kernel invocation, storage commits, and derived-effect publication.
- **Broker**: The in-memory workflow-task delivery subsystem (`InMemoryBroker`). Implements sticky and general tiers for task routing.
- **Query**: A read-only request to inspect the current state of a workflow execution. Identified by a query type name and serialized arguments.
- **Query_Task**: A special-purpose workflow task created by the Runtime to deliver a query to a worker. The Query_Task carries the query type, arguments, and a response channel. It does not produce history events or transitions.
- **Query_Result**: The serialized response returned by a worker after evaluating a query against the workflow's current state.
- **Response_Channel**: A oneshot channel created by the Runtime for each query dispatch. The worker sends the Query_Result (or an error) through this channel, and the Runtime awaits it.
- **Sticky_Worker**: A worker that has the target workflow's state cached in memory due to recent execution. The broker tracks sticky affinity via `sticky_preferred` on dispatchable tasks.
- **ExecutionRef**: A composite reference (`namespace_id`, `workflow_id`, optional `run_id`) used by the edge layer to identify a target workflow execution.
- **RunKey**: The durable storage key for a specific run, resolved from an ExecutionRef via the repository.
- **QueueKey**: Composite key `(namespace_id, task_queue_name, task_kind, deployment, build_id)` used to route tasks to compatible workers.
- **Query_Timeout**: The configurable maximum duration the Runtime waits for a worker to return a Query_Result before returning a timeout error to the caller.

## Requirements

---

### Requirement 1: Query Dispatch Method

**User Story:** As a Tokeira developer, I want the runtime to expose a query dispatch method, so that callers can inspect workflow state without modifying it.

#### Acceptance Criteria

1. THE Runtime SHALL expose a `query_workflow` method that accepts an ExecutionRef, a query type name (string), a serialized query arguments payload, and a Query_Timeout duration.
2. WHEN `query_workflow` is called, THE Runtime SHALL resolve the ExecutionRef to a RunKey via the repository.
3. IF the ExecutionRef cannot be resolved to a RunKey, THEN THE Runtime SHALL return an error indicating the execution was not found.
4. THE Runtime SHALL NOT submit a query to the Kernel as a command. Query evaluation SHALL produce no transitions, history events or dispatch operations.
5. WHEN the sticky home reports no available worker at admission or the sticky window expires, THE Runtime SHALL request a separate affinity reset for a running execution. THE lane SHALL check the running status, recorded task start and affinity on each attempt. A successful reset may advance `transition_seq` and SHALL add no history event.

---

### Requirement 2: Query Task Creation

**User Story:** As a Tokeira developer, I want the runtime to create a query task for each query dispatch, so that the query can be delivered to a worker through the existing broker infrastructure.

#### Acceptance Criteria

1. WHEN the Runtime dispatches a query, THE Runtime SHALL create a Query_Task containing the target RunKey, the query type name, the serialized query arguments, and a Response_Channel sender.
2. THE Query_Task SHALL carry the QueueKey of the target run's task queue, so that the broker can route it to a compatible worker.
3. THE Runtime SHALL create a new Response_Channel (oneshot channel) for each query dispatch. The sender half is attached to the Query_Task; the receiver half is retained by the caller.
4. THE Query_Task SHALL NOT carry a `logical_seq` or participate in the workflow task sequence numbering. Query tasks are not part of the durable task chain.

---

### Requirement 3: Sticky-Preferred Query Routing

**User Story:** As a Tokeira developer, I want queries to be routed preferentially to the sticky worker, so that queries are answered quickly by a worker that already has the workflow state cached.

#### Acceptance Criteria

1. WHEN the Runtime creates a Query_Task, THE Runtime SHALL look up the current sticky worker affinity for the target run from the repository.
2. WHEN a sticky worker affinity exists and the run isn't moving to another worker version, THE Runtime SHALL first offer a Query_Task with that worker identity in `sticky_preferred`, on the worker's sticky queue. The offer SHALL last for the affinity's schedule-to-start timeout, at most one minute, counted from when the offer is made. The caller's deadline SHALL NOT shorten it. The age of the affinity doesn't matter, because an affinity has no expiry.
3. WHEN no sticky worker affinity exists or the run is moving to another worker version, THE Runtime SHALL create the Query_Task without a `sticky_preferred` hint, allowing the broker to route it to any compatible poller.
4. WHEN a direct query becomes available, THE Broker SHALL wake workflow polls on the selected queue. A wake SHALL leave each eligible poll registered until it takes work, exits or is reserved. For example, a poll waiting for an order workflow can take a status query on the same queue.
5. WHEN a sticky query targets a different worker, THE Broker SHALL skip the offer. WHEN a sticky worker is unavailable or its window expires, THE Runtime SHALL offer to the normal queue if the caller still waits and has time left.

---

### Requirement 4: Query Result Delivery

**User Story:** As a Tokeira developer, I want the worker to return query results through a response channel, so that the runtime can deliver the result back to the caller synchronously.

#### Acceptance Criteria

1. WHEN a worker receives a Query_Task, THE worker SHALL evaluate the query against the workflow's current state and send the Query_Result through the Response_Channel sender.
2. WHEN the worker encounters an error evaluating the query, THE worker SHALL send an error through the Response_Channel sender.
3. THE Runtime SHALL await the Response_Channel receiver until either a result is received or the Query_Timeout expires.
4. WHEN the Response_Channel receiver yields a Query_Result, THE Runtime SHALL return the result to the caller.
5. WHEN the Response_Channel receiver yields an error, THE Runtime SHALL propagate the error to the caller.

---

### Requirement 5: Query Timeout Handling

**User Story:** As a Tokeira developer, I want query dispatch to enforce a configurable timeout, so that unresponsive workers do not block query callers indefinitely.

#### Acceptance Criteria

1. THE Runtime SHALL enforce the Query_Timeout from the start of the call, including resolution, matching and retries. The Query_Timeout is the time that the caller allows, at most 30 seconds, and 30 seconds for a caller that sets no deadline.
2. WHEN the Query_Timeout expires before a result is received on the Response_Channel, THE Runtime SHALL return a timeout error to the caller.
3. WHEN the caller leaves before the sticky window ends, THE Runtime SHALL keep the sticky attempt until it finishes, the window ends or the runtime stops. A caller timeout alone SHALL NOT create a transition.
4. WHEN an attempt ends, THE Runtime SHALL release its reply receiver and the home SHALL release its waiter. For example, a sticky worker can answer after the caller leaves until its own window ends.
5. THE Runtime SHALL accept a per-call timeout from the caller of `query_workflow`.
6. WHEN an unmatched offer enters the last second of its matching window without a waiting worker or a poll start on its queue in the preceding twenty seconds, THE Runtime SHALL return the no-poller error. WHEN the offer has one second or less at admission, THE Runtime SHALL allow an immediate match before this check.
7. WHEN the home finds a deleted run or unreadable stored data before offering the query or at claim, THE Runtime SHALL end the query with that error. WHEN a normal claim loses ownership, the store does not answer or the state or history has not reached the barrier, THE Runtime SHALL retry within the caller's remaining time.
8. WHEN deletion takes a buffered query or the admission recheck takes it after finding the run missing, THE Runtime SHALL return `NOT_FOUND` with the workflow ID and the run ID resolved at admission. WHEN shutdown cancels a sticky attempt with a waiting caller, THE Runtime SHALL return `UNAVAILABLE` with “buffered query cleared, please retry”.
9. WHEN deletion follows a direct offer, THE runtime SHALL leave the offer available until the attempt ends or a poll takes it. For example, a worker that claims it after deletion gets an empty poll and the caller gets `NOT_FOUND`.

---

### Requirement 6: Concurrent Queries to the Same Run

**User Story:** As a Tokeira developer, I want multiple concurrent queries to the same run to be independent, so that one slow query does not block or interfere with another.

#### Acceptance Criteria

1. THE Runtime SHALL support multiple concurrent `query_workflow` calls targeting the same RunKey.
2. EACH concurrent query SHALL have its own independent Response_Channel and Query_Timeout.
3. THE Runtime SHALL NOT serialize concurrent queries to the same run. Each query is dispatched independently through the broker.
4. THE Broker SHALL NOT deduplicate Query_Tasks. Unlike regular workflow tasks (which are deduplicated by `(run_key, logical_seq)`), each Query_Task is a unique dispatch.

---

### Requirement 7: Query Task Lifecycle Isolation

**User Story:** As a Tokeira developer, I want query tasks to be fully isolated from the normal workflow task lifecycle, so that queries cannot corrupt workflow state or interfere with command processing.

#### Acceptance Criteria

1. THE Runtime SHALL NOT record query dispatch or query results in the run's history.
2. THE Runtime SHALL NOT include Query_Tasks in the broker's deduplication set (`enqueued`). Query_Tasks do not participate in the `(run_key, logical_seq)` deduplication mechanism.
3. THE Runtime SHALL NOT include Query_Tasks in the durable backlog lifecycle. Query_Tasks are transient and are not persisted to Durable_Backlog by the Grace_Scanner.
4. THE Runtime SHALL NOT include Query_Tasks in the sweeper's recovery scope. If the runtime restarts, in-flight queries are lost; callers receive a channel-closed error or timeout and may retry.
5. WHEN a Query_Task is delivered to a worker, THE worker SHALL NOT produce workflow commands (schedule activity, start timer, etc.) as a result of evaluating the query. The query handler is read-only.

---

### Requirement 8: Query Dispatch for Closed Executions

**User Story:** As a Tokeira developer, I want queries to closed (completed, failed, terminated, cancelled) executions to be handled gracefully, so that callers receive a clear error rather than hanging indefinitely.

#### Acceptance Criteria

1. WHEN `query_workflow` is called with an ExecutionRef that includes a specific `run_id` and that run has reached a terminal state, THE Runtime SHALL dispatch the query to a worker. A worker that has the run cached answers from its cache, and any other worker of the queue replays the run's history first.
2. WHEN a query for a closed execution has neither an answer nor a refusal by its deadline, THE Runtime SHALL return a timeout error to the caller.
3. THE Runtime SHALL NOT refuse a query because the run is closed, with two exceptions. WHEN the caller's reject condition covers the run's status, THE Runtime SHALL answer that the query was rejected ([reject conditions](../edge-query-update-transport/requirements.md#requirement-1-run-local-consistent-query-registry)). WHEN the run closed before any of its workflow tasks had completed, THE Runtime SHALL answer "Workflow execution closed before WorkflowTaskStarted event" (`service/history/api/queryworkflow/api.go:88-119`, `service/history/consts/const.go:115 @ v1.32.0`).
4. WHEN `query_workflow` is called with an ExecutionRef that omits `run_id`, THE Runtime SHALL query the workflow's current run, which is its latest one, open or closed (`service/history/api/queryworkflow/api.go:52-73 @ v1.32.0`). IF the workflow has no run, THEN criterion 1.3 applies.
   - Example: a workflow completed an hour ago and hasn't started again. A query that names only the workflow gets its answer from the completed run.
