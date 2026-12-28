# Design: Runtime Broker Tiered Delivery

## Overview

Make `tokeira-runtime`'s broker deliver **queries on the same poll path as workflow tasks**, fixing
the demo-blocking gap where a query to a quiescent workflow is stranded in a side channel the SDK
never polls. Along the way, name the broker's delivery tiers (sticky / live / backlog) explicitly.

This is the P6 `runtime-broker-tiered-delivery` slice. The dominant, prioritized change is query
delivery (Requirements 1-4, 6, 7); the tier-naming refactor (Requirement 5) is the cleanup that
makes the query integration coherent.

## Current state (what exists)

- **Workflow-task delivery** — `broker.rs` keeps `sticky_ready` and `general_ready` maps keyed by
  `QueueKey`. The map is chosen when a task is offered: sticky while the preferred worker is
  available, general otherwise. `poll_workflow_task` long-polls and prefers a sticky task matching the
  worker. A deadline that passes moves no task between the maps. This works.
- **Consistent queries (WFT in flight)** — `WorkflowService::poll_workflow_task_queue` →
  `decorate_workflow_task_response` → `workflow_task_decorations` copies the `BufferedQueryRegistry`
  queries whose barrier is satisfied into the WFT poll response's `queries` map; the worker answers
  via `RespondWorkflowTaskCompleted.query_results`, which the run's lane routes back after the
  commit. This works.
- **Direct queries (quiescent run)** — `runtime/query.rs::query_workflow` publishes a `QueryTask` to
  the broker (`publish_query_task` → `query_ready`) when there is no pending WFT, and the run's lane
  does likewise for barrier-satisfied buffered queries after a commit that leaves the run quiescent.
  `query_ready` is drained only by `poll_query_task`.
- **`respond_query_task_completed`** + `PendingQueryStore` + `LEGACY_QUERY_ID` — the completion side
  for single (legacy) query tasks. Present and functional, but nothing currently produces a poll
  response that routes a worker to answer via it for the direct path.

## The gap

`query_ready` is drained only by `poll_query_task`. The standard Temporal SDK has **no query-poll
RPC** — it calls `PollWorkflowTaskQueue` only. So a direct query sits in `query_ready` undelivered
until the caller's deadline → `query timed out`. Confirmed in `tokeirad` logs: `num_queries=0` on
every `poll_workflow_task_queue` response while `get_turn_state` timed out, with the worker idle on a
sticky queue (`<pid>@<host>-<uuid>`).

## Ground truth (v1.31.0)

| Concern | Source | Behaviour |
|---|---|---|
| Query routing | `service/history/api/queryworkflow/api.go:350-410` | sticky-first (with `StickyTaskQueueScheduleToStartTimeout`); on sticky timeout / `StickyWorkerUnavailable`, reset sticky and fall back to normal queue |
| Query as a matched task | `service/matching/matching_engine.go:1084` `QueryWorkflow` → `DispatchQueryTask` | a query is dispatched as a task matched to a waiting workflow poller; no separate query-poll RPC |
| Poll response for a query | `matching_engine.go createPollWorkflowTaskQueueResponse` (`task.isQuery()`) | sets a **query task token** (`tokenspb.QueryTask{NamespaceId, TaskQueue, TaskId}`) and `response.Query`; carries history for replay |
| Completion | `matching_engine.go:1154` `RespondQueryTaskCompleted` | result delivered to the caller keyed by query task id |

## Architecture

### 1. Unify query delivery into the workflow-task poll

Two viable shapes; **prefer (A)** for fidelity to Temporal, fall to (B) if (A) proves too invasive:

- **(A) Broker-level (preferred):** `poll_workflow_task` returns a unified poll result that is either
  a workflow task or a query task. When no WFT is ready but a query is ready for the polled queue
  (sticky-matched or live), return the query task. This matches Temporal's single matched-task model
  and naturally fits the tier refactor (Requirement 5).
- **(B) Edge-level race:** the edge `poll_workflow_task_queue` runs `runtime.poll_workflow_task` and a
  new `runtime.poll_query(queue, worker, timeout)` (wrapping the broker's existing `poll_query_task`)
  concurrently via `tokio::select!`, returning whichever resolves first. Smaller blast radius; keeps
  the broker's WFT return type unchanged.

Either way, the edge must build a **query-task poll response** when a query wins.

### 2. Query-task poll response (Requirement 3)

Extend the edge `PollWorkflowTaskQueueResponse` DTO with a query-task variant:

```rust
// crates/tokeira-edge/src/translate/mod.rs
pub struct PollWorkflowTaskQueueResponse {
    // ... existing fields ...
    /// Present when this poll delivers a legacy single query task rather than a
    /// workflow task. Mirrors PollWorkflowTaskQueueResponse.query @ v1.31.0.
    pub query: Option<WorkflowQueryDto>,
}
```

- The gRPC layer maps `query` to the proto `PollWorkflowTaskQueueResponse.query` and the `task_token`
  to a serialized **query task token** (a tokeira analog of `tokenspb.QueryTask{namespace, task_queue,
  task_id}`). The worker answers via `RespondQueryTaskCompleted` carrying that token.
- For a **sticky** target (worker holds the run cached — the common case), the response may omit full
  history; `previous_started_event_id` + the query is sufficient (sticky query). For a **non-sticky**
  target, include history for replay (reuse the existing history-assembly used by
  `from_internal::poll_response`).

## Data Models

The only new data shape is the query-task representation on the poll response (above):

- `PollWorkflowTaskQueueResponse.query: Option<WorkflowQueryDto>` — set iff the poll delivers a query
  task; mutually exclusive with a real workflow task. The existing `queries: HashMap<..>` map stays
  for the consistent-query (buffered, on-WFT) path and is unchanged.
- **Query task token** — a serializable token identifying `(namespace_id, task_queue, query_task_id)`,
  the tokeira analog of `tokenspb.QueryTask @ v1.31.0`. It is what `RespondQueryTaskCompleted` echoes;
  `PendingQueryStore` is keyed by `(token, LEGACY_QUERY_ID)`.
- No kernel state, no history-event, and no storage schema changes: a query task carries no durable
  state and writes no history.

### Withdrawing an offer

A worker returning from an outage gets a live query on its first poll. Each call holds a ticket in an ordered map on its queue. The ticket removes just its own entry on drop, even when the poll never comes. A queue with 10,000 waiting calls holds 10,000 entries plus their arguments. One cancellation costs a queue lookup and logarithmic work in those entries. There is no cleanup timer or background scan. The original caller's deadline bounds normal dispatch, including an offer released from a workflow task. A sticky offer keeps the worker's own window.

The broker takes its lock before the offer lock. Cancellation needs only the latter. A poll tests the deadline and channel under that lock and removes the ticket before returning. A worker that won the race keeps the usual reply path. This gives the caller the cancellation guarantee of `service/matching/matcher_data.go:281-309 @ v1.32.0`. Startup and serving do no extra work proportional to stored data.

### 3. Completion routing (Requirement 4)

On producing the query-task response, register the caller's `response_tx` in `PendingQueryStore`
keyed by `(query_task_token, LEGACY_QUERY_ID)`. The node that gave out the task holds the waiter. Another node can forward its reply once to that queue's home, as described in [queue home delivery](../queue-home-delivery/design.md).

### 4. Sticky-first with fallback (Requirement 2)

Only the owner times the sticky attempt. It ends that attempt before offering to the normal queue, which may have a different home. A missing worker or a full sticky timeout also triggers the [guarded cache reset](../queue-home-delivery/design.md). A caller leaving early does not trigger it. The sticky attempt can still receive a reply or expire, but it cannot start normal delivery after the caller leaves. The sticky home reports a missing worker immediately, because only the owner can find the normal queue’s home (`service/matching/matching_engine.go:1124-1135`, `service/history/api/queryworkflow/api.go:350-410 @ v1.32.0`).

### Routing while a query waits

An auto-upgrade query waiting for blue follows a change to green. Only offers that can move watch the namespace listing. A pinned or assigned build stays fixed. The waiting call retains the run's directive. The call reads a fresh listing with its offer in place. If the target stays the same, the offer keeps its ID and position without counting another task. A failed refresh waits one second before another read. Local invalidation prevents a claim until the listing is refreshed. The refresh wakes a waiting poll if it makes the same offer eligible again. Withdrawing the ticket competes with a poll under one lock. A poll that wins owns the answer. Otherwise the same arguments and reply channel go to the newly selected version, with its worker origin and no extension to the sticky deadline. The cost of a notice is proportional to movable offers in that namespace, independent of stored runs and other namespaces (`service/matching/task_queue_partition_manager.go:1032-1073,2156-2172,2214-2239,2460-2487` and `service/matching/matcher_data.go:403-417 @ v1.32.0`).

### 5. Explicit tiers (Requirement 5)

Rename/group the broker's readiness into named tiers and fold query readiness into the same
poll/match path:

- **sticky** — `sticky_ready` (workflow tasks) + sticky offers of queries; takeable only by the
  matching worker until the sticky deadline. A query's offer ends there and moves to no other tier.
- **live** — `general_ready` (workflow tasks) + offers of queries on the normal queue, which the owner
  makes when a run has no cached worker or the sticky offer has ended; takeable by any matching worker.
- **backlog** — the in-memory readiness awaiting a poller (no behavioural change; this names the
  current model, not a storage change).

Keep the refactor behaviour-preserving for workflow tasks; the only new delivery is queries riding the
poll. Update the broker module doc (which currently says "TODO: split into sticky/live/backlog tiers")
to describe the realized model.

## Components and Interfaces

| File | Change |
|---|---|
| `crates/tokeira-runtime/src/broker.rs` | Match one active query offer on a workflow poll and withdraw it when its owner leaves |
| `crates/tokeira-runtime/src/runtime/workflow_task.rs` / `query.rs` | unified poll result (A) or `poll_query` wrapper (B); query-task assembly inputs (run state, history-for-replay) |
| `crates/tokeira-edge/src/workflow_service.rs` | `poll_workflow_task_queue`: deliver a query-task response; register `pending_queries`; `WorkflowRuntimeApi` poll-query method if shape B |
| `crates/tokeira-edge/src/translate/mod.rs` | `PollWorkflowTaskQueueResponse.query` (query-task variant) + query task token |
| `crates/tokeira-edge/src/grpc/translate.rs` | map the query-task variant to the proto `query` field + serialized query task token |
| `crates/tokeira-edge/src/grpc/runtime_adapter.rs` | implement any new `WorkflowRuntimeApi` method |
| (reuse) `respond_query_task_completed`, `PendingQueryStore`, `LEGACY_QUERY_ID` | unchanged |

## Correctness Properties

### Property 1: No stranded queries

**Validates: Requirements 1.1, 6.1**

With a polling worker on the matching queue, a quiescent-run query is delivered within the
poll/fallback window — never left until the caller deadline because the SDK does not poll a side
channel.

### Property 2: At-most-once answer

**Validates: Requirements 2.4, 6.2**

A worker can take each offer once. The sticky call ends before normal delivery begins.
A lost worker answer can cause a second evaluation, but only one answer reaches the caller.

### Property 3: No update regression

**Validates: Requirements 6.3**

`accepted_update_is_not_redelivered_as_pending_transport` continues to pass.

### Property 4: Workflow-task delivery unchanged

**Validates: Requirements 5.3, 6.4**

Sticky-vs-live take rules for workflow tasks are preserved; no double-delivery.

## Error Handling

- **Sticky worker unavailable / sticky timeout** — the sticky offer ends, and the owner makes a separate
  offer on the normal queue for the time that is left, if the caller still waits
  (`service/history/api/queryworkflow/api.go:350-410 @ v1.32.0`); never fail the query for sticky absence
  alone.
- **No recent poller.** The home checks a waiting offer one second before its deadline or immediately after offering it if less time remains. A waiting worker gets a chance to take the query even if its poll began more than twenty seconds ago. For example, a poll that began 21 seconds ago can take a query with half a second left. Waking a poll leaves it registered until it takes work, exits or is reserved. Under the claim lock the broker checks the exact normal queue and version, or the named sticky worker on the physical sticky queue. It ignores closed channels. Only an unmatched offer without an eligible waiter or a poll start in the last twenty seconds returns `FAILED_PRECONDITION`. The same check protects a new offer after routing changes. A claimed offer keeps the full reply window (`service/matching/pri_matcher.go:452-479`, `service/matching/matcher_data.go:281-307,322-328,603-607`, `common/dynamicconfig/constants.go:1456-1460 @ v1.32.0`).
- **Worker error on a query task** — surfaced through the existing `respond_query_task_completed` /
  `QueryResult::Failed` path; the caller receives the failure rather than blocking.
- **Run absent at admission** — return the not-found error to the caller; do not enqueue a query for a run
  that is gone.
- **Deletion during matching.** A direct offer stays with the matching attempt. If a worker takes it after deletion, the state read fails and the poll returns empty (`service/matching/matching_engine.go:726-742,1150-1156 @ v1.32.0`).
- **Run closed, before or during dispatch** — offer the query as for an open run. The worker answers from
  its cache or from the run's history ([closed executions](../runtime-query-dispatch/requirements.md#requirement-8-query-dispatch-for-closed-executions)).

## Testing strategy

- **Runtime/broker unit + property tests** (preferred level — deterministic, no service harness):
  quiescent-run query delivered on the workflow poll; sticky-first then live fallback; at-most-once;
  the choice between the sticky and the normal queue from the worker's availability.
- **Edge service test**: `poll_workflow_task_queue` returns a query-task response for a quiescent run
  and `respond_query_task_completed` resolves the caller.
- **Regression**: consistent-query (buffered) path unchanged; update non-redelivery unchanged.
- No Docker/AWS/DSQL/network/OpenAI. The OpenAI sandbox sample is the *acceptance* check (run by the
  operator), not a unit test.

## Validation / definition of done

- `cargo +nightly fmt --all --check`, `cargo lint`, `cargo test-lint` clean.
- `cargo test -p tokeira-runtime` and `cargo test -p tokeira-edge` green, including the new tests.
- Manual acceptance: the OpenAI Agents SDK sandbox sample (local backend) drives a turn and
  `get_turn_state` polling no longer times out against `tokeirad`.
