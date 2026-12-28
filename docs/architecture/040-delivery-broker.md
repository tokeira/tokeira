# 040 Delivery Broker

**Status:** accepted — resolved questions recorded in [005-decisions-and-boundaries](005-decisions-and-boundaries.md)  
**Related docs:** [010-history-as-authority](010-history-as-authority.md), [030-runtime-lanes](030-runtime-lanes.md), [042-durable-actionable-state](042-durable-actionable-state.md), [055-admission-control](055-admission-control.md), [060-connection-management](060-connection-management.md)

## Purpose

`tokeira-runtime` needs a subsystem that handles worker polling, sync matching, sticky routing, and durable backlog **without becoming a second source of truth**. That subsystem is the **delivery broker**.

Its job is to answer:

> **Given currently pending work and currently waiting pollers, what should be delivered now, what should stay live in memory, and what must be persisted to backlog?**

## The architectural claim

Tokeira should treat task delivery as **reservation-based** and **ephemeral-first**.

The durable fact is that a run has a pending workflow task or an activity has a pending attempt. The durable fact is **not** that a queue row exists.

This is a major departure from service structure, but not from semantics. Temporal’s docs already distinguish task queue behavior from workflow history semantics, and they document sync match rate, poll success rate, sticky execution, backlog behavior on partitioned queues, and fairness/priority as delivery concerns.[^task-queue][^worker-health][^worker-performance][^sticky-execution][^fairness]

## Queue family identity

The broker should key waiters and ready tasks by more than queue name:

```text
QueueFamilyKey =
  (
    namespace,
    task_queue_name,
    task_kind,
    deployment/build compatibility,
    optional sticky target
  )
```

This matters because:

- workflow tasks and activity tasks have different performance/capacity behavior,
- worker versioning/build compatibility can change who is allowed to receive a task,
- sticky workflow tasks target one worker identity preferentially.

## Three-tier delivery model

Tokeira should have **three delivery tiers**.

### Tier A: inline start

If a compatible poller is already waiting *at the moment a task is created*, the run transition can schedule and start that task in one logical flow. For a workflow task, that means appending `WorkflowTaskStarted` immediately and returning the token and history delta to the poller.

An inline start avoids a later search for a poller.

### Tier B: live-ready memory tier

An offer in memory can reach a poller that arrives a moment later. Losing the offer leaves the pending task available for discovery.

### Tier C: durable backlog

The queue home finds a waiting normal workflow task in `workflow_dispatch` and a due activity in `activity_dispatch`. These [derived rows](042-durable-actionable-state.md) let a new owner find work even when an offer never arrived. A move needs no flush to `dispatch_backlog`.

## Why this is safe

This is safe because the authoritative pending-task state lives with the run:

- `workflow_hot.pending_wft`,
- the activities in the run's state, with an `activity_dispatch` row for each one a worker can be offered.

During a takeover the new owner checks derived rows against run state and recovers unstarted speculative tasks from the run. That shard waits for its recovery sweep, whose time grows with the work to check. Other shards keep answering.

## Reservation-based sync matching

A sync match should work like this:

1. worker long-polls,
2. broker registers an in-memory waiter,
3. broker finds a compatible pending task,
4. broker asks the owning lane/storage path to perform a **start-task transaction**,
5. only if that transaction commits does the worker receive the token.

This matters because `WorkflowTaskStarted` and `ActivityTaskStarted` are part of history semantics. The broker does not get to “hand out” work independently; it only brokers a reservation that becomes real after the authoritative start transaction.

## Sticky-first, not sticky-only

Temporal documents sticky execution as a performance optimization that routes workflow tasks back to the same worker to reuse cached workflow state.[^sticky-execution] Tokeira should preserve that optimization, but not let it become a source of duplicate starts or starvation.

Broker policy should be:

1. sticky exact match if healthy,
2. general live waiter,
3. live-ready,
4. backlog.

The sticky preference should be a hint, not a permanent claim. It has no expiry of its own. The pending task has a schedule-to-start deadline, and a task that misses it times out and is scheduled again on the normal queue.

## Fairness belongs to backlog

Temporal’s fairness docs focus on dispatch ordering and make clear that tasks of the same priority are FIFO within that priority band.[^fairness] Tokeira should apply priority and fairness **only** on the durable backlog path.

That keeps the fast path simple:

- fresh sync-matchable work should not pay the cost of backlog fairness machinery,
- fairness should prevent starvation among persisted backlog items,
- live-ready should remain a latency optimization.

## Poller tuning

Temporal’s worker health and worker performance docs point to the key signals:

- `ScheduleToStart` latency,
- sync match rate,
- poll success rate,
- poll timeouts,
- worker task slots available,
- sticky cache metrics,
- backlog count/age.[^worker-health][^worker-performance]

Temporal’s docs also provide useful heuristics:

- sync match rate should typically remain very high,
- poll success rate should usually be >90%, and often >95% for high-volume low-latency systems,
- low poll success plus low schedule-to-start plus low worker utilization usually means too many pollers/workers.[^worker-performance]

Tokeira should encode these signals into a server-side control loop.

## Suggested broker control loop

The broker should maintain weighted service budgets across:

- sticky offers,
- live-ready offers,
- backlog offers.

Example policy:

- low backlog age -> heavily prefer sticky/live,
- moderate backlog age -> balanced live vs backlog,
- high backlog age -> increase backlog share but never starve fresh sync-matchable work.

The explicit goal is to avoid the documented Temporal behavior where backlog can drive sync-match rate near zero on partitioned queues.[^task-queue]

## Workflow tasks vs activity tasks

The broker should tune these separately.

### Workflow tasks

Sensitive to:

- sticky execution,
- history replay cost,
- worker cache health.

### Activity tasks

Sensitive to:

- explicit worker capacity,
- slot-based admission,
- activity execution rate and timeouts.

The same poll API exists for both, but the controller inputs are meaningfully different.

## Nexus tasks between nodes

Nexus workers poll the node that holds their queue. The node that needs the answer can be
another one: the owner of the caller's run, or the node that an HTTP caller reached. That
node sends the task to the queue's home and keeps the call open until a worker has
answered or the time is over. If the queue moves or the home can't be reached, the same
attempt goes on at the next home. An attempt without an answer counts once, at the node
that waits.

At most 100 starts and 100 cancellations are open at once for each caller namespace and
endpoint on one node. Further operations wait without using up an attempt.

| Metric | Labels | Counts |
|---|---|---|
| `tokeira_runtime_nexus_dispatch_calls_total` | `outcome` | Calls that took a task to another node: `answered`, `timed_out` (the call was open when the task's time ended), `moved` (the queue has left that node), `no_room`, `unsupported` (an earlier release), `unreachable` or `failed`. A task whose home can't be reached makes one call a second, or one in six seconds if the home's address doesn't answer. |
| `tokeira_runtime_query_dispatch_calls_total` | `outcome` | Calls that took a workflow query to another node. Outcomes are `answered`, `cancelled`, `retry`, `drained`, `sticky_unavailable` and `failed`. A retry counts as another call. |
| `tokeira_runtime_nexus_waits_for_place_total` | `method` | Deliveries put off because the endpoint had its full number of open calls: `StartOperation` or `CancelOperation`. An operation counts when it begins to wait. |
| `tokeira_runtime_nexus_unsent_tasks_total` | `reason` | Tasks whose time ended while no node had them: `unreachable`, `no_room` or `unsupported`. `failed` means that the home answered with an error of its own. |

A growing `outcome="unreachable"` points to a node that the others can't reach. Growing
waits for a place point to an endpoint with too few workers.

## Long polls should stay out of storage

Long polls are not durable facts. Therefore:

- they should not allocate DSQL connections,
- they should not create durable rows,
- they should be admitted and timed out at the edge/broker layers only.

This is one of the biggest structural simplifications in Tokeira compared to any design that lets queue persistence sit directly on the hot path of every poll.

## Suggested internal API

Conceptually:

```rust
register_waiter(queue_family, waiter)
publish_live_ready(queue_family, task_ref)
try_match(queue_family) -> reservation
start_task(reservation) -> committed token
fallback_to_backlog(task_ref)
```

The key thing is that the broker works with **task references** and **reservations**, not with “authoritative queue rows.”

## Sweeper contract

The sweeper is what makes ephemeral-first delivery safe. After restart or shard failover, it scans authoritative state for:

- pending WFTs, with the schedule-to-start deadline of a sticky one, so that it times out and goes to the normal queue if its worker is gone,
- dispatchable activity attempts.

It then republishes to live-ready or backlog. Because the broker never owned correctness, rebuild is straightforward.

## Review questions

1. How long should the broker keep an offer in memory before relying on discovery?
2. Do we want separate broker instances for workflow and activity tasks internally, or one broker with distinct policies?
3. Should sticky preference be modeled directly in `workflow_hot`, or partly in an auxiliary runtime cache?

## References

[^task-queue]: Temporal Task Queues docs: https://docs.temporal.io/task-queue  
[^worker-health]: Temporal worker health docs: https://docs.temporal.io/cloud/worker-health  
[^worker-performance]: Temporal worker performance docs: https://docs.temporal.io/develop/worker-performance  
[^sticky-execution]: Temporal Sticky Execution docs: https://docs.temporal.io/sticky-execution  
[^fairness]: Temporal Task Queue Priority and Fairness docs: https://docs.temporal.io/develop/task-queue-priority-fairness
