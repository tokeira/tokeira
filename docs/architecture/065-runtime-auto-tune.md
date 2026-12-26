# 065 Runtime Auto-Tune and Self-Healing

**Status:** future direction — not yet implemented; spec authors should treat as intent, not decided architecture  
**Decision direction:** preferred  
**Related docs:** [015-configuration](015-configuration.md), [030-runtime-lanes](030-runtime-lanes.md), [040-delivery-broker](040-delivery-broker.md), [045-autoscaling-on-ecs-ec2](045-autoscaling-on-ecs-ec2.md), [050-dsql-storage](050-dsql-storage.md), [055-admission-control](055-admission-control.md), [060-connection-management](060-connection-management.md), [090-failover-and-recovery](090-failover-and-recovery.md)  
**Specified:** start admission and the long-poll gate, in [load-driven-admission](../../.kiro/specs/load-driven-admission/requirements.md)

## Intent

This note defines how **Tokeira** should react to changing load, changing workflow shape, and infrastructure failures **without** requiring operators to keep retuning knobs.

The design target is:

> **Tokeira should know enough about its own mechanics to tune itself in real time and heal itself when parts of the platform fail.**

That means:

- the system must measure its **real internal mechanisms**, not only external symptoms,
- those measurements must feed explicit control loops,
- the loops must prefer protecting correctness first,
- and most tuning decisions must happen automatically inside bounded envelopes from [015-configuration](015-configuration.md).

## Why this matters

Temporal’s docs provide substantial worker-performance guidance: task slots, worker cache sizing, poller counts, poller autoscaling, schedule-to-start, sync-match rate, backlog signals, and sticky-cache signals are all part of normal operations.[^temporal-worker-performance][^temporal-worker-tuning][^temporal-worker-health]

That is evidence that durable execution systems really do need feedback loops. Tokeira’s difference is not that it needs fewer feedback loops. It is that the loops should live **inside the platform**, not mostly in the operator’s head.

Admission control is one of the primary outputs of those loops: the platform should not only measure load, but continuously decide what to admit, defer, coalesce, slow, or reject. See [055-admission-control](055-admission-control.md).

Aurora DSQL also exposes transactional signals that are directly relevant to these loops, such as `TotalTransactions`, `OccConflicts`, and `CommitLatency`.[^dsql-cloudwatch] Those should feed runtime decisions automatically instead of being treated as dashboards only.

## Design principle

The core rule is:

> **Every subsystem must export the measurements needed to tune itself, and every tuning action must be observable and reversible.**

This implies two design constraints:

1. **Do not hide critical mechanics behind opaque queues or black boxes.**
2. **Do not require static tuning for values that can be learned continuously.**

## Control-loop map

```mermaid
flowchart TD
    A[Metrics from real mechanics] --> B[Runtime auto-tune]
    A --> C[Delivery auto-tune]
    A --> D[Connection auto-tune]
    A --> E[Projection auto-tune]
    A --> F[Autoscaler]

    B --> G[Lane count and admission]
    B --> H[Actor eviction and coalescing]
    C --> I[Poll admission and waiter caps]
    C --> J[Sticky/live/backlog budgets]
    D --> K[Session permits and warm pool]
    E --> L[Projector batch and catch-up]
    F --> M[ECS task counts]
    F --> N[Runtime host count]
```

## The system should measure mechanics, not guesses

The platform should emit first-class metrics for the things it actually controls.

### Runtime mechanics

- lane mailbox depth,
- lane runnable-transition count,
- actor activation count and load latency,
- actor eviction rate,
- sweep debt,
- shard skew,
- transition apply latency,
- transition commit latency.

### Delivery mechanics

- open pollers by namespace / task queue,
- poll admission accept/reject rate,
- live-ready hit rate,
- sync-start hit rate,
- backlog spill rate,
- sticky hit / miss / timeout rate,
- reservation expiration rate,
- broker handoff latency.

### Connection mechanics

- connections in use, waiters and waits by class,
- active and idle sessions,
- open-rate token utilization,
- recycled session count,
- grant utilization.

### DSQL mechanics

- commit latency,
- OCC conflict rate,
- total transaction rate,
- bytes written,
- active sessions.

Aurora DSQL exposes metrics for total transactions, OCC conflicts, commit latency, bytes read/written, and sessions, which makes it possible to tune against real storage pressure instead of indirect approximations.[^dsql-cloudwatch]

### Projection mechanics

- per-sink lag,
- oldest unapplied mutation age,
- apply latency,
- checkpoint age,
- batch size,
- replay retries.

### Edge mechanics

- open long polls,
- API concurrency,
- per-method latency,
- per-method rejection rate,
- namespace fairness pressure,
- route-refresh rate.

## Closed loops by subsystem

## 1. Edge auto-tune

The edge must protect the rest of the system.

For **non-poll** traffic, the edge should watch:

- in-flight requests,
- per-method latency,
- runtime-route error rate,
- namespace-level burst rate.

For **poll** traffic, the edge should watch:

- open long polls,
- per-queue open waiters,
- broker handoff latency,
- poll timeout distribution,
- memory pressure.

Actions the edge should take automatically:

- refuse new starts first when the engine is overloaded,
- shift namespaces into fair-share admission,
- limit a queue's or a namespace's open polls only when they cost memory the edge does not have,
- shed low-priority read traffic before write traffic.

The number of open polls is measured but is not a load signal. A parked poll holds a stream and a waiter, and refusing it leaves a task unclaimed ([055-admission-control](055-admission-control.md), *Poll overload policy*).

The limit on new starts reads four signals once a second: `activation_wait`, `commit_time`, `permit_wait` and `commit_failures`. Their values and targets are the `tokeira_runtime_admission_signal_value` and `tokeira_runtime_admission_signal_target` gauges. A fifth, `scheduling_delay`, has a value and no target: it is reported and limits nothing. Whether the engine is overloaded, with or without a limit, is `tokeira_runtime_admission_engine_overloaded`. The limit itself is `tokeira_runtime_admission_start_limit`, each tick's decision is counted in `tokeira_runtime_admission_decisions_total`, and refused starts in `tokeira_runtime_admission_starts_refused_total` ([055-admission-control](055-admission-control.md), *Start admission*).

This directly addresses a common Temporal pain point: worker pollers can become a major operational variable, and Temporal’s own docs point operators toward schedule-to-start, poll success, and sync-match rate as the tuning signals.[^temporal-worker-health]

## 2. Delivery broker auto-tune

The delivery broker should continuously adjust:

- sticky preference strength,
- live-ready grace window,
- backlog spill threshold,
- sticky/live/backlog scheduling budgets,
- fairness weights across queues.

It should base those actions on:

- sticky hit rate,
- sticky forced timeouts,
- live-ready hit rate,
- backlog age,
- schedule-to-start,
- reservation expiry rate.

The goal is not just “high sync match.” It is:

- low end-to-end latency,
- low unnecessary persistence churn,
- stable fairness under mixed workloads.

Temporal’s task-queue docs note that on partitioned queues, once backlog builds, sync-match rate can collapse because backlog dispatch starts to dominate.[^temporal-task-queue] Tokeira’s broker should explicitly counter that rather than accept it as the steady state.

## 3. Runtime lane auto-tune

The runtime should adapt to profile changes without asking the operator whether a workload is hot, bursty, or dormant.

The lane controller should tune:

- active lanes per process,
- queue-to-lane spread,
- activation concurrency,
- eviction aggressiveness,
- mailbox coalescing window,
- shard rebalance requests.

It should use:

- host CPU saturation,
- executor lag,
- lane mailbox depth,
- actor load latency,
- per-lane runnable work,
- hot-shard skew,
- connection-director backpressure.

The key rule is:

> **inactive runs should become cheap without making active runs slow.**

So, for example:

- if actor load latency is low and memory pressure is high, evict more aggressively;
- if a queue becomes bursty and the same runs reactivate repeatedly, keep them warm longer;
- if one shard becomes much hotter than others, request rebalance before the node degrades.

## 4. Connection auto-tune

[060-connection-management](060-connection-management.md) already defines the node-local connection director, and the ledger from which every node books its connections.

The auto-tune layer around that should adjust:

- warm-pool target,
- reconnect pacing.

These actions should be driven by:

- grant utilization,
- class wait queues,
- DSQL commit latency,
- OCC conflicts,
- active sessions,
- connection open-rate pressure.

It does not adjust how the operation classes share a node's connections. There is no degraded mode, and no class is throttled. Any class takes any free connection, and while every connection is in use the classes take turns ([055-admission-control](055-admission-control.md), *DSQL admission*):

- **control** takes the first turn of each round,
- **commit**, **read** and **maintenance** take one turn each in a round, so neither commits nor reads can shut the other out,
- **projection**, which no client waits for, takes a turn in every second round.

## 5. Projection auto-tune

The projection plane should continuously adapt its own pace.

Adjust automatically:

- projector task count,
- per-sink batch size,
- replay concurrency,
- rollup aggressiveness,
- custom-sink backpressure.

Use:

- per-sink lag,
- oldest mutation age,
- apply latency,
- DSQL write pressure,
- sink-specific error rate.

Projection lag is acceptable; correctness lag is not. So projection should throttle itself whenever DSQL write pressure starts to threaten core execution.

## 6. Autoscaler loop

[045-autoscaling-on-ecs-ec2](045-autoscaling-on-ecs-ec2.md) already takes the preferred route:

> **Use a custom `tokeira-autoscaler` that reads Mimir and writes AWS scaling decisions directly.**

That autoscaler should consume the mechanics above rather than generic CPU-only signals.

Examples:

- scale `edge-poll` on open polls, poll rejects, and broker handoff latency,
- scale `edge-api` on in-flight API load and p99 latency,
- scale projection on lag and apply latency,
- scale runtime hosts on runnable transitions, shard skew, sweep debt, and DSQL headroom.

This keeps the scaling loop aligned with workflow mechanics rather than infrastructure symptoms alone.

## Self-healing model

Auto-tune is only half the story. The other half is self-healing.

## Failure classes

```mermaid
flowchart LR
    A[Infra failure] --> B[Edge loss]
    A --> C[Runtime host loss]
    A --> D[Projection worker loss]
    A --> E[DSQL pressure spike]
    A --> F[Worker poll storm]
    A --> G[Network partition]
```

### Runtime host loss

Expected response:

1. shard lease renewal stops,
2. lease expires,
3. another runtime acquires the shard at a higher epoch,
4. sweeper rebuilds dispatchable work from authoritative run state,
5. stale owners cannot commit because epoch fencing rejects them.

### Edge loss

Expected response:

1. ECS replaces failed edge tasks,
2. clients reconnect,
3. open polls are lost but are safe because they were memory-only,
4. workers simply re-poll.

### Projection worker loss

Expected response:

1. ECS replaces the task,
2. projectors start on the nodes that now hold their partitions' homes, from the head of each partition,
3. lag grows temporarily but correctness is unaffected.

### DSQL pressure spike

Expected response:

1. every operation class keeps its turns at the node's connections, and projection takes half the turns of any other class,
2. new starts are refused before any other work,
3. autoscaler may add runtime hosts if that improves queueing,
4. if the issue is OCC contention instead of capacity, runtime requests shard rebalance and broker reduces persistence churn.

### Poll storm

Expected response:

1. the edge keeps answering polls while it has memory for them, since each costs a stream and a waiter,
2. if memory runs short, excess pollers are refused at once with a retryable status, the heaviest queues and namespaces first,
3. broker and runtime continue serving admitted work,
4. autoscaler can add `edge-poll` tasks if the pressure is legitimate capacity demand rather than pathological overpolling.

## Managed degradation order

The system should degrade in this order:

1. optional read paths,
2. projection catch-up speed,
3. background maintenance,
4. new workflow starts,
5. non-critical API concurrency,

and only then threaten:

6. task start latency,
7. workflow transition commits.

This is the order at the edge, in the lanes and in the broker. At DSQL's connections no class gives way entirely: the operation classes take turns, as [Connection auto-tune](#4-connection-auto-tune) says.

Polls are not on this list. A poll takes work out of the engine, and refusing one under load deepens the overload.

That is the opposite of what happens when every class of traffic competes equally.

## No user-visible tuning loop

The operator should **see** what auto-tune is doing, but should not need to steer it continually.

That means every loop should expose:

- current mode,
- recent decisions,
- decision reason,
- last stable baseline,
- whether a loop is clamped by policy,
- whether a loop is in degraded mode.

In other words, the system should not be “automatic but mysterious.” It should be automatic and explainable.

## Honest boundary: stock SDK workers

There is one hard boundary.

If Tokeira serves unmodified Temporal SDK workers, it cannot directly rewrite worker-internal settings such as local cache size, thread pools, or task-slot implementations inside those external processes. Temporal’s own docs show that these are still worker-side concerns.[^temporal-worker-tuning]

So the auto-tune promise should be phrased carefully:

- **Tokeira can auto-tune the platform itself.**
- **Tokeira can dramatically reduce the need for manual worker/server tuning.**
- **Tokeira cannot fully self-tune arbitrary third-party worker internals unless it also controls the worker runtime.**

If a future Tokeira-managed worker mode exists, that mode can extend the loop further.

## Recommended direction

The preferred direction is:

- keep explicit config minimal,
- make runtime mechanics richly observable,
- encode control loops directly in the platform,
- degrade optional planes before correctness planes,
- and make every auto-tune decision visible and auditable.

That is how Tokeira can be both easier to operate and more adaptive than the current Temporal experience.

## Review questions

1. Should the first release expose auto-tune decisions only in metrics/logs, or also through an admin API?
2. Do we want a “frozen mode” that stops most automatic tuning during incident investigation?
3. Should shard rebalance be fully automatic on skew, or should the controller require a second signal such as sustained lane saturation?

## References

[^temporal-worker-performance]: Temporal worker performance: https://docs.temporal.io/develop/worker-performance  
[^temporal-worker-tuning]: Temporal worker tuning quick reference: https://docs.temporal.io/develop/worker-tuning-reference  
[^temporal-worker-health]: Temporal worker health guidance: https://docs.temporal.io/cloud/worker-health  
[^temporal-task-queue]: Temporal task queues and ordering: https://docs.temporal.io/task-queue  
[^dsql-cloudwatch]: Aurora DSQL observability metrics: https://docs.aws.amazon.com/aurora-dsql/latest/userguide/cloudwatch-monitoring.html
