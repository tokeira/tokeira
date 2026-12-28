# 090 Failover and Recovery

**Status:** accepted — resolved questions recorded in [005-decisions-and-boundaries](005-decisions-and-boundaries.md)  
**Related docs:** [030-runtime-lanes](030-runtime-lanes.md), [040-delivery-broker](040-delivery-broker.md), [042-durable-actionable-state](042-durable-actionable-state.md), [060-connection-management](060-connection-management.md)

## Purpose

Durable execution is only real if the system can fail in messy ways and still recover to a coherent prefix of truth. This document describes how Tokeira should recover from:

- node crashes,
- shard ownership changes,
- stale workers and stale task tokens,
- lost in-memory waiters/live-ready state,
- projection lag or sink loss,
- DSQL connection pressure.

## Recovery model

Tokeira’s recovery story is intentionally built around the same invariant as the rest of the design:

> **Recover from the last committed per-run transition prefix.**

Temporal’s Event History docs emphasize that event history is what allows workflow execution to recover after crashes.[^event-history] Tokeira keeps that principle but adds a persisted hot summary and normalized activity/timer state so recovery is operationally cheap.

## Shard failover

A node owns a shard by a lease, a row in the store with the owner and an
expiry that the owner renews. The lease also holds the **epoch**, a number
that grows each time the shard is released or changes hands. In a fleet,
several nodes with a placement controller, every write to a run checks
the owner and the epoch. So a node that has lost the shard may still have
it in memory but can't write any more. Renewal leaves the epoch
unchanged. Renewals use the same connection pool as other work.

A new owner gets the shard in two steps. It **takes** the shard by
writing its name into the lease. Then it **recovers** the shard: it
[sweeps the open runs](#sweeper-responsibilities), which rebuilds what a
node keeps only in memory, and then it serves.

A controller offers a released shard as soon as it sees the release.
A node that stops wakes its controller when its membership stream, its
connection to the controller, ends. A crash leaves the lease behind. The
controller waits until it has seen the same lease unchanged for a full
lease duration, 30 seconds by default, before it offers the shard. The
store decides whether another node can take it.

A node of this release [marks each lease](050-dsql-storage.md#coreshard_lease)
that it takes, so that no node of Tokeira 0.9.1 can take the shard again.
A marked lease has two expiry times. Tokeira 0.9.1 sees a `lease_expiry`
far in the future and an owner, even after a release. A node of this
release uses `held_until` when it is present and `lease_expiry`
otherwise.

A node can take and recover up to ten shards at once. Each starts serving
as soon as its own recovery succeeds. Until then, calls for that shard
get `UNAVAILABLE`, and clients try again. Other shards keep serving. The
wait grows with the open runs on the shard. Recovery as a whole has no
time limit.

### When a take fails

| What happens | What the node does |
|---|---|
| A fleet node waits for the record of the migrations or for the lease | Each call has four seconds, including the wait for a connection. A timeout fails the take. If the store wrote the lease anyway, the same node can take the shard again, or the lease lapses. |
| A lease transaction conflicts with another write | The store client retries up to three more times within the same four seconds. Finding another owner counts as a refusal. |
| A process running alone gets an error on a lease call | It can make that call up to three times in all within four seconds. |
| Writes from an earlier time in which this node owned the shard are still running after 30 seconds | A fleet node gives up the take. |
| A list of the runs to recover gets no answer in 30 seconds | The node asks once more on another connection. A second timeout ends the recovery. |
| A run is stored in a form that only a newer release can read | The sweep skips that run. Only a node that can read the run can repair or change it. |
| The repair of a run gets no answer in 30 seconds, or an error that a retry can't mend | No further repair starts. Those that wait for a connection leave the queue. Those that have one get the rest of their 30 seconds. |

Each recovery call gets 30 seconds **after** it gets a connection.
If recovery fails, the node releases the lease at once and tries that up
to three times. If no try succeeds, the lease lapses by itself. A
fleet node reports the failure on its membership stream so the
[controllers can offer the shard again](035-placement-and-membership.md#moving-shards-to-a-new-release).

### A process running alone

A server without a controller and an embedded engine, which runs inside
another program, each take every shard. Their writes rely on an exclusive
claim on the whole store. To exclude one another they check both
[ownership rows](050-dsql-storage.md#standalone-ownership-in-tokeira_control_lease).
A clean release lets the next process take over immediately. After a
crash the claim lasts up to 60 seconds. The next process then waits five
minutes more before it recovers the shards, so that the last transaction
of the previous owner has time to end.

A successor is a server that waits to replace the one that runs. It
listens before it has the store, and calls to it must be retried. During a
handover, the gap for each shard runs from the time the holder stops
accepting calls until that shard has recovered. A shard that fails is
tried again after five seconds. If neither claim has been taken ten
seconds after the release, a server that handed over takes the store
back. The host of an embedded engine controls its handover. See
[replacing a server](../operations/upgrades.md#one-process-running-alone)
and [replacing an embedded engine](../crates/engine.md#replacing-an-embedded-engine-on-dsql).

## Lane and actor recovery

Actors are intentionally disposable. If a runtime process dies:

- actor memory is lost,
- waiters are lost,
- live-ready entries are lost,
- sticky hints may become stale.

But the authoritative state remains:

- `workflow_hot`,
- `history_batch`,
- `timer_bucket`.

So actor recovery is simple:

1. reload run on demand,
2. continue from last committed transition,
3. let the sweeper republish dispatchable work.

This is why actors should park quickly and avoid holding semantic state only in memory.

## Sweeper responsibilities

A sweep goes through the runs of a shard that have work to recover, before
the shard serves. It rebuilds what the node keeps in memory: the timeouts
of workflows, workflow tasks, activities and Nexus operations, and the
callbacks still to be delivered. A task that waits for the worker that
last had the workflow keeps its original deadline. Speculative workflow
tasks, which the history doesn't show yet, are offered again if no worker
has started them.

The sweep also checks the rows from which tasks are offered to workers,
and the rows of outbound operations, against the stored state of the
runs. It adds what is missing. It reads the rows as well as the runs, so
it also removes offers for work that has already ended.

## Timer recovery

Timer scanning itself is not authoritative. The authoritative state is the timer row plus run state.

After failover:

- new owner resumes scanning timer buckets,
- due timers are revalidated against current run state before firing,
- canceled/already-fired timers become harmless no-ops.

This is important because timers are one of the easiest places for duplicate work to appear after a crash.

## Task token safety

A shard move leaves a started task valid. The new owner accepts a reply
to a workflow task, **including a speculative workflow task**, or to an
activity attempt that was running when the shard moved. A node that
receives the reply can forward it to the owner. If the route changes
again or the shard isn't serving yet, the worker can retry.

The stored run decides which task can answer. For a workflow task the
logical sequence, started event ID and attempt must still match. For an
activity the owner checks the scheduled event and attempt. A timeout,
retry or earlier answer can invalidate the token.

A token also carries the epoch under which its task started. After a move
that epoch is older than the new owner's, and the owner accepts the reply
all the same. A node that has lost the shard can't commit the reply,
because the store checks the node's lease and not the token. If a fleet
node sees a token with a newer epoch than its lease has, it has lost the
shard without noticing. It returns `UNAVAILABLE`, and the worker tries
again.

A caller that waits at a node for an update or a buffered query when the shard leaves it is answered at once. It gets the stage of an update that history already records as accepted. Otherwise it is told to ask again, and the shard's owner answers it.

This is a major part of making worker failure and failover idempotent.

## Projection recovery

The projection plane is designed to lag safely.

If a projector crashes:

1. the node that holds its partition's home starts it again, or another node does once it holds that home,
2. its first pass starts at the head of the partition, where every image no pass has finished with still is,
3. reapply idempotently,
4. continue.

If a sink is lost completely:

- rebuild from retained projection log, or
- rebuild from authoritative state/history when the retained log is insufficient.

Workflow correctness is unaffected throughout.

## Continue-As-New as structural recovery for long histories

Temporal documents Continue-As-New as a way to start a fresh run in the same chain with a new Run ID and fresh history.[^continue-as-new] Tokeira should treat this as both a workflow feature and an operational scaling valve:

- very long-lived entity-style workflows should periodically compact themselves through Continue-As-New,
- recovery then starts from a shorter current-run history,
- chain metadata keeps logical continuity.

This is not a substitute for snapshots, but it is a very useful pressure-release valve.

## Snapshot + suffix recovery

For frequently touched long-lived runs, runtime/storage should eventually support:

- a persisted snapshot ref in `workflow_hot`,
- replay from snapshot + suffix, not from origin.

This idea is strongly validated by Netherite, which uses partitioning, asynchronous snapshots, and recovery logs to improve durable workflow execution efficiency.[^netherite]

## DSQL connection failure and recovery

Aurora DSQL has hard connection-duration, active-connection, and new-connection-rate limits.[^dsql-quotas] That means failover and recovery have to be careful not to become reconnect storms.

Recovery policy should therefore be:

- give control traffic the first turn of each round at the node's connections, and let a lease renewal wait for one until its lease ends,
- shape connection creation with budget tokens,
- allow projections to fall behind, with half the turns of any other class,
- keep a full turn for maintenance, which recovers the shards a node takes over,
- prefer reload-on-demand over eager mass rehydration of actors.

This is a direct consequence of DSQL’s connection model.

## Projection lag is acceptable; stale ownership is not

It is useful to draw a firm line:

- **projection lag** is tolerable and recoverable,
- **stale shard owner committing** is not.

That informs operational priorities:

1. keep lease renewal and fencing healthy,
2. keep transition commits healthy,
3. recover delivery state,
4. catch up projections later.

## What must survive restart

After restart or ownership transfer, the system must be able to reconstruct:

- which run is current for a workflow ID,
- the latest committed transition sequence,
- the latest event history prefix,
- whether a WFT is pending or started,
- which activity attempts are open,
- which timers are still live,
- which requests have already been deduped.

If any one of those requires in-memory state to be correct, the design is wrong.

## Operational recovery sequence

A fleet node renews the lease from the take on, also while it recovers
the shard. Before it admits commands it does the following, in this order:

1. It waits for its own writes from an earlier time in which it owned the
   shard.
2. It sweeps the shard.
3. It takes over unfinished writes that span several transactions.

Actors load their runs on demand.

## Future formal model

Recovery is a good fit for formalization. Interesting invariants include:

- one owner per shard epoch,
- no double start for one logical task sequence,
- every durable pending task is rediscoverable,
- a projector deletes an image only once its run's visibility row is at least as new,
- stale completions do not mutate state.

This is a natural place for TLA+ or Stateright work later.

## Review questions

Do we want snapshot support in the first milestone, or rely on Continue-As-New + hot state only at first?

## References

[^event-history]: Temporal Event History docs: https://docs.temporal.io/workflow-execution/event  
[^continue-as-new]: Temporal Continue-As-New docs: https://docs.temporal.io/workflow-execution/continue-as-new  
[^dsql-quotas]: Aurora DSQL quotas and limits: https://docs.aws.amazon.com/aurora-dsql/latest/userguide/CHAP_quotas.html  
[^netherite]: Burckhardt et al., *Netherite: Efficient Execution of Serverless Workflows*: https://www.vldb.org/pvldb/vol15/p1591-burckhardt.pdf
