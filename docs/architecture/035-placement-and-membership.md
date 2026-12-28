# 035 Placement and Membership

**Status:** revised draft for architecture review  
**Related docs:** [000-overview](000-overview.md), [030-runtime-lanes](030-runtime-lanes.md), [037-dynamic-placement](037-dynamic-placement.md), [045-autoscaling-on-ecs-ec2](045-autoscaling-on-ecs-ec2.md), [050-dsql-storage](050-dsql-storage.md), [055-admission-control](055-admission-control.md), [090-failover-and-recovery](090-failover-and-recovery.md)

## Intent

This note defines how **Tokeira** should do:

- runtime node membership,
- workflow-cell ownership,
- authoritative ownership fencing,
- edge routing,
- stale-route recovery via `NotShardOwner`, and
- failover without putting an external coordination store on the request path.

The design direction in this revision is:

> **Placement is queue-aware.**  
> **Authority is execution-scoped.**  
> **Ownership is fenced in DSQL.**

The earlier versions of this note treated placement mainly as a routing-shard problem and briefly used DynamoDB as an advisory placement store. This revision removes DynamoDB from placement entirely and makes the queue / execution split explicit.

## Why revise the earlier direction

Temporal’s current server design uses Ringpop-backed membership and fixed History Shards; each History Shard owns workflow mutable state and internal task queues, which makes shard ownership, membership, and internal queue processing tightly coupled. Temporal also states that the total number of History Shards is fixed at cluster creation.[^temporal-server][^temporal-history]

That is coherent for Temporal, but it is not the design Tokeira wants.

Tokeira does **not** want:

- an external coordination datastore on the request path,
- a shard abstraction that also owns durable queue processors,
- namespace-wide homing that is too coarse for uneven queue traffic,
- or raw membership convergence to be the correctness mechanism.

Instead, Tokeira wants:

- controller-driven but advisory placement,
- cached routing at the edge,
- DSQL fence rows as the only authoritative ownership record,
- and enough placement granularity to isolate hot queues without moving individual workflow runs continuously.

## Core principles

### 1. No external coordination store on the request path

The hot path for a workflow mutation or worker poll should be:

1. Edge resolves the operation to either a queue-home or an execution-home.
2. Edge consults its **local cached placement map**.
3. Request goes to the selected runtime node.
4. Runtime routes to the owning lane and run actor or broker.
5. Run actor commits through DSQL.

There should be **no DynamoDB read**, **no controller RPC**, and **no membership lookup** on the hot path.

### 2. Membership is advisory; DSQL fencing is authoritative

Aurora DSQL uses optimistic concurrency control and resolves conflicting writes at commit time, with conflicting transactions surfacing serialization errors that must be retried.[^dsql-occ][^dsql-working-with]

That makes DSQL the right place to hold the authoritative ownership fence for placement. Membership and placement can be stale for a short time as long as stale owners cannot commit.

### 3. Queue is the right placement hint; execution is the right authority object

The queue tells Tokeira where:

- workers naturally poll,
- backlog and live-ready state should live,
- and new executions on that queue should usually begin.

The workflow execution tells Tokeira where:

- signals,
- updates,
- cancels,
- exact-run operations,
- and current-run semantics

must be handled.

This is why Tokeira uses **queue-home** and **execution-home** as different concepts.

### 4. Routing granularity should be finer than lease granularity

Tokeira should use:

- a **large queue-partition space** for even spread and cheap rebalance, and
- a **smaller lease-bundle space** for authoritative ownership.

That avoids renewing or moving tens of thousands of tiny authoritative leases individually.

### 5. The workflow run remains the unit of correctness

As elsewhere in Tokeira, **run ordering** is the correctness boundary. Cells, bundles, and queue partitions are placement devices, not execution subsystems.

## Placement roles

### Edge

The edge:

- routes polls by **queue partition home**,
- routes start requests by **queue-aware start placement**,
- routes signals/updates/cancels by **execution-home**,
- caches `bundle -> owner` and `queue-partition -> preferred cell` maps,
- refreshes its cache on `NotShardOwner`, bundle-generation change, or controller update.

### Runtime node

A runtime node:

- participates in placement through a long-lived control stream,
- owns zero or more authoritative lease bundles,
- hosts lanes and run actors,
- renews bundle leases in DSQL,
- runs sweepers after bundle acquisition or takeover,
- may also host queue-home broker partitions.

### Placement controller

A placement controller:

- records what it hears from each runtime node,
- plans shard moves from the store,
- publishes routes and sends changes as it sees them,
- never becomes the correctness authority for ownership.

It doesn't move shards for balance. As a rule it offers a free shard to the node that owns
the fewest among those with a free place. It asks a node to give shards up only if that node
is of an older release during an upgrade, or is being drained. So a node that joins when
every shard has an owner gets none until another node gives some up or is lost.

This controller should run as a small internal ECS service. ECS Service Connect is a good fit for the controller/runtime and edge/controller traffic because it gives ECS services stable service endpoints and connectivity without introducing a separate gossip substrate.[^ecs-sc][^ecs-sc-concepts]

### DSQL lease authority

DSQL is the only authoritative ownership plane. A runtime owns a bundle only if the DSQL lease row says it does.

## Queue-home and execution-home

### Queue-home

`queue_home` is the placement preference for a queue family partition.

Conceptual key:

- `namespace_id`
- `task_queue`
- `task_kind` (`workflow` or `activity`)
- `queue_partition`

`queue_home` is used for:

- worker poll routing,
- live-ready and backlog ownership,
- default start placement for new workflow executions.

### Execution-home

`execution_home` is the authoritative home of a workflow execution or run chain.

Conceptual keys:

- `(namespace_id, workflow_id)` for current execution lookup,
- `run_id` for exact-run operations.

`execution_home` is used for:

- signals,
- updates,
- cancels / terminate,
- current execution pointer updates,
- exact-run operations,
- authoritative workflow-task and activity-state mutation.

### Why both are needed

A queue is not enough to identify the owner of a running workflow because many workflow operations do not naturally arrive with a queue. A workflow execution is not enough to optimize delivery locality because workers poll queues, not individual workflow IDs.

Tokeira therefore uses:

> **queue-home to choose where work should naturally start and where pollers should go,**  
> **execution-home to decide where workflow state is authoritatively mutated.**

## Membership during an upgrade

A fleet can go to a new release while it serves. In this note an **old**
node or controller runs the release before, and a **new** one runs this
release.

Each release has a data version, a number that says which stored values
its processes can read. A node reports its own when it opens a membership
stream, its long-lived connection to a controller. A missing version
counts as zero, the version of Tokeira 0.9.1. Before it registers, a new
node asks the controller for the data version that the controller
understands. If the controller can't answer or gives a lower one, the
node keeps asking and takes no shards.

New nodes send a heartbeat at least every five seconds. Once the schema
is prepared for the new release, each controller writes what it hears to
the table `node_sighting` in DSQL. A row gives the node's address, its
data version, the time of the last contact, the free places and the offers
that the node still has to answer. A **place** is room to take and recover
one shard, and a node has ten. A node that drains or disconnects has no
free places.

## Controller availability model

There is no leader. Every controller plans every move. Each reads the
reports of the nodes, the shard leases, the failed takes and the record of
the upgrade in one snapshot of the store. So controllers with the same
view choose the same next owner, even when the old and the next owner of a
shard talk to different controllers. Their clocks can disagree about when
a lease lapses or an offer times out. That does no harm, because only the
lease in DSQL gives a node the shard.

A controller ends a membership stream with `UNAVAILABLE`, even when it
stops. This tells a 0.9.1 node to reconnect. A new node reconnects even
after a clean end. Takes already under way continue and the node reports
their outcomes on the next stream. If all controllers are down, nodes
keep renewing their leases and using cached routes. New offers wait.

## Moving shards to a new release

A shard moves in three steps: its old owner **releases** the lease, a new
node **takes** it, and that node **recovers** the shard before it answers
calls. New nodes start beside the old ones and prepare the schema, and the
old ones serve every shard meanwhile.

**When the move begins.** It waits until at least as many new nodes as old
ones have been live for 30 seconds, or for less if an old node stops in
that time, and until no [process running alone](050-dsql-storage.md#standalone-ownership-in-tokeira_control_lease)
holds the store. Then a new node
[records the migrations](050-dsql-storage.md#prepared-migrations), and no
old node can start on the store after that. If no old node is left, the
node that takes the first shard records them.

**No way back for a shard.** The new node that takes a shard
[marks its lease](050-dsql-storage.md#coreshard_lease), and an old node can
never take a marked shard. Until the first mark, each pass checks again
that there are enough new nodes. If there are too few, free shards go to
old nodes. From the first mark on, controllers of this release offer
shards only to new nodes. An old controller can still offer an unmarked
shard to an old node.

**An old node gets one shard at a time.** A node of 0.9.x takes the shards
that it is offered one after another, and sends no heartbeat meanwhile. If
it is offered a shard that it already has, it recovers the shard again,
and the shard answers nothing until that is done. So a controller offers
each shard once, and offers the node another only when the store names an
owner for the last one and the node was heard from within one heartbeat
interval, five seconds by default. One more shard can thus wait behind a
long recovery. If the node is silent for three intervals, a shard that
waits there goes to another old node. If the node sends two heartbeats and
still nobody owns the shard, the shard is offered again, and nodes without
a missed offer come first. Small shards wait as well, because each node
gets at most one in a pass: the last of n free shards waits about
n / (4 × nodes) seconds, so about four seconds for 32 shards on two nodes.

**A standalone claim stops new offers in every stage.** Controllers of
this release reserve and offer no shards while a standalone server or
embedded engine holds the store, even after the upgrade finishes. Fleet
nodes keep renewing and serving the shards they hold. A process running
alone leaves those leases in place. After a crash the fleet waits up to
60 seconds for the claim to expire and another five minutes for the last
writes. An orderly release avoids that wait. Neither time grows with the
amount of data.

Controllers deal with free shards first. While shards move, they read
the store every 250 milliseconds, if it answers in time. Before a
controller asks for the first release, it waits for one normal placement
interval, which is five seconds by default, and one second more. By then
the other controllers read as often. A shard that is already free doesn't
wait for this.

1. The controller to which the old owner is connected asks it to release
   the shard. Before that it has found a new node with a free place that
   was heard from in the last ten seconds. A new node that hasn't
   recovered a shard yet gets only one. The controllers ask for no further
   release while a take is failing or a shard has been free for two
   seconds.
2. Once the shard is free, the controller to which the chosen new node is
   connected offers it to that node. It first reserves the place in DSQL.
   The place stays taken until the node reports that it serves the shard,
   has refused it or has failed to take it. A heartbeat can cross an offer
   on its way, so a heartbeat that doesn't name the shard frees no place.
3. If there is no outcome after five seconds and the shard is still free,
   it can be offered to another node. The first node still owes its
   answer. If two nodes try to take the shard, the one that finds another
   owner reports a refusal.

If a shard stays free for two seconds without an offer or a failure, any
controller can offer it to a new node that it hears. So the shard goes on
moving if the controller of the chosen node stops.

**After a failed take** the node stays connected. Its controller returns
the place and records the node, shard, error and time in the table
`take_failure`. Until its next success that node gets one shard at a time.
The controllers choose the next node like this:

- They prefer a node that hasn't failed this shard.
- If the shard's lease has lapsed, they avoid its last owner as long as
  another node has room and hasn't failed the shard twice. Once the last
  owner has failed too, it is treated like the others.
- If every node has failed, they wait five seconds after the latest
  failure. Then they try the node whose last failure is the oldest.

If a failing shard stays free for 30 seconds without an offer or another
failure, each controller can try its own nodes. A node that has already
failed the shard waits five seconds more, so that an untried node comes
first. When a node reports that it serves the shard, its controller
clears the failures.

**What stops answering.** Calls for a moving shard need retries from its
release until its [recovery](090-failover-and-recovery.md#shard-failover)
has ended. The more open runs the shard has, the longer that takes. The
other shards answer. See [Upgrading Tokeira](../operations/upgrades.md)
for when to remove the old nodes.

## Queue partitions and lease bundles

### Queue partitions

Use a large fixed queue-partition space. The exact count is an implementation choice, but it should be large enough that one hot queue can be split and rebalanced without moving an entire namespace.

A useful mental model is:

- queue family = `(namespace, task_queue, task_kind)`
- queue partition = `hash(placement_key) mod N`

`placement_key` should prefer:

1. an explicit application affinity key if provided,
2. otherwise the `workflow_id`,
3. otherwise a deterministic fallback.

### Lease bundles

Group authoritative work into a smaller set of DSQL lease bundles.

A bundle is the authoritative ownership unit used for fenced commit rights. Bundles may contain many queue partitions and many workflow executions.

### Why bundles matter

If authoritative ownership were per queue partition or per routing shard, the system would create unnecessary write volume for lease renewals and rebalances. Bundling keeps routing fine-grained while keeping the authoritative lease set small.

## DSQL authoritative lease table

A bundle's lease is the [shard lease](050-dsql-storage.md#coreshard_lease),
a row that names the owner and the time until which it holds the shard.
Its `epoch` is a number that grows on each release and takeover. Renewing
a lease leaves the epoch alone. The mark of an upgrade keeps the shard out
of reach of 0.9.1, even after a release.

## Commit fencing

A fleet node reads the owner and epoch of the execution's home in
`shard_lease` with `FOR KEY SHARE` in the transaction that writes the run.
Both must match the lease it holds. The epoch is part of a key, so a
concurrent release or takeover conflicts with that write. A renewal
leaves the key alone.

## Routing state distribution

Edges and runtimes don't ask DSQL where a shard is on each request. They
get the routes from a controller and keep them. The controller sends a
snapshot of shard owners, epochs and node addresses, then keeps the
routing stream open. It publishes a change as soon as a pass sees it. Each
stream numbers its own updates. A slow reader gets the changes from its
last table to the latest one.

While a shard has no owner, the route names the next one. The call
`RefreshBundle`, which asks for a single route, uses the same rule. If
there is nobody to name, the controller keeps the last route. This matters
because an old node takes a missing route to mean that the shard is its
own. A call that reaches the next owner too early gets `UNAVAILABLE`.
Taking the lease changes the epoch, so the route goes out again even if
the address is unchanged.

If a controller can't refresh its view of the store for 20 seconds, it
ends its routing streams with `UNAVAILABLE`. (That is three placement
intervals and five seconds, so it is longer if the interval is set above
its default of five seconds.) It needs a fresh view to serve a new stream.
Nodes keep their last routes and reconnect. On both the routing and the
membership connection, a new node sends a ping after five seconds of quiet
and allows ten seconds for an answer.

## Stale-route recovery

A runtime that doesn't hold a shard rejects a request for it with
`NotShardOwner`. The edge can discard that route and ask for a fresh one.
If it cannot reach the owner, a gRPC client gets `UNAVAILABLE` and can
retry. The lease check protects the run even when the route is wrong.

## How this note relates to dynamic placement

This note is intentionally about **structure**:

- who owns what,
- what is authoritative,
- how edges and runtimes find owners,
- and what abstractions exist.

The policy for *when* to move queue partitions or rebias starts belongs in [037-dynamic-placement](037-dynamic-placement.md).

## Review questions

1. Is the queue-home / execution-home split clear enough for both poll routing and exact-run APIs?
2. Is the bundle size likely to be small enough for smooth rebalance, but large enough to keep lease churn cheap?
3. Should queue partitions be globally sized, or should hot queues be allowed to split to a larger partition count than cold queues?
4. Is `NotShardOwner` + cache refresh an acceptable user-visible retry path for all public APIs, or do some need special handling?

## References

[^temporal-server]: Temporal Server, official docs: https://docs.temporal.io/temporal-service/temporal-server
[^temporal-history]: Temporal History Service architecture doc: https://github.com/temporalio/temporal/blob/main/docs/architecture/history-service.md
[^dsql-occ]: Aurora DSQL concurrency control: https://docs.aws.amazon.com/aurora-dsql/latest/userguide/working-with-concurrency-control.html
[^dsql-working-with]: Aurora DSQL migration / working guide: https://docs.aws.amazon.com/aurora-dsql/latest/userguide/working-with-postgresql-compatibility-migration-guide.html
[^ecs-sc]: Amazon ECS Service Connect: https://docs.aws.amazon.com/AmazonECS/latest/developerguide/service-connect.html
[^ecs-sc-concepts]: Amazon ECS Service Connect concepts: https://docs.aws.amazon.com/AmazonECS/latest/developerguide/service-connect-concepts.html
