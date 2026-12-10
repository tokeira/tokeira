# Requirements Document: A Healthy Number of DSQL Connections

## Introduction

A DSQL cluster's connections are one resource shared by everything that uses the cluster. This spec treats
them that way:

- each engine node holds as many connections as its share of the cluster allows, never a small, fixed
  number;
- the whole fleet opens connections from one budget, and no node paces itself.

The two halves follow from how DSQL charges and limits connections:

- **Holding a connection is free.** DSQL bills for database activity and storage, not for connections, and
  an idle connection costs nothing ([Aurora DSQL pricing](https://aws.amazon.com/rds/aurora/dsql/pricing/)).
  A node that holds few connections saves nothing. Its work only queues for them while DSQL has room to
  spare.
- **Opening a connection is scarce, and the scarcity is shared.** A cluster admits 100 new connections a second
  with a burst of 1,000, and holds at most 10,000 at once. Every process that uses the cluster spends from
  those same quotas. A limit that one node keeps for itself does not keep the cluster within them: a hundred
  nodes that each pace themselves at 10 a second can ask for 1,000 a second.

Today the engine gets both halves wrong:

- A `tokeirad` node holds at most 50 connections, a code default that no configuration reaches, and reads
  get 10 of them. A placement controller's share can only lower the 50, never raise it.
- The embedded engine holds 8 connections by default and refuses more than 16. It opens them at 8 a second.
- The nodes of a fleet share one rate limiter in DynamoDB. But a node that cannot reach DynamoDB paces itself
  for 30 seconds, at its share of the rate or at 10 a second. After DSQL refuses a connection, each node
  backs off on its own.

On a load rig, the engine on `main` ran cleanly at 100 new workflows a second and failed every start at 250 a
second. At 250 a second it was using less than one of its 16 cores. All 10 read connections were in use and
more than 22,000 operations were waiting for one (see *Evidence*).

This spec makes six changes:

1. **The engine plans on nine tenths of each cluster quota.** That is 9,000 connections, 90 new connections a
   second and a burst of 900 by default. The last tenth covers connections the ledger does not book, such as
   those `tkr schema` opens, and the ledger's own error.
2. **A node holds its share of the cluster.**
   - A node that is the cluster's only engine holds the whole budget: about 9,000 connections.
   - A node in a fleet holds the share its placement controller gives it.
   - Only the node's own process limits can lower that number: its open files and its memory.
3. **One ledger admits every new connection, fleet-wide.**
   - Every connection any node opens is booked from one ledger before it is tried.
   - The ledger also counts the connections each node holds, so the fleet never holds more than the budget.
   - A node never paces itself, not even when the ledger is out of reach. It then keeps to its share of the
     ledger's budget.
4. **A refusal stops the fleet, not one node.**
   - When DSQL refuses a connection, the ledger stops admitting connections to every node.
   - One probe connection then tests DSQL before the rest resume.
   - After a quiet spell the burst reopens in small steps, so DSQL refusing the first connections stops the
     rest.
5. **Callers come first, and rotation waits.**
   - Connections that callers are waiting for come before connections that only top a node up.
   - Connections reach their end of life one at a time, at an even pace, and give way when the rate is busy.
6. **No connection is wasted.**
   - A connection that DSQL has closed leaves the count at once.
   - A caller that gives up on an operation does not cost a connection.
   - Each class of operation keeps a reserved minimum and shares the rest.

Nothing here is configurable. Every number is derived from DSQL's published quotas or from the node's own
process limits.

**Authority.** The quotas are those on the
[Aurora DSQL quotas page](https://docs.aws.amazon.com/aurora-dsql/latest/userguide/CHAP_quotas.html). The
billing model is that on the [pricing page](https://aws.amazon.com/rds/aurora/dsql/pricing/). No Temporal
behaviour is involved: connection management is Tokeira's own.

**Siblings.** This spec changes requirements in [dsql-reservoir-redesign](../dsql-reservoir-redesign/requirements.md),
[shard-placement-membership](../shard-placement-membership/requirements.md) and
[managed-embedded-dsql](../managed-embedded-dsql/requirements.md). The table under *Contract Policy* lists
each one. [load-driven-admission](../load-driven-admission/requirements.md) reads the permit wait this spec
changes. Its validation runs wait on this spec, because a fixed pool decides where `main` overloads.

## Glossary

- **Engine**: a `tokeirad` node or an embedded engine that stores on DSQL.
- **Fleet**: every engine process that uses one DSQL cluster.
- **Cluster connection limit**: the most connections a DSQL cluster holds at once. It is 10,000 by default
  and can be raised through a quota increase. DSQL refuses a connection past it with SQLSTATE `53300`.
- **Cluster connection rate**: how fast new connections may open on a cluster: 100 a second, with a burst of
  1,000. It cannot be changed. DSQL refuses a connection over it with SQLSTATE `53400`.
- **Budget**: nine tenths of the cluster connection limit, of the cluster connection rate and of its burst.
  By default that is 9,000 connections, 90 a second and a burst of 900.
- **Reserve**: the tenth of each quota that the budget leaves out.
- **Ledger**: the record that admits every new connection in the fleet and counts the connections each node
  holds. `tokeirad` keeps it in DynamoDB. An embedded engine that is a sole owner keeps it in its own process.
- **Sole owner**: an engine process that holds its cluster's owner claim. That is the `tokeirad-owner` claim
  of a `tokeirad` running without a placement controller, or the `embedded-owner` claim of the embedded engine.
  The claim makes it the only engine using the cluster.
- **Fleet node**: a `tokeirad` node that a placement controller budgets.
- **Share**: the connections a node may hold, and the part of the budget's rate and burst that is the node's
  when the ledger is out of reach. A sole owner's share is the whole budget. A fleet node's share comes from
  the controller's latest connection budget directive: its `capacity` and its `rate_per_second`.
- **Process limits**: the engine process's open-file limit and memory limit.
- **Connection target**: the number of connections a node holds. It is the node's share, lowered only by its
  process limits.
- **Starting connections**: the connections a node opens before it serves. That is a twentieth of its
  connection target, and at least one for each class.
- **Reservoir**, **Refiller**: a node's DSQL connections, and the task that opens them, as in
  [dsql-reservoir-redesign](../dsql-reservoir-redesign/requirements.md).
- **Placement_Controller**: the controller that budgets a fleet's nodes, as in
  [shard-placement-membership](../shard-placement-membership/requirements.md).
- **Class**: the kind of storage operation a connection serves: `control`, `commit`, `read`, `projection` or
  `maintenance`.
- **Class_Budget**: the admission that gives each operation a connection for its class.
- **Reserved minimum**: the connections a class can always use, however busy the other classes are.
- **Shared connection**: a connection of the target that no class has reserved. Any class may use it.
- **Priority**: why a node asks the ledger for a connection:
  - `needed`: a caller is waiting for a connection, or the node holds fewer than its starting connections;
  - `refill`: the node is topping up to its target;
  - `rotation`: the node is replacing a connection near the end of its life.
- **Pause**: a period in which the ledger admits no connection to any node, after DSQL has refused one.
- **Probe**: the single connection the ledger admits when a pause ends, to test whether DSQL accepts
  connections again.
- **Lifetime**: 50 minutes. A node replaces each of its connections about once per lifetime.

## Target State

- A sole owner holds about 9,000 connections, and each node of a fleet of N holds about 9,000 / N. Only a
  node's own process limits hold it to fewer, and then it says so.
- Every new connection, on every node, is booked from the ledger before it is tried. No node has a rate of its
  own, as a default or as a fallback.
- A refusal from DSQL pauses the whole fleet. One probe connection ends the pause.
- A node serves once it holds its starting connections. It keeps opening connections until it holds its
  target, after callers' needs and before rotation.
- Connections are replaced one at a time, at an even pace of a whole target per lifetime.
- A connection that DSQL closes leaves the count at once. A caller that gives up never costs a connection.
- Each class keeps a reserved minimum. The rest of the target is shared.
- No connection count, rate, burst, creation concurrency or class share is configurable. The embedded
  engine's `limits` fields are still accepted, so existing host configurations load, but they are ignored
  with a warning.
- Connections are still never closed for being idle.

Out of scope:

- How much DSQL work each operation does, which is what DSQL bills for.
- The number of round trips an operation makes while it holds a connection.
- The start limit of [load-driven-admission](../load-driven-admission/requirements.md).
- How slowly a node restarts after an overload; see *Notes*.

## Evidence From Current Code

Each anchor is at `main` as of this spec.

| What | Where | Today |
| --- | --- | --- |
| The target | `default_target_ready`, `crates/tokeira-storage/src/dsql/config.rs:36` | 50, a code default |
| The target's floor | `MIN_TARGET`, `crates/tokeira-storage/src/dsql/config.rs:34` | 5, one per class |
| Creations in flight | `default_inflight_limit`, `crates/tokeira-storage/src/dsql/config.rs:40` | 8 |
| How `tokeirad` builds its pool | `crates/tokeira-engine/src/lib.rs:2713` | `..DsqlPoolConfig::default()`; no configuration reaches the target |
| The class split | `default_allocations`, `crates/tokeira-storage/src/dsql/connection.rs:1218` | control 10%, commit 50%, read 20%, projection 10%, maintenance the rest; each class only its own |
| A directive | `apply_connection_budget`, `crates/tokeira-storage/src/dsql/connection.rs:484` | `min(configured target, max_reservoir_size, capacity)`, so it can only lower 50 |
| The controller's split | `compute_connection_budget`, `crates/tokeira-controller/src/placement.rs:165` | the whole 10,000 connections and 100 a second divided among nodes, with no reserve |
| The shared limiter | `crates/tokeira-storage/src/dsql/distributed_bucket.rs` | one DynamoDB item per endpoint, at the full 100 a second and burst of 1,000 |
| The node's own pace | `FALLBACK_PERIOD`, `FALLBACK_RATE`, `crates/tokeira-storage/src/dsql/distributed_bucket.rs:69–72` | after a DynamoDB failure, 30 seconds at the node's rate share, or at 10 a second without one |
| A refusal | `REFILLER_MAX_BACKOFF`, `crates/tokeira-storage/src/dsql/reservoir.rs:102` | each node backs off on its own, from 250 ms doubling to 10 seconds |
| Lifetimes | `assign_lifetime`, `crates/tokeira-storage/src/dsql/reservoir.rs:829` | 50 minutes plus a random 0–4 minutes, so connections opened together end together |
| A dead idle connection | module documentation, `crates/tokeira-storage/src/dsql/operation.rs` | nothing checks a ready connection; it is found dead when a caller uses it |
| A caller that gives up during `BEGIN` | `guard_transaction_start`, `crates/tokeira-storage/src/dsql/connection.rs:1056` | the connection is retired, and replacing it costs a new connection |
| Pressure | `crates/tokeira-storage/src/dsql/connection.rs:317` | a warning, and nothing else |
| The embedded envelope | `crates/tokeira-config/src/embedded.rs:18–25` | 8 connections (at most 16), 2 creations in flight (at most 4), 8 a second (at most 16), burst 2 (at most 4) |
| The embedded limiter | `crates/tokeira-storage/src/dsql/connection_coordinator.rs` | a process-local token bucket at the envelope's rate |
| The sole-owner claim | `crates/tokeira-engine/src/node_claim.rs` | a `tokeirad` without a controller takes `tokeirad-owner`; the embedded engine takes `embedded-owner` |
| The quota defaults the repo encodes | `crates/tokeira-config/src/lib.rs:1713–1723` | 10,000 connections, 100 a second, burst 1,000 |

The quotas page gives these limits:

- a cluster holds at most 10,000 connections by default, and that limit can be raised;
- connections open at up to 100 a second with a burst of 1,000, and neither can be raised;
- a connection lasts at most 60 minutes, and a transaction at most 5 minutes.

The load rig ran `main` with the start-admission change, on 16 Graviton cores, against a fresh cluster:

| New workflows a second | Outcome | Engine CPU | Read connections |
| --- | --- | --- | --- |
| 100 | every workflow completed; p99 480 ms | about half a core | permit wait p99 33–53 ms |
| 250 | every start timed out | under one core | 10 of 10 in use, more than 22,000 waiting |

## Contract Policy

| Surface | Today | Target | On invalid input | Side effect |
| --- | --- | --- | --- | --- |
| `DsqlPoolConfig.target_ready` | 50 | Replaced by the connection target (Requirement 1) | Not configurable | None |
| `DsqlPoolConfig.inflight_limit` | 8 | Enough creations in flight to use every admission the ledger grants (Requirement 3.9) | Not configurable | None |
| Class allocations | Fixed split of the target | Reserved minimums and shared connections (Requirement 10) | Not configurable | None |
| Connection lifetimes | 50 minutes plus a random 0–4 minutes | Even rotation over a 50-minute lifetime (Requirement 7) | Not configurable | None |
| DynamoDB item `dsql_connect_gcra#{endpoint}` | The fleet's arrival time | Superseded by the ledger, whose layout the design sets | None | The design says how a fleet moves from one to the other |
| `FALLBACK_RATE`, `FALLBACK_PERIOD` | 10 a second, 30 seconds | Removed; a node out of reach of the ledger keeps to its share (Requirement 4) | None | None |
| Refiller backoff after a refusal | Per node | Replaced by the fleet-wide pause and probe (Requirement 5); other connection failures still back off per node | None | None |
| `EmbeddedDsqlLimits.max_connections` | Default 8, at most 16 | Accepted and ignored with a warning (Requirement 1.8) | Never refused | None |
| `EmbeddedDsqlLimits.concurrent_connection_creations` | Default 2, at most 4 | Accepted and ignored with a warning | Never refused | None |
| `EmbeddedDsqlLimits.connection_rate_per_second` | Default 8, at most 16 | Accepted and ignored with a warning; the in-process ledger runs at the budget's rate | Never refused | None |
| `EmbeddedDsqlLimits.connection_burst` | Default 2, at most 4 | Accepted and ignored with a warning; the in-process ledger runs at the budget's burst | Never refused | None |
| Controller `dsql_connection_capacity_budget` | Default 10,000, divided whole | Still the cluster connection limit, so a raised quota can be declared; the controller divides nine tenths of it (Requirement 1.4) | Unchanged | None |
| Controller `dsql_connection_rate_budget` | Default 100, divided whole | Still the cluster connection rate; the controller divides nine tenths of it (Requirement 1.4) | Unchanged | None |
| `ConnectionBudgetDirective.capacity` | Budget / nodes; can only lower 50 | Budget less the reserve, divided among nodes; sets the node's share | Unchanged | None |
| `ConnectionBudgetDirective.rate_per_second` | Rate / nodes | The budget's rate divided among nodes; used only while the ledger is out of reach | Unchanged | None |
| `ConnectionBudgetDirective.max_reservoir_size` | The whole budget | Unchanged | Unchanged | None |

Sibling requirements this spec replaces:

| Spec | Requirement | Replaced by |
| --- | --- | --- |
| dsql-reservoir-redesign | 7.3: admit 1,000 at once and 100 a second | 3.2 |
| dsql-reservoir-redesign | 7.8–7.10: the fallback limiter and its 10 a second | 4 |
| dsql-reservoir-redesign | 8.5: without a controller, a node holds its configured target | 1.1, 1.5 |
| dsql-reservoir-redesign | 9.1, 9.6, 9.7: the fixed class split, recomputed from the target, at least five | 10 |
| dsql-reservoir-redesign | 11.1: `target_ready` = 50, `lifetime_jitter` up to 4 minutes and `inflight_limit` = 8 | 1.5, 3.9, 7 |
| dsql-reservoir-redesign | 12.4, for refusals only: a per-node backoff | 5 |
| dsql-reservoir-redesign | 15.1, 15.3: warm up to `target_ready` before serving | 9 |
| shard-placement-membership | 9.1.1: divide the whole connection budget | 1.4 |
| shard-placement-membership | 9.2.2: cap at `min(configured_target_ready, …)` | 1.2, 1.5 |
| shard-placement-membership | 9.2.5: run at the configured `target_ready` until a directive arrives | 1.3 |
| managed-embedded-dsql | 6.5–6.12 and the default resource envelope | 1.7, 1.8, 3.4 |

## Requirements

### Requirement 1: A node holds its share of the cluster

**User Story:** As an operator, I want each engine node to hold as many DSQL connections as the cluster's quota
allows it, so that its work never queues for connections that DSQL would give it for nothing.

#### Acceptance Criteria

1. WHERE a node is a sole owner, THE Engine SHALL set the node's share to the whole budget.
2. WHERE a node is a fleet node that has received a connection budget directive, THE Engine SHALL set the
   node's share from the latest directive.
3. WHILE a fleet node has received no connection budget directive, THE Engine SHALL hold no more than one
   connection for each class.
4. THE Placement_Controller SHALL divide nine tenths of its `dsql_connection_capacity_budget`, and nine tenths
   of its `dsql_connection_rate_budget`, among its active nodes.
5. THE Engine SHALL set a node's connection target to its share, lowered only by Requirement 2.
6. WHERE a node is a sole owner, THE Engine SHALL take the cluster connection limit as DSQL's default of
   10,000.
7. THE Engine SHALL NOT take a connection target, a connection rate, a burst, a number of creations in flight
   or a class share from configuration.
8. WHEN the embedded engine's configuration sets a field of `limits`, THE Engine SHALL accept the
   configuration, SHALL ignore the field, and SHALL log one warning that names the field as no longer used.

### Requirement 2: The process's own limits

**User Story:** As an operator, I want a node to hold no more connections than its own process can carry, and
to tell me when that keeps it below its share, so that a small host neither runs out of files or memory nor
quietly runs short of connections.

#### Acceptance Criteria

1. WHEN a node starts and its open-file soft limit is below its hard limit, THE Engine SHALL raise the soft
   limit to the hard limit.
2. THE Engine SHALL lower a node's connection target so that its DSQL connections use no more than half of the
   process's open-file limit.
3. THE Engine SHALL lower a node's connection target so that its DSQL connections use no more than a quarter of
   the process's memory limit, at a per-connection cost measured on the engine and fixed in code.
4. WHERE the process has no memory limit of its own, THE Engine SHALL take the host's memory as the process's
   memory limit.
5. IF a process limit lowers a node's connection target below its share, THEN THE Engine SHALL log one warning
   that names the limit, its value, the target it allows and the share.
6. IF the process limits allow fewer than one connection for each class, THEN THE Engine SHALL refuse to start
   with an error that names the limit, its value and how to raise it.
7. WHERE a Tokeira platform definition runs the engine, THE platform definition SHALL set the engine's
   open-file limit high enough that Requirement 2.2 does not lower the target below the share.

### Requirement 3: One ledger for the fleet

**User Story:** As an operator, I want every connection any node opens to be booked from one ledger that the
whole fleet shares, so that the fleet keeps within DSQL's connection quotas however many nodes it has.

#### Acceptance Criteria

1. THE Engine SHALL obtain an admission from the Ledger before it tries any new DSQL connection, on every
   node, at startup and at any other time.
2. THE Ledger SHALL admit no more than the budget's rate and burst across the whole fleet.
3. WHERE the engine is `tokeirad`, THE Ledger SHALL be kept in DynamoDB, as one record shared by every
   `tokeirad` process that uses the cluster.
4. WHERE the engine is an embedded engine that is a sole owner, THE Ledger SHALL be kept in the engine's own
   process.
5. THE Engine SHALL NOT pace a node's connections by a rate of the node's own, as a default or as a fallback,
   except as Requirement 4 allows.
6. THE Ledger SHALL record how many connections each node holds, and SHALL drop a node's record when the node
   has not renewed it within a lapse period fixed in code.
7. THE Ledger SHALL NOT admit a connection that would take the connections the fleet holds past the budget.
8. THE Ledger SHALL keep the writes to any one DynamoDB item below DynamoDB's per-item write limit, however
   many nodes the fleet has.
9. WHILE a node holds fewer connections than its target, THE Refiller SHALL keep enough creations in flight to
   use every admission the Ledger grants the node.

### Requirement 4: When the ledger is out of reach

**User Story:** As an operator, I want a node that cannot reach the ledger to stay within its part of the
budget, so that losing DynamoDB slows the fleet's refills without taking it past DSQL's quotas.

#### Acceptance Criteria

1. IF a node cannot reach the Ledger, THEN THE Engine SHALL open connections on that node only within its
   share of the budget's rate and burst.
2. THE Engine SHALL size every node's share so that the shares of all nodes add up to no more than the budget.
3. IF a node can reach neither the Ledger nor a share, THEN THE Engine SHALL open no connection on that node,
   and SHALL log one warning that it is waiting for one of them.
4. WHILE a node cannot reach the Ledger, THE Engine SHALL apply Requirement 5's pause and probe within the
   node.
5. WHEN a node reaches the Ledger again, THE Engine SHALL charge the Ledger for the connections the node opened
   while it was out of reach, and SHALL book from the Ledger again.
6. WHILE a node cannot reach the Ledger, THE Engine SHALL report that through one warning log when it begins
   and a gauge that reads one until the Ledger answers again.

### Requirement 5: A refusal stops the fleet

**User Story:** As an operator, I want a refusal from DSQL to stop every node from opening connections until
DSQL accepts them again, so that the fleet never prolongs a refusal storm by asking again from every node.

#### Acceptance Criteria

1. WHEN DSQL refuses a connection with SQLSTATE `53400` or `53300`, THE Engine SHALL record the refusal in the
   Ledger.
2. WHEN the Ledger records a refusal, THE Ledger SHALL begin a pause in which it admits no connection to any
   node.
3. THE Ledger SHALL make the first pause one second long, and SHALL double each following pause, up to 30
   seconds, until a probe succeeds.
4. WHEN a pause ends, THE Ledger SHALL admit one probe to one node, and SHALL admit no other connection until
   the probe succeeds or is refused.
5. WHEN the probe succeeds, THE Ledger SHALL reopen the burst from empty.
6. WHEN the Ledger has admitted no connection for a second, THE Ledger SHALL reopen the burst in steps that
   start small and grow, rather than all at once.
7. WHILE a pause lasts, THE Reservoir SHALL keep every connection it holds in service.

### Requirement 6: Callers come first

**User Story:** As an operator, I want connections that callers are waiting for to open before connections
that only top a node up, so that a busy rate delays topping up and rotation, never work in progress.

#### Acceptance Criteria

1. THE Engine SHALL give every request for an admission one priority: `needed`, `refill` or `rotation`.
2. WHEN the budget's rate allows another connection, THE Ledger SHALL admit a `needed` request, even if that
   spends the last of the burst.
3. THE Ledger SHALL admit a `refill` request only while at least a tenth of the budget's burst remains.
4. THE Ledger SHALL admit a `rotation` request only while at least half of the budget's burst remains.
5. THE Ledger SHALL admit waiting requests of one priority in turn across nodes, so that no node fills up
   while another waits at the same priority.

### Requirement 7: Connections are replaced at an even pace

**User Story:** As an operator, I want each node to replace its connections one at a time at a steady pace, so
that replacing old connections never turns into a burst against DSQL's rate.

#### Acceptance Criteria

1. THE Reservoir SHALL replace its connections one at a time, at an even pace that replaces the whole
   connection target once per lifetime.
2. WHEN the Reservoir replaces a connection, THE Reservoir SHALL open the replacement before it retires the
   connection.
3. WHEN the Ledger does not admit a replacement, THE Reservoir SHALL keep the connection and try again at its
   next turn.
4. THE Reservoir SHALL NOT hand out a connection whose age, plus the 45-second guard window and DSQL's
   5-minute transaction limit, would exceed DSQL's 60-minute connection limit.
5. WHEN a connection reaches the age that Requirement 7.4 allows, THE Reservoir SHALL retire it, whether or
   not the Ledger admits its replacement.

### Requirement 8: No connection is wasted

**User Story:** As an operator, I want the count of a node's connections to be true and no connection to be
thrown away without cause, so that the fleet spends DSQL's connection rate only on connections it needs.

#### Acceptance Criteria

1. WHEN DSQL or the network closes a connection that is not in use, THE Reservoir SHALL retire the connection
   within one second.
2. THE Reservoir SHALL NOT hand a caller a connection that DSQL or the network has closed and that the
   Reservoir has had a second to notice.
3. WHEN a caller gives up on an operation while its connection is waiting on DSQL, THE Reservoir SHALL finish
   that exchange, roll back any transaction the operation left open, and return the connection to service.
4. THE Reservoir SHALL NOT retire a connection only because its caller gave up on an operation.
5. THE Reservoir SHALL count as held only connections that are open.

### Requirement 9: Serving starts with the starting connections

**User Story:** As an operator, I want a node to start serving as soon as it has enough connections to work
with, so that a large connection target never delays startup.

#### Acceptance Criteria

1. WHEN a node starts, THE Engine SHALL begin serving once the node holds its starting connections, or once
   the warmup timeout of 30 seconds passes, whichever comes first.
2. IF the warmup timeout passes before the node holds its starting connections, THEN THE Engine SHALL log a
   warning with the number of connections the node holds and SHALL begin serving with them.
3. WHILE a node holds fewer connections than its target, THE Refiller SHALL keep opening connections after
   the node begins serving.

### Requirement 10: Classes share the connections

**User Story:** As an operator, I want every class of storage operation to use any connection that is free,
while commits keep the connections they need, so that one class never queues behind connections another
class is not using.

#### Acceptance Criteria

1. THE Class_Budget SHALL give every class a reserved minimum of at least one connection.
2. THE Class_Budget SHALL give the `commit` class the largest reserved minimum.
3. THE Class_Budget SHALL derive every reserved minimum from the connection target as a fixed share in code.
4. WHEN an operation asks for a connection while a shared connection is free, THE Class_Budget SHALL admit the
   operation without waiting.
5. WHEN an operation asks for a connection while no shared connection is free and its class has a reserved
   connection free, THE Class_Budget SHALL admit the operation without waiting.
6. THE Class_Budget SHALL NOT admit an operation to a connection reserved for another class.
7. WHEN the connection target changes, THE Class_Budget SHALL recompute the reserved minimums from the new
   target.
8. THE Class_Budget SHALL report each class's reserved minimum, its connections in use and its wait for a
   connection.

### Requirement 11: Idle connections stay open

**User Story:** As an operator, I want a node to keep connections it is not using, so that a quiet spell
never turns into a burst of reconnections against DSQL's rate.

#### Acceptance Criteria

1. THE Reservoir SHALL NOT close a connection because it is idle.
2. THE Reservoir SHALL close a connection only when Requirement 7 replaces it, when it is broken or closed by
   DSQL, or when the node holds more connections than a lowered target.

### Requirement 12: What an operator sees

**User Story:** As an operator, I want to see how many connections each node aims to hold, what set that
number, and how the ledger is admitting connections, so that I can tell a healthy fleet from one held short
or stalled by refusals.

#### Acceptance Criteria

1. THE Engine SHALL export each node's connection target, its share, and the connections it holds as gauges.
2. THE Engine SHALL export what set the connection target, one of `share`, `open_files` or `memory`, as a
   label of the target gauge.
3. WHEN a node's connection target is set or changes, THE Engine SHALL log one line that names the target,
   the share and what set the target.
4. THE Engine SHALL count admissions by priority, refusals by SQLSTATE, pauses and probes, as metrics.
5. THE Engine SHALL export the connections the fleet holds, as the Ledger counts them, against the budget.

## Notes

- **Why one ledger.** Every node spends from the same three quotas, so only a record that every node books
  from can keep the fleet within them. A limit that one node keeps for itself, as a default or as a
  fallback, adds up across nodes: a hundred nodes at 10 a second can ask for 1,000 a second. While the
  ledger is out of reach, a node keeps to its share, and the shares add up to the budget. A share cannot
  borrow what other nodes are not using, so refills are slower while the ledger is away.
- **Why a tenth is held back.** Some connections to the cluster are never booked from the ledger:
  - `tkr schema setup` and `tkr schema status` each open an admin connection of their own;
  - a second embedded engine started against the same cluster connects to check the `embedded-owner` claim
    before it learns that another process holds it, and its ledger is its own;
  - a person may open a SQL session of their own.

  The ledger also errs a little. Its admissions follow each node's own clock, so nodes whose clocks differ
  can together admit slightly more than the rate. A node whose record lapses while it is stalled, rather than
  stopped, still holds its connections. The reserve absorbs both.
- **Why a refusal pauses everyone.** A refusal means the cluster's rate or count is spent, whichever node
  hears it. If each node backs off on its own, the others keep asking, and the storm lasts longer. A refused
  connection may itself cost DSQL a token; this spec assumes it does (see the open questions). Reopening the
  burst in small steps means a refusal of the first connections stops the rest.
- **Why rotation is even.** With a random lifetime, connections that open together close together. A fleet
  that started at once would replace most of its 9,000 connections within a few minutes, 50 minutes later,
  at about a third of the cluster's rate. At an even pace, 9,000 connections over 50 minutes is three a
  second.
- **Why a caller that gives up must not cost a connection.** DSQL cannot cancel a statement, so a statement
  whose caller has gone runs to the end anyway. Retiring the connection then costs a new connection on top.
  Under overload, when callers give up most, those connections would come out of the rate that recovery needs.
- **Restart after an overload.** On the rig, overloaded steps left hundreds of thousands of runs open. A
  restarted node then spent more than 25 minutes recovering its shards before it listened, at near-zero CPU.
  Recovery reads through the `read` class, so this spec's larger target should shorten it. The validation
  runs measure it again. If it stays slow, it is a separate defect.
- **A raised connection quota.** A fleet uses a raised quota once the controller's
  `dsql_connection_capacity_budget` declares it. A sole owner assumes 10,000, because the engine has no
  reliable way to read the cluster's applied quota.
- **Open questions**, each a short test on a throwaway cluster before the design settles:
  - Does a refused connection cost a token from the cluster's rate? Does a connection refused for the count
    (`53300`)?
  - How large is the burst DSQL actually allows? One earlier measurement accepted about 2,100 connections at
    once, not 1,000.
  - How quickly does a client see a connection that DSQL closes, idle or at 60 minutes?
  - How long does a DynamoDB write take in-Region, and at what write rate does one item throttle?
  - How much memory does one open connection cost the engine?
