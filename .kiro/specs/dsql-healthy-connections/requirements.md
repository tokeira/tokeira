# Requirements Document: A Healthy Number of DSQL Connections

## Introduction

An engine node holds as many DSQL connections as the cluster's quota allows it. It never runs on a small,
fixed number.

DSQL bills for database activity and storage, not for connections: an idle connection costs nothing
([Aurora DSQL pricing](https://aws.amazon.com/rds/aurora/dsql/pricing/)). What DSQL does limit is how many
connections a cluster holds and how fast new ones open. A node that holds few connections saves nothing.
Its work only queues for them while DSQL has room to spare.

Today every DSQL shape of the engine holds a small, fixed number:

- A `tokeirad` node holds at most 50 connections. The number is a code default that no configuration
  reaches. Reads get 10 of them.
- Under a placement controller, a node's share of the cluster can only lower that 50, never raise it.
- The embedded engine holds 8 by default and refuses more than 16. It opens them at 8 a second.

On a load rig, the engine on `main` ran cleanly at 100 new workflows a second and failed every start at 250 a
second. At 250 a second it was using less than one of its 16 cores. All 10 read connections were in use and
more than 22,000 operations were waiting for one (see *Evidence*).

This spec makes four changes:

1. **A node holds its share of the cluster.** A node that is the cluster's only engine holds the cluster's
   connection limit less a reserve. A node under a placement controller holds the share the controller
   gives it. Only the node's own process limits, open files and memory, can lower that number.
2. **Every new connection passes a limiter at DSQL's own rate.** Nodes that share a cluster keep sharing one
   limiter in DynamoDB. An embedded engine that owns its cluster limits itself to the cluster's full rate and
   burst, because no other engine opens connections to that cluster.
3. **A node serves as soon as it has enough connections to start.** It does not wait to hold its whole
   share.
4. **Classes share the connections.** Each class keeps a reserved minimum, and any class may use a connection
   no other class has reserved. A burst of reads no longer queues while commit connections sit idle.

Nothing here is configurable. Every number is derived from DSQL's published quotas or from the node's own
process limits.

**Authority.** The quotas are those on the
[Aurora DSQL quotas page](https://docs.aws.amazon.com/aurora-dsql/latest/userguide/CHAP_quotas.html), and
the billing model is that on the [pricing page](https://aws.amazon.com/rds/aurora/dsql/pricing/). No Temporal
behaviour is involved: connection management is Tokeira's own.

**Siblings.** This spec changes requirements in [dsql-reservoir-redesign](../dsql-reservoir-redesign/requirements.md),
[shard-placement-membership](../shard-placement-membership/requirements.md) and
[managed-embedded-dsql](../managed-embedded-dsql/requirements.md). The table under *Contract Policy* lists
each one. [load-driven-admission](../load-driven-admission/requirements.md) reads the permit wait this spec
changes. Its validation runs wait on this spec, because a fixed pool sets the point at which `main` overloads.

## Glossary

- **Cluster connection limit**: the most connections a DSQL cluster holds at once. It is 10,000 by default
  and can be raised through a quota increase. DSQL refuses a connection past it with SQLSTATE `53300`.
- **Cluster connection rate**: how fast new connections may open on a cluster: 100 a second, with a burst of
  1,000. It cannot be changed. DSQL refuses a connection over it with SQLSTATE `53400`.
- **Reserve**: the 1,000 connections of the cluster connection limit that no node counts on. They leave room
  for clients outside the engine (schema tools, a console, `psql`) and for a node that is replacing another.
- **Sole owner**: an engine process that holds its cluster's owner claim. That is the `tokeirad-owner` claim
  of a `tokeirad` running without a placement controller, or the `embedded-owner` claim of the embedded engine.
  The claim makes it the only engine using the cluster.
- **Fleet node**: a `tokeirad` node that a placement controller budgets.
- **Share**: the connections a node may hold. For a sole owner, it is the cluster connection limit less the
  reserve. For a fleet node, it is the `capacity` of the controller's latest connection budget directive.
- **Process limits**: the engine process's open-file limit and memory limit.
- **Connection target**: the number of connections a node holds. It is the node's share, lowered only by its
  process limits.
- **Starting connections**: the connections a node opens before it serves: 100, or its connection target if
  that is lower. One second of the cluster connection rate opens them.
- **Engine**: a `tokeirad` node or an embedded engine that stores on DSQL.
- **Reservoir**, **Refiller**: a node's DSQL connections, and the task that opens them, as in
  [dsql-reservoir-redesign](../dsql-reservoir-redesign/requirements.md).
- **Placement_Controller**: the controller that budgets a fleet's nodes, as in
  [shard-placement-membership](../shard-placement-membership/requirements.md).
- **Class**: the kind of storage operation a connection serves: `control`, `commit`, `read`, `projection` or
  `maintenance`.
- **Class_Budget**: the admission that gives each operation a connection for its class.
- **Reserved minimum**: the connections a class can always use, however busy the other classes are.
- **Shared connection**: a connection of the target that no class has reserved. Any class may use it.

## Target State

- A sole owner holds about 9,000 connections, and each node of a fleet of N holds about 9,000 / N. Only a
  node's own process limits hold it to fewer, and then it says so at startup.
- No connection count, rate, burst, creation concurrency or class share is configurable. The embedded
  engine's `limits` fields are still accepted, so existing host configurations load, but they are ignored
  with a warning.
- Every connection a node opens passes a limiter that keeps the engine within the cluster connection rate.
- A node serves as soon as it holds its starting connections. It keeps opening connections until it holds its
  target.
- Each class keeps a reserved minimum. The rest of the target is shared, so no operation waits for a
  connection while a shared one is free.
- Connections are still never closed for being idle.

Out of scope:

- How much DSQL work each operation does. That is what DSQL bills for.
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
| The controller's split | `compute_connection_budget`, `crates/tokeira-controller/src/placement.rs:165` | the whole `dsql_connection_capacity_budget` (10,000) divided among nodes, with no reserve |
| Pressure | `crates/tokeira-storage/src/dsql/connection.rs:317` | a warning, and nothing else |
| The embedded envelope | `crates/tokeira-config/src/embedded.rs:18–25` | 8 connections (at most 16), 2 creations in flight (at most 4), 8 a second (at most 16), burst 2 (at most 4) |
| The sole-owner claim | `crates/tokeira-engine/src/node_claim.rs` | a `tokeirad` without a controller takes `tokeirad-owner`; the embedded engine takes `embedded-owner` |
| The quota defaults the repo encodes | `crates/tokeira-config/src/lib.rs:1713–1723` | 10,000 connections, 100 a second, burst 1,000 |

From the quotas page: the connection limit per cluster is 10,000 by default and can be raised. The connection
rate is 100 a second with a burst of 1,000, and neither can be raised. A connection lasts at most 60
minutes, and a transaction at most 5 minutes.

What the rig showed, on `main` with the start-admission change, 16 Graviton cores, and a fresh cluster:

| New workflows a second | Outcome | Engine CPU | Read connections |
| --- | --- | --- | --- |
| 100 | every workflow completed; p99 480 ms | about half a core | permit wait p99 33–53 ms |
| 250 | every start timed out | under one core | 10 of 10 in use, more than 22,000 waiting |

## Contract Policy

| Surface | Today | Target | On invalid input | Side effect |
| --- | --- | --- | --- | --- |
| `DsqlPoolConfig.target_ready` | 50 | Replaced by the connection target (Requirement 1) | Not configurable | None |
| `DsqlPoolConfig.inflight_limit` | 8 | Enough creations in flight to open connections at the cluster connection rate (Requirement 3.4) | Not configurable | None |
| Class allocations | Fixed split of the target | Reserved minimums and shared connections (Requirement 5) | Not configurable | None |
| `EmbeddedDsqlLimits.max_connections` | Default 8, at most 16 | Accepted and ignored with a warning (Requirement 1.8) | Never refused | None |
| `EmbeddedDsqlLimits.concurrent_connection_creations` | Default 2, at most 4 | Accepted and ignored with a warning | Never refused | None |
| `EmbeddedDsqlLimits.connection_rate_per_second` | Default 8, at most 16 | Accepted and ignored with a warning; the limiter runs at the cluster connection rate | Never refused | None |
| `EmbeddedDsqlLimits.connection_burst` | Default 2, at most 4 | Accepted and ignored with a warning; the limiter's burst is the cluster's | Never refused | None |
| Controller `dsql_connection_capacity_budget` | Default 10,000, divided whole | Still the cluster connection limit, so a raised quota can be declared; the controller divides it less the reserve (Requirement 1.4) | Unchanged | None |
| Controller `dsql_connection_rate_budget` | Default 100 | Unchanged: the fallback limiter's rate share | Unchanged | None |
| `ConnectionBudgetDirective.capacity` | Budget / nodes | (Budget less the reserve) / nodes, and it now sets the share rather than only lowering 50 | Unchanged | None |
| `ConnectionBudgetDirective.max_reservoir_size` | The whole budget | Unchanged | Unchanged | None |
| `ConnectionBudgetDirective.rate_per_second` | Rate / nodes | Unchanged | Unchanged | None |

Sibling requirements this spec replaces:

| Spec | Requirement | Replaced by |
| --- | --- | --- |
| dsql-reservoir-redesign | 8.5: without a controller, a node holds its configured target | 1.1, 1.5 |
| dsql-reservoir-redesign | 9.1, 9.6, 9.7: the fixed class split, recomputed from the target, at least five | 5 |
| dsql-reservoir-redesign | 11.1: `target_ready` = 50 and `inflight_limit` = 8 | 1.5, 3.4 |
| dsql-reservoir-redesign | 15.1, 15.3: warm up to `target_ready` before serving | 4 |
| shard-placement-membership | 9.1.1: divide the whole connection budget | 1.4 |
| shard-placement-membership | 9.2.2: cap at `min(configured_target_ready, …)` | 1.2, 1.5 |
| shard-placement-membership | 9.2.5: run at the configured `target_ready` until a directive arrives | 1.3 |
| managed-embedded-dsql | 6.5–6.12 and the default resource envelope | 1.7, 1.8, 3.3 |

## Requirements

### Requirement 1: A node holds its share of the cluster

**User Story:** As an operator, I want each engine node to hold as many DSQL connections as the cluster's quota
allows it, so that its work never queues for connections that DSQL would give it for nothing.

#### Acceptance Criteria

1. WHERE a node is a sole owner, THE Engine SHALL set the node's share to the cluster connection limit less
   the reserve.
2. WHERE a node is a fleet node that has received a connection budget directive, THE Engine SHALL set the
   node's share to the latest directive's `capacity`.
3. WHILE a fleet node has received no connection budget directive, THE Engine SHALL set the node's share to
   the reserve.
4. THE Placement_Controller SHALL divide its `dsql_connection_capacity_budget`, less the reserve, among its
   active nodes.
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

1. THE Engine SHALL lower a node's connection target so that its DSQL connections use no more than half of the
   process's open-file limit.
2. THE Engine SHALL lower a node's connection target so that its DSQL connections use no more than a quarter of
   the process's memory limit, at a per-connection cost measured on the engine and fixed in code.
3. WHERE the process has no memory limit of its own, THE Engine SHALL take the host's memory as the process's
   memory limit.
4. IF a process limit lowers a node's connection target below its share, THEN THE Engine SHALL log one warning
   that names the limit, its value, the target it allows and the share.
5. IF the process limits allow fewer connections than the starting connections, THEN THE Engine SHALL refuse
   to start with an error that names the limit, its value and how to raise it.
6. WHERE a Tokeira platform definition runs the engine, THE platform definition SHALL set the engine's
   open-file limit high enough that Requirement 2.1 does not lower the target below the share.

### Requirement 3: Opening connections within DSQL's rate

**User Story:** As an operator, I want every connection the engine opens to pass a limiter at DSQL's own rate,
so that the engine opens connections as fast as DSQL allows and no faster.

#### Acceptance Criteria

1. THE Refiller SHALL take an admission from a rate limiter before each connection creation.
2. WHERE the engine is `tokeirad`, THE rate limiter SHALL be the DynamoDB token bucket shared by every node of
   the cluster, at the cluster connection rate and burst.
3. WHERE the embedded engine is a sole owner, THE rate limiter SHALL be process-local and SHALL admit at the
   cluster connection rate and burst.
4. WHILE a node holds fewer connections than its target, THE Refiller SHALL keep enough creations in flight to
   open connections at the cluster connection rate whenever the rate limiter admits them.
5. WHEN DSQL refuses a connection with SQLSTATE `53300` or `53400`, THE Refiller SHALL keep the node's
   existing connections in service and back off before the next creation.
6. THE Reservoir SHALL spread the lifetimes of the connections it opens so that replacing a whole connection
   target needs no more than half the cluster connection rate.

### Requirement 4: Serving starts with the starting connections

**User Story:** As an operator, I want a node to start serving as soon as it has enough connections to work
with, so that a large connection target never delays startup.

#### Acceptance Criteria

1. WHEN a node starts, THE Engine SHALL begin serving once the node holds its starting connections, or once
   the warmup timeout of 30 seconds passes, whichever comes first.
2. IF the warmup timeout passes before the node holds its starting connections, THEN THE Engine SHALL log a
   warning with the number of connections the node holds and SHALL begin serving with them.
3. WHILE a node holds fewer connections than its target, THE Refiller SHALL keep opening connections after
   the node begins serving.

### Requirement 5: Classes share the connections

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

### Requirement 6: Idle connections stay open

**User Story:** As an operator, I want a node to keep connections it is not using, so that a quiet spell
never turns into a burst of reconnections against DSQL's rate.

#### Acceptance Criteria

1. THE Reservoir SHALL NOT close a connection because it is idle.
2. THE Reservoir SHALL close a connection only when its lifetime ends, when it is broken, or when the node
   holds more connections than a lowered target.

### Requirement 7: What an operator sees

**User Story:** As an operator, I want to see how many connections a node aims to hold and what set that
number, so that I can tell a healthy node from one held short by its host.

#### Acceptance Criteria

1. THE Engine SHALL export each node's connection target, its share, and the connections it holds as gauges.
2. THE Engine SHALL export what set the connection target, one of `share`, `open_files` or `memory`, as a
   label of the target gauge.
3. WHEN a node's connection target is set or changes, THE Engine SHALL log one line that names the target,
   the share and what set the target.

## Notes

- **Restart after an overload.** On the rig, after the overloaded steps had left hundreds of thousands of
  runs open, a restarted node spent more than 25 minutes recovering its shards before it listened, at near-zero
  CPU. Recovery reads through the `read` class, so this spec's larger target should shorten it. The
  validation runs measure it again. If it stays slow, it is a separate defect.
- **A raised connection quota.** A fleet uses a raised quota once the controller's
  `dsql_connection_capacity_budget` declares it. A sole owner assumes 10,000, because the engine has no reliable
  way to read the cluster's applied quota. It already holds about 9,000 connections without it.
- **Why the reserve is 1,000.** That is DSQL's connection burst. A node that replaces another can open a
  full burst while the node it replaces still holds its connections, and clients outside the engine always
  have room.
- **Why 100 starting connections.** That is one second of the cluster connection rate, and it is enough for
  every class to start working. A node holding them begins serving within about a second of reaching DSQL.
