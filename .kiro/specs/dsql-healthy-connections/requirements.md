# Requirements Document: A Healthy Number of DSQL Connections

## Introduction

A DSQL cluster's connections are one resource, shared by everything that uses the cluster. This spec
makes the engine treat them that way, and adapt to what the cluster and its own work show it, with no
settings for an operator to choose:

- each node holds a healthy number of connections, never a small, fixed one;
- the whole fleet opens connections from one budget, and no node paces itself;
- every limit is learned from DSQL or measured on the node, not configured.

The first two follow from how DSQL charges and limits connections:

- **Holding a connection is free.** DSQL bills for database activity and storage, not for connections, and
  an idle connection costs nothing ([Aurora DSQL pricing](https://aws.amazon.com/rds/aurora/dsql/pricing/)).
  A node that holds few connections saves nothing. Its work only queues for them while DSQL has room to
  spare.
- **Opening a connection is scarce, and the scarcity is shared.** A cluster admits 100 new connections a
  second with a burst of 1,000, and holds 10,000 at once by default. Every process that uses the cluster
  spends from those same quotas. A limit that one node keeps for itself does not keep the cluster within
  them: a hundred nodes that each pace themselves at 10 a second can ask for 1,000 a second.

Today the engine gets all three wrong:

- A `tokeirad` node holds at most 50 connections, a code default, and reads get 10 of them.
- The embedded engine holds 8 connections by default and refuses more than 16, opened at 8 a second.
- A placement controller divides the cluster's connections and rate evenly among nodes, from two settings an
  operator can change. Its share can only lower a node's 50.
- Three more settings, `capacity.dsql.max_connections`, `connection_rate_per_second` and `burst_capacity`,
  are documented for operators, but nothing reads them.
- A node that cannot reach the fleet's DynamoDB rate limiter paces itself for 30 seconds, at its share of the
  rate or at 10 a second. After DSQL refuses a connection, each node backs off on its own.

On a load rig, the engine on `main` ran cleanly at 100 new workflows a second and failed every start at 250 a
second. At 250 a second it was using less than one of its 16 cores. All 10 read connections were in use and
more than 22,000 operations were waiting for one (see *Evidence*).

This spec makes six changes:

1. **No settings.** Nothing about connections is configurable. The settings that exist today are still
   accepted, so existing files load, but each is ignored with a warning.
2. **The limits are learned.**
   - One ledger books every connection the fleet opens, and counts the connections each node holds.
   - The ledger reads the cluster's connection quota from AWS Service Quotas, so a raised quota is used
     without anyone repeating it. The rate and the burst cannot be changed, so it takes DSQL's published
     values.
   - It keeps a tenth of each in reserve. That tenth covers connections the ledger does not book, such as
     those `tkr schema` opens, and the ledger's own error.
   - When DSQL refuses connections, the ledger lowers what it admits, and it climbs back once DSQL stops
     refusing.
3. **Each node holds a healthy share, and demand moves it.**
   - Every node fills to its fair share of the fleet's connections, whether or not its work needs them yet.
   - A node whose callers wait can take connections the fleet is not using, or that another node holds idle.
   - Only the node's own process can hold it lower: its open files and its memory, measured as it runs.
4. **A refusal stops the fleet, not one node.**
   - When DSQL refuses a connection, the ledger pauses every node.
   - One probe connection tests DSQL before the rest resume.
   - After a quiet spell the burst reopens in small steps.
5. **Callers come first, and replacement waits.**
   - Connections that callers are waiting for open before connections that only top a node up.
   - Old connections are replaced one at a time, at an even pace, and give way when the rate is busy.
6. **No connection is wasted.**
   - A connection that DSQL has closed leaves the count at once.
   - A caller that gives up on an operation does not cost a connection.
   - A node's connections are one pool. An operation of any class takes any free connection, and no
     connection is set aside for a class.
   - Only when every connection is in use do the classes take turns. Lease renewals come first in each round,
     then commits, reads and maintenance. The visibility writer takes a turn every second round.
   - A client's call waits in the lines of reads and commits only.
   - A lease renewal waits for a connection as long as its lease lasts, so a busy node keeps its shards.

What stays fixed are DSQL's own facts, such as a connection's 60 minutes and a transaction's 5, and the
tenth held in reserve.

**Authority.** The quotas are those on the
[Aurora DSQL quotas page](https://docs.aws.amazon.com/aurora-dsql/latest/userguide/CHAP_quotas.html). The
billing model is that on the [pricing page](https://aws.amazon.com/rds/aurora/dsql/pricing/). A cluster's
applied connection quota is read through
[`GetServiceQuota`](https://docs.aws.amazon.com/servicequotas/2019-06-24/apireference/API_GetServiceQuota.html),
and the permission it needs is in the
[Service Authorization Reference](https://docs.aws.amazon.com/service-authorization/latest/reference/list_servicequotas.html). No Temporal
behaviour is involved: connection management is Tokeira's own.

**Siblings.** This spec changes requirements in [dsql-reservoir-redesign](../dsql-reservoir-redesign/requirements.md),
[shard-placement-membership](../shard-placement-membership/requirements.md) and
[managed-embedded-dsql](../managed-embedded-dsql/requirements.md), and the class clauses of
[dsql-performance-fixes](../dsql-performance-fixes/requirements.md),
[dsql-projection-persistence](../dsql-projection-persistence/requirements.md),
[dsql-schema-connection](../dsql-schema-connection/requirements.md),
[dsql-storage-implementation](../dsql-storage-implementation/requirements.md),
[lane-run-concurrency](../lane-run-concurrency/requirements.md),
[observability-production](../observability-production/requirements.md),
[projection-passes](../projection-passes/bugfix.md),
[projection-visibility](../projection-visibility/requirements.md) and
[runtime-complete-implementation](../runtime-complete-implementation/requirements.md). The first table of
siblings under *Contract Policy* lists each one. The second lists the designs, glossaries and documentation
pages that state the same rules. [load-driven-admission](../load-driven-admission/requirements.md) reads the
permit wait this spec changes. Its validation runs wait on this spec, because a fixed pool decides where
`main` overloads.

## Glossary

- **Engine**: a `tokeirad` node or an embedded engine that stores on DSQL.
- **Fleet**: every engine process that uses one DSQL cluster.
- **Cluster connection limit**: the most connections a DSQL cluster holds at once. It is 10,000 by default.
  A quota increase can raise it for every cluster of an account in a Region, or for one cluster. DSQL refuses
  a connection past it with SQLSTATE `53300`.
- **Cluster connection rate**: how fast new connections may open on a cluster: 100 a second, with a burst of
  1,000. It cannot be changed. DSQL refuses a connection over it with SQLSTATE `53400`.
- **Reserve**: the tenth of each quota that the engine leaves unused.
- **Ledger**: the record that admits every new connection in the fleet and counts the connections each node
  holds. `tokeirad` keeps it in DynamoDB. An embedded engine that is a sole owner keeps it in its own process.
- **Fleet ceiling**: the most connections the ledger lets the fleet hold. It starts at nine tenths of the
  cluster connection limit, and falls and recovers with DSQL's refusals.
- **Learned rate**, **learned burst**: how fast the ledger admits new connections. They start at nine tenths
  of the cluster connection rate and its burst, and fall and recover with DSQL's refusals. They never exceed
  their starting values.
- **Sole owner**: an engine process that holds its cluster's owner claim. That is the `tokeirad-owner` claim
  of a `tokeirad` running without a placement controller, or the `embedded-owner` claim of the embedded engine.
  The claim makes it the only engine using the cluster.
- **Fair share**: the fleet ceiling divided evenly among the nodes in the ledger's count, except that a node
  whose process limits allow fewer counts for only what they allow, and the rest is shared among the others.
  A sole owner's fair share is the whole fleet ceiling: about 9,000 connections.
- **Recent peak use**: the most connections a node has had in use at once over a recent window fixed in
  code.
- **Process limits**: the engine process's open-file limit and memory limit.
- **Starting connections**: one connection for each class.
- **Reservoir**, **Refiller**: a node's DSQL connections, and the task that opens them, as in
  [dsql-reservoir-redesign](../dsql-reservoir-redesign/requirements.md).
- **Placement_Controller**: the controller that places a fleet's work, as in
  [shard-placement-membership](../shard-placement-membership/requirements.md).
- **Class**: the kind of storage operation a connection serves: `control`, `commit`, `read`, `projection` or
  `maintenance`.
- **Class_Budget**: the admission that gives each operation a connection for its class.
- **Visibility writer**: the background work that keeps visibility up to date: the projectors, which apply the
  projection log, the scan that repairs a missed row, and the visibility pass, which after an upgrade completes
  the rows that an earlier release published.
- **Turn**: a class's right to the next connection that frees, while every connection is in use and
  operations of more than one class wait.
- **Round**: one pass over the classes with waiters, in the order `control`, `commit`, `read`, `projection`,
  `maintenance`.
- **Stated deadline**: the time until which an operation says it can wait for a connection, given when it asks
  for one.
- **Priority**: why a node asks the ledger for a connection:
  - `needed`: a caller is waiting for a connection, or the node holds fewer than its starting connections;
  - `refill`: the node is filling towards what it should hold;
  - `rotation`: the node is replacing a connection near the end of its life.
- **Pause**: a period in which the ledger admits no connection to any node, after DSQL has refused one.
- **Probe**: the single connection the ledger admits when a pause ends, to test whether DSQL accepts
  connections again.
- **Lifetime**: 50 minutes, the longest a connection serves before it is replaced. It leaves room within
  DSQL's 60 minutes for a 5-minute transaction begun at the last moment.

## Target State

- No connection count, rate, burst, creation concurrency or class share is configurable anywhere. Settings
  that exist today are accepted and ignored with a warning.
- The ledger books every connection the fleet opens, at a learned rate and burst, and keeps the fleet within a
  learned ceiling. No node has a rate of its own.
- The ceiling starts from the cluster's connection quota as AWS reports it, so a raised quota takes effect
  without a restart or a setting.
- A sole owner holds about 9,000 connections. Each node of a fleet of N holds at least about 9,000 / N, and a
  busy node holds more when the fleet has connections to spare.
- Only a node's own process limits, measured as it runs, hold it below its fair share, and then it says so.
- A refusal from DSQL pauses the whole fleet. One probe ends the pause.
- A node serves once it holds a connection for every class, and keeps filling. Callers' needs come first and
  replacement last.
- Connections are replaced one at a time, at an even pace of a node's whole holding per lifetime.
- A connection that DSQL closes leaves the count at once. A caller that gives up never costs a connection.
- Every class takes any free connection, and no connection is set aside for a class. When every connection
  is in use, the waiting classes take turns, control first in each round. `projection` takes a turn every
  second round, and every other class one in each.
- A call that a client waits for takes its connections for `read` and `commit`, whatever it reads or writes.
- A node keeps the lease of every shard it holds while its connections are all in use, up to a number of
  shards that grows with how fast those connections free.
- Connections are never closed for being idle.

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
| How `tokeirad` builds its pool | `crates/tokeira-engine/src/lib.rs:2713` | `..DsqlPoolConfig::default()`; nothing reaches the target |
| The class split | `default_allocations`, `crates/tokeira-storage/src/dsql/connection.rs:1218` | control 10%, commit 50%, read 20%, projection 10%, maintenance the rest; each class only its own |
| A directive | `apply_connection_budget`, `crates/tokeira-storage/src/dsql/connection.rs:484` | `min(configured target, max_reservoir_size, capacity)`, so it can only lower 50 |
| The controller's settings | `apps/tokeira-controller/src/config.rs:25–28` | `dsql_connection_rate_budget` (100) and `dsql_connection_capacity_budget` (10,000), set by the operator |
| The controller's split | `compute_connection_budget`, `crates/tokeira-controller/src/placement.rs:165` | both settings divided evenly among nodes |
| Settings nothing reads | `DsqlCapacityConfig`, `crates/tokeira-config/src/lib.rs:958`; `config.example.toml:197` | `capacity.dsql.*`, documented for operators, read by no engine code |
| The fleet's limiter | `crates/tokeira-storage/src/dsql/distributed_bucket.rs` | one DynamoDB item per endpoint, at the full 100 a second and burst of 1,000 |
| The node's own pace | `FALLBACK_PERIOD`, `FALLBACK_RATE`, `crates/tokeira-storage/src/dsql/distributed_bucket.rs:69–72` | after a DynamoDB failure, 30 seconds at the node's rate share, or at 10 a second without one |
| A refusal | `REFILLER_MAX_BACKOFF`, `crates/tokeira-storage/src/dsql/reservoir.rs:102` | each node backs off on its own, from 250 ms doubling to 10 seconds |
| Lifetimes | `assign_lifetime`, `crates/tokeira-storage/src/dsql/reservoir.rs:829` | 50 minutes plus a random 0–4 minutes, so connections opened together end together |
| A dead idle connection | module documentation, `crates/tokeira-storage/src/dsql/operation.rs` | nothing checks a ready connection; it is found dead when a caller uses it |
| A caller that gives up during `BEGIN` | `guard_transaction_start`, `crates/tokeira-storage/src/dsql/connection.rs:1056` | the connection is retired, and replacing it costs a new connection |
| Pressure | `crates/tokeira-storage/src/dsql/connection.rs:317` | a warning, and nothing else |
| The embedded envelope | `crates/tokeira-config/src/embedded.rs:18–25` | 8 connections (at most 16), 2 creations in flight (at most 4), 8 a second (at most 16), burst 2 (at most 4) |
| The sole-owner claim | `crates/tokeira-engine/src/node_claim.rs` | a `tokeirad` without a controller takes `tokeirad-owner`; the embedded engine takes `embedded-owner` |
| Connections outside the engine | `apps/tkr/src/commands/schema.rs` | `tkr schema setup` and `status` open an admin connection directly, outside the limiter |
| The cluster's connection quota | `GetServiceQuota`, service code `dsql`, quota code `L-AA07A0EE` ("Connections per cluster") | 10,000 by default, adjustable. Read without a cluster, it returns the value applied to the account in its Region, for every cluster there. Read with a cluster's ARN, it returns that cluster's own value, or `NoSuchResourceException` when the cluster has none. The engine does not read it |
| Reading the quota | Service Authorization Reference, Service Quotas; the `aws-sdk-servicequotas` crate | needs `servicequotas:GetServiceQuota` (access level Read) on the quota's ARN; the workspace does not use the crate |
| DSQL's own API | `GetCluster`, `aws-sdk-dsql` | reports no connection limit |

The quotas page gives these limits:

- a cluster holds at most 10,000 connections by default, and that limit can be raised;
- connections open at up to 100 a second with a burst of 1,000, and neither can be raised;
- a connection lasts at most 60 minutes, and a transaction at most 5 minutes.

Service Quotas lists four quotas for DSQL: connections per cluster, cluster size, single-Region clusters and
multi-Region clusters. The rate and the burst are not among them, because they cannot be changed.

The load rig ran `main` with the start-admission change, on 16 Graviton cores, against a fresh cluster:

| New workflows a second | Outcome | Engine CPU | Read connections |
| --- | --- | --- | --- |
| 100 | every workflow completed; p99 480 ms | about half a core | permit wait p99 33–53 ms |
| 250 | every start timed out | under one core | 10 of 10 in use, more than 22,000 waiting |

## Contract Policy

The contract surfaces are the settings operators can set today, the controller's directive, one new
permission and the ledger's table. Each setting loses its effect; none is refused.

| Surface | Today | Target | On invalid input | Side effect |
| --- | --- | --- | --- | --- |
| `capacity.dsql.max_connections`, `connection_rate_per_second`, `burst_capacity` | Documented; read by nothing | Accepted and ignored with one warning each (Requirement 1.2); dropped from the example configuration and the configuration guide | Never refused | None |
| Controller `dsql_connection_rate_budget`, `dsql_connection_capacity_budget` | Divided evenly among nodes | Accepted and ignored with one warning each (Requirement 1.3) | Never refused | The controller stops budgeting connections |
| Embedded `limits`: `max_connections`, `concurrent_connection_creations`, `connection_rate_per_second`, `connection_burst` | The embedded engine's envelope | Accepted and ignored with one warning each (Requirement 1.4) | Never refused | None |
| `ConnectionBudgetDirective` (controller to node, internal) | Caps a node's target | No longer sent; a node ignores one it receives (Requirement 1.5) | None | The ledger's count decides what each node holds |
| The engine's permission `servicequotas:GetServiceQuota` | Not needed | Granted by the operator, as the engine's documentation names it (Requirement 2.6) | Without it, the engine uses 10,000 and warns (Requirements 2.2, 2.4) | None |
| The ledger's DynamoDB table, named by `infrastructure.dsql.rate_limiter_table` | Created by a platform definition | Created by the operator, in the shape the engine's documentation gives (Requirement 5.10) | Without it, a node opens no connection and warns (Requirement 6.2) | None |

Sibling requirements this spec replaces:

| Spec | Requirement | Replaced by |
| --- | --- | --- |
| dsql-reservoir-redesign | 2.1, 2.2, 3.1: a bounded ready channel, first in, first out | 10.2, and the design's ready stack |
| dsql-reservoir-redesign | 4.1: fill to `target_ready`, 50 | 3 |
| dsql-reservoir-redesign | 4.3, 7.1, 7.2, 14.2, 14.7, 15.2, 15.5: admissions from the distributed token bucket | 5.1, 5.2, 5.3, 5.4 |
| dsql-reservoir-redesign | 4.5, 12.4: the refiller's exponential backoff | 5.8, 7 |
| dsql-reservoir-redesign | 4.6, 11.3: a random lifetime jitter | 9.1, 9.4 |
| dsql-reservoir-redesign | 7.3: admit 1,000 at once and 100 a second | 2.10 |
| dsql-reservoir-redesign | 7.4, 7.5: one DynamoDB item per endpoint, admitting in at most two updates | 5.2, 5.9 |
| dsql-reservoir-redesign | 7.6: no node compares its clock with a time another node wrote | 7.2–7.6; the reserve absorbs the error (see *Notes*) |
| dsql-reservoir-redesign | 7.7: refuse an admission that would wait more than 30 seconds | 8.1, 8.2, 8.3 |
| dsql-reservoir-redesign | 7.8–7.10: the fallback limiter and its 10 a second | 6 |
| dsql-reservoir-redesign | 8.2: cap the target at the directive's share | 3 |
| dsql-reservoir-redesign | 8.4: a per-node backoff on `53300` | 2.8, 7 |
| dsql-reservoir-redesign | 8.5: without a controller, a node holds its configured target | 3 |
| dsql-reservoir-redesign | 8.1, 8.6, 16.8, where a process limit lowers the target: hold no more than the target, and retire what is above it at once | 4.11, 4.14 |
| dsql-reservoir-redesign | 9.1, 9.2, 9.6, 9.7: the fixed class split, recomputed from the target, at least five | 12 |
| dsql-reservoir-redesign | 9.3, 12.1: a class semaphore permit before checkout | 12 |
| dsql-reservoir-redesign | 3.2, 12.2: every checkout gives up after `CHECKOUT_WAIT` | 14.1, 14.4 |
| dsql-reservoir-redesign | 11.1: `target_ready` = 50, `lifetime_jitter` up to 4 minutes and `inflight_limit` = 8 | 3, 5.8, 9 |
| dsql-reservoir-redesign | 12.3, for the fallback: whether the fallback limiter is in use | 6.5 |
| dsql-reservoir-redesign | 14.1, 14.4, 14.5, 19: platforms provision the rate limiter table | 5.10 |
| dsql-reservoir-redesign | 14.3: fail at startup when the table cannot be reached | 6.2 |
| dsql-reservoir-redesign | 15.1, 15.3: warm up to `target_ready` before serving | 11 |
| dsql-reservoir-redesign | 16.5: no network operation on a returned connection | 10.3 |
| shard-placement-membership | 1.1.5: the budget allocation row | 1.5 |
| shard-placement-membership | 4.3a: the budget allocation's storage | 1.5 |
| shard-placement-membership | 9.1, 9.2, 9.3: connection budgets from the controller and their settings | 1.3, 1.5, 3 |
| managed-embedded-dsql | 6.5–6.12 and the default resource envelope | 1.4, 3, 5.3 |
| managed-embedded-dsql | 6.13: permits for each class | 12 |
| dsql-performance-fixes | 7.4, 7.5: a connection budget that only commits may use | 12.2, 12.7, 12.10 |
| dsql-projection-persistence | 4.6: every visibility write takes a `projection` connection | 12.15, 12.16 |
| dsql-schema-connection | 10.2, 10.3, 10.4, 13.6: class limits that sum to the node's connections, and lower classes refused first | 12 |
| dsql-storage-implementation | 1.3.5: maintenance stops first, then projection, then reads are throttled | 12.4, 12.7, 12.9, 12.10 |
| lane-run-concurrency | 5.2, 5.5: a bound on activations taken from the commit class's share | 12.2, and the design's `commit_concurrency_ceiling` |
| observability-production | 14.1, 14.6, 24.5: a permit count, a saturation ratio and an alert for each class | 12.8, 12.14 |
| projection-passes | 2.10: connections that belong to the projection class | 12.1, 12.2 |
| projection-visibility | 6.4, 7.4, 8.7, 9.7, 10.4, 12.8, 13.6, 14.3: every operation of the visibility store takes a `projection` connection | 12.11, 12.15, 12.16 |
| runtime-complete-implementation | CC.8.2, CC.8.3, CC.8.4: control above every other operation, and maintenance left to fall behind | 12.4, 12.7, 12.9, 14.1 |

Statements elsewhere that this spec replaces. Each document says what holds under it:

| Document | Statement | Replaced by |
| --- | --- | --- |
| projection-visibility: constraints, glossary, design, task notes | Every operation uses `projection` | 12.11, 12.15, 12.16 |
| dsql-projection-persistence: constraints, glossary, design principle | Every operation uses `projection`, which ranks below commits and reads | 12.9, 12.15 |
| projection-passes design, *Stripe locks*; bounded-visibility-apply design | One lock for each stripe, shared by every store and held for the whole apply | 12.17 |
| projection-passes design, *Throughput* | Connections that belong to the projection class | 12.1, 12.2 |
| durable-deadlines-immediate-serving: glossary, overview, scanner constants | `maintenance` is served after every other class, and overdue work runs behind live traffic | 12.4, 12.7 |
| runtime-sweeper-recovery design | `maintenance` waits behind commits | 12.4, 12.7 |
| dsql-schema-connection: introduction, glossary, design | An order of priority, a limit for each class, and refusal of the lower classes | 12.2, 12.4 |
| Glossaries of dsql-core-persistence, dsql-shard-leasing, dsql-side-tables and dsql-storage-implementation | An order of priority or a limit for each class | 12.2, 12.4 |
| dsql-side-tables 12, user story | Reads do not compete with commits for a connection | 12.1, 12.4 |
| dsql-performance-fixes: glossary, design, task 8.2 | A number of permits for each class | 12.2, 12.4 |
| observability-production design, *Class Budgets* | One permit for `projection`, and allocations that can change | 12.2, 12.4 |
| lane-run-concurrency: glossary, target state, design | A number of permits for `commit` | 12.2 |
| ecs-deployment design, runtime sizing | A node's 32 connections split among the classes | 3, 12.2 |
| `docs/architecture/065-runtime-auto-tune.md`, *Connection auto-tune*, *DSQL pressure spike*, *Managed degradation order* | A degraded mode that throttles reads first and preserves commit and control | 12.4, 12.7, 12.9 |
| `docs/architecture/037-dynamic-placement.md`, *Loop A* | Reserves for commits | 12.2 |
| `docs/architecture/015-configuration.md`, *Bad configuration* | Connections reserved for projector reads | 12.2 |
| `docs/architecture/055-admission-control.md`, *Class D*; `090-failover-and-recovery.md`, *DSQL connection failure and recovery* | Maintenance gives way first, with projection | 12.7, 12.9 |
| `docs/testing/dsql-live-suites.md`, the lane-concurrency check | A number of permits for `commit` | 12.2 |
| `docs/diagrams`: `connection-reservoir.svg`, `authoritative-runtime-server.svg`, `authoritative-runtime-embedded.svg`, `hot-path.svg` | An order of priority and a share for each class | 12.2, 12.4 |

## Requirements

### Requirement 1: No settings

**User Story:** As an operator, I want the engine to manage its DSQL connections with nothing for me to set,
so that no setting of mine can leave it short of connections or take it past DSQL's quotas.

#### Acceptance Criteria

1. THE Engine SHALL NOT take a connection count, a connection rate, a burst, a number of creations in flight or
   a class share from configuration.
2. WHEN the engine's configuration sets `capacity.dsql.max_connections`, `capacity.dsql.connection_rate_per_second`
   or `capacity.dsql.burst_capacity`, THE Engine SHALL accept the configuration, SHALL ignore the key, and SHALL
   log one warning that names the key as no longer used.
3. WHEN the controller's configuration sets `dsql_connection_rate_budget` or `dsql_connection_capacity_budget`,
   THE Placement_Controller SHALL accept the configuration, SHALL ignore the key, and SHALL log one warning that
   names the key as no longer used.
4. WHEN the embedded engine's configuration sets a field of `limits`, THE Engine SHALL accept the
   configuration, SHALL ignore the field, and SHALL log one warning that names the field as no longer used.
5. THE Placement_Controller SHALL NOT send connection budget directives, and THE Engine SHALL ignore any
   connection budget directive it receives.

### Requirement 2: The cluster's limits are learned

**User Story:** As an operator, I want the engine to read how many connections the cluster allows and learn
how fast it opens them, so that the fleet uses what the cluster gives it without my declaring anything.

#### Acceptance Criteria

1. THE Ledger SHALL take the cluster connection limit from Service Quotas: the value applied to the engine's
   own cluster where one is set, and otherwise the value applied to the cluster's account in its Region.
2. IF the Ledger has never read the cluster connection limit, THEN THE Ledger SHALL use DSQL's published
   default of 10,000 until a read succeeds.
3. IF a read of the cluster connection limit fails after an earlier read succeeded, THEN THE Ledger SHALL keep
   the limit it last read.
4. IF a read of the cluster connection limit fails, THEN THE Engine SHALL log one warning that names the
   reason, and SHALL NOT log another until a read succeeds.
5. THE Ledger SHALL read the cluster connection limit again at an interval fixed in code, so that a raised
   quota takes effect without a restart.
6. THE Engine's documentation SHALL name the permission that reading the cluster connection limit needs,
   `servicequotas:GetServiceQuota` on the DSQL connection quota, for the operator to grant.
7. THE Ledger SHALL start the fleet ceiling at nine tenths of the cluster connection limit.
8. WHEN DSQL refuses a connection with SQLSTATE `53300` while the fleet holds fewer connections than the fleet
   ceiling, THE Ledger SHALL lower the fleet ceiling to the connections the fleet held when it was refused.
9. WHILE DSQL has refused no connection with SQLSTATE `53300` for a recovery period fixed in code, THE Ledger
   SHALL raise a fleet ceiling that is below nine tenths of the cluster connection limit step by step
   towards it.
10. THE Ledger SHALL start the learned rate and the learned burst at nine tenths of the cluster connection
    rate and its burst, and SHALL NOT raise either above those values.
11. WHEN DSQL refuses a connection with SQLSTATE `53400`, THE Ledger SHALL lower the learned rate and the
    learned burst.
12. WHILE DSQL has refused no connection with SQLSTATE `53400` for a recovery period fixed in code, THE
    Ledger SHALL raise the learned rate and the learned burst step by step towards their starting values.

### Requirement 3: Each node holds a healthy share, and demand moves it

**User Story:** As an operator, I want every node to hold its fair share of the fleet's connections, and a
busy node to take more when the fleet has them to spare, so that no node's work queues for connections the
cluster would give it for nothing.

#### Acceptance Criteria

1. THE Refiller SHALL fill each node to its fair share, whether or not the node's callers need the
   connections yet.
2. WHEN all of a node's connections are in use and callers are waiting, and the fleet holds fewer connections
   than the fleet ceiling, THE Ledger SHALL let the node open connections past its fair share.
3. WHEN a node that holds fewer connections than its fair share needs more, and the fleet holds the fleet
   ceiling, THE Engine SHALL have nodes that hold more than their fair share release connections they are
   not using.
4. WHEN the fleet holds the fleet ceiling and a node's callers are waiting, while another node holds more
   connections than its recent peak use and more than its own fair share, THE Engine SHALL move connections
   from the second node to the first.
5. WHEN the fleet ceiling or a node's fair share falls below what the fleet or the node holds, THE Engine SHALL
   release connections that are not in use until the fleet and the node are within them.
6. THE Engine SHALL release a connection only when it is not in use.
7. THE Engine SHALL NOT release a connection because it is idle, except as Requirements 3.3–3.5 require.

### Requirement 4: The process's own limits

**User Story:** As an operator, I want a node to hold no more connections than its own process can carry, and
to tell me when that keeps it below its fair share, so that a small host neither runs out of files or memory
nor quietly runs short of connections.

#### Acceptance Criteria

1. WHEN a node starts and its open-file soft limit is below its hard limit, THE Engine SHALL raise the soft
   limit to the hard limit.
2. Except for the connections of Requirements 4.9 and 4.10, THE Engine SHALL NOT open a connection that would
   leave the process fewer free open files than it uses for everything other than DSQL connections, as it
   measures them while it runs.
3. THE Engine SHALL measure, while it runs, how much memory one DSQL connection costs the process.
4. Except for the connections of Requirements 4.9 and 4.10, THE Engine SHALL NOT open a connection that would
   leave the process less free memory than it uses for everything other than DSQL connections, as it measures
   them while it runs.
5. WHERE the process has no memory limit of its own, THE Engine SHALL take the host's memory as the process's
   memory limit.
6. IF a process limit holds a node below its fair share, THEN THE Engine SHALL log one warning that names the
   limit, its value, the connections it allows and the fair share.
7. IF the process limits allow fewer than one connection for each class, THEN THE Engine SHALL refuse to start
   with an error that names the limit, its value and how to raise it.
8. THE Engine's documentation SHALL name the open-file limit at which Requirement 4.2 does not hold a node
   below its fair share, and how to raise the limit.
9. WHILE a node serves, THE Engine SHALL keep connections, and open others in place of those that end, up to a
   number fixed in code and as far as they fit in the process beside everything else, although Requirements
   4.2 and 4.4 would leave it fewer.
10. WHILE a node serves, THE Engine SHALL keep one connection for each class, and open another in place of one
    that ends, however much everything else in the process uses.
11. WHILE a part of each process limit, fixed in code, is free, THE Engine SHALL close connections for a limit
    that allows fewer than the node holds only once every measurement for a time fixed in code has allowed
    fewer, except the one whose turn to be replaced comes in that time. It SHALL close only connections that
    are not in use.
12. WHEN a process limit makes a node close connections, THE Engine SHALL log a warning, at most one a minute,
    that names the limit, its value, how many connections it closes, how many it keeps, and how to raise the
    limit.
13. IF THE Engine cannot measure, for the moment, the files or the memory that the process uses, or its memory
    limit, THEN THE Engine SHALL go by the last measurement it has, and SHALL NOT take the limit for one that
    is not there. Where it cannot count the files because the process has none free, it SHALL take them all for
    used.
14. WHILE less of a process limit is free than the part that Requirement 4.11 names, THE Engine SHALL close
    connections with each pass over those that are not in use, about once a second, until that part is free
    again or it holds no more than Requirements 4.2, 4.9 and 4.10 allow. Above the connections of Requirements
    4.9 and 4.10, and once it has measured what one costs, THE Engine SHALL NOT open one while less than that
    part of the memory is free.

### Requirement 5: One ledger for the fleet

**User Story:** As an operator, I want every connection any node opens to be booked from one ledger that the
whole fleet shares, so that the fleet keeps within DSQL's quotas however many nodes it has.

#### Acceptance Criteria

1. THE Engine SHALL obtain an admission from the Ledger before it tries any new DSQL connection, on every
   node, at startup and at any other time.
2. WHERE the engine is `tokeirad`, THE Ledger SHALL be kept in DynamoDB, as one record shared by every
   `tokeirad` process that uses the cluster.
3. WHERE the engine is an embedded engine that is a sole owner, THE Ledger SHALL be kept in the engine's own
   process.
4. THE Ledger SHALL admit no more than the learned rate and the learned burst across the whole fleet.
5. THE Engine SHALL NOT pace a node's connections by a rate of the node's own, as a default or as a fallback,
   except as Requirement 6 allows.
6. THE Ledger SHALL record how many connections each node holds, and SHALL drop a node's record when the node
   has not renewed it within a lapse period fixed in code.
7. THE Ledger SHALL NOT admit a connection that would take the connections the fleet holds past the fleet
   ceiling.
8. WHILE a node should hold more connections than it does, THE Refiller SHALL keep enough creations in flight
   to use every admission the Ledger grants the node.
9. THE Ledger SHALL keep the writes to any one DynamoDB item below DynamoDB's per-item write limit, however
   many nodes the fleet has.
10. THE Engine's documentation SHALL describe the DynamoDB table the Ledger needs, for the operator to
    create: its key, its billing mode, its time-to-live attribute, its Region, and the permissions the engine
    needs on it.
11. IF the connections the Ledger counts as free and those it has allocated to nodes do not add up to the fleet
    ceiling, because a node ended or an answer was lost while an allocation changed, THEN THE Ledger SHALL
    correct the count by itself, without an operator's step, and SHALL NOT hold up a start, a stop or a request
    for it.

### Requirement 6: When the ledger is out of reach

**User Story:** As an operator, I want a node that cannot reach the ledger to stay within its part of the
fleet's budget, so that losing DynamoDB slows the fleet's refills without taking it past DSQL's quotas.

#### Acceptance Criteria

1. IF a node cannot reach the Ledger, THEN THE Engine SHALL open connections on that node only within its
   fair share of the learned rate and the learned burst, as of the last count the node read.
2. IF a node cannot reach the Ledger and has never read its count, THEN THE Engine SHALL open no connection on
   that node, and SHALL log one warning that it is waiting for the Ledger.
3. WHILE a node cannot reach the Ledger, THE Engine SHALL apply Requirement 7's pause and probe within the
   node.
4. WHEN a node reaches the Ledger again, THE Engine SHALL charge the Ledger for the connections the node opened
   while it was out of reach, and SHALL book from the Ledger again.
5. WHILE a node cannot reach the Ledger, THE Engine SHALL report that through one warning log when it begins
   and a gauge that reads one until the Ledger answers again.

### Requirement 7: A refusal stops the fleet

**User Story:** As an operator, I want a refusal from DSQL to stop every node from opening connections until
DSQL accepts them again, so that the fleet never prolongs a refusal storm by asking again from every node.

#### Acceptance Criteria

1. WHEN DSQL refuses a connection with SQLSTATE `53400` or `53300`, THE Engine SHALL record the refusal in the
   Ledger.
2. WHEN the Ledger records a refusal, THE Ledger SHALL begin a pause in which it admits no connection to any
   node.
3. THE Ledger SHALL lengthen each pause that follows a refused probe, up to a longest pause fixed in code.
4. WHEN a pause ends, THE Ledger SHALL admit one probe to one node, and SHALL admit no other connection until
   the probe succeeds or is refused.
5. WHEN the probe succeeds, THE Ledger SHALL reopen the learned burst from empty.
6. WHEN the Ledger has admitted no connection for a second, THE Ledger SHALL reopen the learned burst in steps
   that start small and grow, rather than all at once.
7. WHILE a pause lasts, THE Reservoir SHALL keep every connection it holds in service.

### Requirement 8: Callers come first

**User Story:** As an operator, I want connections that callers are waiting for to open before connections
that only top a node up, so that a busy rate delays filling and replacement, never work in progress.

#### Acceptance Criteria

1. THE Engine SHALL give every request for an admission one priority: `needed`, `refill` or `rotation`.
2. WHEN the learned rate allows another connection, THE Ledger SHALL admit a `needed` request, even if that
   spends the last of the learned burst.
3. THE Ledger SHALL admit a `refill` request only while it leaves part of the learned burst for `needed`
   requests, and a `rotation` request only while it leaves a larger part.
4. THE Ledger SHALL admit waiting requests of one priority in turn across nodes, so that no node fills up
   while another waits at the same priority.

### Requirement 9: Connections are replaced at an even pace

**User Story:** As an operator, I want each node to replace its connections one at a time at a steady pace, so
that replacing old connections never turns into a burst against DSQL's rate.

#### Acceptance Criteria

1. THE Reservoir SHALL replace its connections one at a time, at an even pace that replaces every connection
   it holds once per lifetime.
2. WHEN the Reservoir replaces a connection, THE Reservoir SHALL open the replacement before it retires the
   connection.
3. WHEN the Ledger does not admit a replacement, THE Reservoir SHALL keep the connection and try again at its
   next turn.
4. THE Reservoir SHALL NOT hand out a connection whose age, plus the 45-second guard window and DSQL's
   5-minute transaction limit, would exceed DSQL's 60-minute connection limit.
5. WHEN a connection reaches the age that Requirement 9.4 allows, THE Reservoir SHALL retire it, whether or
   not the Ledger admits its replacement.

### Requirement 10: No connection is wasted

**User Story:** As an operator, I want the count of a node's connections to be true and no connection to be
thrown away without cause, so that the fleet spends DSQL's connection rate only on connections it needs.

#### Acceptance Criteria

1. WHEN DSQL or the network closes a connection that is not in use, THE Reservoir SHALL retire the connection
   within an idle-check interval fixed in code.
2. THE Reservoir SHALL NOT hand a caller a connection that DSQL or the network has closed and that the
   Reservoir has had a second to notice.
3. WHEN a caller gives up on an operation while its connection is waiting on DSQL, THE Reservoir SHALL finish
   that exchange, roll back any transaction the operation left open, and return the connection to service.
4. THE Reservoir SHALL NOT retire a connection only because its caller gave up on an operation.
5. THE Reservoir SHALL count as held only connections that are open.

### Requirement 11: Serving starts with a connection for every class

**User Story:** As an operator, I want a node to start serving as soon as every kind of work can run, so that a
large share never delays startup.

#### Acceptance Criteria

1. WHEN a node starts, THE Engine SHALL begin serving once the node holds its starting connections, or once
   the warmup timeout of 30 seconds passes, whichever comes first.
2. IF the warmup timeout passes before the node holds its starting connections, THEN THE Engine SHALL log a
   warning with the number of connections the node holds and SHALL begin serving with them.
3. WHILE a node holds fewer connections than it should, THE Refiller SHALL keep opening connections after the
   node begins serving.

### Requirement 12: One pool for every class

**User Story:** As an operator, I want every storage operation to take any free connection the node holds,
and the classes to take turns only when every connection is in use, so that no operation waits beside an
idle connection and no kind of work can shut another out.

#### Acceptance Criteria

1. WHILE the node holds a connection that no admitted operation uses, THE Class_Budget SHALL admit an
   operation of any class without waiting.
2. THE Class_Budget SHALL NOT set a connection aside for any class, whether or not the connection is in use.
3. WHILE as many operations are admitted as the node holds connections, or more, THE Class_Budget SHALL admit
   no operation.
4. WHEN a connection frees while operations wait, THE Class_Budget SHALL give it to the first class with a
   waiter after the class it gave the last connection to, in the cycle `control`, `commit`, `read`,
   `projection`, `maintenance`, passing over `projection` as criterion 9 says.
5. WHEN operations start to wait after a time in which none waited, THE Class_Budget SHALL start the cycle
   afresh at `control`.
6. THE Class_Budget SHALL admit the operations of one class in the order they arrived.
7. WHEN an operation of `control`, `commit`, `read` or `maintenance` is the earliest waiter of its class, THE
   Class_Budget SHALL admit it before admitting a second operation of any other class.
8. THE Class_Budget SHALL report each class's connections in use, its waiters and its wait for a connection.
9. WHEN the cycle reaches `projection` for the first time since `projection` last took a connection in it, and
   another class waits, THE Class_Budget SHALL pass over `projection`, so that it takes a turn every second
   round.
10. WHEN an operation of `projection` is the earliest waiter of its class, THE Class_Budget SHALL admit it
    before admitting a third operation of any other class.
11. WHEN a call that a client waits for reads the visibility store, THE Engine SHALL take each connection for
    `read`. Such reads list or count executions, and look up the search attributes that a list or a count
    names, that a start or a completed workflow task sets, and that a standalone activity carries.
12. THE Class_Budget SHALL NOT count a connection that is still being opened among the connections the node
    holds.
13. THE Engine SHALL hold at most one admission at a time for one storage operation.
14. WHEN operations of one class have waited for a connection on one node at every observation for five
    minutes, THE engine's shipped alert rules SHALL raise `DsqlClassBudgetSaturation` and name the class and
    the node's instance.
15. WHEN a call that a client waits for writes to the visibility store, THE Engine SHALL take each connection
    for `commit`. Such writes are the row of a standalone activity that the call starts or changes, the
    tombstone of a run that it deletes, and the search attributes that it registers, for a new namespace too.
16. THE Engine SHALL NOT take a connection for `projection` or `maintenance` in a call that a client waits for.
17. WHILE an operation of the visibility writer waits for a connection, THE Engine SHALL NOT let it hold a lock
    that a client's call needs.

### Requirement 13: What an operator sees

**User Story:** As an operator, I want to see what each node holds and why, and what the ledger has learned,
so that I can tell a healthy fleet from one held short or stalled by refusals.

#### Acceptance Criteria

1. THE Engine SHALL export, as gauges, each node's fair share, the connections it holds, and the connections it
   has in use.
2. WHEN a process limit holds a node below its fair share, THE Engine SHALL export which limit, `open_files` or
   `memory`, as a label of the held-connections gauge.
3. THE Engine SHALL export, as gauges, the cluster connection limit the Ledger uses, the fleet ceiling, the
   connections the fleet holds, the learned rate and the learned burst.
4. THE Engine SHALL export where the cluster connection limit came from, `cluster`, `account` or `default`, as
   a label of its gauge.
5. THE Engine SHALL count admissions by priority, refusals by SQLSTATE, pauses and probes, as metrics.
6. WHEN the fleet ceiling, the learned rate or a node's fair share changes, THE Engine SHALL log one line that
   names the new value and what changed it.

### Requirement 14: A busy node keeps its shards

**User Story:** As an operator, I want a node whose connections are all in use, or that DSQL is refusing new
ones, to keep renewing the leases of its shards, so that load never moves shards from node to node.

#### Acceptance Criteria

1. WHEN a `control` operation states a deadline, THE Engine SHALL let it wait for a connection until that
   deadline, whatever number of connections the node holds.
2. WHEN the Engine renews a shard's lease, THE Engine SHALL state the end of the lease it holds as the
   deadline.
3. WHEN the Engine acquires, renews or releases its owner claim, or checks or applies the schema at startup, as
   a `tokeirad` or as an embedded engine, THE Engine SHALL state the deadline of that attempt.
4. WHILE the node holds fewer connections than its starting connections, IF an operation that states no
   deadline has waited one second for its admission, THEN THE Engine SHALL end the wait and report that
   persistence capacity is spent.
5. WHILE every connection the node holds is in use, THE Class_Budget SHALL admit the nth `control` operation in
   its line by the time 4n + ⌈n/2⌉ connections have freed.
6. WHILE two such waits for the last renewal in the line, those renewals' own round trips and the renewer's
   pause fit in one lease, THE Engine SHALL keep the lease of every shard it holds, whatever operations of
   other classes wait.
7. IF DSQL leaves a renewal that has its connection unanswered for four seconds, THEN THE Engine SHALL NOT use
   that connection again, SHALL renew over another one while the lease lasts, and SHALL NOT count the silence
   among the failures that give a shard up early. IF no renewal has succeeded by the stated deadline, THEN THE
   Engine SHALL give that shard up, SHALL log one warning that names it, and SHALL keep the others.
8. WHEN a shard is released or the node stops, THE Engine SHALL end the wait of that shard's renewal for a
   connection.

## Notes

- **Why one ledger.** Every node spends from the same quotas, so only a record that every node books from
  can keep the fleet within them. A limit that one node keeps for itself, as a default or as a fallback,
  adds up across nodes: a hundred nodes at 10 a second can ask for 1,000 a second. While the ledger is out
  of reach, each node keeps to its fair share of the learned rate, and the fair shares add up to the whole.
  A fair share cannot borrow what other nodes are not using, so refills are slower while the ledger is away.
- **Why read and learn rather than configure.** A setting is a guess made before the engine runs, and a
  connection setting would only repeat what AWS already records. The applied quota says what the cluster
  allows, so the engine reads it, and a raised quota is used within one read interval. DSQL's refusals say
  what the cluster will take now, including connections the ledger cannot see, so the ledger also learns from
  them and backs away when something else uses the cluster. The rate and the burst cannot be raised, so only
  refusals move them, and never above DSQL's published values.
- **A new dependency.** Reading the quota needs the AWS SDK's Service Quotas client, the
  `aws-sdk-servicequotas` crate, which the workspace does not use yet; DSQL's own API reports no connection
  limit. Adding the crate is an architectural change that needs approval with these requirements.
- **Why a tenth is held back.** Some connections to the cluster are never booked from the ledger:
  - `tkr schema setup` and `tkr schema status` each open an admin connection of their own;
  - a second embedded engine started against the same cluster connects to check the `embedded-owner` claim
    before it learns that another process holds it, and its ledger is its own;
  - a person may open a SQL session of their own.

  The ledger also errs a little. Its admissions follow each node's own clock, so nodes whose clocks differ
  can together admit slightly more than the rate. A node whose record lapses while it is stalled, rather than
  stopped, still holds its connections. The reserve absorbs both, so that refusals stay rare and learning
  starts from a ceiling the fleet can keep.
- **Why one pool.** Holding a connection costs nothing, so a connection set aside for one class saves
  nothing, and while it sits idle an operation of another class waits beside it. A reserve sized from a
  class's recent peak is held while idle and has no upper bound, so it can cover every connection a node
  holds. With ten connections, a `control` peak of nine and a `commit` reserve of one leave a read nothing to
  take, even with every connection idle, until the peak is a minute old, and renewals that keep peaking keep
  reads out for good. An order matters only when every connection is in use.
- **Why turns, and whose.** When every connection is in use, turns keep every class moving, however many
  operations of another class wait.
  - `control` leads each round and takes one turn in it. A strict priority would let a node with many shards
    fill its connections with renewals, and nothing else would run.
  - `maintenance` takes a turn in every round, because it includes shard recovery. A shard taken over answers
    nothing until its runs are repaired, so a smaller share would lengthen that silence.
  - `projection` takes a turn every second round. Its work is keeping visibility up to date, which no client's
    call waits for. Under a long flood, visibility falls further behind, and catches up from its log afterwards.
  - A client's call waits in the lines of reads and commits only. A start that sets a search attribute looks
    its type up before it commits, a change to a standalone activity writes the activity's visibility row before
    it answers, and a delete writes the run's tombstone. In the visibility writer's line, those calls would wait
    longest of all. The class follows who waits, not which tables the operation touches.
- **What stops answering.** Nothing, on a node that can renew its shards' leases in time. While a node's
  connections are all in use, an operation waits its turn: the earliest waiter of a class has a connection
  by the time five have freed, and the earliest `projection` waiter by the time nine have. A node that holds
  fewer than five connections, because DSQL refuses new ones, answers other work within about two seconds
  that its capacity is spent, and keeps its shards for as long as their leases last. A node with more shards
  than its connections can renew gives the last ones up, and each is unanswered until another node has taken
  it over. None of these waits grows with stored data. How long a shard's recovery takes does grow with the
  runs it has to repair, as it does without this change; while operations of every class wait, recovery gets
  two of every nine connections that free.
- **An engine without a placement controller.** An embedded engine, or a `tokeirad` that runs alone, renews no
  shard leases. It renews one owner claim, every 20 seconds, as a `control` operation, so it waits for at most
  five connections to free when no other `control` operation is ahead of it. Losing that claim stops the whole
  process, so its requests state deadlines too.
- **The start limit.** The start limit of [load-driven-admission](../load-driven-admission/requirements.md)
  reads one measurement of the wait for a connection. Only `commit` and `read` record into it, those waits that
  are given up and those still going on included. A start takes no connection of another class (criterion 16 of
  Requirement 12), so a backlog of `projection` or `maintenance` refuses no start.
- **Why demand moves connections.** Holding a connection costs nothing, so every node fills to its fair
  share. An even split still leaves a busy node waiting while an idle one holds connections it does not use.
  Moving those connections costs one new connection each, so the engine moves only connections above the
  giving node's recent peak use and its fair share.
- **Why a refusal pauses everyone.** A refusal means the cluster's rate or count is spent, whichever node
  hears it. If each node backs off on its own, the others keep asking, and the storm lasts longer. A refused
  connection may itself cost DSQL a token; this spec assumes it does. Reopening the burst in small steps means
  a refusal of the first connections stops the rest.
- **Why replacement is even.** With a random lifetime, connections that open together close together. A fleet
  that started at once would replace most of its 9,000 connections within a few minutes, 50 minutes later,
  at about a third of the cluster's rate. At an even pace, 9,000 connections over 50 minutes is three a
  second.
- **Why a caller that gives up must not cost a connection.** DSQL cannot cancel a statement, so a statement
  whose caller has gone runs to the end anyway. Retiring the connection then costs a new connection on top.
  Under overload, when callers give up most, those connections would come out of the rate that recovery
  needs. Settling stays brief, though. DSQL bills compute for every second a transaction stays open, and
  closing the connection ends that at once. So a connection that does not settle within seconds costs more
  open than a new connection would.
- **Why idle connections are checked slowly.** An idle connection costs nothing only while it sends nothing.
  Checking every idle connection each second would keep thousands of them busy. A connection is checked
  before it is handed out after a second idle, so callers never get one already known dead. The slower check
  of the rest keeps the count true, and a count that is briefly high errs safe: the fleet thinks it holds
  more than it does.
- **Restart after an overload.** On the rig, overloaded steps left hundreds of thousands of runs open. A
  restarted node then spent more than 25 minutes recovering its shards before it listened, at near-zero CPU.
  Recovery reads through the `read` class, so this spec's larger share should shorten it. The validation
  runs measure it again. If it stays slow, it is a separate defect.
- **Open questions**, each a short test on a throwaway cluster before the design settles:
  - Does a refused connection cost a token from the cluster's rate? Does a connection refused for the count
    (`53300`)?
  - How large is the burst DSQL actually allows? One earlier measurement accepted about 2,100 connections at
    once, not 1,000.
  - How quickly does a client see a connection that DSQL closes, idle or at 60 minutes?
  - Does the protocol's `Sync` message, which an idle check sends, cost DSQL compute?
  - How long does a DynamoDB write take in-Region, and at what write rate does one item throttle?
  - How much memory does one open connection cost the engine?
