# 060 Connection Management

**Status:** accepted  
**Related docs:** [050-dsql-storage](050-dsql-storage.md), [055-admission-control](055-admission-control.md), [030-runtime-lanes](030-runtime-lanes.md)

## Purpose

Aurora DSQL connection management is a correctness and operability boundary. Tokeira works to these DSQL limits, from the Aurora DSQL quotas and authentication pages:

| Limit | Value | Past it |
|---|---|---|
| Connections per cluster | 10,000 | the connect is refused with SQLSTATE `53300` |
| Connection rate per cluster | 100 a second, burst 1,000 | the connect is refused with `53400` |
| Connection duration | 60 minutes | DSQL closes the connection |
| Transaction duration | 5 minutes | the transaction fails with `54000` |
| IAM authentication token | 15 minutes | checked only when a connection opens |

Tokeira therefore treats the DSQL reservoir as the sole owner of physical database connections. There is no sqlx `PgPool` in the runtime path.

The design goal is simple: an operation either gets an already-safe connection or receives storage backpressure within a second. A request never triggers a connection-open cascade.

## Reservoir Ownership

The storage crate owns a `Reservoir` per `DsqlStore`. The reservoir owns raw `PgConnection` values created through `aurora_dsql_sqlx_connector::connection::connect_with`. The connector mints an IAM token for each connection as it connects; Tokeira never caches tokens and does not instrument token refresh directly. A token is checked only when its connection opens, so a connection outlives its token safely; with the credentials cached, signing a token is a local computation, so sharing one token between connections would save nothing.

The AWS credentials that sign the tokens are a different matter. `ConnectionFactory` resolves them once through the default credentials chain and reuses them until five minutes before they expire. Left to itself, the connector would build a new credentials chain for every connection, and its signer bypasses the SDK's credential cache, so a refill of fifty connections would fetch credentials fifty times from the ECS credentials endpoint or STS.

Every connect is bounded by a 30-second timeout. Neither sqlx nor the connector bounds one, and a peer that accepts TCP and never answers would otherwise hold a creation slot forever. A connect DSQL refuses, with `53400` or `53300`, is reported with the `refused` kind, recognised by its SQLSTATE wherever the connector wraps it.

Connection lifecycle:

```mermaid
flowchart LR
    A["Refiller"] --> B["Live count"]
    B --> C["Connection ledger<br/>(DynamoDB, or in memory when embedded)"]
    C --> D["ConnectionFactory"]
    D --> E["Ready channel"]
    E -->|"checkout, up to 1 s"| F["DsqlPermit"]
    F -->|"use, then return"| G["Return processor"]
    G -->|"healthy, within the target"| E
    F --> H["Retire"]
    G -->|"bad, broken, guard window, above the target"| H
    I["Expiry scanner"] --> H
    H -->|"place given back"| B
```

The reservoir has three background tasks:

- `Refiller`: takes a place in the live count, waits for the [connection ledger](#connection-ledger) to admit a creation, creates a raw connection, and places it in the ready channel. It asks at the `Needed` priority while callers wait or while the node holds fewer than one connection for each operation class, and at `Refill` otherwise. As many creations run at once as the learned burst, so refilling fifty connections after a mass retirement takes a handful of connect latencies rather than fifty. A connect that fails without a refusal frees its place, and the next admission tries again; a refusal pauses the whole fleet, so no node backs off on its own.
- `Expiry scanner`: scans at most half of the target ready channel per pass and retires connections that are broken, inside the guard window, or above a lowered target.
- `Return processor`: accepts returned permits and validates only lifetime, the bad and broken flags and the live count. It performs no network ping and never waits for room: the ready channel holds the configured target, and ready connections are a subset of live ones.

## Live Connections

A node holds no more live connections than its target or its allocation from the ledger, whichever is lower. Live connections are the ready ones, the ones checked out and the ones being created; counting the checked-out ones means a node under load does not replace connections that are only in use, so its connections never exceed that bound however busy it is.

The refiller takes a place in the live count before it asks the ledger, so a node never spends the cluster's rate on a connection it has no room for. The place is a `LiveCharge` that travels with the attempt and then with the connection, through the ready channel, the caller's permit and the return path, and gives the place back when it is dropped. No path releases a place by hand, so none can release one twice or forget to: a failed, timed-out or cancelled connect, a retirement by any task, and a connection dropped at shutdown each give their place back by dropping the charge.

## Fleet Capacity

The fleet stays within DSQL's connection limit because each node stays within its target and its allocation, and the ledger keeps the fleet's allocations within the fleet ceiling, nine tenths of the cluster's limit (see [Connection Ledger](#connection-ledger)). The placement controller also divides the cluster's connections among the nodes it budgets. A connection budget directive carries the node's `capacity` share of the cluster's connections, a `rate_per_second` share that the node ignores because the ledger paces the fleet, and a `max_reservoir_size` ceiling. The node's target becomes `min(configured target, max_reservoir_size, capacity)`, at least five, one connection for each operation class; idle connections above it retire at once, and checked-out ones as they come back, so a lower target never interrupts work. The class budgets are recomputed from the new target, so admitted callers never outnumber the connections the node may hold. A directive only lowers the target: the cluster's share is a ceiling on the node, not a licence to exceed its configuration.

A node keeps its last share through a controller outage, past the directive's `valid_until`, until the next directive arrives, and warns once that the share is stale. Shares kept this way sum to no more than the budget they came from; collapsing every node to one connection instead would take the fleet's capacity with the controller. Nodes that start during an outage run at their configured target, still within their allocations from the ledger. Should the fleet meet DSQL's limit anyway, the `53300` pauses every node's new connections and lowers the fleet ceiling to what the fleet holds, and every node keeps the connections it holds.

An allocation is not a lease a node must hold to keep working. A node that loses the ledger's table keeps its connections and opens new ones within its last allocation, and a node whose entry lapses while it is stalled allocates again for the connections it holds. Only a node that has never read the table opens nothing.

## Admission Path

Every storage operation first acquires a class permit from `ClassBudgets`, then checks a connection out of the reservoir. If the class semaphore is saturated, the operation queues at the class boundary until a permit frees or the request is cancelled. Checkout takes a ready connection at once, or waits up to one second (`CHECKOUT_WAIT`) for one to be returned or created. If none arrives, the class permit is dropped and `ReservoirError::Empty` is returned. Checkout itself never connects or calls DynamoDB, and its wait is cancel-safe: a request dropped while it waits takes no connection out of the ready channel.

The class budgets sum to the target, so after admission only a connection between retirement and its replacement can be missing: a returned connection arrives within microseconds and a replacement within one connect. One second covers that gap with room to spare and stays far below the deadlines clients set on their calls. The storage layer does not see a request's deadline, so the wait is fixed rather than deadline-aware.

A class permit travels with its connection. When an operation finishes, its permit goes to the return processor along with the connection and returns to the class only once the connection is back in the ready channel or retired. If the permit came back first, the next caller of that class could be admitted while the connection it needs is still in the return queue, and find the reservoir empty although the class budgets were respected.

An empty reservoir reaches the client as `RESOURCE_EXHAUSTED`, with cause `RESOURCE_EXHAUSTED_CAUSE_PERSISTENCE_LIMIT` and scope `RESOURCE_EXHAUSTED_SCOPE_SYSTEM`: the director marks the error `PersistenceCapacityExhausted`, and the frontend answers it the way Temporal answers a persistence rate limit (`common/persistence/persistence_rate_limited_clients.go` @ v1.31.0). SDKs retry it with backoff.

Default classes match the runtime `DbClass` enum:

- `control`
- `commit`
- `read`
- `projection`
- `maintenance`

The default allocation is derived from the target and preserves at least one permit per class, so projection work can never starve commits of their permits. Commit gets the largest share because the transition log is the authoritative write path.

## Broken Connections

A connection whose transport failed, or whose session the server ended with a FATAL error, must not reach another caller, but nothing on the connection says so afterwards: sqlx has no synchronous health check, and the return path does no network I/O. So every storage operation runs inside `in_operation`, which records each connection the operation checks out. When the operation fails with an IO, TLS or protocol error, or a FATAL error response, every recorded connection is flagged broken. The return processor, checkout and the expiry scanner each retire a flagged connection when they meet it, and the refiller replaces it.

The flag is set once the operation has failed, after its permit has returned the connection, so a caller that checks the connection out in that short window fails on it the same way and flags it again. An operation that held more than one connection retires them all; such failures are rare, and a spare reconnect costs less than handing the next caller a dead connection.

## Connection Ledger

Coordination has two modes, selected by the deployment shape rather than configuration: served `tokeirad` keeps the ledger in DynamoDB, and a single-owner embedded engine keeps the same ledger in memory (see [Embedded Coordination](#embedded-coordination)).

DSQL limits connection creation cluster-wide. A local limiter per process would only move the thundering-herd problem from one process to many, so every node books each new connection from one ledger before it connects. The ledger keeps three kinds of item in the table that [What the Engine Needs Where It Runs](#what-the-engine-needs-where-it-runs) describes, each keyed by the DSQL endpoint:

- the rate item, `dsql_connect_gcra#{endpoint}`, which paces connection creation across the fleet and holds the learned rate, any pause or probe, the burst's step and each priority's line;
- the count item, `dsql_connect_count#{endpoint}`, which holds the cluster's connection limit, the fleet ceiling and the connections no node has allocated;
- 64 shard items, `dsql_connect_nodes#{endpoint}#{shard}`, which hold each node's entry: its allocation, its use and when the entry expires.

**Pacing.** The rate item runs the generic cell rate algorithm on one time, the arrival time `tat_us`: the time by which every admission granted so far would have been paid for at the learned rate. An admission is one conditional update with no read first. The node guesses from the last item it saw whether the bucket is idle or busy; a wrong guess fails its condition and returns the stored item, which corrects the node's view. Concurrent busy admissions each succeed first time, because a busy update adds an interval to whatever is stored and DynamoDB serializes the updates on the item. The item keeps the names `tat_us` and `ttl_epoch` that earlier releases used, so old and new nodes share one pace during a rolling upgrade. It expires an hour after its last update. A missing item reads as a quiet second, so the node that creates it starts at the first step of the burst.

The ledger starts at nine tenths of DSQL's published rate and burst: 90 connections a second, with a burst of 900. A connect a caller is waiting for books at the `Needed` priority: it may spend the whole open burst and book a slot up to a second ahead, the longest a caller waits for a connection anyway. A refill books at `Refill`: it leaves a tenth of the open burst and books at most 100 ms ahead, so callers' needs never queue behind refills. Nodes waiting at one priority take turns through a line kept on the rate item, so no node waits while others book again and again. A node that cannot book takes a place at the end of the line, and only the front of the line books. A front that stops asking lapses once its deadline has passed and its slot has stood within reach for a second, and any node behind may then skip it; a node behind asks again within half a second, so it is never skipped while it keeps asking.

**Refusals.** Only SQLSTATE `53400` and `53300` count as refusals. A DNS failure, a transport error or a timeout does not, because DSQL never answered. A refusal on any node pauses every node's new connections: for a second at first, and twice as long after each refused probe, up to 30 seconds. When the pause ends, the next node that asks takes the probe, a single connect that must end within five seconds, and no other node books while it is in flight. A probe that connects ends the pause; one that times out, or fails before DSQL answers, passes to the next node that asks. The burst then reopens in steps of 10, 20, 40 and onwards: each doubles once the whole step has been admitted and has stood a second without a refusal. A `53400` also lowers the learned rate and burst one level, at most once a second, down to one connection a second and a burst of 10. A `53300` lowers the fleet ceiling to what the fleet holds. The level falls back by one after a minute without a `53400`, and the ceiling rises by a twentieth of the limit after a minute without a `53300`. Every node keeps its connections through a pause.

**The count.** The ledger reads the cluster's connection limit from Service Quotas about every ten minutes: the cluster's own value if one is set, otherwise the account's value for the Region. Until a read succeeds it uses DSQL's published 10,000, and after a failed read it keeps the last value it read. The fleet ceiling is nine tenths of the limit; the rest is left for connections the ledger does not book, such as schema commands. Every refresh interval, `max(1 s, nodes ÷ 200 s)`, a node reads every item in one `BatchGetItem` and renews its entry. Its allocation moves only for a reason: the ceiling fell below the fleet's allocations, the node is below its fair share of the ceiling, or its callers wait with every connection in use. An idle connection costs nothing, so none is released for being idle. An entry not renewed for `max(30 s, 3 refreshes)` has lapsed, and the first node that reads it releases its allocation, once.

**Out of reach.** A node that cannot reach the table, after the SDK's own retries, admits through a process-local limiter at its share of the fleet's pace, within its last allocation, and charges the rate item for what it opened once the table answers. `tokeira_dsql_connection_ledger_unreachable` reads one meanwhile. A node that has never read the table starts and opens no connection until the table answers, and warns once, naming the table.

The acquisition order is:

1. acquire the local in-flight creation semaphore,
2. take a place in the live count,
3. wait for the ledger to admit the creation,
4. create the raw DSQL connection, and report a refusal to the ledger.

A step that fails gives back what the steps before it took.

## What the Engine Needs Where It Runs

The operator provides these for a served `tokeirad` on DSQL. An embedded engine that owns its cluster needs only the quota permission.

- **The ledger's table.** A DynamoDB table in the cluster's Region, with partition key `pk` (string) and no sort key, on-demand billing, and time to live on `ttl_epoch`. `infrastructure.dsql.rate_limiter_table` names it; unset, it is `{cluster_name}-dsql-rate-limiter`, from `infrastructure.cluster_name`. The engine creates its items on first use. A table made for the earlier rate limiter already has this shape.
- **Permissions on the table:** `dynamodb:GetItem`, `dynamodb:UpdateItem` and `dynamodb:BatchGetItem`.
  - Each refresh reads every item in one `BatchGetItem`, which is an IAM action of its own.
  - A lapse sweep is a `TransactWriteItems` of two updates. It has no IAM action of its own: IAM checks the `UpdateItem` inside it ([DynamoDB actions](https://docs.aws.amazon.com/service-authorization/latest/reference/list_amazondynamodb.html), [IAM with transactions](https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/transaction-apis-iam.html)).
  - An `UpdateItem` creates an item that is missing, so the engine never needs `PutItem`.
  - A node that has never read the table opens no connections, so without these permissions a node starts but cannot serve. It warns, naming the table.
- **The quota permission:** `servicequotas:GetServiceQuota` on `arn:aws:servicequotas:*:*:dsql/L-AA07A0EE`. Without it, the ledger uses DSQL's published 10,000 and warns, naming the permission.

## Startup

A node starts serving once its reservoir reaches its target, or after the 30-second warmup with the connections it holds, warning how many it has; the refiller keeps filling. A fleet started at once shares one pace: the burst opens at 10 connections and doubles each second up to 900, and the fleet then opens 90 a second. A hundred nodes of fifty reach their 5,000 connections in under a minute, and each holds a connection for every class within a few seconds, because a node asks at the `Needed` priority until it does.

## Embedded Coordination

A single-owner embedded engine has no peer processes to coordinate with, so it
constructs no DynamoDB resources. `DsqlStore::connect_embedded` keeps the same
connection ledger in memory (`crates/tokeira-storage/src/dsql/ledger/`), with the
same pacing, refusals, pause and probe, and its own read of the cluster's quota.
A process-local slot budget caps the physical connections the embedded reservoir
holds; the reservoir takes a slot before it asks the ledger, as the distributed
path takes a place in its live count first.

This applies to both embedded modes that use DSQL, managed and adopted. The
embedded engine is the sole owner of its cluster's connections, so a ledger in
its own memory is the whole coordination problem.

## Lifetime Rules

The reservoir uses internal constants:

- target ready connections: 50, at least 5
- in-flight connection creations: the learned burst, 900 at level 0
- base lifetime: 50 minutes
- lifetime jitter: up to 4 minutes
- guard window: 45 seconds
- scan interval: 1 second
- scan budget: 25 entries per pass
- warmup timeout: 30 seconds
- checkout wait: 1 second
- connect timeout: 30 seconds
- ready channel capacity: the configured target

The safety invariant is:

```text
base_lifetime + lifetime_jitter + guard_window + 5 minutes ≤ 60 minutes
```

DSQL closes a connection after 60 minutes, and a transaction may run for 5. A connection is handed out only before its guard window, so a transaction begun on it at the last moment still ends before DSQL closes it: 54 minutes plus 45 seconds plus 5 minutes is 59:45. The token does not bound the lifetime, because DSQL checks it only when the connection opens. Long lifetimes keep the fleet's replacement rate low: two hundred nodes of fifty replace about 3 connections a second, out of the ledger's 90. Jitter spreads the retirement of connections created together over four minutes.

## Schema Commands

Schema setup/status commands do not use the reservoir. They create one raw admin `PgConnection` through `ConnectionFactory` and pass it to the migration runner. This keeps schema operations simple and avoids warming a runtime reservoir for one-off CLI work.

## Metrics

Connection metrics use existing `tokeira_dsql_pool_*` names where a signal already existed. Important signals include:

- `tokeira_dsql_pool_connections_total`
- `tokeira_dsql_pool_checkout_duration_seconds`
- `tokeira_dsql_pool_empty_reservoir_total`
- `tokeira_dsql_pool_connections_created_total`
- `tokeira_dsql_pool_connections_retired_total`
- `tokeira_dsql_pool_connections_returned_total`
- `tokeira_dsql_reservoir_live_connections`
- `tokeira_dsql_class_permit_wait_duration_seconds`
- `tokeira_dsql_connection_error_total`, whose `refused` kind counts connects DSQL refused

The ledger's metrics each carry an `endpoint` label:

- `tokeira_dsql_cluster_connection_limit`, with `source` = `cluster`, `account` or `default`
- `tokeira_dsql_fleet_connection_ceiling`
- `tokeira_dsql_fleet_connections_held`
- `tokeira_dsql_connection_learned_rate` and `tokeira_dsql_connection_learned_burst`
- `tokeira_dsql_connection_ledger_unreachable`
- `tokeira_dsql_connection_admissions_total`, by `priority`
- `tokeira_dsql_connection_refusals_total`, by `sqlstate`
- `tokeira_dsql_connection_pauses_total`
- `tokeira_dsql_connection_probes_total`, by `outcome` = `connected`, `refused` or `unanswered`

These metrics are emitted unconditionally through the `metrics` crate. Operators should read empty-reservoir rate as storage backpressure, the unreachable gauge as a node that cannot reach the ledger's table, refusals as a fleet at the cluster's connection rate or limit, and a learned rate or a fleet ceiling below its start as a cluster whose quotas other clients share.

What a connection is used for is counted in round trips. `tokeira_dsql_operation_round_trips` records, for each DSQL operation, the statements it sent plus the BEGIN of each transaction, one sample per transaction it ended, labelled by operation, by the command or request that caused it, and by whether the transaction committed or rolled back. The process's tracing subscriber counts them from SQLx's statement events, whatever the log filter (`tokeira_observability::statement_accounting`). `tokeira_dsql_unattributed_statements_total` counts statements sent outside every operation and should stay at zero. A commit's latency is mostly its round trips, so a rise in a commit's samples is a rise in its latency, and `rolled_back` samples are round trips spent on attempts that lost.

## Shutdown

The reservoir aborts its background tasks on drop. It also exposes explicit shutdown paths through `Reservoir::shutdown`, `DsqlConnectionDirector::shutdown`, and `DsqlStore::shutdown` so embedding code can stop refilling before it drops the store. A stopped node's entry stays in the ledger until it lapses, `max(30 s, 3 refreshes)` later, and the next node to read it releases its allocation to the fleet.
