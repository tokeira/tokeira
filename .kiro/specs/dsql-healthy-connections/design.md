# Design Document: A Healthy Number of DSQL Connections

## Overview

This design gives every engine process a healthy number of DSQL connections, books every connection the
fleet opens from one ledger, and takes every limit from DSQL, AWS or the process itself rather than from
configuration.

It changes four things that exist today and adds two:

- **The ledger replaces the rate limiter and the embedded coordinator.** Today `distributed_bucket.rs` holds
  one DynamoDB item that paces new connections, and `connection_coordinator.rs` paces the embedded engine in
  memory. Both become one `Ledger`, which works over either of two stores: DynamoDB for `tokeirad`, or memory
  for an embedded engine that owns its cluster. The ledger paces new connections, counts what each node may
  hold, pauses the fleet after a refusal, and learns the cluster's limits.
- **One reservoir replaces two.** `reservoir.rs` and `embedded_reservoir.rs` become one reservoir over the
  ledger. It adds even replacement, a liveness check on idle connections, and recovery of a connection whose
  caller gave up.
- **Class admission replaces the fixed class split.** Any class takes any free connection. Commits and control
  work keep reserves sized from their own recent use.
- **Settings lose their effect, and the controller stops budgeting.** The keys are still parsed, and each
  logs one warning.
- **New: the cluster's connection quota is read from AWS Service Quotas.**
- **New: the engine measures its own open-file and memory limits**, and raises its open-file limit.

The sources are:

- DSQL's quotas: the [Aurora DSQL quotas page](https://docs.aws.amazon.com/aurora-dsql/latest/userguide/CHAP_quotas.html),
  and Service Quotas' listing for service code `dsql`, which has quota `L-AA07A0EE` ("Connections per
  cluster") and no rate or burst.
- Reading the quota: [`GetServiceQuota`](https://docs.aws.amazon.com/servicequotas/2019-06-24/apireference/API_GetServiceQuota.html)
  and the [Service Authorization Reference](https://docs.aws.amazon.com/service-authorization/latest/reference/list_servicequotas.html).
  Read for an account, the applied quota's ARN names the account, `arn:aws:servicequotas:<Region>:<account>:dsql/L-AA07A0EE`.
  Read with a cluster's ARN, it returns that cluster's value, or `NoSuchResourceException` when the cluster
  has none.
- DynamoDB's limits: an item holds at most 400 KB, a write costs one write unit for each KB of the item,
  and one partition takes at most 1,000 write units a second
  ([DynamoDB quotas](https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/ServiceQuotas.html)).
- sqlx 0.9: `PgConnection::ping` sends the protocol's `Sync` message and waits for `ReadyForQuery`. It runs no
  SQL, and first reads any replies still owed to an earlier, abandoned exchange (`sqlx-postgres` 0.9.0,
  `src/connection/mod.rs`, `ping` and `wait_until_ready`).

No Temporal behaviour is involved.

## Dependencies and Non-Goals

### Owning relationships

- **[dsql-reservoir-redesign](../dsql-reservoir-redesign/requirements.md)** owns the reservoir's structure:
  - the ready queue;
  - the charge that each live connection carries;
  - the return processor;
  - the broken flag.

  This design keeps all of them and replaces the clauses listed in the requirements' contract policy. Their
  texts change in the same change as the code.
- **[shard-placement-membership](../shard-placement-membership/requirements.md)** owns the membership stream.
  - The controller stops sending connection budget directives, and stops reading the settings behind them.
  - The heartbeat still reports a node's ready connections. The controller no longer uses that number.
- **[managed-embedded-dsql](../managed-embedded-dsql/requirements.md)** owns the embedded engine's startup
  deadline, its owner claim and its shutdown drain. They are unchanged. The embedded resource envelope goes.
- **[single-node-claim](../single-node-claim/bugfix.md)** owns the `tokeirad-owner` claim and the
  admission gate that holds a node's work while the claim is unconfirmed. Both are unchanged.
- **[load-driven-admission](../load-driven-admission/requirements.md)** reads the wait for a connection permit.
  Class admission still reports that wait, per class.

### New dependencies

Both need approval with this design:

- **`aws-sdk-servicequotas`**, in `tokeira-storage` under its `dsql` feature, to read the connection quota.
- **`rustix`'s `process` feature**, in `tokeira-storage`, to read and raise the open-file limit without
  `unsafe`. `rustix` 1 is already a direct dependency of `tokeira-config`, so the lockfile gains no new
  package.

### Non-goals

- How much DSQL work an operation does, and how many round trips it makes.
- The start limit of load-driven admission.
- How quickly a node recovers its shards after a restart.
- Changing the rate limiter table's key schema. The ledger keeps the existing table, keyed by `pk` alone.

## Architecture

Each engine process has one reservoir and one ledger. Requests take connections from the reservoir and never
wait on the ledger. Background tasks keep the reservoir at the size the ledger allows. A refresh loop keeps
the node's view of the fleet current.

```mermaid
flowchart LR
    subgraph Process["Engine process"]
        Ops["Storage operations"] --> CA["Class admission"]
        CA --> RV["Reservoir: ready queue"]
        subgraph BG["Reservoir tasks"]
            SZ["Sizer"] --> RF["Refiller"]
            RT["Rotator"] --> RF
            WT["Watcher"]
            ST["Settler"]
        end
        RF --> RV
        WT --> RV
        ST --> RV
        RF --> LG["Ledger"]
        RT --> LG
        SZ --> LG
        LG --> RL["Refresh loop"]
        PL["Process limits"] --> SZ
        QR["Quota reader"] --> RL
    end
    LG --> Store[("Ledger store: DynamoDB, or memory for a sole-owner embedded engine")]
    QR --> SQ[("Service Quotas")]
    RF --> DSQL[("DSQL cluster")]
    WT --> DSQL
    ST --> DSQL
```

There are three paths:

- **The request path** is the one requests take, and it is unchanged in shape. An operation takes a class
  admission, then a ready connection, waiting at most `CHECKOUT_WAIT` (1 s), and returns the connection when
  it is done. Nothing on this path calls DynamoDB or connects.
- **The connection path** opens and retires connections:
  - The sizer decides how many connections the node should hold: its allocation from the ledger, capped by
    the process's limits.
  - The refiller books each new connection from the ledger at a priority, then connects. It reports any
    refusal from DSQL to the ledger.
  - The rotator replaces old connections at an even pace.
  - The watcher retires idle connections that DSQL has closed.
  - The settler recovers connections whose callers gave up.
- **The fleet path** is the refresh loop. Once each refresh interval it:
  - renews this node's entry in the ledger;
  - reads the whole fleet's entries;
  - grows or gives back the node's allocation;
  - sweeps entries that have lapsed;
  - reads the cluster's connection quota when that is due.

## Components and Interfaces

### 1. The ledger (`crates/tokeira-storage/src/dsql/ledger/`)

The ledger replaces `distributed_bucket.rs` and `connection_coordinator.rs`. It has three parts:

- **A pure policy** (`ledger/policy.rs`): functions with no I/O or clock reads that decide every admission,
  pause, level change, burst step, allocation and lapse. Their properties run offline, as `node_claim`'s pure
  decisions do.
- **A store** (`ledger/store.rs`): the conditional operations on the ledger's state, with DynamoDB's
  semantics. Each operation applies atomically, and a failed condition returns the state as it was.
  - `DynamoDbLedgerStore` is the store `tokeirad` uses.
  - `InProcessLedgerStore` is the store a sole-owner embedded engine uses, and the one the fleet tests use.
- **`Ledger`** (`ledger/mod.rs`) applies the policy to the store and publishes the node's view of the fleet.

```rust
/// Why a node asks for a connection (Requirement 8.1).
pub(crate) enum Priority { Needed, Refill, Rotation }

/// A refusal DSQL gave a connect.
pub(crate) enum Refusal { Rate /* 53400 */, Count /* 53300 */ }

/// The node's view of the fleet, published on every refresh and every change.
pub(crate) struct LedgerView {
    pub limit: u32,                 // the cluster connection limit in use
    pub limit_source: LimitSource,  // Cluster | Account | Default
    pub ceiling: u32,               // the fleet ceiling
    pub fleet_held: u32,            // the connections the fleet holds, summed over the entries
    pub nodes: u32,                 // live entries, this node's included
    pub fair_share: u32,            // ceiling / nodes
    pub allocation: u32,            // what this node may hold
    pub learned_rate: f64,          // new connections a second, fleet-wide
    pub learned_burst: u32,
    pub paused_until: Option<SystemTime>,
    pub reachable: bool,            // false while the store is out of reach
}

#[async_trait]
pub(crate) trait LedgerStore: fmt::Debug + Send + Sync { /* see Data Models */ }

pub(crate) struct Ledger { /* store, clock, node id, view sender, out-of-reach limiter */ }

impl Ledger {
    pub(crate) async fn start(store: Arc<dyn LedgerStore>, clock: Arc<dyn WallClock>,
                              quota: Arc<dyn QuotaReader>) -> Result<Self>;
    pub(crate) fn view(&self) -> watch::Receiver<LedgerView>;
    /// Book one new connection, waiting at most the priority's lead (1 s for `Needed`, 100 ms otherwise).
    pub(crate) async fn admit(&self, priority: Priority) -> Result<Admission, NotAdmitted>;
    /// Report a connect DSQL refused. An admission that was the probe reports through its `Admission`.
    pub(crate) async fn refused(&self, refusal: Refusal, held_now: u32);
    /// Take room for `wanted` more connections, up to what the policy allows now.
    pub(crate) async fn grow(&self, wanted: u32, waiting: bool) -> u32;
    /// Give back room for `count` connections this node no longer holds.
    pub(crate) async fn give_back(&self, count: u32);
    /// Report this node's use, for its entry: held, in use, callers waiting, recent peak.
    pub(crate) fn report_use(&self, use_: NodeUse);
}
```

`Admission` says whether the booking is the probe. A probe's result goes back through
`Admission::succeeded()` or `Admission::refused(Refusal)`. That lets the ledger end the pause or lengthen it
(Requirements 7.4–7.5).

**Which store an engine uses** (Requirements 5.2, 5.3):

- `tokeirad` uses `DynamoDbLedgerStore` over the table `infrastructure.dsql.rate_limiter_table`, which
  platform definitions already write. That holds whether or not it has a placement controller.
- An embedded engine uses `InProcessLedgerStore`. Its `embedded-owner` claim makes it the only engine using
  the cluster.
- The tests' database-URL path uses `InProcessLedgerStore` too, so tests need no DynamoDB.

**Admission.** The ledger keeps the existing generic cell rate algorithm and its arrival time, `tat_us`. An
admission costs one interval of the learned rate. Each priority may run ahead of payment by its own
tolerance, a fraction of the burst that is currently open:

| Priority | Tolerance | Longest it books ahead | Meaning |
| --- | --- | --- | --- |
| `Needed` | the whole open burst | `CHECKOUT_WAIT`, 1 s | may spend the last of the burst (8.2) |
| `Refill` | nine tenths of it | 100 ms | leaves a tenth for `Needed` (8.3) |
| `Rotation` | half of it | 100 ms | leaves half (8.3) |

When the burst is spent, a refill would have to book about a tenth of the burst ahead, roughly a second, so it
waits. Only callers' needs can then book ahead. A node books at most one admission per priority at a time.
It books the next only once the last one's time has come. Bookings are served in the order DynamoDB applies
them, so nodes waiting at one priority take turns (8.4).

The busy and idle updates stay as today: one conditional update with no read first, and a stale guess costs
one failed condition. Two conditions are added:

- No pause or probe may be under way.
- The stored `level` and `step` must equal the ones the node used to compute its tolerance.

Both attributes change rarely, so the extra conditions seldom fail.

**Pause and probe** (Requirement 7) are attributes of the rate item:

```text
open ──refusal──▶ paused(until = now + 1 s × 2^n) ──until passes──▶ probe due
  ▲                                                                    │ one node takes the probe
  │                                                                    ▼
  └──probe connects: tat = now + whole burst (empty), step = 0◀── probing(until = now + 30 s)
                                       refused probe: n = n + 1 (at most 30 s) ──▶ paused
```

- A refusal from any node starts a pause, or extends one already under way. A refusal never shortens a pause.
- Only a refused probe doubles the next pause.
- A node that dies while probing leaves the probe to the first node that asks after the probe's 30 seconds.
- While paused, every node keeps its connections (7.7). The pause stops only new connections.

**Stepped burst** (7.6). After a quiet second, the open burst is 10 connections. It doubles each time a whole
step is admitted without a refusal, up to the learned burst. The node whose admission completes a step
advances it, conditional on the step it saw. A refusal or a quiet second sets it back to 10.

**Learned rate and burst** (2.10–2.12). The rate item's `level` starts at 0, which is 90 a second and a burst
of 900.

- Each 53400 refusal raises the level by one, at most once a second, so a single storm counts once. Each level
  halves the rate and the burst, down to a floor of one a second and 10 connections.
- After `LEVEL_RECOVERY` (60 s) with no 53400, the level falls by one.

**Fleet ceiling** (2.7–2.9). The count item holds the cluster connection limit, its source, and the
ceiling.

- A 53300 refusal while the fleet holds fewer than the ceiling lowers the ceiling to what the fleet held. That
  is the count from the refusing node's latest view.
- After `CEILING_RECOVERY` (60 s) with no 53300, the ceiling rises by a twentieth of the limit at a time,
  towards nine tenths of the limit.
- Every 53300 also starts a pause, so no node opens a connection while the lowered ceiling spreads to the
  fleet.

**Allocations: who may hold what** (Requirements 3 and 5.7). Counting every connection on one item would
cost one write for each open and one for each close. Instead the count item holds `unallocated`: the ceiling
less the sum of every node's allocation.

- A node holds no more connections than its allocation. The reservoir's existing live count enforces that
  inside the process.
- A node takes room with one conditional update, `ADD unallocated -c` when `unallocated >= c`. It gives room
  back with `ADD unallocated c`.
- So while `unallocated` is not negative, the connections the fleet holds never exceed the ceiling (5.7).
- A node changes its allocation at most once per refresh interval, in whole steps rather than per connection.

The refresh loop applies the policy:

| The node's state | What it does |
| --- | --- |
| Allocation below its fair share | Takes room up to its fair share. If there is too little, it marks the count item `short_until_us = now + 2 refreshes` (3.1, 3.3). |
| Every connection in use, callers waiting, room unallocated | Takes room for the callers waiting, at most its fair share at a time (3.2). |
| Every connection in use, callers waiting, no room | Marks the count item `want_until_us = now + 2 refreshes` (3.4). |
| Above its fair share, and `short_until_us` is in the future | Gives back what it holds above its fair share and is not using (3.3, 3.6). |
| Above its fair share and its recent peak use, and `want_until_us` is in the future | Gives back what it holds above both (3.4, 3.6). |
| `unallocated` negative (the ceiling fell) | Gives back unused connections above its fair share until its share of the shortfall is covered (3.5). |
| Anything else | Keeps its allocation. Idle connections are never given back for being idle (3.7). |

To give room back, the node first retires that many idle connections, then returns the room. It never
retires a connection that is in use (3.6).

**Node entries and lapse** (5.6). Each process takes a random node id when it starts. Its entry lives in one
of 64 shard items, `dsql_connect_nodes#{endpoint}#{shard}`, chosen by hashing the node id. The entry is a map
value `n.{node_id}` holding:

- allocation and held;
- in use, callers waiting and recent peak;
- the time it expires.

The node renews its entry every refresh interval, conditional on the entry existing.

An entry that has not been renewed by the time it expires has lapsed. Any node that reads it returns its
allocation in one `TransactWriteItems`:

- remove the entry, if its expiry is unchanged;
- `ADD unallocated` the lapsed allocation.

That happens once per lapse, so transactions stay off the hot item's busy path. A node whose entry lapsed
while it was stalled finds its renewal refused. It re-registers by taking room for the connections it holds,
which may push `unallocated` negative, and the table above then evens the fleet out.

**When the store is out of reach** (Requirement 6). After a store failure, past the SDK's retries:

- A node that has read the fleet admits through a local limiter. It runs at its fair share of the learned
  rate and burst from its last view, and opens connections only within its last allocation, so the fleet
  count stays exact.
- It pauses and probes locally after a refusal.
- A node that has never read the fleet opens nothing, and warns once.
- When the store answers again, the node charges the rate item for what it opened, with one busy update that
  adds that many intervals. Then it books from the ledger again.
- A gauge reads one while the store is out of reach.

### 2. The quota reader (`crates/tokeira-storage/src/dsql/quota.rs`)

```rust
#[async_trait]
pub(crate) trait QuotaReader: fmt::Debug + Send + Sync {
    /// The cluster connection limit and where it came from.
    async fn read(&self, endpoint: &str) -> Result<(u32, LimitSource), QuotaReadError>;
}
pub(crate) struct ServiceQuotasReader { client: aws_sdk_servicequotas::Client }
```

`ServiceQuotasReader::read` makes up to two `GetServiceQuota` calls for service `dsql` and quota
`L-AA07A0EE` (2.1):

1. **For the account.** This always comes first, because the response's quota ARN gives the partition and
   the account. The engine needs no other permission to find its account.
2. **For the cluster.** The cluster's ARN, `arn:{partition}:dsql:{region}:{account}:cluster/{id}`, is built
   from the endpoint's first label and Region. The call passes it as the context.
   - If it returns a value, that value is the cluster's own (`LimitSource::Cluster`).
   - `NoSuchResourceException` means the cluster has none, and the account's value applies
     (`LimitSource::Account`).

Before any read succeeds, the ledger uses 10,000 (`LimitSource::Default`) (2.2). After a read fails, it keeps
the last value read (2.3). It warns once per run of failures (2.4).

Every node reads the quota every `QUOTA_READ_INTERVAL` (10 minutes, with jitter) (2.5). A node whose read
differs from the count item's limit updates the item:

- the limit and its source, conditional on the limit it read there;
- the ceiling's target, which is nine tenths of the new limit.

A raised target is reached through the ceiling's stepped rise. A lowered one takes effect at once.

`InProcessLedgerStore` uses the same reader, so an embedded engine whose credentials may read the quota uses
it. Without the permission it uses 10,000 and warns.

### 3. Process limits (`crates/tokeira-storage/src/dsql/process_limits.rs`)

```rust
pub(crate) struct ProcessLimits { /* open-file limit, memory limit, measured costs */ }
impl ProcessLimits {
    /// Raise the soft open-file limit to the hard limit (4.1), then read both limits.
    pub(crate) fn start() -> Result<Self>;
    /// The most connections the process can hold now, and the limit that set it.
    pub(crate) fn max_connections(&self, held: u32) -> (u32, Option<ProcessLimitKind>);
}
```

- **Open files.** `rustix::process::{getrlimit, setrlimit}` raise the soft `RLIMIT_NOFILE` to the hard limit.
  The files in use come from counting `/proc/self/fd`, and each DSQL connection uses one.
  - Other files = files in use − connections held.
  - The process allows `limit − 2 × other files` connections, which leaves free at least as many files as
    everything else uses (4.2).
- **Memory.**
  - The limit is cgroup v2 `memory.max` when it is set. Otherwise it is `MemTotal` from `/proc/meminfo`
    (4.5).
  - Use is the resident set from `/proc/self/statm`.
  - The cost of one connection is the slope of use against connections held, sampled as the reservoir fills.
    The engine keeps the largest slope seen, so the estimate errs high (4.3).
  - The process allows `(limit − 2 × other memory) / cost` connections (4.4).
- **Hosts other than Linux.** The open-file rules apply through `rustix` wherever it supports `RLIMIT_NOFILE`.
  The memory rules need `/proc` or a cgroup. Where neither exists, as on macOS, the engine applies no memory
  bound and says so once at startup. See *Decisions for review*.
- **Startup.** If the limits allow fewer than five connections, one per class, the engine refuses to start.
  Its error names the limit, its value, and how to raise it (4.7). Each time a limit holds the node below its
  fair share, it logs one warning (4.6).

### 4. One reservoir (`crates/tokeira-storage/src/dsql/reservoir.rs`)

`EmbeddedReservoir` retires. The embedded director keeps its startup deadline, its drain on shutdown and its
owner gate, over the single `Reservoir`. Every behaviour below is needed on both paths, so writing it twice
would double the risk.

```rust
impl Reservoir {
    pub async fn start(config: ReservoirConfig, factory: Arc<dyn PhysicalConnectionFactory>,
                       ledger: Arc<Ledger>, limits: Arc<ProcessLimits>,
                       warmup_deadline: Instant) -> Result<Self>;
}
```

- **Sizer.** The node should hold `min(allocation, process max)`. It recomputes that on every view and
  sets the live count's target to it.
  - The ready queue becomes unbounded, because a raised target must never block a return.
  - The live count still caps what the node holds.
  - When the target falls, the scanner and the return processor retire connections as today. Nothing in
    use is interrupted.
- **Refiller.** The loop is unchanged in shape: in-flight permit, then a place in the live count, then an
  admission, then the connect.
  - It asks at `Needed` while callers wait or while the node holds fewer than its starting connections, and
    at `Refill` otherwise.
  - The fixed in-flight limit of 8 goes. Connects in flight are bounded by the admissions granted. Each
    connect holds a permit from a semaphore of the learned burst's size, so a slow cluster cannot pile up
    connects (5.8).
  - Its exponential backoff goes. After a refusal the ledger's pause decides when connects resume, for every
    node at once (7.2).
  - A 53400 or 53300 is reported to the ledger with the node's held count.
- **Rotator** (Requirement 9).
  - Every `LIFETIME / held` (50 minutes divided by the connections held), it takes the oldest ready
    connection's turn. It books a `Rotation` admission, connects the replacement, puts it in the ready
    queue, and only then retires the old connection.
  - An admission refused or not granted within its lead skips the turn, and the old connection stays (9.3).
  - The random lifetime jitter goes. Every connection is handed out only while
    `age + GUARD_WINDOW + 5 min ≤ 60 min`, so the hand-out age is at most 54 min 15 s (9.4). The scanner
    retires any connection at that age, whether or not a replacement was admitted (9.5).
- **Watcher** (10.1, 10.2). Once a second, the watcher calls `ping()` on every ready connection that has
  been idle for at least a second.
  - A connection that fails, or does not answer within `PING_TIMEOUT` (5 s), is retired, and its place in
    the live count is freed at once (10.5).
  - A connection in use is not pinged, because its own traffic shows whether it is alive.
  - See *Decisions for review* for what these pings cost.
- **Settler** (10.3, 10.4).
  - A permit dropped in the middle of an exchange returns its connection marked *unsettled* rather than
    *bad*. The permit sees that because the operation's future was dropped, or because a transaction was
    still open.
  - `guard_transaction_start` marks *unsettled* instead of *bad*.
  - The return processor hands unsettled connections to the settler. The settler calls `ping()`, which first
    reads every reply still owed, then sends `ROLLBACK`, then returns the connection to the ready queue.
    `ROLLBACK` outside a transaction only warns, so it is safe unconditionally.
  - Settling may take up to DSQL's 5-minute transaction limit, so `SETTLE_TIMEOUT` is 5 min 30 s. A
    connection that fails to settle, or passes the timeout, is retired.
  - A settling connection still counts as held but cannot be checked out.
  - A connection marked *bad* is retired as today. That covers a broken transport, a FATAL error and
    `mark_bad`.
- **Warmup** (Requirement 11). The engine serves once the node holds its starting connections, one per
  class, or once `WARMUP_TIMEOUT` (30 s) passes. In the second case it warns with the number held. The
  refiller keeps filling afterwards.

### 5. Class admission (`crates/tokeira-storage/src/dsql/connection.rs`)

`ClassAdmission` replaces `ClassBudgets` and `default_allocations` (Requirement 12):

```rust
pub struct ClassAdmission { /* in use per class, recent peak per class, waiters, Notify */ }
impl ClassAdmission {
    pub async fn acquire(&self, class: DbClass, supply: &ReservoirSupply) -> Result<ClassPermit>;
}
```

- Every class has a count of the connections it has in use. The `commit` and `control` classes also have a
  recent peak use, the most in use at once over `PEAK_WINDOW` (60 s).
- **A class's reserve** is `max(1, recent peak)`. The free part of its reserve is the reserve less what the
  class has in use, never below zero (12.1).
- **Admission.**
  - Any operation is admitted when the reservoir has a free connection beyond the free parts of both reserves
    (12.2).
  - A `commit` or `control` operation is also admitted into the free part of its own reserve (12.3).
  - No operation is admitted into another class's reserve (12.4).
  - Waiters are woken in arrival order, by class priority: control, then commit, then the rest.
- Reserves resize whenever a peak or the held count changes. The free parts of the reserves never exceed the
  connections held (12.5).
- Per class, `ClassAdmission` reports its reserve, its connections in use and its waits, on the existing
  class metrics (12.6). Load-driven admission keeps reading the wait.
- **`commit_concurrency_ceiling`** stays fixed for the director's life. The runtime sizes its activation
  bound from it once. Its value becomes the process limits' maximum at startup, capped by the fleet ceiling.
  See *Decisions for review*.

### 6. The director (`connection.rs`)

- `apply_connection_budget` and `ConnectionBudget` are removed.
- `reservoir_target()` reports the sizer's target.
- `ready_connections()` is unchanged, because the heartbeat still reports it.

### 7. Configuration (`tokeira-config`, `apps/tokeira-controller`)

Every setting below becomes an `Option`, defaulting to `None`. At load, each one that is set logs one warning
naming the key, then is dropped.

- **`capacity.dsql`**: `max_connections`, `connection_rate_per_second`, `burst_capacity` (1.2).
- **The controller**: `dsql_connection_rate_budget`, `dsql_connection_capacity_budget` (1.3).
- **The embedded engine's `limits`**: all four fields (1.4). The range checks that refuse values above 16
  go, so a configuration the engine refuses today loads.

Two more controller settings lose their meaning with the directive: `budget_interval_secs` and
`membership.budget_directive_validity_secs`. They are treated the same way. See *Decisions for review*.

`DsqlPoolConfig` loses `connection_rate_per_second` and `burst_capacity`. `ReservoirConfig` loses
`target_ready`, `inflight_limit` and `lifetime_jitter`. All three are internal types.
`config.example.toml`, `docs/architecture/015-configuration.md` and `documentation.rs` drop `[capacity.dsql]`.

### 8. Controller and membership

- **The controller's budget loop and `compute_connection_budget` are removed** (1.5). The controller no
  longer sends `ConnectionBudgetDirective`.
- **The message stays in `controller.proto`**, documented as no longer sent, so mixed versions still decode
  each other.
- **A node ignores a directive it receives.** `tokeira-runtime`'s `membership.rs` drops its
  `apply_connection_budget` calls and logs at debug level.

### 9. Platform definitions

Every Tokeira platform definition that runs the engine on AWS needs two changes:

- **It grants `servicequotas:GetServiceQuota` on `arn:aws:servicequotas:*:*:dsql/L-AA07A0EE`** (2.6).
- **It sets the engine's open-file limit to at least 65,536** (4.8). That covers the whole fleet ceiling at
  the default quota. A raised quota needs a matching raise of the limit.
  - ECS: the task definition's `nofile` ulimit.
  - EKS: the container runtime's default.
  - Compose: `ulimits.nofile`.

### 10. Observability

New gauges, all labelled by DSQL endpoint:

- `dsql_connections_fair_share`
- `dsql_connections_allocation`
- `dsql_connections_held`, with label `limited_by` = `open_files` / `memory` / none (13.1, 13.2)
- `dsql_connections_in_use`
- `dsql_cluster_connection_limit`, with label `source` = `cluster` / `account` / `default` (13.3, 13.4)
- `dsql_fleet_connection_ceiling`
- `dsql_fleet_connections_held`
- `dsql_connection_learned_rate`
- `dsql_connection_learned_burst`
- `dsql_connection_ledger_unreachable`

New counters:

- `dsql_connection_admissions_total{priority}`
- `dsql_connection_refusals_total{sqlstate}`
- `dsql_connection_pauses_total`
- `dsql_connection_probes_total{outcome}`

Changes to the ceiling, the learned rate or the fair share each log one line naming the new value and what
changed it (13.6). The existing reservoir gauges stay, so dashboards keep working.

## Data Models

### Ledger items (DynamoDB, the existing rate limiter table, key `pk`)

**Rate item**, `dsql_connect_gcra#{endpoint}`. This is the existing key, so old and new nodes share one
arrival time during a rolling upgrade.

| Attribute | Type | Meaning |
| --- | --- | --- |
| `tat_us` | N | Arrival time, as today |
| `ttl_epoch` | N | Expiry after an idle hour, as today. A lost item is an idle bucket with no pause |
| `level` | N | Learned-rate level; 0 is 90 a second and a burst of 900 |
| `level_at_us` | N | When the level last changed, for the one-a-second rule and recovery |
| `step` | N | Burst step; the open burst is `min(10 × 2^step, learned burst)` |
| `step_admitted` | N | Admissions in the current step |
| `last_admit_us` | N | The latest admission, for the quiet-second rule |
| `pause_until_us` | N | End of the current pause |
| `pause_n` | N | Refused probes in a row |
| `probe_due` | BOOL | A pause ended, and the next admission is the probe |
| `probe_node`, `probe_until_us` | S, N | The probe in flight and its deadline |
| `last_53400_us` | N | The latest rate refusal, for recovery |

**Count item**, `dsql_connect_room#{endpoint}`. It has no TTL: losing it would forget the allocations. A
node that finds it missing creates it with `unallocated = ceiling − Σ allocations`, from the entries it read.

| Attribute | Type | Meaning |
| --- | --- | --- |
| `limit` | N | Cluster connection limit in use |
| `limit_source` | S | `cluster`, `account` or `default` |
| `ceiling` | N | Fleet ceiling |
| `ceiling_at_us` | N | When the ceiling last changed |
| `last_53300_us` | N | The latest count refusal, for recovery |
| `unallocated` | N | The ceiling less every node's allocation; negative only after the ceiling fell |
| `short_until_us` | N | A node below its fair share wants room until then |
| `want_until_us` | N | A node with callers waiting wants room until then |

**Shard items**, `dsql_connect_nodes#{endpoint}#{0..63}`. Each holds one map attribute `n`, with one entry
per node: `{a: allocation, h: held, u: in use, w: callers waiting, p: recent peak, x: expires_us}`.

**Sizes and write rates** (5.9). Every item stays under 1 KB except the shard items. At 64 shards, a fleet
of 1,000 nodes puts about 16 entries in each, about 1 KB.

| Item | Writes a second, at most | Why it is bounded |
| --- | --- | --- |
| Rate item | learned rate × 4 attempts (360) + pauses, steps, levels | Admissions are paced by the rate itself |
| Count item | nodes ÷ refresh interval (200) + ceiling and limit changes | Each node changes its allocation at most once a refresh |
| Each shard item | (nodes ÷ 64) ÷ refresh interval | Renewals only |

The refresh interval is `max(1 s, nodes ÷ 200 s)`, so the count item's writes stay at 200 a second however
large the fleet. Each node reads all 66 items in one `BatchGetItem` per refresh.

### In-memory

- **`LedgerView`**, as in *Components*.
- **`NodeUse`**: held, in use, callers waiting at each priority, and recent peak, reported by the reservoir.
- **The connection entry**: `ReservoirEntry` loses `max_lifetime` and gains `last_used: Instant` for the
  watcher, and a state of `Ready`, `InUse`, `Unsettled` or `Retiring`.

### Constants fixed in code

| Constant | Value | Why |
| --- | --- | --- |
| `BUDGET_FRACTION` | 9/10 | The reserve (requirements, *Notes*) |
| `PUBLISHED_LIMIT`, `PUBLISHED_RATE`, `PUBLISHED_BURST` | 10,000; 100/s; 1,000 | DSQL's quotas page |
| `QUOTA_READ_INTERVAL` | 10 min ± 10% | A raised quota takes effect within minutes; the API's rate is never approached |
| `CEILING_RECOVERY`, `LEVEL_RECOVERY` | 60 s | Long enough that a recurring cause shows again before the next step |
| `CEILING_STEP` | 1/20 of the limit | Back to nine tenths in ten minutes after a drop to half |
| `PAUSE_FIRST`, `PAUSE_LONGEST` | 1 s, 30 s | Requirement 7.3 |
| `PROBE_TIMEOUT` | 30 s | `CONNECT_TIMEOUT` |
| `QUIET`, `FIRST_STEP` | 1 s, 10 connections | Requirement 7.6 |
| `REFILL_HEADROOM`, `ROTATION_HEADROOM` | 1/10, 1/2 of the open burst | Requirement 8.3 |
| `NEEDED_LEAD`, `OTHER_LEAD` | 1 s, 100 ms | `CHECKOUT_WAIT`; short enough that callers' needs are not queued behind refills |
| `NODE_SHARDS` | 64 | Shard items stay about 1 KB up to 1,000 nodes |
| `REFRESH_INTERVAL` | `max(1 s, nodes ÷ 200 s)` | Requirement 5.9 |
| `LAPSE` | `max(30 s, 3 refreshes)` | A paused process is not taken for dead |
| `PEAK_WINDOW` | 60 s | Longer than a burst of work; shorter than a shift in load |
| `LIFETIME` | 50 min | Requirement 9.1 |
| `GUARD_WINDOW`, hand-out age | 45 s; 54 min 15 s | Requirement 9.4 |
| `PING_INTERVAL`, `PING_TIMEOUT` | 1 s, 5 s | Requirement 10.1 |
| `SETTLE_TIMEOUT` | 5 min 30 s | DSQL's 5-minute transaction limit and a margin |
| `WARMUP_TIMEOUT` | 30 s | Requirement 11.1 |

## Correctness Properties

*A property holds across every valid execution. Each one below becomes a required property-based test.*

### Property 1: Settings have no effect

*For any* configuration that sets any of the retired keys to any values, the engine SHALL accept it and SHALL
build the same pool as with the keys absent. It SHALL log exactly one warning per key set.

**Validates: Requirements 1.1, 1.2, 1.3, 1.4**

### Property 2: Directives have no effect

*For any* sequence of connection budget directives a node receives, its allocation, target and class
admission SHALL be what they would be with no directives.

**Validates: Requirement 1.5**

### Property 3: The limit in use follows the latest successful read

*For any* sequence of quota reads, each one a cluster value, an account value with no cluster value, or a
failure:

- the limit in use SHALL be 10,000 until a read succeeds;
- after that, it SHALL be the latest successful read, preferring the cluster's value;
- exactly one warning SHALL be logged per run of failures.

**Validates: Requirements 2.1, 2.2, 2.3, 2.4, 2.5**

### Property 4: The ceiling stays within nine tenths and moves as refusals say

*For any* sequence of limits, 53300 refusals with the fleet's held count, and elapsed times:

- the ceiling SHALL never exceed nine tenths of the limit in use;
- a refusal below the ceiling SHALL set the ceiling to the held count;
- the ceiling SHALL rise only after `CEILING_RECOVERY` with no 53300, by at most one step each time.

**Validates: Requirements 2.7, 2.8, 2.9**

### Property 5: The learned rate never exceeds its start

*For any* sequence of 53400 refusals and elapsed times:

- the learned rate and burst SHALL never exceed nine tenths of DSQL's rate and burst;
- they SHALL fall after a refusal;
- they SHALL rise by one level only after `LEVEL_RECOVERY` with no 53400.

**Validates: Requirements 2.10, 2.11, 2.12**

### Property 6: The fleet stays within the learned rate

*For any* number of nodes with clocks that agree, any interleaving of admission requests at any priority, and
any window of length W, the admissions SHALL number at most `learned rate × W + open burst`.

**Validates: Requirements 5.1, 5.4, 5.5**

### Property 7: Lower priorities leave headroom

*For any* bucket state, a `Refill` admission SHALL leave at least a tenth of the open burst. A `Rotation`
admission SHALL leave at least half. A `Needed` admission SHALL be granted whenever the learned rate allows
one.

**Validates: Requirements 8.1, 8.2, 8.3**

### Property 8: Nodes waiting at one priority take turns

*For any* two nodes that wait continuously at the same priority, over any window, the numbers of admissions
they receive SHALL differ by at most two.

**Validates: Requirement 8.4**

### Property 9: The fleet stays within the ceiling

*For any* sequence of growths, give-backs, lapses and ceiling changes:

- `unallocated` SHALL equal the ceiling less the sum of the live allocations, less any room lost to a
  process that stopped between taking room and recording it;
- no node SHALL hold more than its allocation;
- while `unallocated ≥ 0`, the sum of held connections SHALL NOT exceed the ceiling.

**Validates: Requirements 5.6, 5.7, 3.5**

### Property 10: Every node reaches its fair share

*For any* fleet, and any node holding less than its fair share, within three refresh intervals after the
other nodes have connections above their fair share that are not in use, the node SHALL be able to take room
up to its fair share.

**Validates: Requirements 3.1, 3.3**

### Property 11: Demand moves only spare connections

*For any* fleet state:

- a node SHALL give back room only when `short_until_us` or `want_until_us` is in the future, or when
  `unallocated` is negative;
- it SHALL give back only connections not in use, and only above its fair share;
- for a waiting node, it SHALL also stay above its own recent peak use;
- a node whose callers wait SHALL take unallocated room before any signal is raised.

**Validates: Requirements 3.2, 3.4, 3.6, 3.7**

### Property 12: A lapsed entry's room returns once

*For any* interleaving of nodes sweeping the same lapsed entry, its allocation SHALL be added to `unallocated`
exactly once.

**Validates: Requirement 5.6**

### Property 13: Out of reach, a node keeps to its share

*For any* outage of the store:

- a node that has read the fleet SHALL admit no more than its fair share of the learned rate and burst, and
  SHALL open connections only within its last allocation;
- a node that never read the fleet SHALL admit none;
- once the store answers, the rate item SHALL be charged one interval for each connection opened during the
  outage.

**Validates: Requirements 6.1, 6.2, 6.3, 6.4**

### Property 14: A refusal pauses the fleet, and one probe ends the pause

*For any* sequence of refusals, probe outcomes and elapsed times:

- no admission SHALL be granted to any node during a pause;
- at most one probe SHALL be in flight;
- each pause after a refused probe SHALL be twice the last, up to 30 s;
- after a successful probe, the bucket SHALL be empty.

**Validates: Requirements 7.1, 7.2, 7.3, 7.4, 7.5**

### Property 15: After a quiet second, the burst reopens in steps

*For any* admission history that includes a second with no admissions, the admissions granted immediately
after it SHALL number at most `FIRST_STEP`. Each later step SHALL open only after the step before was
admitted without a refusal.

**Validates: Requirement 7.6**

### Property 16: Connections survive pauses and refusals

*For any* pause or refusal, the connections a node holds SHALL be unchanged except by retirement for age,
death or a give-back.

**Validates: Requirement 7.7**

### Property 17: Replacement runs at an even pace, replacement first

*For any* held count H and any admission outcomes:

- replacement turns SHALL be `LIFETIME / H` apart;
- each replacement SHALL be in the ready queue before the connection it replaces is retired;
- a turn whose admission was refused SHALL retire nothing.

**Validates: Requirements 9.1, 9.2, 9.3**

### Property 18: No connection is handed out too old

*For any* connection history, no connection SHALL be checked out at an age above 54 min 15 s, and every
connection SHALL be retired by then.

**Validates: Requirements 9.4, 9.5**

### Property 19: Dead idle connections leave at once

*For any* set of ready connections, some of them closed by the server:

- every closed connection idle for at least a second SHALL be retired within `PING_INTERVAL` plus one ping;
- none SHALL be checked out after it was found closed;
- the held count SHALL count only open connections.

**Validates: Requirements 10.1, 10.2, 10.5**

### Property 20: A caller giving up never costs a connection

*For any* point at which an operation's future is dropped mid-exchange, the connection SHALL be returned to
service after settling, or retired only because settling failed, never only because the caller gave up.

**Validates: Requirements 10.3, 10.4**

### Property 21: Process limits are respected

*For any* open-file limit, memory limit, other use and per-connection cost:

- the allowed maximum SHALL leave free at least as many files, and as much memory, as everything else uses;
- one warning SHALL be logged when the maximum holds the node below its fair share;
- startup SHALL be refused when the maximum is below five.

**Validates: Requirements 4.1, 4.2, 4.4, 4.6, 4.7**

### Property 22: Serving starts with one connection per class

*For any* connect timings, serving SHALL begin at the earlier of the moment five connections are held and
30 s. The refiller SHALL keep filling afterwards.

**Validates: Requirements 11.1, 11.2, 11.3**

### Property 23: Classes never wait beside a free connection

*For any* interleaving of acquires and releases across classes:

- an operation SHALL wait only when every free connection lies in another class's reserve;
- the `commit` and `control` reserves SHALL equal `max(1, recent peak)`;
- no operation SHALL use another class's reserve.

**Validates: Requirements 12.1, 12.2, 12.3, 12.4, 12.5**

### Property 24: Item writes stay under DynamoDB's per-item limit

*For any* fleet size and demand, the writes to the rate item, the count item and each shard item SHALL stay
under 1,000 a second.

**Validates: Requirement 5.9**

## Error Handling

| Condition | What happens | Operator sees |
| --- | --- | --- |
| A retired setting is set | Accepted and ignored | One warning naming the key |
| `GetServiceQuota` denied, throttled or failing | Last value kept, or 10,000 before any read | One warning per run of failures; gauge label `source` |
| Per-cluster read: `NoSuchResourceException` | The account's value applies | Label `source=account` |
| Store failure, after SDK retries | Out-of-reach mode (Requirement 6) | One warning; `dsql_connection_ledger_unreachable` = 1 |
| Store never read at startup | Opens nothing; keeps trying | One warning naming the table |
| Failed condition on a ledger item | The returned item corrects the node's view; retried up to 4 times | Nothing, unless contention persists (debug log) |
| `TransactionCanceledException` while sweeping a lapse | Left to the next refresh | Nothing |
| DSQL `53400` | Fleet pause; level may fall | Refusal counter; pause counter; one log line on a level change |
| DSQL `53300` | Fleet pause; ceiling may fall | Refusal counter; one log line on a ceiling change |
| Connect timeout or other connect error | The attempt fails; its place in the live count is freed | Existing refill error metrics |
| Probe refused | Next pause doubles, up to 30 s | Probe counter, outcome `refused` |
| Ping fails or times out | Connection retired | Retirement reason `dead_idle` |
| Settling fails or times out | Connection retired | Retirement reason `unsettled` |
| Process limits allow fewer than five | Startup refused | Error naming the limit, its value and how to raise it |
| A process limit holds the node below its fair share | Node holds what the limit allows | One warning; `limited_by` label |
| Reservoir empty after `CHECKOUT_WAIT` | `PersistenceCapacityExhausted`, as today | The edge's existing resource-exhausted mapping |

## Rollout

- **The rate item keeps its key and its `tat_us`**, so during a rolling upgrade old and new nodes pace from
  one arrival time. The fleet's rate never passes about 100 a second.
- **Old nodes ignore pauses, allocations and the count item.** Each holds its configured 50 connections
  outside the ceiling. A fleet of many old nodes during a long rollout could therefore pass the ceiling. The
  reserve and DSQL's own 53300 bound that, and every 53300 pauses the new nodes.
- **A new controller stops sending directives**, so old nodes keep their configured target.
- **No migration is needed.** The new items are created on first use.

## Testing Strategy

- **Property tests (required), in `crates/tokeira-storage/src/dsql/ledger/policy_tests.rs`.** They cover
  Properties 3–15 and 24 over the pure policy, at least 256 cases each. A node's clock and the store are
  generated inputs.
- **Fleet simulations, in `crates/tokeira-storage/src/dsql/reservoir/fleet_tests.rs`.** They extend today's
  simulated cluster on a paused clock:
  - the cluster's limit, burst and rate;
  - refused probes;
  - connections outside the ledger;
  - store outages;
  - process limits.

  Nodes run the production `Ledger` over `InProcessLedgerStore`. Each property's test drives the production
  loop, at ten and at a hundred nodes, for Properties 6, 8, 9, 10, 11, 13, 14, 16, 17 and 22.
- **Reservoir and class tests, in `reservoir.rs` and `connection.rs`.**
  - Properties 18, 19, 20 and 23 use a fake connection factory whose connections can be closed by the
    "server" or left mid-exchange.
  - Property 21 uses injected limits.
  - Properties 1 and 2 go in `tokeira-config` and `tokeira-runtime`.
- **Live tests** (feature `dsql-integration`, on an ephemeral cluster and a scratch table, never in the
  default suite). They check:
  - the quota reader against a real account;
  - a ping and a settle against DSQL;
  - a 53400 storm paused and probed;
  - the requirements' open questions: whether refused connects cost a token, the burst DSQL really allows,
    how soon a closed connection is seen, DynamoDB latency and per-item throttling, and memory per connection.
- **Load-rig validation.** The 100 and 250 new workflows a second runs from the requirements' evidence are
  run again. Their pass condition is no wait for a read permit while the cluster has connections to spare.

## Decisions for review

1. **The liveness ping is a round trip per idle connection per second.** `ping()` runs no SQL. Whether DSQL
   bills a `Sync` is not documented. At a sole owner's 9,000 idle connections that is 9,000 round trips a
   second, about half a core on the engine. If the rig shows a cost, the alternative is to ping a connection
   only before handing it out after a second idle. That meets 10.2 but not 10.1's one second.
2. **Two controller settings the requirements do not name**, `budget_interval_secs` and
   `membership.budget_directive_validity_secs`, lose their meaning too. The design treats them like the
   others: accepted, ignored, one warning each. Requirement 1.3 and the contract table should name them.
3. **`commit_concurrency_ceiling` becomes the startup process maximum**, capped by the fleet ceiling. A sole
   owner's runtime then allows up to about 9,000 activations at once, where today it allows 23, the commit share
   of 50. Activations
   past the connections in use wait on class admission while holding a loaded image. Load-driven admission,
   not the connection count, should bound them.
4. **Without `/proc` or a cgroup (macOS), the engine applies no memory bound.** Requirement 4.5 asks for the
   host's memory. Reading it there needs `sysctl`, which `rustix` does not wrap and which would need `unsafe`
   or another dependency. The proposal is to amend 4.5 to "where the engine can read it".
5. **One reservoir replaces two.** This is a larger change than the requirements force. It is proposed
   because every new behaviour (rotation, liveness, settling, demand) is needed on both paths.
6. **Allocations count room, not connections.** They are exact while `unallocated` is not negative. A process
   that dies between taking room and recording it loses that room until the ceiling's own recovery covers it.
   The loss is at most one growth step per such crash, and it errs safe.
