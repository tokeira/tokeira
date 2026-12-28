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
  ledger. It hands out the most recently used connection first, and adds even replacement, liveness checks
  on idle connections, and recovery of a connection whose caller gave up.
- **One pool replaces the fixed class split.** Any class takes any free connection, and nothing is set aside
  for a class. When every connection is in use, the waiting classes take turns, control first in each round
  and `projection` every second round. A client's call takes only `read` and `commit`. A lease renewal waits as
  long as its lease lasts.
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
  `src/connection/mod.rs`, `ping` and `wait_until_ready`). Each connection caches 100 prepared statements by
  default (`src/options/mod.rs`, `statement_cache_capacity`).
- Measurements from earlier live runs against throwaway clusters: idle connections billed no compute; an
  open transaction was billed for every second it stayed open, and closing the connection stopped that; a
  connect cost 60–160 ms of compute once.

No Temporal behaviour is involved.

## Dependencies and Non-Goals

### Owning relationships

- **[dsql-reservoir-redesign](../dsql-reservoir-redesign/requirements.md)** owns the reservoir's structure:
  - the ready queue;
  - the charge that each live connection carries;
  - the return processor;
  - the broken flag.

  This design keeps all of them, turns the ready queue into a stack, and replaces the clauses listed in the
  requirements' contract policy. Their texts change in the same change as the code.
- **[shard-placement-membership](../shard-placement-membership/requirements.md)** owns the membership stream.
  - The controller stops sending connection budget directives, and stops reading the settings behind them.
  - The heartbeat still reports a node's ready connections. The controller no longer uses that number.
- **[managed-embedded-dsql](../managed-embedded-dsql/requirements.md)** owns the embedded engine's startup
  deadline, its owner claim and its shutdown drain. Their times are unchanged; the requests they make for a
  connection state them as deadlines (component 5). The embedded resource envelope goes.
- **[single-node-claim](../single-node-claim/bugfix.md)** owns the `tokeirad-owner` claim and the
  admission gate that holds a node's work while the claim is unconfirmed. Both are unchanged, except that the
  claim's requests state their deadlines too.
- **[projection-visibility](../projection-visibility/requirements.md)**,
  **[dsql-projection-persistence](../dsql-projection-persistence/requirements.md)** and
  **[projection-passes](../projection-passes/bugfix.md)** own what the visibility store reads and writes, and how
  an apply does it. This design decides the class each operation takes and the order in which an apply takes its
  locks and its connection (component 5).
- **[load-driven-admission](../load-driven-admission/requirements.md)** reads the wait for a connection permit.
  Class admission records the waits of `commit` and `read` alone into the one measurement it reads, those given
  up and those still going on included. The start limit's rule is that spec's to set (component 5).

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
        CA --> RV["Reservoir: ready stack"]
        subgraph BG["Reservoir tasks"]
            SZ["Sizer"] --> RF["Refiller"]
            RT["Rotator"] --> RF
            WT["Idle check"]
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
  it is done. A connection idle for a second or more is pinged before it is handed out. Nothing on this path
  calls DynamoDB or connects.
- **The connection path** opens and retires connections:
  - The sizer decides how many connections the node should hold: its allocation from the ledger, capped by
    the process's limits.
  - The refiller books each new connection from the ledger at a priority, then connects. It reports how
    the connect ended, a refusal from DSQL included, through the booking.
  - The rotator replaces old connections at an even pace.
  - The idle check retires idle connections that DSQL or the network has closed.
  - The settler recovers connections whose callers gave up.
- **The fleet path** is the refresh loop. Once each refresh interval it:
  - renews this node's entry in the ledger;
  - reads the whole fleet's entries;
  - grows or releases the node's allocation;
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
    pub fair_share: u32,            // the ceiling shared among the nodes; see Allocations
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
    /// `tokeirad`'s ledger: its items in the DynamoDB `table`, its quota read through Service Quotas.
    pub(crate) async fn in_dynamodb(dynamodb: aws_sdk_dynamodb::Client, table: &str, endpoint: &str,
                                    region: &str) -> Self;
    /// A sole-owner embedded engine's ledger, in memory.
    pub(crate) async fn in_memory(endpoint: &str, region: &str) -> Self;
    /// Both build on this. It never fails (see *Starting*).
    pub(crate) async fn start(endpoint: &str, store: Arc<dyn LedgerStore>, clock: Arc<dyn WallClock>,
                              quota: Arc<dyn QuotaReader>) -> Self;
    pub(crate) fn view(&self) -> watch::Receiver<LedgerView>;
    /// Book one new connection, waiting at most the priority's lead (1 s for `Needed`, 100 ms otherwise).
    pub(crate) async fn admit(&self, priority: Priority) -> Result<Admission, NotAdmitted>;
    /// Allocate `wanted` more connections, up to what the policy allows now. Runs to its end once asked,
    /// even if the caller is cut.
    pub(crate) async fn grow(&self, wanted: u32, waiting: bool) -> u32;
    /// Report this node's use, for its entry: held, in use, callers waiting, recent peak.
    pub(crate) fn report_use(&self, use_: NodeUse);
    /// Remove this node's entry and release its allocation, when the process stops. Returns whether the
    /// entry is gone.
    pub(crate) async fn leave(&self) -> Result<bool, LedgerStoreError>;
}

impl Admission {
    pub(crate) fn is_probe(&self) -> bool;
    /// The connect succeeded.
    pub(crate) async fn succeeded(self);
    /// DSQL refused the connect; `held_now` is what the node holds.
    pub(crate) async fn refused(self, refusal: Refusal, held_now: u32);
}

/// Nothing was booked: why, and when to ask again.
pub(crate) struct NotAdmitted { pub reason: Withheld, pub retry_in: Duration }
```

Every connect reports how it ended through its `Admission`, so a refusal always arrives with the booking it
answers. A probe's result ends the pause or lengthens it (Requirements 7.4–7.5). Any other connect's
refusal starts a pause when none is under way (7.1–7.2). A probe whose `Admission` is dropped before it
reports counts as unanswered.

`NotAdmitted` says why nothing was booked:

| `Withheld` | Meaning |
| --- | --- |
| `Paused` | A pause is under way |
| `Probing` | Another node's probe is in flight |
| `Spent` | The open burst is spent past the priority's lead |
| `Behind` | The node holds a place behind the front of its priority's line |
| `Turn` | This node's last booking at the priority has not yet come due |
| `Contended` | Every attempt, `ADMISSION_ATTEMPTS` of them, met an item another node had just changed |
| `Full` | Out of reach, the node holds its whole last allocation |
| `Unread` | The store has never answered this node |

The ledger has no call to release an allocation. The refresh loop moves all allocations (see *Allocations*).
A release on each retirement would undo what the refresh decides: a node below its fair share allocates up
to it at the next refresh.

When the process stops, `leave()` removes the node's entry and releases its allocation in one transaction,
as a lapse sweep does, so the fleet need not wait for the entry to lapse. It first waits for the answers to
the node's own writes under way, so that it returns all that the node allocated. A node that left never
registers again and allocates nothing more, whatever its refresh loop still does.

The table's answer to a departure decides what follows:

| Answer | What `leave()` does |
| --- | --- |
| Applied, or the entry is gone because another node swept it | It is done. |
| The entry has another expiry, from a renewal whose answer was lost | Asks again at once, with that expiry. |
| Another write to either item got in the way, as those of nodes that stop together do | Asks again after a random pause, up to six times in all. The longest pause doubles each time. |

A fleet node gives it 5 s in all, since an entry that stays behind lapses by itself, and logs one warning if
the entry stays.

**Which store an engine uses** (Requirements 5.2, 5.3):

- `tokeirad` uses `DynamoDbLedgerStore` over the table that `infrastructure.dsql.rate_limiter_table` names,
  which the operator creates (see *What the engine needs where it runs*). That holds whether or not it has a
  placement controller.
- An embedded engine uses `InProcessLedgerStore`. Its `embedded-owner` claim makes it the only engine using
  the cluster.
- The tests' database-URL path uses `InProcessLedgerStore` too, so tests need no DynamoDB.

**Starting.** `start` reads the store once before it returns, and never fails. If the store does not answer,
the node starts anyway and opens no connection until a read succeeds (6.2). It warns once, naming the table,
and its warmup warning says how many connections it holds. A node whose table is missing or denied therefore
comes up, says why it holds no connections, and fills once the table answers.

**Admission.** The ledger keeps the existing generic cell rate algorithm and its arrival time, `tat_us`. An
admission costs one interval of the learned rate. Each priority may run ahead of payment by its own
tolerance, a fraction of the burst that is currently open:

| Priority | Tolerance | Longest it books ahead | Meaning |
| --- | --- | --- | --- |
| `Needed` | the whole open burst | `CHECKOUT_WAIT`, 1 s | may spend the last of the burst (8.2) |
| `Refill` | nine tenths of it | 100 ms | leaves a tenth for `Needed` (8.3) |
| `Rotation` | half of it | 100 ms | leaves half (8.3) |

When the burst is spent, a refill would have to book about a tenth of the burst ahead, roughly a second, so it
waits. Only callers' needs can then book ahead.

**The line** (8.4). Each priority has a line on the rate item, and while it is not empty only the place at
its front may book. Telling every waiting node to ask again one lead before the next free slot does not make
nodes take turns: they all ask for the same slot, the store picks which write wins, and at a hundred nodes
each slot draws a hundred conditional writes, all but one of them failing. With a line, a wait costs one
write to join, the booking costs one as it would anyway, and a node behind the front only reads.

- A node with no place books at once when the line is empty and the next slot is within its lead. The booking
  checks that no node has joined the line since the node read it.
- Otherwise the node takes a place at the end of the line. One write adds one to the line's end count, and
  the count it returns is the node's place. The write checks only that no pause is under way.
- A node behind the front asks again when its place should come up: one interval after the next free slot
  for each place ahead of it, less its lead, but no sooner than `PLACE_TIME` (5 ms) for each place ahead. If
  the front lapses sooner, it asks then. It never waits more than half of `FRONT_GRACE`.
- While its slot is out of reach, the front asks again when it comes within its lead, and within half of
  `FRONT_GRACE` whatever the slot: the slot moves earlier when a burst step opens or the level falls back, and
  the front's lapse with it.
- The front books when its slot is within its lead. The booking checks that the place is still the front,
  and moves the front on. It also sets the new front's deadline: the moment the next slot comes within the
  priority's lead, or now if that is later, plus `FRONT_GRACE` (1 s). A busy booking checks only that the
  arrival time lies within its reach, so the next slot it leaves may be later than the one it read. The
  deadline is taken from the latest that slot can be, which at most lapses the front one interval late.
- A node that crashes, or stops asking because it no longer wants a connection, keeps its place, and the line
  stops behind it.
- The front lapses once two things hold: its deadline has passed, and by the slot as it now stands, it could
  have booked for `FRONT_GRACE`. The slot is taken at the step the item holds, and counts as within reach only
  since that step opened and the level was last set. A step opening or the level falling back moves the slot
  earlier for every node at once, and by the new pace it can read as within reach for seconds, though a front
  that kept asking could not have booked by it before. A step that only a booking would open is not counted:
  while the front has stopped asking, nothing at its priority books, and the line would wait on it for good.
  Any node in the line may then skip it. The skip checks:
  - the front it read;
  - the arrival time, level and step it computed the slot from;
  - that no pause is under way.

  The skip sets the next front's deadline as a booking does.
- A node whose place was skipped takes a new place at the end. So does a node whose place a probe emptied
  (see *Pause and probe*).
- After a booking, the node asks again once that booking comes due. If the booking had to wait, it asks one
  interval later than that. So a node holds at most one booking per priority, and a node alone may spend the
  open burst.

The front lapses only when both hold, because each condition alone skips nodes that are still asking:

- The deadline alone would skip a front whose slot bookings at a higher priority pushed back.
- The slot alone would skip the front a skip has just made. A node skips a stopped front while the slot is
  well within reach, then at once skips the node behind it too, before that node has had a chance to ask.

`FRONT_GRACE` must be longer than a front that keeps asking takes to ask after it becomes the front. That
time is its timer, a store round trip, and the difference between the nodes' clocks. At 1 s, a stopped front
holds up its line about as long as a caller waits for a connection.

A node behind waits at most half of `FRONT_GRACE` because the line may move on while it waits. The write that
makes it the front lands after the read it planned from, and gives it a deadline at least `FRONT_GRACE` after
that write. So it asks again at least half of `FRONT_GRACE` before its deadline, with time for its booking to
land. A wait bounded only by the turn or the lapse it read is not enough. The slot moves earlier when a burst
step opens, and should every place ahead book at once, a node told to ask at the lapse it read becomes the
front with its deadline at that very moment. Another node may skip it first.

`PLACE_TIME` keeps the nodes behind from asking again at once whenever the slot lies within reach: the
`Needed` lead covers about ninety slots at the learned rate. A line therefore moves on at a store round trip
or a few milliseconds per place, a hundred or more places a second. That is faster than the learned rate, but
slower than the open burst, which a long line takes some seconds to spend.

`spec/tla/50_connection_turns.tla` checks that the line makes nodes take turns where asking one lead before
the next slot does not. `spec/tla/52_connection_line.tla` checks the lapse, the skip, the pause and the wait
behind the front, and keeps a counterexample for each rule dropped.

The busy and idle updates stay as today: one conditional update with no read first, and a stale guess costs
one failed condition. Three conditions are added:

- No pause or probe may be under way.
- The stored `level` and `step` must equal the ones the node used to compute its tolerance.
- The node's place is the front, or the node has no place and the line is as empty as when it read it.

The first two change rarely. The third fails only when a node joins or books between the read and the write.

A plan to wait writes nothing, so it checks nothing against the stored item. A node therefore waits only on
a rate item it has just read: when its copy says wait, it reads the item and plans again. A stale copy can
make a wait too long as well as too short. An old last admission reads as a quiet second, and the smaller
first step then reads as spent.

**Pause and probe** (Requirement 7) are attributes of the rate item:

```text
open ──refusal──▶ paused(until = now + 1 s × 2^n) ──until passes──▶ probe due
  ▲                                                                    │ one node takes the probe
  │                                                                    ▼
  └──probe connects: bucket empty at the first step, step = 0 ◀── probing(until = now + 5 s)
                                  refused probe: n = n + 1 (at most 30 s), from now ──▶ paused
```

- A refusal from any node starts a pause when none is under way. A pause lasts from that refusal until a
  probe connects.
- Within a pause, a refusal that is not the probe's changes nothing. It answers a connect booked before the
  pause began, and the probe will say when DSQL accepts again. A storm's hundreds of refusals must not each
  write the rate item, which takes at most 1,000 writes a second.
- Nothing shortens a pause.
- Only a refusal, SQLSTATE `53400` or `53300`, starts a pause. A DNS lookup failure, a transport error or a
  timeout is not a refusal, because DSQL never answered.
- Only a refused probe doubles the next pause. That pause starts when the probe is refused.
- A probe is due whenever `pause_until_us` has passed and no probe is in flight, or the one in flight has
  passed `probe_until_us`. No flag records it. The node that takes the probe checks both times, so exactly one
  of the nodes asking takes it.
- The probe is not paced: it books no interval and ignores the arrival time. Bookings made before the pause
  may have spent the bucket further ahead than any priority's lead, and a paced probe would then wait while
  no node may connect. Each pause therefore admits one connection beyond the learned rate (Property 6).
- A probe that connects empties the bucket at the first step: the arrival time moves to `FIRST_STEP`
  intervals from now, or stays where it is if bookings made before the pause reach further. It never falls.
  The update checks the arrival time it read, and a node that finds it moved reads the item and applies the
  result again.
- A probe that connects also starts every line afresh: it sets each line's done count to its end count, and
  every node then holding a place takes a new one. A node told to wait for a probe learns that it connected
  only at its next ask, up to a refresh interval later. Kept, its place could lapse first and be skipped while
  the node still asks. No line changes during a pause, because bookings, joins and skips all check that none
  is under way. The update checks each line's end count it read, so it empties exactly the places handed
  out.
- A probe's result applies only while its node still holds the probe. A probe that passed its deadline has
  passed to another node, whose result counts instead.
- The probe's connect is bounded by `PROBE_TIMEOUT` (5 s). One hung connect must not hold every node's
  refills, and a connect takes well under a second.
- A probe that times out, or fails before DSQL answers, frees the probe at once. The next node that asks takes
  it, and the pause does not double.
- A node that dies while probing leaves the probe to the first node that asks after `PROBE_TIMEOUT`.
- A node told to wait for another node's probe asks again within a refresh interval, not at the probe's
  deadline. The deadline bounds only a hung connect, and a probe normally ends within one connect's time.
  Waiting it out would hold every node's new connections for up to `PROBE_TIMEOUT` after a probe that
  connected at once. Each waiting node reads the rate item at most once a refresh interval for it, the pace
  its refresh already reads the store at.
- While paused, every node keeps its connections (7.7). The pause stops only new connections.

**Stepped burst** (7.6). A second with no admission is quiet; a gap of exactly one second counts. After a
quiet second the open burst is `FIRST_STEP`, 10 connections. The next step, twice the size, opens up to the
learned burst once all of these hold:

- the whole step has been admitted;
- the step has stood for `STEP_SETTLE` (1 s) since it opened;
- no refusal came in that time, since a refusal sets the step back to the first.

The wait gives the step's refusals time to arrive. At 90 a second, steps of 10, 20 and 40 could otherwise
all be admitted within milliseconds, and nearly the whole burst would open before DSQL had answered the first
step. The admission that opens the next step checks `step_at_us`, when the step it saw opened, so the step
advances once however many nodes see it complete. A refusal or a quiet second sets the step back to the
first.

A missing rate item counts as a quiet second: the node that creates it starts at the first step. The item
expires after an idle hour, and a first use finds none. In both cases DSQL's own bucket may already be spent
by connections the ledger never saw. In a live run, a fresh item that offered the whole burst at once,
right after a storm outside the ledger, met 179 refusals.

**Learned rate and burst** (2.10–2.12). The rate item's `level` starts at 0, which is 90 a second and a burst
of 900.

- A 53400 is recorded on the rate item at most once a second, and each record raises the level by one. A
  single storm therefore counts once, and its refusals write the item at most once a second. Each level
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
- A node allocates with one conditional update, `ADD unallocated -c` when `unallocated >= c`. It releases
  with `ADD unallocated c`.
- So while `unallocated` is not negative, the connections the fleet holds never exceed the ceiling (5.7).
- A node changes its allocation at most once per refresh interval, in whole steps rather than per connection.

**The fair share** divides the ceiling evenly among the live entries, except that a node never counts for
more than its process maximum. Each entry carries that maximum, `m`. What a capped node cannot hold is shared
among the others, so the fleet still holds a healthy number of connections when one host is small.
- The share is water-filled: taking the nodes smallest maximum first, a node whose maximum is no more than
  an even split of what is left is given its maximum, and the rest is split among the others.
- An entry without `m`, written by an earlier version, counts as a node its process does not bound.
- A node logs one line each time its fair share changes, with the ceiling, the nodes and how many of them
  their process holds below an even share (13.6).

The refresh loop applies the policy:

| The node's state | What it does |
| --- | --- |
| Allocation below its fair share | Allocates up to its fair share. If too few are unallocated, it marks the count item `short_until_us = now + 2 refreshes` (3.1, 3.3). |
| Allocation above its process maximum | Releases what it holds above that maximum and is not using (4.2, 4.4). |
| Every connection in use, callers waiting, connections unallocated | Allocates for the callers waiting, at most its fair share at a time (3.2). |
| Every connection in use, callers waiting, nothing unallocated | Marks the count item `want_until_us = now + 2 refreshes` (3.4). |
| Above its fair share, and `short_until_us` is in the future | Releases what it holds above its fair share and is not using (3.3, 3.6). |
| Above its fair share and its recent peak use, and `want_until_us` is in the future | Releases what it holds above both (3.4, 3.6). |
| `unallocated` negative (the ceiling fell) | Releases unused connections above its fair share until its share of the shortfall is covered (3.5). |
| Anything else | Keeps its allocation. Idle connections are never released for being idle (3.7). |

To release part of its allocation, the node first lowers the allocation in its view. The reservoir retires
idle connections to meet it, and a later refresh releases what the node no longer holds. It never retires a
connection that is in use (3.6).

**Node entries and lapse** (5.6). Each process takes a random node id when it starts. Its entry lives in one
of 64 shard items, `dsql_connect_nodes#{endpoint}#{shard}`, chosen by hashing the node id. The entry is a map
value `n.{node_id}` holding:

- allocation and held;
- in use, callers waiting and recent peak;
- its process maximum;
- the time it expires.

The node renews its entry every refresh interval, conditional on the entry existing.

An entry that has not been renewed by the time it expires has lapsed. Any node that reads it releases its
allocation in one `TransactWriteItems`:

- remove the entry, if its expiry is unchanged;
- `ADD unallocated` the lapsed allocation.

That happens once per lapse, so transactions stay off the hot item's busy path. A node whose entry lapsed
while it was stalled finds its renewal refused. It re-registers by allocating the connections it holds,
which may push `unallocated` negative, and the table above then evens the fleet out. If it can't write its
entry after that, the next try allocates only what it holds beyond what it has allocated already. It allocates
everything again if the count may have got that back: `ceiling_at_us` has moved, as it does with a correction
and a new count item, or so much time has passed that an entry whose answer was lost can have been swept.
Until it has an entry again, the view offers the node what it last reported to hold. It keeps those
connections and never has more, so it adds none to the fleet's total.

The expiry check makes the release happen once only if every write of an entry sets a new expiry, a release
included. A refresh releases before it renews, so a node resuming from a stall may lower an entry that has
just lapsed. Should that write keep the expiry, a sweep planned from an earlier read would still apply, and
the same connections would be released twice. `spec/tla/51_connection_allocation.tla` checks this and keeps
the counterexample.

A node allocates before it writes its entry, when it registers and when it grows. A node that stops ends both
writes first. Two rare faults still make `unallocated` wrong:

- **A process is killed between the two writes.** What it had just allocated is in no entry, so no node can use
  it and no sweep returns it. For a running node that is what it was adding. For a starting node it is its
  whole fair share, and in a fleet of one that is the whole ceiling: the next node then finds nothing
  unallocated and opens no connection. A node whose entry lapsed and was swept while it was stalled loses in
  the same way what it allocates before it finds the entry gone.
- **An answer is lost.** The SDK then sends the update again. If the first one had applied, an addition
  applies twice, or its condition now fails and the node takes it as refused. Connections allocated this way
  are lost in the same way. A release that applies twice makes `unallocated` too high, and the fleet may go
  above its ceiling by as much.

A node that lowers its entry while the count item is missing has the same effect: the recreated item already
counts what it lowered, and the node then raises its entry again. Removing an entry is safe, because its
transaction is refused while there is no count item.

**Correcting a wrong count** (5.11). `unallocated` and the allocations of all entries should come to the
ceiling. Each refresh compares them, from the read it makes anyway. Above zero, the difference is connections
missing: allocated to no node. Below zero, it is connections counted twice.

One look proves nothing, because connections also seem to be missing for the few milliseconds that a node is
between its two writes. A node therefore corrects a difference once it has seen enough of them:

| What its refreshes saw | How many | Why that is enough |
| --- | --- | --- |
| The difference, while no allocation changed and every node renewed its entry in between | 3 in a row | A node renews its entry after each change, with the new allocation. So at the middle look no node was between its two writes, except as listed below |
| Connections missing, while allocations change | 31 in a row | They span a lapse. A node that stalled between its two writes has been swept by then |
| Connections counted twice, while allocations change | 5 of 31 | A node between its two writes only takes from the count, so it can hide this error but never looks like it. A read that catches one item before a change and the other after it does |

DynamoDB reads the items of one `BatchGetItem` one by one, so a read can catch a change halfway. For a node's
own changes that rarely looks like connections counted twice, because their two writes are a round trip apart.
A sweep and a departure change both items at once. A read that takes the entry before one and the count after
it shows that node's whole allocation twice.

A refresh that finds a lapsed entry sweeps it and compares nothing. The looks start again when the ceiling
changes.

The correction is one update of the count item. It adds the smallest difference of those looks to `unallocated`
and moves `ceiling_at_us` on by one microsecond, on the condition that `ceiling_at_us` is what every look read.
The ceiling's next rise counts from that time, so a correction doesn't put it off.

- **It applies once**, though several nodes find the error at about the same time. The first moves
  `ceiling_at_us`, so the others are refused, and so is the SDK's second try after a lost answer. A condition on
  `unallocated` would not do: later allocations can bring it back to the value that a slower node read.
- **A node assumes only this between its read and its write.** The other nodes may allocate, release and sweep
  meanwhile. Each of these changes `unallocated` and the allocations alike, and leaves the error as it was.
- **It can be wrong, but only for a while.** Four kinds of change can pass for missing connections:
  - a node that registers again after a lapse, because it has no entry until its second write;
  - a node that stalls while it releases, once its entry has been swept;
  - a release that fails at the count item again and again. The node lowers its entry before each try and gives
    it its whole allocation back after a failure. Looks that fall only between the two see a lowered entry that
    is renewed;
  - in a large fleet, or with a slow table, different nodes in turn, with one of them between its two writes at
    every one of 31 looks.

  The node's own second write then comes on top of the correction. More connections are unallocated than there
  are, and the fleet may go above its ceiling by as many. The next looks find that and take it back, within the
  times below.

How long a wrong count lasts, and what that means:

- **When allocations rest: 3 to 5 refreshes**, so 3 to 5 seconds up to 200 nodes. A sole node whose first
  allocation was lost opens no connection until then.
- **When every node changes its allocation all the time: about a minute, and up to a minute and a half in
  simulations.** These are the longest of 20 simulated runs each, over real `Ledger`s whose use changes three
  times in two seconds:

  | 50 connections | A call takes | 3 nodes | 20 nodes | 50 nodes |
  | --- | --- | --- | --- | --- |
  | Counted twice | 2 to 10 ms | 5 s | 8 s | 16 s |
  | Counted twice | 2 to 40 ms | 9 s | 16 s | 25 s |
  | Counted twice | 40 to 120 ms | 10 s | 26 s | 60 s |
  | Missing | 2 to 10 ms | 24 s | 61 s | 61 s |
  | Missing | 2 to 40 ms | 11 s | 64 s | 92 s |
  | Missing | 40 to 120 ms | 31 s | 76 s | 73 s |

  Missing connections can take two or three rounds of 31 looks, because one read that caught a change halfway
  makes the correction too small or starts the looks again. Two kinds of fleet can take longer than the table
  says: one in which changes hide the error from more than 26 of 31 looks, and one of more than about 390 nodes
  whose ceiling is climbing back. There 31 looks take longer than the minute between two rises, so missing
  connections come back once the ceiling is up again or allocations rest.
- **A killed node's entry adds the time until it lapses**, 30 seconds or more, because until then the node may
  only be stalled. So the first connection of a node that starts after a sole node was killed at its start comes
  about 33 seconds after the kill.
- **A start of `tokeirad` waits for that first connection:** 30 seconds for its starting connections, and up to
  80 seconds more for its schema check (component 5). So a node gets through its start even if it is started right
  after such a kill, and so does a new node in a busy fleet whose first allocation is lost. If the correction takes
  longer than that, the node exits with an error, and has to be started again.
- Nothing that serves stops for a correction. The time does not grow with stored data; above 200 nodes it grows
  as the refresh interval does.

A count that is right costs nothing more to compare, however many nodes there are. A wrong one costs one update,
and at most one refused update from each other node. The correcting node logs one line with the difference.

**When only the count item fails.** The count item can refuse writes while the entries take them. A refresh whose
write to the count fails therefore still renews the node's entry before it reports the failure, and the next
refresh tries the write again. Otherwise every node with something to write there would lapse, and the first to
sweep them would find the connections they still hold unallocated.

The table refuses an update that meets a sweep's transaction on the same item, and the SDK doesn't send it
again. The store does: it sends the update up to five times in all, with growing random pauses that come to
300 ms at most. The table has answered, so this is not a store failure.

**When a call hangs.** The SDK limits only the connect, to 3.1 seconds. Once a request is sent, it waits for the
answer without a limit. So the store gives each operation 3 seconds (`CALL_LIMIT`), every try of the SDK and its
own included, and then takes it as a store failure. A write that is given up may still apply. That is a lost
answer, as above.

A refresh makes its calls one after the other, so a call that hangs holds up the renewal of the node's entry.
Between two renewals four calls can hang: the write that raises the ceiling again, the charge of the rate item,
the count's new limit after a quota read, and the next refresh's first write to the count. The quota read has 2
seconds of its own, and a call that is answered takes milliseconds. With the refresh interval, that leaves time
to renew:

| Nodes | Longest time between two renewals | The entry stands for |
| --- | --- | --- |
| Up to 200 | 4 × 3 s + 2 s + 1 s = 15 s | 30 s |
| 2,000 | 4 × 3 s + 2 s + 10 s = 24 s | 30 s |
| 10,000 | 4 × 3 s + 2 s + 50 s = 64 s | 150 s |

A refresh that gets no answer to its read renews nothing. The table is then out of reach, and the entry lapses if
that lasts. If other nodes still reach the table, one of them returns the node's allocation while the node holds its
connections. The fleet may then go above its ceiling by as many, until the node has registered again.

**When the store is out of reach** (Requirement 6). After a store failure, past the SDK's retries:

- A node that has read the fleet admits through a local limiter. It runs at its fair share of the learned
  rate and burst from its last view, and opens connections only within its last allocation, so the fleet
  count stays exact.
- It pauses and probes locally after a refusal.
- The limiter lasts as long as the outage. While only some writes fail, each refresh still reads the table, and
  the node takes over another node's pause and a higher level. Its own bucket isn't filled again, and its own
  refusals stay.
- A node that has never read the fleet opens nothing, and warns once.
- Each refresh that can read the table charges the rate item for what the node opened since the last charge, with
  one busy update that adds that many intervals. It does so after the renewal, because the rate item may be what
  fails. The node books from the ledger again after a refresh in which every call succeeds and nothing is left to
  charge.
- A gauge reads one while the store is out of reach.
- The node logs one warning when an outage begins, and one line with the connections it charged when it ends.
  An outage ends with a refresh in which nothing fails. So it is one outage while only some writes fail,
  although every refresh reads the table.

### 2. The quota reader (`crates/tokeira-storage/src/dsql/quota.rs`)

```rust
#[async_trait]
pub(crate) trait QuotaReader: fmt::Debug + Send + Sync {
    /// The cluster connection limit and where it came from.
    async fn read(&self, endpoint: &str) -> Result<(u32, LimitSource), QuotaReadError>;
}
pub(crate) struct ServiceQuotasReader { client: aws_sdk_servicequotas::Client }
```

The reader signs with the default AWS credentials chain, in the cluster's Region. That is the chain the
engine's connections sign their IAM tokens with, and the one `tokeirad` builds its DynamoDB client from. It
cannot borrow the DynamoDB client's credentials: the SDK's accessor for a client's credentials provider is
deprecated and always returns nothing.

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
the last value read (2.3), and tries again at the next read. It warns once per run of failures (2.4).

Each read, both calls together, must answer within `QUOTA_CALL_TIMEOUT` (2 s), or it fails. A Service Quotas
endpoint out of reach therefore adds at most 2 s to a node's start.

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
    /// The most connections the process allows by the latest reading, and the limit that set it.
    pub(crate) fn max_connections(&self, held: u64) -> Allowance;
    /// How many connections the node keeps after that reading.
    pub(crate) fn keeps(&self, latest: Allowance) -> Allowance;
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
  - Use is the resident set, `VmRSS` in `/proc/self/status`.
  - The cost of one connection is the slope of use against connections held, sampled as the reservoir fills,
    over spans of at least `COST_SPAN` (10) connections opened, so one allocation's noise is not read as a
    connection's cost. A span over which the resident set did not grow says nothing. The engine keeps the
    largest slope seen (4.3). Until it has one, which mostly takes ten connections, memory bounds nothing.
  - The process allows `(limit − 2 × other memory) / cost` connections (4.4), and no more than leave an eighth
    of the memory free (`RESERVED_PART`, 4.14).
  - The eighth is there because the cost can read too high, and stays so until the process ends. Everything else
    in the process grows too while the pool fills: 1 MiB in the second in which the first ten connections open
    adds 100 KiB to the cost of each. Fewer connections then seem to fit, but everything else also seems to use
    less than it does, because its use is what remains without the connections. A cost read 1.5 times too high
    can leave nothing of it. Headroom of that size alone would let the pool fill the memory, and nothing would
    close. How much is free doesn't depend on the cost. So once less than an eighth is, the node opens none
    above the first 50 and closes some, whatever a connection is said to cost.
  - With a cost that reads too high, the headroom can be as small as the eighth, although everything else uses
    more. With one that reads too low, everything else seems to use more, and the pool is smaller than it could
    be.
  - A file needs no such care: a connection takes exactly one. A pool may therefore leave less than an eighth of
    the files free when it fills, and gives them up when clients come.
- **What a serving node keeps.** Once everything else uses half of a limit, those two rules leave nothing. A
  node without connections renews neither its claim nor its shards' leases, so a process that runs alone would
  end itself within 40 seconds and meet the same load when it starts again. In a fleet, the other nodes would
  take over its shards and its load. The headroom that the rules leave is for what everything else may still
  come to use, so it gives way first:
  - The node keeps `KEPT_CONNECTIONS` (50), or as many of them as fit beside everything else with
    `SPARE_FILES` (16) or `SPARE_MEMORY` (32 MiB) left free (4.9). They are counted from what the process uses
    now: the connections held, and as many more as the free part has room for. So a cost that is measured too
    high can't make open connections look as if they didn't fit.
  - When less than the spare part is free, the two limits differ. Too much memory ends the process, so
    connections close until the rest fits. An open connection already has its file. Closing it would hand the
    file to the next client in line, and the clients that took all the files would take the node's connections
    too. So for files, the connections held always fit, and the node opens none beyond them.
  - It keeps five, one for each class, in any case (4.10). Closing the last five would free almost nothing and
    end the node's work for certain.
  - Both numbers hold for opening too. A connection lives for less than an hour, so a node that only stopped
    closing them would still end with none.
- **When connections close.** The node opens connections by the latest reading, about one a second. It is slower
  to close them, so that a burst of clients or a few seconds of large values in memory costs none:
  - While an eighth of each limit is free (`RESERVED_PART`), it closes some only once every reading for
    `CLOSE_AFTER` (10 s) allowed fewer than it holds, down to the most that any of those readings allowed
    (4.11). If use rose in that time, that is still too many, and the rest close after a second wait. So a
    rise that stays has had its whole effect after about 20 seconds.
  - Once less than an eighth is free, it doesn't wait. It closes at once what the rules above don't allow,
    until the eighth is free again (4.14). The pool fills until only the headroom is free, which can be little.
    A node that waited then would take a small container past its memory limit, or keep clients out of a full
    file table. Here the files of open connections count like memory: those above 50 go to the clients that
    wait. The first 50 stay as they are. How many connections free enough memory follows from their measured
    cost. If that reads too high, one pass can close too few: with twice the real cost, half of what is missing
    or more. The next pass goes on.
  - One connection may close earlier, without a replacement: the one whose turn to be replaced comes while the
    node may open none.
  - "At once" is up to two seconds: a second to the next reading, and one to the scanner's pass after it. A
    connection in use closes when its caller returns it.
  - The node's ledger entry carries the number it keeps, not the latest reading, because the ledger takes an
    allocation above that number back at once.
- **A pool that moves.** Where use goes up and down around the point that decides how many connections are
  allowed, each fall opens some and each rise can close some.
  - No request fails for it, because only connections that are not in use close. Each one opened costs a TLS
    handshake, a write to the ledger, and a place in the fleet's rate, which leaves a tenth of its burst to
    callers that wait. That rate is also the most it can come to over time: 90 a second for the whole fleet.
    The operator sees the warning about closing at most once a minute.
  - In a calculation where everything else jumped every second by up to 2% of the limit, a node at the worst
    point opened and closed about ten connections a second with 1,024 files or 512 MiB of memory, and about
    thirty with four times as much. With jumps of up to 0.5% it was three to ten.
  - After every ten connections opened, the cost is measured again, and can read higher from then on. The pool
    is then smaller until the process ends.
- **Hosts other than Linux.** The open-file rules apply through `rustix` wherever it supports `RLIMIT_NOFILE`.
  The memory rules need `/proc` or a cgroup. Where neither exists, as on macOS, the engine applies no memory
  bound and says so once at startup. See *Decisions for review*.
- **Startup.** If the two rules leave fewer than five connections, one per class, the engine refuses to start.
  Its error names the limit, its value, and how to raise it (4.7). What a serving node keeps doesn't count
  here: a process with so little room before it does anything has a limit that is set too low, and nobody
  depends on it yet.
- **Warnings.** Each time a limit holds the node below its fair share, it logs one warning (4.6). When a limit
  makes it close connections, it warns too, at most once a minute (4.12).
- **A reading that fails.** Reading takes a free file, so it fails just when the limits matter (4.13):
  - A process that has used up its files can't open `/proc/self/fd` to count them (`EMFILE`). The engine takes
    that for a full table.
  - Any other value that can't be read keeps the last one known. The connections opened or closed since then
    are added or taken off, so that the last value goes on saying what everything else uses. If a value stays
    unreadable for a minute, one warning names it.
  - A cgroup limit that can't be read or understood is unknown for the moment. The host's memory takes its
    place only where there is no cgroup limit, or if it can't be read when the process starts. Then no
    earlier value can stand in for it, and the host's memory bounds the connections until it can be read.

**Availability.** A node short of files or memory goes on serving the clients it has. It has fewer
connections, so its throughput falls and callers wait longer for one. What stops answering, and for how long:

- **New clients, when every file is taken.** They wait in the listener's queue, and so does a health check
  that needs a connection of its own. A full pool gives them an eighth of the files with each pass, a second
  apart. At a limit of 1,024 files, the last of 400 clients gets in within seven seconds. Once the pool is
  down to 50 connections, it gives up no more. If clients then still hold every other file, new ones wait
  until one leaves, and only a higher limit helps.
- **The whole process, when its memory reaches the limit.** The kernel ends it then. Closing connections
  prevents that as long as everything else gains less than an eighth of the limit in the two or three seconds
  that closing takes, about 20 MiB a second at 512 MiB, and leaves room for five connections. Beyond that,
  only more memory helps. A cost read wrong doesn't change this while everything else stays below about 60%
  of the limit: in a calculation with costs from a tenth to ten times the real one, growth at that pace then
  took the process to 97% of its memory at most. Above that, with a cost read several times too high, less is
  left, and a container that everything else nearly fills can still end.
- **The node's own work, when clients hold every file for most of an hour.** Its connections wear out in that
  time, and a client can take each file before the node opens another connection with it. Without any, the node
  renews neither its claim nor its leases. So once it has fewer than five, it goes on trying. A connect that
  fails for want of a file makes it wait for a second (`NO_FREE_FILE_PAUSE`), so it tries at most five times a
  second, and it has its connections again soon after files come free.

None of this depends on how much the store holds.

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

- **The ready stack.** Checkout takes the connection returned most recently. Today's first-in, first-out
  queue goes.
  - Each connection prepares a statement the first time it runs it, in a round trip of its own, and keeps
    sqlx's default of 100 prepared statements. Handed out oldest first, 9,000 connections would take turns,
    and most requests would land on a connection that had not prepared their statement. Handed out most
    recent first, a small working set stays prepared, and the rest stay idle and cost nothing.
  - Rotation, the age scan and the idle check take entries from anywhere in the stack.
  - Waiters wait on a `Notify`.
  - The stack is unbounded, because a raised target must never block a return.
- **Sizer.** The node should hold `min(allocation, process max)`. It recomputes that on every view and
  sets the live count's target to it.
  - While no caller waits, the refiller fills to one below that, so the rotator always has a place for the
    replacement it opens before it retires the old connection (9.2). With callers waiting it fills to the
    whole of it. A node at its starting size keeps no such place.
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
  - A 53400 or 53300 is reported through the connect's `Admission`, with the node's held count. Nothing else
    is: a DNS lookup failure, a transport error or a timeout frees the attempt's place in the live count, and
    the next admission tries again.
  - The connection factory's refusal error carries the SQLSTATE as a field, so the refiller tells a 53400
    from a 53300 by its code, never by the message text.
  - Every connect mints its IAM token from the one shared credential cache, as today. The connector's own
    credential chain, which would fetch credentials on every connect, stays bypassed.
- **What counts as held** (12.12). Class admission reads the connections held as the live count less those
  still being opened.
  - A place that the refiller or the rotator takes counts as being opened from the moment it is counted. One
    change to the count raises both, so admission never reads a place that waits for the ledger, or for its
    connect, as a connection.
  - It stops counting as being opened once its connection is in the ready stack, for the rotator as for the
    refiller. One change then makes the connection held, and admission grants the waiter it can take.
  - An attempt that fails or is refused gives up both counts in one change.
- **Rotator** (Requirement 9).
  - Every `LIFETIME / held` (50 minutes divided by the connections held), it takes the turn of the ready
    connection opened longest ago. It books a `Rotation` admission, connects the replacement, puts it in the ready
    queue, and only then retires the old connection.
  - Turns are timed from when the last was due, not from when it ended, so a turn's booking and connect do not
    stretch the interval. The held count is read again at least every second while a turn is awaited, so an
    interval fixed while the node held one connection does not last a lifetime. A turn that outlasts its whole
    interval starts the next interval from then, with no burst to catch up (9.1).
  - A rotation told to wait, behind the front of its line or for the open burst, keeps its place and asks
    again, as the refiller does (8.4). In a pause, while another node's probe is in flight, or out of reach,
    the ledger admits nothing: the turn is skipped, and the old connection stays (9.3). A rotation that takes
    the probe connects within `PROBE_TIMEOUT`, as the refiller's does.
  - A turn that finds every place taken while no caller waits, above the refiller's fill level, retires the
    connection whose turn it is without a replacement. A node comes to hold its whole limit when callers
    waited, or when a lowered limit left the scanner retiring down to it; trimming returns it to the fill
    level, so later turns have a place. With callers waiting, the old connection stays.
  - The random lifetime jitter goes. Every connection is handed out only while
    `age + GUARD_WINDOW + 5 min ≤ 60 min`, so the hand-out age is at most 54 min 15 s (9.4). The scanner
    retires any connection at that age, whether or not a replacement was admitted (9.5).
- **Liveness** (10.1, 10.2, 10.5). A ping is sqlx's `ping()`: a protocol `Sync`, with no SQL.
  - **On checkout.** A connection idle for at least `CHECKOUT_PING_IDLE` (1 s) is pinged before it is handed
    out (10.2). If the ping fails or does not answer within `PING_TIMEOUT` (1 s), the connection is retired
    and checkout takes the next one, within the same `CHECKOUT_WAIT`. A connection used within the last
    second is not pinged, because its own traffic shows whether it is alive.
  - **The idle check.** It pings each ready connection idle for at least `IDLE_CHECK_INTERVAL` (5 min),
    paced evenly, so each such connection is pinged about once an interval (10.1). At 9,000 idle connections
    that is 30 pings a second.
  - A connection whose ping fails or times out is retired, and its place in the live count is freed at
    once (10.5).
  - An idle connection costs nothing only while it sends nothing. Pinging every idle connection each second
    would cost a sole owner 9,000 round trips a second. A connection found dead late errs safe: the fleet
    thinks it holds more than it does, so it opens fewer, never more.
- **Settler** (10.3, 10.4).
  - A permit dropped in the middle of an exchange returns its connection marked *unsettled* rather than
    *bad*. The permit sees that because the operation's future was dropped before it finished, or because
    the operation failed: a transaction dropped on failure queues its `ROLLBACK` on the connection.
  - `guard_transaction_start` marks *unsettled* instead of *bad*, and so does a checkout ping that is
    cancelled.
  - The return path hands unsettled connections to the settler, and so do a checkout and a scan that meet
    one in the ready stack. The settler calls `ping()`, which first
    reads every reply still owed, then sends `ROLLBACK`, then returns the connection to the ready stack.
    `ROLLBACK` outside a transaction only warns, so it is safe unconditionally.
  - A connection that fails to settle, or does not settle within `SETTLE_TIMEOUT` (5 s), is closed and
    retired. DSQL bills compute for every second a transaction stays open, and closing the connection ends
    that at once. Tokeira's statements take milliseconds, so a settle that waits longer is waiting on
    something stuck. A new connection costs less than keeping it.
  - A settling connection still counts as held but cannot be checked out.
  - A connection marked *bad* is retired as today. That covers a broken transport, a FATAL error and
    `mark_bad`.
- **Warmup** (Requirement 11). The engine serves once the node holds its starting connections, one per
  class, or once `WARMUP_TIMEOUT` (30 s) passes. In the second case it warns with the number held. The
  refiller keeps filling afterwards.

### 5. Class admission (`crates/tokeira-storage/src/dsql/connection.rs`)

`ClassAdmission` replaces `ClassBudgets` and `default_allocations` (Requirement 12). A node's connections
are one pool:

```rust
pub struct ClassAdmission { /* in use per class, one line of waiters per class, the class served last,
                              and whether `projection` is passed over next */ }
impl ClassAdmission {
    /// Without a deadline, a wait ends as described under "How long an operation waits".
    pub async fn acquire(self: &Arc<Self>, class: DbClass, deadline: Option<Instant>) -> Result<ClassPermit>;
}
impl DsqlConnectionDirector {
    /// A `control` connection, waited for until `deadline`.
    pub async fn acquire_control(&self, deadline: Instant) -> Result<DsqlPermit>;
    /// The same, past the owner gate, for the owner claim's own requests.
    pub async fn acquire_shutdown_control(&self, deadline: Instant) -> Result<DsqlPermit>;
}
```

- **Admission.** An operation is admitted at once when the node holds a connection that no admitted
  operation uses (12.1). Every class counts the connections it has in use, and nothing else is kept for a
  class: no reserve and no peak (12.2). Nothing is admitted while the operations admitted are as many as the
  connections held, or more (12.3).
  - The admitted can outnumber the connections held for a moment. An operation is admitted, and the last ready
    connection is then retired because it died, reached the hand-out age or lies above the node's limit. A
    connection being pinged or settled is held, but not ready. In each case the operation waits for the next
    connection to come back or open, for `CHECKOUT_WAIT` or until its stated deadline.
  - The count of connections held never runs ahead of the connections (component 4).
- **Turns.** Each class has a line of its own, first in, first out (12.6). Whenever a connection frees, the
  connections held rise or an operation arrives, admission grants, under one lock, a free connection to each
  waiter it can, one at a time:
  - each grant goes to the first class with a waiter after the class served last, in the cycle `control`,
    `commit`, `read`, `projection`, `maintenance` (12.4);
  - after `projection` has taken a turn, the cycle passes it over the next time it comes to it while another
    class waits, so `projection` takes a turn every second round (12.9). When only `projection` waits, it
    takes every connection that frees;
  - when every line is empty, the cycle starts afresh at `control` (12.5).

  A free connection and a waiter therefore never outlast the lock that saw both, so no operation waits
  beside a free connection.
- **What the turns give each class.** While every connection is in use, the classes that wait share the
  connections that free like this, whatever number of operations each has waiting:

  | Classes waiting | `control` | `commit` | `read` | `projection` | `maintenance` |
  | --- | --- | --- | --- | --- | --- |
  | All five | 2/9 | 2/9 | 2/9 | 1/9 | 2/9 |
  | All but `maintenance` | 2/7 | 2/7 | 2/7 | 1/7 | — |
  | `commit`, `read` and `projection` | — | 2/5 | 2/5 | 1/5 | — |
  | `commit` and `read` | — | 1/2 | 1/2 | — | — |

  - The earliest waiter of `control`, `commit`, `read` or `maintenance` has a connection by the time five have
    freed, and the earliest of `projection` by the time nine have (12.7, 12.10). A flood of commits cannot shut
    reads out, nor a flood of reads commits.
  - A class takes turns only while it has waiters, so a class with no work takes nothing.
  - `maintenance` includes shard recovery. A shard taken over answers nothing until each run with work to
    rebuild is repaired, and a repair is at least three `maintenance` transactions (`RepairAcquisition::repair`,
    `crates/tokeira-runtime/src/recovery.rs`). At 50 connections freed a second with every class waiting,
    `maintenance` gets 11 of them, so 1,000 such runs take about 4.5 minutes. With a turn every second round,
    like `projection`, it would get 6, and they would take 8 minutes.
- **What a client's call takes.** The class follows who waits. A call that a client waits for takes `read` for
  what it reads and `commit` for what it writes, and never `projection` or `maintenance` (12.11, 12.15, 12.16).
  These are the calls that use the visibility store, or finish a run's preparation:

  | A client's call | What it waits for | Class |
  | --- | --- | --- |
  | A list or a count of workflows, activities or an embedder's components | The rows, and one look-up for each custom search attribute that the query names | `read` |
  | `StartWorkflowExecution`, `SignalWithStartWorkflowExecution`, the start in `ExecuteMultiOperation`, `StartActivityExecution` | One look-up for each custom search attribute that the start sets, before anything is written (`search_attribute_admission::admit`) | `read` |
  | `RespondWorkflowTaskCompleted` | One look-up for each search attribute that its upsert commands set | `read` |
  | A start of a standalone activity, or of an embedder's component, and every change to one: a poll that hands it to a worker, a heartbeat, a completion, a failure, a cancellation, a termination | The activity's visibility row, which `ChasmEngine::post_commit` writes before the call returns | `commit` |
  | The same calls, when the activity carries custom search attributes | One look-up for each, before the row is written | `read` |
  | `DeleteWorkflowExecution` | The run's tombstone | `commit` |
  | `AddSearchAttributes`, `RegisterNamespace` | One registration for each attribute. A new namespace registers the 17 predefined ones without a look-up, and those that an embedder declares, each after one | `commit`; an embedder's look-ups `read` |
  | `ResetWorkflowExecution` | The end of the new run's preparation (`complete_run_preparation`), whose other steps are `commit` | `commit` |

  - **What stays `projection`.** The projectors: reading their log, looking attributes up, applying images,
    cleaning up after them and deleting them from the log. The scan that repairs missed rows. The visibility
    pass, which runs in the background after an upgrade and completes the rows that an earlier release
    published. It works on at most eight runs at once, and on no more than one for every four connections that
    the node holds, but at least one. While an operation waits for a connection it begins no run, for at most a
    second at a time. The storage command that repairs single runs takes this class too, in a process of its
    own.
  - **What stays `maintenance`.** Shard recovery, which a call to that shard does wait for, and which has a full
    turn for that reason. The delivery of a closed run's effects to other runs, the disposal of an earlier
    release's backlog, and the deletion of expired worker-task evidence.
  - **Who shares the clients' code shares the class.** A batch job, a namespace's deletion, an activity's own
    timers, and the publication and recovery of a prepared run take `read` and `commit` here too, though no
    client waits for them.
  - **Two stores, one database.** `DsqlVisibilityStore` is given out in two forms that differ only in the classes
    they take. The edge, the operator API, the component queries and the CHASM engine hold the one that takes
    `read` and `commit`. The projectors, the repair scan and the visibility pass hold the one that takes
    `projection`. No method takes a class as an argument.
  - **No client waits behind a lock of the writer's** (12.17). Rollup counters are split into 16 stripes, and an
    apply locks its run's stripe so that two applies in one process never conflict on a counter. If the writer
    took that lock and then waited for its turn, a client's delete of a run in the same stripe would wait out
    the turn too, whatever its own class. So an apply takes three things in this order: its own store's lock for
    the stripe, a connection, and the stripe's lock that both stores share. Only then does it open its
    transaction: one opened before could read the counters as they were before the other store's commit, and
    then conflict with it. Whoever holds the shared lock has a connection already, so a client's apply waits
    there for at most one transaction of the writer's. The first lock keeps each store to 16 connections for the
    single transactions and flips of its applies, however many calls arrive. After a write conflict an apply
    gives the connection and the shared lock back before it pauses.
- **`control` takes one turn a round, not strict priority.** With strict priority, H shards whose renewals each
  hold a connection for h, 1 s apart, take H × h ÷ (1 s + h) connections. At h = 100 ms, 110 shards take ten
  connections, and no other class would get one. With turns, `control` gets two of every nine connections that
  free while every class waits, and the price is a longer wait for a renewal: the last of H waits for
  4H + ⌈H/2⌉ connections to free, where strict priority would need H.
- **Lease renewals stay in time** (Requirement 14). Where a placement controller places shards, each shard has
  one renewer. It renews, pauses 1 s after the renewal ends, and renews again. A lease lasts 30 s
  (`lease_duration`) from the start of the last renewal that succeeded, and a renewal that has not ended by
  then gives the shard up (`run_lease_renewer_scoped`, `crates/tokeira-runtime/src/recovery.rs`).
  - **One wait.** An operation that is nth in `control`'s line is admitted by the time 4n + ⌈n/2⌉ connections
    have freed (14.5). Each of its n grants comes with at most one of `commit`, `read` and `maintenance`, and
    with one of `projection` in every second round: 4n, and ⌈n/2⌉ more.
  - **Two waits in one lease.** The lease runs from the start of one renewal, so that renewal's own wait counts
    too. Two waits, the 1 s pause and each renewal's own time x, three round trips, must fit in 30 s. One wait
    and x must therefore fit in 14.5 s. For one attempt that fails after its whole wait to be survived, three
    waits must fit, and one wait and x in 9.33 s.
  - **How many shards that is.** With r connections freed a second, the leases hold while
    4n + ⌈n/2⌉ ≤ r × (14.5 s − x): about 3.2 shards for each connection freed a second, or 2 to survive a
    failed attempt. n counts every `control` operation that can wait at once. Beside the renewals those are
    few: at most ten shard acquisitions (`SHARDS_RECOVERED_AT_ONCE`), which add 45 freed connections to a wait,
    and a release for each shard moved away. With x = 0.1 s:

    | Connections freed a second | Ten connections reach it when each is held for, on average | Shards kept | Shards kept through one failed attempt |
    | --- | --- | --- | --- |
    | 10 | 1 s | 32 | 20 |
    | 20 | 500 ms | 64 | 40 |
    | 50 | 200 ms | 160 | 102 |
    | 100 | 100 ms | 320 | 205 |

    A node that holds its fair share has many more than ten connections, and one whose callers wait asks the
    ledger for more at `Needed`, so r rises with the load.
  - **Beyond it.** The renewals at the end of the line reach their deadlines. The node gives those shards up,
    each with a warning that names it, and each is unanswered until a node acquires it. Their renewers stop, so
    the line shortens until the rest fit, and the node keeps those (14.7).
  - **What lowers r.** Only a connection that frees counts, so a long transaction takes its connection out of r
    while it runs. When every connection is stuck in one, no class moves, and no order of turns would help.
- **How long an operation waits.** A `control` operation that has a deadline states it, and waits for its
  admission and for a ready connection until then, however few connections the node holds (14.1). Any other
  operation waits for its admission until its caller gives up, except on a node that holds fewer than its five
  starting connections, where it gives up after `CHECKOUT_WAIT` (1 s) with `PersistenceCapacityExhausted`
  (14.4): that node cannot connect, and its callers are better answered.
  - Without the deadline, a node that DSQL refuses connections would give its shards up in about 8 s. Each
    renewal would fail after 1 s, the renewer pauses for 1 s, and the fourth failure in a row gives the shard
    up. With it, waiting is not a failure. Four renewals in a row that DSQL answers with an error still give
    the shard up.
  - The deadline limits a renewal's wait for its connection. Once it has one, DSQL has 4 s to answer
    (`RENEWAL_ANSWER`, `crates/tokeira-storage/src/lease.rs`), because a connection can fall silent without an
    error. After such a silence the node retires that connection. The renewer pauses for its 1 s and renews over
    another one, for as long as the lease lasts. A silence isn't one of the four failures, so a single silent
    connection doesn't cost the node a shard.
  - Every user of the `control` class, and what the rule does to it:

    | Operation | Deadline it states | Effect while the node holds fewer than five connections |
    | --- | --- | --- |
    | A shard lease's renewal | The end of the lease it holds. With the connection, 4 s for DSQL's answer | The shard is kept until its lease ends, not for about 8 s |
    | The owner claim's renewal | 10 s, or the claim's admission deadline if that is sooner | One attempt waits in line for up to 10 s, where it would fail each second and be tried again 2 s later. The claim is still lost 40 s after it was last confirmed |
    | The owner claim's release, at a stop | 10 s for each attempt, or the end of the attempts if that is sooner | An attempt waits in line for up to 10 s, where it would fail after 1 s and be tried again 250 ms later. The attempts go on for 40 s, or until the claim runs out if that is sooner. If the stop comes while a renewal waits for a connection, that wait ends first, within 10 s. A release that gets through lets the next process start at once; otherwise that process waits for the claim to expire |
    | The owner claim's acquisition, at a start | 30 s for each attempt | A start waits for a connection, where it would fail after 1 s |
    | A waiting successor's look at the claims, and its request for a handover | 5 s for each | A look waits in line, where it would fail after 1 s. The successor waits for the claim either way |
    | The embedded engine's schema step and its claim's acquisition | The host's startup deadline | A start waits as long as the host allows, where it would fail after 1 s |
    | The schema check at the start of a `tokeirad` | 80 s for each connection, as long as the claim's acquisition is tried | A start waits for a connection, where it would fail after 1 s |
    | A shard's acquisition or release, reading or advancing the generation, listing leases | None | None: it gives up after 1 s |

  - A shard's release states no deadline although an embedded engine's stop has one. The claim's release comes
    after the shards', and a release that waited out the stop's whole deadline would leave the claim to expire.
  - `renew_bundle` takes the lease's deadline as an argument. The in-memory store has no connection to wait
    for, so there a renewal has only the 4 s for its answer. The renewer ends the wait when its shard is
    released or the node stops (14.8), so a stop never waits for a renewal that has no connection.
- **An engine without a placement controller** renews no shard leases: an embedded engine, or a `tokeirad` that
  runs alone, assigns itself every shard. It renews one owner claim every 20 s, in `control`. With no other
  `control` operation ahead of it, that renewal has a connection by the time five have freed, so the turns
  cannot cost the process its claim. Losing the claim stops the whole process.
- **The permit wait under one pool.** `ClassAdmission` records the wait of each `commit` and each `read` into
  `permit_wait` for load-driven admission, near-zero waits included. With no reserves, an operation waits only
  when every connection the node holds is in use. A rising permit wait therefore means the node's pool is spent
  and the ledger has not yet given it more: the fleet has no room, the ledger is paused, or the node is at its
  process limits.
  - A wait that is given up counts with the time it lasted, and one that still goes on counts with its time so
    far. A pool that gives nobody a connection is seen that way.
  - The other three classes record nothing there. A start takes only `read` and `commit` connections (12.16),
    so a wait of `projection`, which waits longest while the pool is spent, says nothing about a start and
    refuses none. The class metrics show those waits.
- **One admission for each operation** (12.13). An operation that took a second admission while holding the
  first could wait forever on itself, so an operation that runs several statements runs them on the connection
  it holds. `acquire` checks it: in builds with debug assertions, which the tests are, it panics when the
  operation that asks, or an operation around it, already holds an admission. The scope that storage operations
  run in (`in_operation`) carries what the check needs. `DsqlVisibilityStore::apply` and `apply_deletion` run in
  it too, not in a plain `#[instrument]` span. They take a lock on each side of a connection, so a second
  admission there would hold up other applies as well as itself. A test that takes connections outside any
  operation, to use them up, is not affected.
- **What an operator sees.** Per class, `ClassAdmission` reports its connections in use, its waiters and its
  waits, on the existing class metrics (12.8). `tokeira_dsql_pool_class_budget_total` keeps its name, so
  dashboards keep working, and reports the connections the class may use: every connection the node holds, so
  the value is the same for each class.
  - The shipped alert `DsqlClassBudgetSaturation` fires when a class has had waiters on one node at every
    observation for five minutes (12.14): `max by (instance, class) (tokeira_dsql_pool_class_waiters) > 0`, for
    5 minutes. Grouped by class alone, short waits on several nodes could pass for one long one. A class's
    connections in use divided by the class budget gauge would not do: the ratio stays low when several classes
    share a full pool, which is when work waits. `DsqlReservoirExhaustion` fires on how full the whole pool is.
  - The grouping separates nodes only where each has an `instance` of its own. The ECS sidecar scrapes
    `localhost`, so all of a service's nodes there report the same one, and the alert treats them as one node.
- **What stops answering.** Nothing, on a node that can renew its shards' leases in time, and the change
  needs no migration and no stop. While every connection is in use, an operation waits its turn, as the
  shares above say. A node that cannot connect answers other work within about two seconds, one for the
  admission and one for a ready connection, that its capacity is spent, and keeps its shards until their
  leases end. None of these waits grows with stored data. A shard's recovery does grow with the runs it
  repairs, as it does without this change.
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

### 9. What the engine needs where it runs

The operator provides these, and the engine's documentation states them once, for any environment: the
connection-management architecture document and the configuration guide's entry for
`infrastructure.dsql.rate_limiter_table`.

- **The ledger's table** (5.10). A DynamoDB table in the cluster's Region, with partition key `pk` (string)
  and no sort key, on-demand billing, and time to live on `ttl_epoch`. The engine creates its items on first
  use. The configuration key names the table. Unset, it is `{cluster_name}-dsql-rate-limiter`, from
  `infrastructure.cluster_name`.
- **Permissions on the table** (5.10): `dynamodb:GetItem`, `dynamodb:UpdateItem` and `dynamodb:BatchGetItem`.
  An `UpdateItem` creates an item that is missing, so the engine never needs `PutItem`.
  - Each refresh reads every item in one `BatchGetItem`, which is an IAM action of its own.
  - A lapse sweep is a `TransactWriteItems` of two updates. That operation has no IAM action of its own: IAM
    checks each operation inside it, here `UpdateItem`
    ([DynamoDB actions](https://docs.aws.amazon.com/service-authorization/latest/reference/list_amazondynamodb.html),
    [IAM with transactions](https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/transaction-apis-iam.html)).
- **The quota permission** (2.6): `servicequotas:GetServiceQuota` on
  `arn:aws:servicequotas:*:*:dsql/L-AA07A0EE`. Without it, the engine uses 10,000 and warns.
- **An open-file hard limit of at least 65,536** (4.8). The engine raises its soft limit to the hard limit at
  startup. That covers the whole fleet ceiling at the default quota, and a raised quota needs a matching
  raise. Below it, the node holds what the limit allows and warns.

### 10. Observability

Every name carries the `tokeira_` prefix that all of the engine's storage metrics carry, and every metric
has an `endpoint` label naming the DSQL endpoint.

New gauges:

- `tokeira_dsql_node_connection_fair_share`
- `tokeira_dsql_node_connection_allocation`
- `tokeira_dsql_node_connections_held`, with label `limited_by` = `open_files` / `memory` / `none` (13.1,
  13.2)
- `tokeira_dsql_node_connections_in_use`

They sit beside the fleet's gauges, `tokeira_dsql_fleet_*`, and meet the engine's rule of four name segments
after `tokeira_`.
- `tokeira_dsql_cluster_connection_limit`, with label `source` = `cluster` / `account` / `default` (13.3,
  13.4)
- `tokeira_dsql_fleet_connection_ceiling`
- `tokeira_dsql_fleet_connections_held`
- `tokeira_dsql_connection_learned_rate`
- `tokeira_dsql_connection_learned_burst`
- `tokeira_dsql_connection_ledger_unreachable`

New counters:

- `tokeira_dsql_connection_admissions_total{priority}`
- `tokeira_dsql_connection_refusals_total{sqlstate}`
- `tokeira_dsql_connection_pauses_total`
- `tokeira_dsql_connection_probes_total{outcome}`

Changes to the ceiling, the learned rate or the fair share each log one line naming the new value and what
changed it (13.6). The existing reservoir gauges stay, so dashboards keep working. The class metrics stay too;
component 5 gives the class budget gauge's meaning and the alert that reads the waiters.

## Data Models

### Ledger items (DynamoDB, the existing rate limiter table, key `pk`)

**Rate item**, `dsql_connect_gcra#{endpoint}`. This is the existing key, so old and new nodes share one
arrival time during a rolling upgrade.

| Attribute | Type | Meaning |
| --- | --- | --- |
| `tat_us` | N | Arrival time, as today |
| `ttl_epoch` | N | Expiry after an idle hour, as today. A missing item has no pause, level 0, and counts as a quiet second |
| `level` | N | Learned-rate level; 0 is 90 a second and a burst of 900 |
| `level_at_us` | N | When the level last changed, for recovery |
| `step` | N | Burst step; the open burst is `min(10 × 2^step, learned burst)` |
| `step_admitted` | N | Admissions in the current step |
| `step_at_us` | N | When the current step opened, for `STEP_SETTLE`, and the condition that advances it once |
| `last_admit_us` | N | The latest admission, for the quiet-second rule |
| `pause_until_us` | N | End of the current pause; 0 when none. It stays set after the pause ends, until a probe connects |
| `pause_n` | N | Refused probes in a row |
| `probe_node`, `probe_until_us` | N, N | The node holding the probe (0 when none), and when the probe passes to another node |
| `last_53400_us` | N | The latest recorded rate refusal, at most one a second, for the level's rise and recovery |
| `{p}_line_end` | N | Places handed out in priority `p`'s line, `p` being `needed`, `refill` or `rotation` |
| `{p}_line_done` | N | Places done: booked, skipped, or emptied by a probe. The front is the next place, and the line is empty when this equals `{p}_line_end` |
| `{p}_front_until_us` | N | The front's deadline. Missing, it has passed |

**Count item**, `dsql_connect_count#{endpoint}`. It has no TTL: losing it would forget the allocations. A
node that finds it missing creates it with `unallocated = ceiling − Σ allocations`, from the entries it read.
A lapsed entry counts like any other: the sweep that removes it returns its allocation.

| Attribute | Type | Meaning |
| --- | --- | --- |
| `limit` | N | Cluster connection limit in use |
| `limit_source` | S | `cluster`, `account` or `default` |
| `ceiling` | N | Fleet ceiling |
| `ceiling_at_us` | N | When the ceiling last changed, and a microsecond more for each correction of `unallocated` since |
| `last_53300_us` | N | The latest count refusal, for recovery |
| `unallocated` | N | The ceiling less every node's allocation; negative only after the ceiling fell |
| `short_until_us` | N | A node below its fair share wants connections allocated until then |
| `want_until_us` | N | A node with callers waiting wants connections allocated until then |

**Shard items**, `dsql_connect_nodes#{endpoint}#{0..63}`. Each holds one map attribute `n`, with one entry
per node: `{a: allocation, h: held, u: in use, w: callers waiting, p: recent peak, m: process maximum,
x: expires_us}`. An entry without `m` reads as unbounded.

**Sizes and write rates** (5.9). Every item stays under 1 KB except the shard items. At 64 shards, a fleet
of 1,000 nodes puts about 16 entries in each, about 1 KB.

| Item | Writes a second, at most | Why it is bounded |
| --- | --- | --- |
| Rate item | learned rate × 4 attempts (360) + pauses, steps, levels | Admissions are paced by the rate itself |
| Count item | nodes ÷ refresh interval (200) + ceiling and limit changes; twice that in the one refresh that corrects a wrong count | Each node changes its allocation, and sends a correction, at most once a refresh |
| Each shard item | (nodes ÷ 64) ÷ refresh interval | Renewals only |

The refresh interval is `max(1 s, nodes ÷ 200 s)`, so the count item's writes stay at 200 a second however
large the fleet. Each node reads all 66 items in one `BatchGetItem` per refresh.

### In-memory

- **`LedgerView`**, as in *Components*.
- **`NodeUse`**: held, in use, callers waiting, and recent peak (the most in use over `PEAK_WINDOW`),
  reported by the reservoir each second.
- **The connection entry**: `ReservoirEntry` loses `max_lifetime` and gains `last_used: Instant` for the
  liveness checks, and a state of `Ready`, `InUse`, `Unsettled` or `Retiring`.

### Constants fixed in code

| Constant | Value | Why |
| --- | --- | --- |
| `BUDGET_FRACTION` | 9/10 | The reserve (requirements, *Notes*) |
| `PUBLISHED_LIMIT`, `PUBLISHED_RATE`, `PUBLISHED_BURST` | 10,000; 100/s; 1,000 | DSQL's quotas page |
| `QUOTA_READ_INTERVAL` | 10 min ± 10% | A raised quota takes effect within minutes; the API's rate is never approached |
| `QUOTA_CALL_TIMEOUT` | 2 s | A read answers in a few hundred milliseconds; bounds what an endpoint out of reach adds to a start |
| `CALL_LIMIT` | 3 s | Four calls that hang leave time to renew the entry (see *When a call hangs*); usually enough for the SDK's three tries, but a connect that hangs takes all of it |
| `CEILING_RECOVERY`, `LEVEL_RECOVERY` | 60 s | Long enough that a recurring cause shows again before the next step |
| `LEVEL_RAISE_SPACING` | 1 s | The refusals of one storm arrive together and count once |
| `CEILING_STEP` | 1/20 of the limit | Back to nine tenths in ten minutes after a drop to half |
| `PAUSE_FIRST`, `PAUSE_LONGEST` | 1 s, 30 s | Requirement 7.3 |
| `PROBE_TIMEOUT` | 5 s | A connect took 0.2–0.3 s even from outside the cluster's Region; a hung probe must not hold the fleet |
| `QUIET`, `FIRST_STEP` | 1 s, 10 connections | Requirement 7.6 |
| `STEP_SETTLE` | 1 s | A step stands until its refusals could have arrived before the next opens |
| `ADMISSION_ATTEMPTS` | 4 | Two suffice unless other nodes keep changing the item; keeps the rate item's writes bounded |
| `REFILL_HEADROOM`, `ROTATION_HEADROOM` | 1/10, 1/2 of the open burst | Requirement 8.3 |
| `NEEDED_LEAD`, `OTHER_LEAD` | 1 s, 100 ms | `CHECKOUT_WAIT`; short enough that callers' needs are not queued behind refills |
| `FRONT_GRACE` | 1 s | Longer than a front that keeps asking takes to ask; a stopped front holds its line about as long as a caller waits |
| `PLACE_TIME` | 5 ms | About one store round trip: the least time one place in a line takes to book |
| `NODE_SHARDS` | 64 | Shard items stay about 1 KB up to 1,000 nodes |
| `REFRESH_INTERVAL` | `max(1 s, nodes ÷ 200 s)` | Requirement 5.9 |
| `LAPSE` | `max(30 s, 3 refreshes)` | A paused process is not taken for dead |
| `STEADY_LOOKS`, `MOVING_LOOKS`, `DOUBLED_LOOKS` | 3, 31, 5 | The refreshes that tell a wrong count from a change under way (see *Allocations*) |
| `PEAK_WINDOW` | 60 s | Longer than a burst of work; shorter than a shift in load |
| `LIFETIME` | 50 min | Requirement 9.1 |
| `GUARD_WINDOW`, hand-out age | 45 s; 54 min 15 s | Requirement 9.4 |
| `CHECKOUT_PING_IDLE` | 1 s | Requirement 10.2 |
| `IDLE_CHECK_INTERVAL` | 5 min | Requirement 10.1; 30 pings a second at 9,000 idle connections |
| `PING_TIMEOUT` | 1 s | A `Sync` is answered in one round trip, milliseconds even from another Region |
| `SETTLE_TIMEOUT` | 5 s | Tokeira's statements take milliseconds; an open transaction is billed by the second |
| `WARMUP_TIMEOUT` | 30 s | Requirement 11.1 |
| `KEPT_CONNECTIONS` | 50 | What one node held in the requirements' measurements: it completed 100 new workflows a second with them at a p99 of 480 ms, and fell short at 250 a second, when reads could use only ten. A process that is short of files or memory gains little from more |
| `CLOSE_AFTER` | 10 s | Longer than a burst of clients or of large values; about ten readings; far below the 40 s for which a node can do without its claim's renewal. It counts only while enough is free |
| `RESERVED_PART` | an eighth | What everything else may take until closing helps, two to three seconds: at 512 MiB, about 20 MiB a second. A sixteenth doesn't last that long there. A quarter would close connections for harmless peaks: a pool filled beside 40% of other use would wait only through a peak to 55%, not to 67%. It is also the least that a pool leaves free of the memory when it fills |
| `NO_FREE_FILE_PAUSE` | 1 s | The files are counted again, and connections closed, about once a second. Without the pause, a node without connections would try as often as the fleet's rate allows, each time with a write to the ledger and a warning |
| `UNREAD_WARNING_AFTER` | 1 min | Readings fail for moments when files or memory run out |
| `SPARE_FILES`, `SPARE_MEMORY` | 16, 32 MiB | What a process takes for a moment; little beside the connections kept |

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
any window of length W, the admissions SHALL number at most `learned rate × W + open burst`, not counting
the one probe each pause admits.

**Validates: Requirements 5.1, 5.4, 5.5**

### Property 7: Lower priorities leave headroom

*For any* bucket state, a `Refill` admission SHALL leave at least a tenth of the open burst. A `Rotation`
admission SHALL leave at least half. A `Needed` admission SHALL be granted whenever the learned rate allows
one.

**Validates: Requirements 8.1, 8.2, 8.3**

### Property 8: Nodes waiting at one priority take turns

*For any* nodes asking at one priority, and any of these:

- nodes that stop asking, crash or ask again;
- bookings at other priorities;
- pauses;
- the order in which the store applies their updates.

Then:

- of two nodes that keep asking, neither SHALL receive three admissions in a row that had to wait while the
  other waits;
- no node that has kept asking since it took its place SHALL have that place skipped;
- every node that waits while it keeps asking SHALL book in the end.

Admissions that did not wait are bounded by Property 6, not by turns: a node alone may spend the open burst.
A count of admissions over a window is not the measure, because nodes that begin waiting at different times
differ by however many the first received alone.

**Validates: Requirement 8.4**

### Property 9: The fleet stays within the ceiling

*For any* sequence of growths, releases, lapses and ceiling changes:

- `unallocated` SHALL equal the ceiling less the sum of the entries' allocations, less any allocation lost to
  a process that ended between allocating and recording its allocation, and not yet corrected;
- no node SHALL hold more than its allocation;
- while `unallocated ≥ 0`, the sum of held connections SHALL NOT exceed the ceiling.

**Validates: Requirements 5.6, 5.7, 3.5**

### Property 10: Every node reaches its fair share

*For any* fleet, and any node holding less than its fair share, within three refresh intervals after the
other nodes have connections above their fair share that are not in use, the node SHALL be able to allocate
up to its fair share.

**Validates: Requirements 3.1, 3.3**

### Property 11: Demand moves only spare connections

*For any* fleet state:

- a node SHALL release connections only when `short_until_us` or `want_until_us` is in the future, or when
  `unallocated` is negative;
- it SHALL release only connections not in use, and only above its fair share;
- for a waiting node, it SHALL also stay above its own recent peak use;
- a node whose callers wait SHALL allocate from `unallocated` before any signal is raised.

**Validates: Requirements 3.2, 3.4, 3.6, 3.7**

### Property 12: A lapsed entry's allocation is released once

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

- only a refusal with SQLSTATE `53400` or `53300` SHALL start a pause, and a refusal within a pause that is
  not the probe's SHALL leave the pause as it is;
- no admission SHALL be granted to any node during a pause;
- at most one probe SHALL be in flight;
- each pause after a refused probe SHALL be twice the last, up to 30 s;
- a probe that times out, or fails before DSQL answers, SHALL pass to another node without doubling the
  pause;
- after a successful probe, the bucket SHALL be empty at the first step, and the arrival time SHALL NOT
  have fallen.

**Validates: Requirements 7.1, 7.2, 7.3, 7.4, 7.5**

### Property 15: After a quiet second, the burst reopens in steps

*For any* admission history that includes a second with no admissions, a gap of exactly one second
included, or that starts with no rate item, the admissions granted immediately after it SHALL number at most
`FIRST_STEP`. Each later step SHALL open only after the step before was admitted whole, without a refusal,
and has stood for `STEP_SETTLE`.

**Validates: Requirement 7.6**

### Property 16: Connections survive pauses and refusals

*For any* pause or refusal, the connections a node holds SHALL be unchanged except by retirement for age,
death or a release.

**Validates: Requirement 7.7**

### Property 17: Replacement runs at an even pace, replacement first

*For any* held count H and any admission outcomes:

- replacement turns SHALL be `LIFETIME / H` apart;
- each replacement SHALL be in the ready stack before the connection it replaces is retired;
- a turn whose admission was refused SHALL retire nothing.

**Validates: Requirements 9.1, 9.2, 9.3**

### Property 18: No connection is handed out too old

*For any* connection history, no connection SHALL be checked out at an age above 54 min 15 s, and every
connection SHALL be retired by then.

**Validates: Requirements 9.4, 9.5**

### Property 19: Dead idle connections leave

*For any* set of ready connections, some of them closed by the server, and any sequence of checkouts:

- every closed connection SHALL be retired within `IDLE_CHECK_INTERVAL` plus one ping;
- no connection idle for `CHECKOUT_PING_IDLE` or more SHALL be handed out without a successful ping;
- none SHALL be checked out after it was found closed;
- the held count SHALL count only connections not yet found closed.

**Validates: Requirements 10.1, 10.2, 10.5**

### Property 20: A caller giving up never costs a connection

*For any* point at which an operation's future is dropped mid-exchange, the connection SHALL be returned to
service after settling, or retired only because settling failed or passed `SETTLE_TIMEOUT`, never only
because the caller gave up.

**Validates: Requirements 10.3, 10.4**

### Property 21: Process limits are respected

*For any* open-file limit, memory limit and other use, and a connection's cost that is measured right:

- the allowed maximum SHALL leave free at least as many files, and as much memory, as everything else uses, and
  at least an eighth of the memory; or be at most 50 and fit beside everything else with the spare part free;
  or be five; for files, the connections held fit in any case;
- it SHALL never be below five, nor below 50 or the number that fits beside everything else, whichever is
  smaller;
- one warning SHALL be logged when the maximum holds the node below its fair share;
- startup SHALL be refused exactly when five connections would not leave free as many files as everything else
  uses.

*For any* memory limit and other use, and a connection measured to cost from a tenth to ten times what it takes:

- while less than an eighth of the memory is free, a node that keeps more than 50 connections SHALL open none,
  and each pass SHALL close at least one, and as many as the missing memory holds of the measured size; so the
  eighth is free again in the end, or 50 connections are left;
- while an eighth is free, the node SHALL keep what it holds for as long as it waits;
- the allowed maximum SHALL never be below five, and none of the first 50 that are held SHALL close while the
  spare part is free.

*For any* sequence of readings, the number of connections a node keeps:

- SHALL be at least the most that any reading of the last ten seconds allowed, as far as every later reading
  leaves an eighth of each limit free beside that many;
- SHALL be above what the latest reading allows only where an eighth of the limit stays free;
- SHALL be no more than the most that any reading of about the last twenty seconds allowed.

**Validates: Requirements 4.1, 4.2, 4.4, 4.6, 4.7, 4.9, 4.10, 4.11, 4.14**

### Property 22: Serving starts with one connection per class

*For any* connect timings, serving SHALL begin at the earlier of the moment five connections are held and
30 s. The refiller SHALL keep filling afterwards.

**Validates: Requirements 11.1, 11.2, 11.3**

### Property 23: No operation waits beside a free connection

*For any* interleaving of acquires, releases and changes in the connections held, across classes:

- an operation SHALL wait only while as many operations are admitted as the node holds connections, or more;
- no operation SHALL be admitted while as many are admitted as the node holds connections, or more, including
  after the connections held have fallen;
- whatever any class used before, a free connection SHALL be open to every class.

**Validates: Requirements 12.1, 12.2, 12.3**

### Property 24: Item writes stay under DynamoDB's per-item limit

*For any* fleet size and demand, the writes to the rate item, the count item and each shard item SHALL stay
under 1,000 a second.

**Validates: Requirement 5.9**

### Property 25: Every waiting class moves under any flood

*For any* interleaving in which every connection stays in use and operations of several classes wait, some of
them giving up:

- the earliest waiter of `control`, `commit`, `read` or `maintenance` SHALL be admitted before any other class is
  admitted twice, and the earliest waiter of `projection` before any other class is admitted three times;
- the operations of one class SHALL be admitted in arrival order;
- grants SHALL follow the cycle `control`, `commit`, `read`, `projection`, `maintenance` from the class
  served last, skipping classes with no waiter, passing `projection` over once after each turn it takes while
  another class waits, and starting afresh at `control` after a time with no waiter.

**Validates: Requirements 12.4, 12.5, 12.6, 12.7, 12.9, 12.10**

### Property 26: A renewal's wait is bounded

*For any* number of connections held, operation hold times, waiters that give up and floods of other classes,
while every connection is in use, the operation that is nth in `control`'s line SHALL be admitted by the time
4n + ⌈n/2⌉ connections have freed.

**Validates: Requirements 12.4, 12.5, 12.7, 12.9, 14.5**

### Property 27: Leases are kept

*For any* node on which two waits for the last renewal, the renewals' own time and the renewer's pause fit in
one lease, and for any flood of every other class, no renewer SHALL give its shard up. In particular, on a
paused clock with ten connections:

- 32 renewers SHALL keep their leases while operations hold a connection for up to 900 ms on average, and 64
  while they hold one for up to 450 ms;
- while DSQL refuses every new connection and the node holds from none to four, no renewer SHALL give its shard
  up for want of a connection before its lease's deadline, and none SHALL give it up at all while the bound
  holds on the connections left;
- a renewer whose shard is released, or whose node stops, SHALL stop waiting at once.

**Validates: Requirements 14.1, 14.2, 14.4, 14.6, 14.7, 14.8**

### Property 28: The count of connections held never runs ahead

*For any* interleaving of refills, rotations, waits for the ledger, refusals, failed connects, checkouts,
returns and retirements, the connections class admission counts as held SHALL never exceed the connections that
are open: ready, in use, being pinged or being settled.

**Validates: Requirements 12.3, 12.12**

### Property 29: A wrong count is corrected once

*For any* allocations, and any difference between the ceiling and what `unallocated` and the allocations come
to, no node SHALL correct the count before its third look, exactly one of the corrections that the nodes send
SHALL apply, whatever allocations and releases come between them, and the count SHALL then add up.

**Validates: Requirement 5.11**

## Error Handling

| Condition | What happens | Operator sees |
| --- | --- | --- |
| A retired setting is set | Accepted and ignored | One warning naming the key |
| `GetServiceQuota` denied, throttled, failing or not answering within `QUOTA_CALL_TIMEOUT` | Last value kept, or 10,000 before any read | One warning per run of failures; gauge label `source` |
| Per-cluster read: `NoSuchResourceException` | The account's value applies | Label `source=account` |
| Store failure, after SDK retries, or no answer within `CALL_LIMIT` | Out-of-reach mode (Requirement 6). If only writes to the count item or the rate item fail, the node still renews its entry | One warning per outage; `tokeira_dsql_connection_ledger_unreachable` = 1 |
| Store never read at startup | The node starts, opens nothing and keeps trying | One warning naming the table; the warmup warning gives the connections held |
| Failed condition on a ledger item | The returned item corrects the node's view; retried up to 4 times | Nothing, unless contention persists (debug log) |
| `TransactionCanceledException` while sweeping a lapse | Left to the next refresh | Nothing |
| `TransactionCanceledException` while a node leaves | As the reason for the entry says (see *The ledger*): done, or asked again up to six times | One warning if the entry stays |
| `TransactionConflictException` on an update | Sent again, up to five times in all; then a store failure | Nothing, unless every try is refused |
| `unallocated` and the allocations don't come to the ceiling | Corrected once enough refreshes agree (see *Allocations*) | One log line with the difference |
| DSQL `53400` | Fleet pause, unless one is under way; the level may rise, at most once a second | Refusal counter; pause counter; one log line on a level change |
| DSQL `53300` | Fleet pause, unless one is under way; the ceiling may fall | Refusal counter; one log line on a ceiling change |
| Connect timeout, DNS lookup failure or other error before DSQL answers | The attempt fails; its place in the live count is freed. Never reported as a refusal | Existing refill error metrics |
| Probe refused | Next pause doubles, up to 30 s | Probe counter, outcome `refused` |
| Probe times out or fails before DSQL answers | The probe passes to the next node that asks; the pause does not double | Probe counter, outcome `unanswered` |
| Ping fails or times out | Connection retired; a checkout takes the next one | Retirement reason `dead_idle` |
| Settling fails or passes `SETTLE_TIMEOUT` | Connection closed and retired | Retirement reason `unsettled` |
| Process limits allow fewer than five at a start | Startup refused | Error naming the limit, its value and how to raise it |
| A process limit holds the node below its fair share | Node holds what the limit allows | One warning; `limited_by` label |
| Everything else in a serving process comes to use half of a limit, or more | The node closes connections down to 50, or to what still fits, never below five. It does so after 10 to about 20 seconds while an eighth of the limit is free, and within two seconds once less is | A warning, at most one a minute; retirement reason `budget_cap` |
| A process has no free file, so its use can't be read | A full file table counts as full; anything else keeps its last reading. The node closes connections above 50, an eighth of the files with each pass, and opens none | The warning above; one more if a value stays unreadable for a minute; the listener's failed accepts are logged |
| A connect fails while the process has no free file | The refiller waits for a second before its next one | Existing refill error metrics |
| Reservoir empty after `CHECKOUT_WAIT`, or no admission within it on a node that holds fewer than five connections, for an operation that states no deadline | `PersistenceCapacityExhausted`, as today | The edge's existing resource-exhausted mapping |
| A `control` operation's stated deadline passes before it has a connection | It leaves the line. A renewal's shard is given up; an owner claim's attempt fails and is tried again or refused as today | One warning naming the shard, or the claim's existing one |
| DSQL leaves a shard lease's renewal unanswered for 4 s | The connection is retired. The renewer asks again after its pause, until the lease ends | One warning for each such renewal, naming the shard |
| An operation asks for a second admission while it holds one | A panic in builds with debug assertions; in a release build it waits like any other | The failed test |

## Rollout

- **The rate item keeps its key and its `tat_us`**, so during a rolling upgrade old and new nodes pace from
  one arrival time. The fleet's rate never passes about 100 a second.
- **Old nodes ignore the lines**, and book whenever their slot is within reach. Their bookings move the
  arrival time as a higher priority's do, so the lines' deadlines keep to the slot as it stands.
- **Old nodes ignore pauses, allocations and the count item.** Each holds its configured 50 connections
  outside the ceiling. A fleet of many old nodes during a long rollout could therefore pass the ceiling. The
  reserve and DSQL's own 53300 bound that, and every 53300 pauses the new nodes.
- **A new controller stops sending directives**, so old nodes keep their configured target.
- **No migration is needed.** The new items are created on first use.
- **One pool is each node's own.** Nodes with class reserves and nodes with one pool serve beside each other in
  any order. The lease rows and the ledger's items are the same for both.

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
  loop, at ten and at a hundred nodes, for Properties 6, 8, 9, 10, 11, 13, 14, 16, 17 and 22. The refiller,
  the follower, the rotation pace and the rotation booking are the production code; a simulated scanner
  retires idle connections above a node's limit, and a simulated turn replaces the oldest connection, as the
  reservoir's do.
- **The ledger in tests.** Many test processes share one cluster, each with a ledger of its own, so a test
  ledger reads a fixed test limit of 50 instead of the account's quota. At the real quota each would fill
  towards nine thousand connections and together they would pass the cluster's limit.
- **Reservoir and class tests, in `reservoir.rs` and `connection.rs`.**
  - Properties 18, 19, 20, 23 and 25 to 28 use a fake connection factory whose connections can be closed
    by the "server", left mid-exchange, refused, or kept waiting for the ledger. The generators for Properties
    25 and 26 include waiters that give up. Property 27 runs the production renewer.
  - An example test pins the case that shut reads out: ten connections, nine taken by `control` and
    released within the last minute, and a `read` admitted at once.
  - An example test holds a class's connections in use, its waiters and its waits against the metrics it
    reports, and the class budget gauge against the connections held (12.8).
  - `control_permit_tests.rs` leaves one connection free, so an operation that asked for a second would wait on
    itself. An example test checks that `acquire` panics on it (12.13).
  - An example test leaves each method of the two visibility stores waiting while every connection is in use,
    and checks whose line it joined: `read` or `commit` for the clients' store, `projection` for the writer's
    (12.11, 12.15). The end of a run's preparation joins the line of `commit` (12.16).
  - With an apply of the writer's waiting for its turn, a client's delete of a run in the same stripe joins the
    line of `commit` (12.17).
  - Property 21 uses injected limits.
  - On a host that a test describes, everything else comes to use half, nine tenths and then all of the files,
    or of the memory, while the pool is full and callers wait. The node still renews its claim and a shard's
    lease and commits, warns once, and opens again what it keeps when all of it has closed (4.9 to 4.12). When
    everything else takes the last file, and later no reading succeeds at all, a pool of fewer than 50 keeps
    what it holds and opens nothing more until files are free (4.13).
  - A peak shorter than `CLOSE_AFTER` that leaves an eighth of the limit free closes nothing. Once less is
    free, connections close within two seconds until the eighth is free again. A hundred clients that come to a
    full pool of 170 files all get in within about five seconds (4.11, 4.14).
  - In small containers of 512 MiB to 2 GiB, everything else grows by 10 to 40 MiB a second to just under half
    of the memory, beside a pool that fills the rest. The process never reaches its limit, and ends with as
    many connections as if it had closed them at once (4.14).
  - In the same containers, everything else also grows by 1 MiB a second while the pool fills, so that a
    connection seems to cost 1.4 times what it does, and by 2 MiB a second later. In a container of 512 MiB, it
    goes up and down by 5 MiB for two hours. Both times, a sixteenth of the memory stays free (4.14).
  - A node that has lost its connections while no file is free tries a few times a second.
  - An example test checks that checkout takes the connection returned most recently.
  - Properties 1 and 2 go in `tokeira-config` and `tokeira-runtime`.
- **Live tests** (feature `dsql-integration`, on an ephemeral cluster and a scratch table, never in the
  default suite). They check:
  - the quota reader against a real account;
  - a ping and a settle against DSQL;
  - the class of every connection that each client's call in component 5's table takes, with no projector and no
    scan running, which is never `projection` or `maintenance` (12.16);
  - applies of both visibility stores in one stripe at once: none conflicts on a counter, and the counters are
    exact;
  - a 53400 storm paused and probed;
  - the requirements' open questions: whether refused connects cost a token, the burst DSQL really allows,
    how soon a closed connection is seen, DynamoDB latency and per-item throttling, and memory per connection;
  - whether a `Sync` costs compute, with 100 and then 1,000 idle connections each pinged once a second,
    against an idle phase;
  - memory per connection with sqlx's statement cache at 100 and at a size that holds every statement;
  - the statement round-trip budget at a large target against a target of 50, to confirm that handing out
    the most recent connection keeps the round trips per workflow at the warm count.
- **Load-rig validation.** The 100 and 250 new workflows a second runs from the requirements' evidence are
  run again. Their pass condition is no wait for a read permit while the cluster has connections to spare.
  If latency moves, check per-connection plan caching first. A prepared statement switches to a generic
  plan from its sixth run on a connection, and that is measured to be slower for some statements, so which
  connection a request lands on can change its latency.

## Decisions for review

1. **Liveness is checked on checkout and every five minutes, not every second.** Requirement 10.1 is
   amended to retire a closed idle connection within an interval fixed in code. Whether DSQL bills a `Sync`
   is not documented. A `SELECT 1` costs about a millisecond of compute, and pinging 9,000 idle
   connections a second at that price would cost a sole owner more than the rest of an idle node. If the live
   test shows a `Sync` is free, the interval can shorten.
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
6. **Allocations count what was allocated, not the connections held.** The count is exact as long as every
   allocation reaches its node's entry and every answer arrives. A process killed between allocating and
   recording loses what it was allocating, up to a starting node's whole fair share. A lost answer can lose
   connections too, or give the fleet too many. The refreshes correct both (see *Allocations*). The alternative
   is one transaction for both writes, which the SDK can send again safely. But then every allocation would be a
   transaction on the one item that all nodes write, and DynamoDB refuses transactions that meet.
7. **sqlx's statement cache stays at its default of 100 per connection.** The engine has about 320 distinct
   statements, so even a busy connection prepares some again. A cache that holds all of them costs memory
   on every connection, which the process limits then trade against the connection count. The live tests
   measure memory per connection at both sizes, and the choice follows those numbers.
8. **`projection` takes a turn every second round, and every other class one in each.** The alternative is one
   turn for every class in every round. Both leave every waiter a bounded wait, and neither has a setting.

   | While these wait, and 50 connections free a second | `commit` and `read`, each: chosen | Equal turns | `projection`: chosen | Equal turns |
   | --- | --- | --- | --- | --- |
   | All five classes | 11.1 a second | 10 | 5.6 | 10 |
   | All but `maintenance` | 14.3 | 12.5 | 7.1 | 12.5 |
   | `commit`, `read` and `projection` | 20 | 16.7 | 10 | 16.7 |

   | | Chosen | Equal turns |
   | --- | --- | --- |
   | Connections that free before the nth `control` operation has one | 4n + ⌈n/2⌉ | 5n |
   | Shards kept at 20 connections freed a second | 64 | 57 |
   | Connections that free before the earliest `projection` waiter has one | 9 | 5 |

   - The gain is modest: 11 to 20% more for commits and reads, and about a tenth more shards.
   - The cost falls on visibility: under a flood of every class it catches up at about half the pace that equal
     turns give it. The start limit counts only the waits of `commit` and `read`, so those longer waits refuse
     no start.
   - Recommended as written. Equal turns are a sound choice if visibility's lag matters more.
9. **`control` takes one turn a round, not strict priority.** A renewal then waits for up to 4n + ⌈n/2⌉ freed
   connections instead of n, and a node keeps about 3.2 shards for each connection it frees a second. With
   strict priority a node could keep more shards, but one with many shards on few connections would spend them
   all on renewals and serve nothing. Recommended as written.
10. **`maintenance` keeps a turn in every round.** It includes shard recovery, and a shard answers nothing until
    it is recovered. A turn every second round would give commits and reads each a quarter of the connections
    that free, instead of two ninths, and make a recovery under a flood of every class take almost twice as
    long: 8 minutes for 1,000 runs, not 4.5, at 50 connections freed a second.
    - The reason goes once [durable-deadlines-immediate-serving](../durable-deadlines-immediate-serving/requirements.md)
      is built. A shard then answers after one lease write, and what is left in `maintenance` is work that no
      client waits for. The share is to be decided again then.
    - Recommended as written until then.
11. **What a client's call reads from visibility is `read`: its lists, its counts, and every look-up of a search
    attribute.** The look-ups include those of a start that sets custom search attributes. None of them queues
    behind the visibility writer. The cost is that they take from the share of the other reads, such as loading
    a run, because one class has one line. A start that sets three custom attributes takes three `read`
    connections, one after another, before it commits, and in a flood waits for a turn each time. The
    alternative is to leave them in `projection`, where such a start would wait up to nine freed connections for
    each attribute instead of five, even at the head of the line. Recommended as written.
12. **A `control` operation that has a deadline waits until it, and one without gives up after a second on a node
    that holds fewer than five connections.** Shards are then kept while DSQL refuses connections. The cost is a
    stop up to 9 s longer when no connection can be had for the owner claim's release, up to 9 s more when the
    stop comes while a renewal of the claim waits for one, and a start that waits for its deadline rather than
    failing at once. The alternative is that every `control` operation waits without limit; then a controller's
    request to move a shard, and an embedded engine's stop, could hang on a node that cannot connect.
    Recommended as written.
13. **The class alert fires on waiters.** `DsqlClassBudgetSaturation` keeps its name, so silences and links to it
    keep working, and fires when a class has had waiters for five minutes. A node that is busy but keeps up can
    have waiters that long, so the alert is a warning. The alternative is to drop it and rely on
    `DsqlReservoirExhaustion`, which says that the pool is full but not whether work waits. Recommended as
    written.
14. **What a client's call writes to visibility is `commit`, and so is the end of a reset.** The writes are a
    standalone activity's row, a deleted run's tombstone and a registered search attribute. The call waits for
    each of them, so in `projection` it would wait in the slowest line.
    - Standalone activities pay for it. Each change to one takes two `commit` connections, one after the other:
      one for the activity's state and one for its row. An apply holds its own store's lock for the stripe while
      it waits, so changes in one stripe go through the `commit` line one after another: of ten that arrive
      together, the tenth waits ten turns. With the one lock and the `projection` line that these writes have
      without this change, it is worse: the tenth waits ten turns of the slowest line, and behind the visibility
      writer's applies in that stripe too.
    - Workflows pay little. The same locks let at most 16 row writes or tombstones wait in the `commit` line at
      once, one for each stripe, however many activities change.
    - It also costs an apply a second lock, so that a client never waits for the visibility writer's turn.
    - One alternative is to leave these writes in `projection`. Then a poll hands a standalone activity to its
      worker only after the slowest line has moved, and so do a delete and a new namespace.
    - The other is not to wait at all, as the targeted release does not for an activity's row or a delete's
      tombstone (`chasm/visibility.go`, `service/history/shard/context_impl.go` @ v1.31.0). The client is
      answered sooner, commits lose nothing, and the second lock is not needed. The projection log already holds
      a delete's tombstone, so the visibility writer would apply it; an activity's row would need a bounded
      queue. The cost is that a list made just after the call can still show the deleted run, or not yet the
      activity's change, where today it shows both as they are. That changes what clients see, so it would be a
      change of its own.
    - Recommended as written.
