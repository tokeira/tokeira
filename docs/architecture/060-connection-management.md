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

The design goal is simple: an operation gets an already-safe connection at once while the node has a free one, and otherwise waits its turn for one. Storage backpressure is the answer in two cases: when the node cannot connect, within about two seconds, and, rarely, when an operation's connection was retired just as its turn came and no other was free within a second. A request never triggers a connection-open cascade.

## Reservoir Ownership

The storage crate owns a `Reservoir` per `DsqlStore`. The reservoir owns raw `PgConnection` values created through `aurora_dsql_sqlx_connector::connection::connect_with`. The connector mints an IAM token for each connection as it connects; Tokeira never caches tokens and does not instrument token refresh directly. A token is checked only when its connection opens, so a connection outlives its token safely; with the credentials cached, signing a token is a local computation, so sharing one token between connections would save nothing.

Every DSQL connection verifies the server certificate and endpoint name (`verify-full`). For TLS 1.3, `tokeirad` and `tkr` offer the hybrid post-quantum key exchange `X25519MLKEM768` first. A cluster that only supports classical key exchange can still choose X25519. The [live TLS probe](../testing/dsql-live-suites.md#endpoint-gated-iam-connector) reports what the cluster selects.

The AWS credentials that sign the tokens are a different matter. `ConnectionFactory` resolves them once through the default credentials chain and reuses them until five minutes before they expire. Left to itself, the connector would build a new credentials chain for every connection, and its signer bypasses the SDK's credential cache, so a refill of fifty connections would fetch credentials fifty times from the ECS credentials endpoint or STS.

Every connect is bounded by a 30-second timeout. Neither sqlx nor the connector bounds one, and a peer that accepts TCP and never answers would otherwise hold a creation slot forever. A connect DSQL refuses, with `53400` or `53300`, is reported with the `refused` kind, recognised by its SQLSTATE wherever the connector wraps it.

Connection lifecycle:

```mermaid
flowchart LR
    A["Refiller / Rotator"] --> B["Live count"]
    B --> C["Connection ledger<br/>(DynamoDB, or in memory when embedded)"]
    C --> D["ConnectionFactory"]
    D --> E["Ready stack"]
    E -->|"checkout, up to 1 s;<br/>ping if idle 1 s"| F["DsqlPermit"]
    F -->|"use, then return"| G["Return path"]
    G -->|"healthy, within the limit"| E
    G -->|"left mid-exchange"| S["Settler"]
    S -->|"settled"| E
    S -->|"not settled in 5 s"| H["Retire"]
    G -->|"bad, broken, too old, above the limit"| H
    I["Scanner"] --> H
    H -->|"place given back"| B
```

The served `tokeirad` and the embedded engine run the same reservoir. Its background tasks:

- `Refiller`: takes a place in the live count, waits for the [connection ledger](#connection-ledger) to admit a creation, creates a raw connection, and puts it on the ready stack. It asks at the `Needed` priority while callers wait or while the node holds fewer than one connection for each operation class, and at `Refill` otherwise. As many creations run at once as the learned burst, so refilling after a mass retirement takes a handful of connect latencies rather than one per connection. A connect that fails without a refusal frees its place, and the next admission tries again; a refusal pauses the whole fleet, so no node backs off on its own.
- `Rotator`: every `LIFETIME / held` (50 minutes divided by the connections held) it takes the ready connection opened longest ago, books a `Rotation` admission, connects the replacement, puts it on the ready stack, and only then retires the old connection. So a node never dips while it renews its connections, and its replacement connects are spread evenly instead of arriving in waves. Turns are timed from when each was due, so the connect does not stretch the interval, and the held count is read again each second, so a node that fills renews at the pace of what it holds now. A rotation told to wait its turn in the ledger's line waits, as the refiller does; in a pause, during another node's probe or out of reach the turn is skipped and the old connection stays. A turn that finds every place taken while no caller waits retires the old connection without a replacement, which gives the node back the place it keeps for rotation.
- `Scanner`: once a second it retires ready connections that are broken, too old to hand out, or above the node's limit, hands unsettled ones to the settler, and pings the idle connections whose check is due.
- `Settler`: settles each connection a caller left in the middle of an exchange (see [Liveness and Settling](#liveness-and-settling)).
- `Follower`: follows the ledger's view of the fleet, sets the node's limit, and reports the node's use to the ledger every second: the connections it holds and has in use, its callers waiting, the most it had in use over the last minute, and its process maximum.

The return path runs on the caller's side as a permit is dropped. It checks only the connection's age, its bad, broken and unsettled flags and the live count. It performs no network I/O and never waits for room: the ready stack is unbounded, because a raised limit must never block a return.

## Live Connections

A node holds no more live connections than its allocation from the ledger or what its own process allows, whichever is lower. Live connections are the ready ones, the ones checked out, the ones settling and the ones being created; counting the checked-out ones means a node under load does not replace connections that are only in use, so its connections never exceed that bound however busy it is.

The refiller takes a place in the live count before it asks the ledger, so a node never spends the cluster's rate on a connection it has no room for. The place is a `LiveCharge` that travels with the attempt and then with the connection, through the ready stack, the caller's permit and the return path, and gives the place back when it is dropped. No path releases a place by hand, so none can release one twice or forget to: a failed, timed-out or cancelled connect, a retirement by any task, and a connection dropped at shutdown each give their place back by dropping the charge.

While no caller waits, the refiller fills to one below the node's limit, so the rotator always has a place for the replacement it opens before it retires the old connection. With callers waiting it fills to the whole of it. A node at its starting size keeps no such place. When the limit falls, the scanner and the return path retire connections above it; nothing in use is interrupted.

## Fleet Capacity

The fleet stays within DSQL's connection limit because each node holds no more than its allocation, and the ledger keeps the fleet's allocations within the fleet ceiling, nine tenths of the cluster's limit (see [Connection Ledger](#connection-ledger)). No connection count is configured anywhere: the placement controller does not budget connections, a node ignores a connection budget directive from an earlier controller, and the retired `capacity` settings are accepted and ignored with a warning.

This limit covers nodes that register their allocations. During an upgrade, 0.9.1 shares the arrival time for new connections but never registers a count. Allow for its connections separately. A full cluster can delay new connections even when the count shows room.

Every node fills to its **fair share** of the ceiling, whether or not its work needs the connections yet. An idle connection costs nothing, and a node that already holds its connections never waits on the cluster's connection rate when its load rises. The fair share divides the ceiling evenly among the nodes, except that a node never counts for more than its own process allows: a small host is given what it can hold, and the rest is shared among the others, so the fleet still holds a healthy number of connections. A sole owner's fair share is the whole ceiling, about 9,000 connections.

Allocations move only for a reason: the ceiling fell below them, a node is below its fair share, its process allows less than it holds, or its callers wait with every connection in use. A node whose callers wait may allocate connections no node holds, beyond its fair share. A node that cannot reach its fair share because the others hold the ceiling marks the count item, and a node above its fair share then releases connections it does not use; a node whose callers wait releases only above its own recent peak too, so connections move to waiting callers only from a node that has not needed them lately. No connection is released for being idle.

An allocation is not a lease a node must hold to keep working. A node that loses the ledger's table keeps its connections and opens new ones within its last allocation, and a node whose entry lapses while it is stalled allocates again for the connections it holds. Until that succeeds it keeps them and never has more. A node that has never read the table holds none and opens none. Should the fleet meet DSQL's limit anyway, the `53300` pauses every node's new connections and lowers the fleet ceiling to what the fleet holds, and every node keeps the connections it holds.

## Process Limits

Every DSQL connection costs the process one open file and some memory. Running out of either is far worse than holding fewer connections: a full file table refuses the gRPC listener's next `accept`, and exhausted memory brings the OOM killer. So a node holds at most what its process allows, and two rules decide that, each leaving the process as much headroom as everything other than DSQL connections uses, measured while it runs:

- **Open files.** The engine raises its soft open-file limit to the hard limit at startup. Other files are the files in use less the connections held, and the process allows `limit − 2 × other files` connections.
- **Memory.** The limit is cgroup v2's `memory.max` when it is set, and otherwise the host's `MemTotal`. Use is the resident set. The cost of one connection is measured, never configured: the slope of the resident set against connections held, over spans of at least ten connections as the reservoir fills, keeping the largest slope seen. The process allows `(limit − 2 × other memory) ÷ cost` connections, and no more than leave an eighth of the memory free. The cost reads too high when other memory grows while connections open, and everything else then seems to use less than it does. The eighth is what stays free all the same: once less is, the node opens none above its first 50 and closes some, whatever a connection seems to cost.

This headroom is for what everything else may still come to use, and it gives way before the node stops serving. Once everything else uses half of a limit, the two rules leave nothing, and a node without connections can renew neither its owner claim nor its shards' leases. So a node that serves keeps 50 connections, or as many of them as still fit with 16 files or 32 MiB to spare, and it keeps five, one per operation class, however little room is left. An open connection already has its file, so a node whose files are all taken closes none of these 50, and opens nothing until files are free again. The node also opens these connections again as they wear out. Fifty is a number that a node is known to serve with, 100 new workflows a second in our measurements. With five it keeps its claim and its shards, and does little more.

A node opens connections by the latest reading, about one a second. While an eighth of each limit is free, it closes some only once every reading for ten seconds allowed fewer than it holds, so a short peak costs none. A rise that stays has had its whole effect after about 20 seconds. Once less than an eighth is free, the node doesn't wait: within two seconds it closes what the rules don't allow, until the eighth is free again. It never interrupts a connection in use. When it closes some, it warns, at most once a minute, naming the limit, how many connections it closes and keeps, and how to raise the limit. Taking a reading needs a free file. When it fails for want of one, the engine goes by the last reading it has, and warns once if that lasts for a minute.

Where the use of everything else goes up and down around the point that decides how many connections are allowed, the pool moves with it. No request fails for that, because only connections not in use close. Each one opened costs a TLS handshake, a write to the ledger and a place in the fleet's rate of 90 a second, which is also the most it can come to over time.

What an operator sees when a limit comes near:

- **Files.** While every file is taken, new clients wait, and so does a health check that needs a connection of its own. A full pool gives them an eighth of the files with each pass, about once a second: at a limit of 1,024 files, the last of 400 clients gets in within seven seconds. Once the pool is down to 50 connections, it gives up no more. New clients then wait until another one leaves, and only a higher limit helps. If clients hold every file for most of an hour, the node's connections wear out and can't be replaced. Without any it renews neither its claim nor its leases until files come free.
- **Memory.** The kernel ends a process that reaches its memory limit. Closing connections prevents that while everything else gains less than an eighth of the limit in two to three seconds, about 20 MiB a second at 512 MiB. That holds with a connection's cost read wrong too, as long as everything else uses less than about 60% of the limit. A process that needs more than that needs more memory.

Where the engine cannot read a memory limit, as on macOS, it applies no memory bound and says so once. If the two rules leave fewer than five connections at a start, the engine refuses to start and its error names the limit, its value and how to raise it. Each time a limit holds the node below its fair share, it logs one warning that names the limit, and `tokeira_dsql_node_connections_held` carries the limit as its `limited_by` label. Each node's entry in the ledger carries its process maximum, so the fair share counts it for only what it can hold.

## Liveness and Settling

A connection DSQL or the network has closed must not reach a caller, and a caller that gives up must never cost a connection.

- **On checkout.** A connection idle for at least a second is pinged before it is handed out. A ping is sqlx's `ping()`: a protocol `Sync`, with no SQL. If it fails or does not answer within a second, the connection is retired and checkout takes the next one, within the same wait. A connection used within the last second is not pinged, because its own traffic shows whether it is alive.
- **The idle check.** Each ready connection idle for five minutes is pinged, paced evenly, so each is pinged about once every five minutes: at 9,000 idle connections, 30 pings a second. A connection whose ping fails or times out is retired, and its place freed at once. Pinging every idle connection each second would cost a sole owner 9,000 round trips a second; a connection found dead late errs safe, because the fleet thinks it holds more than it does and so opens fewer, never more.
- **Settling.** A connection returned in the middle of an exchange is marked *unsettled* rather than bad: the operation's future was dropped before it finished, it failed with a transaction open, whose `ROLLBACK` sqlx queues on the connection, its transaction start was cancelled, or a checkout ping was cancelled. The settler pings it, which first reads every reply still owed, then sends `ROLLBACK`, which outside a transaction only warns, and returns it to the ready stack. A connection that does not settle within five seconds is closed and retired: DSQL bills every second a transaction stays open, Tokeira's statements take milliseconds, and a new connection costs less than keeping one stuck. A settling connection still counts as held but cannot be checked out.

## Admission Path

Every storage operation is first admitted by its class (`ClassAdmission`), then checks a connection out of the reservoir.

**One pool.** A node's connections are one pool, and none is kept for a class. DSQL bills for what a connection does, not for being open, so a connection kept back would save nothing. An operation of any class takes a free connection at once, and no operation waits while the node holds a free one.

**Turns.** When every connection is in use, the operations of each class wait in a line, in arrival order, and the classes take turns at each connection that frees: `control`, `commit`, `read`, `projection`, `maintenance`, and round again. A class with no one waiting is passed over. `projection` is also passed over in every second round while another class waits: no client waits for it, and what it has not applied yet is safe in its log. So a flood of one class slows the others and never shuts one out. While every class waits, nine freed connections give two turns each to `control`, `commit`, `read` and `maintenance`, and one to `projection`. An operation that is nth in `control`'s line has its turn by the time 4n + ⌈n/2⌉ connections have freed.

**How long an operation waits.** An operation waits for its turn until its caller gives up, with three exceptions:

- A lease renewal, the owner claim, and the first steps of a start ([Startup](#startup)) each lose more by giving up early than by waiting, so each states a deadline and waits until then, however few connections the node holds. A shard is given up when its lease ends, not because a renewal waited. Once a renewal has its connection, the store has four seconds to answer it; without an answer the node drops that connection, and a second later it asks again over another.
- A node with a controller waits four seconds for each answer to its take of a shard, the wait for a connection included, and one second at first for the answer to a release. A shard that it doesn't take or give up in time is offered or tried again, so waiting longer would only keep the shard silent.
- On a node that holds fewer than its five starting connections, any other operation gives up after one second (`CHECKOUT_WAIT`). Such a node cannot connect, and its callers are better answered.

The recovery of a shard is no exception. Its repairs can stand in a long line on a busy node, and each waits for its turn for as long as the node may recover the shard: until it is stopped, or loses the shard's lease or, if it runs alone, the cluster's claim. The store then has 30 seconds to answer it, and that time stands still whenever the repair waits in line again. A list that gets no answer is asked for once more, over another connection. A repair that gets none ends the recovery: the node gives the shard up, and the next take begins again.

The shard is given up only when the recovery's other repairs have ended too, of which up to 99 can be under way. One that still waits for its turn leaves the line at once, and the operations behind it move up. If its connection comes at the same moment, the next in turn gets it, which can be an operation of another class. One that has a connection finishes the call that it is in, which may be in the middle of a transaction, and starts no further one. So after a repair without an answer the shard stays silent for at most 30 seconds more, however long the line is.

If the store answers none of a recovery's calls, while the shard's renewals still get through, the node gives the shard up within 60 seconds. A list's second try may have to wait for its connection first, and that time comes on top. If the renewals get no answer either, the recovery ends at the latest with the lease, 30 seconds after its last renewal. On a node that runs alone it ends at the latest with the claim, 40 seconds after that was last confirmed, which is 20 to 40 seconds after the silence began.

Shutting a node's connections down ends every wait at once. That is the last step of a stop ([Shutdown](#shutdown)), and it also happens when a start is refused. Before it, a stopping node gives the requests it has admitted five seconds, and their operations wait as described above.

**One admission for each operation.** An operation that took a second admission while holding the first could wait forever on itself, so an operation that runs several statements runs them on the connection it holds. Builds with debug assertions panic when an operation asks for a second one, so a test finds it.

**Checkout.** An admitted operation takes the ready connection returned most recently at once, or waits for one to be returned or created: until its deadline if it stated one, and otherwise up to one second. If none arrives, the admission is dropped and `ReservoirError::Empty` is returned. Checkout itself never connects or calls DynamoDB, and its wait is cancel-safe: a request dropped while it waits takes no connection off the ready stack. Taking the most recent connection keeps a small working set busy, with sqlx's prepared statements warm on it, while the rest stay idle and cost nothing; handed out oldest first, thousands of connections would take turns, and most requests would land on one that had not prepared their statement.

An operation is admitted only while the node holds a connection for it, and a connection counts as held only once it is open. A connection can still be retired between an admission and its checkout, and the admitted operation then waits for the next: a returned connection arrives within microseconds and a replacement within one connect. One second covers that gap with room to spare and stays far below the deadlines clients set on their calls. The storage layer does not see a client's deadline, so a client's call waits a fixed time here.

An admission travels with its connection. When an operation finishes, its admission is released only once the connection is back on the ready stack or retired. When its caller gives up in the middle of a statement, or a checkout's ping is cut short, the admission is released only once the settler has returned or closed the connection, at most five seconds later. Until then other callers wait in line. If the admission came back first, the next caller of that class could be admitted while the connection it needs is still on its way back, and find the reservoir empty.

An empty reservoir reaches the client as `RESOURCE_EXHAUSTED`, with cause `RESOURCE_EXHAUSTED_CAUSE_PERSISTENCE_LIMIT` and scope `RESOURCE_EXHAUSTED_SCOPE_SYSTEM`: the director marks the error `PersistenceCapacityExhausted`, and the frontend answers it the way Temporal answers a persistence rate limit (`common/persistence/persistence_rate_limited_clients.go` @ v1.31.0). SDKs retry it with backoff.

The classes match the runtime `DbClass` enum:

- `control`: keeping what the node owns, such as shard leases and the owner claim, and recording how far an upgrade of the store has got.
- `commit`: what a client waits to have written, such as a run's transition, an activity's visibility row, a deletion or a registration.
- `read`: what a client waits to read, such as a run, its history, a list or a count.
- `projection`: the projectors, the scan that repairs missed visibility rows, and the pass that completes the rows of earlier releases after an upgrade. The pass works on one run at a time for every four connections that the node holds, on eight at most, and takes one connection for each. While operations wait for a connection it begins only one run a second.
- `maintenance`: work of the node's own, such as recovering a shard, delivering a closed run's effects to other runs, and deleting what has expired.

A call that a client waits for takes only `read` and `commit`. Visibility rows are written by both sides, an activity's by the call that changed it and a workflow's by a projector, so the visibility store comes in two forms over the same rows: the clients' store takes `read` and `commit`, and the writer's store takes `projection`. Applies of runs that share rollup counters take turns at a lock, and an apply takes that lock only once it has its connection, so a client waits there for one transaction of the writer's at most, never for the writer's turn.

## Broken Connections

A connection whose transport failed, or whose session the server ended with a FATAL error, must not reach another caller, but nothing on the connection says so afterwards: sqlx has no synchronous health check, and the return path does no network I/O. So every storage operation runs inside `in_operation`, which records each connection the operation checks out. Only the steps of a start, the schema check of a maintenance command and the owner claim take a connection outside it. The claim retires the connection of every request that got no answer, and a start or a command that loses its connection retires it or ends. When the operation fails with an IO, TLS or protocol error, or a FATAL error response, every recorded connection is flagged broken. The return path, checkout and the scanner each retire a flagged connection when they meet it, and the refiller replaces it.

The flag is set once the operation has failed, after its permit has returned the connection, so a caller that checks the connection out in that short window fails on it the same way and flags it again. An operation that held more than one connection retires them all; such failures are rare, and a spare reconnect costs less than handing the next caller a dead connection.

## Connection Ledger

Coordination has two modes, selected by the deployment shape rather than configuration: served `tokeirad` keeps the ledger in DynamoDB, and a single-owner embedded engine keeps the same ledger in memory (see [Embedded Coordination](#embedded-coordination)).

DSQL limits connection creation cluster-wide. A local limiter per process would only move the thundering-herd problem from one process to many, so every node books each new connection from one ledger before it connects. The ledger keeps three kinds of item in the table that [What the Engine Needs Where It Runs](#what-the-engine-needs-where-it-runs) describes, each keyed by the DSQL endpoint:

- the rate item, `dsql_connect_gcra#{endpoint}`, which paces connection creation across the fleet and holds the learned rate, any pause or probe, the burst's step and each priority's line;
- the count item, `dsql_connect_count#{endpoint}`, which holds the cluster's connection limit, the fleet ceiling and the connections no node has allocated;
- 64 shard items, `dsql_connect_nodes#{endpoint}#{shard}`, which hold each node's entry: its allocation, its use and when the entry expires.

**Pacing.** The rate item runs the generic cell rate algorithm on one time, the arrival time `tat_us`: the time by which every admission granted so far would have been paid for at the learned rate. An admission is one conditional update with no read first. The node guesses from the last item it saw whether the bucket is idle or busy; a wrong guess fails its condition and returns the stored item, which corrects the node's view. Concurrent busy admissions each succeed first time, because a busy update adds an interval to whatever is stored and DynamoDB serializes the updates on the item. The item keeps the names `tat_us` and `ttl_epoch` that earlier releases used, so old and new nodes share one pace during a rolling upgrade. It expires an hour after its last update. A missing item reads as a quiet second, so the node that creates it starts at the first step of the burst.

The ledger starts at nine tenths of DSQL's published rate and burst: 90 connections a second, with a burst of 900. A connect a caller is waiting for books at the `Needed` priority: it may spend the whole open burst and book a slot up to a second ahead, the longest a caller waits for a connection anyway. A refill books at `Refill`: it leaves a tenth of the open burst and books at most 100 ms ahead, so callers' needs never queue behind refills. Nodes waiting at one priority take turns through a line kept on the rate item, so no node waits while others book again and again. A node that cannot book takes a place at the end of the line, and only the front of the line books. A front that stops asking lapses once its deadline has passed and its slot, at the burst step and level the item holds, has stood within reach for a second since they took effect; any node behind may then skip it. Every node in a line, the front included, asks again within half a second, so a front is never skipped while it keeps asking.

**Refusals.** Only SQLSTATE `53400` and `53300` count as refusals. A DNS failure, a transport error or a timeout does not, because DSQL never answered. A refusal on any node pauses every node's new connections: for a second at first, and twice as long after each refused probe, up to 30 seconds. When the pause ends, the next node that asks takes the probe, a single connect that must end within five seconds, and no other node books while it is in flight. A probe that connects ends the pause; one that times out, or fails before DSQL answers, passes to the next node that asks. The burst then reopens in steps of 10, 20, 40 and onwards: each doubles once the whole step has been admitted and has stood a second without a refusal. A `53400` also lowers the learned rate and burst one level, at most once a second, down to one connection a second and a burst of 10. A `53300` lowers the fleet ceiling to what the fleet holds. The level falls back by one after a minute without a `53400`, and the ceiling rises by a twentieth of the limit after a minute without a `53300`. Every node keeps its connections through a pause.

**The count.** The ledger reads the cluster's connection limit from Service Quotas about every ten minutes: the cluster's own value if one is set, otherwise the account's value for the Region. Until a read succeeds it uses DSQL's published 10,000, and after a failed read it keeps the last value it read. The fleet ceiling is nine tenths of the limit; the rest is left for connections the ledger does not book, such as schema commands. Every refresh interval, `max(1 s, nodes ÷ 200 s)`, a node reads every item in one `BatchGetItem` and renews its entry with its allocation, the connections it holds and has in use, its callers waiting, its recent peak and its process maximum. Its allocation then moves as [Fleet Capacity](#fleet-capacity) describes. An entry written by an earlier release, without a process maximum, counts as a node its process does not bound. An entry not renewed for `max(30 s, 3 refreshes)` has lapsed, and the first node that reads it releases its allocation, once.

**Out of reach.** A node that cannot reach the table, after the SDK's own retries, admits through a process-local limiter at its share of the fleet's pace, within its last allocation, and charges the rate item for what it opened at the first refresh that can. It books from the table again after a refresh in which every call succeeds and nothing is left to charge. `tokeira_dsql_connection_ledger_unreachable` reads one meanwhile. A write that the table refuses because another node is being taken out of the same item is sent again, up to five times in all, with short random pauses, before it counts as a failure. If only the count item refuses writes, every node still renews its entry, so none lapses. A call that hangs counts as failed after 3 seconds, because the AWS SDK itself limits only the connect. So writes that hang don't hold up the renewal until the entry lapses either. If one node alone can't reach the table for longer than its entry stands, the others take its allocation while it keeps its connections. The fleet may then go above its ceiling by as many, until that node reaches the table again. A node that has never read the table starts and opens no connection until the table answers, and warns once, naming the table.

**A wrong count.** Two rare faults leave connections allocated to no node. A process can be killed between allocating connections and recording them in its entry: a running node then loses what it was adding, and a starting node its whole fair share, which for a sole node is the whole ceiling. Or the answer to an update is lost, and the SDK sends the update again though it had applied. A release sent twice errs the other way, and the fleet may go above its ceiling.

The fleet corrects both by itself. At every refresh each node compares the free connections in the count item with the nodes' entries, from the read it makes anyway. A difference also shows for a few milliseconds whenever a node changes its allocation, so a node waits until several refreshes agree. Then it corrects the count, and other nodes that found the same are refused.

- While allocations rest, that takes 3 to 5 refreshes: 3 to 5 seconds in a fleet of up to 200 nodes. A sole node whose first allocation was lost opens no connection until then.
- While allocations change all the time, it takes about a minute, and up to a minute and a half in simulations of 50 nodes.
- What a killed node had just allocated comes back once its entry has lapsed too, 30 seconds or more later. So the first connection of a node that starts after a sole node was killed at its start comes about 33 seconds after the kill.

A start of `tokeirad` waits for that first connection: 30 seconds for its starting connections, and up to 80 seconds more for its schema check ([Startup](#startup)). So a node gets through its start even if it is started right after such a kill, and so does a new node in a busy fleet whose first allocation is lost. If the correction takes longer than that, the node exits with an error, and has to be started again.

A correction can itself be wrong for a short time, for instance when a node that was stalled finishes its change after it. The count then holds too many connections, and the fleet takes them back in the same way.

No running node stops for a correction, and how long it takes doesn't depend on the stored data. While the count is right, comparing it costs no DynamoDB call. The node that corrects it logs `corrected the fleet's count of unallocated DSQL connections` with the difference: above zero, connections came back; below zero, the count held too many. An operator has nothing to delete or repair.

The acquisition order is:

1. acquire the local in-flight creation semaphore,
2. take a place in the live count,
3. wait for the ledger to admit the creation,
4. create the raw DSQL connection, and report a refusal to the ledger.

A step that fails gives back what the steps before it took.

## What the Engine Needs Where It Runs

The operator provides these for a served `tokeirad` on DSQL. An embedded engine that owns its cluster needs only the quota permission and the host's limits.

- **The ledger's table.** A DynamoDB table in the cluster's Region, with partition key `pk` (string) and no sort key, on-demand billing, and time to live on `ttl_epoch`. `infrastructure.dsql.rate_limiter_table` names it; unset, it is `{cluster_name}-dsql-rate-limiter`, from `infrastructure.cluster_name`. The engine creates its items on first use. A table made for the earlier rate limiter already has this shape.
- **Permissions on the table:** `dynamodb:GetItem`, `dynamodb:UpdateItem` and `dynamodb:BatchGetItem`.
  - Each refresh reads every item in one `BatchGetItem`, which is an IAM action of its own.
  - A lapse sweep is a `TransactWriteItems` of two updates. It has no IAM action of its own: IAM checks the `UpdateItem` inside it ([DynamoDB actions](https://docs.aws.amazon.com/service-authorization/latest/reference/list_amazondynamodb.html), [IAM with transactions](https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/transaction-apis-iam.html)).
  - An `UpdateItem` creates an item that is missing, so the engine never needs `PutItem`.
  - A node that has never read the table opens no connections, so without these permissions a node starts but cannot serve. It warns, naming the table.
- **The quota permission:** `servicequotas:GetServiceQuota` on `arn:aws:servicequotas:*:*:dsql/L-AA07A0EE`. Without it, the ledger uses DSQL's published 10,000 and warns, naming the permission.
- **Open files.** A hard open-file limit of at least 65,536, so a node can hold its fair share with room for everything else: `ulimit -Hn`, `LimitNOFILE=` in a systemd unit, or the container's `nofile` ulimit. The engine raises its own soft limit to the hard limit.
- **Memory.** Enough memory for the process's work and its connections, as a cgroup `memory.max` or the host's own. The engine measures what a connection costs and holds no more than fits in what it is given, keeping as much again free as everything else uses. Once everything else uses more than half, the node goes on with 50 connections, so give it twice what everything else needs, and room for the connections besides.

Neither host limit is required: a node whose limits allow less than its fair share holds what they allow and says so, naming the limit to raise.

## Startup

A node starts serving once it holds its starting connections, one per operation class, or after the 30-second warmup with the connections it holds, warning how many it has; the refiller keeps filling to its fair share. A node asks at the `Needed` priority until it holds a connection for every class, so each node of a fleet started at once does so within a few seconds. A fleet started at once shares one pace: the burst opens at 10 connections and doubles each second up to 900, and the fleet then opens 90 a second, so it fills its 9,000 connections in under two minutes.

Before `tokeirad` serves, it checks the schema, and that is the first step for which it can't do without a connection. A node that has none after its warmup waits up to 80 seconds more, as long as a node that runs alone goes on trying for its claim in the next step. Its log says `waiting for a DSQL connection to check the schema`. So a process that is started again right after a kill usually gets through its start, although the ledger counts the killed one's connections until its entry has lapsed. A node that can't connect at all exits with an error about 110 seconds after it began to try, and stopping it ends the wait at once. It answers no calls meanwhile. The other nodes of a fleet do, and so does the process that a successor waits for. If a node runs alone, nothing answers until it has its connection, or a later start has one.

An embedded engine waits as long as its host's `startup_timeout_ms` lets it.

## Embedded Coordination

A single-owner embedded engine has no peer processes to coordinate with, so it
constructs no DynamoDB resources. `DsqlStore::connect_embedded` keeps the same
connection ledger in memory (`crates/tokeira-storage/src/dsql/ledger/`), with the
same pacing, refusals, pause and probe, and its own read of the cluster's quota, over
the same reservoir. Its fair share is the whole fleet ceiling, within its process's
own limits. The `limits` settings that once fixed an embedded connection count and
creation rate are accepted and ignored with a warning.

This applies to both embedded modes that use DSQL, managed and adopted. The
embedded engine is the sole owner of its cluster's connections, so a ledger in
its own memory is the whole coordination problem.

## Lifetime Rules

The reservoir uses internal constants:

- starting connections: 5, one per operation class
- in-flight connection creations: the learned burst, 900 at level 0
- lifetime: 50 minutes, after which the rotator has replaced a connection
- guard window: 45 seconds
- scan interval: 1 second
- warmup timeout: 30 seconds
- checkout wait: 1 second
- checkout ping, for a connection idle at least: 1 second
- idle check interval: 5 minutes
- ping timeout: 1 second
- settle timeout: 5 seconds
- connect timeout: 30 seconds

The safety invariant is:

```text
hand-out age + guard_window + 5 minutes ≤ 60 minutes
```

DSQL closes a connection after 60 minutes, and a transaction may run for 5. A connection is handed out only while its age plus the guard window stays within 55 minutes, at most 54 minutes 15 seconds, so a transaction begun on it at the last moment still ends before DSQL closes it. The rotator renews each connection about 50 minutes after it opened; the scanner retires any connection that reaches the hand-out age, whether or not its replacement was admitted. The token does not bound the lifetime, because DSQL checks it only when the connection opens. Long lifetimes keep the fleet's replacement rate low: a fleet holding 9,000 connections replaces 3 a second, out of the ledger's 90.

## Schema Commands

Schema setup/status commands do not use the reservoir. They create one raw admin `PgConnection` through `ConnectionFactory` and pass it to the migration runner. This keeps schema operations simple and avoids warming a runtime reservoir for one-off CLI work.

## Metrics

Connection metrics use existing `tokeira_dsql_pool_*` names where a signal already existed. Important signals include:

- `tokeira_dsql_pool_connections_total`
- `tokeira_dsql_pool_checkout_duration_seconds`
- `tokeira_dsql_pool_empty_reservoir_total`
- `tokeira_dsql_pool_connections_created_total`
- `tokeira_dsql_pool_connections_retired_total`, by `reason` = `expired` (replaced by rotation), `guard_window` (reached the hand-out age), `broken`, `budget_cap` (above the node's limit, or trimmed to keep a place for rotation), `dead_idle`, `unsettled` or `shutdown`
- `tokeira_dsql_pool_connections_returned_total`
- `tokeira_dsql_reservoir_live_connections`
- `tokeira_dsql_pool_class_in_use` and `tokeira_dsql_pool_class_waiters`, by `class`. A class has waiters only while every connection the node holds is in use, and the shipped alert `DsqlClassBudgetSaturation` fires when a class has had some at every observation for five minutes
- `tokeira_dsql_pool_class_budget_total`, by `class`: the connections the class may use, which is every connection the node holds, so it reads the same for each class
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
- `tokeira_dsql_node_connection_fair_share` and `tokeira_dsql_node_connection_allocation`
- `tokeira_dsql_node_connections_held`, by `limited_by` = `open_files`, `memory` or `none`; only the series naming what holds the node now reads above zero
- `tokeira_dsql_node_connections_in_use`

These metrics are emitted unconditionally through the `metrics` crate. Operators should read empty-reservoir rate as storage backpressure, a node's held connections below its fair share as a host whose limits hold it back, with `limited_by` naming the limit, the unreachable gauge as a node that cannot reach the ledger's table, refusals as a fleet at the cluster's connection rate or limit, and a learned rate or a fleet ceiling below its start as a cluster whose quotas other clients share.

What a connection is used for is counted in round trips. `tokeira_dsql_operation_round_trips` records, for each DSQL operation, the statements it sent plus the BEGIN of each transaction, one sample per transaction it ended, labelled by operation, by the command or request that caused it, and by whether the transaction committed or rolled back. The process's tracing subscriber counts them from SQLx's statement events, whatever the log filter (`tokeira_observability::statement_accounting`). `tokeira_dsql_unattributed_statements_total` counts statements sent outside every operation and should stay at zero. A commit's latency is mostly its round trips, so a rise in a commit's samples is a rise in its latency, and `rolled_back` samples are round trips spent on attempts that lost.

## Shutdown

`tokeirad` stops its parts one after another, so that each still has what it needs:

1. It takes no more connections from clients, and a node with a controller begins to give up its shards.
2. The calls that only wait, such as a worker's poll, are answered at once. The others get five seconds. In the same time the node gives up its schedules and batch operations. A call that is still open then goes on while the node does the next two steps, and is dropped after them.
3. A node with a controller waits until it has given up its shards, at most as long as a lease lasts, which is 30 seconds.
4. A node without one gives back the shard leases that haven't expired, in what is left of the five seconds. Then it releases its owner claim, over one of its connections, so that the next node can start at once. A statement that the store is still working on gets 30 seconds first, because it could otherwise commit under the next owner. A store that doesn't answer the release is asked again for up to 40 seconds.
5. The rest of the background work is cancelled, and the server ends within a second.
6. The node shuts its connections down. Every operation still waiting for one ends, and new ones are refused. Idle connections close at once, and one in use closes when its operation ends. The node doesn't wait for those. It leaves the ledger at once, so that the fleet can use its allocation, and the tenth of the cluster's limit that the ledger never gives out covers what is still open.

The last step also runs when the server ended by itself, when the node lost its claim, when a start is refused or fails, and when a node is stopped while it still starts, also one that waits for another node's claim. It gives the ledger's table five seconds, and asks again when another node's write gets in the way. If the table doesn't answer in that time or refuses, or the process is killed, the node's entry stays until it lapses, `max(30 s, 3 refreshes)` after its last renewal, and the next node to read it releases its allocation to the fleet. Unless the process was killed, the node logs a warning that its entry stays. A node that is stopped while it still connects waits five seconds for the table, and if no answer comes, it warns that it may have left an entry.

Idle workers don't hold up a stop, and one whose store answers takes at most a few seconds more than its longest open call or the slowest attempt of a batch operation. It waits five seconds at most for both together. A store that has stopped answering can hold up each step for as long as it says above: about 40 seconds in all for a node with a controller, and about 80 for one without. The latter can need about 90, because it first ends a renewal of its owner claim that is under way when the stop comes, which can take ten seconds. ECS and Kubernetes kill a process 30 seconds after they tell it to stop, unless they are told otherwise. Set `stopTimeout` in the ECS task definition, or `terminationGracePeriodSeconds` in the Kubernetes pod, to at least 100 seconds.

Embedding code shuts connections down through `DsqlConnectionDirector::shutdown` or `DsqlStore::shutdown`. An embedded engine's director first waits, up to its deadline, for the connections in use to come back. Dropping a reservoir closes its idle connections and aborts its background tasks, and leaves the entry to lapse.
