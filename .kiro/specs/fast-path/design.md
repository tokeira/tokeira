# Design Document: Fast path for short-lived workflows

## Overview

The fast path runs the workflows of the namespaces that opt in. It keeps running workflows in memory and makes every
change durable with an append to one of four logs on DSQL. The prototype in `spikes/tokeira-fastpath` proves that part.
This design makes it a crate that every Tokeira server carries, and adds what the prototype lacks: finished workflows
leave memory, the log is trimmed, a start takes a fixed time, and what isn't served is refused clearly.

The design in six sentences:

1. **The log is the truth, and the tables hold copies of runs that have left it.** A stored run is a copy of a run as of
   one of its changes. Once a run has a copy that is new enough, the log no longer needs that run's changes and can be
   trimmed.
2. **One statement does everything.** An append carries new changes, stored runs, trimming and deletions in one DSQL
   statement, so they become durable together or not at all.
3. **One check protects everything.** That statement writes only if the log still names this server as its owner and the
   segment number is free.
4. **A run key says which path its run is on.** The router reads one bit pattern and never has to ask memory or the
   store.
5. **A start reads only the tails.** Runs that aren't in a tail are loaded when somebody asks for them, and otherwise in
   the background.
6. **Nothing runs on a clock.** Work starts because a call arrived, a deadline fell due, a tail grew or a deletion is
   due.

Sources. The wire shape comes from `proto/upstream/` (API v1.63.5). The behaviour comes from Temporal server v1.32.0,
cited where it decides something. The workflow semantics come from `tokeira-kernel`, which this design doesn't change.

## Dependencies and Non-Goals

### Owning relationships

- [durable-deadlines-immediate-serving](../durable-deadlines-immediate-serving/requirements.md) owns the server's claim
  on the store. This design reads from it how long the last confirmed claim lasts.
- [load-driven-admission](../load-driven-admission/requirements.md) owns the start limit and its error. This design asks
  it before each client start and gives it the fast path's measurements.
- [run-growth-limits](../run-growth-limits/bugfix.md) owns the growth limits. This design applies the same limits with
  the same code.
- [online-upgrades](../online-upgrades/requirements.md) owns migrations. This design adds tables only.
- [quiet-scanners](../quiet-scanners/requirements.md) owns the idle cost of the normal engine.
- The normal engine owns standalone activities, Nexus endpoints and Nexus tasks, batch operations, workers' heartbeats,
  namespaces and search attributes, in a fast-path namespace too.

### Non-goals

- More than one server on one store.
- Moving a run between the two paths, or a namespace after its registration.
- Reading data written by the prototype. No release ever carried it.
- Any change to `tokeira-kernel` or `tokeira-chasm`.

## Architecture

### Where a call goes

The edge talks to one runtime interface, as today. The router implements it. It sends each call to the fast path or to
the normal engine by what the call names:

| The call names | The router decides by |
|---|---|
| A namespace and a workflow ID | The namespace's mark |
| A run key (every task token, every call after a run was resolved) | The run key itself |
| A task queue | The queue's namespace |

```mermaid
flowchart LR
    Client --> Edge --> Router
    Router -->|other namespaces| Normal[Normal engine]
    Router -->|fast-path namespaces| Fast[Fast path]
    Fast --> Residents[(Runs in memory)]
    Fast --> Writer[Writer, one for each log]
    Keeper[Keeper] --> Writer
    Writer -->|one statement for each batch| Tables[(Segments, stored runs, last runs)]
    Fast -.->|a run or ID that isn't in memory| Tables
    Writer --> Residents
    Residents --> Matching[Matching in memory]
    Residents --> Vis[Visibility writer]
    Vis --> VisTables[(Visibility tables)]
```

### The path of a change

1. The fast path takes the run's lock, computes the change with the kernel, and hands it to the writer of the run's log.
2. The writer has one append in flight. When that one is durable and applied it takes everything that is waiting, up to
   8 MiB, as the next batch. It never waits for company.
3. When the batch is durable, its changes are applied to memory in log order. Only then are callers answered, tasks
   handed out, timers set and other services called.

The prototype goes this way too, with one difference: it sends the next append while it still applies the last one. The
fast path doesn't. What an append does to stored rows is decided from memory when it is put together, and memory has to
be exactly what the log is at that moment (see The writer). The price is an estimate. The prototype compared both ways
once, on one log with 16 cores and 6,000 workflows a second: the durable step took 42.0 ms without the overlap and 34.9
ms with it. For four logs that comes to an estimated 0.6 to 0.9 ms of a step of 17.5 ms at 6,000 a second, and to 2 to 3
ms of 21.8 ms at 12,000. Nobody has measured four logs without the overlap. All other figures that were measured on the
prototype include it.

### The path of a finished run

1. The run closes. The change that closes it is in the log like any other, and carries the time at which the run must be
   deleted.
2. The fast path carries out what the run owes: its next run, its parent, its children, its callbacks, its visibility
   record.
3. When the log's tail passes its bound, the *keeper* stores the oldest runs. Each goes into an append as a row,
   together with a record in the log that says so.
4. The append that stores the last run of the oldest segments also deletes those segments.
5. The stored run stays in memory as a cache entry until its space is needed.
6. When its retention has passed, an append deletes its rows.

### Start

```mermaid
sequenceDiagram
    participant S as Server
    participant D as DSQL
    S->>D: Read the four log rows
    Note over S: Unknown version or number of logs, or a row that can't be read: change nothing, don't serve
    Note over S: No longer holds the claim of the node: begin again once it does
    S->>D: Make itself the owner of each log, in place of the one that it read
    Note over S: Another owner is there: begin again
    S->>D: Read each log's tail until nothing more is there
    Note over S: Rebuild the runs of the tails
    S->>D: Write a claim segment to each log, at the number after the last one read
    Note over S: That number is taken: read on from it, and claim again after that
    Note over S: No longer holds the claim of the node: begin again once it does
    Note over S: Serve
    S->>D: Load runs that were cut by the tail's start
    S->>D: Load the other running workflows, earliest due first
```

Everything above "Serve" depends on the size of the tails only, and those have a bound. The four logs are read side by
side. A page that takes more than five seconds is asked for again at half the size, down to a single segment. That one
may take twice as long each time, up to a minute. So a start also ends over a slow connection.

A server takes a log over only from the owner that it read. If it finds another one there, it reads the log rows again
and starts over, as long as it still holds the claim of the node. It looks at that claim after each read of the rows and
before it uses them. Then no owner that it read can have come after it, however long it sleeps at any step.

**Where the reading ends.** Only the server's own claim ends it. DSQL writes the claim only while the log names this
server, so nobody else has written or trimmed before it, and what the server has read up to there is the whole log. A
page never says that by itself. While the server slept, another one could have taken the log over and trimmed it, and a
page would then hold only what that one left. So every segment has to follow the one before it without a gap. If one is
missing, the log rows say why: the log has another owner, and the server starts over, or it is damaged, and the fast
path stops with the log and the number.

The server looks at the claim of the node before each page as well. Otherwise it could go on reading for ever behind
another server that is busy writing. It looks a last time when all four logs are read, right before it serves.

What will never work isn't tried again. If a segment has a form that this release doesn't know, the fast path stops with
the log, the segment's number and what was found there. It also stops if the row of a log has an unknown form or has a
number that no release writes there, and then it has changed nothing. A claim says the version and the number of logs of
the server that wrote it. If the start doesn't know one of the two, it stops with `UnknownFormat`, as it does for the
row. By then it has taken the logs over, but it has served nothing.

A claim that DSQL refuses is another matter. There is nothing in it that DSQL could dislike, so the store itself is
broken, and once it is repaired the same claim works. The start begins again after growing pauses and says why each
time, and nobody has to restart the server after the repair.

An owner's UUID stands for one period of ownership. Each start makes a new one, also a later start of the same process,
and uses it again only to repeat its own takeovers, claims and appends. If a UUID came back, a takeover that arrives
late could still take the log, because the log would name the very owner that it was to replace.

### The three conditions of the fence

Trimming makes the prototype's fence too weak. The prototype relies on a segment number being taken. If a server sleeps
for an hour, is replaced, and the new owner then trims, the number is free again, and the sleeper's append would
succeed. The owner itself can do the same harm. It gives up on an attempt that has no answer, sends the append again,
and later trims the log and deletes the runs. DSQL may run the first attempt only then, with a snapshot of that moment,
and it would bring the deleted runs back.

So an append checks three things in one statement:

- **The log row names this owner.** This stops a server that was replaced before the statement began, however long ago.
- **The segment number is free.** This stops one that was replaced while the statement ran. The new owner writes a claim
  segment at the very number that the previous owner would use next, and DSQL refuses the later of two transactions that
  write the same key.
- **The log doesn't begin after this number.** This stops an attempt that arrives after its number was written and
  trimmed.

Taking over is two transactions, and the server reads the log between them. The first names the new owner in the log
row. From then on the previous owner can't begin an append. The second writes the claim right after the last segment
that the server has read. At most the one append that was already under way can take that number first. Then the server
reads that too, and the claim goes after it. In one transaction the claim could lose its number again and again to a
busy owner.

Each of the two can arrive late as well. The first changes the owner only if the log still names the one that is being
replaced, so it can't take a log back from a later server. The second is written at a number that the caller gives,
under the conditions of an append. If the number is taken, or the outcome isn't known, the server reads on from there
and applies what it finds. Its own claim there means that it is done. Otherwise it tries the number after the last one,
which is the same number again if nothing was there. So a late attempt meets its own number, and a missing segment can't
be covered up by the claim.

None of the conditions is enough alone. Together they cover stored runs, last-run rows, trimming and deletion as well,
because all of them are part of that statement. The first two were tried on DSQL: with another owner in the log row the
statement wrote nothing, and a server that was replaced after it had read the log row was refused at its commit. That
check adds 0.0009 DPU and about 0.3 ms to an append. The third reads the same row and nothing more. The new owner serves
only when it has taken all four logs, so a check of one log row is enough where a write concerns no log, as in the
visibility tables.

### Availability

| Event | What the design does | What stops answering |
|---|---|---|
| First fast-path namespace registered | The registration is answered when the namespace's record is durable. The logs open after that, and calls for the namespace wait for it. | Nothing else. The new namespace answers in under a second. |
| Storing and trimming | Rides on appends, in small portions | Nothing |
| Restart or upgrade | Takes over, reads the tails, serves | Fast-path namespaces, for at most 5 seconds after the process holds its claim. Doesn't grow with data. Only while DSQL refuses the rows of a run does it take longer, by reading the whole of that run (see The keeper). |
| Storing can't keep up with the changes | A tail over one and a half times its bound slows its log down to what its copies cover | Nothing. Changes of that log wait longer, and new workflows are refused with an error that says why. |
| A change over 8 MiB | Its log takes nothing else until its last part is durable | Changes of that log, for as long as two large appends take. The other three logs go on. |
| DSQL refuses the rows of a run | The whole run goes into its log, which takes nothing else meanwhile | Changes of that log, for up to eight large appends, about 0.8 seconds, each time the run is written. The other three logs go on. |
| A connection too slow for a large append | It goes in smaller pieces, and what can't get smaller gets up to a minute for each attempt | Changes of that log that aren't in it are refused after 5 seconds, until the first piece is through. The other three logs go on. |
| DSQL not answering | New changes are refused after 5 seconds. Answers from memory end when the claim runs out. | Fast-path namespaces, as long as the outage. A log can take up to a minute more, if an attempt that can't get smaller is on a connection that is gone. No restart is needed. |
| Much less memory than before | Loads running workflows only when a call names them or they fall due | Workflows for which no memory is left, until others finish |
| Stored run that can't be read | The run is set aside | Calls for that workflow |

## Components and Interfaces

### Where the pieces live

| Piece | Place |
|---|---|
| Router, runs in memory, writer, keeper, loader, deletion, matching, updates, visibility writer, metrics | New crate `crates/tokeira-fastpath`, from `spikes/tokeira-fastpath` |
| Tables, statements, and the same store in memory | `crates/tokeira-storage`: `src/fast_path.rs`, `src/dsql/fast_path.rs`, `migrations/` |
| The mark in a run key | `crates/tokeira-types` |
| Mark at registration, refusal under a controller | `crates/tokeira-edge` |
| Opening, order of stopping, how long the claim lasts | `crates/tokeira-engine` |
| Close and next run in one step | `crates/tokeira-runtime/src/chasm/engine.rs`, `crates/tokeira-storage/src/chasm.rs` |
| Shared rules made public for the new crate: task order, rate limits, circuit breaker, growth limits | `crates/tokeira-runtime` |

The crate is always built. The prototype's cargo feature and its environment variables go, and so does the prototype
itself. `tokeira-engine` depends on the new crate, so the crate joins those that a release publishes. No third-party
dependency is added; `rustix`, which `tokeira-storage` already uses, gets one more feature, `time`. `tokeira-fastpath`
holds no SQL, and `tokeira-storage` knows nothing about workflows on the fast path beyond rows and bytes.

### The mark in a run key (`tokeira-types`)

A run key is a UUID that `dsql_spread_uuid` derives, and its version digit is always 8. A run on the fast path gets the
digit 15 instead. No run key of the normal engine has it.

```rust
impl RunKey {
    /// The key of the same run on the fast path.
    pub fn on_fast_path(self) -> Self;
    /// Whether the run is on the fast path. Holds for a run that isn't loaded, that is
    /// gone, or that belongs to a server that doesn't serve the fast path.
    pub fn is_on_fast_path(self) -> bool;
}
```

The router marks the key of a start when the namespace is a fast-path one, and the fast path marks every key it derives
itself: children, next runs, targets of signals and cancels. That includes the keys that `tokeira-runtime`'s builders of
next runs return (`successor.rs`, `workflow_task.rs`). The prototype asks its memory instead (`owns_run` in `route.rs`).
That gives a wrong answer for a run that isn't loaded, and then a worker's result would be looked for on the normal
engine and lost.

### Opting in (`tokeira-edge`, `tokeira-storage`)

- `RegisterNamespace` reads `data["tokeira.fast_path"]`. `true` sets `StoredNamespace::fast_path`, in the write that
  registers the namespace. Any other value is refused.
- `UpdateNamespace` compares the key with the stored data before it merges.
- The flag is a new field of the namespace's record, separate from the data. An older release accepts any key in the
  data, so the key alone doesn't prove that the fast path was chosen. A namespace with the key and without the flag
  stays on the normal engine, and the server says so once at start.
- The record of a fast-path namespace has version 3. All others keep version 2. A release without the fast path fails to
  read version 3 and so doesn't start on such a store. That is wanted: it would otherwise run the namespace's workflows
  on the normal engine, beside those on the fast path.
- The server learns at start whether it needs the fast path from the listing of namespaces that it reads anyway. Without
  a flagged namespace it reads none of the new tables and starts no task.
- Under a controller, registration with the key is refused. Calls for a flagged namespace that is already there are
  refused too.

### Serving state (`tokeira-fastpath/src/serving.rs`)

```rust
pub enum Serving {
    /// No fast-path namespace so far.
    Closed,
    /// Taking over and reading the tails. Calls wait, at most 5 seconds.
    Opening,
    Serving,
    /// Ended for good in this process, with the reason that calls and the log output give.
    Stopped(StopReason),
}

pub enum StopReason {
    Replaced { log: u8, by: Option<Uuid> },
    UnknownFormat { … },
    /// The row of a log can't be read, for the reason given.
    UnreadableRow(String),
    Diverged { … },
    ShuttingDown,
}
```

`FastPath::open` is called at start and by the first registration. A failed attempt to open, such as DSQL not answering,
is repeated with growing pauses and leaves the state at `Opening`.

### The claim's remaining time (`tokeira-engine/src/node_claim.rs`)

```rust
/// Until when nobody else can hold the store.
pub struct ConfirmedClaim { /* an atomic instant */ }

impl ConfirmedClaim {
    /// Called when a renewal succeeds, with the moment before it was sent.
    fn confirmed(&self, sent_at: BootInstant, lease: Duration);
    pub fn holds(&self) -> bool;
}
```

- The claim's end is measured on DSQL's clock from a moment after `sent_at`. So nobody else can take the store before
  `sent_at + lease`. The margin is a tenth of the lease, for clocks that run at different speeds.
- The clock counts the time a machine sleeps (`CLOCK_BOOTTIME` on Linux). The usual monotonic clock stands still while a
  machine sleeps, and such a server would wake up believing that its claim still holds. `rustix` reads it. If the host
  of a virtual machine stops it without its kernel noticing, no clock inside shows that. Appends stay safe even then,
  because DSQL checks the owner. An answer from memory in the first moment after such a stop could be old.
- Every answer that rests on memory alone is formed first and then checked with `holds()`, right before it leaves. If
  the claim has run out, the answer is dropped and the call gets `UNAVAILABLE`. An answer to a change needs no check,
  because its append proved the ownership.
- A task that reaches a worker without an append, such as a query or a speculative workflow task, passes the same check.
- So does a call to somebody outside, over Nexus or to a callback's address. Before it goes out, names are looked up,
  and that can take seconds. After that memory says whether the run still waits for this attempt, and then comes the
  check, as the last thing before the call. If either says no, nothing goes out, and the work comes back after its
  pause. The claim can still run out while the call is on its way. Then the next owner makes the same call again. The
  start of a Nexus operation comes with the same request ID, and a cancellation names its operation
  (`components/nexusoperations/executors.go:253-265`, `common/nexus/nexusrpc/handle.go:24-34 @ v1.32.0`). A callback has
  nothing by which its receiver could know the repeat, as in v1.32.0 (`common/nexus/nexusrpc/completion.go:91-109`).
- With today's claim of 60 seconds, answers from memory end 54 seconds after the last renewal that worked. With a claim
  of 6 seconds they end after 5.4.

On shutdown the fast path refuses new calls first, waits for the append in flight, answers everybody who waits, and
stops. Only then does the server give up its claim. One task has the start and the writers. So a shutdown can be asked
for more than once, or be given up halfway, and each call still ends only when the last writer has.

### The store (`tokeira-storage/src/fast_path.rs`)

```rust
#[async_trait]
pub trait FastPathStore: Send + Sync + Debug {
    /// The rows of all logs. Empty for a store that has none yet.
    async fn logs(&self) -> Result<Vec<LogRow>>;
    /// Make `owner` the owner of `log` if the log still names `previous`, or doesn't exist if that is `None`, and
    /// if its format isn't newer than this release's. Gives the row as it then is, whose owner says who has the
    /// log. A previous owner can begin no append after this. Each start has an `owner` of its own.
    async fn take_over(&self, log: u8, owner: Uuid, previous: Option<Uuid>) -> Result<LogRow>;
    /// Write the claim segment at `number`, under the conditions of an append. The caller has read everything
    /// before it.
    async fn claim(&self, log: u8, owner: Uuid, number: u64, claim: &[u8]) -> Result<(), AppendError>;
    /// A page of the segments from `from` on, of about `bytes`. Like every page it has at least one row unless
    /// nothing is left, and may end early.
    async fn segments(&self, log: u8, from: u64, bytes: usize) -> Result<Vec<Segment>>;
    async fn append(&self, append: Append<'_>) -> Result<(), AppendError>;

    /// What the last run of each workflow ID was, in the order asked.
    async fn last_runs(&self, ids: &[IdHash]) -> Result<Vec<Option<LastRunRow>>>;
    async fn run(&self, run: RunKey) -> Result<Option<StoredRunRow>>;
    async fn active_runs(&self, log: u8, after: Option<ActiveCursor>, limit: usize) -> Result<Vec<StoredRunRow>>;
    async fn runs_to_delete(&self, log: u8, until: OffsetDateTime, limit: usize) -> Result<Vec<FinishedRow>>;
    async fn runs_of(&self, namespace: NamespaceId, limit: usize) -> Result<Vec<FinishedRow>>;
    async fn next_deletion(&self) -> Result<Option<OffsetDateTime>>;
}

/// Everything one append makes durable, or none of it.
pub struct Append<'a> {
    pub log: u8,
    pub owner: Uuid,
    pub first: u64,
    pub segments: &'a [Segment],
    pub stored: &'a [StoreRun],
    pub parts: &'a [RunPart],
    pub deleted: &'a [DeleteRun],
    /// Delete the segments from where the log began until now up to where it begins next, at most 1,000, and record
    /// what it now starts with.
    pub trim: Option<Trim>,
}

pub enum AppendError {
    /// The log names another owner. Or it has moved past this attempt, which only one that nobody waits for can meet.
    NotOwner,
    /// The segment number is written already, perhaps by an earlier attempt of this server.
    Taken,
    /// A stored run, a part or a last-run row that was taken for new exists already.
    RowExists,
    /// DSQL won't take these bytes, whoever sends them and whenever.
    Refused(String),
    /// It may or may not have become durable.
    Unknown(String),
}
```

There are two implementations, on DSQL and in memory. A server with its store in memory uses the second one with the
same writer, keeper and loader. The tests use it too.

On DSQL an append is one statement. It has as many parts as there is something to do. With nothing but changes it has
two:

```sql
WITH own AS (SELECT 1 FROM fast_path_log WHERE log = $1 AND owner = $2 AND first_segment <= $3)
INSERT INTO fast_path_segment (log, segment, begins, body)
SELECT $1, s.segment, s.begins, s.body
FROM (VALUES ($4::bigint, $5::smallint, $6::bytea)) AS s(segment, begins, body)
WHERE EXISTS (SELECT 1 FROM own)
```

Stored runs, last-run rows, deletions, the trimmed range and the log row's update are further parts of the `WITH`. A
statement that inserted no segment, although none was in the way, means `NotOwner`. How the parts are written decides
how long an append takes, because DSQL otherwise fetches each row by itself. These rules come from measurements on DSQL,
and a test keeps them:

- **New rows are plain inserts.** The writer knows whether a workflow ID has a row already, so it never uses `ON
  CONFLICT`, which takes about 0.4 ms for each row.
- **Rows are updated and deleted by an array of keys, and the owner check is inside the array.** `run_key = ANY((SELECT
  $7::uuid[] FROM own)::uuid[])` finds nothing for a server that isn't the owner. The cast behind the parentheses makes
  the query a single value, so that `ANY` looks into the array. 55 rows take 3 to 4 ms together. With a separate
  `EXISTS (SELECT 1 FROM own)`, or with `RETURNING`, a delete takes 14 to 16 ms.
- **A deletion takes a last-run row only if the row names the run that the writer says.** `id_hash = ANY((SELECT
  $10::uuid[] FROM own)::uuid[]) AND run_key = ANY($11::uuid[])` needs no join, because a run key belongs to one
  workflow ID only. The look-up still goes by the key, and a wrong guess of the writer deletes no other run's row.
- **Segments are trimmed by range**, `segment >= $8 AND segment < (SELECT $9::bigint FROM own)`. 100 small ones take
  4 ms.
- **Look-ups go by an array of keys too.** 100 workflow IDs take 1.3 ms.
- **An append touches at most 2,500 rows**, those it deletes included. DSQL allows 3,000 in a transaction, and a refusal
  would come back each time.
- **An append names each row once.** PostgreSQL applies only one change if two parts of a statement touch the same row.
  So the writer merges what an append has for one run or one workflow ID: a deletion beats a copy, and of a chain only
  the newest run writes the last-run row. Several deletions may name the same last-run row, because all of them stand in
  one array.
- **A unique violation is told apart by its constraint.** On the segments' key it means `Taken`. PostgreSQL doesn't
  promise which violation it reports first, so on any other the store looks whether the first segment is there. If it
  is, the answer is `Taken` too, and otherwise `RowExists`. If that look fails, it is `Unknown`.

55 stored runs add about 2 ms to the statement if their workflow IDs are new. They add about 9 ms if every ID was used
before and every run had been stored while it ran. Both are without what sending and committing the bytes adds. The
store in memory fails on an update or deletion that finds no row, and on an insert that finds one. On DSQL the first
would go unnoticed, so the property tests are where a wrong guess of the writer shows.

Connections come from the server's one pool: appends as `DbClass::Commit`, lookups as `Read`, everything else as
`Maintenance`.

### Records of the log (`tokeira-fastpath/src/record.rs`)

A log is a sequence of frames, each a length and a record. A frame may run on into the next segment and into the next
append. Each segment's row says how its body begins: with a new frame, with the rest of the frame before, or as a claim.
A reader never has to guess from the bytes, which a workflow's payload could imitate.

| Record | Holds | New |
|---|---|---|
| `Claim` | Owner, format version, number of logs | Extended |
| `Change` | The run, its new version, and what each of its nodes became, as the part it shares with the node before and the new bytes. If the run ends with it, also how many bytes of data the whole run had before | |
| `Create` | The same for a run's first change, and which run the last-run row of its workflow ID names, if there is one | Extended |
| `CloseAndStart` | A `Change` that closes a run and the `Create` of the next one | Yes |
| `StoredPart` | The run, a version, and which parts of its copy this append carries | Yes |
| `Stored` | The run, the version of the copy, the table it is in, the version of each of its parts, whether its last-run row was written, and whether its visibility record is still owed | Yes |
| `Whole` | A run's whole state, in place of a row that DSQL refused, and what the store has of it: its copy, the parts that no copy names, and the run that the last-run row names if this is the last run of its ID | Yes |
| `Deleted` | The run's key, so that the log keeps nothing of the workflow. If the run still ran, also how many bytes of data it had. For a workflow, also the namespace whose visibility record of it still has to be removed | Changed |

`Stored` is what lets a start skip work. It tells from the log alone that a run has a copy and how new that is, without
a look into the tables.

A run is set aside if its copy can't be read. If the tail has changes of it, nobody can write a newer copy, and those
changes would hold the tail's start until somebody repairs the copy. So when the tail's start reaches them, they go to
the end of the log as they are, all in one record. The next free number of a record is kept for it.

The records also say what each append did to the other tables. So for every run of a tail, memory knows which rows the
store has of it, and which run the last-run row of its workflow ID names, before and after a restart alike. It isn't
enough to know that there is such a row. If run A is stored with the row, B follows and A is deleted together with the
row, then B's copy has to write a new one. An update would find nothing, DSQL wouldn't say so, and after a restart the
ID would look free.

A run that still ran when it was copied is the last one of its workflow ID, unless the tail says that another one came
after it. That is so if it ended in a `CloseAndStart`, or if its `Stored` record says that the last-run row wasn't
written: a copy can be taken while the run runs and be complete only after the next one has begun. The next one can be
deleted by the time that a start loads such a copy, and then nothing else says that there was one. The run still answers
to its run ID, and the workflow ID is free.

If an append has several records and more than one segment, it is one frame that holds the frames of its records. So
all of them count or none does. The writer can need several transactions for such an append (see The writer), and the
rows of the other tables come with the last. If the server ended before that, a `Stored` or `Deleted` record in an
earlier one would speak of rows that aren't there.

A record names its execution. That is a workflow run or a run's callback deliveries, which are an execution of their own
(`callback.rs`). Both are stored, loaded and deleted alike, and "run" below means either.

### The writer (`tokeira-fastpath/src/writer.rs`)

The writer keeps the prototype's rules: one append in flight for each log, changes applied in log order, nobody answered
before. It gains the following.

- **What an append does to stored rows is decided when it is put together**, from what memory has then. Only the writer
  brings changes into memory, and it applies one append before it puts the next one together. So at that moment memory
  is exactly what the log says, and at no other. Whoever queues a change has looked earlier, and an append may have
  stored or deleted something since.
  - *Copies* aren't queued. The writer asks the keeper for them, and finds out by itself which rows are new, which older
    parts go, and whether the run is the last of its workflow ID and so writes the last-run row.
  - *A deletion* names the run. If memory has all of it, what goes with it comes from there. If the run is cut or
    memory doesn't know it, the run is stored and nobody copies it again before it is loaded. Only the store knows its
    copy and its workflow ID then, so the caller reads them first, and that counts. A deletion that has only the key of
    such a run is refused, and nothing goes. Otherwise its rows would stay for ever.
  - *What `Create` says of the last-run row* is made right if a copy of the run before has written the row since.
- **Changes over 8 MiB.** A frame that doesn't fit goes on in the next append. Until its last byte is durable nothing of
  it is applied, and nothing else goes into that log. If the server dies in between, the next owner's claim follows the
  cut frame. A reader that meets a segment marked as a claim, or as a new frame, drops the frame that it cuts off. The
  growth limits allow a change of about 12 MiB, so this takes two appends. The `Whole` record of a run of 58 MiB takes
  eight.
- **Failures.** After `Unknown` or `Taken` the writer reads the log at the append's first number, and asks until the log
  answers. The same bytes there mean that the append is durable. Other bytes mean that the server was replaced. Only if
  nothing is there does it send the append again. Before each further call it pauses, 50 ms at first and then twice as
  long each time, up to 5 seconds. Each failure is logged with the error and counted. An attempt that has no answer
  after 5 seconds counts as `Unknown`. It may still arrive later, and either has the right bytes or finds its number
  taken. A segment there that this release can't read isn't this server's, so it means that the server was replaced.
- **A connection that is too slow.** 8 MiB in 5 seconds need about 13 Mbit/s. On less, the same append would fail again
  and again. So after 5 seconds without an answer the writer sends the first half of the segments, down to a single one,
  and the others after them. The segments stay as they were cut, with the same numbers. If an older attempt with all of
  them arrives after all, its bytes are the right ones. The rows of the other tables go with the last piece. When an
  append takes less than a quarter of that time, and has at least half of what it may have, twice as much goes from then
  on. The rows can't be split in this way. So the keeper gets no more room than what got through before, but at least
  two values of 960 KiB.
- **An append that can't get smaller.** It has a single segment, or it has rows. If such an attempt takes too long, the
  next one may take twice as long, up to 60 seconds, and so may each reading of the log after it. Once the append is
  through, the limit is 5 seconds again. Nobody else waits for this: other changes of the log are refused after 5
  seconds as before. An append with rows has at most 8 MiB, and that gets through in a minute at 1.1 Mbit/s. Below that
  speed the log takes nothing until the line is faster, and its callers are refused after 5 seconds. A server with so
  little to its database couldn't run the fast path anyway. After a stop, an attempt that has taken 5 seconds already
  ends at once, so a shutdown takes no longer than with a fast connection.
- **Answers during a failure.** When a failure has lasted 5 seconds, new changes are answered `UNAVAILABLE` at once, and
  so are those that wait but aren't part of the append in doubt. Those in it wait for the outcome or for their caller's
  deadline. The first append that works ends this. A close that waits for a call to a run of such a log is answered in
  the same way. A worker's poll isn't: a task of such a log waits aside until the log is back, the poll goes on to the
  next task, and it comes back empty if there is none (`matching_engine.go:848-857 @ v1.32.0`). The task keeps its place
  in the queue.
- **Callers that are gone.** If nobody waits any more for a change that no append has had, it is dropped, together with
  the lock of its workflow ID. That happens when the writer next looks at its queue, not at the moment when the caller
  goes. So the callers that are there bound what waits. A change that the server makes by itself needs somebody who
  waits for it, or sends it again. Once an append has had a change, it is carried out or refused, and a caller that goes
  away changes nothing. That is so as well if the store refuses that append because of another change.
- **Content that DSQL refuses.** After `Refused` the writer sends the append without its copies. If that is refused too,
  it sends the changes one by one, also those whose callers have gone, and each keeps its lock until its turn is over.
  The one that is refused again gets an error and nothing of it is applied. All columns are numbers, times, UUIDs and
  bytes, so no text of a workflow can cause this. It is the safety net for a limit that nobody has thought of.
- **A row that exists already.** `RowExists` is the same to the writer as `Refused`: the append goes again without its
  copies, and the keeper hears of it. A workflow ID that was taken for new can't cause it. Whoever begins a run asks for
  the row of the ID first if memory doesn't know the ID, and the records of the log keep that right from then on. So the
  writer looks up no row, and no change waits for a look-up.
- **Being replaced.** `NotOwner`, or other bytes under this server's number, stops all four writers at once. If those
  bytes are a claim, they name the new owner. Otherwise the writer looks it up afterwards, when everybody is answered,
  and only the log output gets it. If the log row still names this server, the log output says that as a defect.

### Runs in memory (`tokeira-fastpath/src/residents.rs`)

One table for each log holds what is known about each run that memory knows.

```rust
struct Resident {
    key: ExecutionKey,
    version: u64,
    /// Its changes that no copy covers: from which segment on the log has to be kept for each,
    /// how many bytes it takes there, and how much of the root's data it has left as it was.
    uncovered: VecDeque<Uncovered>,
    /// The `Stored` record that says that its visibility record is owed: where, and its bytes.
    visibility_owed: Option<(u64, usize)>,
    /// Whether its visibility record is written. Only memory knows that.
    visibility_written: bool,
    /// The copy in the store: version, table, and the version of each part.
    copy: Option<StoredCopy>,
    /// Parts in the store that no copy names, by version and number.
    loose_parts: Vec<(u64, u16)>,
    /// The number after the tail's last segment when the store refused its rows. 0 if it hasn't.
    refused_at: u64,
    stage: Stage,
    bytes: usize,
    /// Each pin is a share of it. Dropping one needs no lock and can't count for a later run.
    pins: Arc<()>,
    /// Its last use, as a number that grows with each, while memory could do without it. Otherwise 0.
    used: u64,
    /// The deliveries of its callbacks, pinned, once somebody has looked for them. `Some(None)` if
    /// there are none.
    deliveries: Option<Option<Pinned>>,
}

enum Stage {
    Running,
    /// Finished, and something is still owed.
    Owing,
    /// Finished and owing nothing, but perhaps its visibility record.
    Settled,
    /// Created before the tail and changed in it, copy not loaded yet. Holds the raw changes.
    Cut { changes: Vec<Bytes> },
    /// Its copy can't be read. Holds the reason.
    Aside(Arc<str>),
}

/// The last run of a workflow ID.
struct LastRun {
    run: RunKey,
    /// The run that the ID's last-run row names, if there is one: this run once a copy of it
    /// is stored, and an earlier one until then.
    row: Option<RunKey>,
}
```

- **Dropping.** A run may leave memory when it is `Settled`, the log needs nothing of it, its copy is in the table of
  finished runs, and nobody has it pinned. If it is the last run of its workflow ID, the row of the ID has to say so as
  well. What memory knows of the ID goes with that run, so nobody may have the lock of the ID either. An earlier run
  leaves all the same, because an ID in use can have its lock taken all the time. Whoever needs an earlier run for more
  than one look pins it. Nobody can pin the first record of a callback delivery before it is there, so the deliveries of
  each workflow have a lock of their own. The least recently used go first, when the cache of settled runs passes its
  bound.
- **When runs are dropped.** Each append and each read of a run ends with a look at the cache, and nothing else does. A
  run that a call has pinned then stays, and goes after the next append or read of its log once the call is through. So
  only the calls that are under way can keep more in memory than the bound says. A poll of a run that has closed is
  answered at once, so clients that wait for old runs keep none there.
- **Timers go at the close.** The CHASM engine has an entry for each run that had a deadline. A run that has ended waits
  for nothing any more, so its entry goes when it closes, and not only when the run leaves memory. Somebody can have read
  the run just before that and set its timer just after. If the run had no deadline then, that makes no entry. If it had
  one, the entry goes when it is due.
- **Callback deliveries go after their workflow.** They are stored as a run of their own, but nobody asks for them
  except on behalf of their workflow. So no last-run row names them, and the workflow has them pinned while it is in
  memory itself. If a workflow is read back, the first who needs its callbacks looks for their deliveries. If these
  can't be read, he gets an error. To say that no attempt was made would be wrong.
- **Owing.** A finished run that owes something stays in memory, and counts with the running workflows towards their
  share. So a visibility store that falls behind leads to refused starts and not to full memory.
- **When nothing is owed any more.** The change that ends a run leaves a task for each thing that the run owes. Most
  workflows leave none, and then the run is settled at once. Otherwise it is settled when the last of these is carried
  out. That is in memory only. What says it to the next server is a copy of the same version in the table of finished
  runs. Without one, the next server carries everything out again. So no other run may take a debt for paid before the
  store has that copy, or the run is gone (see Starts, and what a start decides by). Once others have taken it for paid,
  there is no way back, so such a copy never leaves the table of finished runs again.
- **What a run counts.** A run takes much more memory than the bytes of its data, for its keys, its maps, its timers and
  its waiting tasks. So wherever memory is held against a bound, a run counts with a fixed amount beside its bytes. That
  is 6 KiB. Measured in a release build with 100,000 workflows, each with 0.6 to 2 KiB of data, one takes 4.7 KiB beside
  them if it waits for a timer, 5.4 KiB if it waits for a worker, and 5.6 KiB if it waits for an activity.
- **Looking up.** Every read of a run goes through one place. If the run isn't there, that place reads the store, once
  for all who ask at the same time, and keeps the run pinned while they use it. The read is a task of its own and ends
  after 5 seconds at most, so a caller who gives up takes it from nobody and leaves nothing behind. It runs on the Tokio
  runtime on which the fast path was opened, because that of a caller can end sooner. However it ends, its entry and its
  marks end with it. All of this holds for the lookups of workflow IDs as well. A query that waits for a worker doesn't
  pin its run. If the run has left by the time a worker takes the query, that costs one more read, and the answer is the
  same.
- **What comes back can be too old.** While a run is read it can be deleted, or it can begin, end, be stored and leave
  memory. So each read has a mark in memory, and a run that leaves sets the mark of its read. Then what the store has
  said doesn't count, and it is asked again. The mark goes with its read, so none are left however many reads overlap.
- **A run that can't be read.** Whoever asks for it gets an error that names it, and its workflow ID stays taken. If it
  still has something to do, memory notes the reason, and the log keeps what it has of the run. If it had finished,
  nothing of it stays in memory, because there can be any number of those, and the next call reads it again. The key in
  the body is compared with the row. Otherwise a run with a damaged key would stand for another workflow, and its own
  ID would be free. The log output names each such run once.
- **Unknown isn't absent.** If memory doesn't know a workflow ID, the answer is "unknown" until the store has been
  asked. The start's lock on the workflow ID is held from the lookup until the new run is durable. Nobody else can own
  the logs meanwhile, so what the start decided by is still true then. A new ID costs this one read of its row, and the
  workflow causes no other read until it has left memory. Whoever only asks which run is the last has no lock, so memory
  learns nothing about the ID from him, and for an ID that it doesn't know each such call reads the row. The prototype
  shares 4,096 locks among all runs. Here each log has 16,384 of its own. At high rates some 1,800 are held at any
  moment in all, and lookups hold theirs longer. IDs of two logs never share a lock. Otherwise a change of one log could
  wait for an append of another that is in doubt, and nobody would tell it.
- **Lookups travel together.** Each log has at most one lookup of workflow IDs in flight. IDs that arrive meanwhile go
  with the next one, up to 500 at a time. At 3,000 starts a second that is a handful of IDs in about a millisecond.
- **A start has five seconds to find out.** They begin before it waits for the lock of its ID, and end once the last run
  of the ID is read. After that the answer is `UNAVAILABLE`, and nothing was submitted. If each start had the time of a
  whole read, those of one ID that wait for each other would wait the longer the more they are.

A run that is loaded forgets what v1.32.0 also keeps only in memory, such as a speculative workflow task. Its timers are
set and its waiting tasks are handed to matching again. This is what the prototype does after a replay (`reset_volatile`
in `workflow.rs`).

### The keeper (`tokeira-fastpath/src/keeper.rs`)

One keeper for each log decides what to store and what to trim. It has no clock. It works while an append would leave
the tail over its bound, and when the deletion pass asks it to. The writer asks it each time it puts an append together,
and once more when the keeper wakes it although no change waits. Memory holds for each run where its oldest change is
that no copy covers, and how many bytes such changes take.

1. It takes the run with the lowest `needed_from` of those that memory has as a whole. It passes over a run whose stored
   copy can't be read.
2. It copies the run as of its last durable change, version *v*, and gives the copy to the writer. The writer adds the
   `Stored` record, which names *v*, and all that depends on which rows the store has (see The writer). The keeper takes
   no lock, so the run goes on meanwhile. Changes after *v* stay needed. The writer leaves the copy out if the run is
   gone by then, goes with the same append, or has a deletion that waits. Under the brake the copies are chosen before
   the changes, so that deletion could still go with them, and then nothing would ever delete the row of the copy.
3. It repeats that until the copies of this append cover one and a quarter times as many bytes of changes as the append
   adds, or until the tail is back within its bound. The records of the copies go into the log as well, and are gone
   from there a turn later. So they count on both sides: as something that the append adds, and as something that it
   covers. Otherwise a tail of very small runs would grow until the brake is on, because the record of such a copy is as
   large as a third of what the copy covers. A `Stored` record that is only written once more counts on neither side,
   because the tail has as much of it afterwards as before.

Every append also trims what is free once it is durable: all segments below the lowest `needed_from`, at most 1,000 of
them, with an update of the log row. It counts its own copies and deletions for that. An append is one transaction, so
the copies are there when the segments go, and if the store doesn't take one of them, the segments stay. Only copies
count that are really in the append, after the writer has left out those that don't fit or whose run is gone. So the
append that brings a tail within its bound is the last one, and none is sent only to trim. What becomes free in another
way, for example because a visibility record is written, goes with the next append that has something to say. The number
up to which it trims is always where an append begins, so the tail never starts in the middle of a frame.

The bound of a tail counts from the lowest `needed_from` on of the runs that can be copied. Everything before that is
only waiting to be trimmed, or it stays because of a run whose copy can't be read, and no other copy changes that.

**How much at once.** The keeper counts what its copies cover, not what they free. A single run can hold the start of
the tail for a moment. If the keeper went on until something is freed, it would store everything behind that run, down
to young workflows that must be stored again soon. The tail stays at its bound and isn't emptied further. So a workflow
has the longest possible time to finish before it is stored, and the work is spread evenly. While a tail is over its
bound, an append carries at least 16 runs or 64 KiB of them, even if its own changes are few. If traffic stops, the
keeper sends its own appends until the tail is within its bound. Then it is quiet. The writer says how much room there
is. After an append that took too long it is less, and the keeper brings less.

**Nothing goes round for nothing.** An append without changes is made only if one of its copies covers something, or if
the tail is shorter afterwards. A tail can be over its bound and have nothing left but `Stored` records of what is owed
and runs that are there as a whole. To write these once more would change nothing, and the writer asks the keeper again
after each append, so it would never end. The tail stays as it is then until a change comes.

**The brake.** Two kinds of work can outrun this. One is many running workflows with a large state that each change
about once in every turn of the tail, because then each small change needs a whole copy. The other is appends of nearly
8 MiB, which leave no room for copies. Refusing starts doesn't help there, because the load comes from workflows that
run already. So once a tail is over one and a half times its bound, an append takes no more bytes of changes than its
copies cover, and leaves room for them. A change over 8 MiB is taken only while the tail is under one and a quarter
times its bound. Changes keep their order: none overtakes one that waits for room, and the keeper brings the tail down
with appends of its own until that one fits. Changes wait only as long as there are copies that cover some. If those of
an append only write once more what is owed, the changes go with them as usual, because waiting would make no room. So
changes wait longer, but nothing fails, none waits for ever, and the tail stays under twice its bound. The bound is
higher while a run lies in the tail as a whole because DSQL refuses its rows (see below). Otherwise one such run would
keep the brake on for everybody. The brake goes by the bytes of the tail and not by its segments. A tail has many
segments when each change came alone, and then the 16 runs of each append are far more than what comes in.

**What storing costs at high rates.** At 3,000 workflows a second on one log, a tail of 32 MiB is replaced about every
two seconds. A workflow that is done by then is stored once, as a new row. One that lives longer is stored again after
each wait that outlasts a turn of the tail, and its older copy is replaced. The time of an append, calculated from
single statements and from the prototype's append times:

| Work on one log | An append takes |
|---|---|
| 3,000 a second, without storing | 12 ms |
| 3,000 a second, short workflows with new IDs | about 17 ms |
| The same, every ID used before | about 26 ms |
| 1,500 a second, each outlives one turn of the tail | about 18 ms |
| 2,000 a second, each outlives one turn of the tail | about 29 ms |

Beyond the last row the time climbs steeply, the tail grows and starts are refused. So workflows that last longer than a
few seconds reach about 6,000 a second on four logs with ease, and 8,000 at the most. A change of a run with 100 KiB of
state that needs a copy each time is possible about 700 times a second on one log. The test on DSQL measures the full
append with its commit.

The processor has little to do for it. A workflow with one task, from its start to its end, takes 116 to 140 µs of one
thread without storing and 6 to 12 µs more if it is stored once. A start whose append has no copy is durable after 47 µs,
with 16 copies after 0.17 ms and with 200 after 1.6 ms. That is a release build on an Apple M1 Pro against the store in
memory, whose own work counts too.

**Large runs.** A run over 960 KiB is stored in parts of at most that size, over several appends. The parts hold the
data of the run's root as it is, which is the history in order and then the state, each part as much as fits. The row
holds the list of the parts and everything else of the run: its other nodes, and of all nodes what CHASM keeps with
them, such as the tasks that still wait. v1.32.0 allows 8 MiB of state beside 50 MiB of history
(`crates/tokeira-kernel/src/limits.rs`). If even the rest is too much for the row, it goes into parts too, after those
of the data, and the row then holds only the list.

History only grows, so a full part of it never changes. A new copy writes the last part of the history, what came after
it, and all parts of the state anew. So a copy of the largest run writes at most about 9 MiB beside new history, over
two appends. Otherwise a running workflow of 50 MiB would be written whole at each turn of the tail. Nobody has to look
into the data for this. The record of each change says how many bytes at the beginning of the root's data it leaves as
they were. The smallest such number since the last copy says which of that copy's parts are still right.

The final `Stored` record makes the parts count, and parts that the new list doesn't name, such as those of the older
state, are deleted with it. If the server dies before the final record, the `StoredPart` records tell the next owner
which parts to delete. The log keeps them for as long as it needs the change that made their version, so parts are only
written of a version that the store has no copy of. An append that is already close to 8 MiB or to 2,500 rows carries no
stored runs.

If the final record never comes, for example because DSQL refuses the row, the parts are left over. The first parts of
the next version delete them in the same append, and a reader of their `StoredPart` record forgets them too. So a run
has such parts of one version at most, however often its copy fails, and its deletion always fits one transaction. A
copy therefore uses only parts of the last complete copy and those that it has written itself.

**A finished run whose visibility record isn't written yet** is stored in the table of finished runs all the same,
because the record is nearly always written within a second or two. The run's `Stored` record says that it is owed. That
record is all that the log still needs of the run. When the tail's start reaches it and the visibility record is still
missing, the keeper writes the `Stored` record anew at the end of the log. So a slow visibility store never holds the
log back and causes no second copy. The run stays in memory until its visibility record is written.

In a long outage of the visibility store such records would fill the tail, because memory allows more of them than the
tail does on a large machine. So they get at most a quarter of the tail's bound, together with the `Deleted` records
that wait for the same reason. The keeper looks at that before each copy, and counts those of the same append, so one
record can pass the quarter, and no more. Beyond it, a run that has no copy among the finished runs yet goes to the
table of active runs, like one that owes something else.

**A copy in the table of finished runs stays there.** When the tail's start reaches its `Stored` record, that is written
anew even if the quarter is full. None is added then, so these records stay within the same limit. If the copy went back
to the active runs instead, the next server would carry out again what the run did when it closed. By then the others
have forgotten that they know it. A child, for example, drops its note of the parent's request to cancel once the
parent's copy is among the finished runs, and it would be asked to cancel twice.

**A finished run that owes something else**, to its parent, to a child or to a callback, is stored with that fact in the
table of active runs. Once the debt is paid, the keeper moves the copy with one of the next appends, or in the next
deletion pass if there is none. The run stays in memory until then. After a restart the run is found among the active
ones, pays or sees that it has paid, and is moved in the same way. So each finished run ends up where the end of its
retention finds it.

**If DSQL refuses the rows of one run**, the keeper reports it and puts the run's whole state at the end of the log, as
a `Whole` record. That record covers all changes before it, so one run can't hold the tail for ever. This is the last
resort, for a reason that nobody has thought of: all columns are numbers, times, UUIDs and bytes, and each value has at
most 960 KiB. If a copy fails for any other reason, the whole append has failed, and is repeated like any other. DSQL
doesn't say which of an append's rows it refuses. So the keeper gives the copies of that append again in halves, and
the half that is refused once more in halves of its own, until it has the run.

Such a record is as large as the run, at most 58 MiB, and that is more than a tail may hold. If it counted like the
rest, the tail would never get back within its bound. The keeper would write the run again and again without any
traffic, and the brake would stay on for everybody. So the bytes of the whole records in a tail are added to its bound.
When the tail is over that higher bound, or a deletion pass needs room, the keeper tries to store such a run again, but
only if this frees something else or the run has changed. If the rows are refused once more, the run goes to the end of
the log once more. While nothing changes, nothing is written. If the store has a complete copy of the same version
already, for example because only its `Stored` record was refused, the new row uses the parts of that one. Otherwise it
would bring parts that exist, and be refused each time.

A copy can also be refused that only has to move to the table of finished runs. The log needs nothing of such a run, so
it doesn't go there. The keeper tries the move again once the log has made a turn, which is when the tail begins behind
the place where it ended at the newest refusal. At most 16 moves go with one append. So however many are refused, the
work for each append stays the same, and nobody looks through all of them.

What this costs, as long as DSQL refuses the rows:

- The tail can be over its usual bound by the size of that run, and by twice that while the record is written anew.
- A start reads that too, and so it can take longer than 5 seconds.
- Each time the run is written, its log takes nothing else for up to eight appends.

### Loading in the background (`tokeira-fastpath/src/loader.rs`)

After the server serves, the loader takes the cut runs first, with those whose `Stored` record says that visibility is
owed, then the table of active runs in pages of 100 runs or 8 MiB, for each log one page at a time. The table's index is
ordered by `due_at`, the earliest moment at which the run needs something. For a finished run that owes something that
is the epoch. For a run with a waiting task it is the time at which the task was added, and otherwise its earliest
timer. So the runs that need a worker or whose timer is overdue come first, and tasks get back into their queues in the
order in which they were added. A run that a call has loaded meanwhile is skipped.

The runs that a start has whole from the tail are in memory when the server serves. What they owe goes out in the
background as well. For each log the runs with tasks have their turn one after the other, and beside them the runs with
a deadline, the earliest first. A run's turn among those with tasks comes by where in the log its oldest task was added,
and it is the first if a stored run covers that change. These turns are kept while the tail is read, so nothing waits
until all runs are looked through.

Each task goes back to its old place in its queue, by the time at which it was added, which the run knows. All of them
come before what this server adds, and `DescribeTaskQueue` shows them with their real age. While a start still hands
out, a worker can get a later task before an earlier one that hasn't had its turn. That lasts as long as the handing
out, which was 0.13 seconds at most with 10,000 open workflows, and it grows with their number. After that the order is
the one from before, except among tasks that were added in the same moment. It is the same with tasks that wait aside
because their log refuses changes. Once it takes them again, each comes back to its old place, but a worker that polls
before all are back can get a later one first.

A start or the loader hands out what a run owed at the version at which it was found, once. A change that comes after
that hands out its own tasks. So each task goes out once, whichever of the two comes first.

Overdue deadlines are carried out side by side, up to 32 at once, through the CHASM engine's timer sweeper. Each is a
change, so many of them share an append. A run has one job for what is due in it, however often it changes while that
job waits.

**When memory is smaller than before.** The bound on running workflows is half the memory. A server that comes back with
much less stops loading ahead when three quarters of its memory is used, and says how much memory the running workflows
need. From then on it loads a run when a call names it or when it falls due: for each log it keeps the earliest `due_at`
among the runs that aren't loaded, and one timer for it. The last quarter of the memory is for those. If that fills up
as well, a call for a further one is answered `UNAVAILABLE`, and timers wait, until runs finish and leave.

### Starts, and what a start decides by

A start resolves its workflow ID in this order: runs in memory, then the last-run row. The last-run row holds what
v1.32.0 compares: run ID, status, the first run of the chain, and the request IDs by which a repeated start is
recognised, which are those of the start, of the starts that joined the run and of its updates (`AttachRequestID`,
`mutable_state_impl.go @ v1.32.0`). In three cases the row isn't enough, and the start reads the run as well: the run
was cut by the tail and isn't loaded yet, its request IDs take more than 64 KiB, which the row then says instead of
holding them, or it has taken calls of other runs that may come again, which the row says too. The decision itself is
the prototype's `resolve`, which follows `startworkflow/api.go @ v1.32.0`.

The third case is there because a signal, a request to cancel or a close policy that one run sends to another can come
twice, if the sender crashes before it has recorded the answer. By then the target can have gone on in another run. So
a run notes which such calls it has taken, by the sending run and its event (`WorkflowData::taken`), and hands the
notes to the next run of its workflow ID, whether that continues the chain or a start begins it. A note goes when its
sender can't repeat the call any more. Every running or owing run is in memory once the loader is through, so from then
on that is so for each sender that isn't there. While the loader isn't through, or has stopped because memory is short,
the note stays. A sender that has closed can still repeat its close policy, also when it has carried that out: a server
that starts does it again unless the copy of the sender is among the finished runs. So that note stays until the store
has that copy. That is safe because the copy never goes back to the active runs (see The keeper). The list is empty for
a run that nobody has called, and a start reads nothing more for it.

A parent repeats the start of a child if it crashed before it had recorded the first one. The child can have gone on in
another run by then, and the start would find that one. So it also looks for the run that it was to begin, but only if
the workflow ID has had a run at all. Nearly every child has an ID of its own, and for that the one lookup is enough.

The notes of a sender that is open stay until it closes, also those of calls whose answer it has recorded. Senders on
the fast path are short-lived, so the list stays short. If one workflow asks another to cancel and that changes nothing,
because the target has closed or somebody has asked before, it leaves no note. Nobody has seen anything of it until the
sender records the answer, so its repetition is the same as a call that comes later, and v1.32.0 treats it so too. The
request of a parent's close policy leaves a note in any case, because the child can go on in another run that doesn't
show it.

`SignalWithStartWorkflowExecution` uses the same resolution. A running workflow gets the signal as a change. Otherwise
the kernel's `SignalWithStart` command writes start and signal as one `Create`. A repeated signal is recognised in the
state of the running workflow, which knows the request IDs of clients' signals only. That of another workflow's signal
is in its event, and its repetition is recognised by the note. Once that workflow has finished, v1.32.0 lets the reuse
policy alone decide, so the last-run row holds no signal's ID (`signal_with_start_workflow.go:33-130 @ v1.32.0`).

Only when a client's call is about to create a run does it ask `StartLimit::admit`, as in `runtime/lifecycle.rs`. A
signal-with-start that signals a running workflow doesn't ask, and children and next runs never do.

### A chain's close and next run (`tokeira-runtime`, `tokeira-storage`)

The prototype starts the next run after the close is durable. That dates it too late, and a crash can part the two. The
CHASM engine gets one method that updates an execution and creates another:

```rust
impl ChasmEngine {
    /// Commit `close` on one execution and create `next` in the same durable step.
    pub async fn update_and_start(&self, close: Update<'_>, next: NewExecution<'_>) -> Result<…>;
}

#[async_trait]
pub trait ChasmNodeRepository {
    /// Default: unsupported. The fast path's store writes one `CloseAndStart` record.
    async fn persist_continuation(&self, close: …, next: …) -> Result<…>;
}
```

Both runs share a workflow ID, so they share a log. Every close goes through `FastPath::transition`, a worker's
completion and a timer's timeout alike, and that is where the next run is planned (`successor.rs`). The next run's times
are those of the close, as in v1.32.0, but later by as many nanoseconds as the close's event ID says. The edge makes an
event's task ID from its time and its event ID (`event_task_id` in `history_serializer.rs`), and the next run's event
IDs begin at 1 again. Dated exactly at the close, its first task IDs would be lower than that of the close, and
`TestWorkflowContinueAsNewTaskID` (`tests/continue_as_new_test.go @ v1.32.0`) wants them to grow along the chain. If the
next run turns out too large for the growth limits, the close is refused as v1.32.0 refuses it.

A run closes only once its history says how its calls to other runs went: the signals, the requests to cancel and the
starts of children that are on their way at that moment. Only the change itself shows whether it closes the run, because
a command over a size limit does that too. So the change is decided first. If it closes the run while a call is on its
way, what was decided is dropped, the lock on the workflow ID is free until the call is over, and then the change is
decided again. Other changes of the run go on meanwhile. The wait ends with the call or with the server, or once the
store has taken too long: the other run's log refuses changes, which is after 5 seconds, or the call has been over for 5
seconds and the store still hasn't taken the record of how it went. In all cases but the first nothing of the close
happens. The client or the worker gets `UNAVAILABLE`, and a deadline comes again by itself. The record is tried again
until the store takes it.

### Refusals

**Calls.** The router holds the table of the Contract Policy as code: for each method of the runtime interface, served
or refused, with the feature's name. Refused fields are checked in the same place: a versioning override, the policies
that terminate a running workflow for its ID, and a worker's deployment options on a poll or a completion. A match over
all methods without a default arm keeps the table complete, so that a method added later doesn't compile until somebody
decides.

The message is always: `<feature> isn't available in namespace "<name>", which runs on Tokeira's fast path`.

**Commands.** `refuse_completion` runs before any command is applied. A refused command goes the way that a command with
bad attributes goes in v1.32.0: the workflow task fails with the cause `WORKFLOW_TASK_FAILED_CAUSE_FEATURE_DISABLED`,
the failure is recorded, updates sent with the task are aborted, the task is scheduled again, and the worker is answered
`INVALID_ARGUMENT` (`respondworkflowtaskcompleted/api.go:487-515,776-779 @ v1.32.0`). The prototype's `fail_completion`
does this for other causes already. The kernel takes the cause by its number.

### Growth limits

`transition` applies `run_growth_limits()` of `tokeira-runtime` before a change is handed over: history size, event
count and state size with their terminations, and the size of one change's history with its error. The change that
terminates a run is always let through. The log takes it whatever its size.

### Matching (`tokeira-fastpath/src/matching.rs`)

Matching stays in memory and stays the fast path's own, because its tasks are never rows. Three rules are the normal
engine's, used from `tokeira-runtime`:

- **Order.** `effective_priority` and the ordered ready queue behind it: five levels, first in first out within a level.
- **Rate limits.** `DispatchRateLimits`, with the limits of `UpdateTaskQueueConfig` before those of the worker. The
  settings come from the server's cache of them, which the update call fills. The fast path never reads them itself.
- **Circuit breaker.** `circuit_breaker.rs`, for each destination of Nexus calls and callbacks.

`DescribeTaskQueue` reads the backlog, its age, the add and dispatch rates and the limits from the same structures.

### Overload

The fast path has a `StartLimit` of its own, with the same rule and the same error as the normal engine's. So trouble on
one path doesn't refuse starts on the other. It is fed with the fast path's appends, their waits for a connection and
their failures, and with one measurement that the normal engine doesn't have: the time from the arrival of a request to
the moment its change is handed to the writer. Appends alone don't show overload here. At 13,000 workflows a second,
past what the prototype's machine could do, an append took 12.6 ms and a change was durable after 22.5, while a workflow
took 3.6 seconds. The new measurement gets the limits of the wait for a connection: it counts as overload when it is
more than twice what is usual for this server, where that limit is at least 300 and at most 400 ms.

The DSQL store measures how long an append waits for a connection, around its own acquire, and records it in
`StorageSignals::permit_wait`. These `StorageSignals` are the fast path's own and never the pool's. Each reading of such
a signal empties it. If both start limits read the same one, each would take samples from the other, and neither would
see all of them.

In addition the fast path refuses a client's start, with the same error, while one of these is true:

- running workflows, loaded or not, and finished ones that still owe something take more than their share of memory;
- a tail is over one and a half times its bound.

Both are checked in memory at each start. Nothing else is refused for load.

**Counting runs that aren't loaded.** The log row holds the number and the bytes of the running workflows as of the last
trimmed segment. The tail holds what changed since. A `Create` adds a run. Each change names the root, which says
whether the run runs, and says how long its nodes were and are. The change with which a run ends touches only some of
its nodes, and what the others had may lie before the tail. So it also says how many bytes of data all of them had, and
takes just that away. A change after the end takes nothing, and neither does the deletion of a run that has ended. But
callback deliveries can still run when they go (see Deletion). Then their `Deleted` record says how many bytes they had,
and takes them away. When a change or a deletion is applied to a run that is loaded, what it says is held against what
memory has, and a difference stops the fast path. So each record says by itself what it adds, and the count is right
before a single run has been loaded. Memory keeps the difference that each segment of the tail makes, so that a trim can
write the count that belongs to the new start of the tail. The fixed amount of each run counts here too, and the number
of runs says how often. The row keeps that number and the bytes of the data apart, so a release that measures another
amount still counts what is there rightly.

### Deletion (`tokeira-fastpath/src/deletion.rs`)

**On request.** A finished run is deleted with one `Deleted` record, and the same append deletes its rows: the copy and
its parts, and the last-run row. That row goes with the last run of the workflow ID, whichever run it names. The ID is
free then, even if an earlier run still exists, as it is in v1.32.0 once the current run is deleted
(`DeleteCurrentWorkflowExecution`, `common/persistence/sql/execution.go @ v1.32.0`). An earlier run takes the row with
it only if the row names that run. The run's callback deliveries go in the same append, with a `Deleted` record of their
own. One of them can still wait for its next attempt, so they are the only execution that is ever deleted while it runs.
Their record then says how many bytes of data they had. Whoever deletes a run has the lock of its workflow ID until the
deletion is applied, so no start decides by a run that is on its way out. The call is answered when the record is
durable. A running workflow is first terminated, with v1.32.0's reason and identity (`deleteworkflow/api.go @ v1.32.0`).
The same change marks it for deletion, and the call is answered then. It is deleted once it has reported to its parent
and applied its parent-close policy. A finished run that hasn't done so yet is marked in the same way. v1.32.0 waits for
the same two things and not for callbacks (`transfer_queue_task_executor_base.go @ v1.32.0`). A crash in between loses
nothing, because the mark is in the run.

**At the end of retention.** The time to delete a run is computed when it closes, from the retention that its namespace
has at that moment, as v1.32.0 does (`task_generator.go:339-365 @ v1.32.0`). If there is no such namespace any more, it
is a day. v1.32.0 adds a random time of up to 30 minutes, so that what closes together isn't deleted together
(`history.retentionTimerJitterDuration`). Here the run's key says how much that is. If the namespace can't be asked, the
run doesn't close, and whoever wanted that tries again. The callback deliveries of a run have no time of their own,
which is the year 9999 in their row, and go with the run.

The fast path keeps one time in memory: when the next deletion is due. It sets a timer for it and reads it from the
store after a start and after each pass.

**The pass.** One pass does two things:

1. It deletes the runs whose retention has ended, up to 200 or 2,500 rows at a time, parts included: those in memory,
   and those found by the index on that time.
2. It has the keeper store and trim until nothing of a deleted run is left in the logs, whether it was deleted now or on
   request.

A pass runs 50 minutes after the first thing that needs one, and at least 50 minutes after the pass before. So a run is
deleted at most 50 minutes and the length of one pass after its retention, and an otherwise idle server makes at most
one pass in 50 minutes. A busy log is trimmed long before that.

**Visibility.** The visibility writer removes a deleted run's record with its attributes, and takes it off the counters.
That is a new method of the visibility store, and its transactions get an optional check of the logs' owner. Two rules
keep a late image from bringing the record back:

- Each write of the fast path to the visibility tables checks in its own transaction that the logs still name this
  server. So a server that was replaced starts no such write.
- A write that a replaced server had already started may still be under way. So the record of a run that was deleted on
  request is first marked as deleted and then removed. The mark is a write to the same row, and DSQL then refuses the
  older transaction, also when the row has been removed since. The visibility store can write such a mark already
  (`apply_deletion`). A run whose retention has ended closed at least an hour ago, and a DSQL transaction lasts 5
  minutes at most. So once this server has owned the logs for 5 minutes, such a record is removed in one step. Before
  that it takes both steps too, because a removal that finds no row would conflict with nothing.

Until the record is removed, the `Deleted` record stays in the log, and a restart removes it again. The `Deleted` record
names the workflow's namespace, because the key of the visibility tables begins with it, and a look by the run's key
alone finds no row to mark while the first insert of a replaced server is still under way. If the visibility store
fails for long, the keeper writes the `Deleted` record anew at the end of the log, so that it holds no segment back. The
new record names the namespace too. It says nothing of bytes, because the first one has taken the run off the count
already. Such records share the quarter of the tail's bound with the finished runs that wait for their visibility record
(see The keeper). While that quarter is full, no further run is deleted: a pass stops, and a deletion on request or of a
namespace only marks its runs. They are deleted once the visibility store works again. A marked run counts as one that
owes something, so it is found again after a restart.

**A namespace.** The fast path implements `NamespaceDeletionApi` for its namespaces. It deletes runs in memory and runs
found by the index on the namespace, as many at a time as a pass does, and lets other work in between. Running workflows
are terminated first, as above. When none is left it trims the logs past them and removes the visibility records of the
namespace. Only then is the namespace's own record removed, so a crash at any point leaves the namespace there and the
next start goes on.

### Visibility (`tokeira-fastpath/src/visibility.rs`)

As in the prototype, a run is noted when it changes, and a writer writes the latest image of each noted run once a
second while there are any. It is bounded to 8 connections at a time.

This writer sets how many workflows a second the fast path can take for long. In the prototype one connection wrote 28
records in about 64 ms, so eight write about 3,000 a second in all, while the logs take 12,000. Its batch
(`dsql_batch.rs` in `tokeira-projection`) already shares a transaction among many records and reads by arrays of keys.
But every row it writes goes through `ON CONFLICT`, which DSQL works off row by row. So it gets the rules of the append:
it inserts plainly what its read didn't find, and updates the rest by arrays. If another transaction writes one of those
rows meanwhile, DSQL refuses one of the two, and the batch is repeated. What that gains is measured with the other
statements on DSQL. If workflows still finish faster than their records are written, the finished runs that wait for
theirs fill the running workflows' share of memory, and starts are refused.

New here besides:

- The `Stored` record of a finished run says whether its visibility record still has to be written (see The keeper).
- After a start, the runs of the tails are noted once more, because the log doesn't say which records were written. They
  come after runs that change now, so lists stay current. A record that is already there costs a read.
- A record is written only while the log row still names this server, in the same transaction (see Deletion).

### Metrics and log output

| Metric | Labels |
|---|---|
| `tokeira_fastpath_log_tail_bytes`, `_log_tail_segments`, `_log_tail_bound_bytes`, `_log_tail_bound_segments` | `log` |
| `tokeira_fastpath_log_append_seconds`, `_log_append_changes`, `_log_append_bytes` | `log` |
| `tokeira_fastpath_log_append_pause_seconds`, from the end of an append to the next one, while something waits | `log` |
| `tokeira_fastpath_log_append_failures_total` | `log`, `kind` |
| `tokeira_fastpath_hand_over_seconds`, from a request's arrival to the writer | |
| `tokeira_fastpath_memory_running_workflows`, `_memory_running_bytes`, `_memory_running_bound_bytes` | |
| `tokeira_fastpath_memory_unloaded_workflows`, `_memory_finished_bytes`, `_memory_finished_bound_bytes` | |
| `tokeira_fastpath_stored_runs_total`, `_dropped_runs_total`, `_loaded_runs_total`, `_deleted_runs_total`, `_runs_set_aside` | |
| `tokeira_fastpath_start_phase_seconds` | `phase` |
| `tokeira_fastpath_visibility_*` | As in the prototype |

A server lists the names of its metrics when it starts, and doesn't start if one of them has fewer than four words after
`tokeira_`. A test checks those of the fast path. Each append is counted by itself, also when a change takes several.
The change then counts with the last of them. How long an append waited for a database connection isn't among them,
because the pool reports that wait itself, for all of its users.

Workflows started and finished are counted with the counters of the normal engine and their labels. When the fast path
stops, one line at level error gives the reason of `StopReason` and what to do about it.

## Data Models

### Tables

All are new, so an older release ignores them. There is one migration file for each statement, from V156 on.

```sql
CREATE TABLE fast_path_log (
    log             SMALLINT PRIMARY KEY,
    logs            SMALLINT NOT NULL,   -- how many logs the store has
    format          SMALLINT NOT NULL,   -- the newest version any row or record has
    owner           UUID     NOT NULL,
    first_segment   BIGINT   NOT NULL,   -- where the tail begins
    running         BIGINT   NOT NULL,   -- running workflows as of the segment before it
    running_bytes   BIGINT   NOT NULL
);

CREATE TABLE fast_path_segment (
    log      SMALLINT NOT NULL,
    segment  BIGINT   NOT NULL,
    begins   SMALLINT NOT NULL,          -- a new frame, the rest of one, or a claim
    body     BYTEA    NOT NULL,          -- up to 960 KiB
    PRIMARY KEY (log, segment)
);

CREATE TABLE fast_path_active_run (      -- running, or finished and owing something
    run_key       UUID        PRIMARY KEY,
    log           SMALLINT    NOT NULL,
    namespace_id  UUID        NOT NULL,
    due_at        TIMESTAMPTZ NOT NULL,  -- when it next needs something: the epoch if it owes,
                                         -- when its oldest waiting task was added, or its
                                         -- earliest timer; the year 9999 if there is nothing
    version       BIGINT      NOT NULL,
    parts         SMALLINT    NOT NULL,
    body          BYTEA       NOT NULL
);
-- index (log, due_at, run_key); index (namespace_id, run_key)

CREATE TABLE fast_path_finished_run (    -- finished and owing nothing
    run_key       UUID        PRIMARY KEY,
    log           SMALLINT    NOT NULL,
    namespace_id  UUID        NOT NULL,
    delete_at     TIMESTAMPTZ NOT NULL,  -- the end of its retention; the year 9999 for a callback's
                                         -- delivery, which goes with its workflow
    version       BIGINT      NOT NULL,
    parts         SMALLINT    NOT NULL,
    body          BYTEA       NOT NULL
);
-- index (log, delete_at, run_key); index (namespace_id, run_key)

CREATE TABLE fast_path_run_part (        -- a copy over 960 KiB: the data of its root, which is its
                                         -- history in order and then its state, and after those
                                         -- its nodes if the row can't hold them
    run_key  UUID     NOT NULL,
    part     SMALLINT NOT NULL,
    version  BIGINT   NOT NULL,          -- of the copy that wrote it
    body     BYTEA    NOT NULL,
    PRIMARY KEY (run_key, part, version)
);

CREATE TABLE fast_path_last_run (
    id_hash  UUID     PRIMARY KEY,       -- of namespace, archetype and workflow ID
    run_key  UUID     NOT NULL,
    body     BYTEA    NOT NULL
);
```

Why two tables for runs: a restart must find the active ones without reading past the finished ones, and a deletion pass
must find the finished ones without reading the active ones. In one table each index would grow with both.

Why a last-run table: finding the newest of a workflow ID's runs by an index reads a whole page of them, however many
are asked for. A row of its own costs a point read.

`fast_path_last_run.body` repeats the workflow ID in full. A start compares it, so two IDs with one hash would be
noticed.

### A stored run

```rust
/// What the row of a run has.
struct Row {
    key: ExecutionKey,
    /// For each part the version that wrote it. Empty for a run that fits into its row.
    parts: Vec<u64>,
    /// How many of them, from the last one back, have the nodes in place of `nodes`.
    with_nodes: u16,
    /// Every node with its metadata, which carries the tasks that still wait. If the run is in
    /// parts, those have the root's data.
    nodes: Vec<NodeChange>,
}
```

It is written as one format byte and the bytes of the nodes, not compressed. It is about 2 KB for a one-activity
workflow. A node has the form that it has in the log's records, so a run is rebuilt by one piece of code however it
comes back. The version and the table are columns of the row. The time at which the run is to be deleted is in its data,
and a column repeats it for the index.

`WorkflowRun` gains two fields: `delete_at`, set by the change that closes it, and `delete_requested`, set by a deletion
of a running workflow.

### Versions

The format version is one number for records, copies and last-run rows together. A server that takes over reads the four
log rows first. If one has a higher version than the server knows, or another number of logs, it changes nothing, stops
with `UnknownFormat`, and names the release that wrote the store. Otherwise it takes over, and its claim raises the
version if it writes a newer one. A release reads all earlier versions.

### Bounds

| Bound | Value | Reason |
|---|---|---|
| Tail of a log, bytes | 1/256 of memory, at least 16 and at most 32 MiB | A start reads twice this for four logs in under 5 seconds. A larger tail means that fewer running workflows are stored. |
| Page of a tail at a start | 8 MiB, and less over a slow connection | 256 full segments would be 240 MiB |
| What is added to that for a run whose rows DSQL refuses | The bytes of its whole records in the tail: the size of the run, at most 58 MiB, and twice that while it is written anew | The tail couldn't get back within its bound otherwise. A start reads this as well, and takes longer by it. |
| Tail of a log, segments | 4,096 | At a low rate each change is a segment of its own |
| Memory for running workflows and those that owe | Half of the memory, or 1 GiB where it can't be read | About 280,000 small waiting workflows on 4 GiB |
| What a run counts beside its data | 6 KiB | Measured: 4.7 to 5.6 KiB for a small waiting workflow |
| Settled runs kept in memory once stored | 1/32 of the memory, at least 16 MiB | They are a cache only |
| Append | 8 MiB in segments of 960 KiB | DSQL's limits are 10 MiB and 1 MiB |
| Stored runs in one append | 16 or 64 KiB, or as many as cover one and a quarter times what it adds | Stays small and keeps pace |
| Records in a tail that wait for the visibility store | A quarter of the tail's bound | A long outage of it must not fill the tail |
| Tail at which changes are slowed down | One and a half times its bound | An append of 8 MiB then stays under twice the smallest bound |
| Page of the loader | 100 runs or 8 MiB | |
| Page of a deletion | 200 runs or 2,500 rows | DSQL's limit is 3,000 rows in a transaction |
| Segments trimmed by one append | 1,000 | The same limit |
| Connections of the visibility writer | 8 | Appends don't wait behind it |

Finished runs that aren't stored yet are in memory too. Their changes are all in the tail, so the bound of the tail
bounds them.

**Expected cost.** What a one-activity workflow costs at a low rate, its deletion included, measured on DSQL before and
after the tables' statistics were renewed:

| Its deletion | Before | After | Limit |
|---|---|---|---|
| Shares a pass with 54 others | 0.706 DPU | 0.749 DPU | 0.8 DPU |
| Is alone in its pass | 0.867 DPU | 1.232 DPU | 1.5 DPU |

The visibility record is in these sums with the 0.12 DPU of the prototype. Its removal hasn't been measured and isn't in
them. A run that is deleted alone costs more for two reasons:

- **It pays for the whole pass.** The pass makes an append of its own, and it looks for the next deletion in each of the
  four logs. In a log with many finished runs such a look reads a page of 100 index entries to find one time, for 0.019
  DPU. The sum charges that for all four logs. A log with fewer finished runs costs less.
- **It usually pays for reading the statistics.** After `ANALYZE` a few statements read more than before: 0.16 DPU more
  for a trim of segments, 0.18 for the look for a run's parts, and up to 0.04 where finished runs are moved or deleted.
  Each table had this exactly twice in the test, and later statements on it read as much as before. So it is most likely
  a connection that reads a table's statistics once. The test doesn't record which connection ran what. A connection
  lives 50 minutes and there is at most one pass in 50 minutes, so a pass usually meets connections that haven't read
  them. Larger bodies didn't make it dearer.

From one machine far from the database, a change took 23 ms with its commit, a segment of 230 KiB took 39 ms, and one
that also moved 55 stored runs took 75 ms.

**What a change costs the processor.** A signal to a run, in a release build on one thread of an Apple M1 Pro that other
work kept busy too, against the store in memory, which answers at once. These are medians of 21, over three runs of the
test. They compare one state of the code with another and say nothing of what a user gets.

| The run | Whole change | Longest hold of the thread |
|---|---|---|
| 1 KiB of history, 1 open task | 0.05 to 0.06 ms | 0.03 ms |
| 3 KiB, 11 open tasks | 0.08 ms | 0.04 ms |
| 21 KiB, 101 open tasks | 0.28 to 0.30 ms | 0.15 to 0.16 ms |
| 1 MiB, 1 open task | 0.6 ms | 0.3 ms |
| 1 MiB, 101 open tasks | 0.9 to 1.0 ms | 0.6 ms |
| 49 MiB in 74 batches of events, 1 open task | 13 to 14 ms | 10 ms |
| 49 MiB in 74 batches, 101 open tasks | 16 ms | 12 to 13 ms |
| 49 MiB of events in 40,025 batches, 1 open task | 28 to 29 ms | 16 to 17 ms |

An open task is one that the run still has in its CHASM node, here an activity that waits for a worker. CHASM asks each
of them at each change whether it still counts, and decodes the run once for all tasks of one type. So a short workflow
pays little for many open activities. The first three rows are what the fast path is for.

A change near 50 MiB holds a thread for longer than ten milliseconds. Of those 49 MiB, each time that the run is decoded
takes 2.4 ms in 74 batches and 6.3 ms in 40,025. The encoding takes 1.2 and 3.5 ms, and the comparison with what was
there before 1.7 to 2.1 ms in both. The bytes are also copied five times on their way through CHASM, for 1.2 ms each.
Nothing is done about that, because so large a run isn't what the fast path is for.

A start with 10,000 open workflows answered calls after 21 to 25 ms, and the last of their tasks was back after 0.12 to
0.13 seconds, on the same thread and the same store.

The tail's bounds are starting values, and the measured start decides them before the release. In the prototype a start
took 15 to 17 µs for each record on one core, DSQL's reads included. Four tails of 32 MiB, all at twice their bound,
hold about 295,000 small records. That is 5 seconds on one core and 2.5 on two. A server with one core usually has 4 GiB
or less, and then the bound is 16 MiB and the start takes half as long. Small segments matter less: 300 of them took 24
ms. How fast DSQL reads tens of MiB of segments hasn't been measured yet.

## Feature Interactions

- **Workflow pause:** `PauseWorkflowExecution` is refused, so no run on the fast path is ever paused.
- **Activity pause:** `PauseActivity`, `UnpauseActivity`, `ResetActivity` and `UpdateActivityOptions` are refused, and
  v1.32.0 refuses workflow rules by default. So no activity is ever paused.
- **Sticky queues:** A run's sticky queue is part of its state and survives storing and a restart. A task is offered
  there only if a worker is known to poll that queue, and otherwise at once on the normal queue. After a restart no poll
  is known yet, so the task goes to the normal queue unless the sticky worker has come back first. A task that nobody
  takes from the sticky queue goes to the normal queue when its time there runs out. v1.32.0 does the same when its
  matching service restarts (`service/matching/matching_engine.go:597-603`,
  `service/history/transfer_queue_active_task_executor.go:347-370`). A worker that has lost its cache gets the full
  history.
- **Transient and speculative workflow tasks:** The attempt count of a transient task is state, so it survives. A
  speculative task lives in memory only, as in v1.32.0. A restart forgets it and writes nothing, and the update's caller
  tries again. A run with one is running and is never dropped from memory. Storing it leaves the speculative task out.
  Each change of the run that goes into the log makes the task a normal one first, also one that has started, and that
  one survives.
- **Workflow tasks that fail:** When a task fails, or the completion of a speculative one is refused in a run with a
  sticky queue, v1.32.0 throws its copy of the run away (`respondworkflowtaskcompleted/api.go @ v1.32.0`). What it had
  only in memory goes with that, and so it does here: the queries that wait, the updates that aren't accepted yet, and
  the speculative task. Whoever waits for the end of an accepted update hears that it is accepted, and asks again. From
  its fourth attempt on, a task gets more time, less a random part of up to a fifth. That part follows from the run and
  the task, so the worker, the history and the deadline agree, also after a restart.
- **Buffered events:** They are part of the state. A run can be stored while a workflow task is started, and has its
  buffered events when it is loaded.
- **Reset:** `ResetWorkflowExecution` is refused, and so is a batch that resets.
- **Continue-as-new:** The close and the next run are one record. Both are in one log. The last-run row, when it is
  written, names the newest run of the chain. An older run of the chain is found by its run ID until its retention ends.
- **Closed runs:** A finished run answers describe, history, queries and polls for updates from memory or from its copy.
  A signal, a cancel or an update gets v1.32.0's error for a closed run. A task that comes back after the close gets
  `NOT_FOUND`, whether the run is in memory or not. A run that closes while the keeper stores it is stored again later,
  because the close is a newer change.

## Correctness Properties

*A property is a statement that holds across all valid executions — the bridge between a human-readable spec and a
machine-checkable guarantee.*

In the properties, a *workload* is any sequence of starts, signals, updates, completions, timers, children, chains,
callbacks and deletions over several namespaces. A *fault* is a stop at any point of an append, of storing, of trimming
or of a deletion, a lost answer, or a refused append.

### Property 1: The run key names the path

*For any* namespace and any run, the run key is marked exactly when the namespace is on the fast path, whichever code
derived it. The router's decision for a key is the same before, during and after loading, after the run is gone, and
while the fast path doesn't serve.

**Validates: Requirements 1.9, 10.3**

### Property 2: A restart changes nothing

*For any* workload and any faults with restarts between them, each run is after the restart exactly what its last
durable change made it. Every change that was answered is there. A change that was cut off is there as a whole or not at
all.

**Validates: Requirements 5.2, 5.3, 6.2, 6.3, 6.4, 9.4**

### Property 3: Trimming changes nothing

*For any* workload, any choice of runs to store and any points of trimming, opening the store gives the same runs, the
same last runs and the same count of running workflows as opening a store whose log was never trimmed. No segment is
deleted while a run without a new enough copy has a change in it. No append names a row twice, and it finds every row
that it updates or deletes.

**Validates: Requirements 9.2, 9.3, 9.4, 10.2, 13.2**

### Property 4: Only the owner writes

*For any* two servers on one store and any interleaving of their steps, where either may pause for any time at any step,
the other may trim and delete meanwhile, and the one that lost the logs may come back with a new UUID: once a server has
taken over a log, neither writes of the owner before nor further attempts at an append that is durable change a segment,
a stored run, a last-run row or a log row, or leave a visibility record that the new owner has removed, whoever sent
them, and however late they arrive. The next append of the owner before fails and stops it on every log.

**Validates: Requirements 7.1, 7.2, 7.3**

### Property 5: Nothing is seen before it is durable

*For any* workload and any faults, each answer, task, outgoing call and visibility record rests only on changes that are
in the store at that moment. Speculative workflow tasks are the exception.

**Validates: Requirements 6.1**

### Property 6: Answers end with the claim

*For any* sequence of renewals, delays, failures and sleeps of the machine, no answer from memory leaves after another
server could have taken the store. On an orderly stop, none leaves after the claim was given up.

**Validates: Requirements 7.4, 7.5**

### Property 7: Memory and tails stay within bounds

*For any* workload whose running workflows fit, any lag of the visibility store, and with a store that works: each tail
stays under twice its bound, whatever running workflows do, no append touches more than 2,500 rows, the settled runs in
memory stay under theirs, and a running workflow is stored at most once for each turn of the tail. While the rows of a
run are refused, the tail's bound is higher by the bytes of that run's whole records, at most 58 MiB for each, and the
rest of the tail stays within what it may have otherwise. When a bound is passed, client starts are refused, nothing
else is, and starts are taken again once it isn't.

**Validates: Requirements 8.1, 8.2, 8.7, 9.1, 9.5, 9.8, 13.2, 13.3**

### Property 8: Where a run is makes no difference

*For any* run and any served call that names it, the answer is the same whether the run is in memory, was dropped and
read back, or was loaded after a restart. Calls that ask at the same time cause one read. A call for a run in memory
causes none.

**Validates: Requirements 2.1, 8.3, 8.5, 10.3**

### Property 9: Starts decide by the last run

*For any* sequence of starts, signal-with-starts, closes and deletions with any request IDs and policies, with drops
from memory and restarts anywhere between them, each call has the result of a model that follows v1.32.0's rules and
remembers everything. A signal that starts a run is in the run's first change. The start limit is asked exactly when a
client's call is about to create a run. A call reads the store at most once to decide, and only if memory doesn't know
the ID, but for the three cases in which it reads the last run as well.

**Validates: Requirements 4.1, 4.2, 4.3, 4.4, 4.5, 8.4, 8.5, 13.1**

### Property 10: A close and its next run are one

*For any* chain by continue-as-new, retry or cron, and any fault at the close, both the close and the next run are
durable or neither is. The next run's times are those that v1.32.0 gives it, but for the nanoseconds that keep the task
IDs of its events above those of the close.

**Validates: Requirements 6.5**

### Property 11: Size and content harm only their own change

*For any* mix of changes, some up to the largest that the growth limits allow and some that the store refuses for their
content, every change that isn't refused becomes durable once, in order, and only the refused ones get an error.

**Validates: Requirements 5.2, 5.5**

### Property 12: The fast path outlives an outage

*For any* pattern of failing appends, pauses between attempts grow and never exceed 5 seconds, a change that arrives
after 5 seconds of failure is refused at once, no change is applied twice, and the first append that works restores
service without a restart. A store that is too slow for a large append still takes it, in pieces that count together,
and with more time for each attempt when they can't get smaller. For an append with rows that holds from 1.1 Mbit/s on.

**Validates: Requirements 5.4, 5.6, 6.4**

### Property 13: A refused command fails its task only

*For any* completion with a refused command among any others, the history gains the task's failure and nothing else,
none of the commands has an effect, and a later completion without a refused command continues the run as if the first
had never come.

**Validates: Requirements 3.1, 3.2, 3.3, 3.4**

### Property 14: Growth limits are the normal engine's

*For any* run and any change near a limit, the fast path and the normal engine give the same error or termination.

**Validates: Requirements 5.1**

### Property 15: Quiet means silent

*For any* state of the fast path in which no tail is over its bound, no deadline and no deletion is due and no
visibility record is owed, any number of polls, heartbeats and any passage of time cause no operation on the store. That
also holds while a tail has the whole record of a run whose rows are refused, however large it is.

**Validates: Requirements 9.6, 11.1, 11.2, 11.3, 11.5**

### Property 16: What is deleted is gone

*For any* workload with deletions of runs and namespaces, retention times and faults: a run is never deleted before its
time, and is deleted at most an hour after it, or once the visibility store works again if that is later. A deletion
that was answered is carried out whatever fails, and a deleted run never answers again. An hour after it no row of any
table and no segment holds anything of it, and its workflow ID's last-run row is gone unless a newer run took it. Two
passes are at least 50 minutes apart. A namespace's deletion ends.

**Validates: Requirements 11.4, 14.1, 14.2, 14.3, 14.4, 14.5, 14.6, 14.8, 14.9**

### Property 17: Tasks come in order and within limits

*For any* tasks with any priorities, any pollers and any changes of the limits, tasks are handed out in the order of a
model with five levels, and never faster than the limit allows.

**Validates: Requirements 12.1, 12.2**

### Property 18: Owed work is done once

*For any* faults, each parent learns once that its child has finished, each parent-close policy is applied once, each
target of a signal or cancel gets it once, and each callback is delivered at least once and recorded once.

**Validates: Requirements 6.6, 8.6**

### Property 19: One bad copy harms one run

*For any* store in which some stored runs can't be read, the fast path serves, calls for those runs get an error that
names them, and every other run answers as if they weren't there.

**Validates: Requirements 10.6**

### Property 20: Deadlines that fell due during the outage

*For any* set of deadlines that passed while the server was down, each run gets the events that they would have caused
on time, in the same order, dated when they were carried out. Changes to different runs share appends. That also holds
when not all runs fit into memory, as long as those that are due do.

**Validates: Requirements 10.4, 10.5**

### Property 21: Versions

*For any* version and number of logs in a store, the fast path serves it and reads all of it, or changes nothing in it.

**Validates: Requirements 15.2, 15.3, 15.4**

### Property 22: The mark

*For any* sequence of registrations and updates with any data, a namespace is on the fast path exactly when it was
registered with the value `true` by a release that has the fast path. No update changes that, and a refused call stores
nothing.

**Validates: Requirements 1.1, 1.2, 1.3, 1.4, 1.10**

## Error Handling

| Condition | Internal error | External status |
|---|---|---|
| `tokeira.fast_path` with another value than `true` at registration | `FastPathMark::Invalid` | `INVALID_ARGUMENT` |
| The key added or changed by an update | `FastPathMark::Fixed` | `INVALID_ARGUMENT` |
| Registration with the key, or a call for a fast-path namespace, under a controller | `FastPathMark::NeedsLoneServer` | `FAILED_PRECONDITION` |
| A refused call or field | `NotOnFastPath { feature }` | `UNIMPLEMENTED` |
| A refused command | `RefusedCommand`, recorded with the cause `FEATURE_DISABLED` | `INVALID_ARGUMENT` to the worker |
| The logs are being opened, for more than 5 seconds | `Serving::Opening` | `UNAVAILABLE` |
| The server was replaced, is stopping, can't read a log or its row, or memory and log disagree | `StopReason` | `UNAVAILABLE` |
| Unknown format or number of logs | `StopReason::UnknownFormat` | `FAILED_PRECONDITION` naming the release that can read it |
| The claim has run out | `ClaimLapsed` | `UNAVAILABLE` |
| Appends have failed for 5 seconds | `AppendsFailing` | `UNAVAILABLE` |
| DSQL refuses one change for its content | `ChangeRefused` | `INVALID_ARGUMENT` with DSQL's message. An internal change is logged and tried again by what caused it. |
| A growth limit | As in `run-growth-limits` | As in `run-growth-limits` |
| Overload, memory or tail over its bound | `StartRefusedForLoad` | As in `load-driven-admission` |
| No memory left to load a further running workflow | `NoRoomToLoad` | `UNAVAILABLE` |
| A stored run that can't be read | `LookupError::SetAside { run, why }` | `DATA_LOSS` naming the run, which the edge turns into what v1.32.0 sends, as for the normal engine |
| The store can't be read for a lookup | `LookupError::Store` | `UNAVAILABLE` |
| A run that is neither in memory nor stored | `RunNotFound` | `NOT_FOUND`, as v1.32.0 |

## Testing Strategy

**Property tests (required).** Properties 1 to 22 with `proptest`, at least 100 cases each. Properties 2 to 13, 15, 16
and 18 to 21 run the real writer, keeper, loader and deletion over the store in memory. That store takes faults: lose an
answer, fail before or after the write, refuse content, stop at a named point, and let another owner in between any two
steps. Time is Tokio's paused clock, so an hour takes no time. Property 4 also checks each step of a statement against a
small model of DSQL's snapshots, because a test in memory alone would make every statement atomic and hide the race. The
start limit's new measurement is tested with the log in memory and more work than the test's one core can do
(Requirement 13.1).

**Unit tests.** The frames and copies of each version, byte for byte, as recorded files that later releases must read.
The refusal table, one case for each call and field, with its message (Requirements 2.2, 2.3). The arithmetic of the
bounds for machines of 1, 4, 16 and 64 GiB and for unreadable memory (Requirement 13.4). `DescribeTaskQueue`
(Requirement 12.3). The circuit breaker's use (Requirement 12.4). The new migrations, which may only add tables and
indexes (Requirement 15.1).

**Integration tests.** Through the real gRPC edge with the store in memory:

- opening on the first registration, and a server without a fast-path namespace that touches no table and starts no task
  (Requirements 1.5, 1.6, 1.8);
- a fleet that refuses it (Requirement 1.7);
- every refused call and field, and the poll of a versioned worker (Requirements 2.2, 2.3, 2.4);
- the metrics, the counters shared with the normal engine, and the line that a stop writes (Requirements 16.1, 16.2,
  16.3, 16.4);
- one connection pool of the same size with and without a fast-path namespace (Requirement 13.5);
- a start on 1,000,000 finished and 10,000 running workflows, timed, with its rows counted (Requirements 10.1, 17.7);
- the CPU that storing and trimming add, and what they add to the mean wait of a change (Requirements 9.7, 17.6);
- a namespace on the normal engine that keeps answering while every append of the fast path fails (Requirement 5.7);
- a deletion pass that reads no run but those that are due (Requirement 14.7).

**Temporal's functional tests** with every namespace on the fast path (Requirement 17.8).

**On DSQL**, a few hundred workflows at a low rate, on a cluster of its own that is deleted afterwards (Requirement
17.9):

- the statements against the real tables, each with its cost and time from `EXPLAIN (ANALYZE, VERBOSE)`, added up for a
  one-activity workflow (Requirement 17.4). The test also reads each plan and fails if rows are fetched one by one;
- a full append of the keeper and a full batch of visibility records, each with its commit, a few times each;
- stops at every point with four logs, over a mixed workload (Requirement 17.1);
- two servers on one store (Requirement 17.2);
- ten idle minutes with a count of statements (Requirement 17.3);
- one start with tails at their bound, filled by a few large appends (Requirement 17.7);
- CPU and median latency beside the normal engine on one machine (Requirement 17.5).

**Placement.** Properties 1 and 22 live in `tokeira-types` and `tokeira-edge`, where their code is. Property 14 lives in
`crates/tokeira-fastpath/tests/`, where both engines can be started. The others live beside the module they test. The
tests of the statements live in `crates/tokeira-storage` with the other DSQL tests, behind the same switch.
