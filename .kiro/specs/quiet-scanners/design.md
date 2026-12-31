# Design Document: Background scanners rest when there is nothing to do

## Overview

Today each background loop looks at the store on a clock. With this design a loop looks at a part of its work when there
is a reason to: a commit wrote something there, a time has come, or the last look found work. Without a reason it only
makes a safety look, which most loops do once a minute at most.

The design in five sentences:

1. **One small rule says when to look next.** The loops share one type for it, which does no I/O and can be tested by
   itself.
2. **The store says what was written.** It knows exactly which rows a commit wrote, so it wakes the loops concerned, and
   no caller can forget to.
3. **A part rests only after a look that found no work at all.** Work that waits, fails or is under way keeps the part
   at today's pace.
4. **A wake-up brings the next look forward and nothing else.** A lost one costs time, never work.
5. **What another server may have written is looked for as today.**

Sources. The present behaviour is taken from the code on `main` after release 0.10.0. How a server finds its own work
isn't part of Temporal's API, so v1.32.0 doesn't decide it. What a client can see, such as when a timer fires, stays as
it is.

## Dependencies and Non-Goals

### Owning relationships

- [durable-deadlines-immediate-serving](../durable-deadlines-immediate-serving/requirements.md) owns the claim of a
  process running alone and the CHASM loops. This design reads whether the process is alone, and changes neither.
- [online-upgrades](../online-upgrades/requirements.md) owns the moment from which no process of an earlier release can
  be serving on the store. This design waits for it.
- [fast-path](../fast-path/requirements.md) has no loops on a clock. Its changes don't write the rows that these loops
  look for.

### Non-goals

- The CHASM loops, the claim, the leases, a fleet's look at the progress of an upgrade, and the upkeep of database
  connections. A connection is checked with a protocol message that carries no statement.
- Removal of old rows: finished batches every ten minutes, expired records of worker tasks every 30 seconds. Together
  they send about two statements a minute, and a wake-up for each written record would cost more.
- Worker compute. It is off unless an operator turns it on, and then its loops keep today's pace.
- Ticks that only read memory, such as those of the start limit. They cost no statement.
- Fewer statements for work itself, such as those that write a visibility record.

## Architecture

```mermaid
flowchart LR
    Call[Client call] --> Run[Runtime] --> Store[Store]
    Store -- commit --> DB[(DSQL)]
    Store -- "what was written" --> Wakes[Wake-ups in memory]
    Wakes --> Loop[Background loop]
    Run -- "a timer's due time" --> Loop
    Time[Due time or safety look] --> Loop
    Loop -- "look at one part" --> Store
    Loop -- work --> Run
```

A commit goes to DSQL as before. When it is done, the store notes in memory which parts it wrote rows into: a partition
of visibility records, a stream of outgoing work, a shard's sticky tasks, a task queue, the schedules. The loop of each
such part hears of it and looks. Timers keep the wake-up they have.

From this follows one rule that is easy to check: **while a part has a row that its loop could work on, the part doesn't
rest.** A new row wakes it, and a look that sees a row keeps it at today's pace until the row is gone. A row that is
only due later is remembered by its time.

### When a loop looks again

| What the last look at the part brought | The next look |
|---|---|
| It found work, failed, or was given up | As today: at the loop's pace, or by its back-off rule |
| It found nothing | One second later, or after the loop's pace if that is longer |
| It found nothing again | Twice as long after as the time before, up to one minute |

Two things bring the next look forward: a wake-up, and the next due time if the loop knows one. After such a look the
waiting times start again at one second. A look asks for due times up to two minutes ahead, and the next look isn't
planned beyond that, however long the last one took. Only the shortest distance between two looks comes first, if both
can't be kept.

A wake-up doesn't always mean "this instant". A workflow of a few steps makes about seven commits within a moment, and a
pass over the visibility records for each of them would cost more than today. So most loops keep their pace as the
shortest distance between two looks, also when they are woken. A part that has rested for longer than its pace is looked
at instantly. Timers have no such distance, as today. Outgoing work has none while every stream rests. While a stream
has work, a woken one waits for the next round, or for its turn if that round has no room for it ([Outbound
driver](#outbound-driver-cratestokeira-runtimesrcoutbounddriverrs)).

| Loop | Pace | Shortest distance after a wake-up | A look finds nothing when |
|---|---|---|---|
| Timer scanner | 200 ms | None | No timer of the shard is due |
| Outbound driver | 100 ms for 16 streams, so 1.6 s for each of 256 | None if all rest | A scan of the stream from its start has no row |
| Sticky sweep | 1 s | 1 s after the task was scheduled, as today | The shard has no pending sticky task |
| Projectors | 1 s | 1 s | The partition has no record and none waits for a retry |
| Schedule driver | 1 s | 1 s | No schedule is due and none held here has a new request |
| Workflow and activity discovery | 1 s for each queue | 1 s after the commit | The queue has no task that is due, whatever its version |

Three small loops get a simpler rule: task-queue settings, abandoned batches and namespaces. Each sends one or two
statements every second or two. Where they may rest, they look every ten seconds, and after a failed look at today's
pace. They need no wake-up, so none can be lost.

### Who may rest

| The process | Loops that rest |
|---|---|
| Runs alone, with its store in memory | All in the table |
| Runs alone on DSQL, once it has recorded this release's migrations | All in the table |
| Runs alone on DSQL, before that | Timers, outgoing work, sticky sweep |
| Runs with a controller | Timers, outgoing work, sticky sweep |

A process that runs alone holds the claim on its store. Another one waits for that claim before it writes, and the first
stops before it gives the claim up. The one exception is an upgrade, during which a process of an earlier release may
still be serving. The server already has a signal that fires when none can be left, because its writing loops wait for
the same thing.

The three loops of the last two rows look for rows that only the shard's owner writes. When a shard changes hands, its
new owner looks at everything first.

### Availability

Nothing stops answering at any time, at start or later. Serving never waits for these loops, so the first call after a
quiet night takes as long as any other. No work here grows with what is stored.

Outgoing work that isn't announced to the driver can be tried up to 100 ms later than today while other outgoing work is
waiting. If the next round has no room for it, it waits for its stream's turn, as today. The section on the outbound
driver says when that is so, and how long it takes to find a row among many others.

Three other things can get slower, each only after a fault:

- **A lost wake-up.** The work it stood for is found by the next safety look: after a second or two if the part was busy
  shortly before, and after at most a minute if it had rested for long. Today it takes one or two seconds. A wake-up is
  a note within the process. It can be lost through a defect, not through a failing network or store.
- **A crash during a batch operation.** The next process goes on with the batch up to ten seconds after the old lease of
  30 seconds has ended. Today it is one second. After a planned stop it goes on at once, as today.
- **A change of settings or of a namespace whose answer was lost.** If the store has it, this process follows within ten
  seconds. Today it takes one or two.

If somebody changes the tables by hand while a server runs alone, that server can take up to a minute to notice, where
it takes one or two seconds today.

### What an idle server sends

One server, 32 shards, one worker that waits for workflow tasks and activities of one queue. A statement that begins or
ends a transaction counts too.

| Loop | Parts | Looks today, a minute | Statements today | Statements at rest |
|---|---|---|---|---|
| Timer scanner | 32 shards | 9,600 | 9,600 | 32 |
| Outbound driver | 256 streams | 9,600 | 28,800 | 256 |
| Sticky sweep | 32 shards | 1,920 | 1,920 | 32 |
| Projectors | 4 partitions | 240 | 240 | 4 |
| Schedule driver | 1 | 60 | 120 | 2 |
| Discovery | 3 queues, the worker's sticky queue included | 180 | 420 | 3 |
| Task-queue settings, batches, namespaces | 3 | 150 | 150 | 18 |
| Old rows, the claim | - | 5 | 5 | 5 |
| **Sum** | | **about 21,800** | **about 41,300** | **about 350** |

At rest every look is one plain statement, except for schedules, where it is two. For that, the outbound driver and
workflow discovery stop opening a transaction for a look that finds nothing.

The figures are calculated from the code. A measurement on DSQL had 21,409 transactions and 120 DPU a minute. That
agrees with the first four rows and the task-queue settings, 21,420 together. The other rows didn't show in it. By the
average of that measurement, 350 looks cost about 2 DPU. Requirement 5.4 has the new figures measured.

Under the light load of Requirement 1.7, six workflows a minute, a part that had work makes about six more looks before
it is back at one a minute. For each workflow these are at most a few parts: one partition, up to three queues, one
shard's sticky tasks. Together with the passes that write the visibility records that is about 50 statements a workflow,
so about 650 a minute, well below 2,000.

## Components and Interfaces

### When to look next (`crates/tokeira-clock/src/look_times.rs`)

All the loops' crates can use `tokeira-clock`, which has no other dependency than `time`. `tokeira-projection` gets it
as a new dependency within the workspace.

```rust
/// When a loop looks at one part of its work again. It knows no store and no clock.
#[derive(Clone, Debug)]
pub struct LookTimes<T> { /* private */ }

impl<T: Copy + Ord + Add<Duration, Output = T>> LookTimes<T> {
    /// A part that nobody has looked at. It is due at `now`.
    pub fn new(pace: Duration, distance: Duration, now: T) -> Self;
    /// When to look next.
    pub fn next(&self) -> T;
    /// How far ahead `next` can be at most. A loop that reads a wall clock never waits longer,
    /// so a clock that is put back can't make a rest longer than a minute.
    pub fn longest_wait(&self) -> Duration;
    /// Whether the last look found nothing.
    pub fn rests(&self) -> bool;
    /// A look begins. It sees all that was committed before.
    pub fn begin(&mut self, now: T);
    /// The look found work, failed or was given up. The loop's own rule says when the next one is.
    pub fn busy(&mut self, next: T);
    /// The look found nothing. `due` is the next time at which there will be work, if known.
    pub fn nothing(&mut self, now: T, due: Option<T>);
    /// There is something that a look at `at` or later finds.
    pub fn wake(&mut self, at: T);
}
```

`begin` forgets the wake-ups whose time has come, since this look answers them. One that arrives during the look is
kept, and `nothing` obeys it. That closes the gap between a look that saw nothing and a commit just after it. A wake-up
for a later time is kept too.

Two wake-ups for one part can be merged into the earlier one. If the later one's row is committed after that look
begins, it wakes the part again. If it is committed before, the look sees the row, and the part stays busy. If the look
passes over it because it isn't due yet, that look or a later one reports its due time. This is why each look at work
that can lie in the future also returns the next due time: timers, schedules and activities.

**A look returns that time only if it is at most two minutes ahead**, on both stores alike (`LOOK_AHEAD`). A part never
rests for longer than a minute, so a time further away wouldn't change the next look, and a later look finds it. The
limit is there for the cost. Even for one row DSQL reads a page of about 100 index entries (0.019 DPU). A range without
any costs 0.001 DPU, and most ranges are empty then.

The two minutes count from the beginning of the look, and the rest counts from its end. So `nothing` plans the next look
no later than the end of the range that the last one asked for. Then neither a look that takes long nor a clock that
jumps ahead during it can hide a due time. If that range ends before the shortest distance to the next look is over, the
distance comes first, and work that is due in between waits for its end. With a range of one minute alone, every look
would cut the rest after it short.

### What the store tells (`crates/tokeira-storage/src/wakes.rs`)

```rust
/// Tells this process's loops what this process's commits have written.
#[derive(Debug)]
pub struct StoreWakes { /* private */ }

/// The parts that one transaction has written rows into. The functions that write the rows fill it.
#[derive(Debug, Default)]
pub(crate) struct Written { /* private */ }

impl StoreWakes {
    /// Called once the transaction is over, unless it certainly wrote nothing. Called earlier too if the answer to the
    /// commit takes longer than a tenth of a second or the caller goes away before it.
    pub(crate) fn tell(&self, written: Written);
    /// Wait until a visibility record was written into `partition`.
    pub async fn image(&self, partition: u32);
    /// Wait until sticky tasks were written for runs of `home`. Returns when the first of them was scheduled.
    pub async fn sticky(&self, home: ShardId) -> OffsetDateTime;
    /// Wait until a schedule was written.
    pub async fn schedule(&self);
    /// Wait until rows of outgoing work were written, and take the names of their streams.
    pub async fn outgoing(&self) -> BTreeSet<(ShardId, OutgoingStream)>;
    /// Wait until tasks were written, and take their queues, each with the time from which
    /// the first of them can be found.
    pub async fn queues(&self) -> HashMap<DiscoveryRange, OffsetDateTime>;
}
```

| Row | Written by | Part |
|---|---|---|
| Visibility record | `insert_projection_log`, the deletion of a run | Its partition |
| Workflow task | `workflow_dispatch::write` | Its queue. For a sticky task, the shard |
| Activity task | `activity_dispatch::upsert` | Its queue, from the time when the task is due |
| Outgoing operation | `write_operation_row` | The shard and the kind of operation |
| What a closed run leaves behind | `insert_intent`, the splitting of a large batch | The shard's stream of these |
| A prepared run that is published | The publication of a preparation | The shard's stream of these |
| Schedule | Every statement that sets when a schedule is due | The schedules |

- **Why the store.** The runtime commits runs from more than ten places. If each had to wake the loops, one would be
  forgotten some day, and the only sign would be work that is a minute late. The store writes each kind of row in one or
  two places.
- **When it tells.** After the commit has succeeded, and also when its outcome is unknown, because the rows may be
  there. A commit that was certainly refused, because it lost against another one or was too large, has written nothing
  and tells nothing.
- **A commit whose answer takes longer than a tenth of a second.** The store may have applied it already, and only the
  answer is late or lost. A loop that never rests would find the rows meanwhile. So the loops are told before the
  outcome is known, every 100 ms from the first 100 ms on, and once more when the answer comes. While an answer is
  outstanding, the parts of its commit are therefore looked at as often as parts with work. DSQL normally answers within
  10 to 40 ms, so as a rule this costs nothing. A certain refusal adds no wake-up, and the loops have looked in vain.
  Two loops don't wait for the first of these wake-ups, because 100 ms can be too late for them: the timer scanner for a
  timer that is due before it, and the outbound driver. Their sections say what they do.
- **A caller that goes away during the commit.** Nobody reads the answer then. The store may have applied the commit
  already, or it may do so seconds later. So the names stay with the connection. The loops are told when the caller
  goes, every 100 ms while the connection settles, and once more when it has settled, or when it is closed because it
  didn't settle within five seconds.
- **A commit that is applied even after that.** It is found by the looks that follow the last wake-up: each waits longer
  than the one before, first one second, then two, then four. So it can be found later than today by about as long as it
  came after the closing, and never by more than a minute. If the store refuses the commit after its caller has gone,
  the loops look in vain.
- **A row that is written again as it was.** Every commit of a run with a waiting workflow task writes the task's row
  again, and so does a repair. Neither asks what was there, because no earlier row may decide what is delivered. So the
  task names its queue, or its shard if it is sticky, whether or not it changed. That costs one look, at the start of a
  server, which looks at every part then anyway, or at a run that is changing.
- **Nothing is lost between two looks.** Tokio's `Notify` keeps one permit if nobody waits, and the streams stay in the
  set until they are taken. A loop that is busy doesn't have to listen. It hears of it when it begins to rest, at the
  price of one more look.
- **Both stores.** The store in memory tells the same. Where a test runs several servers on one store in memory, each
  gets a handle with its own `StoreWakes`, because a real server never hears of another one's commits.
- **Cost.** A commit adds one or two atomic operations, and a short lock if it wrote a task or outgoing work. Where a
  loop can never rest, as most can't in a fleet, nothing is noted for it.

A renewed claim or lease and a change on the fast path write none of these rows, so they wake nothing.

### Timer scanner (`crates/tokeira-runtime/src/scanner.rs`)

- Each shard gets a `LookTimes`. The common full pass every 200 ms goes away.
- A look reads the timers that are due within 200 ms, at most 100, as today. The same statement also returns the time of
  the first timer in the two minutes after those, from an index with `LIMIT 1`. The loop waits for exactly that time. A
  timer further away is found by a later look, because no shard rests for longer than a minute.
- The loop waits by the wall clock, because timers are due by it. That clock can jump ahead while the loop waits. So
  every 200 ms, today's pace, it compares its clock with the time of the next look. That asks the store nothing.
- The clock can also be put back while a shard rests. A small step can't be told from a look that was planned that far
  ahead, and several of them could put the look off again and again. So a rest also ends by a clock that nobody can put
  back, at most a minute after the last look.
- `TimerWake` stays. A committed timer that is due before the planned look moves it. One that is due later is only
  remembered and costs no look.
- Today a timer is announced only if the commit's answer arrives. It must be announced also if the outcome is unknown,
  because the timer may be stored. If it isn't, the announcement costs one look.
- While the answer to any commit that writes a timer is outstanding, the timer is announced every 100 ms, by the same
  rule as above, and also at its own time if that comes before the first of these. A look notes when it found a timer
  due, and history gets that time. So a timer whose commit is answered late still fires at its time, and before a signal
  that comes after it. If the store applies the commit only after the timer is due, the next announcement finds it.
- That promise has a limit, as it has today. A due timer waits in its run behind the commit without an answer, and the
  loop takes up nothing else until the timer has gone through. Meanwhile timers of other runs, and a second one of the
  same commit, can come late, and after a signal that came after their time.
- A shard with a full page, or with a timer whose command failed, keeps today's pace. Failed timers are tried again
  after 200 ms, as today.

### Outbound driver (`crates/tokeira-runtime/src/outbound/driver.rs`)

- Each stream gets a `LookTimes` next to its place in the scan. A round goes through the streams in today's order,
  passes over those that aren't due, and visits at most 16, each of them once. A visit can read a second page, as today.
- Rounds have one clock. The next one begins 100 ms after the start of the last, whatever led to that one and however
  long it took, unless a point below brings it forward. A stream with work comes to its turn once in a full circle over
  all streams, which takes 1.6 s with 256.
- A stream can have more rows than there are places for their attempts. Its next rows don't wait for the clock. Once an
  attempt has settled and left a place that the stream can take, the rounds follow each other 10 ms apart until the
  stream has had its turn. The order stays, and the streams at rest that it passes over cost no statement, so the circle
  only turns faster. The turns of other streams with work come sooner then too, up to ten times as often, as they do
  today in the rounds after commits. The distance keeps quick attempts from starting one round after the other. An
  attempt that failed brings no round forward, and neither does a stream that couldn't be read. So work whose peer or
  whose store doesn't answer causes no rounds of its own.
- A stream rests after a scan from its start to its end has found no row. The scan begins with a statement that asks for
  the last row. It becomes a plain one, and a transaction is opened only if there is a row. So an empty stream takes one
  statement instead of three. The last row only says how far the scan goes, and later pages are read in transactions of
  their own already.
- A row whose call failed waits in the store for its next attempt. It keeps its stream at today's pace, so Requirement
  3.1 holds without a rule of its own. However many such rows there are, they cause no more rounds than today.
- What a commit announces is still tried at once and without a read. Retries, circuit breakers and moved shards work as
  today. The next points are about rows that aren't announced, such as those of a commit whose answer was lost.
- If every stream rests, the streams that a commit names are visited at once, also shortly after the last round. If the
  places leave no room for such a visit, they wait until there is some, or for their turn. If there are more of them
  than one round can visit, the next one follows at once. That ends, because a visit answers what has named its stream,
  and a stream that is found to have work doesn't rest any more.
- If a stream has work, those that a commit names are visited with the next round, up to 100 ms later, before their
  turn. That holds for those at rest and for those that have work themselves. Such a visit is one more. The stream's
  turn stays where it was in the order, and the scan goes on where it had stopped.
- The first wake-up of a commit whose answer is late can come just after a round, and the next round may have no room.
  So a round doesn't wait for it. It also visits the streams of the commits that have waited for their answer for 50 ms,
  and so does each later round until the commit is over. It leaves out a stream whose last visit is less than 100 ms
  ago. Otherwise the rounds would follow each other without a pause if more such streams rest than one can visit, and
  those for a backlog would each visit them. A visit that comes too soon and finds nothing puts the next one off by
  those 100 ms and no longer. DSQL normally answers within 40 ms, and such a commit costs no visit before its answer. A
  row whose commit was sent less than 50 ms before a round and isn't answered by then waits for the next round, up to
  150 ms in all.
- A visit before the turn must not take the places for attempts that a stream with work needs at its turn. The streams
  of a shard share eight. If one of them has work, a visit before its turn leaves two free, as announced work does, and
  both take from the same six. Two can be too few for a stream with more rows, if the attempts in the other six go on
  past its turn. The rest of its rows then wait for the first turn at which places are free. Today they wait in the same
  way if another stream's turn comes first and takes all eight. Once a stream has left rows behind for want of places,
  no stream of its shard is visited before its turn, itself included, until a turn of that stream leaves none behind.
- Nor is a stream visited before its turn while fewer than 16 of the 32 places for all shards are free, so that eight
  are left for a shard after the visit. That holds as well if every stream rests as the round begins, because a row that
  only the order comes to may be there all the same. It also holds for each second page of such a visit, because the
  first pages of the round come before it and take places. If too few are free, the scan stays where it is, and the page
  is left for a later round or for the turn. The places that these visits take count with those of announced work, of
  which there are 24 in all, also in a shard that was at rest. And a round makes no more than 16 visits. The order comes
  first. If every one of its next 16 streams has work, the round has no visit left for others. The wake-up of a stream
  that isn't visited stays. A later round visits it, at its turn at the latest, which comes within a full circle.
- In a stream with work the new row can lie on any page. As today, a scan ends at what was the last row as it began, so
  the one under way may not have the new row, and only the next one is sure to have it. After a commit the stream is
  therefore visited in each round until a scan that began after the commit has ended. So one wake-up costs at most the
  pages of two scans, spread over as many rounds. If 40 rows wait in the stream, that is 11 visits in 1.1 seconds. With
  its turns alone, 11 visits take 18 seconds on a server with 256 streams.
- A commit that is answered in time gives one wake-up. One without an answer gives one every 100 ms until it is over,
  and a round counts it as well if the stream's last visit is 100 ms ago. So each such commit costs its streams ten
  visits a second until then, however fast the rounds follow each other, and one more before the first wake-up. After
  that a stream with work is visited until two more scans have ended. If all rows of a stream fit on one page, each of
  these visits is a whole scan: an answer that takes 900 ms costs ten of them. A page with rows takes three statements,
  and the first of a scan one more. A row that nobody can read yet is looked for in the same way.
- If commits write into a stream all the time, each asks for a scan of its own. The stream is then visited once in each
  round and no more. There are ten such visits a second at most, also while the rounds follow each other faster for
  another stream. Of all that wait for a visit before their turn, the one comes first that has waited longest since the
  commit, or since its last visit if that was later. So a long stream keeps no other from its visits.
- If a visit fails, on its first page or its second, the stream waits for its turn. If its shard has no place to spare,
  it waits for a round in which there is one, or for its turn. Neither brings a round forward. What the commit has asked
  for stays: once the stream can be read, it is visited in each round again until that scan has ended. If the last scan
  finds no row at all, the stream rests.
- A failed call to a worker is written back with the time of its next attempt. That is a commit, too, so its stream is
  visited in the next rounds. This costs reads, but nothing is tried sooner.
- Today each commit that hands out a task is followed at once by a round over the next 16 streams, whatever it wrote. A
  server with one or two shards has no more than 16, so it reads the stream's next page at once. From now on it can take
  up to 100 ms longer while a stream has work. A server with more shards reads the page at its stream's turn today. From
  now on it reads it with the next round if there is room, and otherwise at its turn. Today the rounds after commits
  bring that turn forward when there are many of them, below the 1.6 s with 32 shards. From now on only a stream with
  more rows than places does. In return no commit starts a round that reads what nobody has written.

The model of the driver's order (`spec/tla/42_outbound_discovery.tla`) gets resting streams, wake-ups and visits before
the turn. It must show that a row in a resting stream always has a wake-up under way, and that no visit before a turn
moves the turn of any stream.

### Sticky sweep (`crates/tokeira-runtime/src/workflow_delivery/sweep.rs`)

Each shard's task rests by a `LookTimes`. A committed sticky task wakes it for one second after the task was scheduled,
because the sweep leaves younger tasks to the ordinary delivery. The wake-up carries that time. So a task whose commit
is answered late, or never, is offered as early as today, also if its worker's queue takes it for two seconds only. If
such a task can be read only after that look, the next one finds it at most a second later, which is the sweep's pace
today as well. While a sticky task is pending, the sweep keeps its pace.

Every sticky task wakes it, not only one that couldn't be handed over. Another server can accept a task and then crash.
The first server never learns of that, and only its own sweep finds the task again.

### Projectors (`crates/tokeira-projection/src/projector.rs`)

A pass that found nothing and has no failed record to retry lets the partition rest. After any other pass the pauses are
those of today. A written record starts a pass, but not within a second after the last one ended. A record committed
just after an idle pass is therefore written within a second, as today, and one that ends a long rest is written at
once.

In a fleet a record can come from another server, so the projectors keep today's pace there.

### Schedule driver (`crates/tokeira-runtime/src/schedule/driver.rs`, `crates/tokeira-storage/src/schedule.rs`)

```rust
/// What a look has found.
pub struct DueSchedules {
    pub found: Vec<FoundSchedule>,
    /// How long until the next one is due, by the store's clock. `None` if none comes due
    /// within two minutes.
    pub next_in: Option<Duration>,
}

async fn due_schedules(&self, owner: &str) -> Result<DueSchedules>;
```

The statement that finds the due schedules also returns, for each of the 16 buckets, the first time in the two minutes
after now, by the store's clock. It reads it from the same index with `LIMIT 1`, so a look still sends two statements
and its cost doesn't depend on how many schedules there are. No migration is needed.

The loop measures the wait on its own monotonic clock, as it does for all times of schedules. The time of a schedule
that this server holds is the end of its lease. A look at that time finds nothing, because the lease was renewed.

### Discovery (`crates/tokeira-runtime/src/discovery.rs`, `activity_discovery.rs`)

- The registered queue keeps a `LookTimes` in place of the time of its next pass. The rules for reading on while polls
  want more tasks stay as they are.
- A queue rests only if the whole pass saw no row. A task that is offered already, or that belongs to a version nobody
  polls for, keeps the queue at today's pace. So a change of the current version is noticed as fast as today.
- A committed task wakes its queue for one second later, or for one second after its due time. The row carries the same
  namespace, queue and version that discovery looks by, so the store can name the queue. In the ordinary case the task
  is long gone by then, because it was handed over directly.
- This also covers a task that was never offered: after a reset, after a failure on the way to the task queue, and after
  a commit whose answer was lost. Discovery finds these today as well, within about a second.
- An activity that waits for its next attempt is stored with its due time, and the wake-up carries that time. A look at
  activities also returns the next due time in the two minutes after now, from the same index with `LIMIT 1`.
- The first page of workflow tasks is read by one plain statement, as those of sticky tasks and activities are already.
- A queue without a waiting poll isn't looked at, as today. Its next look stays due, so the first poll that comes gets
  it at once. A name that no poll has registered is dropped when the loop takes it.

### Settings, namespaces and abandoned batches

- All three look every ten seconds where they may rest, and at today's pace after a failed look and everywhere else.
- **Task-queue settings and namespaces.** Where nobody else writes, the copy in memory is right already, because this
  process's own writes change it. The look is there for a write whose answer was lost.
- **An old copy must not win.** A refresh of the settings can read before a local write and end after it, and the
  answers to two local writes can come in another order than their commits. So the copy goes by the revision that is
  stored with each queue's settings. A local write and a refresh both put an entry in only if its revision is newer than
  the one that is there. An entry that the refresh doesn't find is removed only if no local write put it there since the
  refresh began. Each queue is judged by itself, so a write to one of them never costs another its refresh.
- **Abandoned batches.** The first look is at the start of the process, as today.

### Who may rest (`crates/tokeira-engine/src/lib.rs`)

The loops that rest only in a process running alone get a token, `may_rest`. For a process with a controller it never
fires. For one that runs alone it is the token that fires once this release's migrations are recorded, and for a store
in memory that one has fired from the beginning. Until it has fired, such a loop calls `busy` with its pace after every
look, and the three small loops keep their pace.

### Metrics

| Name | Labels | Meaning |
|---|---|---|
| `tokeira_background_loop_looks_total` | `loop` | Looks that a loop has made |
| `tokeira_background_loop_parts_resting` | `loop` | Parts of a loop that rest now |

`loop` is one of `timers`, `outgoing`, `sticky`, `visibility`, `schedules`, `workflow_tasks`, `activity_tasks`,
`task_queue_settings`, `batches` and `namespaces`. The names are in `tokeira-observability`. A part that goes away, with
its shard for example, no longer counts as resting.

## Data Models

Nothing new is stored, and no stored form changes. In memory:

| What | Where | Size |
|---|---|---|
| `LookTimes` | One for each part of each loop | A few times and durations |
| `StoreWakes` | One for each process | One notifier for each partition and each shard, and at most one entry for each stream and for each queue written to since the loop last looked |

All of it is gone when the process ends. The next one begins with a look at everything.

## Feature Interactions

- **Workflow pause and activity pause:** not affected. What a paused run may do is decided by its state. When it is
  resumed, the commit writes the rows, and the store wakes the loops.
- **Sticky queues:** see the sticky sweep. When a commit moves a sticky task to the normal queue, it writes the row
  anew, and that wakes the normal queue.
- **Transient and speculative workflow tasks:** a speculative task has no row, so no loop looks for it. A transient task
  is stored like any other.
- **Buffered events:** a call or signal that waits behind a started workflow task gets its row with the commit that ends
  the wait, and that commit wakes the stream.
- **Reset:** the new run's rows are written by the commits that prepare and publish it, and wake their parts. Its first
  workflow task is offered to nobody today and is found by discovery. That stays so, and takes no longer. Its timers are
  announced after the publication, as today.
- **Continue-as-new, retries and cron:** the next run is written with the close or right after it. Both are commits of
  this store.
- **Closed runs:** what a close leaves for other workflows is written with the close and wakes its stream. Kept runs
  leave no row that a loop looks for.
- **Worker deployments:** see discovery. A task of a version without workers keeps its queue at today's pace.
- **Shard takeover:** the new owner starts with new `LookTimes`, so every part is due at once.
- **In-process upgrade:** until this release's migrations are recorded, only the three loops of the fleet's column rest.
- **Fast path:** its changes wake nothing. A server whose workflows all run there is idle for these loops.

## Correctness Properties

*A property is a statement that holds across all valid executions: the bridge between a specification people can read
and a guarantee a machine can check.*

### Property 1: When the next look is

*For any* sequence of looks, their outcomes, wake-ups and due times, the next look SHALL be the one that the table under
"When a loop looks again" gives. It SHALL never be later than the known due time or a pending wake-up allows, nor more
than a minute after the last look, nor nearer to it than the loop's shortest distance, unless the loop's own rule for
work says so. A wake-up that arrives during a look SHALL lead to another look.

**Validates: Requirements 1.1, 1.2, 1.3, 2.2, 2.3**

### Property 2: What is written wakes its part, and nothing else

*For any* sequence of commits on either store, each row that a loop could find after a commit and not before it, or that
becomes due later, SHALL belong to a part that the commit named, with a time at most one second after the row can be
worked on. Each named part SHALL have such a row, a changed one, or a waiting workflow task that the commit or a repair
wrote again: that one names its queue whether or not it changed. The same SHALL hold for a commit whose outcome is
unknown to the caller, if it was applied. A commit whose answer takes longer than a tenth of a second SHALL be told of
before its outcome is known. A commit whose caller learnt within that time that it was certainly refused, a renewed
claim or lease and a change on the fast path SHALL name nothing. A certain refusal after that time SHALL add no wake-up.

**Validates: Requirements 1.4, 1.5, 2.1**

### Property 3: Nothing is later than today

*For any* workload, run twice in simulated time, once with resting loops and once with loops that never rest, each timer
SHALL fire, each schedule SHALL run, each task SHALL be found, each outgoing call SHALL be tried and each visibility
record SHALL be written no later in the first run than today's bound for that kind of work. The same SHALL hold if
commits are applied and their answers are lost.

**Validates: Requirements 2.1, 2.2, 2.4, 2.5**

### Property 4: Trouble keeps the pace

*For any* loop and any sequence of failing looks, failing calls and refused tasks, the part concerned SHALL be looked at
by today's pace and back-off rules until a look succeeds and finds nothing. The other parts SHALL go on resting.

**Validates: Requirements 1.4, 3.1**

### Property 5: A new owner looks at everything first

*For any* point at which a process is stopped or a shard changes hands, the process that follows SHALL look at every
part before that part rests, and all work that was committed SHALL be done.

**Validates: Requirements 3.2, 3.4**

### Property 6: Lost wake-ups cost time only

*For any* set of dropped wake-ups, on one server and in a fleet, all work SHALL be done. A piece of work whose wake-up
was dropped SHALL be found by the next safety look at its part.

**Validates: Requirements 3.3, 5.3**

### Property 7: Only what may rest does

*For any* process with a controller, and any process alone that hasn't recorded its release's migrations, the time
between two looks of a loop that the fleet's column doesn't mark SHALL never exceed today's pace. What another server
wrote SHALL be found within that time.

**Validates: Requirements 4.1, 4.2**

### Property 8: A quiet server sends little

*For any* number of stored runs, open and closed, an idle server with 32 shards and one waiting worker SHALL send fewer
than 500 statements a minute, and the same number for few runs as for many. With one workflow of one activity every ten
seconds, its loops SHALL send fewer than 2,000.

**Validates: Requirements 1.6, 1.7, 1.8, 5.2**

### Property 9: The metrics tell the truth

*For any* run of the loops, the exported number of looks SHALL equal the looks that the store received, and the exported
number of resting parts SHALL equal the parts whose last look found nothing. One of the three small loops SHALL count as
resting while it looks every ten seconds.

**Validates: Requirements 5.1**

## Error Handling

No error of this feature reaches a client.

| Condition | What happens |
|---|---|
| A look fails or takes too long | The part keeps today's pace or back-off. The failure is logged and counted as today |
| The store is down | Every look fails, so each part that is looked at goes back to today's pace. A part that rests finds out at its next look |
| A commit's outcome is unknown | Its parts are woken and its timers announced. If it wrote nothing, that costs a look |
| A wake-up is lost | The next safety look finds the work |
| An outgoing call or a handover fails | Its row stays and keeps its part at today's pace |
| The wall clock is put back | No wait gets longer than `longest_wait` |
| The wall clock is put forward | Timers are due earlier, as today. A shard at rest notices within 200 ms |
| The process is stopped | The loops end at once, whether they rest or not |

When a store that was down answers again, a resting part is not behind: it had no work when it went to rest, and every
commit since then has woken it.

## Testing Strategy

- **Property tests, at least 100 cases each.** Property 1 in `tokeira-clock`, against a model that keeps the whole
  sequence. Property 2 in `tokeira-storage`: it compares what each loop's read returns before and after a commit, for
  the store in memory in every test run and for DSQL in the live tests with a few dozen commits. Properties 4 and 7 in
  the crate of each loop, with a clock that the test moves.
- **Simulation.** Properties 3, 5 and 6 in `tools/simulation`, on one server and in a fleet. For Property 3 each piece
  of work keeps to the bound of its kind in both runs. The store in memory records when each loop looked and what it
  met. So a piece of work is judged by when its loop met it and by when it was done after that, and one look that is
  left out fails the run. Answers are lost, and also held back while the rows are in the store already. Wake-ups go
  through the hint gate that the tests have (`tokeira_storage::test_hooks::HintGate`), which can drop or delay each of
  them. The tests fail if a wake-up exists that the gate doesn't see. The tests of the loops in their own crate let one
  wake-up through at a time.
- **Counting.** Property 8 with the store in memory and ten simulated minutes, idle and under the light load, with no
  run stored and with 10,000. The store's test hook sees each call. A table gives the number of statements behind it,
  those that begin and end a transaction included, and a live test compares that table with what DSQL receives. Property
  9 in the same tests.
- **The model of the driver's order** in `spec/tla`, checked as part of the ordinary run.
- **Plans.** The three statements that also return the next due time join the tests that check how DSQL reads each look
  (`crates/tokeira-storage/src/dsql/look_plan_tests.rs`).
- **Examples.** A timer that is due in the 59th second of a rest. A schedule that comes due while the loop rests, and
  one created for the next second. A task that is offered while no worker waits, with a poll 20 seconds later. A reset
  on a queue that has rested for a minute. A commit that is applied and answers with an error, once with a timer, once
  with a workflow task and once with an activity that is due later. A refresh of the settings that overlaps a local
  write. A batch whose lease lapses.
- **Measurement on DSQL.** One idle server for ten minutes on a build without this feature and ten minutes on one with
  it, with the server's own count of statements (`tokeira-observability`, `statement_accounting`) and DSQL's count of
  DPU. It is run once, with its cost estimated beforehand.
