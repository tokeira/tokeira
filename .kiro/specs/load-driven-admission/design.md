# Design Document: Admission That Follows Load

## Overview

The engine measures how far behind it is falling, once a second, and limits new-run starts only when a
measurement shows overload. Three pieces do this:

1. **Measurements.** Five load signals are recorded as the work happens: how long a task at the back of the
   runtime's queue waits for its turn, how long a run with work waits for an activation slot, how long a DSQL
   commit takes, how long a commit or a read waits for a DSQL connection, and how many DSQL commits fail. Work
   that has not ended counts too, so an engine that is stuck stops reading as healthy once two pieces of work of the
   same kind hang.
2. **The start limit.** Once a tick, a deterministic rule reads the signals and the tick's start counts and
   decides whether the limit is open, set, cut, held, raised or reopened. A token bucket applies the limit.
   The rule sets a limit only when a signal stays above its target for longer than one short stall can hold it
   there, and only when starts are fast enough to be the cause.
3. **The check.** Where a client's start is about to create a run, after the id and conflict policies and
   before anything is written, the runtime asks the start limit for a place. Without one, the start gets the
   overloaded refusal.

Task polls lose their count. The poll gate holds a place only when the operator sets the emergency poll cap,
and a poll over the cap is refused at once.

Sources:

- **Wire shape** follows Temporal server v1.32.0: `ErrCacheFull` for a refused start
  (`common/cache/lru.go @ v1.32.0`), `ErrNamespaceCountLimitServerBusy` for a poll over the cap
  (`common/rpc/interceptor/concurrent_request_limit.go @ v1.32.0`), and the multi-operation failure for a
  refused start leg (`service/history/api/multioperation/api.go @ v1.32.0`). All three are the same at
  v1.31.0.
- **When to refuse** follows Tokeira's own measurements (see [requirements](requirements.md), *Measured*):
  CPU ran out first, and the commit step rose only from 16.0 to 22.5 ms on the way. So the scheduling-delay
  signal is expected to carry the cut on a CPU-bound engine, and the DSQL signals carry it when the store falls
  behind.

## Dependencies and Non-Goals

### Owning relationships

- [configuration-foundation](../configuration-foundation/design.md) owns `EmergencyConfig`, its
  `StartAdmission` enum and config validation. This design reads `emergency.start_admission` and
  `emergency.cap_poll_admission` once, at startup.
- [grpc-edge-transport](../grpc-edge-transport/design.md) owns the error mapper and the poll gate. This design
  adds one mapping, for the start refusal, and reshapes the gate as that spec's Requirements 3.5, 3.7 and 7.3
  now say.
- [lane-run-concurrency](../lane-run-concurrency/requirements.md) owns the lanes, their activation slots, the lane
  budget and its overloaded refusal. All stay as they are. The start refusal reuses the refusal's wire shape, and
  the lanes record how long a ready run waited for a slot.
- [api-conformance-multi-operation](../api-conformance-multi-operation/requirements.md) owns how a failed start
  leg is reported. A start leg refused for load is reported the same way.
- `tokeira-storage` owns DSQL connection permits and the commit path. It records the three DSQL measurements;
  the runtime reads them.
- [dsql-healthy-connections](../dsql-healthy-connections/design.md) owns when an operation waits for a
  connection and how the classes take turns (its *Class admission*). A node's connections are one pool without
  reserves, so a wait means that every connection the node holds is in use. There, the lookup of a start's search
  attributes is a `read`, and the visibility writer's own lookups stay `projection`. This design adds what is
  recorded about a wait, and depends on no class's share.

### Non-goals

- Sharing the start limit fairly between namespaces.
- A memory budget for parked polls or for closed runs held in memory.
- Delivery-broker and sticky tuning, projection pace, autoscaler signals.
- Which callers a lane refuses first as it nears its budget (lane-run-concurrency's open decision).
- Any exchange of load between engine processes. Each process decides alone.
- Any change to `tokeira-kernel` or `tokeira-chasm`, and any new dependency.

## Architecture

There are two paths. The **decision path** runs once a tick, off every request: it drains the measurements,
works out each signal's value and target, and moves the start limit. The **admission path** runs once per
client start that is about to create a run: one call to the start limit, which answers at once.

```mermaid
flowchart LR
    subgraph Record["Recorded as work happens"]
        Probe["Scheduling-delay probe<br/>(runtime)"]
        Slot["Wait for an activation slot<br/>(lanes)"]
        Commit["DSQL commit time and outcome<br/>(storage)"]
        Permit["DSQL permit wait<br/>(storage)"]
    end
    Record --> Tick["Tick loop, once a second<br/>(runtime admission)"]
    Tick --> Limit["StartLimit<br/>rule + token bucket"]
    Tick --> Report["Gauges, decision counter,<br/>log line"]
    WF["StartWorkflowExecution<br/>SignalWithStart<br/>ExecuteMultiOperation start leg"] -->|"new-run point<br/>(runtime lifecycle)"| Limit
    SA["StartActivityExecution"] -->|"CHASM create initializer<br/>(edge activity bridge)"| Limit
    Limit -->|"no place"| Refusal["Overloaded refusal<br/>RESOURCE_EXHAUSTED<br/>SYSTEM_OVERLOADED / SYSTEM"]
    Polls["Task polls"] --> Gate["Poll gate<br/>(emergency cap only)"]
    Gate -->|"over the cap"| PollRefusal["Concurrent-limit refusal<br/>CONCURRENT_LIMIT / NAMESPACE"]
```

In mode `off` the engine builds no start limit, no probe and no tick loop, and no start consults anything.
In mode `shadow` everything runs, but the start limit answers yes to every start and counts the ones it would
have refused.

## Components and Interfaces

### Latency histogram (`tokeira-observability`)

A fixed-size histogram of atomic counters that any crate can record into and the tick loop drains. It lives in
`tokeira-observability` because both `tokeira-storage` and `tokeira-runtime` already depend on it.

```rust
/// Durations recorded on hot paths and drained once a tick. Values are kept in
/// microseconds with eight buckets per doubling, so a reported value is at most
/// 12.5% above the true one. Values from about 67 s upwards share the last bucket.
pub struct LatencyHistogram { /* about 200 AtomicU64 counters */ }

impl LatencyHistogram {
    pub fn new() -> Self;
    /// One relaxed atomic add. Never blocks, never allocates.
    pub fn record(&self, duration: Duration);
    /// Moves every count into `counts` and zeroes the histogram.
    pub fn drain_into(&self, counts: &mut [u64; LatencyHistogram::BUCKETS]);
    /// The upper bound of the bucket holding the sample at rank ⌈0.99·n⌉, or None for no samples.
    pub fn p99(counts: &[u64; LatencyHistogram::BUCKETS]) -> Option<Duration>;
    /// The upper bound of the bucket `duration` falls in: the value `p99` answers for a sample of that length.
    pub fn bucket_end(duration: Duration) -> Duration;
}
```

A sample recorded while a drain is under way lands in this tick or the next. Either is correct: each sample
is counted once.

### Work in progress (`tokeira-observability`)

```rust
/// One kind of work that a latency signal measures: how long each piece took, and when each one still under way
/// began. Times come from Tokio's clock, so paused-time tests see them move.
pub struct WorkTimes { ended: LatencyHistogram, under_way: Mutex<BTreeMap<Instant, usize>> }

impl WorkTimes {
    /// Starts timing one piece of work. Dropping the timer ends it, however the work ended: done, failed or
    /// given up.
    pub fn begin(self: &Arc<Self>) -> WorkTimer;
    /// Records a piece of work that ended as it began, without the lock.
    pub fn record(&self, duration: Duration);
    /// Moves what ended since the last call into `counts`.
    pub fn drain_into(&self, counts: &mut [u64; LatencyHistogram::BUCKETS]);
    /// Adds the time so far of everything under way to `counts`.
    pub fn add_under_way(&self, now: Instant, counts: &mut [u64; LatencyHistogram::BUCKETS]);
}
```

A timer records its time first and then leaves `under_way`. A tick that falls between the two counts that piece
twice, for that one tick, and never misses it. The lock is held for one insertion or removal, or for one pass over
the map each tick. Commits and queued waits, the two kinds of work that use it, take far longer than that.

### Storage measurements (`tokeira-storage`)

```rust
/// The DSQL measurements the runtime's start limit reads. One per DSQL director.
pub struct StorageSignals {
    pub commit_time: Arc<WorkTimes>,
    pub permit_wait: Arc<WorkTimes>,
    pub commits: AtomicU64,
    pub failed_commits: AtomicU64,
}
```

- `DsqlConnectionDirector` creates one `StorageSignals` and exposes it as `signals() -> Arc<StorageSignals>`.
- `ClassAdmission::acquire` records the wait of every operation of class `commit` or `read` into `permit_wait`:
  - A connection granted at once records a near-zero wait. Without those, the p99 would be that of the slow
    waits alone.
  - A wait that has not ended counts with its time so far (Requirement 3.13). A pool in which nothing ends would
    otherwise record no wait at all.
  - A wait the caller gives up records the time it lasted (Requirement 3.11). In an overload the longest waits
    are the ones clients time out of. Left out, the signal would look healthiest when no one is served.
- **Why only `commit` and `read`** (Requirement 3.12). A start looks up its search attributes, reads the workflow
  id's current run and commits the new one. Each class has its own line for connections, first come, first served,
  so the waits in those two lines are the waits the start itself would have. A backlog of `projection`,
  `maintenance` or `control` work can wait for seconds in its own line while a start is served at once, and
  refusing the start would not shorten it. If such a backlog slows commits and reads too, their own waits show it.
- One measurement covers both classes. A start needs both, and one p99 over them rises as soon as 1 in 100 of
  their waits is long.
- The class histogram `tokeira_dsql_class_permit_wait_duration_seconds` records the same waits for all five
  classes, given-up ones included, each under its `class` (Requirement 7.11).
- **What a commit is** (Requirement 3.17). Six functions make the durable commits of runs and standalone
  activities, and each times its own, once:
  - `do_commit_guarded`: one run's transition. A bundle commit runs through it, and its wrapper times nothing.
  - `do_commit_transition_pair`: a closing run and its successor in one commit, as for continue-as-new, a retry, or
    a start that terminates the running workflow.
  - `do_commit_successor_fallback`: a closing run and the reservation of its successor, where the two together are
    too large for one commit.
  - `do_publish_preparation`: the one commit that makes a run visible after its parts were written on their own.
    Writing the parts is not timed. Their waits for a connection count, as those of every `commit` operation do.
  - `persist_new_execution` and `persist_dirty`: the creation and each change of a standalone activity. Without
    them, a node that runs only standalone activities would have no commit time.
- The time runs from the repository call to its outcome, so it includes the commit's wait for a connection. A
  commit under way counts with its time so far.
- Each outcome adds one to `commits`, and an `error` one to `failed_commits`. A serialization conflict and a lost
  lease fence are not failures here: the first is contention on one key, the second is ownership moving. Neither
  says the engine is overloaded.
- Both repositories take the signals from the director they already hold.

The in-memory store records nothing. An in-memory engine has the two signals that need no store: the scheduling
delay and the wait for an activation slot. The other three have no measurement, so they never show overload.

### The wait for an activation slot (`tokeira-runtime`, `lane`)

A workflow's start reaches storage through its run's lane, like every other command for a run. A run with work is
*ready* until it gets one of the node's activation slots, and all the node's lanes share them. When the node is
asked for more than it can finish, the extra runs wait here, before their commits begin and before they ask for a
connection. No more runs can be committing than there are slots. So on a node with about as many slots as
connections, neither `commit_time` nor `permit_wait` grows much with the load, while the line for a slot grows
without end. A standalone activity uses no lane; its commits show in the other signals.

- **What is recorded.** A lane's ready order (`RunQueues`) keeps, beside each run, when it became ready. The
  dispatcher records how long that was when it takes the run and a slot. A run whose activation ended with work
  left became ready again at that moment.
- **What is left out** (Requirement 3.15). A run is not ready while its own commands are being worked on. A command
  behind its run's earlier ones therefore adds nothing, and one busy workflow cannot make the node look
  overloaded. The histogram `tokeira_runtime_lane_queue_wait_seconds` can't serve here: it runs from the command's
  arrival, and so holds both waits.
- **Runs still waiting** count with their time so far. Each tick reads the ready orders, under each lane's own lock.
  A lane holds at most 1,024 commands, so at most as many ready runs.

```rust
/// How long ready runs wait for an activation slot, over all of a node's lanes.
pub struct ActivationWaits { ended: LatencyHistogram, /* and each lane's ready order */ }
```

`RunQueues` reads no clock. Its callers pass the time, from Tokio's clock. The test below pauses that clock, and a time
from the system's clock would then show every wait as about zero.

**The test that sets this signal's minimum and ceiling** is
`activation_wait_separates_load_the_node_can_finish_from_overload`, in
`crates/tokeira-runtime/tests/activation_wait_load.rs`.

- It runs the lanes on the in-memory store, with the number of slots given by
  `InMemoryStore::with_commit_concurrency_ceiling` and a fixed delay added to every commit. Tokio's clock is paused,
  so the result is the same each time and no real time passes.
- It has 32 and 50 slots, and commits of 60 and 180 ms. Shorter commits would need far more starts and show less,
  because the wait for a slot grows with the commit's time.
- **Loads the node can finish:** 50, 80 and 90% of what the slots can do, for 20 seconds each. Starts arrive at
  random times, from a fixed seed, in one series, and all together ten times a second in another.
- **Overloads:** 120, 150 and 200% of it, for 15 seconds each.
- Each combination is a test of its own, 36 in all. The largest makes 25,000 starts.
- **The choice.** The minimum is at least twice the longest wait read at a load the node can finish. The ceiling is
  above the minimum, and its bucket ends below the shortest wait read under an overload from the tenth second on.
- With the two numbers in the code, the tests stay, and check both halves of the choice.

**Nothing of this change lands before this test has given both numbers.** With 50 connections at 250 starts a second, no
workflow finished. The rule in the code refuses starts there, because it calls a wait of more than 2 ms for a
connection an overload. With the targets of this design, the wait for a slot is the only signal expected to pass its
target there. Without it, the engine would admit every start and finish nothing. If no two numbers meet both
conditions, the readings go to the owner, who decides what happens next.

### Start admission (`tokeira-runtime`, new module `admission`)

#### The scheduling-delay probe

One task loops for the engine's life. It is due 5 ms after its last turn ended. On its turn it wakes itself and
returns pending, once. When it runs again it works out how late it is: the time since it was due.

**Why it wakes itself** (Requirement 3.18). Tokio puts a task that was woken while it ran at the back of its
worker's queue, behind everything that was ready before it (`Harness::poll`, then `Handle::yield_now`, in the locked
tokio 1.51.6). So the time holds a wait behind the whole queue. `tokio::task::yield_now()` does something else,
although its name suggests it: the worker sets the task aside, and runs it again after at most 61 more turns, however
many tasks are ready. With 200 ready tasks of 1 ms on one worker, the first kind of probe reads 200 ms and the second
60 ms. With 1,000 busy tasks of 0.05 ms, the second reads under 5 ms while the queue takes more than 50 ms to go
round. A probe that measures less when more is waiting can't show that the CPU is spent.

An idle worker takes tasks from a busy one's queue. The probe therefore waits long only when every worker is busy.

**A late probe counts for the whole time it was late** (Requirement 3.14). While one probe waits, nothing else is
measured. A probe that is late by `L` therefore leaves one sample for each 5 ms of `L`, whole or begun: `L`,
`L − 5 ms`, `L − 10 ms` and so on, each what a task queued at that moment would have waited. A probe that is on time
leaves one sample of zero. A probe still waiting at a tick counts the same way with its time so far
(Requirement 3.13).

**Why this keeps the 3-second window filled.** The probe rests for 5 ms, and is late for the rest of the time. Late
time leaves a sample for each 5 ms, so a turn leaves at least one sample for each 10 ms it takes, and a window holds
about 300 samples or more, however late the probe runs. A signal needs 100. With one sample a turn, an engine
100 ms behind would leave 28 in a window. The signal would have no value, and would count as healthy, exactly when
the CPU is spent.

It also gives the p99 a plain meaning: at about 1 moment in 100, a task that joined the queue would have waited
longer. If every probe is later than the target, the value is above the target, since each leaves a sample above it
and at most 11 that are not. One pause of up to about 50 ms leaves the value under the lowest target.

#### Signals

Each tick turns the drained measurements into one reading per signal:

```rust
pub struct SignalReading {
    // "scheduling_delay", "activation_wait", "commit_time", "permit_wait", "commit_failures"
    pub signal: &'static str,
    pub value: Option<f64>,    // seconds for latency signals, a ratio for commit_failures; None = no measurement
    pub target: f64,
}
```

- **Latency signals.** The tick keeps the last three ticks' drained counts. Their sum, and the times so far of what
  is in progress now, give the window, and the value is the window's p99 (Requirements 3.4, 3.13). A ring of the
  last 600 window values gives the baseline, the lowest of them (Requirement 3.5). The target is `2 × baseline`, held
  between the signal's minimum and its ceiling (Requirement 3.6), and then taken to the end of the histogram bucket
  it falls in (Requirement 3.10).
- **Why work in progress counts.** A duration is known only when it ends. In a pool where nothing ends, no commit
  and no wait would be recorded, and the engine would read as healthy while it does nothing.
- **Why all of it counts, and not only the oldest.** Each piece is one sample among the rest. One commit stuck on a
  broken connection, among hundreds that finish, then changes nothing, as one slow commit doesn't. If the oldest
  alone gave the value, that one commit could set a limit on an engine that keeps up.
- **Why a minimum.** Twice the usual value is not overload when the usual value is tiny. An idle engine wakes a
  task in microseconds, and waits under 1 ms for a connection. Twice that is a delay no client can notice, and
  one busy moment exceeds it. The minimum is where a delay starts to say something, whatever the engine is used
  to.
- **In practice the target is the minimum.** It is higher only when the lowest p99 of the last ten minutes was above
  half the minimum: 12.5 ms for the scheduling delay, 375 ms for a commit, 150 ms for a connection. The baseline is
  there for an engine that finishes its work on a store that is slow all the time. It can raise a target as far as
  the ceiling and no further.
- **Why the target ends its bucket.** The histogram tells two durations apart only when they fall in different
  buckets, and a p99 is reported as its bucket's end. A target inside a bucket would make that same bucket read
  as above it, although the true p99 may be below. With the target at its bucket's end, a value above it lies in
  a later bucket, so the true p99 is above the target too. An equal value is not above it. The two also differ by
  at least 6%, so a log line that shows them to a tenth of a millisecond never shows the same number twice.
- **Error ratio.** The tick keeps the last three ticks' commit and failure counts. The value is failures over
  commits in the window, and the target is 1% (Requirement 3.7). Exactly 1% is within it.
- **Fewer than 100 samples** (Requirement 3.8). The value of a latency signal is then the second-longest time so far
  among what is in progress, and `None` when fewer than two pieces are. A late probe counts as one for each 5 ms, as
  always. The error ratio, where each commit is a sample, is `None`. A signal without a value counts as within
  target.
- **Why 100 samples.** At low traffic a window holds a handful of commits. One slow commit is then the p99,
  and one failed commit in 20 is a 5% error ratio. Either would set a limit with nothing overloaded. But a window
  is also nearly empty when everything is stuck, and then the times so far say so. The scheduling delay always has
  its 100, from the third tick on.
- **Why the second-longest.** One piece of work that hangs says something about that piece, and not about the engine.
  A node that takes 20 starts a second, each with one commit, has 60 commits in a window. If the longest counted, one
  commit on a dead connection would set a limit there and cut it to 10. The p99 of 100 samples ignores exactly the
  longest one, so the two rules meet where one takes over from the other. A store that hangs shows as soon as it
  holds two commits, or keeps two commits or reads waiting for a connection.
- A tick is overloaded when any value is above its target (Requirement 3.9).

#### The start limit

`StartLimit` holds the rule's state, the token bucket and the tick's counters. All its logic is in methods
that take the time as an argument, so a test drives it with generated times and readings
(Requirement 8.1). The production wrappers read `tokio::time::Instant`, measured from the limit's creation.
A monotonic clock is the right one here: the limit judges rates and gaps between ticks, not stored deadlines.
It also follows tokio's paused time in tests and in the simulator.

```rust
pub struct StartLimit { /* mode, open flag, counters, Mutex<LimitState> */ }

pub enum Decision { Open, Confirm, FewStarts, Set, Cut, Hold, Raise, Reopen }

impl StartLimit {
    /// `refuse` is true in mode `on` and false in mode `shadow`.
    pub fn new(refuse: bool) -> Self;

    /// Asks for one new-run start's place. Never waits. In shadow mode always Ok.
    pub fn admit(&self, call: &'static str) -> Result<(), StartRefusedForLoad>;
    pub fn admit_at(&self, now: Duration, call: &'static str) -> Result<(), StartRefusedForLoad>;

    /// Applies one tick's readings and returns its decision.
    pub fn tick_at(&self, now: Duration, readings: &[SignalReading]) -> Decision;

    /// Whether the engine is overloaded, limit or no limit. One atomic load, for the engine's own background work.
    pub fn is_overloaded(&self) -> bool;
}

/// RESOURCE_EXHAUSTED, SYSTEM_OVERLOADED, SYSTEM at the edge (`ErrCacheFull`, `common/cache/lru.go @ v1.32.0`).
#[derive(Clone, Copy, Debug, thiserror::Error, PartialEq, Eq)]
#[error("The server is at capacity; retry the start after a backoff.")]
pub struct StartRefusedForLoad;
```

**Admitting.** While the limit is open, `admit` is one atomic load and one atomic add (Requirement 4.1).
While it is set, `admit` locks the state, refills the bucket for the time since its last refill, and takes a
token if one is there. Without a token it refuses in mode `on`, and counts a would-be refusal in mode
`shadow` and answers yes. A start a shadow limit would have refused is not counted as admitted. That keeps
the admitted rate, and so every later decision, the same as mode `on` would compute from the same traffic.
A tick can flip the limit from open to set between a start's open-flag read and its count. That start is
admitted under the old decision, which is harmless.

**The bucket** (Requirement 4.10) refills at the limit's rate and holds at most `max(10, 0.1 × limit)`
tokens. Setting the limit from open starts the bucket full. Changing the limit keeps the tokens, clipped to
the new size. Ten tokens are one second of the lowest limit. With fewer, a client that starts three runs in the
same millisecond would be refused two of them, although three starts a second overload nothing.

**The rule, once a tick.** `admitted` and `refused` are this tick's counts, and both are drained.
*Binding* means `refused ≥ 1`; in shadow mode the would-be refusals count. A tick's *length* is the time since the
tick before it, and never less than 1 s. The *admitted rate* is the starts admitted in the window's three ticks,
divided by the sum of their lengths. The *busiest rate* is the highest of the three ticks' own rates, each its starts
divided by its length.

| Limit before | Tick | Decision | Limit after |
| --- | --- | --- | --- |
| open | overloaded, and at most the fourth such tick in a row | `confirm` | open (4.15) |
| open | overloaded, the fifth or later in a row, admitted rate at least 10 starts/s | `set` | `max(10, 0.9 × busiest rate)`; last cut = now (4.2, 4.9) |
| open | overloaded, the fifth or later in a row, admitted rate below 10 starts/s | `few_starts` | open (4.11) |
| open | healthy | `open` | open (4.1) |
| set at `L` | overloaded, last cut ≥ 6 s ago, and the new value is below `L` | `cut` | `max(10, 0.5 × L, 0.9 × admitted rate)`; last cut = now (4.3, 4.5, 4.9) |
| set at `L` | overloaded otherwise | `hold` | `L` (4.4) |
| set at `L` | healthy, binding | `raise` | `L + max(1, step)` (4.6) |
| set at `L` | healthy, not binding, fewer than 60 such ticks in a row | `hold` | `L` (4.7) |
| set at `L` | healthy, not binding, the 60th such tick in a row | `reopen` | open (4.8) |

- `step = L_cut × (0.005 + 0.045 × min(t, 30 s) / 30 s)`, where `L_cut` is the limit the last cut (or set)
  left and `t` is the time since it. The step grows evenly from 0.5% to 5% of `L_cut` over 30 s, then stays at
  5%. Raises add a fixed amount between cuts, and cuts multiply. So the limit climbs back slowly and falls fast.
- A cut never raises the limit. Where `0.9 × admitted rate` is at or above `L`, as when the limit is already at its
  floor, the tick holds.
- **Why the rates use the time that really passed.** On a busy CPU the ticks come late, which is when a cut is
  needed most. The bucket refills by the clock, so a limit of 100 lets in 111 starts in a tick of 1.11 s. Counted as
  one second's, 0.9 × 111 is no lower than the limit, and it would never be cut. The first limit would be set to the
  rate that already overloads the engine.
- An overloaded or binding tick resets the run of quiet ticks. A healthy tick resets the run of overloaded ones.
- **Why five overloaded ticks before a first limit** (Requirement 4.15). A duration that has ended stays in the window
  for three ticks. While it was in progress it can have shown in one tick more. So if the time from when the first of
  a stall's work passes its target until the last of it ends is less than one second, at most four ticks in a row
  read as overloaded. The fifth means that the trouble has outlasted a whole window and more. The price is that a
  real overload is acted on four seconds after its first overloaded tick. Cuts of a limit already set wait for
  nothing but the 6 seconds between cuts.
- **How long a stall may last depends on how busy the node was.** While the database is silent, work piles up, and
  afterwards only the share of the connections that was free clears it. So waits for a connection stay above their
  target for about (stall − 0.33 s) ÷ (share free), and that has to be less than one second. The 0.33 s is the lowest
  target of that wait. A pause of the CPU works the same way, with the scheduling delay's 0.03 s and the share of the
  CPU's time that was free. The table gives the longest stalls that set no limit, by this formula. A small queue model
  with random arrivals agrees to about 0.1 s. No run has measured them.

  | In use before the stall | The database is silent for about | The CPU pauses for about |
  | --- | --- | --- |
  | 50% | 0.8 s | 0.5 s |
  | 70% | 0.6 s | 0.3 s |
  | 80% | 0.5 s | 0.2 s |
  | 90% | 0.4 s | 0.1 s |

  Where the slots run out before the connections, the slots' share and their signal's minimum take the place of the
  connections'. At 80% or more in use, a slightly longer stall can set a limit. That is right: such a node really is
  behind for seconds afterwards.
- **Why the first limit starts from the busiest tick.** The average over three ticks lags behind a sudden rise. When
  starts jump from 0 to 300 a second on an engine that other work has already overloaded, the first tick's average
  is 100. A limit set too low refuses starts the engine had room for, and it climbs back slowly. One set a little
  high is cut again after 6 seconds. Later cuts use the average, because by then the limit itself keeps the rate
  even.
- **Why too few starts set no limit.** A limit helps only when starts are the load. Below 10 a second they are
  not: on the measured engine, 16 cores 0.89 busy at 13,000 workflows a second, a workflow costs about 1.1 ms of
  CPU, so ten a second take about 1% of one core. An engine that is overloaded while it admits so few is
  overloaded by other work. Refusing the starts would hurt their clients and relieve nothing.
- **The lowest limit is the same 10 starts a second.** A rate too low to be the cause of an overload is also too
  low to be worth cutting to, and an engine that always admits some work never goes silent for new clients. This
  reasoning is about the CPU. A node with very few connections can be overloaded by ten starts a second
  (*Known Limits*).

The quiet run is counted in ticks, not seconds, so a late tick never shortens it.

**The overloaded engine** (Requirement 9). The rule also keeps one flag beside the limit. The fifth overloaded tick
in a row raises it, whatever the admitted rate. It falls when the limit is open and 60 ticks in a row have been
healthy. A limit is set only from that fifth tick on, and opens only after such a minute, so the flag is up
whenever a limit is set, and falls in the tick that opens it. One short stall raises neither.

Background work reads this flag and not the limit. Work such as a batch of terminations can overload an engine
that no client is starting runs on. There is then no limit, since there are too few starts, but the batches should
still slow down. The flag's minute is the limit's own, so work that follows it does not flap from second to
second. Mode `off` builds no `StartLimit`, and background work that is handed none takes the engine as not
overloaded (Requirement 9.6).

**If the tick loop stops**, nothing can raise or reopen the limit, or lower the flag. The loop therefore holds a
guard that, on drop, opens the limit, lowers the flag and logs an error, so an engine whose tick loop died fails
open rather than throttled (Requirement 9.7).

#### The tick loop

```rust
/// Spawns the probe and the tick loop. `storage` is None for the in-memory store.
pub fn spawn(
    limit: Arc<StartLimit>,
    activation_waits: Arc<ActivationWaits>,
    storage: Option<Arc<StorageSignals>>,
    shutdown: CancellationToken,
) -> JoinHandle<()>;
```

A `tokio::time::interval` of 1 s with `MissedTickBehavior::Delay`. Each tick drains the measurements, adds what is
in progress, builds the readings, calls `tick_at`, then reports. The loop runs on the runtime it measures. On a
CPU-bound engine its ticks come late, but they still come. The rates are per second of time that really passed, so a
late tick doesn't change them (*The start limit*).

#### Admission at the workflow new-run points (`runtime/lifecycle.rs`)

`TokeiraRuntime` gains `start_limit: Option<Arc<StartLimit>>`, set once by the engine.

- The client entry points, `start_workflow_with_policy_refusing_new_run`,
  `signal_with_start_workflow_refusing_new_run` and `execute_multi_operation_refusing_new_run`, pass their call
  label to a private body. The plain variants `start_workflow_with_policy`, `signal_with_start_workflow` and
  `execute_multi_operation` pass none. Today the plain variants call the refusing ones with an empty refusal;
  they move to the private body instead. Only the edge calls the client entry points. Every engine-own start
  uses the plain variants or its own path: the scheduler calls `start_workflow_with_policy`, and children,
  continue-as-new, retries, cron and reset start their runs inside the runtime (Requirement 1.6).
- The check sits beside `refuse_new_run()` and `refuse(&refusals.own)`, after them, on the
  `Absent | ClosedAllowReuse` and `TerminateAndStart` branches and on signal-with-start's start branch. Those
  are the points where the id policies have decided the call creates a run and nothing has been written
  (Requirements 1.2–1.4, 2.5). `TERMINATE_EXISTING` is refused before the running workflow is terminated, as
  Tokeira's own refusals already are.
- **A call asks for one place and keeps it.** It asks the first time its policies decide to create a run. Its
  resolution loop can decide so again, after another call won the race for the workflow id or a commit failed,
  and it then uses the place it holds (Requirement 4.13). Asking again could refuse a call that had already been
  admitted, for a conflict it didn't cause.
- **The place is spent either way.** A call that ends without a run, because it returned the winner's run or its
  commit failed, gives nothing back (Requirement 4.14). It read and tried to commit, which is the work the limit
  bounds, and the bucket refills within a fraction of a second. A client's retry is a new call: it asks for a
  place of its own, unless it finds the run its first try created and returns that.
- Start and signal-with-start return `anyhow::Error::new(StartRefusedForLoad)`. Multi-operation returns a new
  variant, `MultiOperationError::StartRefusedForLoad`, so the edge reports it as the start leg's failure.

#### Admission for `StartActivityExecution` (`tokeira-edge/src/chasm_activity.rs`)

The CHASM engine runs a start's initializer only after the business-id policy has decided to create the
execution, and before anything is written (`ChasmEngine::start_with_initializer`). The activity bridge
already uses that initializer to refuse a start whose callbacks cannot be attached. `ActivityBridge` gains
`start_limit: Option<Arc<StartLimit>>`, and `start_activity`'s initializer asks it for a place first, once per
call. A create that loses its fence runs the initializer again, with the place the call holds. Without a place,
the initializer aborts creation and notes the refusal. The bridge then answers `EdgeError::StartRefusedForLoad`
rather than the abort's CHASM error.

`ChasmError` has no overloaded case, and adding one would change `tokeira-chasm`. The initializer gives the
same point, after the policy and before the write, with no change there.

Tokeira does not yet serve `StartNexusOperationExecution`, v1.32.0's standalone Nexus operation start
(`chasm/lib/nexusoperation/frontend.go @ v1.32.0`). That start also creates a CHASM execution, so the change
that serves it asks the start limit from its create initializer in the same way, with the call label
`start_nexus_operation_execution`.

### Refusal mapping (`tokeira-edge`)

- `EdgeError` gains `StartRefusedForLoad(String)`. `From<anyhow::Error>` downcasts `StartRefusedForLoad`
  beside the `LaneOverloaded` downcast. The gRPC mapper answers
  `resource_exhausted_status(SystemOverloaded, System, message)`, the HTTP mapper 429, and the error label is
  `start_refused_for_load`. A separate variant keeps lane refusals and start refusals apart in metrics.
- The multi-operation arm in `workflow_service.rs` maps `MultiOperationError::StartRefusedForLoad` to
  `MultiOperationFailure::Start(EdgeError::StartRefusedForLoad(..))`. `multi_operation_failure_to_status` then
  returns the start leg's status through the same mapper, with its `ResourceExhaustedFailure` detail, and the
  update leg aborted (Requirement 2.2).

### The poll gate (`tokeira-edge/src/long_poll.rs`)

```rust
pub struct LongPollGate { cap: Option<Arc<Semaphore>> }

impl LongPollGate {
    /// No cap: every poll gets a permit that holds nothing.
    pub fn new(cap: Option<NonZeroU32>) -> Self;
    /// Never waits. Over the cap: `EdgeError::TooManyLongPolls`.
    pub fn try_acquire(&self) -> EdgeResult<LongPollPermit>;
}
```

- `LongPollConfig`, the 250 ms `acquire_timeout` and `EdgeError::LongPollAdmissionTimeout` are removed
  (Requirements 6.1, 6.2).
- Each of the three poll handlers calls `try_acquire()` straight after namespace validation and
  authorization, before its deadline and task-queue checks, where v1.32.0's limiter interceptor counts a
  poll (`service/frontend/fx.go:294-306 @ v1.32.0`). A refused poll has recorded nothing and claimed nothing
  (Requirement 6.3). The activity poll takes its place when it is admitted and holds it across both the
  standalone-activity pickup and the workflow-activity wait. One gate serves all three kinds and every
  namespace (Requirement 6.4).
- The permit lives in the handler's future. A task, an empty response or an error ends the future, and a
  client disconnect drops it. Each of these releases the place (Requirement 6.5).
- `EdgeError::TooManyLongPolls` keeps its message and maps to
  `resource_exhausted_status(ConcurrentLimit, Namespace, message)`
  ([grpc-edge-transport](../grpc-edge-transport/design.md), Property 3).

### Configuration and engine wiring

- `tokeira-config`: `EmergencyConfig::start_admission` and the `StartAdmission` enum, as
  [configuration-foundation](../configuration-foundation/design.md) specifies. Validation refuses
  `cap_poll_admission = 0`, naming the field (Requirement 6.6). The key reference in `documentation.rs` gains
  `emergency.start_admission`.
- `tokeira-engine`, `build_service_stack_with_storage`:
  - builds the gate from `effective_config.emergency.cap_poll_admission`;
  - in mode `on` or `shadow`, builds one `StartLimit` and hands it to the runtime and the activity bridge;
  - spawns the tick loop with the runtime's `activation_waits()`, and with the DSQL director's `signals()` or, for
    the in-memory store, `None`;
  - in mode `off`, builds none of these (Requirements 5.5, 5.6).

  The mode is read here, once (Requirement 5.7).

### Metrics and logs

These are registered in the runtime's `METRIC_NAMES`:

| Metric | Kind | Labels | Requirement |
| --- | --- | --- | --- |
| `tokeira_runtime_admission_signal_value` | gauge | `signal` | 7.1. Seconds, or a ratio for `commit_failures`; NaN while a signal has no measurement, so a dashboard shows a gap and not the last value. |
| `tokeira_runtime_admission_signal_target` | gauge | `signal` | 7.2 |
| `tokeira_runtime_admission_start_limit` | gauge | none | 7.3. Starts a second; 0 while open. |
| `tokeira_runtime_admission_overloaded` | gauge | none | 7.8. 1 while the engine is overloaded, with or without a limit; otherwise 0. |
| `tokeira_runtime_admission_decisions_total` | counter | `decision` | 7.4. One per tick. |
| `tokeira_runtime_admission_starts_refused_total` | counter | `call` | 7.5 |
| `tokeira_runtime_admission_starts_would_refuse_total` | counter | `call` | 7.6 |

`call` is one of `start_workflow_execution`, `signal_with_start_workflow_execution`,
`execute_multi_operation`, `start_activity_execution` or, once served, `start_nexus_operation_execution`.

A `set` or `cut` logs one `warn` line, and a `reopen` one `info` line. The line names the new limit, and each
signal above its target with its value and target (Requirement 7.7). An overload that begins without a limit logs
one `warn` line, and its end one `info` line (Requirements 7.9, 7.10). For example:

```text
start limit set to 846 starts/s; commit_time p99 917.5 ms above target 786.4 ms
engine overloaded, no start limit at 2.3 starts/s; commit_time p99 1048.6 ms above target 786.4 ms
engine no longer overloaded
```

**What an operator reads.**

- **Is it refusing, and why?** `start_limit` above 0, and the signal whose value is above its target.
- **Is it overloaded by something other than starts?** `overloaded` is 1 while `start_limit` is 0, and the
  decision counter moves under `few_starts`.
- **Was that a stall?** The decision counter moved under `confirm` a few times and `overloaded` stayed 0. Nothing was
  refused.
- **Is the node out of slots or out of connections?** `activation_wait` is above its target when more runs have work
  than the node can work on at once, and `permit_wait` when its connections are spent.
- **Is a backlog of other database work waiting?** The class histogram
  `tokeira_dsql_class_permit_wait_duration_seconds` and the gauge `tokeira_dsql_pool_class_waiters` show it under
  `projection`, `maintenance` or `control`. The `permit_wait` signal stays low, because it covers `commit` and
  `read` alone, and no start is refused.

## Data Models

Nothing is stored. All state is in memory and starts afresh with the process.

**Constants.** These are fixed in code, in the `admission` module (Requirement 3.3).

| Constant | Value | From |
| --- | --- | --- |
| Tick | 1 s | Glossary |
| Window | 3 ticks | Glossary, 3.4 |
| Baseline span | 600 ticks | 3.5 |
| Target | `2 × baseline`, between the signal's minimum and ceiling, at its bucket's end; 1% for `commit_failures` | 3.6, 3.7, 3.10 |
| Overloaded ticks in a row before a first limit, and before the engine counts as overloaded | 5 | 4.2, 4.15, 9.1 |
| Cut factor | 0.9 × the busiest rate for the first limit, 0.9 × the admitted rate for a cut, both by the time that really passed | 4.2, 4.3 |
| Cut cooldown | 6 s | 4.3, 4.4 |
| Deepest cut | half the limit before the cut | 4.5 |
| Raise step | 0.5% to 5% of the limit at the last cut, over 30 s; at least 1 start/s | 4.6 |
| Reopen | 60 healthy, non-binding ticks in a row | 4.8 |
| Fewest starts for a limit, and the lowest limit | 10 starts/s | 4.2, 4.9, 4.11 |
| Burst | 0.1 s of the limit, at least 10 starts | 4.10 |
| Probe interval, and the time one sample of a late probe stands for | 5 ms | 3.1, 3.14 |
| Fewest samples for a p99 | 100 in the window | 3.8 |
| Minimum and ceiling | per latency signal, below | 3.6 |

**Signals.**

| `signal` | What | Recorded in | Minimum | Ceiling |
| --- | --- | --- | --- | --- |
| `scheduling_delay` | Time from when the probe was due until it had its turn at the back of its worker's queue | runtime probe | 25 ms, provisional | 50 ms, provisional |
| `activation_wait` | Time a run with work waits for an activation slot | the lanes | from the offline test | from the offline test |
| `commit_time` | Time of one commit of a run, a run and its successor, or a standalone activity, its wait for a connection included | `DsqlRunRepository`, `DsqlChasmNodeRepository` | 750 ms | 1.5 s |
| `permit_wait` | Time a commit or a read waits for a connection, until it gets one or gives up | `ClassAdmission::acquire` | 300 ms | 400 ms |
| `commit_failures` | Failed commits over commits | `DsqlRunRepository`, `DsqlChasmNodeRepository` | — | target fixed at 1% |

At their buckets' ends, the lowest targets of the scheduling delay, the commit time and the wait for a connection
are 26.6, 786.4 and 327.7 ms, and the highest 53.2, 1,572.9 and 426.0 ms.

A ceiling is the value no baseline may excuse. It bounds the target when the engine started under load and
learned a high baseline, or when a long plateau raised it.

**How a minimum is chosen.** It is at least twice what the signal was recorded to read on an engine that kept up with
10 starts a second or more, and below what it read under overload. Below 10 starts a second no limit is set, so a
reading taken there bounds nothing.

**Why these values.** The readings are those of [requirements](requirements.md), *What the signals read*.

| Constant | Readings while the engine kept up | Readings under overload | Reason |
| --- | --- | --- | --- |
| `scheduling_delay` minimum, 25 ms | at most 1.3 ms at 100 starts/s. At fewer than 5 starts/s on debug builds, up to 10.2 ms, and 90.1 ms once | not measured | Provisional. More than twice 10.2 ms. It is not above 90.1 ms: a debug build that starts fewer than ten runs a second is kept open by the ten, and one that starts more has not been measured. All these readings count a late probe once, leave out how late its timer was, and wait behind at most 61 tasks and not the whole queue, so the new ones can be higher. The corpus and the in-memory runs measure it the new way, and confirm or move this value. |
| `scheduling_delay` ceiling, 50 ms | — | not measured | Provisional. Twice the minimum. The in-memory run confirms or moves it. |
| `activation_wait`, both | not measured | not measured | The offline test measures both and sets the two numbers (*The wait for an activation slot*). |
| `commit_time` minimum, 750 ms | 360.4 ms, in the first seconds; 213.0 ms after | half the commits above 0.9 s with 9,000 connections; at most 262.1 ms with 50 | More than twice 360.4 ms, and below the median commit on 9,000 connections. With 50, the wait is the signal to watch. |
| `commit_time` ceiling, 1.5 s | — | mean 2.0 s | Below the mean commit under overload, so no baseline hides one like it. |
| `permit_wait` minimum, 300 ms | 131.1 ms, in the first seconds; 53.2 ms after | 0.51 s and 2.36 s at 1,000 a second; at most 229.4 ms with 50 connections at 250 a second | More than twice 131.1 ms, and below the first two. In the third the starts were likely waiting for a slot, which `activation_wait` measures. |
| `permit_wait` ceiling, 400 ms | — | 0.51 s | Its bucket ends at 426.0 ms, below 0.51 s. |
| `commit_failures`, 1% | none failed | at most 2 of 375,031 | No run has shown failures under overload. The signal covers a store that refuses commits, not a slow one. |
| Fewest starts, 10/s | fewer than 5 starts/s in memory, with nothing overloaded | 250 starts/s | About 1% of one core's work (*The start limit*). The lowest rate at which a DSQL engine was measured overloaded, with 50 connections, is 25 times higher. |

A 300 ms wait would be long for one operation, but it is a p99 of a pool whose every connection is busy. A node
that has just started, or whose fleet has no connections left to give, works through its load with short waits:
the 50-connection node completed every workflow with waits of 32.8 to 53.2 ms.

**When overload shows.** At 1,000 workflows a second both store signals cross. More than half of the commits took
longer than the 786.4 ms target, where 1 in 100 is enough. A read's wait of 0.51 s was above 327.7 ms. A commit
counts while it is in progress, so the first ones too slow show 0.8 s after they began, in the next tick. The limit
is set four ticks after that, so between 5 and 6 seconds after commits begin to take that long. At 1,000 starts a
second, about 4,000 of the starts admitted meanwhile are the price of waiting for the fifth tick.

**Rule state** (inside `StartLimit`):

| Field | Meaning |
| --- | --- |
| `limit: Option<f64>` | `None` while open; starts a second while set |
| `last_cut_at: Duration`, `limit_at_last_cut: f64` | When the last set or cut happened and what it left; for the cooldown and the raise step |
| `quiet_ticks: u32` | Healthy, non-binding ticks in a row |
| `overloaded_ticks: u32` | Overloaded ticks in a row; for the first limit and the flag |
| `healthy_ticks: u32`, `overloaded: bool` | Healthy ticks in a row, and whether the engine is overloaded; mirrored in an atomic for `is_overloaded` |
| `admitted_window: [(u64, Duration); 3]`, `last_tick_at: Duration` | Each of the window's ticks' admitted starts and its length; when the last tick was |
| `tokens: f64`, `refilled_at: Duration` | The bucket |

## Availability

- **What can be refused:** a client's start that would create a run, while the engine is overloaded and admits at
  least 10 starts a second. Each server process always admits at least 10 a second, so five nodes admit at least 50
  between them. Everything else keeps being answered: polls, completions, signals, updates, queries, lists, and
  starts that return a run already there.
- **How:** the start never waits for a place, and gets an error that SDKs retry after a backoff. Nothing has been
  written. By then the start has made its reads, to look up its search attributes and its workflow id. When every
  connection is in use, those reads wait, so a refusal can take as long to arrive as a read does. A refused start
  spares the engine its commit and all the work after it, but not its reads.
- **For how long:** while the overload lasts, and then until the rising limit stops turning starts away. An engine
  that keeps up refuses nothing, whatever the rate of starts. One that stalls once refuses nothing if the stall is
  short enough for how busy it was: about 0.8 s of a silent database with half the connections in use, and about
  0.4 s with 90% (*The start limit*).
- **How soon it helps:** the first limit comes 5 to 6 seconds after an overload begins to show. It then falls by
  about a tenth every 6 seconds while it is fully used, so from 1,000 starts a second it takes about 80 seconds more
  to reach 250. Late ticks add to both times. Until the limit is as low as what the engine can finish, workflows get
  slower, and some starts are admitted and then time out at the client instead of being refused.
- **If an overload is not seen:** nothing is refused, and every start is admitted. Work piles up in the engine, starts
  time out at the client after its own deadline, and in the worst case no workflow finishes until the clients send
  less. That happened with 50 connections at 250 starts a second. The wait for a slot is there to see that overload,
  so nothing lands before that signal has its two numbers (*The wait for an activation slot*). *Known Limits* names
  the overloads that are still not seen.
- **At a start or restart:** the limit is open and nothing waits for it. All its state is in memory. Nothing here
  grows with stored data.
- **If this feature fails:** the limit opens.

## Feature Interactions

- **Workflow pause:** not affected. Pausing and unpausing act on admitted runs and are never refused. A new
  run is not paused when it starts, so its admission has nothing to do with pause.
- **Activity pause:** not affected. Pause, unpause and reset of an activity are not starts. A standalone
  activity's start is consulted only when it creates an execution.
- **Sticky queues:** helped. Polls are no longer refused for their number, so workers keep their sticky polls
  open. The measured failure mode, refused sticky polls and then sticky timeouts, goes away. An operator who
  sets the emergency cap brings that risk back, which is why the cap is an emergency setting.
- **Transient and speculative workflow tasks:** not affected. They belong to admitted runs, and no new run
  starts.
- **Buffered events:** not affected. A signal-with-start that reaches a running workflow signals it without
  consulting the limit (Requirement 1.3), so a signal buffered behind a started workflow task is buffered as
  before.
- **Reset:** never refused. A reset starts its new run inside the runtime, not through a client entry point
  (Requirement 1.6). A batch reset is the same.
- **Continue-as-new:** never refused. The successor run is the engine's own, and so are a retry and a cron run.
  The predecessor closes and the successor starts as before.
- **Closed runs:** a start whose reuse policy allows a new run after a closed one is a new-run start, and is
  consulted. A start whose request id the latest run, closed or running, records as its own start returns that
  run, and is not consulted. A refused `TERMINATE_EXISTING` start leaves the running workflow alone, because
  the check is before the terminate.
- **Batch operations:** never refused, and their work never is. A batch that slows down while the engine is
  overloaded reads `is_overloaded` for it (Requirement 9). How far it slows belongs to the batch spec.

## How This Maps Onto Tokeira

v1.32.0 bounds load with configured limits: request rates in the frontend, concurrent polls per namespace and
method, persistence rates, and a history cache whose `ErrCacheFull` can refuse a start. Tokeira configures
none of these. The departures are:

1. **What decides.** Measured signals and a rule, not configured rates. Below overload no reply changes.
2. **Where a start is refused.** v1.32.0's cache can refuse any start that needs the execution, including one
   that would return an existing run. Tokeira refuses only at the new-run point, after the policies, so a
   deduplicated or `USE_EXISTING` start is never refused. The refusal itself has `ErrCacheFull`'s shape.
   Update-with-Start takes at most one place across its two attempts: when a closing run aborts the update,
   the second attempt does not ask again if the first was admitted. v1.32.0 builds a fresh starter for that
   attempt, so its cache check runs again (`service/history/api/multioperation/api.go:137-141`;
   `service/history/api/startworkflow/api.go:198-201, 235-250 @ v1.32.0`).
3. **How polls are counted.** v1.32.0 counts open polls per namespace and per method. Tokeira's emergency cap
   counts every task poll together. The refusal still has `ErrNamespaceCountLimitServerBusy`'s shape, scope
   `NAMESPACE`, so an SDK treats it as it treats v1.32.0's.
4. **The standalone activity's check** sits in the CHASM create initializer, because CHASM's error type stays
   unchanged.
5. **One process decides alone.** v1.32.0's global rate limits can be shared across frontend hosts. Tokeira's
   engine decides from its own signals.

## Correctness Properties

*A property is a statement that holds across all valid executions — the bridge between a human-readable spec
and a machine-checkable guarantee.*

### Property 1: An open limit admits every start

*For any* mode (`on` or `shadow`) and any sequence of `admit_at` calls while the limit is open, every call
returns `Ok` and is counted as admitted.

**Validates: Requirements 4.1**

### Property 2: The rule matches its reference model

*For any* sequence of ticks with non-decreasing times, any readings and any admitted and refused counts, the
decision and the limit after each tick equal those of a reference model written from the rule table in
*Components and Interfaces*: confirm, set, few starts, cut, hold, raise and reopen with the stated values, the five
ticks, the rates by the time that really passed, the cooldown, the deepest cut, the lowest limit, the raise step and
the 60-tick reopen. Ticks are from a moment to 5 s apart.

**Validates: Requirements 3.9, 4.2, 4.3, 4.4, 4.5, 4.6, 4.7, 4.8, 4.9, 4.11, 4.15**

### Property 3: The rule's safety bounds hold

*For any* such sequence, checked on the outputs alone without the model: no two cuts are less than 6 s apart;
no cut leaves less than half the limit before it, or raises it; a set limit is never below 10 starts a second;
a cut happens only on an overloaded tick; a set happens only on an overloaded tick that follows at least four more,
only when at least 10 starts were admitted for each second the window's ticks took, and only to 0.9 times the highest
of those ticks' own rates or to 10, whichever is more; a raise happens only on a healthy, binding tick; and an
overloaded tick never raises or reopens. This property guards against a defect that the implementation and the model
share.

**Validates: Requirements 4.2, 4.3, 4.4, 4.5, 4.7, 4.9, 4.11, 4.12, 4.15**

### Property 4: The bucket admits at the limit, with a bounded burst

*For any* set limit `L` and any sequence of start times over an interval `T` in which the limit does not
change, the starts admitted are at most `L × T + max(10, 0.1 × L)`. When starts arrive faster than `L`
throughout, at least `⌊L × T⌋ − 1` are admitted. Every `admit_at` returns without waiting.

**Validates: Requirements 2.4, 4.10**

### Property 5: Shadow mode decides as `on` and refuses nothing

*For any* sequence of ticks and starts, a shadow limit returns `Ok` to every start. Its would-be refusals, by
call, equal the refusals an `on` limit makes for the same sequence, and the two make the same decisions and
reach the same limits.

**Validates: Requirements 5.2, 5.3, 5.4, 7.6**

### Property 6: Readings follow the signal rules

*For any* per-tick drained histograms, times so far of work in progress, and commit counts, each latency reading's
value is the p99 of the window's merged counts, the work in progress at the tick included. With fewer than 100
samples it is the second-longest time in progress, or `None` when fewer than two pieces are. Its target is
`2 × baseline`, held between the signal's minimum and ceiling and taken to its bucket's end, where the baseline is
the lowest window value of the last 600 ticks. The error-ratio value is failures over commits in the window, with
target 1%, or `None` with fewer than 100 commits. A tick is overloaded exactly when some value is above its target,
and a value above its target means that the true p99, or the true second-longest time, is above it too.

**Validates: Requirements 3.4, 3.5, 3.6, 3.7, 3.8, 3.9, 3.10, 3.13**

### Property 7: The histogram's p99 is close and never low

*For any* multiset of recorded durations below the last bucket, `LatencyHistogram::p99` is at least the true
p99 and at most 12.5% above it.

**Validates: Requirements 3.4**

### Property 8: Decisions are reproducible

*For any* sequence of `admit_at` and `tick_at` calls, two fresh `StartLimit`s given the same sequence return
the same results, decisions and limits.

**Validates: Requirements 8.1**

### Property 9: Only a start that creates a run is refused, and a refusal writes nothing

*For any* workflow-id state (absent, running, closed with each close status) and any start, signal-with-start
or Update-with-Start with any conflict policy, reuse policy and request id, run against a limit that refuses
every start: the call is refused exactly when the same call, admitted, would create a run. When refused, the
store's contents are identical before and after. When not refused, the result equals the result with
admission off.

**Validates: Requirements 1.2, 1.3, 1.4, 2.5**

### Property 10: Nothing but a client's new-run start consults the limit

*For any* sequence of calls drawn from the WorkflowService calls in the *Calls* table, and of engine-own
starts (child, continue-as-new, retry, cron, scheduled, reset), run against a limit that refuses every start:
only the four client starts that create a run are refused. Every other call returns what it returns with
admission off, and the limit's counters move only for those four.

**Validates: Requirements 1.1, 1.5, 1.6**

### Property 11: The poll gate counts open polls exactly

*For any* cap `c`, or none, and any interleaving of task polls of the three kinds across namespaces, each
ending by a task, an empty response, an error or a drop: a poll is refused exactly when `c` polls are open as
it arrives, the refusal returns at once, and after every end the open count equals the polls not yet ended.
Without a cap, no poll is refused.

**Validates: Requirements 6.1, 6.2, 6.3, 6.4, 6.5**

### Property 12: Every decision is reported

*For any* sequence of ticks and starts, after each tick the value and target gauges equal its readings, the
limit gauge equals the limit (0 while open), the overloaded gauge equals the state, and the decision counter has
moved by exactly one, under that tick's decision. The refused counters, by call, equal the refusals. A log line
is written on exactly the ticks that set, cut or reopen the limit, or that begin or end the overloaded state
without one, at most one a tick, and it names every signal above its target.

**Validates: Requirements 7.1, 7.2, 7.3, 7.4, 7.5, 7.7, 7.8, 7.9, 7.10**

### Property 13: An engine that keeps up never refuses a start

*For any* stream of commits, waits for a slot, waits for a connection and probe delays, each with a beginning and an
end, any commit failures and any starts, such that in the window of every tick

- at most 1 in 100 of each signal's samples are longer than its minimum, or, where it has fewer than 100, at most one
  of the samples in progress is; and
- at most 1 in 100 of the commits failed;

every start is admitted, the limit is open after every tick, and the engine is never overloaded, whatever the rate
of starts and whatever baselines the engine has learned. The streams are made of work and not of readings: they go
through the timers, the histograms, the windows, the targets, the comparison and the rule. The slow hundredth can be
as slow as may be, and the one piece on a quiet node may never end.

**Validates: Requirements 3.4, 3.6, 3.8, 3.10, 3.13, 4.1, 4.12**

### Property 14: Ten starts a second are never refused

*For any* readings at all, overloaded for as long as may be, and any starts of which no more than 10 fall within
any one second: every start is admitted, whether or not a limit is set.

**Validates: Requirements 4.9, 4.10, 4.11**

### Property 15: The overloaded state follows the ticks

*For any* sequence of ticks and starts, in mode `on` or `shadow`: `is_overloaded` turns true on exactly the fifth
overloaded tick in a row, even when no start ever arrives. It turns false on exactly the tick that leaves the limit
open and is at least the 60th healthy one in a row. It is true whenever a limit is set.

**Validates: Requirements 9.1, 9.2, 9.3, 9.5**

### Property 16: A call takes one place

*For any* client start of any of the four calls, and any number of lost races or failed commits before it ends,
within the attempts a call makes: the count of admitted starts rises by exactly one, and the call is not refused
for load after it was admitted, even when the limit would refuse the next call.

**Validates: Requirements 4.13, 4.14**

### Property 17: Exactly the commits' and the reads' waits count

*For any* mix of operations of the five classes, each granted a connection at once, granted one after a wait, given
up while waiting or still waiting: `permit_wait` holds one sample for each `commit` and each `read` operation whose
wait has ended, in the bucket of the time it waited, and the time so far of each one still waiting. It holds none for
the other classes. The class histogram holds one for every operation whose wait has ended.

**Validates: Requirements 3.11, 3.12, 3.13, 7.11**

### Property 18: One short stall refuses no start

*For any* such stream in which nothing takes longer than its signal's minimum, except in stalls that hold up any share
of the work: if for each stall less than one second passes between the moment the first of its work exceeds its
signal's minimum and the moment the last of that work ends, and at least five ticks pass between one stall and the
next, then every start is admitted and the engine is never overloaded.

**Validates: Requirements 3.13, 4.2, 4.15, 9.1**

### Property 19: The scheduling delay never falls silent

*For any* sequence of probe turns, each late by anything from nothing to 10 s, and any ticks at least a second apart:
from the third tick on, the window holds at least 100 samples, the scheduling delay has a value, and if every probe
in the window was later than the target, the value is above the target. A turn leaves exactly one sample for each
5 ms, whole or begun, that the probe was late, and one if it was on time.

**Validates: Requirements 3.8, 3.13, 3.14**

### Property 20: A run's own queue is not a wait for a slot

*For any* number of slots and any sequence of commands for any runs, each activation records exactly the time from
when its run became ready until it was given a slot, as a reference model of the ready order works it out. While
fewer runs have work than there are slots, every recorded wait is zero, however many commands each run has queued.

**Validates: Requirements 3.15, 3.16**

### Property 21: Work that never ends is seen

*For any* latency signal, any history, and any moment with at least two pieces of its work in progress, or one late
probe, from which none of it ends and none begins: from the fourth tick after that moment on, once the signal's
highest target has passed too, every reading is above its target.

**Validates: Requirements 3.8, 3.9, 3.13**

### Property 22: Late ticks don't stop the cut

*For any* ticks from 1 to 5 s apart that are all overloaded, and starts that arrive at one even rate, before the limit
is set too: once it is set, the limit is lower after every tick that comes at least 6 seconds after the last cut, as
long as it was above 30 starts a second. At 30 or less, the ten starts that the bucket can save up may raise the rate
of one window enough for the tick to hold. The cut then comes a tick later.

**Validates: Requirements 4.2, 4.3**

## Error Handling

| Condition | Internal error | External status |
| --- | --- | --- |
| Start or signal-with-start over the limit, mode `on` | `StartRefusedForLoad` → `EdgeError::StartRefusedForLoad` | RESOURCE_EXHAUSTED, `ResourceExhaustedFailure` SYSTEM_OVERLOADED / SYSTEM, `The server is at capacity; retry the start after a backoff.`; HTTP 429 |
| Update-with-Start whose start leg is over the limit | `MultiOperationError::StartRefusedForLoad` → `MultiOperationFailure::Start(EdgeError::StartRefusedForLoad)` | `MultiOperationExecutionFailure`: start leg as above, update leg aborted |
| `StartActivityExecution` over the limit | initializer abort, answered as `EdgeError::StartRefusedForLoad` | as the first row |
| Any start over the limit, mode `shadow` | none; counted as a would-be refusal | none: the start proceeds |
| Task poll over the emergency cap | `EdgeError::TooManyLongPolls` | RESOURCE_EXHAUSTED, `ResourceExhaustedFailure` CONCURRENT_LIMIT / NAMESPACE, `too many concurrent long polls` |
| `emergency.cap_poll_admission = 0` | config validation error | the engine does not start; the error names `emergency.cap_poll_admission` |
| `emergency.start_admission` not `on`, `shadow` or `off` | config parse error | the engine does not start; the error names the field and the allowed values |
| The tick loop ends while the engine runs | guard drop: the limit opens, error logged | none: starts are admitted |

## Testing Strategy

- **Property tests (required).** Properties 1–22 use `proptest`, the workspace standard, with at least 100
  cases each, tagged `// Feature: load-driven-admission, Property N: <name>`. Properties that drive a runtime
  run 64. Properties 1–6, 8, 12–15, 18, 19, 21 and 22 drive `StartLimit`, the probe's sample rule and the signal
  reduction with generated times. They never sleep and never read a clock.
- **Unit tests (example-based).**
  - The exact status, detail and message of each refusal in the error table, including the multi-operation
    failure's two legs.
  - The recorded readings against the constants. Every reading that [requirements](requirements.md) gives for an
    engine that kept up with 10 starts a second or more is at most half its signal's minimum. The recorded healthy
    series, tick by tick, never sets a limit. It is
    `crates/tokeira-runtime/tests/fixtures/start-admission-healthy-50-connections.csv`. In each run at 1,000 starts a
    second, at least one signal is above its highest target.
  - The probe, on Tokio's paused clock, leaves the samples of the example in Requirement 3.14.
  - The probe, on a multi-thread runtime with one worker and 200 ready tasks that each work for 1 ms, has its turn
    after all 200 and reads at least 200 ms (Requirement 3.18). This is the one test that works for real time, about
    0.2 s.
  - A permit taken at once still records a wait.
  - Each of the six functions that commit leaves one sample, and only an `error` outcome counts as a failure.
  - The guard opens the limit and lowers the overloaded flag when the tick loop ends.
  - An engine in mode `off` hands its background work no start limit, and the work reads it as not overloaded.
  - `start_admission` parses its three values, defaults to `on` and rejects others.
  - `cap_poll_admission = 0` is refused.
- **Integration tests.**
  - An in-memory engine in mode `off` builds no limit and no tick loop.
  - An engine in mode `on` whose limit has no place left refuses the next `StartWorkflowExecution` over gRPC with
    the overloaded refusal, and the run count does not move.
  - An in-memory engine whose store holds every commit, with every activation slot taken and two more runs ready,
    reads `activation_wait` above its highest target and becomes overloaded. This checks the wiring from the lanes to
    the tick loop, which the queue's own property can't.
  - The five test files that send payloads of a megabyte or more run on an engine in the default mode.
  - The Temporal Rust SDK client, already a test dependency of `tokeira-engine`, retries that refusal and
    succeeds once the limit allows.
- **Placement.**
  - Property 7: `tokeira-observability`.
  - Properties 1–6, 8, 12–15, 18, 19, 21 and 22: `crates/tokeira-runtime/src/admission/`. Property 12 records
    through `metrics-util`'s `DebuggingRecorder`, as the runtime's other metric tests do.
  - Property 20: `crates/tokeira-runtime/src/lane/run_queues.rs`, beside that module's own properties.
  - Properties 9 and 16: beside the lifecycle tests in `tokeira-runtime`, and Property 16's
    `StartActivityExecution` case beside the activity bridge in `tokeira-edge`.
  - Property 10 and the engine integration tests: `tokeira-engine`.
  - Property 11, the gate, and the edge refusal mapping: `tokeira-edge`.
  - Config tests: `tokeira-config`.
  - Storage recording and Property 17: `tokeira-storage`.
- **Test engines run in the default mode.** `Engine::start()` and the engines the corpus runs against stay on
  `on`, so they test what is shipped. Three guards keep them from refusing a test's start: a signal must pass its
  target, it must stay there for five ticks in a row, and the test must be starting at least 10 runs a second. A
  manually driven engine runs no tick loop, so its limit stays open unless the test drives it.
- **The offline tests of the wait for a slot** set that signal's two numbers before the change merges, and then stay
  (*The wait for an activation slot*). Without two such numbers nothing merges, and the owner decides.
- **Validation runs (later tasks, outside `cargo test`).**
  1. The corpus suites most sensitive to a refused start, at default settings. No start is refused and no limit is
     set. Any overloaded tick is reported with its signal and value.
  2. An in-memory engine driven until it is out of CPU, in mode `shadow`. It records the scheduling delay and the wait
     for a slot each second, at rates below, at and above what the engine can finish. That measures the scheduling
     delay under overload for the first time, and confirms or moves its two constants. It needs the probe that waits
     behind the whole queue and counts its whole delay.
  3. The DSQL engine in mode `on`, held to about 50 connections by its process's open-file limit: 100 workflows a
     second for two minutes, which it can finish, and then 250 for two minutes. It follows the first two and the
     offline tests. It records every signal, the limit and the state each second, with the waits of each class. The
     first step gives the wait for a slot on DSQL while the engine keeps up. The second shows which signal sees the
     overload and how many seconds after the rate rises, how fast and how far the limit falls, and that admitted
     workflows finish and no poll or completion is refused. If workflows stop finishing while no signal crosses, the
     signals are missing something, and the finding comes back to this design.

## Known Limits

- **An overload with few starts gets no relief from this limit.** Refusing the few would not help. Background
  work that reads the overloaded state slows down instead.
- **A node with very few connections is not protected all the way down.** The limit never goes below 10 starts a
  second. Ten connections that each serve an operation in 180 ms free 55 a second. At six commits a workflow, that
  node finishes at most about 9 workflows a second. Ten starts a second are then too many, and no limit helps.
- **A large overload takes a while to cut** (*Availability*).
- **A longer stall counts as an overload.** When every commit hangs for two seconds, a limit is set if at least 10
  starts a second are arriving. How much shorter a stall must be to set none depends on how busy the node was: about
  0.8 s of a silent database with half its connections in use, 0.5 s with 80%, 0.4 s with 90% (*The start limit*).
  Where slots and connections are left for everything that arrives meanwhile, it can last about 1.7 s.
- **On a quiet node, two stuck commits are enough.** With fewer than 100 samples in the window, the second-longest
  piece in progress is the value. When two commits hang on dead connections for more than about five seconds, the
  engine becomes overloaded although it could keep up. Below 10 starts a second that refuses nobody, but background
  work slows down until a minute after one of them ends. From 10 up to where a window holds 100 commits, a limit is
  set too, and falls towards 10 while both hang. One stuck commit does neither.
- **On a quiet node, one piece of work that hangs alone is not seen.** If the store hangs while a single commit is
  under way and nothing else arrives, no signal shows it. A second commit that hangs does, and so do two commits or
  reads that hang waiting for a connection. A read that hangs while it holds a connection is timed by no signal. A
  start reads its workflow id before it asks for its place, so on such a node it can hang there and not be refused.
- **An overload is not seen while every signal stays under its target.** Commits must stay under 750 ms, waits for a
  connection under 300 ms, and waits for a slot and scheduling delays under their own minimums, for 99 in 100 of each.
  That is the price of targets that an engine which keeps up never reaches.
- **A host program can cause a scheduling delay.** An engine embedded in another program shares its threads. If that
  program blocks them for more than about 50 ms in every three seconds, for five seconds or more, the engine reads as
  overloaded, and its starts can be refused from 10 a second up. The delay is real, though the engine did not cause it.
- **Background work that is itself the overload can swing.** It slows down while the engine is overloaded, the engine
  recovers, and a minute later the work speeds up again. How far it slows, and how it speeds up, belongs to that work's
  own spec.

## Decisions

1. **Five overloaded ticks in a row come before the first refusal.** One short stall can fill four, so the fifth is the
   first that says the trouble lasts. The cost: a real overload is acted on about 4 seconds later. At 1,000 starts a
   second that lets in about 4,000 more.
2. **The lowest targets are 750 ms for a commit and 300 ms for a connection.** Each is more than twice what an engine
   that kept up showed, and below what the engine showed at 1,000 starts a second, when it was overloaded. The cost:
   these two don't see an overload that stays below them. With 50 connections at 250 starts a second both did, and
   the wait for a slot is there to see that one.
3. **The lowest target of the scheduling delay is 25 ms, and provisional.** It is more than twice what the corpus
   showed. No run has measured this delay behind the whole queue, or on an engine out of CPU. The in-memory run does
   both, and confirms or moves the number before the change merges. The cost: until then the number is a judgement.
4. **Background work reads a state of its own, and not whether a limit is set.** Batches can overload an engine that no
   client starts runs on, and there is then no limit to read. The cost: one more thing for an operator to know, and
   batches that cause the overload can slow down and speed up about once a minute.
5. **The limit falls by about a tenth every 6 seconds.** A larger step would refuse starts that the engine has room for,
   and no run has measured how fast is right. The cost: from 1,000 starts a second it takes about 80 seconds to reach
   250, with slow workflows and some timed-out starts meanwhile. The overload run on DSQL measures it.

**Two are the owner's:**

6. **Ten starts a second are always admitted.** Recommended. It is a promise to clients: no engine stops taking new
   work, and one that gets at most ten starts a second refuses none, whatever else loads it. The ten are for each
   server process, not for each client and not for the whole service: five nodes always admit 50. The cost: a node
   with about ten slow connections finishes at most about 9 workflows a second, and no limit protects it. A lower
   floor would protect it, and would refuse starts on quiet nodes that something else has overloaded.
7. **The overload run on DSQL.** Recommended, after everything that costs nothing. It holds the engine to 50
   connections and offers 100 workflows a second for two minutes, then 250 for two. It costs about $4 to $5, with an
   estimate made on the day. Without it, no run has shown that the engine sees and sheds the overload it could not
   see before, and the wait for a slot rests on an in-memory test alone.

**One question comes back to the owner before anything lands,** if the offline test finds no two numbers for the wait
for a slot. This change would then be worse than the rule in the code in one measured overload. With 50 connections at
250 starts a second no workflow finished. The rule in the code refuses there, and this one would not without that
signal. It is unlikely: in small models, the longest wait on a node that keeps up was 164 ms, and the shortest under
overload 1,550 ms.
