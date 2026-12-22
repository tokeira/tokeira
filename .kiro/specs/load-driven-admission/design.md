# Design Document: Admission That Follows Load

## Overview

The engine measures how far behind it is falling, once a second, and limits new-run starts only when a
measurement shows overload. Three pieces do this:

1. **Measurements.** Four load signals are recorded as the work happens: how late a runtime task runs after it
   is woken, how long a DSQL commit takes, how long a commit or a read waits for a DSQL connection, and how many
   DSQL commits fail.
2. **The start limit.** Once a tick, a deterministic rule reads the signals and the tick's start counts and
   decides whether the limit is open, set, cut, held, raised or reopened. A token bucket applies the limit.
   The rule acts only when a signal is above a target no healthy engine reaches, and only when starts are fast
   enough to be the cause.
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
- [lane-run-concurrency](../lane-run-concurrency/requirements.md) owns the lane budget and its overloaded
  refusal. Both stay as they are; the start refusal reuses the refusal's wire shape.
- [api-conformance-multi-operation](../api-conformance-multi-operation/requirements.md) owns how a failed start
  leg is reported. A start leg refused for load is reported the same way.
- `tokeira-storage` owns DSQL connection permits and the commit path. It records the three DSQL measurements;
  the runtime reads them.
- [dsql-healthy-connections](../dsql-healthy-connections/design.md) owns when an operation waits for a
  connection and how the classes take turns (its *Class admission*). A node's connections are one pool without
  reserves, so a wait means that every connection the node holds is in use. This design adds what is recorded
  about a wait, and depends on no class's share.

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

### Storage measurements (`tokeira-storage`)

```rust
/// The DSQL measurements the runtime's start limit reads. One per DSQL director.
pub struct StorageSignals {
    pub commit_time: LatencyHistogram,
    pub permit_wait: LatencyHistogram,
    pub commits: AtomicU64,
    pub failed_commits: AtomicU64,
}
```

- `DsqlConnectionDirector` creates one `StorageSignals` and exposes it as `signals() -> Arc<StorageSignals>`.
- `ClassAdmission::acquire` records the wait of every operation of class `commit` or `read` into `permit_wait`,
  once, when the wait ends:
  - A connection granted at once records a near-zero wait. Without those, the p99 would be that of the slow
    waits alone.
  - A wait the caller gives up records the time it lasted (Requirement 3.11). In an overload the longest waits
    are the ones clients time out of. Left out, the signal would look healthiest when no one is served.
- **Why only `commit` and `read`** (Requirement 3.12). A start reads the workflow id's current run and commits
  the new one. Each class has its own line for connections, first come, first served, so the waits in those two
  lines are the waits the start itself would have. A backlog of `projection`, `maintenance` or `control` work
  can wait for seconds in its own line while a start is served at once, and refusing the start would not
  shorten it. If such a backlog slows commits and reads too, their own waits show it.
- One measurement covers both classes. A start needs both, and one p99 over them rises as soon as 1 in 100 of
  their waits is long.
- The class histogram `tokeira_dsql_class_permit_wait_duration_seconds` records the same waits for all five
  classes, given-up ones included, each under its `class` (Requirement 7.11).
- `DsqlRunRepository::record_commit_operation_result` records `commit_time` and counts `commits`, for
  `commit_transition`. A bundle commit runs through it once, so it is counted once. The time runs from the
  repository call to its outcome, so it includes the commit's wait for a connection. It counts `failed_commits`
  for the outcome it already labels `error`. A serialization conflict and a lost lease fence are not failures
  here: the first is contention on one key, the second is ownership moving. Neither says the engine is
  overloaded.
- `DsqlRunRepository` receives the director's handle when it is built.

The in-memory store records nothing. An in-memory engine therefore has one signal, the scheduling delay. The
other three have no measurement, so they never show overload.

### Start admission (`tokeira-runtime`, new module `admission`)

#### The scheduling-delay probe

One task loops for the engine's life. Every 5 ms it notes the time, calls `tokio::task::yield_now()`, and
records how long it took to run again. A yielded task goes to the back of its worker's run queue, so the wait
is the time a woken task spends queued behind others. That is 200 samples a tick and 600 a window.

#### Signals

Each tick turns the drained measurements into one reading per signal:

```rust
pub struct SignalReading {
    pub signal: &'static str,  // "scheduling_delay", "commit_time", "permit_wait", "commit_failures"
    pub value: Option<f64>,    // seconds for latency signals, a ratio for commit_failures; None = no measurement
    pub target: f64,
}
```

- **Latency signals.** The tick keeps the last three ticks' drained counts. Their sum gives the window, and the
  value is the window's p99 (Requirement 3.4). A ring of the last 600 window values gives the baseline, their
  minimum (Requirement 3.5). The target is `2 × baseline`, held between the signal's minimum and its ceiling
  (Requirement 3.6), and then taken to the end of the histogram bucket it falls in (Requirement 3.10).
- **Why a minimum.** Twice the usual value is not overload when the usual value is tiny. An idle engine wakes a
  task in microseconds, and waits under 1 ms for a connection. Twice that is a delay no client can notice, and
  one busy moment exceeds it. The minimum is where a delay starts to say something, whatever the engine is used
  to: at least twice the highest value a healthy engine was measured to show.
- **Why the target ends its bucket.** The histogram tells two durations apart only when they fall in different
  buckets, and a p99 is reported as its bucket's end. A target inside a bucket would make that same bucket read
  as above it, although the true p99 may be below. With the target at its bucket's end, a value above it lies in
  a later bucket, so the true p99 is above the target too. An equal value is not above it. The two also differ by
  at least 6%, so a log line that shows them to a tenth of a millisecond never shows the same number twice.
- **Error ratio.** The tick keeps the last three ticks' commit and failure counts. The value is failures over
  commits in the window, and the target is 1% (Requirement 3.7). Exactly 1% is within it.
- **No measurement.** A signal with fewer than 100 samples in the window has value `None` and counts as
  within target (Requirement 3.8). For the error ratio, each commit is a sample.
- **Why 100 samples.** At low traffic a window holds a handful of commits. One slow commit is then the p99,
  and one failed commit in 20 is a 5% error ratio. Either would cut the limit with nothing overloaded. The
  probe gives 600 samples a window, so the scheduling delay is always measured. The DSQL signals are measured
  once traffic is high enough for overload to be possible.
- A tick is overloaded when any value is above its target (Requirement 3.9).

#### The start limit

`StartLimit` holds the rule's state, the token bucket and the tick's counters. All its logic is in methods
that take the time as an argument, so a test drives it with generated times and readings
(Requirement 8.1). The production wrappers read `tokio::time::Instant`, measured from the limit's creation.
A monotonic clock is the right one here: the limit judges rates and gaps between ticks, not stored deadlines.
It also follows tokio's paused time in tests and in the simulator.

```rust
pub struct StartLimit { /* mode, open flag, counters, Mutex<LimitState> */ }

pub enum Decision { Open, FewStarts, Set, Cut, Hold, Raise, Reopen }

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
*Binding* means `refused ≥ 1`; in shadow mode the would-be refusals count. The *admitted rate* is admitted
starts over the window's three ticks, divided by 3 s.

| Limit before | Tick | Decision | Limit after |
| --- | --- | --- | --- |
| open | overloaded, admitted rate at least 10 starts/s | `set` | `max(10, 0.9 × admitted rate)`; last cut = now (4.2, 4.9) |
| open | overloaded, admitted rate below 10 starts/s | `few_starts` | open (4.11) |
| open | healthy | `open` | open (4.1) |
| set at `L` | overloaded, last cut ≥ 6 s ago, and the new value is below `L` | `cut` | `max(10, 0.5 × L, 0.9 × admitted rate)`; last cut = now (4.3, 4.5, 4.9) |
| set at `L` | overloaded otherwise | `hold` | `L` (4.4) |
| set at `L` | healthy, binding | `raise` | `L + max(1, step)` (4.6) |
| set at `L` | healthy, not binding, fewer than 60 such ticks in a row | `hold` | `L` (4.7) |
| set at `L` | healthy, not binding, the 60th such tick in a row | `reopen` | open (4.8) |

- `step = L_cut × (0.005 + 0.045 × min(t, 30 s) / 30 s)`, where `L_cut` is the limit the last cut (or set)
  left and `t` is the time since it. The step grows evenly from 0.5% to 5% of `L_cut` over 30 s, then stays at
  5%. Raises add a fixed amount between cuts, and cuts multiply. So the limit climbs back slowly and falls fast.
- A cut never raises the limit. Where `0.9 × admitted rate` is at or above `L`, as when the engine is
  overloaded by work other than new starts, or the limit is already at its floor, the tick holds.
- An overloaded or binding tick resets the run of quiet ticks.
- **Why too few starts set no limit.** A limit helps only when starts are the load. Below 10 a second they are
  not: on the measured engine, 16 cores 0.89 busy at 13,000 workflows a second, a workflow costs about 1.1 ms of
  CPU, so ten a second take about 1% of one core. An engine that is overloaded while it admits so few is
  overloaded by other work. Refusing the starts would hurt their clients and relieve nothing.
- **The lowest limit is the same 10 starts a second.** A rate too low to be the cause of an overload is also too
  low to be worth cutting to, and an engine that always admits some work never goes silent for new clients.

The quiet run is counted in ticks, not seconds, so a late tick never shortens it.

**The overloaded engine** (Requirement 9). The rule also keeps one flag beside the limit. An overloaded tick
raises it, whatever the admitted rate. It falls when the limit is open and 60 ticks in a row have been healthy.
A set limit opens only after such a minute, so the flag is up whenever a limit is set, and falls in the tick that
opens it.

Background work reads this flag and not the limit. Work such as a batch of terminations can overload an engine
that no client is starting runs on. There is then no limit, since there are too few starts, but the batches should
still slow down. The flag's minute is the limit's own, so work that follows it does not flap from second to
second.

**If the tick loop stops**, nothing can raise or reopen the limit, or lower the flag. The loop therefore holds a
guard that, on drop, opens the limit, lowers the flag and logs an error, so an engine whose tick loop died fails
open rather than throttled (Requirement 9.7).

#### The tick loop

```rust
/// Spawns the probe and the tick loop. `storage` is None for the in-memory store.
pub fn spawn(limit: Arc<StartLimit>, storage: Option<Arc<StorageSignals>>, shutdown: CancellationToken)
    -> JoinHandle<()>;
```

A `tokio::time::interval` of 1 s with `MissedTickBehavior::Delay`. Each tick drains the measurements, builds
the readings, calls `tick_at`, then reports. The loop runs on the runtime it measures. On a CPU-bound engine
its ticks come late, but they still come, and the lateness is what the probe measures.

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
  - spawns the tick loop with the DSQL director's `signals()`, or `None` for the in-memory store;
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
| Cut factor | 0.9 × admitted rate | 4.2, 4.3 |
| Cut cooldown | 6 s | 4.3, 4.4 |
| Deepest cut | half the limit before the cut | 4.5 |
| Raise step | 0.5% to 5% of the limit at the last cut, over 30 s; at least 1 start/s | 4.6 |
| Reopen | 60 healthy, non-binding ticks in a row | 4.8 |
| Fewest starts for a limit, and the lowest limit | 10 starts/s | 4.2, 4.9, 4.11 |
| Burst | 0.1 s of the limit, at least 10 starts | 4.10 |
| Probe interval | 5 ms | 3.1 |
| Fewest samples for a measurement | 100 in the window | 3.8 |
| Minimum and ceiling | per latency signal, below | 3.6, 3.13 |

**Signals.**

| `signal` | What | Recorded in | Minimum | Ceiling |
| --- | --- | --- | --- | --- |
| `scheduling_delay` | Time from a yield to the next poll of the probe task | runtime probe | 25 ms | 50 ms |
| `commit_time` | Time of one `commit_transition`, its wait for a connection included | `DsqlRunRepository` | 750 ms | 1.5 s |
| `permit_wait` | Time a commit or a read waits for a connection, until it gets one or gives up | `ClassAdmission::acquire` | 300 ms | 400 ms |
| `commit_failures` | Failed commits over commits | `DsqlRunRepository` | — | target fixed at 1% |

At their buckets' ends, the lowest targets are 26.6, 786.4 and 327.7 ms, and the highest 53.2, 1,572.9 and
426.0 ms.

A ceiling is the value no baseline may excuse. It bounds the target when the engine started under load and
learned a high baseline, or when a long plateau raised it.

**Why these values.** The readings are those of [requirements](requirements.md), *What the signals read*.

| Constant | Highest healthy reading | Reading under overload | Reason |
| --- | --- | --- | --- |
| `scheduling_delay` minimum, 25 ms | 10.2 ms, debug build | not measured | More than twice 10.2 ms. The CPU-bound run measures what an engine out of CPU shows, and confirms or moves this value. |
| `scheduling_delay` ceiling, 50 ms | — | not measured | Twice the minimum. The same run confirms or moves it. |
| `commit_time` minimum, 750 ms | 360.4 ms, in the first seconds; 213.0 ms after | half the commits above 0.9 s with 9,000 connections; at most 262.1 ms with 50 | More than twice 360.4 ms, and below the median commit on 9,000 connections. With 50, the wait is the signal to watch. |
| `commit_time` ceiling, 1.5 s | — | mean 2.0 s | Below the mean commit under overload, so no baseline hides one like it. |
| `permit_wait` minimum, 300 ms | 131.1 ms, in the first seconds; 53.2 ms after | 0.51 s and 2.36 s at 1,000 a second; at most 229.4 ms with 50 connections at 250 a second, given-up waits left out | More than twice 131.1 ms, and below the first two. *Known Limits* has the third. |
| `permit_wait` ceiling, 400 ms | — | 0.51 s | Its bucket ends at 426.0 ms, below 0.51 s. |
| `commit_failures`, 1% | none failed | at most 2 of 375,031 | No run has shown failures under overload. The signal covers a store that refuses commits, not a slow one. |
| Fewest starts, 10/s | 4 starts/s in memory, with nothing overloaded | 250 starts/s | About 1% of one core's work (*The start limit*). The lowest rate at which a DSQL engine was measured overloaded, with 50 connections, is 25 times higher. |

A 300 ms wait would be long for one operation, but it is a p99 of a pool whose every connection is busy. A node
that has just started, or whose fleet has no connections left to give, works through its load with short waits:
the 50-connection node completed every workflow with waits of 32.8 to 53.2 ms.

**When overload shows.** At 1,000 workflows a second both store signals cross. More than half of the commits took
longer than the 786.4 ms target, where 1 in 100 is enough. A read's wait of 0.51 s was above 327.7 ms. A commit is
measured when it ends, so the first one too slow shows 0.8 s after it began, and the next tick reads it. The
limit is therefore set in the first tick after 1 in 100 of the window's commits ended too slow.

**Rule state** (inside `StartLimit`):

| Field | Meaning |
| --- | --- |
| `limit: Option<f64>` | `None` while open; starts a second while set |
| `last_cut_at: Duration`, `limit_at_last_cut: f64` | When the last set or cut happened and what it left; for the cooldown and the raise step |
| `quiet_ticks: u32` | Healthy, non-binding ticks in a row |
| `healthy_ticks: u32`, `overloaded: bool` | Healthy ticks in a row, and whether the engine is overloaded; mirrored in an atomic for `is_overloaded` |
| `admitted_window: [u64; 3]` | Admitted starts in each of the window's ticks |
| `tokens: f64`, `refilled_at: Duration` | The bucket |

## Availability

- **What can be refused:** a client's start that would create a run, while the engine is overloaded and admits at
  least 10 starts a second. At least 10 a second are always admitted. Everything else keeps being answered:
  polls, completions, signals, updates, queries, lists, and starts that return a run already there.
- **How:** at once, without waiting, with an error that SDKs retry after a backoff. Nothing has been written.
- **For how long:** while the overload lasts, and then until the rising limit stops turning starts away. A
  healthy engine refuses nothing, whatever the rate of starts.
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
*Components and Interfaces*: set, few starts, cut, hold, raise and reopen with the stated values, the cooldown,
the deepest cut, the lowest limit, the raise step and the 60-tick reopen.

**Validates: Requirements 3.9, 4.2, 4.3, 4.4, 4.5, 4.6, 4.7, 4.8, 4.9, 4.11**

### Property 3: The rule's safety bounds hold

*For any* such sequence, checked on the outputs alone without the model: no two cuts are less than 6 s apart;
no cut leaves less than half the limit before it, or raises it; a set limit is never below 10 starts a second;
a set or a cut happens only on an overloaded tick, and a set only when at least 30 starts were admitted in the
window; a raise happens only on a healthy, binding tick; and an overloaded tick never raises or reopens. This
property guards against a defect that the implementation and the model share.

**Validates: Requirements 4.4, 4.5, 4.7, 4.9, 4.11, 4.12**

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

*For any* per-tick drained histograms and commit counts, each latency reading's value is the p99 of the window's
merged counts, or `None` with fewer than 100 samples. Its target is `2 × baseline`, held between the signal's
minimum and ceiling and taken to its bucket's end, where the baseline is the lowest window value of the last 600
ticks. The error-ratio value is failures over commits in the window, with target 1%, or `None` with fewer than
100 commits. A tick is overloaded exactly when some value is above its target, and a value above its target means
that the window's true p99 is above it too.

**Validates: Requirements 3.4, 3.5, 3.6, 3.7, 3.8, 3.9, 3.10**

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
is written on exactly the ticks that set, cut or reopen the limit, or that begin or end an overload without one,
at most one a tick, and it names every signal above its target.

**Validates: Requirements 7.1, 7.2, 7.3, 7.4, 7.5, 7.7, 7.8, 7.9, 7.10**

### Property 13: An idle or healthy engine never refuses a start

*For any* sequence of ticks and starts, at any rate, in which no latency sample is longer than its signal's
minimum and at most 1% of the commits in any window fail, whatever baselines the engine has learned: every start
is admitted, the limit is open after every tick, and the engine is never overloaded. The samples go through the
histograms and the readings, so the minimums, the buckets and the comparison are all part of what is checked.

**Validates: Requirements 3.6, 3.10, 4.1, 4.12**

### Property 14: Ten starts a second are never refused

*For any* readings at all, overloaded for as long as may be, and any starts of which no more than 10 fall within
any one second: every start is admitted, whether or not a limit is set.

**Validates: Requirements 4.9, 4.10, 4.11**

### Property 15: The overloaded state follows the ticks

*For any* sequence of ticks and starts, in mode `on` or `shadow`, `is_overloaded` after a tick is true exactly
when the limit is set or one of the last 60 ticks was overloaded. It is true from the first overloaded tick on,
even when no start ever arrives.

**Validates: Requirements 9.1, 9.2, 9.3, 9.5**

### Property 16: A call takes one place

*For any* client start of any of the four calls, and any number of lost races or failed commits before it ends,
within the attempts a call makes: the count of admitted starts rises by exactly one, and the call is not refused
for load after it was admitted, even when the limit would refuse the next call.

**Validates: Requirements 4.13, 4.14**

### Property 17: Exactly the commits' and the reads' waits count

*For any* mix of operations of the five classes, each granted a connection at once, granted one after a wait, or
given up while waiting: `permit_wait` holds one sample for each `commit` and each `read` operation, in the bucket
of the time it waited, and none for the other classes. The class histogram holds one for every operation.

**Validates: Requirements 3.11, 3.12, 7.11**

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

- **Property tests (required).** Properties 1–17 use `proptest`, the workspace standard, with at least 100
  cases each, tagged `// Feature: load-driven-admission, Property N: <name>`. Properties that drive a runtime
  run 64. Properties 1–6, 8 and 12–15 drive `StartLimit` and the signal reduction through the `_at` methods with
  generated times. They never sleep and never read a clock.
- **Unit tests (example-based).**
  - The exact status, detail and message of each refusal in the error table, including the multi-operation
    failure's two legs.
  - The recorded readings against the constants. Every healthy reading in [requirements](requirements.md) is at
    most half its signal's minimum. The recorded healthy series, tick by tick, never sets a limit. Every
    overloaded reading is above its signal's highest target.
  - The probe records one sample per yield.
  - A permit taken at once still records a wait.
  - `record_commit_operation_result` counts failures only for its `error` outcome.
  - The guard opens the limit when the tick loop ends.
  - `start_admission` parses its three values, defaults to `on` and rejects others.
  - `cap_poll_admission = 0` is refused.
- **Integration tests.**
  - An in-memory engine in mode `off` builds no limit and no tick loop.
  - An engine in mode `on` whose limit has no place left refuses the next `StartWorkflowExecution` over gRPC with
    the overloaded refusal, and the run count does not move.
  - The five test files that send payloads of a megabyte or more run on an engine in the default mode.
  - The Temporal Rust SDK client, already a test dependency of `tokeira-engine`, retries that refusal and
    succeeds once the limit allows.
- **Placement.**
  - Property 7: `tokeira-observability`.
  - Properties 1–6, 8 and 12–15: `crates/tokeira-runtime/src/admission/`. Property 12 records through
    `metrics-util`'s `DebuggingRecorder`, as the runtime's other metric tests do.
  - Properties 9 and 16: beside the lifecycle tests in `tokeira-runtime`, and Property 16's
    `StartActivityExecution` case beside the activity bridge in `tokeira-edge`.
  - Property 10 and the engine integration tests: `tokeira-engine`.
  - Property 11, the gate, and the edge refusal mapping: `tokeira-edge`.
  - Config tests: `tokeira-config`.
  - Storage recording and Property 17: `tokeira-storage`.
- **Test engines run in the default mode.** `Engine::start()` and the engines the corpus runs against stay on
  `on`, so they test what is shipped. Two guards keep them from refusing a test's start: the scheduling delay must
  pass 26.6 ms at the p99, and the test must be starting at least 10 runs a second. A manually driven engine runs
  no tick loop, so its limit stays open unless the test drives it.
- **Validation runs (later tasks, outside `cargo test`).**
  1. The corpus suites most sensitive to a refused start, at default settings. No start is refused and no limit is
     set. Any overloaded tick is reported with its signal and value.
  2. An in-memory engine driven until it is out of CPU, in mode `shadow`. It records the scheduling delay each
     second at rates below, at and above what the engine can finish. That measures this signal under overload for
     the first time, and confirms or moves its two constants.
  3. The DSQL engine in mode `on`, at rates it can finish and then at 1,000 workflows a second. It records every
     signal, the limit and the state each second, with the waits of each class. No start may be refused at the
     healthy rates. At 1,000 a second the run shows which signal crosses first and how many seconds after the
     rate rises, how far the limit falls, and that admitted workflows finish and no poll or completion is refused.
     The run then repeats at 250 a second with the engine held to about 50 connections by its process's open-file
     limit. If workflows slow down in either while no signal crosses, the signals are missing something, and the
     finding comes back to this design.

## Known Limits

- **An overload with few starts gets no relief from this limit.** Refusing the few would not help. Background
  work that reads the overloaded state slows down instead.
- **A large overload takes a while to cut.** The limit falls by a tenth at most every 6 seconds while it is fully
  used. From 1,000 starts a second to 250 takes 13 cuts after the first, about 80 seconds. Workflows admitted
  meanwhile are slow to finish.
- **A commit is measured when it ends.** Commits that never end are not seen by `commit_time`. They hold their
  connections, so `permit_wait` shows them once the node's connections are spent.
- **An overload in which commits stay under 750 ms and waits under 300 ms is not seen.** That is the price of a
  target no healthy engine reaches. One was measured: with 50 connections and 250 workflows a second, none
  finished in time, while a commit took at most 180.2 ms and a wait at most 229.4 ms. Those readings leave out
  every wait that a caller gave up, which this design counts. Whether that is enough to show such an overload is
  for the third validation run.
