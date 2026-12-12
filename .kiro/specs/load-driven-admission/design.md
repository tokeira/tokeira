# Design Document: Admission That Follows Load

## Overview

The engine measures how far behind it is falling, once a second, and limits new-run starts only when a
measurement shows overload. Three pieces do this:

1. **Measurements.** Four load signals are recorded as the work happens: how late a runtime task runs after it
   is woken, how long a DSQL commit takes, how long a DSQL operation waits for a connection permit, and how
   many DSQL commits fail.
2. **The start limit.** Once a tick, a deterministic rule reads the signals and the tick's start counts and
   decides whether the limit is open, set, cut, held, raised or reopened. A token bucket applies the limit.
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
- `ClassBudgets::acquire` records `permit_wait` where it already records
  `record_dsql_class_permit_wait_duration`. The fast path, a permit taken at once, records a near-zero wait.
  That keeps the baseline honest.
- `DsqlRunRepository::record_commit_operation_result` records `commit_time` and counts `commits`, for
  `commit_transition` and `commit_transition_for_bundle`. It counts `failed_commits` for the outcome it already
  labels `error`. A serialization conflict and a lost lease fence are not failures here: the first is
  contention on one key, the second is ownership moving. Neither says the engine is overloaded.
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

- **Latency signals.** The tick keeps the last three ticks' drained counts. Their sum gives the window. The
  value is the larger of the window's p99 and the signal's resolution (Requirements 3.4, 3.10). That equals
  the p99 of the samples with each one shorter than the resolution counted as the resolution, so the
  histogram itself stays the same for every signal. A ring of the last 600 window values gives the baseline,
  their minimum (Requirement 3.5). The target is `min(2 × baseline, ceiling)` (Requirement 3.6).
- **Why a resolution.** An idle runtime wakes a task in a few microseconds. Twice that would be a target that
  ordinary jitter at moderate load exceeds, and the limit would be cut with nothing overloaded. With a 1 ms
  resolution, no latency target is below 2 ms.
- **Error ratio.** The tick keeps the last three ticks' commit and failure counts. The value is failures over
  commits in the window, and the target is 1% (Requirement 3.7).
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

pub enum Decision { Open, Set, Cut, Hold, Raise, Reopen }

impl StartLimit {
    /// `refuse` is true in mode `on` and false in mode `shadow`.
    pub fn new(refuse: bool) -> Self;

    /// Asks for one new-run start's place. Never waits. In shadow mode always Ok.
    pub fn admit(&self, call: &'static str) -> Result<(), StartRefusedForLoad>;
    pub fn admit_at(&self, now: Duration, call: &'static str) -> Result<(), StartRefusedForLoad>;

    /// Applies one tick's readings and returns its decision.
    pub fn tick_at(&self, now: Duration, readings: &[SignalReading]) -> Decision;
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

**The bucket** (Requirement 4.10) refills at the limit's rate and holds at most `max(1, 0.1 × limit)`
tokens. Setting the limit from open starts the bucket full. Changing the limit keeps the tokens, clipped to
the new size.

**The rule, once a tick.** `admitted` and `refused` are this tick's counts, and both are drained.
*Binding* means `refused ≥ 1`; in shadow mode the would-be refusals count. The *admitted rate* is admitted
starts over the window's three ticks, divided by 3 s.

| Limit before | Tick | Decision | Limit after |
| --- | --- | --- | --- |
| open | overloaded | `set` | `max(1, 0.9 × admitted rate)`; last cut = now (4.2, 4.9) |
| open | healthy | `open` | open (4.1) |
| set at `L` | overloaded, last cut ≥ 6 s ago, and the new value is below `L` | `cut` | `max(1, 0.5 × L, 0.9 × admitted rate)`; last cut = now (4.3, 4.5, 4.9) |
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

The quiet run is counted in ticks, not seconds, so a late tick never shortens it.

**If the tick loop stops**, nothing can raise or reopen the limit. The loop therefore holds a guard that, on
drop, opens the limit and logs an error, so an engine whose tick loop died fails open rather than throttled.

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
- A call takes at most one place. Its resolution loop can reach a new-run branch more than once, after a lost
  start race, so the body remembers that it was admitted.
- Start and signal-with-start return `anyhow::Error::new(StartRefusedForLoad)`. Multi-operation returns a new
  variant, `MultiOperationError::StartRefusedForLoad`, so the edge reports it as the start leg's failure.

#### Admission for `StartActivityExecution` (`tokeira-edge/src/chasm_activity.rs`)

The CHASM engine runs a start's initializer only after the business-id policy has decided to create the
execution, and before anything is written (`ChasmEngine::start_with_initializer`). The activity bridge
already uses that initializer to refuse a start whose callbacks cannot be attached. `ActivityBridge` gains
`start_limit: Option<Arc<StartLimit>>`, and `start_activity`'s initializer asks it for a place first, once
per call. Without one, the initializer aborts creation and notes the refusal. The bridge then answers
`EdgeError::StartRefusedForLoad` rather than the abort's CHASM error.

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
| `tokeira_admission_signal_value` | gauge | `signal` | 7.1. Seconds, or a ratio for `commit_failures`; not set while a signal has no measurement. |
| `tokeira_admission_signal_target` | gauge | `signal` | 7.2 |
| `tokeira_admission_start_limit` | gauge | none | 7.3. Starts a second; 0 while open. |
| `tokeira_admission_decisions_total` | counter | `decision` | 7.4. One per tick. |
| `tokeira_admission_starts_refused_total` | counter | `call` | 7.5 |
| `tokeira_admission_starts_would_refuse_total` | counter | `call` | 7.6 |

`call` is one of `start_workflow_execution`, `signal_with_start_workflow_execution`,
`execute_multi_operation`, `start_activity_execution` or, once served, `start_nexus_operation_execution`.

A `set` or `cut` logs one `warn` line, and a `reopen` one `info` line. The line names the new limit, and each
signal above its target with its value and target (Requirement 7.7). For example:

```text
start limit cut to 9180 starts/s; scheduling_delay p99 4.1 ms above target 2.0 ms
```

## Data Models

Nothing is stored. All state is in memory and starts afresh with the process.

**Constants.** These are fixed in code, in the `admission` module (Requirement 3.3).

| Constant | Value | From |
| --- | --- | --- |
| Tick | 1 s | Glossary |
| Window | 3 ticks | Glossary, 3.4 |
| Baseline span | 600 ticks | 3.5 |
| Target | `min(2 × baseline, ceiling)`; 1% for `commit_failures` | 3.6, 3.7 |
| Cut factor | 0.9 × admitted rate | 4.2, 4.3 |
| Cut cooldown | 6 s | 4.3, 4.4 |
| Deepest cut | half the limit before the cut | 4.5 |
| Raise step | 0.5% to 5% of the limit at the last cut, over 30 s; at least 1 start/s | 4.6 |
| Reopen | 60 healthy, non-binding ticks in a row | 4.8 |
| Floor | 1 start/s | 4.9 |
| Burst | 0.1 s of the limit, at least 1 start | 4.10 |
| Probe interval | 5 ms | 3.1 |
| Fewest samples for a measurement | 100 in the window | 3.8 |
| Resolution | per latency signal, below | 3.10 |

**Signals.**

| `signal` | What | Recorded in | Resolution | Ceiling |
| --- | --- | --- | --- | --- |
| `scheduling_delay` | Time from a yield to the next poll of the probe task | runtime probe | 1 ms | 50 ms |
| `commit_time` | Time of one `commit_transition` or `commit_transition_for_bundle` | `DsqlRunRepository` | 1 ms | 250 ms |
| `permit_wait` | Time to take a DSQL class permit | `ClassBudgets::acquire` | 1 ms | 100 ms |
| `commit_failures` | Failed commits over commits | `DsqlRunRepository` | — | target fixed at 1% |

A ceiling is the value no baseline may excuse. It bounds the target when the engine started under load and
learned a high baseline, or when a long plateau raised it. A resolution is the shortest duration the signal
tells apart, so it is the lowest value the signal can show, and half its lowest target. Every ceiling and
resolution is checked by the shadow run (*Testing Strategy*) before the slice that sets mode `on` as the
default lands.

**Rule state** (inside `StartLimit`):

| Field | Meaning |
| --- | --- |
| `limit: Option<f64>` | `None` while open; starts a second while set |
| `last_cut_at: Duration`, `limit_at_last_cut: f64` | When the last set or cut happened and what it left; for the cooldown and the raise step |
| `quiet_ticks: u32` | Healthy, non-binding ticks in a row |
| `admitted_window: [u64; 3]` | Admitted starts in each of the window's ticks |
| `tokens: f64`, `refilled_at: Duration` | The bucket |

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
*Components and Interfaces*: set, cut, hold, raise and reopen with the stated values, the cooldown, the
deepest cut, the floor, the raise step and the 60-tick reopen.

**Validates: Requirements 3.9, 4.2, 4.3, 4.4, 4.5, 4.6, 4.7, 4.8, 4.9**

### Property 3: The rule's safety bounds hold

*For any* such sequence, checked on the outputs alone without the model: no two cuts are less than 6 s apart;
no cut leaves less than half the limit before it, or raises it; a set limit is never below 1 start a second;
a raise happens only on a healthy, binding tick; and an overloaded tick never raises or reopens. This property
guards against a defect that the implementation and the model share.

**Validates: Requirements 4.4, 4.5, 4.7, 4.9**

### Property 4: The bucket admits at the limit, with a tenth-of-a-second burst

*For any* set limit `L` and any sequence of start times over an interval `T` in which the limit does not
change, the starts admitted are at most `L × T + max(1, 0.1 × L)`. When starts arrive faster than `L`
throughout, at least `⌊L × T⌋ − 1` are admitted. Every `admit_at` returns without waiting.

**Validates: Requirements 2.4, 4.10**

### Property 5: Shadow mode decides as `on` and refuses nothing

*For any* sequence of ticks and starts, a shadow limit returns `Ok` to every start. Its would-be refusals, by
call, equal the refusals an `on` limit makes for the same sequence, and the two make the same decisions and
reach the same limits.

**Validates: Requirements 5.2, 5.3, 5.4, 7.6**

### Property 6: Readings follow the signal rules

*For any* per-tick drained histograms and commit counts, each latency reading's value is the larger of the
p99 of the window's merged counts and the signal's resolution, or `None` with fewer than 100 samples. Its target is `min(2 × baseline, ceiling)`, where
the baseline is the lowest window value of the last 600 ticks. The error-ratio value is failures over commits
in the window, with target 1%, or `None` with fewer than 100 commits. A tick is overloaded exactly when some
value is above its target.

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
limit gauge equals the limit (0 while open), and the decision counter has moved by exactly one, under that
tick's decision. The refused counters, by call, equal the refusals. A log line is written on exactly the
ticks that set, cut or reopen, and it names every signal above its target.

**Validates: Requirements 7.1, 7.2, 7.3, 7.4, 7.5, 7.7**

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

- **Property tests (required).** Properties 1–12 use `proptest`, the workspace standard, with at least 100
  cases each, tagged `// Feature: load-driven-admission, Property N: <name>`. Properties 1–6, 8 and 12 drive
  `StartLimit` and the signal reduction through the `_at` methods with generated times. They never sleep and
  never read a clock.
- **Unit tests (example-based).**
  - The exact status, detail and message of each refusal in the error table, including the multi-operation
    failure's two legs.
  - The probe records one sample per yield.
  - A permit taken at once still records a wait.
  - `record_commit_operation_result` counts failures only for its `error` outcome.
  - The guard opens the limit when the tick loop ends.
  - `start_admission` parses its three values, defaults to `on` and rejects others.
  - `cap_poll_admission = 0` is refused.
- **Integration tests.**
  - An in-memory engine in mode `off` builds no limit and no tick loop.
  - An engine in mode `on` with a limit forced to 1 start a second refuses the second of two immediate
    `StartWorkflowExecution` calls over gRPC with the overloaded refusal, and the run count does not move.
  - The Temporal Rust SDK client, already a test dependency of `tokeira-engine`, retries that refusal and
    succeeds once the limit allows.
- **Placement.**
  - Property 7: `tokeira-observability`.
  - Properties 1–6, 8 and 12: `crates/tokeira-runtime/src/admission/`. Property 12 records through
    `metrics-util`'s `DebuggingRecorder`, as the runtime's other metric tests do.
  - Property 9: beside the lifecycle tests in `tokeira-runtime`.
  - Property 10 and the engine integration tests: `tokeira-engine`.
  - Property 11, the gate, and the edge refusal mapping: `tokeira-edge`.
  - Config tests: `tokeira-config`.
  - Storage recording: `tokeira-storage`.
- **Validation runs (later tasks, outside `cargo test`).**
  1. Mode `shadow` on the 16-core load rig, stepping the start rate from 2,000 to 14,000 a second. It records
     each signal's value and target per tick, and where the first would-be cut falls. That run confirms or
     moves the ceilings and resolutions, and the probe interval.
  2. Mode `on` at 13,000 and 14,000 a second. This shows the limit holding median and p99 latency near their
     12,000-a-second values, refusing the excess, with no task poll refused.
  3. The functional conformance corpus with the default mode `on`. A decision other than `open` during the
     corpus is reported, from the decision counter and the log line.

## Known Limits

If the engine is overloaded while starts are rare, the limit is set near its floor. It then rises by one
start a second for each binding tick, or reopens after a quiet minute. Starts can't relieve that overload
anyway, and the reopen bounds the cost.
