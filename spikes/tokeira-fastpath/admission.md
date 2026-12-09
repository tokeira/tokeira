# Admission on the fast path (design)

This is how the fast path should decide when to refuse work. None of it is built
yet. It has four parts:

- one snapshot of live signals;
- a capacity law in the style of TCP's BBR;
- a memory budget instead of counts;
- off, shadow and on modes.

## The rule

Tokeira takes no dynamic configuration, so it has no request-rate or concurrency
limits to tune. It should refuse work only when signals show it cannot take
more. In practice:

- A value that depends on the hardware is measured, not configured. A
  value that is a promise to users stays fixed. Retention, size limits and a task
  queue's rate set through the API are promises.
- A healthy engine refuses nothing. Admission control exists only for the
  moments it cannot keep up.
- When it does refuse, the refusal looks on the wire as v1.31.0's does, because
  SDKs choose their backoff from it.

## What the ceiling run showed

*The engine's own ceiling* in the README measured four logs on 16 Graviton5
cores. Three of its results shape this design:

1. **CPU ran out first.** At 13,000 workflows a second all 16 runtime threads
   were busy 0.89 of the time, with no thread busier than another. Over the
   whole ladder the durable step rose only from 16 to 22.5 ms.
2. **Past the knee, nothing refuses.** At 13,000 a workflow's median latency
   was 1.0 s over a 60-second step and 3.6 s over a 120-second one. Work in
   flight grows until clients give up.
3. **The one limit that exists refused the wrong work.** The edge admits at
   most 10,000 task polls at once. At 14,000 a second it refused 32,547 polls
   while the engine used 2.4 to 4.4 of its 16 cores. The workers' sticky polls
   went missing, each workflow's next task waited out its sticky timeout, and
   100,000 workflows piled up.

## Where this departs from v1.31.0

- **No configured limits.** v1.31.0 bounds requests with configured values:
  namespace request rates, concurrent long polls per method
  (`frontend.namespaceCount`), persistence rates. The fast path has none of
  them. It measures instead.
- **The same refusal.** A refused start gets `RESOURCE_EXHAUSTED` with a
  `ResourceExhaustedFailure` detail, cause `SYSTEM_OVERLOADED` and scope
  `SYSTEM`. That is v1.31.0's shape for a server that cannot take more, as in
  `ErrCacheFull` (`common/cache/lru.go` @ v1.31.0). The edge already maps the
  runtime's `LaneOverloaded` to it (`crates/tokeira-edge/src/grpc/errors.rs`).
- **No new reasons to fail when healthy.** A request v1.31.0 would accept from a
  healthy cluster is never refused by a healthy fast path.

## What may be refused, and what never is

**Refused under overload: requests that create runs.** That means
`StartWorkflowExecution`, `SignalWithStartWorkflowExecution`, and the start
inside `ExecuteMultiOperation`. These add work. A refused start wrote nothing,
so it costs the caller a retry and nothing else. The Rust SDK's client retries
`RESOURCE_EXHAUSTED` and waits longer than for other errors (`src/retry.rs`,
temporalio-client 1.3.0).

**Never refused for load: anything that moves work out.** That means task polls,
task completions, heartbeats and history long polls.

- **Completions.** A refused completion would time its task out, and the task
  would run again.
- **Polls.** A refused poll leaves tasks unclaimed, as the 14,000 step showed.

**Left alone: signals, updates and queries to runs already admitted.** A run's
own traffic is never refused because other runs are starting.

## Signals

The engine already runs a loop once a second for the fast path. It is
`export_stats` in `crates/tokeira-engine/src/fastpath.rs`, which copies the
store's counters to the metrics exporter. That loop takes one snapshot each tick
and hands it to the controller. Every signal is in-process:

| Signal | Source | Today |
|---|---|---|
| Runtime busy | Tokio's `RuntimeMetrics::worker_total_busy_duration`, per worker, as a share of the tick | Stable in tokio 1.54 on 64-bit targets; not read yet |
| Scheduling delay | A probe task that sleeps 10 ms and records how late it wakes, the p99 over the window | New |
| Durable step | `Stats::step_micros` (`src/stats.rs`), the change in its bucket counts since the last tick | Exists, too coarse (below) |
| Append errors | `Stats::append_errors` against `Stats::appends` | Exists |
| Starts admitted | A counter at the admission point | New |
| Memory | Resident memory against the cgroup's `memory.max` | New; needed only from step 3 of *Order of work* |

**Finer buckets.** `Stats` buckets are powers of two, so 16 ms and 22.5 ms fall
in one bucket. A law that compares against twice a baseline cannot see the
change. Eight sub-buckets to each power of two make a quantile accurate to
within 12.5%, and the histogram stays lock-free.

**The window** is the newest three ticks. A quantile is read from the bucket
counts' change over those ticks, so it describes the last three seconds, not
the process's life.

## The law

In plain words: the engine admits every start until a signal says it is
overloaded. Then it admits a little less than it was managing, and checks again.
It raises the limit only while the limit is turning starts away. Once the limit
has refused nothing for a minute and the signals are healthy, it goes away.

The law has two states:

- **Open.** No limit, and nothing refused. This is where a healthy engine stays.
- **Limited at rate C.** A token bucket admits C starts a second with a tenth of
  a second's burst. A start that finds no token is refused at once. It never
  waits.

**Overloaded** means any of these held over the window:

- the scheduling delay's p99 passed its target while the workers were more than
  half busy;
- the durable step's p99 passed its target;
- more than 1% of appends failed.

The workers' busy share guards the first test. A delay with idle workers comes
from something else, such as a blocking call, and fewer starts would not help.

**Targets are learned.** A signal's baseline is the lowest p99 it showed over
the last ten minutes, and its target is twice that. An absolute ceiling caps
the target, so a baseline that drifts upward cannot carry the target with it.
The ceiling is 250 ms for the durable step and 50 ms for the scheduling delay.

**Steps**, once a tick:

| From | When | Then |
|---|---|---|
| Open | Overloaded | Limited at 0.9 × starts admitted over the window |
| Limited | Overloaded, and the last cut was at least 6 s ago | Cut to 0.9 × starts admitted, never below half of C |
| Limited | Healthy, and the limit refused a start this tick | Raise C: 0.5% a tick, growing to 5% over 30 s since the last cut |
| Limited | Healthy, and no refusal for 60 s | Open |
| Either | Otherwise | Hold |

**Why each step:**

- **The cut follows what the engine finished, not what it was offered.**
  During overload, the offered rate says nothing about capacity.
- **The 6-second wait** is twice the window, so one stale window never causes
  two cuts.
- **Raising only while binding** keeps an idle limit from inflating. The slow
  start near the last cut keeps the engine from returning straight to the knee.
- **Returning to Open** is the rule above: no limit outlives the overload that
  set it.

**Against the ceiling run.** Offered 14,000 a second, the engine starts Open.
The scheduling delay rises as the 16 threads fill, and the law cuts to about
0.9 × 13,000. It then probes upward while refusals continue, and should settle
near 12,000. The remaining starts are refused, and the SDK retries them after
its longer backoff. Nothing piles up inside the engine. This is the prediction
the runs under *Testing* check.

**Bounds** are constants in code, not configuration:

| Constant | Value | Why |
|---|---|---|
| Window | 3 ticks of 1 s | Short enough to act within seconds; long enough for a p99 |
| Target | 2 × baseline | Room for normal variation, little for a queue |
| Ceilings | 250 ms step, 50 ms delay | Stop a drifting baseline |
| Cut | 0.9 of starts admitted, at most half per step | Under what was managed |
| Cooldown | 6 s | Twice the window |
| Probe | 0.5% rising to 5% a tick over 30 s | Approach the knee slowly |
| Return | 60 s with no refusal | Remove a limit no longer needed |
| Burst | 0.1 s of C | Absorbs the starter's batching |

## Long polls

A parked poll holds an h2 stream and a waiter. It holds no runtime state and no
DSQL session; the gate's own module says so (`crates/tokeira-edge/src/long_poll.rs`).
A count of polls therefore says little about load, so the count goes:

- **First step.** With the fast path on, the engine builds the gate with
  Tokio's largest permit count (`Semaphore::MAX_PERMITS`) instead of 10,000.
  That is a wiring change in `crates/tokeira-engine/src/lib.rs`, where the gate
  is built, and no edge change.
- **With memory.** If memory runs short, the first thing to shed is closed runs
  (below), not polls. Refusing polls is the last resort. A poll refused then gets
  v1.31.0's long-poll shape, `RESOURCE_EXHAUSTED` with cause `CONCURRENT_LIMIT`
  and scope `NAMESPACE`, at once. It never waits 250 ms for `DEADLINE_EXCEEDED`.

## Memory

The fast path evicts nothing. A closed run stays in memory at about 6.3 KiB
(claim 6), so one 12,000-a-second step left the engine at 11 GB. A memory
budget, not a count, should bound what the engine holds. It would:

- **Measure the budget.** The process's resident memory against its cgroup's
  `memory.max`, with a high-water mark and a low-water mark.
- **Shed closed runs.** Above the high-water mark, evict closed runs, oldest
  close first, until memory is back below the low-water mark.
- **Cut starts last.** Only if memory stays above the high-water mark with
  nothing left to evict does it count as overload for the law above.

Eviction needs one thing the fast path lacks: reading a closed run back from the
log when a client asks for it. That read path needs its own design, so this
document stops at the budget.

## Modes and what an operator sees

`TOKEIRA_FASTPATH_ADMISSION` selects the mode, beside the fast path's other
switches:

| Mode | What happens |
|---|---|
| `off` (default) | No controller and no refusals: today's behaviour |
| `shadow` | The controller runs and reports the limit it would set, but refuses nothing. Shadow is open-loop: its proposals never feel their own effect, so it shows direction and timing, not where the engine would settle. |
| `on` | The controller sets the limit and refuses starts |

Every tick reports its decision:

- **Metrics.** `tokeira_fastpath_admission_decisions_total`, by reason: `open`,
  `cut`, `probe`, `hold` and `reopen`. The overload reasons are `delay`,
  `step` and `errors`. Beside it, the gauge `tokeira_fastpath_admission_limit`,
  zero while Open, and `tokeira_fastpath_admission_refused_total`.
- **Logs.** A cut or a return to Open logs one line with the signals that
  caused it.

## What is new and what is reused

**Reused:**

- the once-a-second loop;
- the store's counters and histograms;
- Tokio's runtime metrics;
- the runtime's `LaneOverloaded` and the edge's mapping of it;
- `FastPathRuntime`'s start methods as the admission point (`src/route.rs`);
- the gate's existing configuration.

**New:**

- **`Signals`**, the snapshot;
- **`Admission`**, the law and its token bucket;
- **the delay probe**, about twenty lines;
- **finer histogram buckets.**

The law is a pure function of its state, the snapshot and the time, so it lives
in the spike crate as `src/admission.rs`.

Nothing here touches `tokeira-kernel` or `tokeira-chasm`, and no dependency
changes.

## Testing

- **The law.** Unit tests drive it with recorded snapshots on a fake clock.
  Each test states one property:
  - it never refuses while Open;
  - it never cuts twice within the cooldown;
  - it never raises the limit while the limit is not refusing;
  - it never cuts by more than half;
  - it returns to Open after 60 s without a refusal.
- **Shadow on AWS.** Rerun the 80-worker ladder from 10,000 to 16,000 a second
  in `shadow`. It passes if:
  - the law stays Open at 10,000;
  - it first proposes a limit near 12,000;
  - the scheduling delay rises at the knee, ahead of the workflows' latency.

  If the delay does not rise first, the busy share takes its place.
- **On, on AWS.** Offer 14,000 and 16,000 a second. It passes if:
  - about 12,000 a second are admitted and finish;
  - p99 stays near the 12,000 step's;
  - refused starts reach the SDK as `RESOURCE_EXHAUSTED` and are retried;
  - no poll is refused, and in-flight work stays bounded where it climbed to
    100,000 before.

## Open questions

- **Which signal is clearest at the knee:** the scheduling delay or the busy
  share? The shadow run answers this.
- **Signals and updates.** Could a storm of them to admitted runs overload the
  engine, even though this law leaves them alone?
- **Several engines.** Each engine decides alone, from its own signals. Sharing
  signals between engines would need its own exchange.
- **The existing runtime.** Its namespaces could take the same signals and law
  later.
