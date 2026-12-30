# tokeira-clock

The wall clock the engine reads the current time from.

## Where it sits

This is a cross-cutting leaf crate whose only dependency is `time`. Storage,
the runtime, the edge and the engine depend on it. The kernel and
`tokeira-types` do not: the kernel takes time from the commands it is given,
and leaving this crate out of its dependencies means it has no clock to read.

## Surface map

| Item | Role |
|---|---|
| `Clock` | A source of the current UTC time, shared as `Arc<dyn Clock>` |
| `SystemClock` | The host's UTC clock, which production uses everywhere |
| `system_clock()` | A shared `SystemClock`, for constructors that default to it |
| `look_times::LookTimes` | When a background loop looks at one part of its work again |
| `look_times::LOOK_AHEAD` | How far ahead a look asks for the time of its next work: two minutes |

## Contracts

- A deadline and the check against it read the same clock. Code that stamps a
  deadline and code that judges it hold the same `Clock`.
- Production uses `SystemClock` everywhere. A constructor that takes no clock
  uses it.
- Times are `time::OffsetDateTime`, the type every stored deadline and every
  kernel command carries.
- A clock makes no promise that time moves forward between two readings.
- `LookTimes` reads no clock. The loop that holds one gives it the times, all from
  one clock, which can be a wall clock or a monotonic one.

## Who reads it

One node holds one clock, and everything below reads that clock.

- **Storage.** `InMemoryStore::with_clock` and
  `InMemoryWorkerComputeRepository::with_clock` judge expiries, bundle lease
  expiry among them, and stamp reset successors. The DSQL stores are given
  `SystemClock`.
- **Runtime.** `TokeiraRuntime` takes the clock when it is built and passes it
  to the lanes, the broker, the publishers, the timer and timeout scanners,
  heartbeat maintenance, speculative workflow-task timeouts, the deployment
  registry and worker compute. `deadline::sleep_until` takes the clock that
  stamped the deadline it waits for.
- **Edge.** `EdgeInterceptors::with_clock` sets the edge's clock. Every request
  stamps its `received_at` and its command times from it, and so does
  `NexusHttpHandler::with_clock`. `PeerOfferEndpoint::with_clock` sets the
  clock that peer tokens are signed and checked on.
- **Engine.** `TokeiradHandle::start_in_memory_with_transport` takes a clock
  and gives it to the node's runtime, edge and store handle. The CHASM plane
  reads it too, unless an embedder sets `EngineBuilder::clock`. Every other
  entry point uses `SystemClock`. Whatever the entry point, the node's peer
  endpoint takes the runtime's clock: a sender signs a token on its node's
  clock, and the receiver checks it on its own.

## What stays on the host's clock

These read `OffsetDateTime::now_utc()` directly. In each case the time is
stamped and judged on host clocks only, or never judged at all:

- Fairness snapshot and adjustment times, which are recorded and never compared
  with a deadline.
- Membership budgets. The controller stamps `valid_until`, and the node judges
  it, each on its own host's clock.
- Health `observed_at`, Nexus endpoint timestamps and task-queue config
  `update_time`, which are reported and never judged.
- Cron schedule validation at the edge, and log throttling for run growth.

The placement controller judges liveness on tokio's clock, not this crate's.
It stamps node heartbeats with `tokio::time::Instant` and suspects a node by
the time elapsed since its last one. It judges a lease lapsed by how long it
has watched the lease row go unrenewed, and never compares the expiry that the
owning node wrote with a clock of its own.

## It does not own

The crate does not schedule anything, sleep, or measure elapsed time.
Monotonic waits and durations use tokio's clock, which a simulation drives on
its own. The crate does not decide what is due; the code holding the clock
does. `LookTimes` only says when a loop looks next, and the loop does the
waiting.

## Pointers

- [Crate root](../../crates/tokeira-clock/src/lib.rs)
- [Storage](storage.md)
- [Runtime](runtime.md)
- [Edge](edge.md)
