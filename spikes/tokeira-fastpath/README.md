# tokeira-fastpath (spike)

A spike: can a short-lived Temporal workflow run as a CHASM
component whose state lives in memory, with each transition made durable by one
shared insert into an Aurora DSQL log?

**Status.** Stage 1 is built, tested and measured. The durable node store
(record, apply path, log writer, replay, fence, fault points), the stage 1
workflow component driven through the real CHASM engine, and the edge bridge
wired into `tokeirad` behind a feature. A Temporal Rust SDK 1.3.0 worker runs
every stage 1 operation on it over gRPC. Against Aurora DSQL on AWS, both
backends were measured at stepped rates, the fast path was crashed at every
fault point through the server, and it sat idle for an hour with a worker
connected (*Measurements against DSQL*, then *Findings*). Not done: the
conformance subset, and stages 2 and 3.

## Shape

```text
SDK client and worker
        │ gRPC
        ▼
edge (unchanged) ── RoutedRuntime, RoutedRunRepository      route.rs
        │ fast-path namespaces         │ every other namespace
        ▼                              ▼
FastPath backend: matching, tokens     existing runtime     backend.rs
        │
        ▼
workflow component (the pure kernel inside)                workflow.rs
        │ closed transition
        ▼
CHASM engine ──► DurableNodeStore
                       ├─ InMemoryChasmNodeStore   every read
                       └─ log writer ──► DSQL log table   one insert per batch
```

The CHASM engine is unchanged; the store is a `ChasmNodeRepository` it is handed
like any other. `tokeira-kernel` and `tokeira-chasm` are unchanged.

## The workflow component

`WorkflowRun` is a CHASM root whose data is the kernel's `WorkflowState` and the
run's history, both in the storage codec's encoding. A transition decodes the
state, applies one kernel command, and stores the next state and the new events.
The kernel's effects become CHASM tasks:

| Kernel effect | CHASM task |
|---|---|
| a workflow task to dispatch | side-effect `WorkflowTaskDispatch` |
| an activity attempt due now | side-effect `ActivityDispatch` |
| an activity attempt due later (a retry's backoff) | pure `ActivityRetryDue`, which stages the dispatch |
| a user timer | pure `TimerFire` |
| a started workflow task | pure `WorkflowTaskTimeout` (start-to-close) |
| a scheduled or started activity | pure `ActivityTimeout` (schedule-to-close, start-to-close) |

Any other effect (child workflows, signalling or cancelling another workflow,
Nexus, completion callbacks, speculative workflow tasks) is refused with
`Unsupported`, and the refused transition commits nothing. What each would cost
the fast path is estimated under *What the refused features would cost*.

Two pieces of the existing path sit outside the kernel and are copied here, the
kernel untouched: an activity's retry (`runtime/activity.rs`,
`commit_activity_retry`, minus pause rules) and the runtime's retry decision. The
retry evaluation itself is the runtime's own `evaluate_activity_retry`.

Every pure task carries what it is for (timer id and start event, task sequence and
start event, attempt and stamp), and its CHASM validator drops it once state moves
on. The kernel then checks the same command again. A task CHASM keeps that the
kernel rejects is counted (`staleness_disagreements`) and dropped.

## What the tests show so far

- A one-activity workflow whose first attempt fails, retries after its backoff and
  completes writes the same history Temporal v1.31.0 writes for that lineage,
  with dense event ids, and a process holding only the log rebuilds the same run.
- Driven one request at a time, that workflow is ten transitions and ten log
  inserts. With tiny payloads the records grow from about 0.7 KB to 1.1 KB, about
  9 KB in all: each record carries the whole history so far, so record size grows
  with the run.
- Timers, workflow-task timeouts and the retry backoff fire through the engine's
  sweeper. A timed-out workflow task comes back as a transient attempt 2, as
  Temporal's does (`service/history/workflow/mutable_state_impl.go` @ v1.31.0).
- No task CHASM kept was rejected by the kernel.
- Through `tokeirad`, a Temporal Rust SDK 1.3.0 worker completes the one-activity
  workflow, a workflow that fails, and a stage 1 workflow (a timer, a signal it
  waits for, an activity that fails its first attempt and is retried). The
  Temporal CLI's `workflow describe` and `workflow show` read them back; the
  stage 1 history is the twenty events v1.31.0 writes, the first attempt's
  failure kept out of history as v1.31.0 does.
- 500 one-activity workflows at 20 in flight, and 100 stage 1 workflows at 20 in
  flight, all complete. On one laptop, debug builds, both stores in memory, the
  fast path and the existing runtime post the same latency (p50 about 80 ms at 20
  in flight): the SDK worker is the bottleneck there, so this says nothing about
  speed. The measurement that counts is against DSQL.

## Measurements against DSQL

### Method

- **Machines.** The engine ran on a c7g.medium (1 Graviton vCPU, 2 GiB). The
  SDK worker and starter ran on a c7g.2xlarge (8 vCPU, 16 GiB) in the same
  subnet, so the load never limited the engine. One Aurora DSQL cluster, created for the spike and deleted after,
  served both backends from the same region as the machines.
- **Builds.** One release `tokeirad` with `--features fastpath`, and the
  `sdk-run` package (Temporal Rust SDK 1.3.0), both built for Linux arm64.
- **Workload.** The one-activity workflow, started open-loop at stepped rates:
  10 to 500 workflows a second on the fast path and 10 to 150 on the existing
  backend, each step 20 seconds of warm-up, then a 180-second measured window,
  then up to 60 seconds for the window's workflows to finish. Only workflows
  started inside the window count. Latency is from the start call to the
  result, at the starter. Past 500, the fast path's ceiling steps (600, 700 and
  800) split the rate across two worker processes and measure a 60-second
  window, so one worker's slots never cap the step and the engine's memory
  lasts it.
- **The existing backend** is `tokeirad` with `storage = "dsql"` on the cluster:
  the schema applied first (`examples/migrate.rs`, the migrations `tkr schema
  setup` applies), one node holding the cluster's single-node claim and all 32
  shards. Its durable step is `commit_transition`
  (`tokeira_storage_commit_transition_duration_seconds`).
- **The fast path** is the same binary with the fast-path namespace on the DSQL
  log, and the existing storage in memory. So every DSQL call the cluster
  counted during a fast-path step was the fast path's. Its durable step is
  submit to durable-and-applied (`tokeira_fastpath_step_duration_seconds`). The
  fast path evicts nothing, closed runs included, so each rate step ran on a
  fresh engine and a fresh log id.
- **The worker** ran 50 workflow-task and 50 activity pollers against both
  backends, with the SDK's defaults otherwise (a 1,000-workflow cache, so sticky
  queues on). With the SDK's default 5 and 5 pollers both backends stall at
  about 10 workflows a second here, for the reason under *The network stall*.
- **What was recorded.** For every step: the starter's latencies; the engine's
  Prometheus endpoint at the window's open and close (durable step latency,
  round trips and statements from `tokeira_dsql_operation_round_trips`, batch
  size); the engine's CPU and resident memory each second from `/proc`; and the
  cluster's one-minute CloudWatch sums (`TotalDPU` and its parts,
  `TotalTransactions`) for every whole minute inside the window.

### The network stall

`tokeirad` serves gRPC from its own listener stream
(`TcpListenerStream` into `serve_with_incoming_shutdown`, in
`crates/tokeira-engine/src/lib.rs`) and never sets `TCP_NODELAY` on the sockets
it accepts; tonic's own default covers only the listener it builds itself.
Temporal v1.31.0 sets no socket option itself either (`net.Listen` in
`common/rpc/rpc.go` @ v1.31.0), but Go turns `TCP_NODELAY` on for every TCP
connection it accepts (`newTCPConn` in Go's `src/net/tcpsock.go`), so its
servers never wait like this. A response written as two segments, the message and then its 20-byte trailers,
then waits for the client's delayed ACK: a packet capture shows a 40 ms gap
before the trailers, repeatedly, within one workflow. A one-activity workflow
on the in-memory log, with no store at all, takes about 125 ms between two
machines against about 10 ms on loopback. Both backends pay this equally: it
sits in the edge. It inflates per-workflow latency for both, and it caps a
worker with few pollers. It does not touch the durable step figures, which the
engine measures inside itself. It is a defect of the existing server, reported
rather than fixed on this branch.

### Sticky polls

The fast path strips sticky affinity, so it never puts a task on a worker's
sticky queue. An SDK worker with a workflow cache still polls its sticky queue,
and the Rust SDK's core gives the sticky queue four of every five workflow-task
pollers. (Temporal Rust SDK 1.3.0 does not pass `nonsticky_to_sticky_poll_ratio`
on to its core, which keeps its default of 0.2 whatever the worker sets;
reported as [temporalio/sdk-rust#1897](https://github.com/temporalio/sdk-rust/issues/1897).) Each
sticky poll then held one of the worker's workflow-task slots for its whole
timeout, and within a minute of load about 99 of a worker's 100 slots sat on a
sticky queue that would never receive a task, leaving about one for real work.
Runs did not stop, but they crawled: two workers with 300 workflows in flight
each finished about 18 workflows a second, with about 600 workflow tasks
waiting in the normal queue for up to 19 seconds.

Turning the worker's cache off (`max_cached_workflows` 0) removes the sticky
poller but does not help: the SDK's core then sizes its run cache at one and
processes one workflow at a time.

So the fast path serves a sticky poll from its normal queue: the poll names
that queue, and the task it receives is the normal one with full history,
which workers already take from either poller (as they do after a sticky
schedule-to-start timeout). With that change the same two default workers
finished 10,000 workflows in under 24 seconds. Every fast-path figure below is
from a build with it.

### Results

How to read the tables:

- **Workflow latency** is at the starter, over every workflow the window
  started.
- **The durable step's mean** is over the whole window, from the metric's sum
  and count. The engine exports latencies as Prometheus summaries that cover
  only their last few seconds, so a whole-window p99 is not available from them.
  The p99 column is the summary at the window's close, a sample.
- **Per-workflow counts** divide the window's counter deltas by the workflows it
  started. DPU and transactions are the cluster's CloudWatch sums over the
  window's whole minutes, divided the same way.
- **CPU** is the engine's share of its one vCPU.

**The fast path.** No errors at any rate up to 600. Round trips, statements and
appends are the same number: one `INSERT` per append, and no reads.

| Workflows a second | Workflow p50 / p99 (ms) | Step mean / p99 (ms) | Appends per workflow | Records per append | DPU per workflow | CPU |
|---:|---:|---:|---:|---:|---:|---:|
| 10 | 169 / 174 | 10.8 / 15.2 | 7.0 | 1.0 | 0.56 | 3% |
| 25 | 160 / 201 | 11.7 / 13.8 | 4.3 | 1.6 | 0.50 | 6% |
| 50 | 160 / 201 | 12.0 / 15.5 | 2.6 | 2.7 | 0.51 | 10% |
| 75 | 162 / 201 | 12.1 / 14.0 | 1.8 | 3.9 | 0.50 | 15% |
| 100 | 161 / 191 | 12.2 / 13.9 | 1.4 | 5.0 | 0.56 | 19% |
| 150 | 128 / 168 | 11.7 / 7.8 | 0.91 | 7.7 | 0.51 | 28% |
| 200 | 115 / 155 | 11.1 / 13.6 | 0.69 | 10 | 0.40 | 37% |
| 300 | 125 / 171 | 11.5 / 13.9 | 0.44 | 16 | 0.49 | 52% |
| 400 | 135 / 202 | 12.5 / 16.7 | 0.29 | 24 | 0.45 | 67% |
| 500 | 138 / 212 | 12.3 / 13.9 | 0.23 | 30 | 0.49 | 83% |
| 600, two workers | 177 / 258 | 13.5 / 21.8 | 0.17 | 41 | — | 96% |

The cluster's transactions per workflow tracked the appends: 7.0 at 10 a second,
0.24 at 500, with two steps about 20% off, as whole-minute sums allow. Every
workflow was seven records: start, then a started and a completed record for
each of the two workflow tasks and the activity.

**The existing backend.** Its durable step is a successful
`commit_transition`: twelve a workflow. Every workflow also had two commits
refused for a conflict (exactly two at every rate up to 75). The totals include
the background work it does with nothing to run (below).

| Workflows a second | Workflow p50 / p99 (ms) | Commit mean (ms) | Round trips / statements per workflow | Transactions per workflow | DPU per workflow | CPU |
|---:|---:|---:|---:|---:|---:|---:|
| 10 | 258 / 375 | 21.3 | 222 / 181 | 92.5 | 1.69 | 13% |
| 25 | 288 / 401 | 23.1 | 155 / 133 | 59.8 | 1.56 | 25% |
| 50 | 323 / 441 | 27.4 | 126 / 112 | 46.6 | 1.44 | 42% |
| 75 | 387 / 627 | 31.4 | 108 / 97 | 39.5 | 1.30 | 59% |
| 100 | 3,870 / 66,900 | 30.9 | 98 / 89 | 36.8 | 1.40 | 74% |
| 150 | overloaded: 11 a second finished in the window, 774 never did | | | | | |

**The existing backend at rest.** With a worker connected and nothing to run,
it used 714.6 DPU a minute (write 330.8, read 176.2, compute 207.6), about
36,000 transactions a minute (33,074 of them read-only), about 680 round trips
a second and 2.8% CPU. The work is its scanners' reads: operation pages, due
timers, published preparations, intent pages, sticky dispatch and others.
Subtracting that background, its own cost was about 31 to 36 transactions and
1.1 to 1.3 DPU per workflow from 25 to 100 a second. At 10 a second the
background is most of the total, and the subtraction is too noisy to use.

**DSQL usage follows bytes, not transactions.** The fast path wrote 9.8 KB a
workflow at every rate: seven records of 1.4 KB on average, each carrying the
run's whole history so far. Batching cut transactions per workflow thirtyfold
(7 to 0.23), and DPU per workflow did not move (0.40 to 0.56, 95% of it write
DPU). The lever for the fast path's DSQL usage is record size (finding 5).

**CPU per workflow.** The fast path used 1.6 to 1.9 ms of one Graviton vCPU per
workflow at every rate. The existing backend used about 7.4 ms over its
background at 75 a second, and 10.6 ms at 10 a second.

**Ceilings.**

- **The fast path** stops at about 600 workflows a second on one Graviton vCPU,
  limited by CPU (96%). The log was not near its limit there: one append in
  flight carried 41 records, and a step took 13.5 ms on average. At 700 a
  second (two workers at 350) the engine stayed at 97% CPU, still applying
  about 4,000 transitions a second, but work arrived faster than it finished.
  Within 15 seconds workflow latency reached seconds (p50 6 s, p99 35 to 38 s),
  and completions in the window fell to about 190 a second. At 800 almost
  nothing finished inside the window. Nothing pushes back at admission, so past
  the ceiling latency grows without bound rather than requests being refused.
- **The existing backend** stops at about 75 workflows a second, limited by its
  DSQL connection pool, not its CPU. At 100 a second, with CPU at 74%, the pool
  showed 70 reads waiting, 20 commits in flight and offer admissions full, and
  latency reached seconds. At 150 only 11 a second finished.

**Memory.**

- **Per open run.** 5,000 workflows started and left waiting after their first
  workflow task (three records each) added 35.7 MiB to the fast-path engine:
  7.3 KiB a run. The same population on a fresh existing-backend engine added
  48.1 MiB: 9.9 KiB a run.
- **Closed runs.** The fast path evicts nothing (eviction is outside the spike),
  so a closed run stays in memory, at about 6.3 KiB. Over the 500-a-second
  window, 90,000 workflows, resident memory grew from 161 to 712 MiB.

**Crash tests through the server.** For each fault point, engine A ran with the
fault armed for the 300th time its writer reached the point. It ran under 2,000
stage 1 workflows at 100 in flight (a timer, a signal, and an activity that
fails its first attempt), with the SDK worker and client connected. When A
aborted, engine B started on the same log, about 7 seconds later counting its
start-up, and replayed it. Every workflow finished with the expected result at
every point.

| Fault point | Replayed segments / records | Replay | Extra activity attempts | Slowest workflow |
|---|---:|---:|---:|---:|
| `before-append` | 299 / 1,653 | 24 ms | 1 | 14.4 s |
| `after-append` | 300 / 1,595 | 24 ms | 1 | 14.2 s |
| `after-durable` | 300 / 1,596 | 25 ms | 0 | 4.2 s |
| `after-apply` | 300 / 1,725 | 28 ms | 1 | 14.4 s |

An extra attempt is one whose completion did not reach an engine during the
outage. It timed out (start-to-close, 10 s), and the retry passed. That is
the at-least-once activity contract, not lost durability. The SDK's own retries
absorbed the outage: the starter's retry loop never ran.

**The idle hour.** A fresh fast-path engine on the DSQL log ran 100 workflows,
then sat for an hour with an SDK worker connected (50 workflow-task and 50
activity pollers) and nothing to run, then ran 100 more.

- **Store operations in the hour: none.** The engine's counters were the same at
  both ends of the hour: 145 appends, the single read replay made at start, no
  resolution reads, and no other DSQL operation.
- **The cluster agrees.** It recorded no transactions from the hour's second
  minute to its end. Its first minute carries the tail of the crash test that
  ran just before, which CloudWatch reports about a minute late.
- **The engine at rest.** It used 0.09% CPU, and its resident memory stayed at
  108 to 110 MiB.
- **After the hour.** All 100 workflows finished. The first append opened a new
  connection, because the old one was past its 50 minutes, and the batch's p99
  was 498 ms against 191 ms before the hour.

For comparison, the existing backend at rest makes about 680 round trips a
second (above).

**The fence on DSQL.** Two engines on one log, on one machine, tried both
ways:

- **A second engine joins a busy log.** Engine A ran 6,000 workflows at 50 in
  flight. Engine B started on the same log partway through and replayed it
  (144 segments, 3,270 records, 55 ms). When B received a start, its append of
  segment 145 found that segment already written by A. B read it back, found
  different bytes, and stopped. Its client got an internal error naming the
  refused segment. A finished all 6,000 workflows with no error.
- **The first engine wakes on a log taken over.** Engine A ran 100 workflows
  and went quiet. Engine B replayed the log (140 segments, 700 records) and ran
  100 workflows of its own. When A then received a start, its append of
  segment 141 found B's segment there, and A stopped. B then ran 100 more
  workflows with no error.

In both cases exactly one engine kept writing, and the log's primary key made
a second write of a segment impossible.

**Staleness, live.** The component counts every pure task that CHASM's
validator kept and the kernel then rejected. That count was zero after 2,000
stage 1 workflows (31,806 records). It was zero again on the engine that
replayed a log after a crash at `after-durable` and finished 2,000 more. Each
count was read 70 seconds after the load ended, so the timeouts armed during
the run (10 seconds) had fired and been validated.

**A long tail from the history long poll.** In one probe at 300 workflows in
flight per worker, a few results arrived about 20 seconds late (client p99
about 16.5 s). The cause is in the edge, not the fast path:
`get_workflow_execution_history`'s long poll
(`crates/tokeira-edge/src/workflow_service.rs`) reads the run, then subscribes
for the next change, on every pass. `HistoryWaitRegistry::notify`
(`crates/tokeira-edge/src/history_wait.rs`) sends with `watch::Sender::send`,
which drops the value when nothing is subscribed. A transition between the read
and the subscribe is lost, and the poll sleeps to its 20-second expiry. The
existing runtime notifies the same registry, so it shares the window; at its
throughput it did not show. It is a defect of the existing server, reported
rather than fixed on this branch.

## Findings

### The seven claims

| Claim | Result | Evidence |
|---|---|---|
| 1. Durable | Held | Over the in-memory log, a kill at every fault point for generated workloads, then replay, reaches the uninterrupted state (`tests/durable.rs`). Through the server on DSQL, a kill at each of the four fault points under 2,000 stage 1 workflows, then replay by a second process: every workflow finished correctly. |
| 2. Conformant | Not tested | The conformance subset was not run. What there is: the SDK worker completes every stage 1 operation; the one-activity and stage 1 histories match v1.31.0's event for event; the Temporal CLI reads them back; out-of-scope calls are refused (`Unimplemented`, `Unsupported`), and a refused transition commits nothing. The deviations are listed under *Deviations from v1.31.0*. |
| 3. One write per batch | Held | At every rate, appends, statements and round trips were the same number: one `INSERT` per batch. No read on the hot path: no resolution read in any run, the only read being replay's at start. The cluster's transactions tracked the appends. Idle: an hour with a worker connected made no store operation. |
| 4. Faster per step | Held | The fast path's durable step averaged 10.8 to 12.5 ms at every rate up to 500, waiting for the append in flight included. The existing backend's successful commit averaged 21.3 to 31.4 ms. A workflow's durable writes: 7 records in 7 or fewer appends, against 12 commits and 2 conflicts. Same machine, same cluster. |
| 5. A known ceiling | Held | The fast path: about 600 workflows a second on a c7g.medium (1 Graviton vCPU, 2 GiB), limited by CPU; the log was not the limit. Past it, nothing refuses work, and latency grows without bound. The existing backend: about 75 a second, limited by its DSQL connection pool. |
| 6. Bounded memory | Held, as measured | 7.3 KiB per open run, from 5,000 held open (the existing backend: 9.9 KiB). Not bounded over time: closed runs stay in memory at about 6.3 KiB each, because eviction is outside the spike. |
| 7. Fenced | Held | Over the in-memory log, a second process stops the first and no segment is written twice (`tests/durable.rs`). On DSQL, two engines on one log, both ways round: a newcomer that wrote behind a busy engine stopped, and an engine that woke on a log taken over stopped. The survivor ran on without error. |

### The ten findings

1. **The seven claims:** above.
2. **The measurement tables:** under *Results*.
3. **Kernel inside a component.** Every stage 1 effect mapped onto the two task
   kinds without changing the kernel: dispatch onto side-effect tasks, and
   timers, timeouts and a retry's backoff onto pure tasks (the table under *The
   workflow component*). Two pieces did not come from the kernel: an activity's
   retry and the runtime's retry decision live in `tokeira-runtime`, so they
   were copied. Queries, updates and child workflows were not attempted (stages
   2 and 3), so none is shown to come for free. From the kernel's effects, the
   expectation is:
   - a query writes nothing, so it needs only a path from the edge to the
     worker's poll, close to free;
   - an update needs a new mapping: its speculative workflow task, refused
     today, must stay in memory with no record until the update is accepted
     (rule R1 and the speculative-task test);
   - a child workflow needs a side-effect task that starts the child in the
     same store, so the parent's record and the child's start can share a
     batch, with the two executions' locks taken in a fixed order.
4. **Two opinions on staleness.** No disagreement anywhere. Every pure task
   carries what it is for, and its CHASM validator drops it once state moves
   on; the kernel then checks the same command again. The kernel rejected no
   task CHASM kept: in the tests, under 2,000 stage 1 workflows on DSQL, and
   after a crash and replay (*Staleness, live*). For stage 1 the two opinions
   are redundant. They would part only if a validator were looser than the
   kernel, which the counter would show.
5. **History as a field.** The engine builds a component from its root node
   alone, so the run's state and its whole history are rewritten by every
   transition, and every record carries them. The one-activity workflow wrote
   9.8 KB in seven records; the stage 1 workflow's history is 20 events. Bytes
   written grow with the square of a run's length, and DSQL's write DPU follows
   bytes. Limits:
   - a record must fit in one append, at most 8 MiB, under DSQL's 10 MiB a
     transaction;
   - so a run's history and state must stay under about 8 MiB, where v1.31.0
     allows 50 MiB of history, 51,200 events and 2 MiB a payload
     (`common/dynamicconfig/constants.go` @ v1.31.0);
   - four payloads at v1.31.0's limit would already be too much.
   
   The spike does not check a record's size before the writer. DSQL would
   refuse an oversized append every time, and since the writer retries an
   append it finds absent, the log would stall behind it. A product store must
   refuse the transition before it is logged, as v1.31.0 fails a workflow at
   its limit. The encoding puts history first, so consecutive versions of a
   run share their earlier history as a byte prefix. Per-event records would
   make bytes grow linearly.
6. **The write surface.** Five mutating methods on `ChasmNodeRepository`, four
   logged: `persist_dirty`, `persist_new_execution` (nodes and the business
   id's current-run pointer), `delete_execution` and `set_backfill_marker`.
   `backfill_current_executions` changes nothing in this store. That is no
   wider than expected (*The write path*).
7. **Determinism.** Nothing beyond what the engine already puts in the nodes.
   It stamps times, versioned transitions, generated ids and each task's due
   time into the nodes before the repository sees them, so a record is the
   call's arguments and applying it needs no clock, randomness or registry.
   Everything outside the nodes is rebuilt after replay rather than logged:
   - matching, by pushing every pending dispatch again;
   - the run index, from memory;
   - task tokens, derived from state.
8. **What Tokeira lacked** for a built-in component of this kind:
   - **A component built from more than its root node.** Without it, the whole
     run is rewritten every transition (finding 5).
   - **A narrow seam for a workflow backend.** The edge takes the whole
     `WorkflowRuntimeApi` (53 methods) and `RunRepository` (72), so the two
     routers implement 125 methods, nearly all of them one-line forwards to the
     existing runtime.
   - **Pieces of workflow behaviour outside the kernel.** The activity retry,
     the start conflict policy matrix and a timeout classification that is
     `pub(crate)` were copied.
   - **Matching that works without the existing runtime's tables.** The fast
     path has its own, in memory.
   - **Eviction, and admission control** (claims 5 and 6).
   - **Two edge fixes.** `TCP_NODELAY` (*The network stall*) and the history
     long poll's lost notify.
9. **What the control plane spike taught.**
   - Applied:
     - **A fence must be a write.** That spike found that a fence which only
       reads lets a superseded transaction commit. Here the fence is the log's
       primary key: a stale writer's insert conflicts, and it stops.
     - **A DSQL connection lives at most an hour,** so the writer reconnects,
       before an append, after 50 minutes.
     - **Clusters made for the run,** tagged, and deleted afterwards.
     - **The quotas checked before the design.**
   - Did not apply: the MicroVM transport and Standalone Activities. The
     engine ran on an instance, and workers polled it directly.
   - Its slow start did not recur: an existing-backend engine applies 134
     migrations on a fresh cluster (about ten minutes), and a restarted one
     waits out its predecessor's ownership lease. The fast path needs one
     `CREATE TABLE`, and no lease: the fence does that job. Engine B was serving
     about 7 seconds after A died, replay included.
10. **What checkpoints and promotion would take,** in outline.
    - **Checkpoints.** Write every live node, at a durable position between
      batches, to object storage or a table. The writer's single apply order
      already gives a consistent cut. Then:
      - replay becomes the checkpoint plus the segments after its position;
      - segments below the position are deleted once the checkpoint is
        durable, in transactions of at most 3,000 rows;
      - closed runs older than the checkpoint can leave memory.
    - **Promotion to the existing tables.** For a run that outgrows the fast
      path: too long, too large, or needing an out-of-scope feature. Write the
      run's state, history, pointer, timers and tasks into the existing tables
      and append the log record that removes it from memory, in one DSQL
      transaction. With the log and the tables in one cluster this is one
      commit, within the 10 MiB and 3,000-row limits. Routing then needs a per-run
      decision in place of the per-namespace one.

## What the refused features would cost

An estimate, not a measurement: none of these features was built. It rests on
stage 1's figures and on how v1.31.0 implements each feature. A workflow that
uses none of them pays nothing extra; the cost lands on the workflows that do.

The stage 1 figures it uses:

- **Records.** Every record rewrites the run's whole state and history. The
  one-activity workflow wrote 9.8 KB for about 0.5 DPU: roughly 0.05 DPU a KB.
- **Durable steps.** About 11 to 13 ms each on a waiting caller's path.
  Batching keeps them from costing a transaction each.
- **CPU.** About 0.25 ms a record, against a ceiling of about 600 workflows a
  second on one vCPU.
- **Memory.** 7.3 KiB an open run.

Two properties shape the estimate:

- **The other workflow is in the same log.** v1.31.0 refuses commands aimed at
  another namespace by default (`system.enableCrossNamespaceCommands` is false,
  `common/dynamicconfig/constants.go` @ v1.31.0). The fast path takes whole
  namespaces, so a child, or a workflow being signalled or cancelled, lives in
  the same process and the same log. A side-effect task can then write both
  runs' records in one batch: one `INSERT`, and both changes commit together.
  This holds while a namespace lives on one log.
- **A run takes about one change per durable step.** A change holds its run's
  lock until its record is durable and applied (*The write path*), so one run
  absorbs about 80 changes a second at 12 ms a step. Many workflows signalling
  one target, or many children reporting to one parent, meet that limit.

| Feature | Extra records | Extra wait | Where the cost goes |
|---|---|---|---|
| Speculative workflow tasks | a rejected update: none; an accepted one: one, where a workflow task usually takes two | none: the task leaves before anything is written | less than today; needs an exception to R1 |
| Signal or cancel another workflow | two, one on each run, in one batch, then each side's workflow task | one step | signal payloads, rewritten by every later record of the target |
| Child workflows | the child's own (about seven for a one-activity child), and about four on the parent: two more than an activity | one step to start, one to report completion | the parent's history, which grows with its children |
| Completion callbacks | one per delivery attempt, on the closed run | the HTTP call, on the waiting caller's path | closed runs stay in memory until delivered |
| Nexus operations | one or two on the caller (started, completed), and one per failed attempt | an outbound call per operation, then a callback | network calls, retries and HTTP work in a process already bound by CPU |

**Speculative workflow tasks.** v1.31.0 keeps a speculative task in memory,
writes nothing if the update is rejected and everything at once if it is
accepted, and turns the task into a normal one before anything else is written
(`convertSpeculativeWorkflowTaskToNormal`,
`service/history/workflow/workflow_task_state_machine.go` @ v1.31.0). The fast
path already reads from memory, so a rejected update costs no record, an
accepted one costs one, and the task reaches the worker without waiting for a
write. It needs one stated exception to R1. The exception is safe because
losing a speculative task loses nothing durable: after a crash the client
retries the update, as it would against v1.31.0.

**Signal and cancel.** One step and one record on each run. The rest is what
follows: each side's workflow task, and signal payloads that grow the target's
history.

**Child workflows.** Recording that a child started also schedules a workflow
task on the parent (`recordChildExecutionStarted`,
`service/history/transfer_queue_active_task_executor.go` @ v1.31.0), which is
why a child costs the parent two records more than an activity. The two
executions' locks are taken in a fixed order (finding 3). Every parent record
carries the parent's whole history, which grows with each child, so the bytes
a parent writes grow with the square of its children. Roughly, at about 120
bytes an event (what 9.8 KB in seven records implies), a parent waiting on 100
children writes on the order of 10 MB: roughly 500 DPU, about ten times what
the 100 children cost together (about 50 DPU). Child results, as payloads in
the parent's history, also reach the fast path's limit of about 8 MiB a run
(finding 5) long before v1.31.0's 50 MiB. Large fan-outs need records that
carry only new events (finding 5), and promotion as the way out (finding 10).

**Completion callbacks and Nexus.** v1.31.0 builds both as CHASM components
(`chasm/lib/callback` and `chasm/lib/nexusoperation` @ v1.31.0), so they fit
the fast path's model. The cost is elsewhere:

- each outbound call is delivered at least once, so it retries with backoff,
  and each attempt's outcome is a record, all in the same CPU-bound process;
- the endpoint registry must be held in memory to keep reads off the hot path
  (R6);
- a closed run cannot leave memory until its callbacks are delivered;
- Nexus mostly crosses namespaces, so the handler is often on the existing
  backend or another log, and the result comes back by HTTP callback. Only
  when both namespaces share the log could the round trip stay in the process.

In order of cost: speculative workflow tasks are a gain, signal and cancel are
cheap, child workflows are moderate and need records of new events only before
large fan-outs, and Nexus with callbacks costs the most.

## The edge bridge

The edge is unchanged. `tokeirad` built with `--features fastpath` hands it two
routers in place of the runtime and repository it would otherwise get:

- `RoutedRuntime` implements every method of the edge's `WorkflowRuntimeApi`, so
  none of the existing runtime's overrides is lost to a trait default. A method
  goes to the fast path when its run key, task queue, start request or task token
  names a fast-path namespace or run; the four methods that name neither go to the
  existing runtime.
- `RoutedRunRepository` serves the edge's reads of a fast-path run (load,
  history, resolve, latest run, runs in a namespace, an empty transition audit)
  from memory, and refuses every other call that names a fast-path run. The
  runtime is never handed it, so nothing the runtime does can reach a fast-path
  run.

Both impls have one body per trait method, with the trait's signature verbatim;
when a trait changes, the compiler names the method to add. `FastPathRuntime`
implements the stage 1 methods and answers the rest `Unimplemented`:
signal-with-start, terminate, cancel, reset, heartbeat, query, update and Nexus.

`FastPath` (`backend.rs`) holds what the bridge needs beside the component:

- **Matching.** One in-memory list per task queue with long-poll waiters. The
  dispatch executors push to it; a poll pops an entry and runs the started
  transition. Matching is disposable: after replay the outbox scanner pushes
  every pending dispatch again, and a stale entry is refused by the transition.
- **The run index.** Run key to CHASM execution, rebuilt from memory at start.
  A run is indexed before its start commits, because a worker can complete the
  first workflow task before the start call returns.
- **The history long-poll.** Every transition notifies the edge's wait
  registry, from the API path or, for a timer or timeout, from the dispatch
  executor.

### Deviations from v1.31.0

| Behaviour | Fast path | Why |
|---|---|---|
| Sticky queues | stripped; every workflow task goes to the normal queue with full history | one in-memory queue per task queue keeps matching simple; SDKs replay from full history |
| Sticky polls | served from the poll's normal queue | a sticky poll that waited on a queue nothing feeds would hold a worker slot for its whole timeout (see *Sticky polls*) |
| Eager activities | stripped | v1.31.0 ships `system.enableActivityEagerExecution` off (`common/dynamicconfig/constants.go` @ v1.31.0) |
| Inline successor workflow task, eager start | stripped | not in stage 1 |
| `TerminateExisting` conflict policy | refused | terminate is out of scope |
| Activity heartbeats | refused | out of scope |
| Visibility | none; list and count do not see fast-path runs | the projection plane is outside the spike |
| `describe` history size | 0 | the fast path keeps no history statistics |
| Shard epoch on tokens | always zero | no shards; the log's fence replaces them |

### Running it

```bash
cargo build -p tokeirad --features fastpath
TOKEIRA_FASTPATH_NAMESPACES=fastpath ./target/debug/tokeirad
```

Each named namespace is registered at start if absent. `TOKEIRA_FASTPATH_LOG=dsql`
puts the log on DSQL (`TOKEIRA_FASTPATH_DSQL_ENDPOINT`, `..._DSQL_REGION`,
`..._LOG_ID`); the default is an in-memory log, which nothing survives. The
switch's module documentation (`crates/tokeira-engine/src/fastpath.rs`) lists
every variable.

`sdk-run/` is a standalone package with its own lockfile (the workspace pins SDK
1.0): a real SDK 1.3.0 worker and a starter in one process. It also drives the
measurements: open-loop rate steps, closed runs, held-open populations and an
idle mode, each printing one JSON summary line. It returns without waiting for
its worker to finish shutting down, so the SDK's core sometimes panics as the
process exits (`poll_buffer.rs` unwraps a poller task the closing runtime
cancelled). The summary line is printed before that and stands.

```bash
cd spikes/tokeira-fastpath/sdk-run
cargo run -- --namespace fastpath --kind stage-one
cargo run -- --namespace fastpath --kind one-activity --workflows 500 --concurrency 20
cargo run -- --namespace default --kind one-activity --workflows 500 --concurrency 20
```

## The write path

The node repository has five mutating methods. Two carry every transition:
`persist_dirty` and `persist_new_execution` (the second also sets the business
id's current-run pointer). `delete_execution` and `set_backfill_marker` are
logged too. `backfill_current_executions` copies legacy pointers, which this
store never holds, so it changes nothing and is not logged.

A CHASM node carries its own task outbox, so a record is just the call's
arguments: the dirty nodes, already stamped by the engine, and for a start the
pointer. Applying a record installs those nodes; it needs no clock, randomness
or registry, so replay is deterministic by construction.

Each mutating call takes the lock of its execution (and of the pointer, for a
start or delete), checks its fences against memory, submits its record, waits
until the record is durable and applied, and returns. Holding the lock until
apply means every record in the log applies cleanly, in order, on replay too.

The writer keeps one append in flight. When none is, it takes every record
waiting, up to 8 MiB, and appends it as one batch: records framed (length,
postcard), cut into segments of at most 960 KiB, inserted in one statement.
Then, in order: durable, apply to memory, reply. An append error is resolved by
reading the segments back: all present and equal means committed; none present
means not, and it appends again; anything else means another process holds the
log, and the store stops.

| Rule | Where it holds |
|---|---|
| R1 nothing leaves before it is durable | the writer replies only after commit; the engine dispatches and arms timers only after the repository call returns |
| R2 only durable records apply, in log order | `writer.rs` |
| R3 one apply path | `record::apply`, used by the writer and by replay |
| R4 records carry every varying input | records are the engine's computed nodes |
| R5 unknown outcomes are read | `Writer::committed` |
| R6 no hot-path reads | reads go to memory; the log is read only by replay and R5 |

## The log table

```sql
CREATE TABLE IF NOT EXISTS fastpath_log (
    log_id VARCHAR(128) NOT NULL,
    segment BIGINT NOT NULL,
    body BYTEA NOT NULL,
    PRIMARY KEY (log_id, segment))
```

Checked against the Aurora DSQL quotas page on 2026-12-04: `bytea` holds at most
1 MiB a value, a row at most 2 MiB, and a transaction may modify at most 3,000
rows and 10 MiB. Tokeira's own live limit suite commits 9 MiB, not 10. A segment
is at most 960 KiB (Tokeira's part size) and a batch at most 8 MiB, so a batch is
at most nine rows.

The primary key is the fence: two processes on one log race for the same next
segment, and the one refused stops. The table lives outside Tokeira's migrations;
the store creates it if absent.

## Fault points

`TOKEIRA_FASTPATH_FAULT=<point>:<n>` aborts the process the `n`th time the
writer reaches `<point>`: `before-append`, `after-append` (the append returned,
the batch not yet taken as durable), `after-durable` (nothing applied) or
`after-apply` (no waiter answered). Tests halt the store instead and replay.

## Tests

```bash
cargo nextest run -p tokeira-fastpath
```

`tests/durable.rs` holds the store to its claims over the in-memory log: a kill
at every fault point, for generated workloads, then replay and completion reach
the uninterrupted state; replay is deterministic; a second process on the log
stops the first and no segment is written twice; lost responses and failed
appends resolve by reading; the hot path reads nothing and an idle store calls
nothing.

`tests/workflow.rs` drives the workflow component through the CHASM engine over
the durable store: the one-activity workflow with a retry, a timer, a
workflow-task timeout, a refused out-of-scope effect, and the rebuild from the
log.

`tests/backend.rs` drives `FastPath` as the edge does: start, resolve, read and
poll the first workflow task, and a sticky poll that takes its task from the
normal queue.
