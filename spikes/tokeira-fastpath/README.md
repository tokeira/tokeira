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
conformance subset, and stages 2 and 3. Since those measurements, the store
spreads its runs over several logs and applies each batch while the next one
appends (*Several logs*). On DSQL, four logs halve the durable step at 6,000
workflows a second. Workflows stopped there because the load tool ran every
worker's workflow code on one thread. With that fixed, 16 Graviton5 cores held
12,000 a second, limited by CPU (*The engine's own ceiling*).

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
                       └─ a writer per log ──► DSQL log table   one insert per batch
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
| a speculative or sticky workflow task waiting for a poller | pure `WorkflowTaskScheduleTimeout` (schedule-to-start) |
| a scheduled or started activity | pure `ActivityTimeout` (schedule-to-close, schedule-to-start, start-to-close, heartbeat) |
| a run or execution timeout | pure `RunTimeout`, staged at start |
| a signal or cancel aimed at another workflow, a child to start | side-effect `CrossRunEffect` |
| a child's `ChildWorkflowExecutionStarted` | side-effect `CrossRunEffect::ReleaseChild` |
| a close that leaves work on other runs (a successor, a child's close policy, an `ABANDON` child's release, a child's result) | side-effect `CrossRunEffect`, also written to the run's post-close list |
| a Nexus operation to start or cancel | side-effect `CrossRunEffect::NexusStart` or `NexusCancel` |
| a Nexus operation's deadlines (schedule-to-close, schedule-to-start, start-to-close) | pure `NexusTimeout` |
| a Nexus start or cancel attempt that failed retryably | pure `NexusRetryDue` or `NexusCancelRetryDue`, at the backoff's end |
| a close that fires completion callbacks | side-effect `CrossRunEffect::DeliverCallbacks`, also written to the post-close list |

An activity heartbeat is not a kernel command, so the component records it
itself, as the existing runtime does (`runtime/activity.rs`): the details, their
time and a non-empty worker identity, in one durable transition that writes no
event. The heartbeat deadline is armed once per attempt. When it fires and a
later heartbeat has moved the deadline, it arms itself again at the new deadline
rather than timing the attempt out, as v1.31.0's timer does
(`timer_queue_active_task_executor.go:228-241 @ v1.31.0`). An activity timeout
records v1.31.0's failures for every timeout kind:

- a retried attempt keeps `activity <Type> timeout` as its last failure;
- a final timeout's failure carries the last heartbeat details, with the attempt
  failure before it as its cause;
- a timeout with no time left for another attempt before schedule-to-close
  becomes a schedule-to-close timeout with v1.31.0's "not enough time" message.

The failures are encoded in the wire shape (`failure.rs`) from local message
definitions whose tags match the vendored protos, so the spike needs no new
dependency.

A workflow task is dispatched to the queue the kernel schedules it on: the
worker's sticky queue for a sticky run's first attempt, the normal queue
otherwise. A speculative workflow task (an update's) is dispatched as a normal
one is. An eager start's first task is dispatched nowhere: the kernel schedules
and starts it in the start's own transition, and it goes back in the start's
response.
Work on another run is carried out after the commit (*Work on other runs*), and
so are Nexus calls and completion callbacks (*Nexus operations and completion
callbacks*). Every effect the kernel can ask for has a task; none is refused.

Two pieces of the existing path sit outside the kernel and are copied here, the
kernel untouched: an activity's retry (`runtime/activity.rs`,
`commit_activity_retry`, minus pause rules) and the runtime's retry decision. The
retry evaluation itself is the runtime's own `evaluate_activity_retry`.

Every pure task carries what it is for (timer id and start event, task sequence and
start event, attempt and stamp), and its CHASM validator drops it once state moves
on. The kernel then checks the same command again. A task CHASM keeps that the
kernel rejects is counted (`staleness_disagreements`) and dropped.

## Work on other runs

Signalling or cancelling another workflow, starting a child, a child's result
and a parent's close policy, and the next run of a chain (a continue-as-new's
successor, or the run a retry or cron close names): each is work one run's
transition calls for on another run. v1.31.0 carries each out as a
transfer task of the source run, after the commit, and records the outcome on the
source with a second transition (`transfer_queue_active_task_executor.go` @
v1.31.0). The fast path does the same with a side-effect task,
`CrossRunEffect`, on the source run:

1. The transition that calls for the work stages the task. The engine hands it
   to `CrossRunExecutor` once the commit is durable.
2. The executor spawns a delivery loop, so the request that committed it is
   answered without waiting, as v1.31.0 answers it before its transfer task
   runs. The loop retries a failure with backoff (100 ms, doubling, to 64 s)
   until the work is done or no longer owed.
3. The work applies the kernel commands the existing runtime applies, on the
   target and then on the source: a signal, then `ExternalSignalResolvedV2`; a
   child's start, then `ChildStartConfirmed`, then the child's first-task
   release (`ParentChildStartRecorded`); a child's close, then
   `ChildResolvedV2` on the parent; a close policy's terminate or cancel.

**Idempotent, not atomic.** Each piece is two transitions on two runs with
nothing atomic between them, as in v1.31.0. The target's is made with a request
id derived from the source run and the initiating event, so a repeat writes
nothing; the source's removes the pending entry the task is for, so the kernel
refuses a repeat. A child's run id and request id are chosen once and committed
on the parent (the existing runtime's seed) before the first attempt. A crash
between the two transitions repeats the first, harmlessly.

**Work a close leaves.** The engine accepts no transition on a closed run, so
nothing can be recorded back on it. The close therefore writes what it leaves
owed into the run's post-close list, once, and whether each item is done is read
from the other run: the successor exists, the child is closed, the parent no
longer holds the child pending. The engine never delivers a closed run's tasks
again; when the fast path opens, it reads every closed run's list and finishes
what a crash cut off. Signals, cancels and child starts a closed run had not
carried out are dropped, as v1.31.0 drops a closed source's transfer tasks
(:501-503, 644-647, 816-834 there).

**A successor starts after its close.** v1.31.0 creates a chain's next run (a
continue-as-new's, a retry's or a cron run's) in the close's own transaction.
Here it starts right after the close commits, before the worker that closed the
run is answered, and is dated at that start; the gap is an open deviation (*A
chain's next run*). A retry's or cron run's delay is still worked out from the
close's time, as v1.31.0 works it out. In between, a
lookup of the workflow by id starts the successor first and answers with it,
and every start looks the id up first, so no client sees the closed run as
current and no start takes the id.

**Scope.** The other run must be in a fast-path namespace; a command aimed at
another namespace is refused before its completion commits (v1.31.0 refuses
commands across namespaces by default anyway,
`system.enableCrossNamespaceCommands`). A child that would terminate a running
workflow to take its id (`TerminateIfRunning`) is refused, as a start that
would is. Worker versioning is refused (see *Conformance with v1.31.0*), so a
child inherits none.

**Ground truth followed over the existing runtime.** A child's started event
carries no identity, as v1.31.0's child start sends none (`startWorkflow`,
:1606-1685 there); the existing runtime's names its orchestrator. A chain's
next run names itself as its original run, as v1.31.0's started event does
(`workflow/mutable_state_impl.go:2730-2737` @ v1.31.0); the existing runtime's
names the chain's first run, which v1.31.0 keeps for a reset run (`IsResetRun`,
:1022-1025 there).

## Retry policies and cron schedules

A run with a workflow retry policy or a cron schedule is a chain of runs. A
close that continues the chain names the next run, which starts as any
successor does (*Work on other runs*). The decisions follow v1.31.0:

- **At a workflow task completion.** A failure tries the retry policy first,
  then the cron schedule; a completion tries the cron schedule only
  (`workflow_task_completed_handler.go:713-817` @ v1.31.0). The retry decision
  is the runtime's `evaluate_activity_retry`, its port of the `getBackoffInterval`
  that v1.31.0 uses for activities and workflows alike (`retry.go:32-113` there).
  It reads the failure's kind, type, non-retryable flag and next retry delay;
  the maximum attempts; and the chain's execution timeout, counted from the
  first run's start.
- **At a run timeout.** If the chain's execution timeout has passed, the chain
  ends with `TIMEOUT`. Otherwise the run retries as for a start-to-close timeout,
  or failing that continues on its cron schedule
  (`timer_queue_active_task_executor.go:660-797` there). An execution timeout
  always ends the chain with `TIMEOUT` (:826 there).
- **The next run** (`SetupNewWorkflowForRetryOrCron`, `retry.go:155-345` there).
  A retry is attempt n + 1. It carries the failure and the completion callbacks
  its close left unfired. A cron run is attempt 1, with the closed run's result,
  or after a failure or timeout the result the closed run started with. It
  carries no callbacks, since the close fired them. Neither carries user
  metadata. The first task waits the retry or cron delay, raised to the minimum
  interval between runs of a chain.
- **A cron start**, from a client or a child, waits for the schedule's first
  time, and a cron child records `CRON_SCHEDULE` as its initiator
  (`common/util.go:530-574` there).
- **A retrying or cron child's parent** hears only how the chain ends, from the
  run that ends it (`transfer_queue_active_task_executor.go:388` there).

The close records the decision: the retry state and the next run's id. The next
run's delay is worked out again when that run starts, from the closed run's
state and the close event's time. These are the inputs the decision read, so
nothing more is stored.

**Ground truth followed over the existing runtime.** Where the existing
runtime's retry and cron differ from v1.31.0, the fast path follows v1.31.0.
Each difference is a defect of the existing runtime, reported rather than fixed
here:

- its workflow retry ignores a failure's next retry delay and works the delay
  out its own way;
- at a run timeout, a run whose policy does not retry it records `TIMEOUT`
  whatever the reason, and a `TemporalTimeout:StartToClose` exclusion is not
  applied;
- at an execution timeout, a run with no retry policy records
  `RETRY_POLICY_NOT_SET` where v1.31.0 records `TIMEOUT`;
- its cron run carries the completion callbacks and user metadata, and its
  retry run the user metadata;
- its cron child records no initiator.

## Nexus operations and completion callbacks

**Calling an operation.** A scheduled operation stages a side-effect
`CrossRunEffect::NexusStart` for its attempt, carried out by the same delivery
loop as work on other runs, as v1.31.0's outbound queue runs an invocation task
after the workflow task that scheduled it (`components/nexusoperations/
executors.go` @ v1.31.0). The call follows the existing runtime's driver
(`publisher/outbound/nexus.rs`) and goes through the engine's own endpoint
registry, HTTP client and Nexus task broker, which `tokeirad` hands the fast
path:

- an external endpoint is called over HTTP, and its answer is recorded at once;
  the call is counted in `nexus_outbound_requests` and its latency, tagged as
  the existing runtime tags them (`OutboundRequestCounter`, `executors.go:320-331`
  @ v1.31.0);
- a worker endpoint's request goes to the shared broker with a completion
  callback to the engine's listener; the worker's answer, and an async
  operation's completion, come back through the edge, which routes them to the
  fast path by run key;
- an unknown endpoint fails a start, and fails a cancel without retry, as the
  existing runtime records both.

The kernel keeps the attempt count and backoff. The run arms a pure task at the
end of each backoff and at each deadline, and a call checks the deadlines again
before it is made, so a late call never outlives its operation. Each outcome is
recorded with the attempt it was made for: the kernel refuses a stale one, and
the effect is owed only while its attempt is current. A repeat after a crash
calls again with the same request id, as v1.31.0 retries an invocation it could
not record. A cancel works the same way, with `CrossRunEffect::NexusCancel`.

**Delivering completion callbacks.** A run started with completion callbacks
(by a Nexus handler, or by a start that attaches them) fires them when it
closes. The engine accepts no transition on a closed run, so delivery cannot be
recorded on the run itself. The close writes one
`CrossRunEffect::DeliverCallbacks` into its post-close list, and that effect
creates a second execution beside the run, `CallbackDelivery` (`callback.rs`),
holding the closed run's state and outcome. It records each callback's
attempts, backoff and final state through the kernel's own
`CompletionCallbackAttempted`, and closes once none is pending. v1.31.0 also
keeps callbacks in CHASM components beside the workflow (`chasm/lib/callback`
@ v1.31.0). A read of the closed run shows its callbacks as their delivery has
left them, so `DescribeWorkflowExecution` reports their state and attempts. A
restart finds the delivery execution, or creates it from the post-close list,
and carries on.

**Attaching on conflict.** A `USE_EXISTING` start's `OnConflictOptions` attach
its request id, callbacks and links to the running run and write
`WorkflowExecutionOptionsUpdated`, with the kernel command the existing runtime
uses (`startworkflow/api.go`, `handleUseExistingWorkflowOnConflictOptions`
@ v1.31.0). An update-with-start attaches nothing, as in the existing runtime.
A repeat of an attaching start, known by its request id, is answered with the
run, not started, and writes nothing (`handleConflict`, same file).

## Visibility

List, count and scan find fast-path runs through the same query service, store
and search-attribute registry as the existing path's runs. The fast path writes
no visibility into its log. It writes visibility as v1.31.0's visibility worker
does: a little after the change, from the run's state as it is then
(`service/history/visibility_queue_task_executor.go:127-300` @ v1.31.0).

- **Mark.** Every commit of a run reaches the CHASM engine's visibility hook,
  which notes the run in a set (`visibility.rs`, `DirtyRuns`). The workflow
  component offers the hook an empty snapshot so that it fires. Nothing else
  happens on the request's path.
- **Write.** Once a second, the writer reads each noted run from memory. It
  builds the run's image with the existing path's own builder
  (`tokeira_storage::prepare_workflow_projection`, made public for this) and
  applies it through the engine's projection sink. Each rollup stripe has its
  own lane, and a lane hands its stripe's images to the sink in one call
  (`ProjectionSink::apply_many`). The answer for each image is what applying
  it alone would give.
- **Shared transactions.** On DSQL the sink writes a call's images in a few
  transactions rather than one each (`crates/tokeira-projection/src/dsql_batch.rs`).
  Under the stripe's lock, one transaction reads every run's stored row and
  attribute versions, keeps only the images newer than what is stored, and
  writes them as multi-row statements: the rows, the attribute cells and
  values, the older versions' removal, and the rollup counters summed per
  counter row. Each counter row belongs to one stripe, so two lanes never write
  the same one. Four kinds of image are applied alone, as before: one whose
  memo is split into parts, one too large for a single transaction, a
  deletion, and a second image of a run already in the call.
  `TOKEIRA_FASTPATH_VISIBILITY=single` applies every image alone; `off` turns
  the writer off.
- **Only visible changes.** An image is written only when its visible fields
  changed since the run's last applied image. Those changes are v1.31.0's write
  moments:
  - start;
  - a search-attribute or memo change;
  - a change to an attribute the server owns, such as `BuildIds`;
  - close.

  An open run's counters (history length and size, transitions) are therefore
  as of its last write. v1.31.0's open records carry none of them, and its
  close record carries them all.
- **Retry.** A failed apply fails only its run, and the run stays noted for
  the next pass.
- **Recover.** When the fast path opens, it notes every run, so a change lost
  in a crash is written again. An image the store already holds changes nothing.
- **Wiring.** The engine hands the fast path its projection sink and partition
  count. For a namespace the fast path registers by name, the engine seeds the
  predefined search attributes, as `RegisterNamespace` does.

`DeleteWorkflowExecution` stays refused: it needs a tombstone, and the run
removed from the log.

In the corpus, the visibility, advanced-visibility, alias, cron and cron-child
tests now pass on the fast path, as they do on the existing path. The rest
still fail for reasons outside visibility:
- one memo test starts its run with signal-with-start, which is refused;
- the four delete tests call `DeleteWorkflowExecution`, which is refused.

On DSQL, a run gets one image for each pass in which something visible
changed: a short workflow measured 1.12. With shared transactions those images
write about 2.2 KB a workflow, about 0.12 DPU, a quarter more than its log
writes. With `tokeirad`'s default connection pool, the writer kept lists
current at every rate the engine held, up to 400 workflows a second, and
through its overload at 500. One image per transaction kept them current only
up to about 100 (*Visibility on DSQL*). The other DSQL measurements were taken
before the fast path wrote visibility.

## What the tests show so far

- A one-activity workflow whose first attempt fails, retries after its backoff and
  completes writes the same history Temporal v1.31.0 writes for that lineage,
  with dense event ids, and a process holding only the log rebuilds the same run.
- Driven one request at a time, that workflow is ten transitions and ten log
  inserts. Each record carries what its transition adds, not the whole run, so
  with tiny payloads records stay at about 0.6 to 0.8 KB however long the run
  grows (*Records carry what changed*).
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
- Through `tokeirad`, the SDK's `messages` workflow checks queries and updates on
  each run: update-with-start, a query, updates accepted and completed, one
  refused by its validator, one completed after a timer, three concurrent updates
  with a query between them, a query and an update after the run closed, and the
  update events in history. 200 runs at 20 in flight pass on both paths, and the
  two histories match except for ids, inputs and the sticky queue name. That run
  predates sticky queues on the fast path: its histories named the normal queue
  where the existing path's named the worker's sticky one.

## Records carry what changed

The engine rewrites a run's node whole at every transition: the workflow's data
holds its state and its whole history. A record used to carry all of it, so a
run's records grew with its history and the bytes it wrote grew with the square
of its length (finding 5). Now a write whose fence names the stored version
carries only the length of the byte prefix its data shares with that version,
and the bytes after it (`RecordData::Shared` in `record.rs`). History is the
first field of the workflow's data and only grows, so the shared prefix is the
history the run already had; the record carries the new events, the state and
the rest. A write with nothing to share — a start, a node new to its run, or one
that shares fewer than 32 bytes — carries its data whole.

The log stays blind to the workflow's encoding: the prefix is found by comparing
bytes, so any node whose data keeps its older bytes in front gains the same way.

**Why it is correct.** Applying a shared write takes the prefix from memory. The
store checks a write against memory under its execution's lock and holds the
lock until the record is applied, and records apply in log order, so the
version the fence names is the version memory holds when the writer applies the
record, and again on replay, which rebuilt it from the records before. That is
the guarantee the fences already rest on. The writer and replay still share one
apply path (R3), and applying still needs no clock, randomness or registry (R4).
Before using the prefix, apply checks the stored node's version and length; a
mismatch stops the store as a disagreement between memory and the log, rather
than rebuilding the node from the wrong bytes. The kill-anywhere tests now
replay shared writes: their node data grows as a history does.

**Bytes, measured on the in-memory log.** Workflows of 1, 5 and 20 sequential
activities, with tiny payloads, run to completion (`record_bytes_by_run_length`
in `tests/backend.rs`, run with `--ignored --nocapture`). "Whole" is the same
records with every node's data carried in full, as before:

| Activities | Records | Whole | Written | Saved |
|---|---|---|---|---|
| 1 | 7 | 7.0 KB | 4.7 KB | 33% |
| 5 | 23 | 39.9 KB | 16.4 KB | 59% |
| 20 | 83 | 368 KB | 67 KB | 82% |

A record now costs about 0.6 to 0.8 KB at every length. What is left in it is
mostly the run's state (300 to 450 bytes), each node's metadata, and the
principals list, one entry per history entry, which follows history in the
encoding and so is still carried whole. Cutting the principals too, by knowing
the workflow's fields, would have written 57 KB instead of 67 KB at 20
activities, and almost the same as the prefix at 1 activity.

**Bytes, measured on DSQL.** The real SDK's one-activity workflow wrote 9.8 KB
in seven records when records carried their data whole (*Results*). Run again at
200 and 400 a second with the writer off and the existing storage on the
cluster, as the earlier writer-off ladder was (*More cores*), its seven records
averaged 903 bytes against 1,308. The cluster counted 6.6 KB and 0.325 write DPU
a workflow, against 9.2 KB and 0.449 for the same steps carrying data whole: 28%
less. CPU per workflow did not move measurably (1.75 ms a workflow on one core,
within the 1.6 to 1.9 ms measured before), though applying a shared write reads
the run's nodes from memory once more, as the fence check already does.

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

The fast-path figures under *Results* and *Visibility on DSQL* are from a build
that stripped sticky affinity, so it never put a task on a worker's sticky
queue, and that served a sticky poll from its normal queue. The fast path now
keeps sticky queues as v1.31.0 does (*Sticky queues*, under *The edge bridge*);
the runs under *More cores* use it.

That build needed the second half because of the first. An SDK worker with a
workflow cache still polls its sticky queue, and the Rust SDK's core gives the
sticky queue four of every five workflow-task pollers. (Temporal Rust SDK 1.3.0
does not pass `nonsticky_to_sticky_poll_ratio` on to its core, which keeps its
default of 0.2 whatever the worker sets; reported as
[temporalio/sdk-rust#1897](https://github.com/temporalio/sdk-rust/issues/1897).)
With nothing on the sticky queue, each sticky poll held one of the worker's
workflow-task slots for its whole timeout, and within a minute of load about 99
of a worker's 100 slots sat on a sticky queue that would never receive a task,
leaving about one for real work. Runs did not stop, but they crawled: two
workers with 300 workflows in flight each finished about 18 workflows a second,
with about 600 workflow tasks waiting in the normal queue for up to 19 seconds.
Turning the worker's cache off (`max_cached_workflows` 0) removed the sticky
poller but did not help: the SDK's core then sizes its run cache at one and
processes one workflow at a time. Serving sticky polls from the normal queue,
the same two default workers finished 10,000 workflows in under 24 seconds.

With sticky queues kept, a cached worker's sticky polls receive its own runs'
next tasks, as on v1.31.0, and the same split now limits how fast one worker
takes new runs. A run's first workflow task waits on the normal queue, which
gets one in five of the worker's workflow-task polls; the sticky polls that
take the rest hold task slots too (100 a worker by default). On one core, one
worker with 50 pollers held 400 a second with a p99 of 724 ms and fell behind
at 500; 250 pollers fell behind at 500 as well, because the slots, not the
pollers, ran out. Five workers held 500 with a p99 of 255 ms. So the runs under
*More cores* split the load across several workers (`sdk-run --workers`), each
with its own connection, pollers, slots and sticky queue, as separate worker
processes would have.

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
run's whole history so far, as records then did. Batching cut transactions per
workflow thirtyfold (7 to 0.23), and DPU per workflow did not move (0.40 to
0.56, 95% of it write DPU). The lever for the fast path's DSQL usage is record
size (finding 5); records now carry only what changed (*Records carry what
changed*), which these runs predate.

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

### Visibility on DSQL

The runs above kept the existing storage in memory. The projection sink was in
memory too, so DSQL never saw a visibility write. These runs put the existing
storage on the cluster (`storage = "dsql"`), so the writer applies its images
to DSQL through the engine's projection sink, as the existing projector does.
That engine also runs the existing path's background work, so each run has a
control ladder with `TOKEIRA_FASTPATH_VISIBILITY=off` on the same cluster.

There were two runs, each on a fresh cluster. The first applied one image per
transaction (`single`), the second shared transactions (`on`, the default).
The machines, build, workload and window are those under *Method*. Each step
also recorded:
- the writer's pass times and outcomes (`tokeira_fastpath_visibility_*`);
- the projection apply's statement times and connection waits;
- after the drain, `CountWorkflowExecutions` of completed runs, every 5 seconds
  until it counted every run the step completed, for at most two minutes.

Idle, with a worker connected, the DSQL-backed engine used 120 DPU a minute,
almost all of it reads by the existing path's scanners. In that time the fast
path made no append and the writer wrote nothing.

#### Shared transactions

Before the ladders, two live tests ran against the run's cluster
(`crates/tokeira-projection/src/dsql_batch_tests.rs`). The first applies the
starts and closes of 40 runs, stale images among them, both one at a time and
in shared calls. Both ways gave the same outcomes, rows, attribute matches and
rollup counts, and left no rows below any run's version. The second checks
that each shared statement reads by its table's key and that none scans a
table. The existing live projection tests passed too.

The shared ladder ran from 10 to 600 a second. After it, on the same cluster,
one image per transaction ran at 100 and 200, and the writer was off at 200,
400 and 500.

| Workflows a second | CPU: shared / one image / off | A pass: runs, seconds | Every run visible |
|---:|---:|---:|---|
| 10 | 6% / – / – | 12, 0.06 | at the second count |
| 50 | 14% / – / – | 57, 0.11 | at the second count |
| 100 | 24% / 28% / – | 115, 0.13 | at the second count |
| 200 | 41% / 47% / 40% | 222, 0.17 | at the second count; one image: 78 s after the last run finished |
| 300 | 58% / – / – | 336, 0.23 | at the second count |
| 400 | 76% / – / 73% | 451, 0.31 | at the second count |
| 500 | overloaded / – / 88% | 834, 0.56 | every run it finished, at the second count |

The second count is 5 seconds after the first. The first comes as the last run
finishes, before the writer's next pass.

The DSQL figures below are per workflow, each summed over a whole ladder. A
step's own minutes would not do: CloudWatch's minutes do not line up with the
steps, so each step's writes spill into its neighbours'.

| Writer | Bytes written | Write DPU |
|---|---:|---:|
| off (200 to 500) | 9.2 KB | 0.448 |
| one image per transaction (100, 200) | 11.4 KB | 0.560 |
| shared (100 to 600) | 11.4 KB | 0.558 |

Read DPU is left out. The counts after each drain read heavily, and the
writer-off ladder counted for two minutes after every step, because its runs
never appear. Compute DPU per workflow falls as the rate rises, so it is
compared at one rate. At 200 a second it was 0.008 with the writer off, 0.012
shared, and 0.031 with one image per transaction.

**What sharing changed.**
- **Throughput.** Lists stayed current at every rate the engine held. Each
  lane made one transaction a pass, 16 a second at any rate. At 400 a second a
  transaction carried 28 images in about 64 ms of statements: about 2.3 ms of
  connection time an image, against about 18 ms for an image alone. By
  connection time alone, the projection's five connections would carry about
  2,000 images a second at that size; the run did not reach it. The lanes waited
  44 ms on average for a connection, as all 16 start their pass together.
- **Cost.** The write cost did not move. Both ways a workflow's images wrote
  about 2.2 KB, about 0.11 write DPU, over the writer-off engine. Sharing
  changes how many transactions carry the bytes, not the bytes. One image per
  transaction made a transaction for each image, 114 a second at 100 workflows
  a second, and a registry lookup for each of its attributes. Sharing made 16
  a second and read the registry once a call. Visibility's compute DPU at 200
  a second fell from 0.023 a workflow to 0.004. All told, visibility added
  about 0.12 DPU to a short workflow, a quarter more than its log writes.
- **CPU.** The shared writer used about one point of the core at 200 a second
  and three at 400. One image per transaction used seven at 200.
- **Conflicts.** None. Each counter row belongs to one stripe, and each stripe
  to one lane, so no two shared transactions write the same counter row.

**The top rate.** With the writer off, this run's engine held 500 a second, at
88% of the core with a p99 of 419 ms. With the shared writer on, 400 held at
76%. At 500 it ran for about 85 seconds, then overloaded at 89%, and its
latency grew without bound. The writer kept up even then, with passes of 834
runs taking 0.56 s. So the difference at 500 is the writer's few points of a
core that is already nearly full. With or without visibility, this machine's
limit is CPU, at about 500 a second.

#### One image per transaction

These are the first run's figures.

| Workflows a second | DPU per workflow, on / off | Record writes per workflow | CPU, on / off | Every run visible |
|---:|---:|---:|---:|---|
| 10 | 0.92 / – | 1.10 | 8% / – | within 5 s |
| 50 | 0.68 / 0.52 | 1.15 | 18% / 15% | within 5 s |
| 100 | 0.64 / 0.58 | 1.15 | 30% / 24% | within 5 s |
| 200 | 0.57 / 0.53 | 0.61 | 47% / 41% | 99 s after the last run finished |
| 300 | 0.50 / – | 0.39 | 66% / – | no: about 16,000 of 60,000 still missing after two minutes |
| 400 | 0.49 / 0.46 | 0.24 | 79% / 75% | no: about 40,000 of 80,000 still missing |
| 500 | overloaded / 0.41 | – | – / 90% | – |

Record writes are counted from the projection apply's statements. From 200 up
the writer fell behind, so the window holds fewer writes than its workflows
will need and the writer-on DPU understates their cost. The idle cost is in
every figure, which is why the lowest rate costs most.

**What a record write costs.** It is one read-write transaction for the image,
writing about 1.9 KB: the row, the search-attribute cells and values, and the
rollup counters. It also needs one read-only transaction for each search
attribute in the image, to look it up in the registry, uncached
(`crates/tokeira-projection/src/dsql_store.rs`, `resolve_attr`). The workflow
task's `BuildIds` puts one in every image. In the steady minutes each write
added about 0.09 write DPU and 0.03 compute DPU. Its reads were lost in the
scanners' noise. That is about 0.12 DPU a write. At 1.15 writes, a short
workflow costs about 0.14 DPU more, a quarter more than its log writes. A
workflow that spans more than one pass gets a start record and a close record,
as v1.31.0 writes them, so about 0.25 DPU.

**How fast the writer goes.** Up to 100 workflows a second it kept up: a pass
took 0.77 s for 115 runs, and the count found every run at its first look.
Its writes peak at about 120 a second, about 105 workflows. They fall to 95 a
second at 400 workflows, as statement times rise with the load. Each write
holds a projection connection for its transaction: about 18 ms of statements
at 100 workflows a second, then the commit. The registry lookup takes a second
connection, but only for its own query, about 2 ms. `tokeirad`'s default pool
gives projection work 5 of its 50 connections, shared with the existing
projector.
With that pool, lists keep up with a fast-path namespace of about 100 workflows
a second. Above that the backlog grows without bound: at 200 the last runs
became visible 99 seconds after they finished. The second run's one-image
ladder repeated this: its writes peaked at 143 a second, and at 200 the last
runs became visible 78 seconds after they finished, after passes of up to 56
seconds.

Each step ran on a fresh engine and log id. So a backlog the writer had not
written when its engine stopped was never written: a reopened log notes every
run again, but a fresh one has none to note. The missing counts above are each
step's own runs.

**The top rate.** With the writer off, the DSQL-backed engine held 495 a second
at 500, and overloaded near the window's end. At 600 it overloaded at once. The
existing path's background work on the one core therefore takes about 100 a
second off the 600 measured with the existing storage in memory. With the writer
on, 400 held, at 79% of the core. At 500 it overloaded within 40 seconds and
finished only 105 a second. A writer that has fallen behind reads, builds and
hashes passes of 4,000 to 6,000 runs, which takes the headroom.

#### What is left

Shared transactions are the change that most lifted the writer's ceiling. Two
others are findings about the existing server, reported rather than made on
this branch:
- Search attributes resolved from a cache rather than one query each per
  apply. The shared path already reads the registry once a call, but an image
  applied alone, and the existing projector, still look each one up.
- A larger projection share of the pool, which is engine configuration. With
  shared transactions the default share carried every rate the engine held.

### More cores

These runs measured how the fast path's ceiling moves with cores, with records
carrying what changed and sticky queues kept.

- **Machines.** The engine ran on a c7g.xlarge (4 Graviton3 vCPUs, 8 GiB),
  pinned to its first 1, 2 or 4 CPUs (`taskset`) with as many Tokio worker
  threads (`TOKIO_WORKER_THREADS`). The SDK workers and starter ran on a
  c7g.4xlarge (16 vCPUs) in the same subnet, whose load average stayed under
  3.3. One fresh cluster held both the existing storage and the log, as under
  *Visibility on DSQL*, so the existing path's background work ran too.
- **Workload.** The one-activity workflow, open-loop, on a fresh engine and log
  id each step: 20 seconds of warm-up, a measured window of 180 seconds on one
  core and 120 seconds on two and four, then up to 60 seconds to finish.
  Every worker ran 50 workflow-task and 50 activity pollers, with as many
  workers as *Sticky polls* calls for: 5 on one core, 12 on two, 30 on four.
  The visibility writer was off unless stated.

| Cores | Held | Workflow p50 / p99 (ms) | Cores used | CPU per workflow | The next step |
|---:|---:|---:|---:|---:|---|
| 1 | 500 | 182 / 255 | 0.87 | 1.75 ms | 600: 565 a second finished, at the full core |
| 2 | 1,000 | 195 / 265 | 1.86 | 1.86 ms | 1,200: fell over at 1.99 cores |
| 4 | 1,600 | 196 / 258 | 3.36 | 2.10 ms | 2,000: fell over at 3.90 cores |

The limit at every size is CPU: four cores carry about 1,800 to 1,900 a
second. Nothing else was near its limit. At each size's highest held rate the
durable step took 12.3 to 13.6 ms on average. The log made 109 to 116 appends a
second, each taking 8.5 to 8.7 ms, and carried the rising load in larger
batches: 30 records an append on one core, 63 on two, 103 on four. CPU per
workflow rises with cores, by a fifth from one to four, so something the cores
share is contended; it was not profiled.

**DSQL per workflow.** Batching cut the cluster's read-write transactions from
0.44 a workflow on one core to 0.09 on four. Bytes did not follow: 6.6 KB and
0.325 write DPU a workflow on one core, 6.4 KB and 0.311 on two. The four-core
figure, 7.2 KB and 0.351, includes the tail of the two-core step that fell over
just before it, so it is an upper bound.

**Shared visibility on four cores.** With the writer on, 1,200 a second held
with a p99 of 281 ms and 1,600 with 347 ms. After each step's drain, the count
found every run within 6.5 and 7.7 seconds. A pass took 0.58 and 0.83 seconds,
and a transaction carried 87 and 119 images. The images' writes slowed the log
on the shared cluster: at 1,600, appends took 11.6 ms and the durable step
18.6 ms, against 8.7 and 13.6 with the writer off. The cluster counted 8.4 KB
and 0.411 write DPU a workflow, against 9.1 KB and 0.445 for the writer on at
200 and 400 on one core.

**Past the ceiling, the connection goes.** At 600 on one core, 1,200 on two,
and 2,000 and 2,400 on four, the engine closed the starter's connection: a
`GOAWAY` with `ENHANCE_YOUR_CALM` and `too_many_data_frames`, or a broken pipe
as it closed. Every request on that connection failed at once. The steps on
two and four cores finished only 537, 1,208 and 731 a second in their windows. The cause is h2 0.4.16, under
tonic.
It charges each DATA frame shorter than 256 bytes against a connection's budget
of 25,600 bytes, at 256 less the frame's length, and refunds it once the
frame is read (`record_data_frame` and `release_data_frame` in
`proto/streams/counts.rs`). A unary gRPC request is one short DATA frame, so
about 100 requests that arrive before the server reads them close the
connection. The budget is a constant, with no setting. v1.31.0's server
(grpc-go) has no such limit, so a saturated server slows its clients rather
than dropping them. It is the existing server's edge too.

**h2 0.4.21 slows the starter instead.** h2 0.4.21 sizes the budget at half
the connection's flow-control window, at least 25,600 bytes. The edge's servers
keep hyper's 1 MiB connection window, as tonic sets none, so the budget is
512 KiB: unread requests of 171 bytes or more fill the window before it runs
out, and flow control holds the client back, as grpc-go's does. The branch
takes 0.4.21. Rerun on the same machines and workload, no step that closed the
connection before closed one:

| Step | h2 0.4.16 | h2 0.4.21 |
|---|---|---|
| 600 on one core | 6,374 failed; 565 a second finished | none failed; 600 a second finished, p99 20.3 s |
| 1,200 on two | 88,852 failed; 460 a second finished | none failed; 20,000 in flight after 58 s |
| 2,000 on four | 95,028 failed; 1,208 a second finished | none failed; 20,000 in flight after 64 s |
| 2,400 on four | 200,292 failed; 731 a second finished | none failed; 20,000 in flight after 7 s |

The 1,200 step ran this branch twice, built against each h2; the other 0.4.16
figures are the ladder above. Past the ceiling, latency now grows until the
starter has its 20,000 workflows in flight and stops offering more, as it
would against v1.31.0.

Two limits remain. Unread requests under 171 bytes still exhaust the budget
before the window: past about 2,000 of the smallest, or 6,000 of 170 bytes, a
client loses its connection, and hyper offers no setting for the budget
(`crates/tokeira-engine/src/connection.rs`, whose tests hold such bursts
unread on one connection). And an adaptive window, the shape grpc-go uses,
makes that worse on a new connection: it starts the window at 64 KiB and the
budget at 32 KiB, and 200 small requests held unread closed the connection.
On the 1,200 step an adaptive build closed nothing either, as the starter's
unread requests are mostly starts, large enough to fill the window first; the
branch keeps the fixed window.

#### Graviton5 at 8, 16 and 32 cores

- **Machines.** The engine ran on a c9g.8xlarge (32 Graviton5 vCPUs), pinned to
  its first 8, 16 or 32 CPUs as above. The SDK workers and starter ran on a
  c9g.16xlarge (64 vCPUs) in the same subnet. One fresh cluster held both the
  existing storage and the log.
- **Workload.** As above, with a 120-second window: 64 workers, each with 50
  workflow-task and 50 activity pollers, and the starts spread over 8
  connections (`sdk-run --starters`), so that each carried an eighth of the
  requests h2's budget counts. The visibility writer was off.

| Cores | 5,600: p50 / p99 (ms) | 6,000: p50 / p99 (ms) | Cores used at 6,000 | CPU per workflow | The next step |
|---:|---:|---:|---:|---:|---|
| 8 | 360 / 645 | 587 / 4,188, and 1,818 starts failed | 5.65 | 0.94 ms | 6,800 (96 workers, 12 connections): fell over in its warm-up |
| 16 | 366 / 666 | 454 / 1,072 | 6.01 | 1.00 ms | 6,400: fell over; 2,704 a second finished |
| 32 | 365 / 675 | 481 / 1,368 | 6.77 | 1.11 ms | 6,400: 6,393 a second finished, with 776 failed starts and a p50 of 3.4 s |

Every size ran to about 6,000 a second and no further. A Graviton5 core did a
workflow's work in 0.9 to 1.1 ms, about half a Graviton3 core's 1.75 to 2.10
ms, and as there it rose with the cores. No size used more than 7.4 of its
cores, so CPU is not the limit, and four times the cores bought only a cleaner
6,000: sixteen and thirty-two cores finished every workflow there, and eight
finished 5,985 a second but closed some starter connections. In each step
with failures, the first was a starter connection the engine closed (a broken
pipe), as under *Past the ceiling, the connection goes*; the harness keeps only
the first error.

**Where it stops.** The log's one writer keeps one append in flight and, once
it commits, applies and answers its records before taking the next batch (*The
write path*). The eight-core steps:

| Rate | Workflow p50 / p99 (ms) | Appends a second | Records an append | Append (ms) | Durable step (ms) |
|---:|---:|---:|---:|---:|---:|
| 2,400 | 203 / 266 | 99 | 170 | 9.6 | 17.0 |
| 3,200 | 235 / 290 | 83 | 270 | 11.3 | 18.7 |
| 4,000 | 253 / 354 | 70 | 398 | 12.9 | 22.2 |
| 4,800 | 291 / 467 | 58 | 581 | 15.3 | 25.7 |
| 5,600 | 360 / 645 | 45 | 868 | 18.8 | 31.2 |
| 6,000 | 587 / 4,188 | 35 | 1,209 | 23.5 | 38.2 |
| 6,800 | fell over | 36 | 1,090 | 23.6 | 40.0 |

A workflow wrote seven records of about 910 bytes. At every rate here records
arrived faster than an append took, so the writer was never idle and carried
the rising rate by making each batch larger: 42,000 records (38 MB) a second at
6,000, on every size. An append takes longer the more it carries, though less
than in proportion, so the batch size sets no cap on throughput. What grows is
the wait: each of a workflow's seven durable steps waits on a longer append,
from 17 ms at 2,400 to 38 ms at 6,000, so latency climbs with the rate while
most cores are idle. Past 6,000 the engine closed starter connections and
latency ran away. Which gives way first, the writer's lengthening cycle or the
engine's reading of its busiest connections, was not separated; at 6,400 on 32
cores the writer wrote 43,500 records a second, 3% short of the rate offered.
A later run found a third limit, shared by every size here: the load tool ran
all its workers' workflow code on one thread, which carried about 6,000
workflows a second (*Four logs on 16 Graviton5 cores*).

Going further needs both: more than one append stream, so a durable step stops
lengthening with load, and the edge's h2 fix, so a busy engine slows its
clients instead of dropping them (h2 0.4.21, under *More cores*; these runs used
0.4.16). Fewer bytes a record would shorten appends in proportion. Since these
runs, the store spreads its runs over several logs, each with its own writer,
and applies each batch while the next one appends (*Several logs*). *Four logs
on 16 Graviton5 cores* measures it.

**DSQL per workflow.** Over the whole eight-core ladder, the cluster counted
6.4 KB and 0.312 write DPU a workflow, as on Graviton3. Bytes, not
transactions, set the cost: read-write transactions fell to 0.019 a workflow
over the ladder and 0.009 at 5,600, against 0.09 on four Graviton3 cores. At
5,600 one append carried 868 records, as many as 124 workflows write.

#### Four logs on 16 Graviton5 cores

These runs measured the store of four logs (*Several logs*) on the machines
and workload above, with the engine pinned to 16 CPUs and the edge on h2 0.4.21
unless stated. One fresh cluster held the existing storage and the logs, and
every step ran a fresh engine on fresh log ids.

**The open assumption holds.** The model assumed that four logs appending at
once each take as long as one log alone. Compared at the same batch size, they
take 0.2 to 0.4 ms longer, 2 to 4%:

| Logs | Rate | Records an append | Append (ms) | The model (ms) |
|---:|---:|---:|---:|---:|
| 1 | 1,500 | 99 | 9.3 | 8.9 |
| 4 | 6,000, four steps | 100 to 104 | 9.5 to 9.7 | 8.9 to 9.0 |

**Four logs halve the durable step at 6,000.** On four logs the durable step
stayed at 16 to 17 ms from 2,400 to 8,000 a second. On one log it doubled at
6,000, as its batches grew:

| Rate | Logs | Appends a second | Records an append | Append (ms) | Durable step (ms) | Cores used | CPU per workflow |
|---:|---:|---:|---:|---:|---:|---:|---:|
| 2,400 | 4 | 457 to 465 | 36 to 37 | 8.6 to 8.7 | 15.8 to 16.2 | 2.57 | 1.06 ms |
| 6,000 | 1 | 55 | 733 | 17.7 | 34.9 | 5.86 | 0.97 ms |
| 6,000 | 4 | 406 to 419 | 100 to 104 | 9.5 to 9.7 | 16.5 to 17.1 | 6.24 to 6.38 | 1.03 to 1.06 ms |
| 8,000 | 4 | 397 to 406 | 112 to 115 | 9.7 to 9.9 | 16.7 to 17.1 | 6.74 to 6.88 | 3.4 to 3.5 ms |

The model put the step at about 14 ms at 6,000; it measured about 17. Even at
2,400, with 36 records an append, a step took 16 ms: about one append, plus
part of the append already in flight when its record arrived.

**Workflows stopped at about 6,000 a second, held back by the load tool.** The
store's step held, but latency did not:

| Steps | p50 / p99 (ms) |
|---|---|
| 2,400, four logs, two ladders | 118 to 120 / 221 to 475 |
| 6,000, four logs, four steps | 150 / 1,511; 156 / 4,824; 285 / 38,307; 2,371 / 18,276 |
| 6,000, one log | 3,935 / 28,073 |
| 6,000, one log, the branch before *Several logs* | 4,949 / 14,403 |
| 6,000, four in-memory logs | 3.5 / 1,139 |
| 8,000, four logs, two ladders | fell over: 1,877 and 1,880 a second finished |

At 9,600 and above, almost nothing finished. The limit was the load tool's,
not the engine's:

- **Every worker's workflow code ran on one thread.** The SDK runs a worker's
  workflow code in a Tokio `LocalSet`, which runs on whichever thread drives
  the worker (`Worker::run`, temporalio-sdk 1.3.0). `sdk-run` drove all 64
  workers from its main thread, so that one thread ran every workflow task of
  every worker, and took every activity from the SDK's core to start it. Past
  what one thread could carry, tasks waited in the tool for seconds.
- **The engine saw task timeouts.** A task the engine started but the tool
  answered more than 10 s later had already timed out, so the engine refused
  the late completion as not found: 926 to 4,731 of them in each 6,000 step
  checked, none at 2,400. The engine's stall report
  (`TOKEIRA_FASTPATH_STALL_REPORT`) caught the rest in a 6,000 step on four
  logs. Up to 1,700 runs had an activity scheduled and not queued, the oldest
  for 85 s, while the activity queue stood empty with 460 to 1,025 polls
  waiting: what retries waiting out their backoff after a timeout look like.
  Sticky queues held tasks for 45 s or more with no poll from their worker.
- **The engine was not the limit.** The durable step averaged 16.5 to 17.1 ms
  and an append's p99 stayed under 12 ms. No step used more than 6.9 of the 16
  cores. The ceiling stayed at about 6,000 on one log or four, on DSQL or in
  memory, and under h2 0.4.16 or 0.4.21. It is also why the ladder above
  stopped near 6,000 on 8, 16 and 32 engine cores alike. Near that edge, steps
  at the same rate varied from 150 / 1,511 to 2,371 / 18,276 ms.

On DSQL the tail ran longer than in memory because of the existing runtime's
timer sweeper (`ChasmTimerSweeper`, `crates/tokeira-runtime/src/chasm/sweeper.rs`).
It evaluates due timers one at a time, and each fast-path timeout is a durable
step, so it fires about 60 timeouts a second on DSQL. A burst of timeouts
drains slowly: a workflow task sat started for 65 s, past its 10-second
timeout, where in memory the oldest was 3 s. v1.31.0 runs timer tasks on a
pool of 512 workers per history host (`history.timerProcessorSchedulerWorkerCount`,
`common/dynamicconfig/constants.go` @ v1.31.0). The sweeper now evaluates up
to 32 due timers at once, starting them in deadline order and never two for one
execution (`MAX_CONCURRENT_EVALUATIONS`); the runs in *The engine's own
ceiling* used it.

**The fix.** `sdk-run` now runs each worker on its own thread, as separate
worker processes would. On a 10-core development machine, at the same load (32
workers, 3,500 a second, in-memory logs), refused completions fell from 3,384
to none, and no thread of the tool stood out. That machine runs the engine and
the tool together and holds them only to about 3,000 a second. The steps run
again with the fixed tool are in *The engine's own ceiling*.

**DSQL per workflow.** Over every step, the bytes the cluster wrote equalled
the bytes the logs appended, to within 0.1%: 6.3 KB a workflow, on one log or
four, at every rate. The cluster counted 0.30 write DPU and 0.31 DPU in all per
workflow, as on the one-log ladders. Four logs made seven times the appends of
one at 6,000, but bytes, not appends, set the cost, so the cost per workflow did
not change.

#### The engine's own ceiling

These runs repeated the four-log steps with the fixed load tool and the
concurrent sweeper. Everything else was as above: the engine pinned to 16 CPUs
of a c9g.8xlarge, the load from a c9g.16xlarge, one fresh cluster, a fresh
engine on fresh log ids every step, visibility off, and 50 workflow-task and 50
activity pollers on each worker.

**16 Graviton5 cores hold 12,000 workflows a second.** Every step up to 12,000
finished every workflow, with no error and no refused completion. At 6,000,
where the old tool's steps ranged from 150 / 1,511 to 2,371 / 18,276 ms, a
workflow now took 137 / 339:

| Rate | Workers | p50 / p99 (ms) | Appends a second | Records an append | Append (ms) | The model (ms) | Durable step (ms) | Cores used | CPU per workflow |
|---:|---:|---|---:|---:|---:|---:|---:|---:|---:|
| 2,400 | 64 | 117 / 214 | 471 | 36 | 8.5 | 8.1 | 16.0 | 2.53 | 1.04 ms |
| 6,000 | 64 | 137 / 339 | 419 | 100 | 9.4 | 8.9 | 17.5 | 6.13 | 1.01 ms |
| 8,000 | 80 | 157 / 485 | 395 | 142 | 10.0 | 9.4 | 18.3 | 8.21 | 1.02 ms |
| 10,000 | 100 | 195 / 677 | 367 | 191 | 10.7 | 10.1 | 19.4 | 10.31 | 1.02 ms |
| 12,000 | 120 | 581 / 1,695 | 323 | 260 | 12.1 | 11.0 | 21.5 | 12.91 | 1.07 ms |
| 12,000 | 80 | 312 / 1,387 | 324 | 260 | 12.2 | 11.0 | 21.8 | 12.65 | 1.05 ms |
| 13,000 | 80 | 3,586 / 6,117 | 311 | 287 | 12.6 | 11.4 | 22.5 | 13.77 | 1.05 ms |

**CPU sets the ceiling.** A workflow cost 1.01 to 1.07 ms of CPU at every
rate, so 12,000 a second took about 13 cores. At 13,000 the engine used 13.8
to 14.1 cores. In a 60-second step at that rate, each of the 16 runtime
threads was busy 0.89 of the time, sampled over 20 s, and no thread was busier
than another: no single task held the engine back. Past 12,000, latency grew
with the step's length: 1,025 / 2,598 ms over 60 s at 13,000, and 3,586 /
6,117 over 120 s. At 14,000, 15,000 and 16,000 the workflows in flight reached
the tool's limit of 100,000 before the step ended, with the engine on 13 to 14
cores.

**The store was not the limit.** From 2,400 to 13,000 a second the durable
step rose only from 16.0 to 22.5 ms, as the batches grew from 36 to 287
records. Appends took 0.4 to 1.2 ms longer than the one-log model at the same
batch size, the gap widening as the cores filled.

**The edge's long-poll limit.** The first ladder grew the workers with the rate,
one for every 100 workflows a second, so at 14,000 the tool opened 14,000 task
polls. The edge admits at most 10,000 task polls at once, workflow, activity
and Nexus polls together (`LongPollConfig`, `crates/tokeira-edge/src/long_poll.rs`).
It refuses a poll that waits 250 ms for a place with `DEADLINE_EXCEEDED`. At
14,000 it refused 22,097 workflow-task polls and 10,450 activity polls within
the warm-up. The SDK backs off from an error, so workers' sticky polls went
missing, and second workflow tasks waited out their sticky timeout. In flight
reached 100,000 while the engine used 2.4 to 4.4 cores. The 16,000 step went
the same way. With 80 workers, 8,000 polls, nothing was refused at any rate,
and the CPU limit above showed. The limit cost something below the stall too.
At 12,000 with 12,000 polls it refused 1,461 and a workflow took 581 / 1,695 ms;
with 8,000 polls it refused none and a workflow took 312 / 1,387.

The gate refused work the engine could have taken, because its limit is a fixed
count rather than a sign of load. Tokeira does not take Temporal's dynamic
configuration, including its request-rate and concurrency limits. It should
refuse work only when signals show it cannot take more. A parked poll holds an
h2 stream and a waiter, not runtime state or a DSQL session (the gate's own
module notes), so a count of them says little about load. v1.31.0 still decides
how a refusal looks on the wire: a long poll over its limit is refused at once
with `RESOURCE_EXHAUSTED`, cause `CONCURRENT_LIMIT` and scope `NAMESPACE`
(`common/rpc/interceptor/concurrent_request_limit.go` @ v1.31.0). The gate
belongs to the existing edge, not the fast path, and is not changed here.

**DSQL per workflow.** Over 10.8 million runs, the cluster wrote 68.0 GB
against the logs' 68.2 GB, 6.3 KB a workflow, and counted 0.31 DPU a workflow,
0.308 of it write. That matches the earlier ladders: the cost per workflow did
not move with the rate. Closed runs stay in memory (claim 6): a 12,000 step's
1.7 million runs left the engine at 11 GB.

## Findings

### The seven claims

| Claim | Result | Evidence |
|---|---|---|
| 1. Durable | Held | Over in-memory logs, one or four, a kill at every fault point for generated workloads, then replay, reaches the uninterrupted state (`tests/durable.rs`). Through the server on DSQL, a kill at each of the four fault points under 2,000 stage 1 workflows, then replay by a second process: every workflow finished correctly. |
| 2. Conformant | Not held | The functional corpus's in-scope suites ran on both paths. Each fast-path failure that is not a refusal of an out-of-scope feature is one of the open deviations. Beside the corpus: the SDK worker completes every stage 1 operation; the one-activity and stage 1 histories match v1.31.0's event for event; the Temporal CLI reads them back; the SDK's queries-and-updates check passes on both paths with matching histories; out-of-scope calls are refused (`Unimplemented`, `Unsupported`), and a refused transition commits nothing. Four deviations remain open, listed under *Conformance with v1.31.0*. |
| 3. One write per batch | Held | At every rate, appends, statements and round trips were the same number: one `INSERT` per batch. No read on the hot path: no resolution read in any run, the only read being replay's at start. The cluster's transactions tracked the appends. Idle: an hour with a worker connected made no store operation. Visibility is written outside the log (*Visibility*), in transactions that many runs share: a short workflow's images cost about 0.12 DPU (*Visibility on DSQL*). |
| 4. Faster per step | Held | The fast path's durable step averaged 10.8 to 12.5 ms at every rate up to 500, waiting for the append in flight included. The existing backend's successful commit averaged 21.3 to 31.4 ms. A workflow's durable writes: 7 records in 7 or fewer appends, against 12 commits and 2 conflicts. Same machine, same cluster. |
| 5. A known ceiling | Held | The fast path: about 600 workflows a second on a c7g.medium (1 Graviton vCPU, 2 GiB), limited by CPU; the log was not the limit. Past it, nothing refuses work, and latency grows without bound. With the existing storage on DSQL as well, that engine's own background work lowers it to about 500, and the visibility writer's few points of the core to between 400 and 500. With `tokeirad`'s default connection pool, the writer kept lists current at every rate the engine held (*Visibility on DSQL*). More cores raise it, still limited by CPU: on Graviton3 cores, about 565 a second on one, 1,000 to 1,100 on two and 1,800 to 1,900 on four, with CPU per workflow rising from 1.75 to 2.10 ms; on four cores the shared writer kept lists current at 1,600 (*More cores*). On Graviton5 cores, CPU per workflow halves, and 8, 16 and 32 cores all stop at about 6,000 a second with no more than 7.4 cores busy: there the log's one writer carries 42,000 records (38 MB) a second in ever larger batches, each durable step waits 38 ms on an append, and past it the engine closed starter connections under h2 0.4.16 (*Graviton5 at 8, 16 and 32 cores*); under 0.4.21 it slows them instead (*More cores*). With four logs on 16 Graviton5 cores, the durable step holds at 16 to 17 ms to 8,000 a second. Workflows still stopped at about 6,000, but that limit was the load tool's: it ran every worker's workflow code on one thread, which also capped the 8-, 16- and 32-core runs. With the tool fixed, 16 Graviton5 cores hold 12,000 a second on four logs at 1.0 to 1.1 ms of CPU a workflow, limited by CPU, with all 16 runtime threads equally busy. Past it, latency grows (*The engine's own ceiling*). The existing backend: about 75 a second, limited by its DSQL connection pool. |
| 6. Bounded memory | Held, as measured | 7.3 KiB per open run, from 5,000 held open (the existing backend: 9.9 KiB). Not bounded over time: closed runs stay in memory at about 6.3 KiB each, because eviction is outside the spike. |
| 7. Fenced | Held | Over the in-memory log, a second process stops the first and no segment is written twice; over four, a newcomer's claims stop the older process at its next append to any log (`tests/durable.rs`). On DSQL, two engines on one log, both ways round: a newcomer that wrote behind a busy engine stopped, and an engine that woke on a log taken over stopped. The survivor ran on without error. |

### The ten findings

1. **The seven claims:** above.
2. **The measurement tables:** under *Results*.
3. **Kernel inside a component.** Every stage 1 effect mapped onto the two task
   kinds without changing the kernel: dispatch onto side-effect tasks, and
   timers, timeouts and a retry's backoff onto pure tasks (the table under *The
   workflow component*). Two pieces did not come from the kernel: an activity's
   retry and the runtime's retry decision live in `tokeira-runtime`, so they
   were copied. Queries and updates were built later (*The edge bridge*):
   - a query writes nothing; it needed a path from the edge to the worker's
     poll and the edge's own buffered-query registry, and no kernel change;
   - an update needed a registry of requests and waiters, reproduced from the
     existing runtime's because most of that one is crate-private, and the
     speculative workflow task mapped like a normal one. That works with the
     kernel unchanged, and history matches v1.31.0's, but it writes log records
     v1.31.0 avoids; keeping the task in memory until the update is accepted
     needs an exception to rule R1;
   - v1.31.0 keeps some state in memory only: a speculative task, the updates
     no worker has accepted, and the record that a run tried to close. The
     fast path writes the first two to the log and the third to the component,
     so a restart would keep what v1.31.0 loses. Open forgets all three
     (`reset_volatile`), and within one process every admitted update is held.
     The timer tasks need no access to the update registry for this to hold.

   Child workflows were not attempted (stage 3). From the kernel's effects, a
   child needs a side-effect task that starts the child in the same store, so
   the parent's record and the child's start can share a batch, with the two
   executions' locks taken in a fixed order.
4. **Two opinions on staleness.** No disagreement anywhere. Every pure task
   carries what it is for, and its CHASM validator drops it once state moves
   on; the kernel then checks the same command again. The kernel rejected no
   task CHASM kept: in the tests, under 2,000 stage 1 workflows on DSQL, and
   after a crash and replay (*Staleness, live*). For stage 1 the two opinions
   are redundant. They would part only if a validator were looser than the
   kernel, which the counter would show.
5. **History as a field.** The engine builds a component from its root node
   alone, so the run's state and its whole history are rewritten by every
   transition. Records used to carry all of it: the one-activity workflow wrote
   9.8 KB in seven records, and bytes written grew with the square of a run's
   length, while DSQL's write DPU follows bytes. The encoding puts history
   first, so consecutive versions of a run share their earlier history as a
   byte prefix, and records now carry only what follows it (*Records carry what
   changed*): bytes written grow with the run's length, at 0.6 to 0.8 KB a
   record with tiny payloads. On DSQL the one-activity workflow's records fell
   to 903 bytes on average, and its write DPU by 28%. The rewrite remains in
   memory, where it costs CPU:
   each transition encodes the whole history again. Limits:
   - a record must fit in one append, at most 8 MiB, under DSQL's 10 MiB a
     transaction;
   - so one transition's new events, with the run's state, must stay under
     about 8 MiB, where v1.31.0 allows 50 MiB of history, 51,200 events and
     2 MiB a payload (`common/dynamicconfig/constants.go` @ v1.31.0);
   - four payloads at v1.31.0's limit in one transition would already be too
     much.
   
   The spike does not check a record's size before the writer. DSQL would
   refuse an oversized append every time, and since the writer retries an
   append it finds absent, the log would stall behind it. A product store must
   refuse the transition before it is logged, as v1.31.0 fails a workflow at
   its limit.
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
     run is encoded again every transition (finding 5). The log no longer
     carries the repetition, but the encoding work remains.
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
   - **More than one append stream.** At 6,000 a second one writer carries
     42,000 records a second and each durable step waits 38 ms on an append,
     whatever the cores (*Graviton5 at 8, 16 and 32 cores*). The store now
     has four, which hold the step at 16 to 17 ms there (*Four logs on 16
     Graviton5 cores*).
   - **Three edge fixes.** `TCP_NODELAY` (*The network stall*), the history
     long poll's lost notify, and h2's data-frame budget, which closed a busy
     client's connection rather than slowing it (*More cores*). h2 0.4.21
     sizes that budget at half the 1 MiB connection window, and the starter
     is now slowed at every step that lost its connection; unread requests
     under 171 bytes can still exhaust it.
   - **Admission driven by load, not a count.** The edge's long-poll gate
     refuses on a fixed count of task polls. At 14,000 a second it refused
     32,547 polls while the engine used 2.4 to 4.4 of its 16 cores (*The
     engine's own ceiling*). The design for admission that follows load is in
     [admission.md](admission.md).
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

An estimate, not a measurement. When it was written none of these features was
built; signalling or cancelling another workflow, child workflows,
continue-as-new, retry policies, cron schedules, Nexus operations and
completion callbacks have since been built (*Work on other runs*, *Retry
policies and cron schedules*, *Nexus operations and completion callbacks*), not
measured. It
rests on stage 1's figures and on how v1.31.0 implements each feature. A workflow that
uses none of them pays nothing extra; the cost lands on the workflows that do.

The stage 1 figures it uses:

- **Records.** When this was written, every record carried the run's whole
  state and history. The one-activity workflow wrote 9.8 KB for about 0.5 DPU:
  roughly 0.05 DPU a KB. Records now carry only what changed (*Records carry
  what changed*), so the record costs below are upper bounds.
- **Durable steps.** About 11 to 13 ms each on a waiting caller's path.
  Batching keeps them from costing a transaction each.
- **CPU.** About 0.25 ms a record, against a ceiling of about 600 workflows a
  second on one vCPU.
- **Memory.** 7.3 KiB an open run.

Two properties shape the estimate:

- **The other workflow is in the same process.** v1.31.0 refuses commands
  aimed at another namespace by default (`system.enableCrossNamespaceCommands`
  is false, `common/dynamicconfig/constants.go` @ v1.31.0). The fast path takes
  whole namespaces, so a child, or a workflow being signalled or cancelled,
  lives in the same process, though often on another log (*Several logs*). The
  work is two transitions, one on each run, as in v1.31.0 (*Work on other
  runs*), so it costs no network hop, only a durable step on each side.
- **A run takes about one change per durable step.** A change holds its run's
  lock until its record is durable and applied (*The write path*), so one run
  absorbs about 80 changes a second at 12 ms a step. Many workflows signalling
  one target, or many children reporting to one parent, meet that limit.

| Feature | Extra records | Extra wait | Where the cost goes |
|---|---|---|---|
| Speculative workflow tasks | a rejected update: none; an accepted one: one, where a workflow task usually takes two | none: the task leaves before anything is written | less than today; needs an exception to R1 |
| Signal or cancel another workflow | two, one on each run, then each side's workflow task | one step | signal payloads, rewritten by every later record of the target |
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
executions' locks are taken in a fixed order (finding 3). With whole records,
every parent record carried the parent's whole history, which grows with each
child, so the bytes a parent wrote grew with the square of its children.
Roughly, at about 120 bytes an event (what 9.8 KB in seven records implies), a
parent waiting on 100 children wrote on the order of 10 MB: roughly 500 DPU,
about ten times what the 100 children cost together (about 50 DPU). Records now
carry only new events (*Records carry what changed*), so the parent's history
no longer rides on every record; its state, which lists the children still
pending, still does. Not measured. Child results, as payloads in the parent's
history, no longer meet the 8 MiB append limit together, only one transition's
at a time (finding 5); the whole history still lives in memory, and promotion
remains the way out for a run that outgrows it (finding 10).

**Completion callbacks and Nexus.** v1.31.0 builds both as CHASM components
(`chasm/lib/callback` and `chasm/lib/nexusoperation` @ v1.31.0), so they fit
the fast path's model. The cost is elsewhere:

- each outbound call is delivered at least once, so it retries with backoff,
  and each attempt's outcome is a record, all in the same CPU-bound process;
- the endpoint registry must be held in memory to keep reads off the hot path
  (R6);
- a closed run cannot leave memory until its callbacks are delivered;
- Nexus mostly crosses namespaces, so the handler is often on the existing
  backend or another process, and the result comes back by HTTP callback.
  Only when both namespaces share the process could the round trip stay in it.

In order of cost: speculative workflow tasks are a gain, signal and cancel are
cheap, child workflows are moderate and need records of new events only before
large fan-outs, and Nexus with callbacks costs the most.

## The edge bridge

The edge changes in three places. Its `WorkflowRuntimeApi` gains
`unload_sticky_task_queue`, which `ShutdownWorker` calls after denying the worker
on the in-memory broker, so a runtime with matching of its own can unload the
worker's sticky queue there; the trait's default does nothing. Its two
poller-scaling questions are told what the poll's match recorded, when the poll
began, how many worker identities polled the queue within the poller history
window (`PollerRegistry::recent_count`), and, for a workflow poll, whether the
queue is a worker's sticky queue: the inputs v1.31.0's decision reads
(`makePollerScalingDecisionImpl`, `physical_task_queue_manager.go:848-895` @
v1.31.0). The edge scopes a slot around each poll
(`tokeira_runtime::scope_poll_match`), and whichever matching serves the poll,
the fast path's or the existing runtime's brokers, records its match there.
Both make the decision with `tokeira_runtime::poller_scaling`. And a third
question, `task_queue_rates_by_priority`, gives `DescribeTaskQueue` and
`DescribeWorkerDeploymentVersion` a queue's add and dispatch rates by priority
key, which the two runtimes count for the decision. `tokeirad`
built with `--features fastpath` hands the edge two routers in place of the
runtime and repository it would otherwise get:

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
implements the stage 1 methods, queries, updates, activity heartbeats (by
token and by id), activity cancellation, completion by id of an activity no
worker has started (a started event with the caller's identity, then the
completion, `respondactivitytaskcompleted/api.go:89-105` @ v1.31.0), the
sticky reset, terminate and cancel, Nexus outcomes and cancel attempts, and
answers the rest
`Unimplemented`: signal-with-start, reset, and the operator calls on activities (options, pause, unpause, reset) and on a run
(delete, options, pause, unpause). `ResetStickyTaskQueue` clears a running
run's stickiness and answers `ErrWorkflowCompleted` on a closed one, as v1.31.0
does. v1.31.0 clears it in its cached copy of the run and writes it with the
run's next change; the fast path writes it at once, and writes nothing for a
run that is not sticky.

`FastPath` (`backend.rs`) holds what the bridge needs beside the component:

- **Matching.** One in-memory list per task queue with long-poll waiters, a
  worker's sticky queue being one more. The dispatch executors push to it; a
  poll pops an entry and runs the started transition. Each list remembers when
  its last poll began, so dispatch can tell whether a sticky queue has a worker.
  Matching is disposable: after replay the outbox scanner pushes every pending
  dispatch again, and a stale entry is refused by the transition. A restart
  forgets every poll, so a sticky task pending across it goes to the normal
  queue, as after v1.31.0 reloads a sticky queue with no pollers.
- **The run index.** Run key to CHASM execution, rebuilt from memory at start.
  A run is indexed before its start commits, because a worker can complete the
  first workflow task before the start call returns.
- **The history long-poll.** Every transition notifies the edge's wait
  registry: from the API path; for a timer or timeout that schedules a workflow
  task, from the dispatch executor; and for a timeout that closes the run, from
  the sweeper's `RunTimers` (*A run its timeout closes*).
- **Queries.** A query goes straight to a worker when the run is quiescent and
  a worker has seen it; otherwise it waits behind the workflow task in flight,
  in the edge's own buffered-query registry, so the edge attaches it to the next
  task's poll response as it does on the existing path. Direct queries sit in
  the queue's matching list beside its workflow tasks, which go first. A sticky
  run's direct query goes to its sticky queue first, and the edge sends the
  sticky worker no history; if that queue has no worker, or no answer comes
  within the sticky schedule-to-start window, the run's stickiness is cleared
  (the only write a query makes) and the query goes to the normal queue with
  the whole history (`queryworkflow/api.go:311-404` @ v1.31.0). When a
  completion leaves the run quiescent, the fast path releases the waiting
  queries itself: the edge's own release would publish them to the existing
  runtime's matching, which fast-path workers never poll.
- **Updates** (`update.rs`). The kernel keeps only an update's id; its request
  and the callers waiting on it live in a registry, as in v1.31.0. The edge puts
  the requests on a started workflow task and the worker's accept, complete and
  reject messages reach the kernel in the completion; the registry resolves the
  waiters after the commit. A registry entry records the task it was last sent
  on, so a failed or timed-out task needs no hook to make its updates sendable
  again. A restart loses the requests of updates no worker has accepted, as a
  reload does in v1.31.0; open forgets their ids and the speculative task that
  carried them (`forget_lost_updates`), and a client's retry is a new update.
  Update-with-start admits the update in the start's own transition.
- **Refusals in v1.31.0's order.** An update to a run whose close bounced off
  new events (`UnhandledCommand`), while its retried task is started, is refused
  as `ErrWorkflowClosing`, after the paused and failing-task checks; a new
  signal is refused the same way below the signal limit. A repeated signal
  request succeeds and writes nothing. These checks run inside the transition
  that applies the request (`apply_unless`), as v1.31.0 makes them under the
  workflow lock (`updateworkflow/api.go`, `signalworkflow/api.go` @ v1.31.0).
- **A closed run.** The engine refuses any update to a closed execution before
  the component sees it. The backend answers that refusal as the kernel would:
  `RunClosed`, v1.31.0's `ErrWorkflowCompleted`, since every command the fast
  path sends checks that the run is open first. A repeated signal request still
  succeeds, as v1.31.0 checks it first. A workflow task completion is the
  exception: v1.31.0 checks the run and the task token together and answers a
  closed run NotFound "Workflow task not found." (`respondworkflowtaskcompleted/api.go:197-206`
  @ v1.31.0), and so does the fast path; the existing runtime answers
  `ErrWorkflowCompleted` there. A queued task for a closed run is dropped at the
  poll.
- **Task tokens.** A token that does not name the current task (another task,
  attempt or started event, or an activity attempt not started) answers v1.31.0's
  NotFound: "Workflow task not found." for a workflow task, its activity-task
  error for an activity; a closed run answers first, as v1.31.0 checks the run
  first for every call but a workflow task completion.
- **History size.** `describe` reports the encoded size of the history a run
  holds, the number its workflow tasks record for continue-as-new advice, as
  the existing runtime reports its store's encoded size; v1.31.0 counts the
  bytes it persisted (`describeworkflow/api.go:126` @ v1.31.0). The numbers
  differ by encoding on both paths.
- **Speculative-task metrics.** The kernel asks for v1.31.0's speculative
  commit, rollback and timeout counters, which the corpus reads. A request's
  commit counts its commit or rollback once it is durable; a timeout, which
  the engine's sweeper applies, rides on the dispatch of the task it schedules
  and is counted when that dispatch runs. Both are labelled with the namespace
  name, as the existing runtime's publisher labels them.
- **A run its timeout closes.** A run or execution timeout closes the run
  without scheduling a workflow task, so no dispatch wakes anyone. The engine's
  sweeper runs a fast-path run's due timers through the backend (`RunTimers`),
  and when they close the run the backend tells its callers, as v1.31.0's timer
  executor does once the timeout commits: history long-polls wake, an accepted
  update fails with "Workflow Update failed because the Workflow completed
  before the Update completed", and one admitted or sent is aborted
  (`timer_queue_active_task_executor.go`, `abort_reason.go` @ v1.31.0). The
  abort reads the close event: a timeout that names a successor (a retry or the
  next cron run) aborts an admitted or sent update as continuing, the retryable
  `ErrWorkflowClosing`, so a retry of the update reaches the new run (:791-794
  there); one that ends the chain aborts it as closed.
- **Terminate and cancel.** Both go through the kernel's own commands. A
  terminate fails a started workflow task, flushes buffered events and closes
  the run; the commit wakes history long-polls and aborts held updates, as
  v1.31.0's terminate action does once it commits (`workflow/util.go`,
  `update_workflow_util.go` @ v1.31.0). A terminate of a closed run answers
  `ErrWorkflowCompleted`. A cancel request writes
  `WorkflowExecutionCancelRequested` and schedules a workflow task, and the
  worker closes the run with its cancel command. A cancel of a closed run, or
  of one already asked to cancel, succeeds and writes nothing
  (`requestcancelworkflow/api.go` @ v1.31.0). The kernel makes that check
  too, but the engine refuses a closed execution before the kernel runs, so
  the backend answers it in the transition's guard.
- **The inline workflow task.** A completion that asks for its successor
  (`ReturnNewWorkflowTask`) gets it in the response when the kernel starts it
  inline: only when the completion failed no command and its worker may take
  the task, as v1.31.0 decides (`respondworkflowtaskcompleted/api.go:512-604`
  @ v1.31.0). The task is started in the completion's own transition and never
  queued, so no poller can take it too, and it carries the new events only, as
  v1.31.0's always-sticky inline task does. It gets its start-to-close timeout
  like a polled task. Updates admitted while the completed task ran, and held
  queries, ride it. A heartbeat completion leaves the updates sent on its task
  with the worker: the next task does not send them again, and only a retried
  attempt does, because in v1.31.0 a sent update never goes back to admitted
  (`update.go:411-430` @ v1.31.0).
- **Eager workflow start.** A start that asks for eager execution gets its
  first workflow task in the response, started for the caller in the start's
  own transition and never queued, with the whole history. As in v1.31.0, the
  start runs eagerly unless its first task backs off (a start delay, or a cron
  schedule's first time); `system.enableEagerWorkflowStart` is on by default,
  and the fast path reads no dynamic config (`startworkflow/api.go:144-157`,
  `create_workflow_util.go` @ v1.31.0). An update-with-start never runs eagerly;
  the edge refuses the combination as v1.31.0's frontend does. A retry of the
  start that asks for eager execution gets the same task while it is still
  the first attempt, started and before its deadline, and the run alone after
  that (`respondToRetriedRequest`, `startworkflow/api.go:538-576` @ v1.31.0).
  The task gets its start-to-close timeout like a polled one, and when it
  times out, its retry goes through matching.
- **Poller scaling and backlog.** A poll that returns a task or a query carries
  v1.31.0's `PollerScalingDecision`, made from what its match saw, as v1.31.0
  decides at the match and before the start (`PollTask`,
  `task_queue_partition_manager.go:616-619`; `makePollerScalingDecisionImpl`,
  `physical_task_queue_manager.go:848-895` @ v1.31.0): drop a poller after a
  wait of a second or more, measured afresh after a stale task; otherwise,
  if the queue's limiter grants a decision (ten a second, more with more
  recent pollers), add one for a backlog older than 200 ms or for tasks added
  more than 1.2 times as fast as they are dispatched over the last 30 seconds.
  Only a task no poll was waiting for is backlog, as v1.31.0 writes to its
  backlog only a task it cannot hand to a waiting poll (`MatchTaskImmediately`,
  `matcher_data.go:362-384` @ v1.31.0), and it stays backlog until its start
  ends. `DescribeTaskQueue` reports that backlog's count and age, and the
  queue's add and dispatch rates, under the default priority key because the
  fast path carries no task priority. A take records its match in the slot the
  edge scopes around the poll, and the edge asks for the decision after the
  start; the backlog task the poll took still counts for it, as v1.31.0 keeps
  that task until its start ends. The poller count comes from the
  edge's poller registry, which counts the identities seen within the
  five-minute window; v1.31.0's cache also counts an identity silent for
  longer until the queue next lists its pollers. In the corpus,
  `TestPollerScalingFunctionalSuite`'s scaling tests pass on the fast path; its
  two worker-versioning tests fail on the refusal of worker versioning.
- **Sticky queues.** A completion's sticky attributes reach the kernel, which
  schedules the run's next first-attempt task on the worker's sticky queue with
  the sticky schedule-to-start deadline. Dispatch puts it there while a poll
  waits on that queue or began on it within the last ten seconds, and on the
  normal queue otherwise, leaving the run sticky and the deadline running
  (`stickyWorkerAvailable`, `matching_engine.go:3386-3390`; transfer executor's
  `StickyWorkerUnavailable` fallback @ v1.31.0). A sticky poll waits on its
  sticky queue alone. A task started there carries the events after the run's
  previous started event; one started from the normal queue clears the
  stickiness and carries the whole history. A sticky poll is refused, as stale,
  a task whose run is no longer sticky, and the task's schedule-to-start
  timeout moves it to the normal queue (`recordworkflowtaskstarted/api.go:114-149`
  @ v1.31.0). A speculative task's completion that fails with the run still
  sticky clears the stickiness: the worker drops the run from its cache, so
  the next task goes to the normal queue with the whole history rather than
  to the sticky queue with part of it (`respondworkflowtaskcompleted/api.go:160-191`
  @ v1.31.0).
  A worker's `ShutdownWorker` unloads its sticky queue: the poll waiting there
  ends empty and the queue forgets its pollers, so the worker's runs' next
  tasks go to the normal queue at once (`ForceUnloadTaskQueuePartition`,
  `workflow_handler.go:3024-3038` @ v1.31.0). `RoutedRuntime` hands the edge's
  unload to the fast path when the namespace is on it.
  In the corpus, the sticky tests now pass on the fast path, as they do on the
  existing path: `TestStickyTqTestSuite`, the sticky speculative-task and
  schedule-to-start tests in `TestWorkflowUpdateSuite`,
  `TestQueryWorkflow_Sticky`, `TestStickyAutoReset`, `Test_BufferedQuery` and
  `Test_StickyWorkerRestartWorkflowTask`. No test that passed before fails
  now.
- **A completion the server refuses.** An invalid command fails the workflow
  task with its cause, aborts the updates sent on it as `WorkflowNotReady`, and
  answers the worker `InvalidArgument` (`NotFound` for an unknown update);
  a command over a limit also terminates the run. A worker that fails a task as
  `GrpcMessageTooLarge` terminates the run (`respondworkflowtaskcompleted/api.go`,
  `respondworkflowtaskfailed/api.go` @ v1.31.0).

### Conformance with v1.31.0

The fast path must not answer a request differently from v1.31.0. Each request
it accepts is meant to get v1.31.0's answer; what it does not run, it refuses
with `Unimplemented` before anything commits, so a client knows to use a
namespace on the existing path.

**Refused, as out of scope:** `TerminateExisting`
on a running workflow and a child's `TerminateIfRunning`, a command aimed at a
namespace not on the fast path, signal-with-start, reset, and the operator
calls on activities
(`UpdateActivityOptions`, `PauseActivity`, `UnpauseActivity`, `ResetActivity`)
and on a run (`DeleteWorkflowExecution`, `UpdateWorkflowExecutionOptions`,
`PauseWorkflowExecution`, `UnpauseWorkflowExecution`).

**Worker versioning** is refused too. The fast path keeps one queue per task
queue name and kind, where v1.31.0 gives each Worker Deployment Version its own
queue and hands an unversioned queue's tasks to the current or ramping
version's pollers. A versioned worker's poll is refused where the edge would
register its version with the task queue (`RoutedWorkerDeployments`), so no
fast-path task queue ever joins a version and setting a version current or
ramping moves none of its tasks. A start that names a version is refused
before it commits: a versioning override, a deployment to route its first task
to, or versioning a child or continued run would inherit. The other Worker
Deployment calls reach the existing registry unchanged. The corpus's
worker-versioning tests fail on the refusal, including those in
`TestTaskQueueStats_Classic_Suite` and `TestTaskQueueStats_Pri_Suite` whose
workers poll as a version.

**Matches v1.31.0's default, not its other settings:** eager activities are
stripped, which v1.31.0 also does by default (`system.enableActivityEagerExecution`
is off), a sticky run's query goes to its sticky worker first
(`system.enableStickyQuery` is on), and poller-scaling decisions use
`matching.pollerScalingWaitTime` (1 s), `matching.pollerScalingMinimumBacklog`
(200 ms) and `matching.pollerScalingDecisionsPerSecond` (10), and a worker's
`ShutdownWorker` leaves its polls on the normal queue to finish on their own
(`frontend.enableCancelWorkerPollsOnShutdown` is off) (all in
`common/dynamicconfig/constants.go` @ v1.31.0). The fast path reads no
dynamic config, so the conformance harness's overrides (`--features conformance`)
do not reach it; `TestPollerScalingFunctionalSuite` lowers the backlog age to
50 ms, and the fast path keeps 200 ms. The corpus tests that lower a pending-work limit
(`TestTooManyChildWorkflows`, `TestTooManyPendingActivities`,
`TestTooManyPendingSignals`, `TestTooManyCancelRequests`) therefore fail on the
fast path: it keeps v1.31.0's default of 2,000 for each, which is also what a
production server uses. So does `TestShutdownWorkerCancelsOutstandingPolls`,
which turns poll cancellation on.

**Not visible to clients:** a speculative task's admission, start and completion
are each a log record, where v1.31.0 writes nothing until an acceptance; history
is the same. Task tokens carry shard epoch zero; the log's fence replaces shards.
An activity token naming an event the run has not written yet, which only a
forged token can, answers NotFound; v1.31.0 takes it as a sign its cached state
is stale, reloads and retries, then fails the call with its stale-state error
(`respondactivitytaskcompleted/api.go:77-82` @ v1.31.0). The fast path holds no
cache to go stale, and neither does the existing runtime.

#### Open deviations

Each of these is a defect to close.

| Behaviour | v1.31.0 | Fast path |
|---|---|---|
| A chain's next run (continue-as-new, retry, cron) | created in the close's own transaction and dated at the close's time; its task ids still rise along the chain, drawn from the shard's sequence | started after the close commits and dated at that start, so its started event, its first task and its run timeout are a few milliseconds late, or, after a crash between the two, late by the time the fast path was down. The edge derives a task id from the event's time plus its event id, so a successor dated at the close would carry task ids below the close's (`TestWorkflowContinueAsNewTaskID`); closing this needs an edge task id that rises along a chain. The existing runtime dates its successors after the close too |
| A schedule's runs in a fast-path namespace | start in that namespace as any run does | start on the existing runtime; moving them to the fast path needs a change to `tokeira-runtime` |
| A worker endpoint's unanswered Nexus start or cancel | each request times out after `component.nexusoperations.request.timeout` (10 s) and is retried with backoff (`components/nexusoperations/executors.go:222-260, 514-531`) | the task waits for a worker until the operation's own deadline, without an attempt failure; the existing runtime does the same. An external endpoint's request gets v1.31.0's timeout from the shared HTTP client |
| A task queue's rate limits set by `UpdateTaskQueueConfig` | matching hands tasks out at the queue's rate, which takes precedence over the worker's, and at each fairness key's; a rate of zero hands out none (`computeEffectiveRPSAndSourceLocked`, `trySetRPSFromUserDataLocked`, `service/matching/ratelimit_manager.go:134-161, 219-245`) | the configuration is stored and described, but fast-path matching ignores it. The edge paces an activity poll at the worker's own rate only while no queue rate is set, leaving a set one to matching, so setting a queue rate removes all pacing on the fast path (`TestTaskQueueAPIRateLimitZero`). The existing runtime's matching applies both (`dispatch_rate_limit.rs`) |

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
idle mode, each printing one JSON summary line. `--workers` runs several workers
in the process, each with its own connection (*Sticky polls*) and its own thread
for its workflow code (*Four logs on 16 Graviton5 cores*). It returns without waiting for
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
pointer. A node's data is carried as what it adds to the stored version its
fence names (*Records carry what changed*). Applying a record installs those
nodes; it needs no clock, randomness or registry, only the state the earlier
records built, so replay is deterministic by construction.

Each mutating call takes the lock of its execution (and of the pointer, for a
start or delete), checks its fences against memory, submits its record to its
workflow's log, waits until the record is durable and applied, and returns.
Holding the lock until apply means every record in a log applies cleanly, in
order, on replay too.

Each log's writer keeps one append in flight. When none is, it takes every
record waiting, up to 8 MiB, and appends it as one batch: records framed
(length, postcard), cut into segments of at most 960 KiB, inserted in one
statement. Once the batch is durable, an applier applies it to memory and
replies while the writer appends the next batch (*Several logs*). An append
error is resolved by reading the segments back: all present and equal means
committed; none present means not, and it appends again; anything else means
another process holds the logs, and the store stops, on every log.

| Rule | Where it holds |
|---|---|
| R1 nothing leaves before it is durable | the applier replies only after commit; the engine dispatches and arms timers only after the repository call returns |
| R2 only durable records apply, in log order | `writer.rs`: one applier at a time per log, each after the last |
| R3 one apply path | `record::apply`, used by the appliers and by replay |
| R4 records carry every varying input | records are the engine's computed nodes |
| R5 unknown outcomes are read | `writer::committed`, for batches and claims |
| R6 no hot-path reads | reads go to memory; the logs are read only by replay, a claim's retry, and R5 |

## Several logs

One log has one append in flight, so a store of one log has one append stream.
On the Graviton5 ladder that stream was never idle: it carried the rising rate
in ever larger batches, and each durable step waited longer, 38 ms at 6,000
workflows a second (*Graviton5 at 8, 16 and 32 cores*). More cores did not
shorten it. So the store now spreads its runs over several logs, and each log's
writer overlaps its own work with its next append. `src/layout.rs` and
`src/writer.rs` carry the reasoning in full.

**Routing.** A record goes to log Fingerprint32(namespace id + `_` + workflow
id) mod *n*. That is the key and the hash v1.31.0 uses to place a workflow on a
history shard (`WorkflowIDToHistoryShard`, `common/util.go` @ v1.31.0). Every
run of a workflow id, and its current-run pointer, share one log, so every fence
and every shared write is checked against state in its own log. The backfill
marker names no workflow and goes to log 0. Work on another run, such as a
child's start or a signal, is already two transitions on two runs, each
idempotent, as in v1.31.0, so runs on different logs need nothing new. The
backend tests run on four logs with the parent, its child and the run it
signals on different logs.

**Each log keeps the one-log protocol.** Its own writer and connection, dense
segment numbers from 1, the primary-key fence, R5's read-back and replay in
order, all unchanged. Replay reads the logs side by side into one memory: they
touch disjoint executions, so any interleaving builds the same state. After a
crash each log ends where its own last commit did, and that is still a state
the store passed through. Memory holds only durable records, and nothing leaves
before its record is durable, so a record in one log that depends on one in
another was submitted only after the other was durable.

**The claim.** A process that opens a store of several logs appends a claim
segment to each log before writing anything else. The claim does two jobs:

- It names the log's place, log *i* of *n*. A store opened with a different
  number of logs, or with its logs in another order, refuses to start instead
  of sending workflows to the wrong log.
- It takes each log's next number. The process before is refused at its next
  append to any of the logs, and a process refused on one log stops all of
  them. If that process appends first, the newcomer reads what it appended and
  claims after it.

A one-log store writes no claim and is exactly the store it was.

**Applying alongside the next append.** A log's writer used to append a batch,
apply it to memory, answer its callers, and only then start the next append.
Now an applier task applies and answers each durable batch while the writer
appends the next one. The writer hands a batch over only once the previous
batch's applier has finished, so batches still apply in log order and memory
is at most one batch behind the log. A write to an execution whose record is
still applying waits on the execution's lock, so it joins a later batch than
the record it follows.

**Why four.** `tokeirad` opens four logs unless `TOKEIRA_FASTPATH_LOGS` says
otherwise. The count is fixed once the logs are written.

- **The model.** A model of the writer, fitted to the eight-core Graviton5
  ladder, has an append costing about 7.6 ms plus 13 µs a record. It puts one
  log's limit near 8,400 workflows a second, or about 10,900 with the applier.
  With four logs and the applier, the durable step is about 14 ms at 6,000 a
  second and under 20 ms at 16,000, about where 16 Graviton5 cores run out of
  CPU. Measured, it was 17.5 ms at 6,000 and 22.5 ms at 13,000, where the 16
  cores ran out (*The engine's own ceiling*). Eight logs buy little more and
  cost four more connections.
- **Key ranges.** Four logs spread appends over four key ranges. One log's
  ascending segment numbers put every append on one partition, the pattern
  DSQL's guide advises against for write-heavy tables
  ([primary keys](https://docs.aws.amazon.com/aurora-dsql/latest/userguide/working-with-primary-keys.html)).
- **The open assumption.** The model assumes that four logs appending at once
  each take as long as one alone. DSQL publishes no figure for that. Measured
  at the same batch size on 16 Graviton5 cores, they take 2 to 4% longer
  (*Four logs on 16 Graviton5 cores*).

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
segment, and the one refused stops all of its logs. A store's logs are rows of
the same table under their own `log_id`: `tokeirad.0` to `tokeirad.3` by
default (`TOKEIRA_FASTPATH_LOG_ID`, `TOKEIRA_FASTPATH_LOGS`). The table lives
outside Tokeira's migrations; the store creates it if absent.

## Fault points

`TOKEIRA_FASTPATH_FAULT=<point>:<n>` aborts the process the `n`th time the
writer reaches `<point>`: `before-append`, `after-append` (the append returned,
the batch not yet taken as durable), `after-durable` (nothing applied) or
`after-apply` (no waiter answered). Tests halt the store instead and replay.
Arrivals count across all of a store's logs. With the applier, a batch's
`after-durable` can come before the previous batch's `after-apply`.

## Tests

```bash
cargo nextest run -p tokeira-fastpath
```

`tests/durable.rs` holds the store to its claims over in-memory logs: a kill
at every fault point, for generated workloads over one log or four, then replay
and completion reach the uninterrupted state, with memory never more than one
batch behind any log; replay is deterministic, and the logs replay the same in
any interleaving; each record lands in its workflow's log; a second process on
the log stops the first and no segment is written twice; over four logs, a
newcomer's claims stop the older process at its next append to any log, and a
claim the older process overtook reads on and claims after it; a store opened
with fewer logs, more, or in another order refuses to start; lost responses,
a claim's included, and failed appends resolve by reading; the hot path reads
nothing and an idle store calls nothing. A unit test in `writer.rs` holds a
stopped writer to answering every waiter, including one whose submission lands
just after the stop; without that, such a submission sat in the closed channel
with its caller waiting and its execution locks held, and the kill-anywhere
test hung about one run in fifty. Another holds a writer to stopping when
another log's writer stopped the store.
Unit tests in `record.rs` hold a shared write to rebuilding its node exactly,
for generated data, and to refusing a base memory does not hold.

`tests/workflow.rs` drives the workflow component through the CHASM engine over
the durable store: the one-activity workflow with a retry, a timer, a
workflow-task timeout, an inline workflow task and an eager start's first task
each dispatched to no queue and timing out like a polled one, an effect on
another run committed with its
pending entry, and the rebuild from the log. For timeouts, a run timeout, an execution timeout counted from the chain's
first run, a speculative task nobody starts timing out after five seconds, and
one started in time that its deadline leaves alone. For heartbeats, one that
records progress without an event, an attempt with no heartbeat timing out and
retried, a heartbeat that pushes the deadline back, a final timeout carrying the
heartbeat details and the previous failure, a timeout with no time left
becoming schedule-to-close, and a failure whose heartbeat details the retry
keeps.

`tests/backend.rs` drives `FastPath` as the edge does: start, resolve, read and
poll the first workflow task. For sticky queues, a sticky poll taking nothing
from the normal queue; a sticky run's next task reaching its sticky worker with
the events after its last start; one whose sticky queue has no worker going to
the normal queue with the whole history and clearing the stickiness; one a
reset left on the sticky queue refused to the sticky poll and timed out to the
normal queue; a sticky run's query reaching its sticky worker, going to the
normal queue at once when the sticky queue has no worker, and going there after
the sticky window when the sticky worker is silent, clearing the stickiness;
a speculative task's failed completion clearing it; and a shut-down worker's
sticky queue ending its poll and sending the run's next task to the normal
queue at once. A five-activity run's
records carry only what changed, and
applying its log from the start rebuilds the memory the run left. For the
inline workflow task, a completion that asks for its successor getting it
started and returned, with a held query kept for it, one that does not ask
leaving it to a poll, an update admitted mid-task riding it, and a
heartbeat's inline task not sending its update again; unit tests in
`update.rs` hold an update a heartbeat left with the worker to being sent on
no later task until a retried attempt. For eager workflow start, a start
getting its first task started and returned with the whole history, one that
backs off not running eagerly, a retry getting the task again only while it is
the first attempt and live, and an update-with-start not running eagerly.
For queries, a direct query and one held behind a workflow task.
For updates, an update accepted and completed on a speculative task, a rejected
one that leaves no trace in history, one the worker ignores (rejected as
unprocessed), a repeated update id, update-with-start, an update whose
request a restart lost, forgotten at open, and speculative tasks counting
their commits, rollbacks and timeouts under the existing runtime's metric
names. For refusals, a closing run refusing
updates and new signals, a repeated signal request writing one event, an invalid
command failing the task and aborting its updates, a task failed as too large
terminating the run, operator calls refused as `Unimplemented`, a versioned
poll and a start naming a version refused before anything commits, a sticky
reset answering a running run and a closed one, and a task completion on a
closed run finding no task. `tests/deployments.rs` holds a versioned poll in a
fast-path namespace to being refused before its version registers, and one in
another namespace to reaching the existing registry. A run's history size read by describe. A
run timeout waking a history long-poll, failing an accepted update and aborting
a sent one. A terminate failing a started speculative task before the
terminated event, waking a history long-poll, aborting a sent update and
leaving its activity unable to heartbeat; a cancel request written once,
repeats writing nothing before and after the worker's cancel command closes
the run. For activities, by-id tokens resolved in v1.31.0's order, an
activity no worker started completed by id, a
heartbeat on a stale token not found, a closed run refusing a heartbeat and a
new signal as closed while a repeated signal request still succeeds, and a
cancel refused until the workflow asks for it, then told to the worker by its
heartbeat and written as `ActivityTaskCanceled`. For work on other runs, a
signal and a cancel request reaching another workflow, a missing target failing
on the sender, a successor started by continue-as-new and one handed a retry
policy, a child started, run and reported to its parent, a child whose
workflow id is running failing to start, a closing parent terminating its
child, an abandoned child outliving its parent, a `TerminateIfRunning` child
refused, and a restart that redoes no post-close work that was done. For retry
policies and cron schedules, a failed run retried until its policy ends the
chain with its callbacks held to the end, a cron run continuing on its schedule
after its callbacks fire, a run timeout retried with its held update aborted as
continuing, an execution timeout ending the
chain, a retried child reporting only how its chain ends, and a cron child
waiting for its schedule; unit tests in `failure.rs` class a failure for the
retry decision. For Nexus, an unknown endpoint failing the
operation, a worker operation started and completed once, a cancel reaching the
worker and recorded, and an unanswered operation timing out; a unit test maps
an external endpoint's answers. For completion callbacks, a closed run's
callback delivered, a retryable failure tried again, a delivery a restart cut
off made by the next open, a `USE_EXISTING` start attaching to the running
run, and a start dropping the links its Nexus callbacks already carry. For
visibility:
- a run listed open, then closed with its close time and history length;
- an upserted search attribute and memo found by a query;
- a signal, which changes nothing visible, not written;
- a restart writing every run again;
- a failed apply retried at the next pass without holding up other runs.
