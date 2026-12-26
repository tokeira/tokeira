# Requirements Document: Admission That Follows Load

## Introduction

The engine refuses new workflows only when it cannot take more, and it never refuses work that is leaving it.

Tokeira takes no dynamic configuration, so it has no request rates or concurrency limits for an operator to
tune ([015-configuration](../../../docs/architecture/015-configuration.md),
[055-admission-control](../../../docs/architecture/055-admission-control.md)). It should refuse work only when
signals show it cannot take more. Today two fixed counts stand in for that, and neither follows load:

- The edge holds at most 10,000 task polls open at once. A poll that waits 250 ms for a place is refused with
  `DEADLINE_EXCEEDED`.
- A lane holds at most 1,024 commands waiting to start
  ([lane-run-concurrency](../lane-run-concurrency/requirements.md), Requirement 6).

Nothing refuses a new workflow when the engine is overloaded. Past the point where it runs out of CPU, new
starts keep arriving and every workflow gets slower. The poll limit, meanwhile, refused work the engine had
room for (see *Evidence*).

This spec makes three changes:

1. **New starts are the only work refused for load.** That means a `StartWorkflowExecution`,
   `SignalWithStartWorkflowExecution`, `ExecuteMultiOperation`, `StartActivityExecution` or
   `StartNexusOperationExecution` that is about to create a new run. Work for runs already admitted is never
   refused for load: polls, completions, heartbeats, signals, updates and queries.
2. **The limit on new starts follows load.** While the engine keeps up there is no limit. When a signal shows
   clear overload for five seconds in a row, and starts come fast enough to be its cause, the engine admits a
   little less than it was managing. It raises the limit only while the limit is turning starts away. Once a
   minute passes without a refusal, the limit goes away. A few milliseconds of delay are not overload: each
   latency signal has a lowest target, at least twice what was measured on an engine that kept up with 10 starts
   a second or more. One short stall is not overload either, on a node with room to catch up after it.
3. **Task polls lose their count.** A parked poll holds a stream and a waiter, not runtime state or a DSQL
   session, so a count of them says little about load. The only cap left is the operator's emergency cap, and
   a poll over it is refused at once.

It builds on these specs and changes them only where it says so:

- [grpc-edge-transport](../grpc-edge-transport/requirements.md): Requirements 3.5, 3.7 and 7.3 change to
  match Requirement 6 here.
- [configuration-foundation](../configuration-foundation/requirements.md): Requirement 1.6 gains
  `emergency.start_admission`, and `emergency.cap_poll_admission` takes the meaning Requirement 6 gives it.
- [lane-run-concurrency](../lane-run-concurrency/requirements.md): unchanged. Its lane budget and run share
  stay. Its *overloaded refusal* is the refusal used here. Its open decision is still open: which callers a lane
  refuses first as it nears its budget. Start admission acts before a start reaches a lane, so a refused start
  takes no room in one.
- [api-conformance-multi-operation](../api-conformance-multi-operation/requirements.md): unchanged. A refused
  start leg is reported the way that spec reports any failed start leg.
- [dsql-healthy-connections](../dsql-healthy-connections/design.md): a node's DSQL connections are one pool, and
  no class of work holds connections in reserve. An operation therefore waits for a connection only when every
  connection the node holds is in use, and that is what the wait signal here means. A start looks up its search
  attributes as class `read` there. How the classes take turns belongs to that spec, and nothing here depends on
  their shares.

**Behaviour authority:** Temporal server **v1.32.0**, for how a refusal looks on the wire. Every behaviour
cited here is the same at v1.31.0, with one exception: v1.31.0 does not serve `StartNexusOperationExecution`,
which v1.32.0 serves at `chasm/lib/nexusoperation/frontend.go:62 @ v1.32.0`. v1.32.0 is not the authority for
when to refuse. It bounds load with configured limits: request rates per namespace, concurrent long polls per
namespace and method (`frontend.namespaceCount`), and persistence rates. Tokeira configures none of them and
measures its own load instead. Below overload, no reply changes. When Tokeira does refuse, the refusal has the
shape v1.32.0 gives the matching condition.

**How this maps onto Tokeira.** v1.32.0 refuses in its frontend interceptors and in history. Tokeira refuses
a start in the runtime, at the point where the call is about to create a run. That point is after the
workflow-id policies have run and before anything is written, which is where refusals of Tokeira's own are
already answered (`NewRunRefusals`). One engine process decides from its own signals. There is no
cross-node exchange.

## Glossary

- **Engine**: one Tokeira server process, its edge and runtime together.
- **New-run start**: a `StartWorkflowExecution`, `SignalWithStartWorkflowExecution`, the start leg of an
  `ExecuteMultiOperation`, a `StartActivityExecution`, or a `StartNexusOperationExecution` once the Engine
  serves it, at the point where its id and conflict policies have decided it will create a new run, activity
  execution or Nexus operation execution. A call that returns, attaches to or signals an
  existing run is not a new-run start.
- **Tick**: one reading of the load signals. The engine takes one a second. When the CPU is busy a tick can come
  late, and then it covers all the time since the tick before it.
- **Window**: the latest three ticks.
- **Load signal**: a measurement inside the engine's own process that shows how far behind it is falling, and has a
  target. For example: how long a ready run waits for an activation slot, or how long a durable transition takes to
  commit.
- **Scheduling delay**: how long a task at the back of the runtime's queue waits for its turn. It is measured and
  reported beside the load signals, with a value like a latency signal's. It is not a load signal: it has no target
  and no part in any decision.
- **Activation slot**: permission to work on one run's commands. The lanes of a node share a fixed number of them
  ([lane-run-concurrency](../lane-run-concurrency/requirements.md)).
- **Ready run**: a run that has commands to work on and waits for an activation slot. A run whose commands are
  being worked on is not ready, however many more it has.
- **Latency signal**: a load signal measured as a duration. Its value is its p99 over the window.
- **Error-ratio signal**: a load signal measured as the share of an operation that failed over the window.
- **Baseline**: the lowest value a latency signal showed over the last ten minutes.
- **Minimum**: the lowest target a latency signal can have, constant in code. For example, a commit's p99 is
  never overload at or below 750 ms, however fast the store usually is.
- **Ceiling**: a fixed upper bound on a latency signal's target, constant in code.
- **Sample**: one measurement of a load signal: one duration of a latency signal, or one operation counted by
  an error-ratio signal. A latency signal's samples in a window are the durations that ended in it, and the time
  so far of everything it measures that is still in progress at the tick.
- **Target**: the value above which a load signal shows overload.
- **Overloaded tick**: a tick in which at least one load signal's value is above its target.
- **Healthy tick**: a tick that is not overloaded.
- **Overloaded engine**: what the engine is from the fifth overloaded tick in a row until its start limit is open
  and 60 ticks in a row have been healthy. The start limit can stay open throughout.
- **Start limit**: the most new-run starts a second the engine admits. It is either *open* (no limit) or *set*
  to a rate.
- **Length of a tick**: the time that really passed since the tick before it, and never less than one second.
- **Admitted rate**: the new-run starts admitted in the window, divided by the length of its ticks together.
- **Busiest tick**: the tick of the window with the most admitted starts a second, each tick's starts divided by its
  length.
- **Too few starts**: an admitted rate below 10 starts a second.
- **Cut**: setting the start limit from open, or lowering it.
- **Binding tick**: a tick in which the start limit refused at least one new-run start, or would have in
  shadow mode.
- **Overloaded refusal**: RESOURCE_EXHAUSTED with a `ResourceExhaustedFailure` detail, cause SYSTEM_OVERLOADED,
  scope SYSTEM ([lane-run-concurrency](../lane-run-concurrency/requirements.md), Requirement 6.9).
- **Concurrent-limit refusal**: RESOURCE_EXHAUSTED with a `ResourceExhaustedFailure` detail, cause
  CONCURRENT_LIMIT, scope NAMESPACE.
- **Task poll**: a `PollWorkflowTaskQueue`, `PollActivityTaskQueue` or `PollNexusTaskQueue` call.
- **Open task poll**: a task poll the edge has accepted and not yet answered.
- **Emergency poll cap**: `emergency.cap_poll_admission`, the most open task polls the edge holds when an
  operator has set it.
- **Admission mode**: `emergency.start_admission`: `on`, `shadow` or `off`.

## Target State

- In mode `on`, the default, the engine refuses new-run starts above the start limit and nothing else for
  load. In `shadow` it works out the limit and reports it but refuses nothing. In `off` it neither measures nor
  refuses.
- While the start limit is open, every new-run start is admitted. It stays open, at any rate of starts, as long
  as 99 in 100 of the commits and waits in each window stay within their targets. It also stays open
  on an overloaded engine with too few starts to be the cause, and through one short stall. How short depends on
  how busy the node is. With half its connections in use, a database that stops answering for 0.5 s costs no
  start. With 90% in use, the work that piled up keeps the node behind for seconds, and a limit can follow.
- A set limit is never below 10 starts a second. That holds for each server process, so five nodes admit at least 50
  between them.
- A start never waits for a place. A refused one has written nothing and gets the overloaded refusal. It has made
  its reads by then, and when every connection is in use those reads wait like any other. SDKs retry a refused
  start after a backoff: the Go SDK retries RESOURCE_EXHAUSTED, and the Rust SDK's client waits longer for it than
  for other errors (see *Evidence*).
- Every load signal is measured in process, and measures only what a client's start would share. A backlog of
  visibility writes or housekeeping refuses no start.
- An engine that is stuck reads as overloaded once two pieces of work of the same kind hang: two commits, two waits
  for a connection, or two waits for a slot. Work that has not ended counts with the time it has taken so far, so a
  signal does not fall silent when nothing finishes or the CPU is spent.
- The scheduling delay is reported and limits no start, because no number tells the delay of an engine that keeps up
  from that of one that is overloaded (see *Evidence*). The price: when a host program that embeds the engine blocks
  its threads, an operator sees it in the scheduling delay, and the engine goes on admitting every start.
- Every latency target is, in practice, a fixed number: its minimum. It is higher only where the lowest value of
  the last ten minutes was more than half the minimum, for example a commit p99 above 375 ms, and it never
  passes its ceiling. Every constant (window, ticks before a first limit, cut, cooldown, probe, reopen, burst,
  minimums, ceilings, fewest samples, fewest starts) is fixed in code, with its reason and the measurement behind
  it. No configuration sets a rate, a limit or a target.
- Task polls are never refused because of how many are open, unless the operator sets the emergency poll
  cap. No task poll waits for admission.
- Every decision is visible: each load signal's value and target, the limit, whether the engine is overloaded, the
  reason for each tick's decision, and the refused starts, as metrics, with a log line whenever the limit is
  set, cut or opened and whenever an overload without a limit begins or ends.
- The engine's own background work can ask whether the engine is overloaded, and gets the same answer whether
  or not a limit is set.
- `tokeira-kernel` and `tokeira-chasm` are unchanged. No dependency is added.
- **Out of scope:**
  - sharing the start limit fairly between namespaces;
  - a memory budget for parked polls and for closed runs held in memory;
  - delivery-broker and sticky tuning;
  - projection pace;
  - autoscaler signals;
  - lane-run-concurrency's open decision on which callers a lane refuses first.

  Each is a later decision under [055-admission-control](../../../docs/architecture/055-admission-control.md)
  and [065-runtime-auto-tune](../../../docs/architecture/065-runtime-auto-tune.md).

## Evidence From Current Code

Code inspected at `e87dbcbc`. Function names are the stable anchors.

| What | Where |
| --- | --- |
| The edge admits at most 10,000 task polls at once, workflow, activity and Nexus together. A poll that waits 250 ms for a place gets `EdgeError::LongPollAdmissionTimeout`, which maps to `DEADLINE_EXCEEDED`. | `LongPollConfig::default`, `LongPollGate::acquire` in [long_poll.rs](../../../crates/tokeira-edge/src/long_poll.rs); `From<EdgeError> for Status` in [grpc/errors.rs](../../../crates/tokeira-edge/src/grpc/errors.rs) |
| Only the three task polls take a place at the gate. | `poll_workflow_task_queue`, `poll_activity_task_queue_inner`, `poll_nexus_task_queue` in [workflow_service.rs](../../../crates/tokeira-edge/src/workflow_service.rs) |
| The engine builds the gate with its defaults. `emergency.cap_poll_admission` is read only for the startup warning. | `build_service_stack_with_storage` in [tokeira-engine](../../../crates/tokeira-engine/src/lib.rs); `EmergencyConfig`, `emergency_warnings` in [tokeira-config](../../../crates/tokeira-config/src/lib.rs) |
| Nothing refuses a new start for load. The only overload refusal is the lane budget's, which the edge maps to the overloaded refusal. | `LaneOverloaded` in [errors.rs](../../../crates/tokeira-runtime/src/errors.rs); `EdgeError::LaneOverloaded` in [grpc/errors.rs](../../../crates/tokeira-edge/src/grpc/errors.rs) |
| A refusal that applies only where a call is about to start a run already exists, for refusals of Tokeira's own. It is answered after the id policies and before any write. Today it carries only validation refusals, as INVALID_ARGUMENT. | `NewRunRefusals`, `NewRunRefused` in [runtime/mod.rs](../../../crates/tokeira-runtime/src/runtime/mod.rs); `start_workflow_refusing_new_run`, `signal_with_start_workflow_refusing_new_run` in [workflow_service.rs](../../../crates/tokeira-edge/src/workflow_service.rs) |
| A failed start leg of `ExecuteMultiOperation` is returned as `MultiOperationExecutionFailure`, with the start leg's own status and the update leg aborted. | `multi_operation_failure_to_status` in [grpc/translate.rs](../../../crates/tokeira-edge/src/grpc/translate.rs) |
| DSQL connection-permit waits are recorded as a histogram for the metrics exporter but not kept in process. | `record_dsql_class_permit_wait_duration` in [metrics.rs](../../../crates/tokeira-storage/src/metrics.rs) |
| Tokio's per-worker busy time is stable API in tokio 1.54 on 64-bit targets. The engine reads none of the runtime's own metrics. | `RuntimeMetrics::worker_total_busy_duration` (tokio 1.54.1, `src/runtime/metrics/runtime.rs`) |

**Start admission in the code.** Inspected at `1a0f0508`:

| What | Where |
| --- | --- |
| A latency signal's constants, its target, and the comparison of value with target. | `LatencySpec`, `LatencySignal::read`, `SignalReading::is_over_target` in [admission/signals.rs](../../../crates/tokeira-runtime/src/admission/signals.rs) |
| A p99 is the upper end of its histogram bucket, a whole number of microseconds. Buckets are up to 12.5% wide. | `LatencyHistogram::p99`, `bucket_upper_bound` in [latency.rs](../../../crates/tokeira-observability/src/latency.rs) |
| The rule that sets, cuts, raises and opens the limit. | `Rule::tick` in [admission/mod.rs](../../../crates/tokeira-runtime/src/admission/mod.rs) |
| The probe takes one sample, and starts the next 5 ms after it was due. The later it runs, the fewer samples it leaves: fewer than 100 in a window once it runs more than about 25 ms late each time. | `run_probe`, `probe_once` in [admission/tick.rs](../../../crates/tokeira-runtime/src/admission/tick.rs) |
| The probe waits with Tokio's `yield_now`. The worker sets such a task aside and runs it again after at most 61 more turns, however many tasks are ready. With 200 ready tasks of 1 ms on one worker it waited 60 ms. A task that wakes itself goes to the back of the queue, and waited 200 ms. | `probe_once`; in tokio 1.51.6, `src/task/yield_now.rs`, `Context::maintenance` and `park_internal` in `src/runtime/scheduler/multi_thread/worker.rs`, and `Handle::yield_now` in `handle.rs` beside it |
| The admitted rate is the window's starts divided by a fixed 3 s, however late its ticks came. With ticks 1.11 s apart, 0.9 times that rate is no lower than the limit, and the limit is not cut. | `admitted_rate`, `Rule::tick` |
| A signal with fewer than 100 samples in the window has no value, and counts as within its target. | `LatencySignal::read` |
| Waits for a connection go into one measurement, whatever the operation's class. A wait is recorded when the connection is granted; a caller that gives up records nothing. When each caller still waiting began is kept too, by class, and used only for a warning after 5 s. | `ClassAdmission::acquire`, `ClassAdmission::admitted`, `ClassPressure` in [dsql/connection.rs](../../../crates/tokeira-storage/src/dsql/connection.rs) |
| A start reads the workflow id's current run as class `read`, and commits as class `commit`. A standalone activity's start uses the same two. | `do_resolve_execution`, `do_find_latest_run` in [run_repository/load.rs](../../../crates/tokeira-storage/src/dsql/run_repository/load.rs); `do_commit_guarded` in [run_repository/commit.rs](../../../crates/tokeira-storage/src/dsql/run_repository/commit.rs); [chasm_node.rs](../../../crates/tokeira-storage/src/dsql/chasm_node.rs) |
| A start with custom search attributes first looks up each of them, one read for each, as class `projection`. | `admit` in [search_attribute_admission.rs](../../../crates/tokeira-edge/src/search_attribute_admission.rs); `resolve_attr` in [dsql_store.rs](../../../crates/tokeira-projection/src/dsql_store.rs) |
| A commit's time includes its wait for a connection. | `do_commit_guarded` |
| Only a commit of one run's transition is timed. These are not: a commit that closes a run and starts its successor, one that closes a run and reserves its successor for later, one that publishes a run written in parts, and one that creates or changes a standalone activity. | `record_commit_signal` in [run_repository/mod.rs](../../../crates/tokeira-storage/src/dsql/run_repository/mod.rs); `do_commit_transition_pair` in [run_repository/pair.rs](../../../crates/tokeira-storage/src/dsql/run_repository/pair.rs); `do_commit_successor_fallback` in [run_repository/successor.rs](../../../crates/tokeira-storage/src/dsql/run_repository/successor.rs); `do_publish_preparation` in [preparation/publish.rs](../../../crates/tokeira-storage/src/dsql/run_repository/preparation/publish.rs); `persist_new_execution`, `persist_dirty` in [chasm_node.rs](../../../crates/tokeira-storage/src/dsql/chasm_node.rs) |
| A node has as many activation slots as lanes or, if that is more, as connections its process may hold. The in-memory store has no such number, so its engine has one slot a lane, 32 by default. | `node_activation_bound` in [lane.rs](../../../crates/tokeira-runtime/src/lane.rs) |
| A run waits for a slot in its lane's ready order. How long is not measured. The lane's queue-wait histogram runs from a command's arrival, so it also holds the time a command waits behind its own run's earlier ones. | `dispatch`, `record_lane_queue_wait` in [lane.rs](../../../crates/tokeira-runtime/src/lane.rs); `RunQueues` in [lane/run_queues.rs](../../../crates/tokeira-runtime/src/lane/run_queues.rs) |
| A start resolves its workflow id, one or more reads, before it asks for its place. | `resolve_conflict`, then `admit_new_run`, in [runtime/lifecycle.rs](../../../crates/tokeira-runtime/src/runtime/lifecycle.rs) |
| A call asks for its place once and keeps it through a lost start race or a failed commit. | `admit_new_run` in [runtime/lifecycle.rs](../../../crates/tokeira-runtime/src/runtime/lifecycle.rs); `start_activity` in [chasm_activity.rs](../../../crates/tokeira-edge/src/chasm_activity.rs) |

**Behaviour in v1.32.0:**

- A start can be refused with RESOURCE_EXHAUSTED, cause SYSTEM_OVERLOADED, scope SYSTEM, when the history
  host's cache is full of executions in use (`ErrCacheFull`, `common/cache/lru.go @ v1.32.0`). Every start
  takes a cache entry for its workflow id's current execution in `lockCurrentWorkflowExecution`, through
  `GetOrCreateCurrentExecution` (`service/history/api/startworkflow/api.go:198-201, 235-251 @ v1.32.0`).
  `getMutableStateInfo` takes another only when the workflow id is already in use or the start repeats an
  earlier request.
- A long poll over its namespace's concurrent limit is refused at once, without waiting, with
  RESOURCE_EXHAUSTED, cause CONCURRENT_LIMIT, scope NAMESPACE (`ErrNamespaceCountLimitServerBusy`,
  `common/rpc/interceptor/concurrent_request_limit.go @ v1.32.0`). The limit counts each method separately
  per namespace (`ExecutionAPICountLimitOverride`, `service/frontend/configs/quotas.go @ v1.32.0`). It counts
  a poll after namespace validation and authorization and before the handler, so the poll's own checks,
  such as its deadline and task queue, come after it (`service/frontend/fx.go:294-306 @ v1.32.0`).
- A failed start leg of an Update-with-Start is returned as a multi-operation failure
  (`service/history/api/multioperation/api.go @ v1.32.0`).

**How clients treat RESOURCE_EXHAUSTED:**

- The Go SDK that v1.32.0 builds against (v1.44.0) retries it on every call, unless the message says the
  request was too large (`internal/common/retry/interceptor.go`).
- The Temporal Rust SDK client 1.3.0 retries it with a longer backoff than other retryable codes
  (`src/retry.rs`).

**Measured.** A load test drove an in-memory runtime prototype, behind this same edge, on 16 Graviton5 cores:

- **CPU was the first limit.** The engine held 12,000 workflows a second. At 13,000 all 16 runtime threads
  were busy 0.89 of the time, and none was busier than the others.
- **Past that point nothing refused work, so latency grew with time.** At 13,000 a second, median and p99
  latency were 1,025 and 2,598 ms over a 60-second step, and 3,586 and 6,117 ms over a 120-second one.
- **The store held.** From 2,400 to 13,000 a second, a durable step rose only from 16.0 to 22.5 ms.
- **The poll limit refused work the engine had room for.** At 14,000 a second, with 14,000 task polls open,
  the gate refused 22,097 workflow-task polls and 10,450 activity-task polls. The SDK backs off after an error,
  so workers' sticky polls went missing, and each workflow's next task waited out its sticky timeout. 100,000
  workflows piled up while the engine used 2.4 to 4.4 of its 16 cores. Below that point it still cost: at
  12,000 a second with 12,000 polls it refused 1,461, and a workflow took 581 / 1,695 ms. With 8,000 polls it
  refused none, and a workflow took 312 / 1,387 ms.

**What the signals read.** Each value is a p99 over the window unless it says otherwise. The waits for a
connection cover all five classes together. Work still in progress is in none of them. Each probe of the
scheduling delay counts once, however late it was, and waited behind at most 61 other tasks.

- **Few starts, in memory.** The functional corpus ran on a debug build.
  - The scheduling delays logged were between 2.0 and 10.2 ms (18 readings, median 2.6 ms). The engine was then
    admitting at most 4 starts a second.
  - Another run of its ScheduleV1 suite logged one of 90.1 ms, at fewer than 2 starts a second. No start was
    refused.
- **Healthy, on DSQL.** An engine with 16 cores completed every workflow it admitted, at 100 a second with 50
  connections and at 250 with thousands.
  - With 50 connections, the scheduling delay was at most 1.3 ms.
  - A commit took between 36.9 and 213.0 ms, and up to 360.4 ms in the engine's first seconds.
  - With thousands of connections, an operation waited under 1 ms for one. With 50, it waited between 32.8 and
    53.2 ms, and up to 131.1 ms in the first seconds. One run's readings, second by second, are kept in
    [start-admission-healthy-50-connections.csv](../../../crates/tokeira-runtime/tests/fixtures/start-admission-healthy-50-connections.csv).
- **Overloaded, on DSQL.** The same engine was offered 1,000 workflows a second and completed 197.
  - In the last minute half the commits took more than 0.9 s, and their p99 was 20.3 s. The mean over the whole
    step was 2.0 s. Of 375,031 commits, at most two failed.
  - All 9,000 connections were in use at once, and the p99 wait of a read for one was 0.51 s in the last minute.
  - With 50 connections instead, the wait was 2.36 s in the median tick, while commits took at most 122.9 ms.
    Each of the two signals shows an overload that the other can miss.
  - At 1,000 a second with 50 connections, `commit_time` had no value in 106 of 200 ticks. Fewer than 100
    commits had ended in the window, so the signal read as healthy.
  - With 50 connections, 250 a second was already too many, and so was 500: no workflow finished in time, and
    starts timed out. A commit took at most 262.1 ms and a wait at most 229.4 ms.
  - The rule in the code would refuse there. These runs were in mode `shadow`, and at 250 a second its limit stood at
    1 a second for the whole step of 203 seconds. It would have refused 34,860 of 35,000 starts. It would also have
    refused 13,319 of 14,000 at 100 a second, where every workflow finished.
  - The starts were not waiting for connections. The engine warns when a wait reaches 5 s, and it did so only at
    1,000 a second, with 22,514 reads waiting. At 250 and 500 it is likely, from the code, that they waited for
    activation slots: that build had 32 for its 50 connections, and nothing measured the wait.
- **The wait for an activation slot, in memory.** The offline test put loads on 32 and on 50 slots, with commits of
  60 and of 180 ms ([design](design.md), *The wait for an activation slot*).
  - At 50, 80 and 90% of what the slots can finish, it was at most 229.4 ms.
  - At 120% and more it grew by the second, and was at least 2.6 s from the tenth second on.
- **An in-memory engine out of CPU.** An optimised build had one or two cores to itself, and was offered 50 to 300% of
  what it finishes ([design](design.md), *What the in-memory run found*).
  - On one core the scheduling delay was 13.3 to 49.2 ms while the engine finished everything, and 22.5 to 106.5 ms
    at 150 and 200%. On two cores it was at most 4.6 and at most 18.4 ms.
  - The wait for a slot was at most 147.5 ms while the engine finished everything. At 150% it was at most 491.5 ms in
    90 seconds, below its target. At 200% it passed 524.3 ms after 13 seconds on one core and 25 on two, and at 300%
    within 10.
  - With the optimised build on two cores at 300%, the limit neither helped nor harmed: the engine stopped finishing
    workflows in mode `on` and in mode `shadow`.
- **An in-memory engine far beyond what it finishes.** On a debug build offered far more than it finishes, fewer
  workflows finished with the limit than without it, in three pairs of runs ([design](design.md), *What the in-memory
  run found*).
- **An overload on DSQL, with the rule and the signals of this spec.** One engine with 50 connections and 50 activation
  slots was offered 100 workflows a second, then 250, then 50, once with the limit and once without it
  ([design](design.md), *What the DSQL run found*). Work in progress counts in these values, and the wait for a
  connection is that of commits and reads alone.
  - At 100 a second every workflow finished. The wait for a slot was under 0.1 ms, and the wait for a connection at
    most 6.7 ms. A commit took at most 245.8 ms.
  - At 250 a second the wait for a slot passed its target after 5 seconds with the limit and after 7 without it. It
    reached 4.2 s with the limit and 10.5 s without it.
  - No other signal passed its target at 250. A commit took at most 90.1 ms and none failed. A commit or a read waited
    at most 294.9 ms for a connection with the limit, and 180.2 ms without it.
  - Of the 15,000 workflows begun in the last minute at 250 a second, 10,874 finished with the limit and 3,329 without
    it.
- **Not measured.** No run has recorded what this limit does for:
  - a fleet of several engines;
  - another mix of work than workflows with one activity each;
  - more than two and a half times a load the engine keeps up with, on DSQL.

## Contract Policy

### Calls

| Call | May be refused for load | Why |
| --- | --- | --- |
| `StartWorkflowExecution` | Only as a new-run start | It adds work. |
| `SignalWithStartWorkflowExecution` | Only as a new-run start | It adds work. A signal to a running workflow is that run's own traffic. |
| `ExecuteMultiOperation` | Only its start leg, as a new-run start | It adds work. An update to a running workflow is that run's own traffic. |
| `StartActivityExecution` | Only as a new-run start | It adds work. |
| `StartNexusOperationExecution` | Only as a new-run start, once the Engine serves it | It adds work. v1.32.0 serves it behind a per-namespace setting (`chasm/lib/nexusoperation/frontend.go @ v1.32.0`). |
| `PollWorkflowTaskQueue`, `PollActivityTaskQueue`, `PollNexusTaskQueue` | Never for load; only over the emergency poll cap | A poll takes work out. Refusing it leaves tasks unclaimed. |
| Task completions, failures and heartbeats, for workflow, activity and Nexus tasks | Never | A refused completion times its task out, and the work runs again. |
| `SignalWorkflowExecution`, `UpdateWorkflowExecution`, `QueryWorkflow`, `RequestCancelWorkflowExecution`, `TerminateWorkflowExecution` | Never | Traffic of runs already admitted. |
| `ResetWorkflowExecution`, `CreateSchedule`, `StartBatchOperation` | Never | Operator actions at low rates. The runs they start are the engine's own. |
| Every other WorkflowService and OperatorService call | Never | Reads and administration. |

### Configuration

| Key | Values | Default | Effect | If invalid |
| --- | --- | --- | --- | --- |
| `emergency.start_admission` | `on`, `shadow`, `off` | `on` | Requirement 5 | The config fails to load, naming the field and its allowed values. |
| `emergency.cap_poll_admission` | unset, or a whole number of at least 1 | unset | Requirement 6 | The config fails to load, naming the field. |

## Requirements

### Requirement 1: Only new runs are refused for load

**User Story:** As a worker or client of runs already started, I want my work never refused because the engine is
busy, so that admitted workflows keep moving while new ones wait.

#### Acceptance Criteria

1. THE Engine SHALL refuse a call for load only when the call is a new-run start.
2. THE Engine SHALL decide a new-run start's admission after the call's id and conflict policies have decided
   that it creates a new run, and before anything is written for it.
3. WHEN a `SignalWithStartWorkflowExecution` names a running workflow, THE Engine SHALL signal it without
   consulting the start limit.
4. WHEN a start's conflict policy returns or attaches to a running workflow, THE Engine SHALL answer it without
   consulting the start limit.
5. THE Engine SHALL NOT refuse for load any task poll, task completion, task failure, heartbeat, signal, update,
   query, cancellation, termination or read.
6. THE Engine SHALL NOT refuse for load a run it starts itself: a child workflow, a continued-as-new run, a
   retry, a cron run, a scheduled run, a reset, or a batch operation's work.

### Requirement 2: How a refused start looks

**User Story:** As an SDK user, I want a refused start to look as v1.32.0's do when the server cannot take more,
so that my SDK backs off and retries without code of mine.

#### Acceptance Criteria

1. WHEN the Engine refuses a `StartWorkflowExecution`, `SignalWithStartWorkflowExecution`,
   `StartActivityExecution` or `StartNexusOperationExecution` for load, THE Edge SHALL return the overloaded
   refusal (`ErrCacheFull`, `common/cache/lru.go @ v1.32.0`).
2. WHEN the Engine refuses the start leg of an `ExecuteMultiOperation` for load, THE Edge SHALL return a
   `MultiOperationExecutionFailure` whose start status is the overloaded refusal and whose update status is
   aborted (`service/history/api/multioperation/api.go @ v1.32.0`).
3. THE overloaded refusal of a new-run start SHALL carry the message
   `The server is at capacity; retry the start after a backoff.`
4. THE Engine SHALL NOT make a new-run start wait for a place under the start limit. The start's own reads come
   before that point, and can wait for a connection.
5. WHEN the Engine refuses a new-run start, THE Engine SHALL have written nothing for it.

### Requirement 3: Load signals

**User Story:** As an operator, I want the engine to judge overload from its own measurements, so that I never
tune a rate or a limit by hand.

#### Acceptance Criteria

1. THE Engine SHALL include among its load signals:
   - how long a ready run waits for an activation slot;
   - how long a durable transition takes to commit;
   - how long a commit or a read waits for a DSQL connection;
   - the share of durable commits that fail.
2. THE Engine SHALL read every load signal from measurements inside its own process, once a tick.
3. THE Engine SHALL take no configuration for any load signal, baseline, target, minimum, ceiling or limit.
4. THE Engine SHALL take a latency signal's value as its p99 over the window.
5. THE Engine SHALL take a latency signal's baseline as the lowest value it showed over the last ten minutes.
6. THE Engine SHALL set a latency signal's target to twice its baseline, but to no less than its minimum and no
   more than its ceiling. For example, a commit baseline of 36.9 ms gives a target of 750 ms, the minimum, and
   one of 500 ms gives 1 s.
7. THE Engine SHALL set an error-ratio signal's target to 1%.
8. IF a load signal has fewer than 100 samples in the window, THEN THE Engine SHALL take the second-longest time so
   far among what a latency signal has in progress as its value, and SHALL treat a signal with fewer than two pieces
   of work in progress, or an error-ratio signal, as within its target. For example, 40 commits that have all been
   under way for 10 s give a commit time of 10 s. One commit stuck on a dead connection gives none, and neither do
   four commits that ended in the window.
9. WHEN at least one load signal's value is above its target, THE Engine SHALL treat that tick as overloaded.
10. IF a latency signal's value equals its target, or its measurement cannot tell the two apart, THEN THE Engine
    SHALL treat that signal as within its target.
11. WHEN a commit or a read gives up its wait for a connection, THE Engine SHALL count the time it waited as a
    sample. For example, a read whose caller leaves after 8 s counts as a wait of 8 s.
12. THE Engine SHALL NOT count in any load signal how long an operation of another class waits for a connection.
    A client's start looks up its search attributes and its workflow id as reads, and then commits, so it never
    stands in their lines. For example, visibility writes that wait 5 s each, while commits and reads get
    connections at once, set no limit.
13. WHILE a commit or a wait that a latency signal measures, or a late wake-up of the scheduling-delay probe, is
    still in progress at a tick, THE Engine SHALL count the time it has taken so far as a sample of that tick's
    window.
14. WHEN the runtime wakes the scheduling-delay probe late, THE Engine SHALL count one sample for each 5 ms, whole
    or begun, from when the probe was due until it ran, each as long as the time left from there. For example, a
    probe that runs 22 ms late counts as 22, 17, 12, 7 and 2 ms. A probe that runs on time counts once, as zero.
15. THE Engine SHALL count a ready run's wait for an activation slot from when the run became ready. For example,
    a workflow with 500 signals queued, on a node with free slots, shows no wait, because the signals wait for
    each other and not for a slot.
16. THE Engine SHALL measure the scheduling delay and the wait for an activation slot whatever its store.
17. THE Engine SHALL time each of these commits once: one run's transition, a closing run together with its
    successor or with a reservation for it, the publication of a run written in parts, and the creation or change
    of a standalone activity.
18. THE scheduling-delay probe SHALL wait behind every task that was ready on its worker before it. For example,
    behind 200 ready tasks that each run for 1 ms on one worker, it reads at least 200 ms.
19. THE Engine SHALL measure how long a task at the back of the runtime's queue waits for its turn, the scheduling
    delay, once a tick, and SHALL take its value the way criteria 4 and 8 take a latency signal's.
20. THE Engine SHALL set no target for the scheduling delay, and SHALL NOT let it decide whether a tick is
    overloaded, what the start limit is, or whether the engine is overloaded. For example, an engine whose host
    program blocks all its worker threads for 200 ms at a time reports a scheduling delay of about 200 ms, admits
    every start, and is not overloaded by it.

### Requirement 4: The start limit

**User Story:** As an operator, I want the engine to admit about as many new workflows as it can finish, so that
an overload costs some clients a retry instead of costing every workflow its latency.

#### Acceptance Criteria

1. WHILE the start limit is open, THE Engine SHALL admit every new-run start.
2. WHEN a tick is at least the fifth overloaded tick in a row, while the start limit is open and the admitted rate
   is at least 10 starts a second, THE Engine SHALL set the start limit to 0.9 times the rate of the window's
   busiest tick, or to 10 starts a second if that is more. For example, if the last three ticks took a second each
   and admitted 0, 0 and 300 starts, the limit is 270 a second. If the last one took 1.5 s, its rate is 200 and the
   limit is 180.
3. WHEN a tick is overloaded while the start limit is set and the last cut was at least 6 seconds earlier, THE
   Engine SHALL cut the start limit to 0.9 times the admitted rate, if that is lower than the limit. For example, a
   limit of 100 that let in 450 starts over three ticks of 1.5 s is cut to 90, because 450 starts in 4.5 s are 100
   a second.
4. WHILE the last cut was less than 6 seconds earlier, THE Engine SHALL NOT cut the start limit.
5. THE Engine SHALL NOT cut a set start limit to less than half of its value before the cut.
6. WHEN a tick is healthy and binding, THE Engine SHALL raise the start limit by the larger of one start a
   second and a step that grows evenly from 0.5% of the limit at the last cut to 5% of the limit 30 seconds
   after it.
7. WHILE a tick is not binding, THE Engine SHALL NOT raise the start limit.
8. WHEN 60 seconds pass in which every tick was healthy and none was binding, THE Engine SHALL open the start
   limit.
9. THE Engine SHALL keep a set start limit at no less than 10 new-run starts a second.
10. WHILE the start limit is set, THE Engine SHALL admit new-run starts at no more than the limit, with bursts
    of up to a tenth of a second's worth, or of 10 starts if that is more.
11. WHEN a tick is overloaded while the start limit is open and there are too few starts, THE Engine SHALL keep
    the start limit open. For example, a test engine that starts four runs a second refuses none of them, however
    long its commits take.
12. THE Engine SHALL set or cut the start limit only in an overloaded tick.
13. WHEN an admitted call loses a start race or its commit fails, and the call then decides again to create a run,
    THE Engine SHALL let it use the place it holds.
14. WHEN an admitted call ends without creating a run, THE Engine SHALL still count it as admitted. A client's
    retry is a new call and asks for a place of its own.
15. WHILE fewer than five ticks in a row have been overloaded, THE Engine SHALL NOT set an open start limit. For
    example, a database that stops answering for 0.5 s and then recovers causes no refusal on a node that had half
    its connections in use.

### Requirement 5: Admission modes

**User Story:** As an operator in an incident, I want to switch start admission to report-only or off, so that I
can see or remove its effect without a rebuild.

#### Acceptance Criteria

1. THE Emergency_Config SHALL include `start_admission`, one of `on`, `shadow` or `off`, with default `on`.
2. WHERE `start_admission` is `on`, THE Engine SHALL refuse new-run starts above the start limit.
3. WHERE `start_admission` is `shadow`, THE Engine SHALL work out and report the start limit as in mode `on`.
4. WHERE `start_admission` is `shadow`, THE Engine SHALL NOT refuse any new-run start for load.
5. WHERE `start_admission` is `off`, THE Engine SHALL NOT read load signals.
6. WHERE `start_admission` is `off`, THE Engine SHALL NOT refuse any new-run start for load.
7. THE Engine SHALL read `start_admission` only at startup.

### Requirement 6: Task polls

**User Story:** As a worker, I want my polls answered rather than refused, so that tasks the engine has ready are
claimed and admitted workflows finish.

#### Acceptance Criteria

1. WHILE the emergency poll cap is unset, THE Edge SHALL NOT refuse a task poll because of the number of task
   polls already open.
2. THE Edge SHALL NOT make a task poll wait for admission.
3. WHERE the emergency poll cap is set, IF a task poll would take the open task polls past the cap, THEN THE
   Edge SHALL refuse it at once with the concurrent-limit refusal
   (`ErrNamespaceCountLimitServerBusy`, `common/rpc/interceptor/concurrent_request_limit.go @ v1.32.0`),
   straight after authorization and before the poll's own checks. For example, a poll with no deadline, or
   with no task queue, gets the concurrent-limit refusal while the cap is full, and a refused poll records
   no heartbeat or poller and claims no task.
4. WHERE the emergency poll cap is set, THE Edge SHALL count workflow, activity and Nexus task polls in every
   namespace together.
5. WHEN an open task poll ends, by a task, an empty response, an error or the caller's disconnect, THE Edge
   SHALL release its place under the cap.
6. IF `emergency.cap_poll_admission` is 0, THEN THE Config_Loader SHALL refuse the configuration, naming the
   field.

### Requirement 7: What an operator sees

**User Story:** As an operator, I want every admission decision and its reason in my metrics and logs, so that
the engine is automatic without being mysterious.

#### Acceptance Criteria

1. WHILE `start_admission` is `on` or `shadow`, THE Engine SHALL export the value of each load signal and of the
   scheduling delay as a gauge labelled by signal, every tick.
2. WHILE `start_admission` is `on` or `shadow`, THE Engine SHALL export each load signal's target as a gauge
   labelled by signal, every tick. The scheduling delay has no target to export.
3. WHILE `start_admission` is `on` or `shadow`, THE Engine SHALL export the start limit as a gauge whose value
   is 0 while the limit is open.
4. WHILE `start_admission` is `on` or `shadow`, THE Engine SHALL count each tick's decision by reason: `open`,
   `confirm`, `few_starts`, `set`, `cut`, `hold`, `raise` or `reopen`. `confirm` is an overloaded tick that left
   the limit open because fewer than five in a row had been overloaded. `few_starts` is one that left it open
   because there were too few starts.
5. WHEN the Engine refuses a new-run start for load, THE Engine SHALL count it, labelled by call.
6. WHERE `start_admission` is `shadow`, THE Engine SHALL count each new-run start it would have refused,
   labelled by call.
7. WHEN the Engine sets, cuts or opens the start limit, THE Engine SHALL log one line naming the new limit and
   each load signal above its target, with its value and target.
8. WHILE `start_admission` is `on` or `shadow`, THE Engine SHALL export whether it is overloaded as a gauge, 1 or
   0, every tick.
9. WHEN the Engine becomes overloaded and its start limit stays open, THE Engine SHALL log one line naming the
   admitted rate and each load signal above its target, with its value and target.
10. WHEN the Engine stops being overloaded in a tick that opened no limit, THE Engine SHALL log one line saying
    so.
11. THE Engine SHALL report how long operations of every class wait for a connection, labelled by class, waits
    given up included, so that an operator can see a backlog that no load signal counts.

### Requirement 8: Decisions are reproducible

**User Story:** As a maintainer, I want the start limit's rule testable without a server, so that every property
above is checked on recorded signals and a fake clock.

#### Acceptance Criteria

1. THE start-limit decision SHALL depend only on the limit's own state, the tick's signal values, the tick's
   admitted and refused counts, and the time.

### Requirement 9: Background work can read the overload

**User Story:** As a maintainer of background work, I want one answer to "is this engine overloaded?", so that
batches slow down on the same evidence that limits starts, even when no client is starting anything.

#### Acceptance Criteria

1. WHEN five ticks in a row have been overloaded, THE Engine SHALL be an overloaded engine from the fifth on,
   whatever the admitted rate.
2. WHILE the start limit is set, THE Engine SHALL be an overloaded engine.
3. WHEN the start limit is open and 60 ticks in a row have been healthy, THE Engine SHALL stop being an overloaded
   engine.
4. THE Engine SHALL let its own background work read whether it is overloaded without waiting.
5. WHERE `start_admission` is `shadow`, THE Engine SHALL decide whether it is overloaded as in mode `on`.
6. WHERE `start_admission` is `off`, THE Engine SHALL NOT be an overloaded engine.
7. IF the task that reads the load signals ends while the Engine runs, THEN THE Engine SHALL open the start limit
   and stop being an overloaded engine.

What each kind of background work does while the engine is overloaded belongs to that work's own spec.
