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
2. **The limit on new starts follows load.** While the engine is healthy there is no limit. When a signal shows
   it is overloaded, it admits a little less than it was managing. It raises the limit only while the limit is
   turning starts away. Once a minute passes without a refusal, the limit goes away.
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
  refuses first as it nears its budget. Start admission acts before a start reaches a lane, so under load a
  lane's room goes to work for runs already admitted.
- [api-conformance-multi-operation](../api-conformance-multi-operation/requirements.md): unchanged. A refused
  start leg is reported the way that spec reports any failed start leg.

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
- **Tick**: one second. The engine reads its load signals once a tick.
- **Window**: the latest three ticks.
- **Load signal**: a measurement inside the engine's own process that shows how far behind it is falling. For
  example: how late the runtime's tasks start after they are woken, or how long a durable transition takes to
  commit.
- **Latency signal**: a load signal measured as a duration. Its value is its p99 over the window.
- **Error-ratio signal**: a load signal measured as the share of an operation that failed over the window.
- **Baseline**: the lowest value a latency signal showed over the last ten minutes.
- **Ceiling**: a fixed upper bound on a latency signal's target, constant in code.
- **Resolution**: the shortest duration a latency signal tells apart, constant in code.
- **Sample**: one measurement of a load signal: one duration of a latency signal, or one operation counted by
  an error-ratio signal.
- **Target**: the value above which a load signal shows overload.
- **Overloaded tick**: a tick in which at least one load signal's value is above its target.
- **Healthy tick**: a tick that is not overloaded.
- **Start limit**: the most new-run starts a second the engine admits. It is either *open* (no limit) or *set*
  to a rate.
- **Admitted rate**: new-run starts admitted a second, averaged over the window.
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
- While the start limit is open, every new-run start is admitted. A healthy engine keeps it open.
- A refused start is refused at once, writes nothing, and gets the overloaded refusal. SDKs retry it after a
  backoff: the Go SDK retries RESOURCE_EXHAUSTED, and the Rust SDK's client waits longer for it than for other
  errors (see *Evidence*).
- Every load signal is measured in process, every target is learned from that signal's own history, and
  every constant (window, cut, cooldown, probe, reopen, burst, ceilings, resolutions, fewest samples) is fixed
  in code. No configuration sets a rate, a limit or a target.
- Task polls are never refused because of how many are open, unless the operator sets the emergency poll
  cap. No task poll waits for admission.
- Every decision is visible: each signal's value and target, the limit, the reason for each tick's decision,
  and the refused starts, as metrics, with a log line whenever the limit is set, cut or opened.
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
4. THE Engine SHALL refuse a new-run start without waiting.
5. WHEN the Engine refuses a new-run start, THE Engine SHALL have written nothing for it.

### Requirement 3: Load signals

**User Story:** As an operator, I want the engine to judge overload from its own measurements, so that I never
tune a rate or a limit by hand.

#### Acceptance Criteria

1. THE Engine SHALL include among its load signals:
   - how late the runtime's tasks start after they are woken;
   - how long a durable transition takes to commit;
   - how long a DSQL operation waits for a connection permit;
   - the share of durable commits that fail.
2. THE Engine SHALL read every load signal from measurements inside its own process, once a tick.
3. THE Engine SHALL take no configuration for any load signal, baseline, target, ceiling, resolution or limit.
4. THE Engine SHALL take a latency signal's value as its p99 over the window.
5. THE Engine SHALL take a latency signal's baseline as the lowest value it showed over the last ten minutes.
6. THE Engine SHALL set a latency signal's target to twice its baseline, or to its ceiling if that is lower.
7. THE Engine SHALL set an error-ratio signal's target to 1%.
8. IF a load signal has fewer than 100 samples in the window, THEN THE Engine SHALL treat that signal as
   within its target.
9. WHEN at least one load signal's value is above its target, THE Engine SHALL treat that tick as overloaded.
10. THE Engine SHALL count a latency signal's sample shorter than its resolution as the resolution.

### Requirement 4: The start limit

**User Story:** As an operator, I want the engine to admit about as many new workflows as it can finish, so that
an overload costs some clients a retry instead of costing every workflow its latency.

#### Acceptance Criteria

1. WHILE the start limit is open, THE Engine SHALL admit every new-run start.
2. WHEN a tick is overloaded while the start limit is open, THE Engine SHALL set the start limit to 0.9 times the
   admitted rate.
3. WHEN a tick is overloaded while the start limit is set and the last cut was at least 6 seconds earlier, THE
   Engine SHALL cut the start limit to 0.9 times the admitted rate.
4. WHILE the last cut was less than 6 seconds earlier, THE Engine SHALL NOT cut the start limit.
5. THE Engine SHALL NOT cut a set start limit to less than half of its value before the cut.
6. WHEN a tick is healthy and binding, THE Engine SHALL raise the start limit by the larger of one start a
   second and a step that grows evenly from 0.5% of the limit at the last cut to 5% of the limit 30 seconds
   after it.
7. WHILE a tick is not binding, THE Engine SHALL NOT raise the start limit.
8. WHEN 60 seconds pass in which every tick was healthy and none was binding, THE Engine SHALL open the start
   limit.
9. THE Engine SHALL keep a set start limit at no less than one new-run start a second.
10. WHILE the start limit is set, THE Engine SHALL admit new-run starts at no more than the limit, with bursts
    of up to a tenth of a second's worth.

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

1. WHILE `start_admission` is `on` or `shadow`, THE Engine SHALL export each load signal's value as a gauge
   labelled by signal, every tick.
2. WHILE `start_admission` is `on` or `shadow`, THE Engine SHALL export each load signal's target as a gauge
   labelled by signal, every tick.
3. WHILE `start_admission` is `on` or `shadow`, THE Engine SHALL export the start limit as a gauge whose value
   is 0 while the limit is open.
4. WHILE `start_admission` is `on` or `shadow`, THE Engine SHALL count each tick's decision by reason: `open`,
   `set`, `cut`, `hold`, `raise` or `reopen`.
5. WHEN the Engine refuses a new-run start for load, THE Engine SHALL count it, labelled by call.
6. WHERE `start_admission` is `shadow`, THE Engine SHALL count each new-run start it would have refused,
   labelled by call.
7. WHEN the Engine sets, cuts or opens the start limit, THE Engine SHALL log one line naming the new limit and
   each load signal above its target, with its value and target.

### Requirement 8: Decisions are reproducible

**User Story:** As a maintainer, I want the start limit's rule testable without a server, so that every property
above is checked on recorded signals and a fake clock.

#### Acceptance Criteria

1. THE start-limit decision SHALL depend only on the limit's own state, the tick's signal values, the tick's
   admitted and refused counts, and the time.
