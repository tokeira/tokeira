# Requirements Document

Feature: Fast path for short-lived workflows

## Introduction

Many workflows live for less than a second: they start, run an activity or two and finish. Tokeira's normal engine
stores such a workflow as carefully as one that runs for a year. Every step is its own set of transactions on DSQL, and
background scanners look for work all day, whether there is any or not.

The fast path is a second way to run workflows, for namespaces whose workflows are short-lived. It keeps running
workflows in memory and makes every change durable by appending it to a shared log on DSQL. One append carries the
changes of many workflows. It has three aims, and every decision below is judged by them:

1. **Speed.** A short workflow takes less time and less CPU than on the normal engine.
2. **Durable and correct.** Nothing is answered before it is durable, and every call the fast path serves gets the
   answer Temporal v1.32.0 gives. A call it doesn't serve is refused clearly.
3. **Almost free when idle.** A fast-path namespace with nothing to do sends no statement to DSQL.

The fast path doesn't replace the normal engine. An operator opts a namespace in when registering it. Every other
namespace runs on the normal engine as before, and a server without a fast-path namespace pays nothing for this feature.

A working prototype exists, with measurements against DSQL. This feature makes it a supported part of Tokeira. Four
things are missing for that:

- **Finished workflows never leave memory, and the log is never shortened.** Memory and the log grow with every
  workflow, and a restart reads the whole log before it answers.
- **Some work ends badly instead of being refused.** A command that the fast path doesn't serve leaves its workflow
  hanging, and an append that DSQL keeps refusing is retried for ever while its callers wait.
- **Some settings are ignored without a word.** Task priority, task-queue rate limits and the limits on a run's growth
  have no effect.
- **Signal-with-start and deletion are missing.** Deleting a namespace never ends, and a finished workflow is never
  deleted when its retention ends.

Scope:

- the opt-in, the calls a fast-path namespace serves and refuses, and what a refusal looks like;
- the log, the store of runs that have left the log, the memory of a running server, and its start;
- the limits, the overload behaviour, the metrics and the proof that these hold on DSQL.

Out of scope:

- more than one server on one store. The fast path runs in a process that runs alone (Requirement 1.7);
- the normal engine's own background scanners. A fast-path namespace adds no idle cost, but the server around it still
  has its own. The sibling spec `quiet-scanners` covers that;
- the calls marked *Refused* in the Contract Policy.

The authority for API behaviour is Temporal server v1.32.0 (AGENTS.md §8). The kernel and `tokeira-chasm` don't change
(AGENTS.md §2).

## Glossary

- **Normal engine**: Tokeira's existing runtime and its tables.
- **Fast-path namespace**: a namespace whose workflows run on the fast path. It is marked when it is registered.
- **Run**: one execution of a workflow.
- **Change**: everything one transition does to a run: its new history events, its new state and its outgoing work.
- **Log**: the ordered record of changes, stored in DSQL as numbered segments. The fast path has four. Every run of a
  workflow ID uses the same one.
- **Append**: one transaction that adds a batch of changes to a log.
- **Durable**: committed in DSQL.
- **Tail**: the part of a log that is still needed to rebuild memory after a restart.
- **Stored run**: a run's whole state and history as of one of its changes, kept outside the log. A small run takes one
  row, a large one several. Reading it back gives the run as it was after that change.
- **To store a run**: to write its stored run.
- **To trim**: to delete the oldest segments of a log once nothing needs them.
- **Owed work**: what a finished run still has to do for others: report to its parent, deliver its completion callbacks,
  apply its parent-close policy, or write its visibility record.
- **Owner**: the process that may append to the logs.
- **Claim**: the server's lease on the store as a process that runs alone. The normal engine takes and renews it.
- **To take over the logs**: to append an entry to each log that names the new owner, after which the previous owner can
  append to none of them.

## Target State

A namespace registered with `tokeira.fast_path=true` in its data runs its workflows on the fast path. Each call either
gets v1.32.0's answer or a clear refusal. No setting is ignored silently.

A run lives in memory while it has something to do. Its changes are durable in the log before anyone hears of them. Once
it has finished and owes nothing, its stored run is written and the run leaves memory. The log is trimmed behind it.
Memory, the log's tail and the time a start takes all have fixed bounds, however many workflows the server has ever run.

In plain words, this is what stops answering, and for how long:

| Event | What stops answering | For how long | Grows with data |
|---|---|---|---|
| Registering the first fast-path namespace | Nothing. The new namespace answers once its logs are open. | Under a second | No |
| Storing finished runs and trimming | Nothing | - | - |
| Restart, or an upgrade to a new release | Fast-path namespaces | The time the process is down, then at most 5 seconds. Only while DSQL refuses the rows of a run can it take longer, by the time to read that run's whole state from the log. | No |
| Crash of the server | The whole service | Until the dead process's claim on the store lapses: about 6 minutes today, 6 seconds with [durable-deadlines-immediate-serving](../durable-deadlines-immediate-serving/requirements.md). Then at most 5 seconds for the fast path, with the exception that a restart has. | No |
| DSQL not answering | Changes to fast-path runs at once. Answers from memory when the claim runs out, because the server can't tell an outage from having been replaced: after at most a minute today, 6 seconds with the spec named above. | As long as the outage. The changes of a log can take up to a minute more, if an append that can't get smaller is on a connection that is gone. | No |
| A stored run that can't be read | Calls for that workflow | Until it is repaired | No |

A long-running workflow in a fast-path namespace is allowed and correct. After a restart it is loaded when a call names
it, or in the background with the earliest due first, so a timer that fell due meanwhile can fire late. The server
answers throughout.

But a fast-path namespace is meant for short-lived workflows only. Workflows that are expected to live long belong in a
normal namespace. Nothing on the fast path is tuned for them.

## Evidence From Current Code

The prototype is the crate `spikes/tokeira-fastpath` on branch `agent/claude/fast-path-spike`. Its README holds the
measurements. All paths without a tag are in that crate unless they start with `crates/`.

What it proves:

- **One append per batch and no read while running.** A one-activity workflow makes 7 changes and 6.3 KB of log. The log
  costs 0.31 DPU a workflow and its visibility record 0.12. The normal engine takes 1.1 to 1.3 DPU, its idle work not
  counted.
- **Speed.** With visibility on and everything on DSQL, a one-activity workflow takes 1.9 to 2.4 ms of CPU on one
  Graviton3 core, at 100 to 400 workflows a second. The normal engine takes 7.9 ms at 75 a second and doesn't hold 100.
  On 16 Graviton5 cores with four logs and visibility off, the fast path takes about 1.0 ms. These are figures of the
  prototype and of the engine of that time.
- **Idle.** With the normal engine's storage in memory, an idle hour with a connected worker sent no statement.
- **Crash safety, in part.** Kills at four points of an append, and a second process taking the log over, lost no
  workflow and left none wrong on DSQL. Some activities ran a second attempt, as v1.32.0 allows. Those tests ran on one
  log, with simple workflows and an older record format.

What is missing:

- **Memory and the log grow for ever.** `DurableNodeStore::open` (`store.rs`) replays every record ever written into
  memory before it serves. A finished run keeps about 6 KB of memory.
- **A refused command hangs the workflow.** A completion with a command that isn't served is answered `UNIMPLEMENTED`
  (`backend.rs`, `route.rs`), nothing is recorded, and the task times out and comes back for ever.
- **An append that can't succeed is retried for ever.** `append_resolved` (`writer.rs`) tries again every 50 ms after
  any error and logs a warning each time. It never gives up, and every caller of that log waits. A change over 8 MiB is
  refused before it reaches the log (`DurableNodeStore::submit`), but its caller gets an internal error.
- **Settings without effect.** Matching is first in, first out, whatever a task's priority. A rate limit set with
  `UpdateTaskQueueConfig` is stored and described but not applied. The growth limits of
  [run-growth-limits](../run-growth-limits/bugfix.md) aren't checked. A failing destination of callbacks is called again
  at each backoff, without a circuit breaker.
- **A chain's next run starts after the close has committed**, so its start is dated later than v1.32.0's.
- **A large run may not fit in an append.** Each change carries the run's whole state, so 4 MiB of new history with 8
  MiB of state, which v1.32.0 allows, needs 12 MiB. DSQL takes 10 MiB in a transaction. Even the change that terminates
  such a run might not fit.
- **A replaced server can go on answering from memory.** Only appends are fenced (`writer.rs`). When the server loses
  its claim, the gate that closes is the one before its database connections, which an answer from memory never passes.
- **A task token names its run by a hash only.** The router asks memory whether the fast path has that run (`route.rs`).
  A run that isn't loaded yet would be looked for on the normal engine, and the worker's result would be lost.
- **Deleting a namespace never ends**, because its runs can't be deleted.
- **Namespace data is already stored.** `StoredNamespace::data` (`crates/tokeira-storage/src/namespace.rs`) keeps the
  caller's keys, `UpdateNamespace` merges into them (`crates/tokeira-edge/src/workflow_service.rs`), and
  `DescribeNamespace` returns them. The mark needs no new API and no new tool.

What DSQL charges, from `EXPLAIN (ANALYZE, VERBOSE)`:

| Statement | DPU |
|---|---|
| Insert, for each KiB | 0.05 |
| Insert, the least for one row or one index entry | 0.00625 |
| Any transaction that writes, at least | 0.05 |
| Insert one stored run of 2 KiB and a small row that names the last run of its workflow ID | 0.11 |
| Delete one full segment of 900 KiB, which cost 45 to insert | 3.4 |
| Look up a key that doesn't exist | 0.001 |
| Read a stored run of 2 KiB | 0.026 |

The target behaviour, from Temporal v1.32.0:

- **A completion with a bad command fails its workflow task.** The task fails with a cause, the worker is answered
  `INVALID_ARGUMENT`, and on a later attempt only the answer is sent
  (`service/history/api/respondworkflowtaskcompleted/api.go:487-515,776-779 @ v1.32.0`).
- **There is a cause for a feature that is off.** `WORKFLOW_TASK_FAILED_CAUSE_FEATURE_DISABLED` is for a task
  "requesting a feature that's disabled on the server (either system wide or - typically - for the workflow's
  namespace)" (`proto/upstream/temporal/api/enums/v1/failed_cause.proto`).
- **Signal-with-start** signals a running workflow, and otherwise starts one with the signal in its first write
  (`service/history/api/signalwithstartworkflow/signal_with_start_workflow.go:33-130 @ v1.32.0`).
- **A start compares its workflow ID with the last run, running or finished**: its request ID, its status and the reuse
  policy (`service/history/api/startworkflow/api.go:338-375,433-500 @ v1.32.0`).
- **A change over the transaction size limit** is answered with an error that names both sizes, and terminates the run
  when it was a workflow task's completion (`service/history/api/respondworkflowtaskcompleted/api.go:681-711 @
  v1.32.0`).
- **A finished run is deleted** when its namespace's retention has passed since it closed, plus a random delay
  (`service/history/workflow/task_generator.go:339-355 @ v1.32.0`).
- **Priority orders a task queue by default, fairness doesn't.** `matching.useNewMatcher` is on and
  `matching.enableFairness` is off (`common/dynamicconfig/constants.go:1570-1581 @ v1.32.0`).
- **Deleting a running workflow terminates it first**, with the reason `Delete workflow execution`, and then deletes it
  (`service/history/api/deleteworkflow/api.go:42-92 @ v1.32.0`).

## Contract Policy

### Namespace data

| Element | Target policy | Error if invalid | Effect |
|---|---|---|---|
| `data["tokeira.fast_path"]` on `RegisterNamespace` | `true` makes a fast-path namespace. Absent means the normal engine. | Any other value: `INVALID_ARGUMENT` | Stored with the namespace, before its first run |
| The same key on `UpdateNamespace` | Accepted only with the value the namespace already has | A new or different value: `INVALID_ARGUMENT`, and nothing of the update is stored | None |
| `DescribeNamespace`, `ListNamespaces` | Return the key as stored | - | None |

### Calls in a fast-path namespace

*Served* means v1.32.0's answer. *Refused* means `UNIMPLEMENTED` before anything is written.

| Call | Target policy |
|---|---|
| `StartWorkflowExecution` | Served, eager start included. Refused with a versioning override, or to terminate a running workflow for its ID. |
| `SignalWithStartWorkflowExecution` | Served, with the same two exceptions |
| `ExecuteMultiOperation` | Served, with the same two exceptions |
| `SignalWorkflowExecution`, `RequestCancelWorkflowExecution`, `TerminateWorkflowExecution` | Served |
| `QueryWorkflow`, `UpdateWorkflowExecution`, `PollWorkflowExecutionUpdate` | Served |
| `DescribeWorkflowExecution`, `GetWorkflowExecutionHistory`, `GetWorkflowExecutionHistoryReverse` | Served, for running and finished runs |
| `ListWorkflowExecutions`, `CountWorkflowExecutions` and the other visibility reads | Served |
| `DeleteWorkflowExecution`, `DeleteNamespace` | Served |
| `PollWorkflowTaskQueue`, `PollActivityTaskQueue` and every answer to their tasks, by token or by ID | Served. Refused for a versioned worker. |
| `ResetStickyTaskQueue`, `DescribeTaskQueue`, `UpdateTaskQueueConfig` | Served |
| `StartBatchOperation` | Served for the operations served above. Any other operation is refused as a whole. |
| `StopBatchOperation`, `DescribeBatchOperation`, `ListBatchOperations` | Served |
| `RecordWorkerHeartbeat`, `ShutdownWorker`, `ListWorkers`, `CountWorkers`, `DescribeWorker` | Served, as in any namespace |
| `ListTaskQueuePartitions`, `GetSearchAttributes`, `GetClusterInfo`, `GetSystemInfo` | Served, as in any namespace |
| Standalone activities, Nexus endpoints and Nexus tasks | Served by the normal engine, as in any namespace |
| Calls that v1.32.0 refuses by default: workflow rules, worker configuration, time skipping, the older versioning calls | The same refusal as in any namespace |
| `ResetWorkflowExecution` | Refused |
| `UpdateWorkflowExecutionOptions`, `PauseWorkflowExecution`, `UnpauseWorkflowExecution` | Refused |
| `UpdateActivityOptions`, `PauseActivity`, `UnpauseActivity`, `ResetActivity` on a workflow's activity | Refused |
| `CreateSchedule`, `UpdateSchedule`, `PatchSchedule` | Refused, so the namespace never has a schedule. The other schedule calls find none. |
| Worker Deployment calls that create or change something | Refused, so the namespace never has a deployment. The others find none. |

### Commands in a workflow task completion

| Command | Target policy |
|---|---|
| Activities, timers, markers, search attributes, memo, updates | Served |
| Complete, fail, cancel, continue as new | Served |
| Child workflows, signal or cancel another workflow in the namespace, Nexus operations | Served |
| A child that names a versioning override, or would terminate a running workflow for its ID | Refused |
| An operation on the system's own Nexus endpoint | Refused |

## Requirements

### Requirement 1: A namespace opts in when it is registered

**User Story:** As an operator, I want to choose the fast path for a namespace when I register it, so that every
workflow in it runs the same way and nothing changes for my other namespaces.

#### Acceptance Criteria

1. WHEN `RegisterNamespace` carries the key `tokeira.fast_path` with the value `true` in its data, THE edge SHALL
   register a fast-path namespace.
2. IF the key has any other value, THEN THE edge SHALL answer `INVALID_ARGUMENT` naming the key and its one accepted
   value, and SHALL register nothing.
3. IF `UpdateNamespace` carries the key with a value the namespace doesn't already have, THEN THE edge SHALL answer
   `INVALID_ARGUMENT` saying that the choice is made at registration, and SHALL store nothing of the update.
4. THE mark SHALL be stored in the namespace's own record, in the write that registers it.
5. WHEN the first fast-path namespace of a store is registered, THE server SHALL open the logs without a restart, and
   every other namespace SHALL keep answering.
6. WHILE a store has no fast-path namespace, THE server SHALL open no log, SHALL start no task and SHALL send no
   statement for the fast path.
7. WHERE a server runs with a controller, THE edge SHALL refuse to register a fast-path namespace, and SHALL refuse
   every call for one that the store already has, with `FAILED_PRECONDITION` saying that the fast path needs a server
   that runs alone. Every other namespace SHALL keep answering.
8. WHERE the server keeps its store in memory, THE fast path SHALL keep its logs and stored runs there too, and SHALL
   otherwise behave the same.
9. THE runs of a namespace SHALL all be on the path its mark names. No run SHALL ever move between the two.
10. IF a namespace got the key from a release without the fast path, THEN it SHALL stay on the normal engine, where its
    runs are, and THE server SHALL say so in its log output.

### Requirement 2: Every call is served or clearly refused

**User Story:** As a workflow developer, I want to be told at once when I use something the fast path doesn't have, so
that I never debug a setting that silently did nothing.

#### Acceptance Criteria

1. WHEN a call that the Contract Policy marks *Served* arrives for a fast-path namespace, THE fast path SHALL give the
   answer, the history and the visibility record that v1.32.0 gives.
2. WHEN a call that the Contract Policy marks *Refused* arrives, THE edge SHALL answer `UNIMPLEMENTED` before anything
   is written, naming the feature, the namespace and that the namespace is on the fast path.
3. IF a served call carries a field that the fast path can't honour, THEN THE edge SHALL refuse the call as in criterion
   2. It SHALL NOT ignore the field.
4. WHEN a versioned worker polls a fast-path namespace, THE edge SHALL refuse the poll before it waits.

### Requirement 3: A refused command fails its workflow task

**User Story:** As a workflow developer, I want a command that the fast path doesn't have to show up as a failed
workflow task with a reason, so that my workflow doesn't hang.

#### Acceptance Criteria

1. IF a completion carries a refused command, THEN THE fast path SHALL fail the workflow task with the cause
   `WORKFLOW_TASK_FAILED_CAUSE_FEATURE_DISABLED` and a message naming the command, its feature and the fast path.
2. THE failed task SHALL be recorded and retried, and the worker SHALL be answered `INVALID_ARGUMENT` with the same
   message, as v1.32.0 does for a command with bad attributes.
3. WHEN a completion is refused, THE fast path SHALL apply none of its commands.
4. WHEN a later completion of the same task carries no refused command, THE workflow SHALL go on.

### Requirement 4: Signal-with-start

**User Story:** As a workflow developer, I want signal-with-start, so that I can send a signal without knowing whether
the workflow is already running.

#### Acceptance Criteria

1. WHEN the workflow is running and the call doesn't ask to replace it or to fail, THE fast path SHALL signal it and
   answer with its run ID and `started` false.
2. WHEN the workflow isn't running and its reuse policy allows a new run, THE fast path SHALL start one with the signal
   in the same change, so that a crash can't part the two.
3. WHEN the reuse or conflict policy forbids both, THE fast path SHALL answer with v1.32.0's error and write nothing.
4. WHEN a call repeats the request ID of a signal that the running workflow already took, THE fast path SHALL answer as
   for the first and write nothing. Once that workflow has finished, the reuse policy alone SHALL decide, as in v1.32.0.
5. THE start limit of Requirement 13 SHALL count a call only when it needs a new run.

### Requirement 5: A run's growth is limited, and no change is too big for the log

**User Story:** As an operator, I want one huge workflow to fail by itself, with v1.32.0's error, so that it can't harm
the others.

#### Acceptance Criteria

1. THE fast path SHALL apply the growth limits of [run-growth-limits](../run-growth-limits/bugfix.md): history size,
   event count, state size and the size of one change's history, with the same errors and the same terminations.
2. THE logs SHALL take every change that those limits allow, and every change that closes a run. A change too large for
   one append SHALL span several, and SHALL count only once its last part is durable.
3. WHEN a crash or a new owner cuts off such a change, THE fast path SHALL discard its parts, as if the change had never
   been made.
4. WHILE appends to a log keep failing, whatever the reason, THE fast path SHALL try again with pauses that grow to at
   most 5 seconds, SHALL report the error in its log output and in a metric, and SHALL answer new changes `UNAVAILABLE`
   once the failure has lasted 5 seconds.
5. IF DSQL refuses an append because of what it holds, THEN THE fast path SHALL append its changes one by one, refuse
   only the one that DSQL won't take, and go on with the others.
6. WHEN an append succeeds again, THE fast path SHALL go on without a restart.
7. WHILE the fast path can't append, THE normal engine's namespaces SHALL keep answering.

### Requirement 6: Nothing is answered before it is durable

**User Story:** As a workflow developer, I want the fast path to be as safe as the normal engine, so that I choose it
for its speed and give up nothing.

#### Acceptance Criteria

1. THE fast path SHALL NOT answer a call, hand out a task, call another service or write a visibility record before the
   change it rests on is durable. The one exception is a speculative workflow task, which v1.32.0 also keeps only in
   memory.
2. THE fast path SHALL apply a log's changes to memory in the order the log holds them, and only once they are durable.
3. WHEN a server restarts, THE fast path SHALL rebuild each run exactly as it was after its last durable change, by the
   same code that applied the change the first time.
4. IF the outcome of an append is unknown, THEN THE fast path SHALL read the log to learn it before it answers or
   appends again.
5. WHEN a run continues as new, retries or runs again on its cron schedule, THE close and the start of the next run
   SHALL become durable together, and the next run SHALL be dated as v1.32.0 dates it.
6. WHEN a crash cuts off owed work or work on another run, THE fast path SHALL finish it after the restart, and
   repeating it SHALL change nothing.

### Requirement 7: One owner

**User Story:** As an operator, I want a second server on the same store to be harmless, so that a slow shutdown or a
mistake never damages workflows.

#### Acceptance Criteria

1. WHEN a server starts on a store with a fast-path namespace, THE server SHALL take over every log before it reads the
   log, so that the previous owner can begin no append and no trim meanwhile. It SHALL serve only once it has read each
   log up to a claim of its own, with nothing missing before it.
2. WHEN another process has taken over a log, THE previous owner's next append to it SHALL fail, and that process SHALL
   stop serving the fast path on every log and say why.
3. THE same rule SHALL protect stored runs and trimming: a process that no longer owns the logs SHALL NOT change a
   stored run or delete a segment.
4. THE fast path SHALL answer from memory only while the server's last confirmed claim lasts, measured on the server's
   own clock from when it asked for the renewal, less a safety margin. This SHALL need no statement of its own.
5. WHEN a server stops, THE fast path SHALL stop answering before the server gives up its claim.

### Requirement 8: Finished runs leave memory and still answer

**User Story:** As an operator, I want the server's memory to depend on what is running now, not on everything that ever
ran, so that a small machine can serve for months.

#### Acceptance Criteria

1. WHEN a run has finished and owes nothing, THE fast path SHALL be able to drop it from memory once its stored run is
   durable.
2. THE memory that finished runs take SHALL have a fixed bound, whatever their number.
3. WHEN a call names a finished run that isn't in memory, THE fast path SHALL read its stored run and give the same
   answer as if it had stayed in memory.
4. WHEN a start or a signal-with-start names a workflow ID, THE fast path SHALL decide by the last run of that ID,
   whether it is in memory or stored: its status, its request IDs and its place in the chain. What it decided by SHALL
   still be true when the new run becomes durable.
5. THE fast path SHALL read the store at most once to decide such a call, and only when the workflow ID isn't in memory.
   It MAY read the last run as well while that run isn't loaded after a restart, or if the run took very many request
   IDs, or if it has taken calls of other runs that may come again. Calls that wait at the same time SHALL share a read.
   No other call or task of a run in memory SHALL read the store.
6. WHILE a finished run still owes work, THE fast path SHALL keep that work durable and SHALL carry it out as in
   Requirement 6.6.
7. WHILE a workflow runs, THE fast path SHALL keep it in memory once it is loaded. Requirement 13 bounds their number.

### Requirement 9: The log stays short

**User Story:** As an operator, I want the log to be trimmed by itself, so that storage and restarts don't grow with
every workflow.

#### Acceptance Criteria

1. WHEN a log's tail grows past its bound, THE fast path SHALL store the runs that the oldest segments still hold and
   then trim those segments.
2. THE fast path SHALL trim a segment only when every run with a change in it has a durable stored run at least as new
   as that change. What a run still owes SHALL stay recorded durably, so that a visibility store that fails never stops
   the trimming.
3. FOR any workload and any points of trimming, a start from the stored runs and the tail SHALL give the same state as a
   start from the whole log would.
4. WHEN a crash interrupts storing or trimming at any point, THE next start SHALL lose nothing and SHALL finish the work
   later.
5. WHEN a running workflow outlives the tail, THE fast path SHALL store it too, at most once for each time the log's
   tail is replaced.
6. THE growth of the tail, a deletion and the end of a run's retention SHALL be the only triggers. Otherwise a quiet
   fast path SHALL store and trim nothing.
7. WHILE runs are stored and segments trimmed, THE fast path SHALL keep serving, and SHALL spread the work so that, at
   up to 1,000 workflows a second, the mean wait of a change grows by at most 5 ms.
8. IF storing or trimming keeps failing, THEN THE fast path SHALL report it, SHALL keep serving, and SHALL refuse new
   starts under Requirement 13 before the tail reaches twice its bound.

### Requirement 10: A start takes a fixed time

**User Story:** As an operator, I want a restart to take seconds whatever the store holds, so that a restart is never an
outage.

#### Acceptance Criteria

1. WHEN a server has taken over the logs, THE fast path SHALL serve within 5 seconds, however many runs the store holds,
   also when each tail has reached twice its bound. The bound SHALL limit both the bytes and the segments of a tail.
   WHILE DSQL refuses the rows of a run, that run's whole state is in the log, and a start MAY take longer by the time
   that it takes to read it.
2. Before it serves, THE fast path SHALL read only the tails, and what a run in a tail needs from its stored run. It
   SHALL NOT list the running workflows first, because their number grows with use.
3. WHEN a call, a task's result or a due timer needs a running workflow that isn't loaded yet, THE fast path SHALL load
   that run at once. It SHALL NOT answer that the run or its task doesn't exist.
4. After it serves, THE fast path SHALL load the other running workflows in the background, those due earliest first, a
   bounded number at a time.
5. WHEN deadlines fell due while the server was down, THE fast path SHALL fire them with the effect they would have had
   on time, side by side, so that many of them share an append.
6. IF a stored run can't be read, THEN THE fast path SHALL set that run aside, report it, answer calls for it with an
   error that names it, and serve every other run.

### Requirement 11: An idle fast path costs nothing

**User Story:** As an operator, I want to leave a fast-path namespace with no work for days at no cost, so that I can
have one ready for whenever it is needed.

#### Acceptance Criteria

1. WHILE no call arrives but polls and worker heartbeats, and no deadline falls due, THE fast path SHALL send no
   statement to DSQL.
2. WHILE workers wait for tasks of a fast-path namespace, THEIR polls SHALL be answered from memory, and no statement
   SHALL be sent to look for work for them.
3. WHILE a running workflow waits for a timer, THE fast path SHALL send no statement for it until the timer falls due.
4. WHEN runs are due for deletion on an otherwise idle server, THE fast path SHALL delete them and trim the log past
   them in batches, with at least 50 minutes between two.
5. THE fast path SHALL have no task that runs on a fixed interval over its stored data.

### Requirement 12: Task queues keep their order and their limits

**User Story:** As a workflow developer, I want priorities and rate limits to work as they do elsewhere, so that moving
a namespace doesn't change which task runs first.

#### Acceptance Criteria

1. WHEN several tasks wait on one task queue, THE fast path SHALL hand them out by priority, and within one priority in
   the order they were added, as v1.32.0 does by default.
2. WHEN a task queue has a rate limit from `UpdateTaskQueueConfig`, THE fast path SHALL hand out its activity tasks
   within it, and it SHALL take precedence over the worker's own limit. A limit of zero SHALL hand out none.
3. `DescribeTaskQueue` SHALL report the backlog, the rates and the limits that the fast path applies.
4. WHEN the destination of Nexus calls or completion callbacks keeps failing, THE fast path SHALL pause calls to it by
   the rule the normal engine uses.

### Requirement 13: Overload refuses new starts only

**User Story:** As an operator, I want an overloaded server to finish what it has begun, so that load slows new work and
never breaks running work.

#### Acceptance Criteria

1. THE start limit of [load-driven-admission](../load-driven-admission/requirements.md) SHALL apply to a client's new
   runs on the fast path as on the normal engine, with the same error.
2. WHEN the memory for running workflows, or a log's tail, passes its bound, THE fast path SHALL refuse new starts with
   that same error until it is back within it. Running workflows that a restart hasn't loaded yet SHALL count from the
   first moment. Each log SHALL keep their number and size for that, whatever has been trimmed.
3. WHILE new starts are refused, THE fast path SHALL keep serving signals, updates, queries, polls, completions, child
   workflows and the next runs of chains.
4. THE bounds SHALL be fixed or follow from the machine's memory. There SHALL be no setting for a rate of requests.
5. THE fast path SHALL take its connections from the server's one pool, which stays as large and as healthy as on every
   server. It SHALL bound how many its visibility writer uses at once, so that appends don't wait behind it.

### Requirement 14: Finished workflows are deleted on time and on request

**User Story:** As an operator, I want finished workflows to go when their retention ends, and to delete a workflow or a
whole namespace when I ask, so that storage stays bounded and deleted data is really gone.

#### Acceptance Criteria

1. WHEN `DeleteWorkflowExecution` names a finished run, THE fast path SHALL delete its stored run and its visibility
   record.
2. WHEN it names a running one, THE fast path SHALL terminate it as v1.32.0 does and then delete it.
3. WHEN a delete has been answered, THE run SHALL stay deleted after a crash, although the log can still hold its
   changes until it is trimmed.
4. WHEN `DeleteNamespace` is called, THE fast path SHALL delete every run of the namespace, a bounded number at a time
   while it serves the others, and the deletion SHALL end.
5. WHEN a crash interrupts a namespace's deletion, THE next start SHALL go on with it.
6. WHEN the namespace's retention has passed since a run closed, THE fast path SHALL delete its stored run and its
   visibility record, no earlier than that and, while the server runs, at most an hour later. This SHALL also hold for a
   run that so far exists only in the log. v1.32.0 adds a random delay of up to 30 minutes.
7. THE fast path SHALL find the runs to delete by time, without reading any other.
8. WHEN a run is deleted, on request or at the end of its retention, NOTHING of it SHALL be left in the store an hour
   later, while the server runs: not its changes in the log, its callbacks, nor any part of a large run. What the store
   keeps to answer the next start of its workflow ID SHALL go too, unless a newer run has replaced it.
9. WHILE visibility records can't be written, a deletion MAY take longer than criteria 6 and 8 allow. THE fast path
   SHALL catch up once they can be written again.

### Requirement 15: A new release reads what the old one wrote

**User Story:** As an operator, I want to upgrade by starting the new release, so that a fast-path namespace needs no
step of its own.

#### Acceptance Criteria

1. THE tables SHALL be added by numbered migrations, as additions that the running release ignores
   ([online-upgrades](../online-upgrades/requirements.md)).
2. WHEN a new release takes over the logs, THE fast path SHALL read the tails and the stored runs that the previous
   release wrote.
3. THE stored form of a change and of a stored run SHALL carry its version. Each log SHALL also keep, whatever has been
   trimmed, the newest version that its store holds and the number of logs.
4. IF a release doesn't know that version, or uses another number of logs, THEN THE fast path SHALL NOT serve, SHALL say
   what it found and which release can read it, and SHALL change nothing. Every other namespace SHALL keep answering.

### Requirement 16: Operators can see what it does

**User Story:** As an operator, I want to see that the fast path is healthy, so that I notice trouble before my users
do.

#### Acceptance Criteria

1. THE fast path SHALL export, for each log, the size of its tail, the time an append takes, the changes and bytes of
   each append, and its failures.
2. THE fast path SHALL export its running workflows, the memory it uses against its bounds, the runs it stored and
   dropped, and how long the last start took.
3. THE counters of started and finished workflows that the normal engine exports SHALL count fast-path runs too, with
   the same labels.
4. WHEN the fast path stops serving, THE server SHALL say in its log output what happened, why, and what to do.

### Requirement 17: The claims are tested on DSQL, at small cost

**User Story:** As an operator, I want these promises tested on the real database, so that I can rely on them.

#### Acceptance Criteria

1. THE crash tests SHALL run on DSQL with four logs, and SHALL stop the process at every point of an append, of storing
   runs and of trimming. Each SHALL cover simple workflows, children, chains, signals, Nexus operations, callbacks and
   visibility, and SHALL find no lost, doubled or changed run.
2. A test on DSQL SHALL run two processes on one store and show that the first can change nothing after the second has
   taken over.
3. A test SHALL leave a server with a fast-path namespace, a waiting worker and a running workflow with a distant timer
   idle for ten minutes, and SHALL count no statement from the fast path.
4. A one-activity workflow with small payloads SHALL cost at most 0.8 DPU in all when its deletion shares a pass with
   others, and at most 1.5 DPU when a pass finds it alone, at a low rate where each change is an append of its own: its
   changes, its visibility record, its stored run, the trimming and its deletion. The test SHALL add up what DSQL
   reports for each statement.
5. A one-activity workflow SHALL take at most half the CPU that it takes on the normal engine, and its median latency
   SHALL be no higher, measured in one run on one machine, with visibility on, at a rate that both hold.
6. Storing runs and trimming SHALL add at most 15% to the CPU a workflow takes, measured on one machine with the log in
   memory. The run of criterion 5 SHALL report the same share on DSQL.
7. A start with a store of 1,000,000 finished runs and 10,000 running ones SHALL serve within 5 seconds, measured with
   the store in memory, and the number of rows it reads before it serves SHALL be the same as with an empty store and an
   equal tail. One start on DSQL SHALL be measured with a tail at its bound, filled by a few large appends.
8. Temporal's own functional tests SHALL run with every namespace on the fast path. Each failure SHALL come from a
   refusal in the Contract Policy or a difference that Tokeira states for every namespace.
9. THE tests on DSQL SHALL use a few hundred workflows at a low rate. No test of this feature SHALL need a high rate on
   DSQL.
