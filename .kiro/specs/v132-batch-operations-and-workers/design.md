# Design Document: v132 Batch Operations and Workers

## Overview

Every change in this spec sits on a request path that already exists: the batch
translation and engine in `tokeira-edge`, the process-local batch store and heartbeat
store in `tokeira-runtime`, and the task broker's backlog statistics. The design adds
one boolean to the heartbeat observation, one pure sliding-window counter to the broker,
and replaces one Deferred_Stub. It touches no kernel code, no stored format and no
configuration.

## Architecture departures

The batch engine calls the edge in process. Queue dispatch and batch admission use
Tokeira's load signals. These choices affect the following answers and timings.

- **Dispatch limits.** Temporal caps each partition at 1,000 dispatches per second
  by default, even without a caller limit. A match held back by that cap contributes
  to `rate_limiting_active` (`common/dynamicconfig/constants.go:37-41`,
  `service/matching/ratelimit_manager.go:140-167` and
  `service/matching/physical_task_queue_manager.go:550-555,695-701 @ v1.32.0`).
  Tokeira honors queue, worker and fairness limits. It has no partition ceiling
  because it uses load signals for system protection and adopts no dynamic
  configuration rate limits. Crossing that rate alone leaves the flag false.
- **Concurrent batches.** Temporal checks the open batch count against
  `frontend.MaxConcurrentBatchOperationPerNamespace`, one by default
  (`common/dynamicconfig/constants.go:1120-1124` and
  `service/frontend/workflow_handler.go:5774-5791 @ v1.32.0`). A second start
  at that limit gets `RESOURCE_EXHAUSTED` with cause `CONCURRENT_LIMIT` and scope
  `NAMESPACE`. Tokeira can admit both starts because it uses available capacity
  to decide when to refuse work, as specified in
  [load-driven admission](../load-driven-admission/requirements.md).
- **Attempt deadlines.** Temporal bounds the client context at 30 seconds
  (`service/worker/batcher/activities.go:45,568-573,634-635,681-688 @ v1.32.0`).
  Tokeira stops retries at the deadline and waits for an in-flight edge call
  to finish. The caller needs the result of the fenced transition to distinguish
  a committed effect from a refusal before deciding to retry the item.
- **Retry delays.** Temporal uses the Go SDK for terminate and cancel
  (`service/worker/batcher/activities.go:681-688 @ v1.32.0`). The SDK varies the
  delay by up to 20% in either direction (`internal/common/retry/interceptor.go:32,92,122-128`
  in Go SDK v1.44.0 and `util/backoffutils/backoff.go:16-18` in
  go-grpc-middleware v2.3.3).
  Tokeira processes one item at a time in each batch and paces each attempt.
  It uses the base delays for these in-process calls so the same sequence of
  refusals and clock readings yields the same retry schedule.

| Concern | `1.32.0` mechanism | Tokeira mechanism | Effect on the caller |
|---|---|---|---|
| Running a batch | A system workflow on `temporal-sys-per-ns-tq`; its type, reason, query and executions recorded in the memo; progress in activity heartbeats (`service/frontend/workflow_handler.go:5800-5927 @ v1.32.0`) | An edge task over the process-local `BatchOperationStore` entry (`crates/tokeira-runtime/src/batch.rs:181-198`); each item is a fenced transition on its target run | Describe and list read the same facts from the entry that `1.32.0` reads from the memo. History stays the authority for every target run (`AGENTS.md` §3): the batch entry is progress bookkeeping, and each item's effect commits through `commit_transition` on that run. |
| Batch type | Persisted as a snake-case string and mapped back on read, with dual spellings for older servers (`workflow_handler.go:5972-6006, 7035-7068`) | The runtime's own `BatchOperationType` enum, mapped at the edge | The store is never persisted, so no older spelling can exist. |
| Listing batches | A visibility query on `TemporalNamespaceDivision = 'TemporalBatcher'` | Iteration over the store, newest first | The page-size rule is the frontend's, applied before either source is read. |
| Item retries | In-place loop with the batch rate limiter waited on each attempt (`service/worker/batcher/activities.go:886-930 @ v1.32.0`) | In-place loop inside `run_batch_operation_inner`, with the existing per-second pacing slept on each attempt | The call may be retried within an item attempt. The deadline and delay rules above apply. |
| Worker registry | One matching partition per namespace (`client/matching/client_gen.go:139,256,450,470 @ v1.32.0`) | The existing queue owner for the namespace's registry partition | Every node reads the selected node's volatile store. |
| Task-queue statistics | One task tracker per physical partition queue, merged across partitions (`physical_task_queue_manager.go:677-703`; `common/taskqueue/stats.go`) | One tracker per broker queue key; Tokeira has no partitions | Summing per-partition counts over one window gives the queue total, which is what one tracker counts. |
| Partition names | `tqid.PartitionFromProto` parses `/_sys/<base>/<n>` into a partition | Parsed only to apply the root-partition refusal | Tokeira has one queue per name; only the refusal is observable. |

The three binding constraints:

- **History is authority (`AGENTS.md` §3).** No batch, registry or statistics fact is
  read by correctness code. Batch item effects are ordinary fenced transitions.
- **The kernel stays pure (`AGENTS.md` §2).** No kernel file changes.
- **Storage (`crates/tokeira-storage/AGENTS.md`).** No migration, table or stored type
  changes. `tokeira_types::WorkerHeartbeat` derives `Serialize` but is never persisted.

## Architecture

```mermaid
flowchart LR
    SDK[SDK / corpus] --> EDGE
    subgraph EDGE["tokeira-edge"]
        B1["R1 batch type → *_WORKFLOW"]
        B2["R2 selector + start validation texts"]
        B3["R3 describe echo"]
        B4["R4 list page size"]
        B5["R5 item retry loop (batch_engine)"]
        W6["R6 system-worker classification at ingest"]
        W7["R7 CountWorkers handler"]
        W8["R8 evaluate-time unknown-field rule"]
        T11["R11 stats → proto (rates, flag)"]
        T12["R12 root-partition refusal"]
        T14["R14 worker-commands poll refusal"]
    end
    EDGE --> RT
    subgraph RT["tokeira-runtime (volatile)"]
        S1["BatchOperationStore entry (unchanged shape)"]
        S2["HeartbeatStore + system_worker flag"]
        S3["Broker: TaskEventWindow per queue key"]
    end
```

## Components and Interfaces

### Batch operations (Requirements 1–5)

**Type mapping.** `batch_operation_type_to_proto`
(`crates/tokeira-edge/src/translate/batch.rs:424-441`) maps the six workflow variants to
the Workflow_Batch_Type values and keeps `UnpauseActivity` and `UpdateActivityOptions`.
The `#[allow(deprecated)]` and the comment that names this spec go away with the legacy
values.

**Start translation.** `start_batch_request_to_edge`
(`translate/batch.rs:65-100`) gains `target_executions`. Validation runs as one ordered
function that mirrors `service/worker/batcher/workflow.go:178-332 @ v1.32.0`, returning
`BatchTranslateError::InvalidArgument` whose `Display` is the bare `1.32.0` text. The
`"invalid batch operation request: "` prefix and `MissingField` texts are dropped from the
batch path, since every batch refusal is now one of the `1.32.0` texts. The Go type name in
the target-type text comes from a fixed table keyed on the operation oneof, for example
`TerminationOperation` → `*workflowservice.StartBatchOperationRequest_TerminationOperation`.
The visibility-query check is syntax only, as `1.32.0`'s `sqlparser.Parse` over
`select * from dummy where <query>` is (`common/sqlquery/query.go:14 @ v1.32.0`): it
must not resolve search attributes, so a query naming an unknown attribute is admitted
here. It reports the parser's error after `invalid visibility query: `.

Both execution selectors land in the existing
`executions: Option<Vec<WorkflowExecutionRef>>`. A `target_executions` entry maps
`business_id` → `workflow_id` and a non-empty `run_id` → `Some(run_id)`. No new field is
needed: every workflow target is `EXECUTION_TYPE_WORKFLOW` after criterion 2.5, so the
echo can be rebuilt from the refs.

**Describe echo.** `describe_batch_response_to_proto`
(`translate/batch.rs:391-412`) reads `visibility_query` and `executions` from the
snapshot (`BatchOperationSnapshot` gains the two fields, copied from the entry in
`snapshot_from_entry`, `crates/tokeira-runtime/src/batch.rs:340-355`) and renders each
ref as `Execution { type: WORKFLOW, business_id, run_id }`.

**List paging.** `list_batch_request_to_edge` (`translate/batch.rs:380-389`) maps
`page_size <= 0 || page_size > FRONTEND_VISIBILITY_MAX_PAGE_SIZE` to
`FRONTEND_VISIBILITY_MAX_PAGE_SIZE`. That constant moves from private to `pub(crate)`.

**Item retry.** `run_batch_operation_inner` (`crates/tokeira-edge/src/batch_engine.rs:51-92`)
wraps `apply_operation` in a loop:

```text
attempts = 1
loop:
    sleep(pacing)                        # every attempt is paced
    result = apply_operation(...)
    match classify(result, params):
        Complete            -> complete += 1; break     # Ok or NotFound
        Retry if attempts <= ITEM_RETRY_LIMIT && !cancelled -> attempts += 1
        _                   -> failure += 1; break
```

`classify` is a pure function of `(EdgeResult<()>, &BatchOperationParams)`:
`Ok(())` and `EdgeError::NotFound` are complete (`NamespaceNotFound` is not, as
`common.IsNotFoundError` matches only `*serviceerror.NotFound`, `common/util.go:404-407
@ v1.32.0`); an update-options error whose message contains `is not present in task
queue`, and a reset by type that finds no workflow task, are non-retryable; everything
else retries.

Every attempt for one item reuses one request ID. The signal path passes the batch
start's edge request ID (`batch_request_context` in
`crates/tokeira-edge/src/workflow_service.rs`), which is unique to the job and stable
across attempts. The reset path derives its ID from the job ID, `reset`, the workflow ID
and the run ID (`deterministic_request_id` in `batch_engine.rs`), as the batcher does
(`service/worker/batcher/activities.go:605-615, 740-744 @ v1.32.0`), so every attempt
computes the same ID. Either way a retried signal or reset is deduplicated and a second
job's is not. The loop never mints an ID per attempt.
`ITEM_RETRY_LIMIT = 50` carries a comment citing `service/worker/batcher/workflow.go:24,
339-342 @ v1.32.0`, and explains that a public start never overrides it, so it is a
ground-truth constant, not configuration.

**Retry inside an attempt.** `1.32.0` makes each attempt through a client that retries
the call itself, so one attempt can outlast a short refusal. Tokeira calls the edge in
process, with no client in between, so `apply_operation` is wrapped in one small
function, `call_with_client_retry(op, deadline, call)`, that applies the following base delays.

- **Attempt bound.** `ITEM_ATTEMPT_TIMEOUT = 30 s`, citing `defaultTaskTimeout`
  (`service/worker/batcher/activities.go:45, 564-575, 634 @ v1.32.0`). The pacing wait
  runs inside it, as `1.32.0`'s limiter wait runs inside the bounded context.
- **Terminate and cancel** (the Go SDK client, `activities.go:682, 687 @ v1.32.0`):
  retry every load refusal of Requirement 5.4 and any other `UNAVAILABLE` answer, but not
  `INTERNAL`, which the SDK leaves out once the server advertises
  `InternalErrorDifferentiation` (`service/frontend/workflow_handler.go:3488 @ v1.32.0`;
  `internal/internal_workflow_client.go:1607` at sdk v1.44.0); wait 200 ms × 2ⁿ before the n-th retry
  (so 400 ms first), each wait capped at one tenth of the time left before the deadline
  when the call began (and never under 200 ms), until the deadline
  (`go.temporal.io/sdk@v1.44.0/internal/internal_retry.go:12-41`;
  `internal/internal_utils.go:101-103`; `internal/common/retry/interceptor.go:105-165`;
  `go-grpc-middleware/v2@v2.3.3/interceptors/retry/retry.go:38-39, 255-259`).
- **Every other operation** (the frontend client, `common/resource/fx.go:292-299
  @ v1.32.0`): one retry after 200 ms, for an `INTERNAL` or `UNAVAILABLE` answer or a
  `RESOURCE_EXHAUSTED` answer scoped to the system only: `Internal`, `LaneOverloaded`,
  `PersistenceLimitExceeded` and `ServiceUnavailable` (`common/util.go:42-43, 169-172,
  204-209, 338-374 @ v1.32.0`).

Other answers end the call immediately. The waits use the batch engine's clock
and the [attempt deadline and retry delays](#architecture-departures).

**Terminate reason.** `apply_operation`'s terminate arm passes the batch entry's
`reason` (already kept, `crates/tokeira-runtime/src/batch.rs:181-198`) in place of the
fixed "batch terminate" text (`crates/tokeira-edge/src/workflow_service.rs:3841`), as
`activities.go:682 @ v1.32.0` passes `batchOperation.Request.Reason`.

**Options batches the merge refuses.** The start no longer runs the options merge:
`translate/batch.rs:184-186` stops refusing a batch whose `merge_fault` is set. The batch
starts, each item calls the edge's single-workflow options update, and the merge refuses
it there with `INVALID_ARGUMENT` and the merge's own text. `classify` treats that answer as
retryable (it is neither the pinned-version text nor a non-retryable application error,
`activities.go:848-860, 924-930 @ v1.32.0`), so each item spends 51 attempts and counts
as one failure. The client retry above does not apply: `INVALID_ARGUMENT` is not a load
refusal.

### Worker registry (Requirements 6–9)

**One registry per namespace.** A worker can heartbeat on one node and
appear in a query on another. Matching uses the namespace ID and the fixed
name `not-applicable` for all four calls, then looks up the partition's
address (`client/matching/client_gen.go:133-150,250-267,444-481` and
`client/matching/client.go:465-482 @ v1.32.0`). The matching handler uses
the registry on that node (`service/matching/handler.go:601-625,664-675,711-725 @ v1.32.0`).

Tokeira uses the same name with the resolved namespace ID and the existing
workflow queue partition function. The controller snapshot supplies its
bundle owner and endpoint. A remote call uses the existing peer channels
and carries the caller's credentials for admission on the owner. A missing
route or a peer pointing elsewhere returns `UNAVAILABLE`, since a local
fallback could accept a heartbeat that other nodes cannot see. A single
node uses its own store.

**Admission on the owner.** The entry node authorizes the public method
and checks each scoped observation before forwarding. Temporal calls
matching internally to record the heartbeat
(`common/authorization/interceptor.go:160-172` and
`service/frontend/workflow_handler.go:3032-3049,6305-6326 @ v1.32.0`).
Tokeira's owner authenticates the caller, resolves the namespace, checks
the worker targets and confirms local ownership. The marker can suppress
polling or shutdown effects. It grants no heartbeat permission. Only a
failed insertion counts as a store error.

**Nexus during rolling upgrades.** A remote observation always travels as
`RecordWorkerHeartbeat`. An owner that ignores the marker can accept a
heartbeat safely. If it received a poll instead, it could match a task
to the background sender and the worker would never receive that task.
The remote owner therefore authorizes `RecordWorkerHeartbeat` until the
release floor in `.kiro/specs/online-upgrades/` guarantees that every
node recognizes an observation under `PollNexusTaskQueue`. At that point
the owner authorizes the outer poll action.

Until then, whether Tokeira records a Nexus observation can depend on
which node owns the registry. For example, suppose a custom authorizer
allows `PollNexusTaskQueue` but denies `RecordWorkerHeartbeat`. Tokeira
records the observation when the entry node owns the registry and drops
it when the owner is remote. The poll continues in both cases.

**Shutdown during rolling upgrades.** A remote shutdown heartbeat keeps
the `ShutdownWorker` method. The entry node checks the live poll session
for a scoped worker. An owner that recognizes the marker only records
the heartbeat. An older owner denies a scoped shutdown without a matching
local session. When admitted, it records the heartbeat, unloads the
named sticky queue for that identity and cancels that worker's polls on
the named queue. These are the requested shutdown effects, and none can
claim a task for the sender.

**Shutdown and polling.** Shutdown cancels polls and unloads the sticky
queue concurrently with recording the final heartbeat. The response waits
for all three. A Nexus poll sends its observation after identity and scope
checks and proceeds directly to version validation. For example, a silent
owner cannot delay registration of a scoped Nexus worker. Both paths log
observation failures and continue
(`service/frontend/workflow_handler.go:3017-3064,6306-6340 @ v1.32.0`).

**Peer deadline.** Matching applies a timeout to each call and the frontend
propagates errors on direct heartbeats and reads
(`client/matching/client.go:30-31,457-459` and
`service/frontend/workflow_handler.go:7378-7386,7400-7413,7425-7435,7528-7540 @ v1.32.0`).
Matching's regular client default is one minute. Tokeira uses its existing
five-second outbound delivery budget to bound the time shutdown can wait
on an unreachable registry. The earlier caller deadline wins. The edge
captures this deadline before spawning a Nexus send, so scheduling,
routing, connection and response decoding share a single budget.

**Background capacity.** The single-node router inserts locally. In a
cluster each registry allows at most 64 concurrent background Nexus sends
across all namespaces. Each uses one unary peer call, so the edge uses
the existing `MAX_OFFER_HANDLERS` limit with separate permits. A poll can
finish before its send, so the long-poll limit alone cannot bound this
work. At capacity the edge logs and drops the observation before spawning
a task. It never queues a sender or rejects the poll. The next heartbeat
can refresh the worker.

**Ownership changes.** Each node retains only its own observations. A node
new to a namespace lists no workers, counts zero and returns
`NamespaceNotFound` on describe until it receives a batch. The registry
remembers the namespace even after its last worker leaves, so a missing
worker then returns `NotFound`. Shutdown removes the key immediately.
The one-minute maintenance pass evicts entries strictly older than five
minutes, with capacity eviction also possible above one million entries
(`service/matching/workers/registry_impl.go:98-115,153-183,193-205,341-345,354-384`
and `common/dynamicconfig/constants.go:1674-1697 @ v1.32.0`).

**Classification at ingest.** For each observation on all three paths,
`worker_heartbeat_from_proto` uses the admitted principal's type when
present. Otherwise the `temporal-sys-` queue prefix identifies a system
worker. Every heartbeat replaces that classification
(`service/matching/workers/registry_impl.go:118-132,527-532 @ v1.32.0`).

**Read rules.** One pure helper in `crates/tokeira-edge/src/worker_inventory.rs`,
`select_workers(heartbeats, query, include_system) -> Result<Vec<_>, Status>`, drops
System_Workers unless asked, then applies the filter. `list_workers` calls it before
`paginate_workers`; the new `count_workers` handler calls it and returns the length.
`count_workers` admits with `Action::CountWorkers` (added beside `Action::ListWorkers`
with the same read classification) and replaces the `deferred_unary!` block
(`grpc/workflow_service.rs:3679-3686`).

**Evaluate-time unknown fields.** `Field::parse` (`worker_inventory.rs:63-81`) gains an
`Unknown(String)` outcome instead of an error. Evaluating a query for one worker has three
outcomes, so it returns `Option<bool>`: `None` for a predicate on `Unknown`, and for a type
mismatch that `1.32.0` reports at evaluation time (for example a string operator on a time
field). `AND` and `OR` evaluate their left side first and return a `None` from it at once;
otherwise `AND` stops at `Some(false)` and `OR` at `Some(true)`, as `evaluateAnd` and
`evaluateOr` do (`worker_query_engine.go:238-259 @ v1.32.0`). A worker is selected only on
`Some(true)`, as `buildQueryPredicate` keeps `err == nil && result`
(`registry_impl.go:413-426 @ v1.32.0`). Plain `false` for an unknown predicate would be
wrong: `InvalidField='foo' OR TaskQueue='q1'` would then match workers on `q1`, where
`1.32.0` matches none. The parse step keeps refusing what `1.32.0` refuses before
evaluation: malformed syntax, with the text `malformed query: <reason>`.

**Worker SQL diagnostics.** List and count validate the entire statement
before evaluating a worker. For example, `NOT ` followed by 199 opening
parentheses reaches the nesting limit at position 231. The shared SQL parser
counts bytes after trimming and including `select * from table1 where `.
An all-whitespace input becomes an empty statement and fails at position 1.
Punctuation has no nearby token. A prefix `NOT` contributes `near 'not'`.
The parser checks syntax before statement depth, so depth alone has no
position. Matching wraps parser errors with `malformed query: ` and gives
a parsed `LIMIT` its own unsupported-clause error
(`service/matching/workers/worker_query_engine.go:169-205,238-259 @ v1.32.0`,
`github.com/temporalio/sqlparser` v0.1.0 `token.go:434-441`, `sql.go:22-28,6215-6220`
and `ast.go:44-67,113-129`).

**Worker selection.** List and count use the parsed `WHERE` expression.
For example, `TaskQueue='q' OR HostName='a' + 'b'` selects workers on `q`.
The parser skips comments and keeps each `CASE` expression and both bounds
of `BETWEEN` inside their operand. An iterative walk emits a forward jump
over the right side of each `AND` or `OR`. Parentheses preserve the parsed
order. The edge compiles one step per operand, so an unsupported comparison
or prefix `NOT` fails only when a worker reaches it. That failure ends
evaluation for that worker, even if a later alternative would match
(`service/matching/workers/worker_query_engine.go:208-259,302-312` and
`service/matching/workers/registry_impl.go:413-425 @ v1.32.0`,
`github.com/temporalio/sqlparser` v0.1.0 `token.go:420-430,517-535`).

**Environment.** No code change; a property test pins the round trip through the
lossless image.

### Task-queue statistics (Requirements 10–14)

**`TaskEventWindow`.** A pure struct in a new module
`crates/tokeira-runtime/src/task_event_window.rs`, with a ring of seven 5-second buckets
(`30s / 5s + 1`, as `newTaskTracker` sizes it, `task_tracker.go:51-66 @ v1.32.0`), a start
instant and a bucket-start instant, all monotonic `Duration`s supplied by the caller.
Methods: `inc(now, n)` and `rate(now) -> f32`, where `rate` is total events over
`min(now - bucket_start + 30s, now - start)` seconds, and zero when that span is not
positive. It owns no clock and no lock, so it is deterministic under test.

**Broker wiring.** Each broker queue state (`crates/tokeira-runtime/src/broker.rs`) holds
`added: BTreeMap<i32, TaskEventWindow>`, `dispatched: BTreeMap<i32, TaskEventWindow>`
keyed by effective priority, and one `rate_limited: TaskEventWindow`.

- `added[pri].inc` where a task enters the broker.
- `dispatched[pri].inc` where a task is handed to a poller: in both the workflow
  broker's and the activity broker's take (`broker.rs:2371`, `broker.rs:3728`). Only the
  activity take calls `DispatchRateLimits::consume`, so that call is not the counting
  point; `tests/task_queue_stats_test.go:682 @ v1.32.0` asserts a workflow dispatch rate.
- `rate_limited.inc` where the activity take, made for a waiting poller, finds a ready
  task whose `DispatchRateLimits::inspect` is `At(_)` or `Blocked`, and where the edge's
  worker-rate limiter (`crates/tokeira-edge/src/workflow_service.rs:7802-7836`) makes a
  poller wait while the queue holds a ready task. Both are the Rate_Limited_Match of
  `matcher_data.go:530-548 @ v1.32.0`. The edge records its event through a broker
  method, so the window stays in one place.

`BrokerBacklogStats` gains `add_rate: f32`, `dispatch_rate: f32` and
`rate_limiting_active: bool`; `backlog_stats` and `backlog_stats_by_priority` fill them.
The queue total sums the per-priority rates and copies the flag, as `MergeStats` does.

**Proto mapping.** `broker_backlog_stats_to_proto` and `task_queue_stats_to_proto`
(`crates/tokeira-edge/src/grpc/translate.rs:3405-3417, 5574-5586`) copy the three fields.
The enhanced response maps each selected build ID and task type to its own statistics
and pollers. The empty key selects the default physical queue. Explicit builds get an
entry even without a task. For example, selecting `orders:blue` and unversioned for
workflow returns two workflow entries and no top-level stats
(`service/matching/matching_engine.go:1451-1454,1551-1589,1795-1805`,
`service/matching/task_queue_partition_manager.go:1312-1357,1483-1491 @ v1.32.0`).

**Statistics by version.** The runtime reads queue membership by name and type. It
counts a durable task once against the queue where Temporal would hold its backlog.
A pinned workflow or dependent pinned activity belongs to its version. A live task
without that pin belongs to the default queue even if a particular worker version
will receive it. For example, all 20 auto-upgrade activities enter the same count
before a 30% ramp assigns six to the ramping version. The observation uses the
validated run state and leaves dispatch resolution unchanged
(`service/matching/task_queue_partition_manager.go:2186-2206,2227-2239 @ v1.32.0`).

Each priority contributes its own rounded-up shares. Only a versioned target takes
a share from the default queue. For five tasks at 30%, versioned targets report
four and two, and the default queue retains zero. A nonempty share keeps the oldest
age. Ramp rates are the percentage of the source rates and current takes the
remainder. The flag follows both shares. The default describe sums the resulting
bands across versions, the deployment describe returns one version's bands and total,
and enhanced mode returns the selected totals
(`service/matching/task_queue_partition_manager.go:1396-1477,1750-1822,1850-1863`,
`service/matching/matching_engine.go:1687-1696,1744-1768 @ v1.32.0`).

**Nexus statistics.** A Nexus queue finds its member versions and their shares the same
way, from the membership recorded for the Nexus type. Its numbers come from the Nexus
broker alone, which reads the rates of all member queues under one lock and stores no
backlog. No dispatch row and no run is read. The Nexus take records a rate-limited match
as the activity take does
(`service/matching/physical_task_queue_manager.go:550-555,617-624,663-705 @ v1.32.0`).

**Statistics of a version on other nodes.** A `DescribeTaskQueue` runs on the queue's
home. A version's queues can have several homes, so the node that describes a version
asks them, with one internal call, `ReadVersionQueues`. It is found, authenticated,
limited and timed as the question about a version's pollers is, except that its answer
may have the usual 4 MiB of a gRPC message. A queue has a band for each priority key that
its tasks were given, and callers may give any key that isn't negative
(`common/priorities/priority_util.go:51-64 @ v1.32.0`).

The home answers from memory: for each queue, the rates, the flag and the tasks that
aren't stored, first of the unversioned work and then of the version's own. It leaves the
stored tasks out, because reading them can take longer than a peer may wait. The
describing node reads those itself, adds them and gives the version its share, as it does
for a queue of its own. So every node gives the same description.

A describe only informs its reader, so a missing answer doesn't fail it. The queue then
shows its stored backlog without rates, and the node logs which home was silent. A home
of an earlier release, which doesn't know the question, counts as silent.

**Poller scaling.** The shares of a decision come from the same functions as a
describe's. `Versions` divides the default queue's bands, and `polled_stats` returns the
entry of the polled version. A describe counts durable rows. A decision may not read
storage, so its counts come from the ready offers that this node holds. A node holds only
part of a large backlog, so its count can be lower. That can change a decision only where
the default queue or a legacy build keeps a remainder, because rounding up can leave
nothing of a small count. A queue has one normal partition here, and a poll that names
another is refused, so every decision may use the rates, which `1.32.0` leaves to the root
partition.

Each ready task carries its source, `Default` or `Own`, which is set once at admission
from the run's routing. Moving a ready task to another version's queue changes its queue
and not its source. A directive between nodes already carries what the source depends on,
so the peer message has no field for it. A sticky queue has only a default queue, so
everything on it is `Default`.

| Task | Source |
|---|---|
| Pinned workflow task, or one whose dispatch row names a deployment | `Own` |
| Workflow task that a legacy build directive routes | `Own` |
| Activity on a deployment's or build's queue with no dispatch revision | `Own` |
| Any other task | `Default` |

`ReadyQueues` in `crates/tokeira-runtime/src/broker/ready.rs` holds the ready tasks of one
tier and keeps their counts and creation times by source and priority. All changes to a
queue go through it, so the counts can't miss one. It also finds the queues that share a
name, because the default queue's tasks are spread over the versions they were routed to.
A take therefore samples the backlog without walking the tasks. It does so under the lock
of the take, so a slow start or another poll can't change what the match saw. Only a poll
that will get a decision samples.

The broker charges the polled queue's budget and copies the rates of the default and
polled queues under one lock, and then releases it. The routing is looked up after that,
from the deployments that the node last read for the namespace. The lookup never loads
them, never waits for a load and doesn't keep them cached
(`service/matching/task_queue_partition_manager.go:864-886,1356-1477 @ v1.32.0`).

A start that looks for a waiting poller passes over sticky polls on a queue of the same
name and leaves them waiting in order, because a sticky poll takes only its own worker's
work (`service/matching/task_queue_partition_manager.go:739-760 @ v1.32.0`).

**Pollers by type.** The edge's poller history has one read. It selects by namespace,
queue name and task queue type, and returns each poller with the version of its queue.
All three polls record their worker after the deadline check and before they register
the version. The Nexus poll therefore records its worker at the same point as the
other two.

The history keeps the `deployment_options` and `worker_version_capabilities` of each
worker's latest poll as they were sent, and a describe copies them out. They don't have to
match the queue: an unversioned worker with options is on the default queue, and a sticky
queue holds the workers of every version. Validation reads the same two fields
(`service/matching/poller_history.go:60-71 @ v1.32.0`).

**Recent pollers of a version.** The runtime's worker registry answers whether a version
still has a poller, for the delete check and for queries pinned to a drained version. It
keeps the same limits as the poller history: five minutes, and the 1,000 most recent
identities of each queue. Neither question looks further back, and both ask only whether
some poller is recent, which a full history still answers. The registry records only
polls that name a version, of all three types
(`service/matching/poller_history.go:12-14,30-51`,
`service/worker/workerdeployment/version_activities.go:157-189 @ v1.32.0`).

**Root partition.** The `DescribeTaskQueue` handler, when `report_stats` is set, parses the
name with the `/_sys/<base>/<n>` form and refuses `n > 0` with the `1.32.0` text before
reading the broker.

**Order of describe checks.** The translator checks the queue's name, then the number of
build IDs in a reachability request, then the kind of queue. The name checks are those of a
workflow start without the rule on internal names, and only an enhanced describe refuses a
`/_sys/` name. An enhanced describe answers for a whole queue, so it then refuses the
sticky kind and what `tqid.PartitionFromProto` can't parse. A default describe goes on to
the partition and worker-commands checks. An enhanced describe has already refused every
`/_sys/` name, so the frontend's own text for a partition that isn't the root is never sent
(`service/frontend/workflow_handler.go:3364-3396 @ v1.32.0`).

**Task reachability.** `tokeira-edge/src/task_reachability.rs` answers for old-style build
IDs in the order of `reachabilityCalculator.run`, with its query texts and its two cache
lifetimes (`service/matching/reachability.go:109-156,233-277 @ v1.32.0`). It has no rules to
apply: `1.32.0` refuses the calls that write assignment and redirect rules by default, and
so does Tokeira, which stores none. Without a rule the unversioned queue is always the
default for new workflows, so its answer needs no read. The describe call asks once for
each version in its reply, after the caller is authorized, and nothing else uses the module.
An answer is kept under the namespace's ID and the query. A query over 4 KiB is answered but
not kept, so the number of answers also bounds their memory.

**Reachability of deployment versions.** This is a deliberate difference from `1.32.0`,
which looks up `orders:blue` as the old-style build ID `assigned:orders:blue`. A workflow
pinned to that version is recorded as `pinned:orders:blue` instead
(`common/worker_versioning/worker_versioning.go:91-113 @ v1.32.0`). `1.32.0` therefore
answers `UNREACHABLE` for a version that is current and has open workflows, and an operator
who trusts that would stop workers that are still needed. Tokeira answers "not reported".
The drainage status in `DescribeWorkerDeploymentVersion` says when a version is no longer
needed. The edge decides what counts as a deployment version in one place,
`may_name_deployment_version`, and takes a string that could be either for a version. The
dotted form needs the lookup of the deployment because old-style build IDs such as `1.0.3`
have the same shape. The lookup is `DeploymentRegistry::deployment_exists`, one point read:
a describe of the deployment also refreshes drainage, which can write the record, and loads
the provider checks. A worker's poll registers its deployment before it waits for a task, so
the lookup finds the deployment of every version that has workers to stop. A failed lookup
fails the call as retryable, because "no such deployment" would report a version that is in
use as unreachable.

**Entry for the older spelling.** `1.32.0` makes an entry for each requested ID before it
looks at a queue, until it meets one that isn't in its short-lived cache
(`service/matching/matching_engine.go:1473-1489,1551-1585 @ v1.32.0`). A request for
`orders.blue` alone therefore always gets an entry with that name beside `orders:blue`, and
Tokeira returns both. With more IDs, the unversioned queue included, the entry depends on
which of them are cached and on the random order in which Go walks a map, so Tokeira returns
the version under `orders:blue` only.

**Worker-commands queues.** One edge function mirrors `tqid.PartitionFromProto`'s
worker-commands branch (`common/tqid/task_queue_id.go:186-194 @ v1.32.0`): a non-root
partition name is refused first, then a task type other than Nexus. The workflow and
activity poll translators call it before long-poll admission, and `DescribeTaskQueue`
calls it with the request's type after the frontend's unspecified-to-workflow default.
The type is rendered with the Go short names `Workflow` and `Activity`.

**Auto-enroll and poller groups.** No code change: `poller_autoscaling_auto_enroll` stays
`false` and `poller_groups_info` stays `None`. The `#[allow(deprecated)]` comments that
name this spec as the owner of `poller_group_infos` migration are reworded to state the
current contract: `1.32.0` never populates either field.

## Data Models

| Type | Change | Persisted? |
|---|---|---|
| `tokeira_types::WorkerHeartbeat` | `+ system_worker: bool` | No (process-local) |
| `tokeira_runtime::BatchOperationSnapshot` | `+ visibility_query`, `+ executions` (copied from the entry) | No |
| `tokeira_runtime::BrokerBacklogStats` | `+ add_rate`, `+ dispatch_rate`, `+ rate_limiting_active` | No |
| `tokeira_runtime::TaskEventWindow` | new, pure | No |

Two new named types or fields beyond existing structs: `TaskEventWindow` and
`Action::CountWorkers`.

## Correctness Properties

### Property 1: Workflow batch types are total and never legacy

*For any* batch operation variant, the proto `operation_type` is the Workflow_Batch_Type
listed in Requirement 1.1 or, for the two activity variants, `UNPAUSE_ACTIVITY` or
`UPDATE_ACTIVITY_OPTIONS`; it is never a value in 1–6.

**Validates: Requirements 1.1, 1.2, 1.3**

### Property 2: Start validation agrees with the reference order

*For any* generated `StartBatchOperationRequest` (operation present or absent, empty or
non-empty reason, namespace, job ID, any subset of the three selectors, including a
whitespace-only query alone or alongside executions, target types
drawn from all `ExecutionType` values, and each operation's own fields), the edge's
result equals a reference model that applies the `1.32.0` checks in the order of
Requirement 2.8 and returns the first failing text, or admits.

**Validates: Requirements 2.1–2.9**

### Property 3: The selector echo round-trips

*For any* admitted batch started with a query, `executions`, or `target_executions`,
describe returns exactly that query with empty executions, or exactly the executions as
`EXECUTION_TYPE_WORKFLOW` entries in order with an empty query.

**Validates: Requirements 3.1, 3.2, 3.3**

### Property 4: A default list returns every job up to the cap

*For any* store of `n` jobs in a namespace and any `page_size` in `i32`, the first page has
`min(n, effective)` jobs where `effective` is `page_size` when `1 <= page_size <= 1000` and
1000 otherwise, and paging through all pages yields every job exactly once.

**Validates: Requirements 4.1**

### Property 5: Item counts follow the attempt outcomes

*For any* batch of items, each with a generated outcome sequence over {Ok, NotFound,
load refusal, other error, non-retryable update-options error}, and any cancellation
point, the final counters equal the reference: an item is complete if its first
non-retryable outcome within 51 attempts is Ok or NotFound, failed otherwise; items
after cancellation are not counted; `complete + failure <= total` and equals `total`
without cancellation; every attempt for one item carries the same request ID, and no
two jobs share one.

**Validates: Requirements 5.1–5.6, 5.8, 16.3**

### Property 5a: Retries inside an attempt follow the client timings

*For any* operation kind, attempt start, scripted sequence of call outcomes (load refusal,
other error, success) and pacing wait, the calls `call_with_client_retry` makes and the
waits between them equal the reference: for terminate and cancel, a wait of 200 ms × 2ⁿ
before the n-th retry, each capped at one tenth of the time left when the call began and
at least 200 ms, and no call at or after the 30-second deadline; for any other operation,
at most two calls 200 ms apart; any answer the client does not retry ends the attempt at
once.

**Validates: Requirements 5.9**

### Property 6: System workers are excluded consistently

*For any* set of heartbeats with generated task queues (some `temporal-sys-…`), optional
principals of type `temporal` or another type, and any query, `CountWorkers` equals the
number of workers an unpaged `ListWorkers` returns for the same `query` and
`include_system_workers`; a worker appears with the flag false exactly when it is not a
System_Worker under Requirement 6.1–6.2; `DescribeWorker` finds every worker.

**Validates: Requirements 6.1–6.5, 7.1, 7.2**

### Property 7: Unknown fields end a worker's evaluation, never the call

*For any* parseable query built from known and unknown field names joined by `AND`/`OR`,
the call never returns an error, and the matched set equals a reference evaluator with
three outcomes (true, false, failed) that evaluates the left side first, returns a failed
left side at once, stops `AND` at false and `OR` at true, treats every predicate on an
unknown field as failed, and selects a worker only on true.

**Validates: Requirements 8.1, 8.2, 8.3, 8.4**

### Property 8: Environment round-trips

*For any* `EnvironmentInfo`, including unknown enum values and several hosting
environments, `DescribeWorker` and `ListWorkers.workers_info` return it byte-for-byte
after re-encoding.

**Validates: Requirements 9.1**

### Property 9: Window arithmetic

*For any* timeline of `inc` and `rate` calls at generated monotonic instants, `rate`
equals a reference that keeps every event with its instant and divides the events whose
bucket lies within the last seven buckets by `min(now - bucket_start + 30s, now - start)`;
`rate > 0` exactly when such an event exists.

**Validates: Requirements 11.1, 11.2, 11.3, 11.7**

### Property 10: Merging adds rates and ORs the flag

*For any* set of per-priority statistics, the queue total's rates equal the sum and its
flag equals the OR; absorbing unversioned statistics into a version obeys the same law.

**Validates: Requirements 11.5, 11.6**

### Property 10a: Version shares round independently by priority

*For any* unversioned priority counts, pinned counts, current and ramping targets
and percentage, each versioned target SHALL receive its own counts plus the ceiling
of its share of each unversioned band. The default queue SHALL retain the nonnegative
remainder after subtracting only assigned shares. Each source contributes once.

**Validates: Requirements 11.11, 11.12, 11.13**

### Property 10b: The counts equal a recount of the ready tasks

*For any* sequence of inserts, takes, claims, expiries and promotions over queues of two
names, the sample for each queue SHALL equal one computed from the ready tasks: per
source and priority, the count and the oldest age. A default count covers every queue of
the name, and an own count covers the one queue.

**Validates: Requirements 11a.3, 11a.4**

### Property 10c: A poll's statistics are the ones a describe shows for its version

*For any* bands of the default queue and of a version's own queue, and any current and
ramping targets and percentage, the statistics of a poll SHALL equal the entry that a
describe computes for the polled version from the same bands. For a legacy build they
SHALL be its own bands less the shares given to versions, with a floor of zero.

**Validates: Requirements 11a.2, 11a.7**

### Property 11: Refusals on partition names and worker-commands queues

*For any* task queue name and kind, a stats describe on `/_sys/<base>/<n>` with `n > 0`
returns the root-partition text and every other name does not; an enhanced describe
returns the reserved-prefix text for any partition name, and otherwise the sticky or
invalid-partition text by kind, whatever type it asks for; a workflow or activity
poll, or a workflow, activity or unspecified-type describe, of kind `WORKER_COMMANDS`
returns the non-zero-partition text for a partition `n > 0` and otherwise the
worker-commands text naming its Go short task type and base name; a Nexus poll of kind
`WORKER_COMMANDS` returns the non-zero-partition text for `n > 0` and is admitted on the
root partition; and every other kind does not.

**Validates: Requirements 12.1–12.4, 14.1–14.5**

## Error Handling

| Condition | Status | Text |
|---|---|---|
| Missing operation, reason, namespace or selector | `INVALID_ARGUMENT` | `must provide required parameters: BatchType,Reason,Namespace, AND one of (Query OR Executions OR TargetExecutions)` |
| Missing job ID | `INVALID_ARGUMENT` | `JobId is not set on request.` |
| Two selectors | `INVALID_ARGUMENT` | `visibility query, executions, and target executions are mutually exclusive` |
| Wrong target type | `INVALID_ARGUMENT` | `target_executions[<i>] has type <TYPE>, but operation <go type> requires Workflow` |
| Bad visibility query | `INVALID_ARGUMENT` | `invalid visibility query: <error>` |
| Malformed worker query | `INVALID_ARGUMENT` | `malformed query: <reason>` |
| Stats on a non-root partition | `INVALID_ARGUMENT` | `DescribeTaskQueue stats are only supported for the root partition` |
| Describe with `report_task_reachability` and more than five build IDs | `INVALID_ARGUMENT` | `Too many build ids queried at once with ReportTaskReachability==true, limit: 5` |
| Enhanced describe of any `/_sys/` name | `INVALID_ARGUMENT` | `task queue name cannot start with reserved prefix /_sys/` |
| Enhanced describe of a sticky queue | `INVALID_ARGUMENT` | `Enhanced DescribeTaskQueue is not valid for a sticky queue, use api_mode=UNSPECIFIED or a normal queue.` |
| Enhanced describe of a worker-commands queue, or of a queue that isn't sticky and has a normal name | `INVALID_ARGUMENT` | `Task Queue Partition invalid, use a different Task Queue or Task Queue Type` |
| Workflow, activity or Nexus poll, or default describe, on a worker-commands partition `n > 0` | `INVALID_ARGUMENT` | `worker-commands partitions cannot have non-zero partition ID. base name: <base>` |
| Workflow/activity poll or default describe on a worker-commands queue | `INVALID_ARGUMENT` | `worker-commands partitions must have nexus task type, got: <Workflow\|Activity>. base name: <name>` |
| Malformed `target_executions` type | `INVALID_ARGUMENT` | uses Go short names: `... has type Activity, but operation <go type> requires Workflow` |
| Unsupported worker-query form | `INVALID_ARGUMENT` | `operation is not supported: <reason>` |

## Testing Strategy

- Each property has a `proptest` test with at least 100 cases, tagged
  `// Feature: v132-batch-operations-and-workers, Property N: <title>`.
- Properties 1–5 live in `crates/tokeira-edge` (`translate/batch.rs` tests and a
  `batch_engine` test module that drives `classify` and the loop with a scripted
  `apply_operation`). Properties 6–8 live beside `worker_inventory.rs`. Property 9 lives
  in `task_event_window.rs`; Properties 10–11 in the edge translation tests.
- Example tests pin the corpus examples cited in the requirements: the three-batch list,
  the `CountWorkers` five answers, the rate-limited queue.
- Corpus checkpoints run on Conformance_Branch against `tokeirad --features
  conformance`, three times each.

## Migration and Rollout

No stored data changes, so no migration. The `compat/temporal-1.32` branch carries the
change; `main` keeps `1.31.0` behaviour until the umbrella's claim flip.
