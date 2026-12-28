# Design Document: v132 Batch Operations and Workers

## Overview

Most of this spec sits on request paths that already exist: the batch translation and
engine in `tokeira-edge`, the heartbeat store in `tokeira-runtime`, and the task broker's
backlog statistics. The design adds one boolean to the heartbeat observation, one pure
sliding-window counter to the broker, and replaces one Deferred_Stub. Batches are
[durable](#durable-batches-requirement-17): two tables hold them, and one node at a time
works each. The spec touches no kernel code, no run state or history format and no
configuration.

## Architecture departures

The batch engine calls the edge in process, or on the node that owns a target's
workflow. Queue dispatch and the pace of batches use Tokeira's load signals. These
choices affect the following answers and timings.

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
  `NAMESPACE`. Having no fixed limit is a deliberate choice: Tokeira admits both starts
  and refuses no batch for load. What bounds them is their pace. Each batch begins at
  most 50 attempts a second, and while a node is overloaded all its batches together
  begin at most that many ([One pace under load](#one-pace-under-load)).
- **An even pace.** Temporal's limiter has a burst of one second's rate, so a batch
  sends its first 50 calls at once and is held to 50 a second from then on
  (`service/worker/batcher/activities.go:448-450`,
  `common/dynamicconfig/constants.go:3438-3442 @ v1.32.0`). Tokeira spaces every
  attempt 20 ms from the one before. A batch therefore takes up to a second longer, and
  its start is no burst for the workflows it touches.
- **Attempt deadlines.** Temporal bounds the client context at 30 seconds
  (`service/worker/batcher/activities.go:45,568-573,634-635,681-688 @ v1.32.0`).
  Tokeira stops retries at the deadline and waits for an in-flight edge call
  to finish. The caller needs the result of the fenced transition to distinguish
  a committed effect from a refusal before deciding to retry the item. A call to
  another node ends at the deadline, because that node may never answer. The next
  attempt carries the same request ID, and "A repeated call" below says what it does
  if the first one was carried out.
- **Retry delays.** Temporal uses the Go SDK for terminate and cancel
  (`service/worker/batcher/activities.go:681-688 @ v1.32.0`). The SDK varies the
  delay by up to 20% in either direction (`internal/common/retry/interceptor.go:32,92,122-128`
  in Go SDK v1.44.0 and `util/backoffutils/backoff.go:16-18` in
  go-grpc-middleware v2.3.3).
  Tokeira paces each attempt and has five items in flight in each batch.
  It uses the base delays for these calls so the same sequence of
  refusals and clock readings yields the same retry schedule.

| Concern | `1.32.0` mechanism | Tokeira mechanism | Effect on the caller |
|---|---|---|---|
| Running a batch | A system workflow on `temporal-sys-per-ns-tq`; its type, reason, query and executions recorded in the memo; progress in activity heartbeats (`service/frontend/workflow_handler.go:5800-5927 @ v1.32.0`) | A Batch_Record, worked by one node at a time under a lease (`crates/tokeira-edge/src/batch_engine/`); each item is a fenced transition on its target run | Describe and list read the same facts from the record that `1.32.0` reads from the memo and the heartbeat. History stays the authority for every target run (`AGENTS.md` §3): the record is progress bookkeeping, and each item's effect commits through `commit_transition` on that run. |
| Batch type | Persisted as a snake-case string and mapped back on read, with dual spellings for older servers (`workflow_handler.go:5972-6006, 7035-7068`) | Tokeira's own operation type in the Batch_Record, mapped at the edge | One spelling has ever been stored, so none needs a second mapping. |
| Listing batches | A visibility query on `TemporalNamespaceDivision = 'TemporalBatcher'` | The namespace's records, put in the order visibility gives (Requirement 4.3) | The page-size rule is the frontend's, applied before either source is read. |
| Item retries | In-place loop with the batch rate limiter waited on each attempt (`service/worker/batcher/activities.go:886-930 @ v1.32.0`) | In-place loop (`run_item`), with the batch's pace waited for on each attempt | The call may be retried within an item attempt. The deadline and delay rules above apply. |
| Worker registry | One matching partition per namespace (`client/matching/client_gen.go:139,256,450,470 @ v1.32.0`) | The existing queue owner for the namespace's registry partition | Every node reads the selected node's volatile store. |
| Task-queue statistics | One task tracker per physical partition queue, merged across partitions (`physical_task_queue_manager.go:677-703`; `common/taskqueue/stats.go`) | One tracker per broker queue key; Tokeira has no partitions | Summing per-partition counts over one window gives the queue total, which is what one tracker counts. |
| Partition names | `tqid.PartitionFromProto` parses `/_sys/<base>/<n>` into a partition | Parsed only to apply the root-partition refusal | Tokeira has one queue per name; only the refusal is observable. |

The three binding constraints:

- **History is authority (`AGENTS.md` §3).** No batch, registry or statistics fact
  decides what a run does. Batch item effects are ordinary fenced transitions.
- **The kernel stays pure (`AGENTS.md` §2).** No kernel file changes.
- **Storage (`crates/tokeira-storage/AGENTS.md`).** Two migrations add a table each,
  `V137` and `V138`, and `V139` an index. No existing table or stored type changes.
  `tokeira_types::WorkerHeartbeat` derives `Serialize` but is never persisted.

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
        B17["R17 batch host: lease, pages, pace, sweep"]
        W6["R6 system-worker classification at ingest"]
        W7["R7 CountWorkers handler"]
        W8["R8 evaluate-time unknown-field rule"]
        T11["R11 stats → proto (rates, flag)"]
        T12["R12 root-partition refusal"]
        T14["R14 worker-commands poll refusal"]
    end
    EDGE --> RT
    subgraph RT["tokeira-runtime (volatile)"]
        S2["HeartbeatStore + system_worker flag"]
        S3["Broker: TaskEventWindow per queue key"]
    end
    subgraph DB["DSQL"]
        S1["tokeira_batch_operation and its parts"]
    end
    B17 --> S1
    B17 -->|a target another node owns| PEER["That node's edge"]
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
(`translate/batch.rs`) reads `visibility_query` and `executions` from the snapshot,
which the host builds from the stored request, and renders each ref as
`Execution { type: WORKFLOW, business_id, run_id }`.

**List paging.** `list_batch_request_to_edge` (`translate/batch.rs:380-389`) maps
`page_size <= 0 || page_size > FRONTEND_VISIBILITY_MAX_PAGE_SIZE` to
`FRONTEND_VISIBILITY_MAX_PAGE_SIZE`. That constant moves from private to `pub(crate)`.

**Item retry.** `run_item` (`crates/tokeira-edge/src/batch_engine.rs`) wraps the call in
a loop. Every wait in it ends at once when the node lets go of the batch, and the item
then counts for nothing:

```text
retries = 0
loop:
    wait for the Shared_Pace, if it is in force
    deadline = now + ITEM_ATTEMPT_TIMEOUT
    wait for the batch's own pace        # every attempt is paced
    result = call_with_client_retry(...)
    match classify(result, params):
        Complete                              -> complete     # Ok or NotFound
        Retryable if retries < ITEM_RETRY_LIMIT -> retries += 1
        _                                     -> failed
```

`classify` is a pure function of `(EdgeResult<()>, &BatchOperationParams)`:
`Ok(())` and `EdgeError::NotFound` are complete (`NamespaceNotFound` is not, as
`common.IsNotFoundError` matches only `*serviceerror.NotFound`, `common/util.go:404-407
@ v1.32.0`); an update-options error whose message contains `is not present in task
queue`, and a reset by type that finds no workflow task, are non-retryable; everything
else retries.

Every attempt for one item reuses one request ID, on every node that makes one
(`target_request_id` in `batch_engine.rs`). A signal's ID is derived from the job ID,
`signal`, the workflow ID, the run ID and the signal's name, and a reset's from the job
ID, `reset`, the workflow ID and the run ID, as the batcher derives them
(`service/worker/batcher/activities.go:605-615, 698-699, 740-744 @ v1.32.0`). The other
operations carry no ID in `1.32.0`. Tokeira derives one for them from the batch's
incarnation instead of its job ID, so a new job that reuses a deleted job's ID shares
none with it.

**A repeated call.** A call is made again when the answer to the first was lost, or when
another node works its page again. What the second does to the run depends on the operation:

| Operation | The second call |
|---|---|
| signal | changes nothing, because the run knows the request ID |
| reset | changes nothing while the run that the first made is still the workflow's current one, because that run knows the request ID; after that it resets again |
| terminate, cancel, delete | finds the run closed, asked to cancel, or gone, and changes nothing |
| update of a workflow's options | sets the same options, and writes no event if they are still set |
| update of activity options | sets the same options again |
| unpause of activities | unpauses those that somebody paused in between |
| reset of activities | puts them back to their first attempt again |

The last four are carried out whatever their request ID, as in `1.32.0`, whose batcher
sends them without one (`service/worker/batcher/activities.go:753-840 @ v1.32.0`).

The table speaks of one run. In two cases the second call can reach another:

- **A target without a run ID** means the workflow's current run, so the second call goes to
  a run that was started in between. For example, a client starts a terminated workflow
  again, and the second call terminates the new run. A reset by build ID is the exception,
  as the last paragraph on a target without a run ID says.
- **A reset by query** lists the open runs first, the newest at the head, and then the
  closed ones. If a batch changes hands within its first page, the next node also lists the
  runs that the page's own resets made, and resets them. A later page also lists those of
  them that have closed meanwhile. It lists the runs that the batch closed by resetting them
  too, and there the table's rule for a reset decides.

`1.32.0` does the same. It lists an unfinished page again, in this order, adds no status to
the query of a reset, and recognises a repeated reset by the current run's request ID only
(`service/worker/batcher/activities.go:415-428, 531-549`;
`common/persistence/sql/sqlplugin/postgresql/query_converter.go:141-178`;
`service/history/api/resetworkflow/api.go:87-100, 125-132 @ v1.32.0`).

**A target without a run ID.** Each call looks for the current run, open or closed, and works
on it as the client's own call does. `WorkflowService::with_batch_run` and `with_run`, which
serves the client, share one body: it goes on to the new run when the one it had found closed
and was replaced before the call changed anything
(`crates/tokeira-edge/src/workflow_service/current_run.rs`). A signal, a terminate or an
update of a closed workflow answers `NOT_FOUND`, so the target counts as complete. A delete
removes the closed run and a reset starts from it.

A reset makes two calls: one finds the point and the other resets. The second looks for the
current run again and checks the point there. A reset by build ID differs, because the point
names a run: the second call keeps to that run
(`service/worker/batcher/activities.go:718-750, 1171-1183 @ v1.32.0`).

The batcher writes that run into its target, so a repeated attempt and the request ID have it
too. In Tokeira the node that works the batch does the same. Before the first call for such a
target it reads the run and its point from the store (`BatchJob::find_reset_run`), and sends
the run with the target, to the workflow's owner too. It keeps the run until the target ends,
also while the target waits for another node. Without that, the attempt after a lost
answer would look for the point on the run that the first one made. This costs one more read
of the run for each target that names no run. With `current_run_only` nothing is looked up:
the owner refuses such a target after the point's own checks.

`ITEM_RETRY_LIMIT = 50` carries a comment citing `service/worker/batcher/workflow.go:24,
339-342 @ v1.32.0`, and explains that a public start never overrides it, so it is a
ground-truth constant, not configuration.

**Retry inside an attempt.** `1.32.0` makes each attempt through a client that retries
the call itself, so one attempt can outlast a short refusal. Tokeira calls the edge in
process, with no client in between, so each call goes through one small function,
`call_with_client_retry`, that applies the following base delays.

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
- **No owner, or a call that the store failed.** Whatever the operation, a call that
  reaches no owner of the workflow, or that fails because the owner's call to the store
  did, is made again with the waits of a terminate until the attempt ends. "No owner" under
  [Targets on other nodes](#targets-on-other-nodes) gives the reason. The edge tells such a
  store failure by the database error beneath it (`is_store_outage`,
  `crates/tokeira-storage/src/outage.rs`) and answers `UNAVAILABLE`
  (`EdgeError::StoreUnavailable`), as `1.32.0` answers a failed database call
  (`common/persistence/sql/common.go:52-80, 128-137 @ v1.32.0`). A store that is busy, or
  that the node has no connection to, answers `RESOURCE_EXHAUSTED`, after a wait of its
  own, and keeps the client's retries.

Other answers end the call immediately. The waits use the batch engine's clock
and the [attempt deadline and retry delays](#architecture-departures).

**Terminate reason.** `apply_operation`'s terminate arm passes the reason of the stored
request, as `activities.go:682 @ v1.32.0` passes `batchOperation.Request.Reason`.

**Options batches the merge refuses.** The start no longer runs the options merge:
`translate/batch.rs:184-186` stops refusing a batch whose `merge_fault` is set. The batch
starts, each item calls the edge's single-workflow options update, and the merge refuses
it there with `INVALID_ARGUMENT` and the merge's own text. `classify` treats that answer as
retryable (it is neither the pinned-version text nor a non-retryable application error,
`activities.go:848-860, 924-930 @ v1.32.0`), so each item spends 51 attempts and counts
as one failure. The client retry above does not apply: `INVALID_ARGUMENT` is not a load
refusal.

**Batches while a store in use is upgraded.** A node of release 0.9.1 never reads a batch
of this release. Asked to describe or stop one, it answers that the job doesn't exist. It
leaves the batch out of its list. It accepts a start with the same job ID as a new batch
and runs it (`crates/tokeira-runtime/src/batch.rs:243-263 @ v0.9.1`).

### Durable batches (Requirement 17)

#### The record

A batch is a row of `tokeira_batch_operation`, keyed by the namespace and the SHA-256 of
the job ID (`crates/tokeira-storage/src/batch_operation.rs`). `1.32.0` allows a job ID of
1,000 bytes, and DSQL refuses a key as large as that. The ID itself is an ordinary column,
stored whole. Each read and write of one job compares it with the ID that was asked for,
and fails if they differ, so no job can be taken for another.

- **The request** never changes. It is the encoded `StartBatchOperationRequest` with the
  starter's identity and principal. A request may be larger than the 1 MiB a DSQL value
  can hold, so it is split as run values are: the first part in the row, the rest in
  `tokeira_batch_operation_part`. The row and its parts are written, and deleted, in one
  transaction. Only the Working_Node and describe read the request. The parts are keyed by
  the batch's incarnation and not by its name.
- **The progress** is a small value beside it: state, times, counts, and the cursor,
  which is where the next page begins. A page, a stop and a renewal never rewrite the
  request.
- **The incarnation** is an ID drawn when the row is created. Every write names it, so a
  node that still works a deleted job can't write to a new job with the same ID.
- **The version** rises with every change to the progress, and each change names the
  version it read. Of two writes that read the same version, one is applied.

#### The lease

`HeldLease` (`crates/tokeira-runtime/src/record_lease.rs`) isn't tied to batches: any
stored record can use it. It lasts 30 seconds by the store's clock, as a shard's lease
does. The Working_Node renews it every 10 seconds, on a timer that no target, page or
pace can delay. The node measures its own hold with its monotonic clock, from before the
renewal was sent, and begins no attempt in the last 10 seconds. So one failed renewal
costs nothing, and after two in a row the node waits. The node looks up a target's owner
first and asks its lease after that, right before it sends. Each new holder gets a higher
epoch and every write names its epoch, so a node that lost the lease changes nothing in
the record even if it doesn't know yet.

A machine that is suspended may not count the time it slept, and then sends on for a
moment after it wakes. The owner of a workflow refuses a call that names the old lease.
A target that both nodes send gets the same request ID from both, and the second call does
what a repeated call does.

Beside the renewals the node reads the row once a second. If the batch was stopped or
deleted, or is no longer its own, everything it does for the batch ends. A stop that
arrives at the Working_Node itself doesn't wait for that read.

#### One page at a time

The node counts the batch's targets once, for the total it reports. Then, until there are
no more, it lists a page of up to 1,000 targets from the cursor, brings each to its end,
five at a time, and writes the counts and the next cursor in one write. An explicit list
is cut into pages by index in the same way.

Only a finished page moves the record. Suppose a node dies after 300 of a page's 1,000
targets. The next node lists that page again. For a terminate, the 300 are closed and the
query no longer returns them: they are neither sent nor counted. For a signal they are
returned, sent again with the request ID they had, and counted, and each run applies the
signal once. `1.32.0` resumes from the last page in its heartbeat in the same way
(`recordCompletedPages`, `service/worker/batcher/activities.go:146-154, 421-428
@ v1.32.0`). The total can therefore end below the count taken at the start, on both.

A write to the record that gets no answer is read back before it is tried again, so a
page is never counted twice.

A node that shuts down writes no end for a batch that isn't done. It gives up the page and
releases the lease, and the record still says that the batch runs. A call may fail because
of the shutdown itself, so a failure after it doesn't count, even if it was the target's last
attempt.

A count or a list that fails is repeated with the waits of `1.32.0`'s batch activity, 10
seconds and then 1.7 times as long each, up to 5 minutes, without end
(`service/worker/batcher/workflow.go:123-135 @ v1.32.0`). The batch keeps its lease
meanwhile. A query that visibility refuses as invalid fails the batch.

#### Taking over and deleting

Every node looks for two things, each in a loop of its own so that neither delays the
other.

- **Abandoned batches, every second.** These are the running batches whose lease has
  lapsed or was released. The store finds them through `idx_batch_operation_running`,
  which has only running batches, in the order in which any node may take them. A batch
  that a node holds comes after the present there, so a look reads neither the finished
  ones nor those that go on. One that was released has the time of the release. Each
  renewal and each page commit writes one entry of that index. The look takes only keys
  from it, and then reads each batch by its primary key. With one more column to look up,
  DSQL's planner could read the whole table for as long as it takes that for a small one.
  The node reads up to 100 batches at a time, without a pause, and takes over one after
  the other. Two nodes may find the same batch, and the store lets one of them have it. A
  batch is therefore found within about 31 seconds of its node's last renewal, hardly
  later than the workflows of that node, and goes on once those found before it are taken
  over. A node that shuts down releases its leases, and nothing tells the others: its
  batches go on when another node looks, within about a second. A `tokeirad` begins no
  further attempt from the start of its shutdown. It has at most five seconds for the
  attempts under way and the releases, in the time that its open calls get to end. A
  shutdown without open calls can take those five seconds as well, if an attempt is slow or
  the store doesn't answer. A `tokeirad` without a controller gives back its claim on the
  store only after that (`crates/tokeira-engine/src/server_stop.rs`), and the next process
  goes on with the batches once it has tried each of its shards. An embedded engine goes on
  with its batches until its open calls have ended or were dropped, and has what is left of
  the 30 seconds of its shutdown for the rest (`Engine::shutdown`,
  `crates/tokeira-engine/src/lib.rs`). A release that doesn't reach the store in time leaves
  the lease to lapse, up to 30 seconds after its last renewal. A batch that a node fails
  to take over is tried again with the next look. Only if the node can't read its request
  do the waits grow, each twice as long as the last, up to a minute, because a request may
  be large and is loaded for every try. A claim that fails is asked for once more at once.
  It may have reached the store, and then the row names this node, which may claim its own
  lease again. No look would find the batch until that lease had lapsed.
- **Old batches, every 10 minutes.** These are the finished ones whose namespace's
  retention has passed. The node reads the whole table for them, 1,000 rows a second. A
  delay harms nobody here: `1.32.0` deletes a closed workflow up to 30 minutes after its
  retention.

Both delete a batch whose namespace is gone. A node may be unable to read a record, for
example one that a newer release has written. Both looks log such a batch and pass over
it, so that it holds up no other, and a node that can read it takes it over. A list of
the namespace's batches fails instead, because a batch that it left out would seem not to
exist.

Deleting a namespace deletes its batches, as `1.32.0`'s go with the namespace's
workflows. One that the node can't read goes too. Its parts are found by the incarnation,
which is therefore a column of the row as well.

#### Targets on other nodes

An edge call for a workflow must run on the node that owns the workflow. Before each
call the Working_Node looks up the owner, since a shard may move while a target is being
retried. When it is another node, the target is sent there
(`BatchDelivery.ApplyBatchTarget`, `proto/tokeira/internal/runtime/v1/batch.proto`).

- **Trust.** No client made this call, so it carries no client's credentials. As with
  outbound delivery, the node signs a short-lived token of its own, with an audience that
  is only for batch targets.
- **What it may do.** The call names the batch, its incarnation, the lease's epoch and
  the target. The receiving node reads the record, and answers without doing anything
  unless the batch is running under that very lease. It takes the operation from the
  stored request. It doesn't check that the target belongs to the batch. For a query that
  would mean asking visibility again for every target, and the answer may have changed
  meanwhile. Which targets a batch has is thus the Working_Node's choice, and the
  receiving node trusts it with that, as it trusts any node that holds the cluster's peer
  key.
- **Bounds.** The call ends with its attempt's deadline. A node applies up to 64 such
  targets at a time. Others wait for their turn within their deadline. A deletion
  that continues after a timeout keeps its place until the work ends. The node keeps the
  requests of the 16 batches it read last, so that a large request isn't read for every
  target.
- **Answers.** A refusal arrives with its status and message, and is classified as if it
  had been made here.
- **No owner.** When a node dies, its shards belong to nobody until their leases lapse, 30
  seconds after the last renewal. An attempt that reaches no owner therefore looks again
  after 400 ms, 800 ms and so on up to 3 seconds, until its own 30 seconds end. With 51
  attempts a target outwaits an absence of over 20 minutes. The frontend client's single
  retry, which other errors get, would use up all attempts in about 10 seconds. `1.32.0`
  also gives such a call longer: its history client, its frontend and the batcher's
  client each repeat it (`common/util.go:42-53, 338-374 @ v1.32.0`). The cost is that a
  target whose owner never returns holds one of the batch's five places for those 20
  minutes, as a refused terminate does in `1.32.0`. A stop still ends the batch within a
  second.
- **A refused credential.** The owner is known then, so there is none to wait for. The
  attempt fails as it does for a node that is too busy: at once after a second call,
  except for a terminate or a cancel, which go on until the attempt ends. The Working_Node
  logs a warning, once for the batch, because only an operator can mend a wrong key.
- **A node of the previous release.** During a rolling upgrade the owner of a workflow
  may not know the call. Its server then answers `UNIMPLEMENTED`, which says nothing
  about the target. A refusal of the operation itself comes inside a response, so the two
  can't be confused. The target gives up its place and keeps the attempts it has left. A
  batch can therefore wait for the end of the upgrade, however long that takes, and
  completes then. The page is recorded only when all its targets have ended, so a node
  that takes the batch over meanwhile sends the page's targets again with the same
  request IDs.
  - Each waiting target's owner is looked up again every second. That reads the routes
    this node holds and takes no attempt from the batch's 50 a second.
  - One target every 5 seconds asks a node that didn't know the call. The others wait for
    its answer, so 1,000 targets of one node cost it one call every 5 seconds. Once it
    answers, all of them go on.
  - A node without peer credentials answers in the same way, and a batch waits for it
    too, without an end if nobody configures them. The Working_Node can't tell the two
    apart. It therefore logs a warning that names both, once for each node however many
    batches wait for it.
  - A node that refuses the credential knows the call. The targets that waited for it
    then fail as under "A refused credential".

#### One pace under load

The start limit's rule says when a node is overloaded (`StartLimit::is_overloaded`,
`crates/tokeira-runtime/src/admission/mod.rs`): from the fifth second in a row with a
signal over its target until any limit is open again and a minute in a row was healthy.
The Shared_Pace begins and ends with that, so it has no signal, target or setting of its
own. It doesn't ask whether starts are limited. Batches alone can overload a node on
which no client starts anything, and no limit is set there.

- **Turns.** Each batch has one attempt at a time in a first-come queue, so a batch of
  ten targets gets as many turns as one of a million.
- **Outside the attempt.** An attempt's 30 seconds begin after the turn. With 400
  batches a turn comes every 8 seconds, and five targets each wait 40: if that counted,
  every attempt would fail.
- **Cost.** While the node is not overloaded an attempt reads one flag, and batches take no
  shared lock.
- **`shadow` and `off`.** The pace refuses nothing, so it applies in `shadow` too. With
  admission `off` nothing says that the node is overloaded, and each batch keeps its own
  pace. If the task that reads the signals ends, the overload counts as over, and each
  batch goes on at its own pace.

#### Fixed choices

| Choice | `1.32.0` |
|---|---|
| Five targets at a time, not configurable | `worker.batcherConcurrency`, 5 (`common/dynamicconfig/constants.go:3443-3447`; `service/worker/batcher/activities.go:557-562`) |
| 50 attempts a second, and the request's `max_operations_per_second` ignored | `worker.batcherRPS`, 50 (`constants.go:3438-3442`; `activities.go:448-450`); nothing reads the request's rate |
| A finished batch is deleted after its namespace's retention | It is a closed workflow of that namespace |
| A continued batch runs with no new check of the starter's rights | The batcher runs as the server after the check at the start; its events carry `temporal`/`internal` where principals are recorded |
| A target is applied by the node that owns its workflow | The history client routes each call (`client/history/client.go:291-313`) |

#### Availability

- **Start** gains one transaction. When DSQL fails that call, start answers
  `UNAVAILABLE`, and a node with no connection left answers `RESOURCE_EXHAUSTED` after a
  second. SDKs retry both. Start never accepts a batch that would be lost.
- **Describe, list and stop** need DSQL too, and answer the same without it.
- **While DSQL is away** a Working_Node stops sending within 20 seconds of its last
  renewal. The batch goes on, from its last finished page, once DSQL answers. A target whose
  call fails meanwhile keeps its place and is tried again, so an outage, however long,
  costs a target a few of its 51 attempts at most. A look, a
  takeover, and each read and write of a running batch wait five seconds for an answer and
  then count as failed. One connection that falls silent therefore delays a batch, or the
  stop of one, by seconds, although the renewals go on.
- **Load on DSQL.** A node looks for abandoned batches once a second, in an index range
  that is empty while nobody has to take one over. A running batch costs one write a page,
  one renewal every 10
  seconds and one small read a second. A target on another node costs that node one small
  read.
- **List** reads all records of the namespace for each page, since the table isn't ordered
  by time and the answer is. It reads 1,000 at a time and no requests. A
  namespace has as many records as it had batches within its retention.
- **Memory.** A batch holds its request and one page of targets, however many it has.
- **A node's start** waits for nothing here. Both of its first looks run in the
  background. In a process that runs alone they begin once it has tried each of its
  shards, because the targets need them.
- **A takeover** doesn't wait for finished batches or for those that go on, however many
  there are. A look needs a few store calls for each batch that it takes over.
- **Waiting.** A batch that waits for its pace, a retry, its lease, visibility or a node's
  upgrade holds no database connection and no lock that another batch or a call needs. A
  shutdown ends all of these waits.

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

**Nexus observations.** A remote observation always travels as
`RecordWorkerHeartbeat`, and the remote owner authorizes that method.
While a store in use is upgraded (`.kiro/specs/online-upgrades/`), the
owner can be a node of release 0.9.1. That node ignores the marker. It
records a heartbeat safely, but if it received a poll instead, it could
match a task to the background sender and the worker would never receive
that task. The method stays the same after the upgrade, so no node has
to know which release the owner runs.

Whether Tokeira records a Nexus observation can therefore depend on
which node owns the registry. For example, suppose a custom authorizer
allows `PollNexusTaskQueue` but denies `RecordWorkerHeartbeat`. Tokeira
records the observation when the entry node owns the registry and drops
it when the owner is remote. The poll continues in both cases.

**Shutdown heartbeats.** A remote shutdown heartbeat keeps
the `ShutdownWorker` method. The entry node checks the live poll session
for a scoped worker. An owner that recognizes the marker only records
the heartbeat. A node of release 0.9.1 doesn't recognize it. As owner
it denies a scoped shutdown without a matching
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
| `tokeira_batch_operation`, `tokeira_batch_operation_part` | new tables (`V137`, `V138`), and an index of the running jobs (`V139`) | Yes |
| `tokeira_storage::StoredBatchRequest`, `BatchOperationRecord` | new, each encoded behind a version byte | Yes |
| `tokeira_storage::RecordLease` | new: owner, epoch and expiry of a leased record | Yes, as columns |
| `tokeira.internal.runtime.v1.BatchDelivery` | new service between nodes | No |
| `tokeira_runtime::BatchOperationSnapshot` | `+ visibility_query`, `+ executions` (from the stored request) | No |
| `tokeira_runtime::BrokerBacklogStats` | `+ add_rate`, `+ dispatch_rate`, `+ rate_limiting_active` | No |
| `tokeira_runtime::TaskEventWindow` | new, pure | No |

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

*For any* `page_size` in `i32`, the effective size is `page_size` when
`1 <= page_size <= 1000` and 1000 otherwise. *For any* set of batches with generated
states and times, and any effective size, paging through all pages yields every batch
exactly once, in the order of Requirement 4.3, and every page but the last is full.

**Validates: Requirements 4.1, 4.3**

### Property 5: Item counts follow the attempt outcomes

*For any* batch of items, each with a generated outcome sequence over {Ok, NotFound,
load refusal, other error, non-retryable update-options error}, any number of calls in
between that reach a node which doesn't know them, and any point at which the batch ends,
the page's counts equal the reference: an item is complete if its first non-retryable
outcome within 51 attempts is Ok or NotFound, failed otherwise; calls that a node doesn't
know count for nothing; the two counts add up to the number of items; and a page in which
any item was given up counts for nothing. An item is given up if the batch ends here before
the item does, or before its last attempt fails.

**Validates: Requirements 5.1–5.6, 16.3, 17.9, 17.21**

### Property 5a: Retries inside an attempt follow the client timings

*For any* operation kind, attempt start, scripted sequence of call outcomes (load refusal,
other error, success) and pacing wait, the calls `call_with_client_retry` makes and the
waits between them equal the reference: for terminate and cancel, a wait of 200 ms × 2ⁿ
before the n-th retry, each capped at one tenth of the time left when the call began and
at least 200 ms, and no call at or after the 30-second deadline; for any other operation,
at most two calls 200 ms apart; any answer the client does not retry ends the attempt at
once. (A call that reaches no owner, or that fails because the owner's call to the store
did, is retried as in [Targets on other nodes](#targets-on-other-nodes), whatever the
operation.)

**Validates: Requirements 5.9**

### Property 5b: Only the newest claim ever holds the lease

*For any* sequence of claims, renewals and releases by several nodes at generated times,
at most one claim holds the lease at any moment, and it is the newest one. A claim
succeeds exactly when the lease is free, has lapsed or is the same node's, and a renewal
exactly when its claim still holds.

**Validates: Requirements 17.7**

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
  `batch_engine` test module that drives `classify` and the loop with scripted
  attempts). Property 5b lives in
  `crates/tokeira-storage/src/record_lease.rs`. Properties 6–8 live beside `worker_inventory.rs`. Property 9 lives
  in `task_event_window.rs`; Properties 10–11 in the edge translation tests.
- Example tests pin the corpus examples cited in the requirements: the three-batch list,
  the `CountWorkers` five answers, the rate-limited queue.
- Batches across nodes are tested with services that share a store
  (`crates/tokeira-edge/tests/batch_operations.rs`), on a paused clock: takeover,
  resuming, stopping from another node, retention, and targets sent over real sockets.
- The contract of the two tables runs against DSQL in the live suite
  (`docs/testing/dsql-live-suites.md`).
- Corpus checkpoints run on Conformance_Branch against `tokeirad --features
  conformance`, three times each.

## Migration and Rollout

`V137` and `V138` create the tables of the batches, and `V139` an index. Nothing that is already stored
changes. The `compat/temporal-1.32` branch carries the change; `main` keeps `1.31.0` behaviour until the umbrella's claim flip.
