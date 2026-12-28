# 050 DSQL Storage

**Status:** accepted — resolved questions recorded in [005-decisions-and-boundaries](005-decisions-and-boundaries.md)  
**Related docs:** [010-history-as-authority](010-history-as-authority.md), [020-kernel](020-kernel.md), [060-connection-management](060-connection-management.md)

## Purpose

`tokeira-storage` is where the architecture becomes deliberately **Aurora DSQL-shaped**.

The goal is not to hide DSQL behind a generic “database abstraction.” The goal is to design a storage layer that treats DSQL’s actual constraints as first-class architecture inputs:

- fixed `Repeatable Read` isolation,
- optimistic concurrency control,
- conflict detection at commit,
- 3,000-row mutation limit,
- 5-minute transaction-age limit,
- 60-minute connection lifetime,
- one database per cluster,
- small schema/table budgets,
- no temporary tables,
- primary-key-sensitive distribution,
- asynchronous index creation.[^dsql-migration][^dsql-quotas][^dsql-pk][^dsql-create-index]

## Storage design goal

The storage layer should make this statement true:

> **One workflow transition is one fenced DSQL transaction.**

That transaction should be narrow, retryable, and fully explainable.

## Why DSQL changes the design

Aurora DSQL is not “PostgreSQL with infinite scale.” AWS’s migration guide explicitly calls out architectural differences:

- use CTEs/subqueries instead of temp tables,
- move trigger/procedural logic into the application,
- design for optimistic conflicts and retry,
- use random primary keys for hot write tables,
- separate DDL and DML transactions,
- expect a single built-in database per cluster.[^dsql-migration]

Those are not incidental details. They push Tokeira toward:

- application-managed state transitions,
- narrow write sets,
- single-writer hot paths,
- shared schemas instead of table explosion,
- typed side tables instead of ad hoc temp-table query plans.

## Core schemas

A first-pass storage shape should stay compact:

```text
core/
  shard_lease
  current_execution
  workflow_hot
  history_batch
  request_dedupe
  timer_bucket

delivery/
  dispatch_backlog

proj/
  projection_log
  projector_checkpoint
  vis_execution
  vis_attr_*
```

This is intentionally small because DSQL limits schemas and tables.[^dsql-quotas]

## Table roles

### `core.shard_lease`

A shard is a fixed part of all workflows, and one node at a time owns it.
Its row here is the lease: it names the owner and says until when the
owner holds the shard. The **epoch** is a number that grows each time the
shard changes hands. A node of a fleet checks the owner and the epoch in
every write to a run, so a node that has lost the shard can't write any
more. Taking a released or lapsed lease advances the epoch. Refreshing an
unexpired lease under the same owner and renewing at the current epoch
preserve it.

A node of this release **marks** a lease when it takes or releases it. A
mark is a value in `data_version`, the number of the stored forms that an
owner has to understand. The columns that Tokeira 0.9.1 reads then get
values that keep 0.9.1 from ever taking the shard again.

| Column | Tokeira 0.9.1 | This release |
| --- | --- | --- |
| `owner` | A null owner allows a take. An owner can refresh its own unexpired lease. | A marked release names the all-zero UUID. No process generates that id, and earlier routers can parse it. |
| `lease_expiry` | The deadline for refresh and takeover. | An unmarked row's deadline. A marked row keeps 1 January 2200 UTC here, a finite date that earlier readers can decode. |
| `held_until` (nullable) | Ignored. | The real expiry when present. Otherwise use `lease_expiry`. |
| `data_version` (nullable) | Ignored. | The minimum version for a take or refresh. A missing value means zero. Release preserves any higher version. |
| `node_endpoint` | A route needs an endpoint. | Release clears the endpoint. |

A lease is free if it has no owner or its real expiry equals 1 January
1970 UTC. Placement can offer it immediately. A lapsed lease still has a
holder who can renew until another node takes it. A live writer count
requires an owner and a real expiry after the current time.

A release advances the epoch and writes the complete mark even when
retiring an unmarked lease. Keeping the previous owner's name would let
that process refresh the lease. Keeping its old expiry would let another
0.9.1 node take it. A process running alone can release a row using the
name and epoch it reads, so excluding that process requires a separate
ownership claim.

The autoscaler elects a leader on the reserved shard `u32::MAX`. This
lease covers no runs and keeps the 0.9.1 form so either release can lead.

### Standalone ownership in `tokeira_control_lease`

A server without a controller and an embedded engine, which runs inside
another program, each work on the store alone. Neither checks a lease
when it writes. So they must exclude each other, and each holds a
**claim** on the whole store: a row with its owner and expiry. Each
creates only its own row, then reads `tokeirad-owner` and
`embedded-owner` in that order with separate primary-key locks. A live
holder of either prevents a take. If the hold on its own row expired
without a release, a process waits five minutes after the take, so that
the last transactions of the previous owner have ended. An expired hold
on the other row requires that wait only if it expired less than five
minutes ago.

On a prepared store, one transaction records the migration prefix and
compatibility digest and marks both claims. It runs before any older node
gives up a shard, so no shard waits for it. The placement rule in
`upgrade_view::stage` allows a new node to run it after the fleet has had
at least as many new nodes as older ones for 30 seconds. The wait ends
early if the older node count falls and there are still enough new nodes.
With no older node left, a fleet node runs it before it takes its first
offered shard. A process without a controller runs it before it assigns
itself its shards, and after every step of its start that a wrong setting
can end. Recording prevents an older release from starting even if the new
process then fails to listen. The [end of the upgrade](#shared-forms) is a
separate write.

For a process without a controller the transaction verifies its owner,
fence and real expiry. Another holder blocks recording until release or
five minutes after expiry. A concurrent write to a locked claim forces a
fresh attempt. This also excludes a Tokeira 0.9.1 process that checked
the schema before the transaction and is still waiting for its claim.

A marked claim keeps `expires_at` at 1 January 2200 UTC. Its real expiry
is `COALESCE(held_until, expires_at)`. Release leaves the owner `released`
and sets `held_until` to 1 January 1970 UTC. Take and renewal choose
the expiry column from the stored data version in the update itself.
Neither changes that version. Only the recording transaction raises it, so a
newer release that takes a claim and stops before it records leaves the
claim to the release before it.
An embedded claim created during recording has an empty cluster id and
ARN until its first embedded owner supplies them.

A take writes the process's Tokeira release to `holder_release` and clears
`handover_requested_by` and `handover_requested_at` in the same update.
Otherwise even a process taking its own claim back could see a request for
the previous hold. Release clears only the holder's release among these
three columns. The release can be newer than the recorded data version.

A successor is a server that waits to replace the one that runs. Once
prepared, it reads both claims without locking them every 250
milliseconds. Its first successful read chooses the only holder it can
ask. If that holder reports an older release, the successor writes its own
owner id and the store's time immediately and every five seconds. The
update checks the claim name, holder and real expiry again. A different
holder gets no request. If the successor loses a claim before serving,
its next wait starts with a new read. It never asks itself.

Renewal returns the requester only for a request at most 15 seconds old by
the store's clock. If the two writes conflict, the holder retries at once
within its usual retry budget. The successor waits for its next scheduled
request. A 0.9.1 holder can inherit a release left behind after a crash.
It ignores the request and keeps serving until stopped.

The three nullable columns need no row conversion. Requesting and observing
a handover leave serving and admission unchanged. They add no downtime or
work proportional to the number of stored runs.

A store created at the release target needs no recording transaction.
Its claims use `expires_at` until marked. On any store the autoscaler can
take its own lease independently of schema recording.

### `core.current_execution`

Maps `(namespace_id, workflow_id)` to the current run identity and open/closed status.

### `core.workflow_hot`

The small current summary row for an open run.

It also records which kinds of derived row the run may hold: its workflow
dispatch row, its activity dispatch rows and its operation rows
(`derived_kinds`), stamped with the transition sequence the record describes
(`derived_kinds_seq`). A commit reads the record in its hot-row lock and skips
the read, or the delete, of each kind a valid record rules out. It writes the
record it leaves in the same upsert as the state. A record whose stamp isn't the
row's sequence is unknown, and the commit reads every kind
([`dsql-derived-row-record`](../../.kiro/specs/dsql-derived-row-record/design.md)).

### `core.history_batch`

Immutable append-only event batches.

### `core.request_dedupe`

Idempotency and duplicate suppression.

### `core.activity_state`

Dropped by V083 (the `activity-state-drop` spec): activities live in the run's state in `workflow_hot`.

### `core.timer_bucket`

Bucketed wakeup records for due-time scanning.

### `delivery.dispatch_backlog`

Durable fallback backlog only for work that was not delivered inline or via the live-ready window.

### `proj.projection_log`

Typed durable mutations for visibility and custom sinks.

## Primary key design

AWS is unusually explicit here: on high-write tables, avoid monotonically increasing primary keys because they drive inserts into one hot partition; prefer random/distributed keys.[^dsql-pk]

Tokeira should follow that directly.

### Good keys

- `workflow_hot.run_key = UUID`
- `history_batch(run_key, first_event_id)`

These keys cluster by run, which is helpful because the run already has single-writer behavior.

### Special case: append-like system tables

For `dispatch_backlog` and `projection_log`, we should *not* lead with an ascending timestamp alone. Instead, add a **fanout/hash dimension before the time-like key**:

```text
(partition_or_queue_hash, fanout, slot, run_key, ...)
```

This gives DSQL multiple write ranges instead of one hot edge.

## Transaction boundary

Every state mutation should be committed with an explicit expectation of:

- shard epoch,
- current transition sequence,
- possibly current pending logical task sequence.

If any expectation fails, the transaction aborts and runtime decides whether to retry, reload, or reject.

This fits DSQL’s optimistic concurrency model: let transactions proceed, detect conflicts at commit, and retry in application logic where appropriate.[^dsql-migration]

## Representative transaction recipes

### 1. `StartWorkflowExecution`

Transaction:

1. check `current_execution` conflict policy,
2. insert `current_execution`,
3. insert `workflow_hot`,
4. append `WorkflowExecutionStarted`,
5. append `WorkflowTaskScheduled`,
6. arm run/workflow timeout timers as needed,
7. emit projection mutation,
8. optionally inline-start WFT if a waiter exists.

Key point: starting the workflow and creating the first WFT are one authoritative transition.

### 2. `SignalWorkflowExecution`

Transaction:

1. load `current_execution`,
2. load `workflow_hot`,
3. validate / record request dedupe,
4. append one or more `WorkflowExecutionSignaled` events,
5. schedule WFT **only if one is not already pending**,
6. emit projection mutations if visible fields changed,
7. optionally inline-start WFT.

Key point: signal bursts should coalesce into one transition when practical.

### 3. `StartWorkflowTask`

Transaction:

1. load `workflow_hot`,
2. validate `pending_wft.logical_seq`,
3. append `WorkflowTaskStarted`,
4. update started-event ID / attempt / sticky hint,
5. remove backlog record if this came from backlog.

Key point: task start is authoritative only after history says it started.

### 4. `RespondWorkflowTaskCompleted`

Transaction:

1. load `workflow_hot`,
2. validate token against task sequence / started-event ID / attempt,
3. apply kernel transition,
4. append history batch,
5. patch `workflow_hot`,
6. upsert/delete activity dispatch rows,
7. upsert/delete timer rows,
8. emit dispatch ops,
9. emit projection ops.

Key point: this is the primary write path and must stay bounded.

### 5. `TimerDue`

Timer scanning is not authoritative. The authoritative transition is:

1. load run,
2. revalidate that timer is still pending,
3. append timer-fired/timeout event(s),
4. schedule WFT if necessary,
5. delete the timer row.

## Retry policy

Tokeira should not hide OCC behavior from the runtime. The storage layer should classify outcomes into:

- success,
- duplicate,
- retryable conflict,
- fatal validation conflict.

That lets runtime decide whether to:

- immediately retry,
- reload and recompute,
- reject to caller,
- fail shard ownership.

## Why no temp tables

Aurora DSQL’s migration guide explicitly recommends CTEs, subqueries, or regular tables with cleanup instead of temporary tables.[^dsql-migration] That strongly affects visibility and reporting queries. Tokeira should therefore standardize on:

- CTE-based query compilation,
- typed side-index tables,
- background-maintained rollups where necessary.

## Why no trigger logic

Aurora DSQL supports SQL functions but not PL/pgSQL, and the migration guide recommends moving trigger-like behavior to the application layer.[^dsql-migration] Tokeira is already doing that: the kernel and projection plane define semantics, storage only commits them.

## Why no foreign-key-heavy cascade semantics in the hot path

Aurora DSQL’s migration guide explicitly warns that large cascading operations can create undesirable transaction size and performance characteristics, and recommends application-managed referential integrity patterns.[^dsql-migration] For Tokeira, that reinforces the design choice to keep workflow transition logic in application code and maintain denormalized side state explicitly.

## DDL strategy

Because DSQL separates DDL and DML transaction concerns and offers non-blocking `CREATE INDEX ASYNC`, Tokeira should adopt a conservative migration discipline:

- each schema migration runs in a transaction of its own, never inside a runtime transaction,
- each migration file contains exactly one DDL statement (DSQL requires one DDL per transaction),
- visibility/index evolution uses async index creation,
- rollout state is tracked operationally, not via runtime hot path.[^dsql-create-index]

DSQL supports CHECK constraints in CREATE TABLE, but Tokeira uses application-level validation in Rust for testability and flexibility. Foreign keys are not used in the hot path; referential integrity is application-managed.

### Prepared migrations

A new release changes the schema while the older one serves the store. A
release checks the schema's own record, `schema_version` and
`schema_compatibility`, each time it starts, and refuses a version that it
doesn't know. So a migration on a served store takes two steps:

1. **Prepare.** A starting node adds the missing tables, nullable columns and
   indexes, and waits until each index is built. It does this before it takes
   a claim or contacts a controller. A lease in `tokeira_control_lease` lets one
   node work at a time, and the others wait. `prepared_migration` gets one row for
   each migration that is done, so that another node can go on after a crash.
   The schema's own record stays as it is, so the older release serves and
   can restart. `tkr schema setup` does the same step.
2. **Record.** One transaction adds all prepared migrations to
   `schema_version`, writes the new digest to `schema_compatibility`, and marks
   both [ownership claims](#standalone-ownership-in-tokeira_control_lease). It
   writes nothing if a migration is missing or another process holds a claim.
   From then on, no process of the older release can start on the store.

When the record is written depends on the store:

| Store | When |
| --- | --- |
| A fleet's | A node of the new release writes it before the first shard moves |
| One process running alone | That process writes it just before it takes the shards, and only while it holds its claim |
| An empty store | Its creation applies and records the complete schema at once |

No shard lease can be marked before the record is written. For what an operator
does and sees, read [Upgrading Tokeira](../operations/upgrades.md).

### Shared forms

Moving a shard gives the new owner the only right to change its runs.
Namespaces, standalone activities and worker deployments are different.
Any node can read one and write it back. An old node can lose fields it
doesn't know even if it can read the record.

Until the upgrade finishes, writers keep what both releases need in
the fields that 0.9.1 reads.

| Record | What a writer keeps while old nodes can still serve |
| --- | --- |
| Namespace | Document version 1, with a single deleted flag. Once the upgrade finishes, writes use version 2, which separates namespace state from a deletion in progress. Both versions can be read. |
| Standalone activity | The failure that ended the activity stays in the field 0.9.1 reads, even after the upgrade. A different failure of the last attempt can be stored separately. A positive start delay has to wait for the upgrade to finish. |
| Worker deployment | Both releases use the deployment's routing settings and generation. Writes omit the per-queue routes and public conflict token that 0.9.1 would drop. Once a writer adds them after the upgrade, later writes keep them. |

A change that needs a form the older release can't keep may get
`UNAVAILABLE`. See [calls during an upgrade](../operations/upgrades.md#while-releases-are-mixed).

The upgrade finishes when `store_upgrade.finished_at` has a value for
the data version. In a fleet a controller writes it, once it has been
running for three minutes and all of this holds:

- Every shard has served on the new release for a full minute.
- No process running alone holds the store.
- No old node has been heard from for two minutes. If the controller that
  heard a node stopped or was lost before it could note that the node had
  gone, this takes 20 minutes.

A process running alone writes it once every shard answers. A new store
starts with the upgrade finished.

A process reads the finish time at startup. Fleet nodes check again
every five seconds until they see the migrations recorded, then every
two seconds until they see the finish. A failed check leaves the last
answer in place. All writers in a process share that answer through
`SharedForms`. They switch together without waiting for a restart or
a rewrite of stored rows.

One writer can learn of the finish before another. A writer still using
the older forms can update a namespace it cannot express in version 1
if it leaves the state and deletion unchanged. It keeps the document
version it read.

### Serialization format

Tokeira stores run state and history as compact binary values using
`postcard`. A run's state starts with the fields Tokeira 0.9.1 reads
in order. Optional tagged sections follow. The older reader skips
unknown sections, but it must still find the same workflow and activity
tasks. For example, when an activity follows its run's build, the older
reader sees the build that the dispatch row names. A section keeps the
original assignment.

Every history batch keeps **each event** in the form 0.9.1 reads, even
after the upgrade finishes. Extra details follow the last event and
refer to events by their position in the batch. This lets the older
reader find the next event and the new reader recover the exact values,
including payload metadata that isn't UTF-8.

DSQL refuses a value over 1 MiB. A value that encodes to more than the part size (960 KiB) is stored in parts: its first part stays in its own column, a count column beside it holds the number of parts, and the other parts go to a parts table. A run's state and a history batch's events and principals keep their parts in `run_value_part`, an image's context in `projection_image_part`, a visibility row's memo in `visibility_memo_part`, a CHASM node's data in `chasm_node_part`, and a worker invocation request in `worker_compute_action_part`. The row and its parts are written in one transaction, and a reader joins the parts in the transaction that reads the row, so it never mixes the parts of two versions of a value. A value within the part size is stored whole, with no count, as before parts existed (`.kiro/specs/large-value-parts/`).

An image's `context_parts` and a visibility row's `memo_parts` count the first part too. Image and list pages without split values keep their single-query read. A page containing a split value is discarded and re-read with its parts in one `REPEATABLE READ READ ONLY` transaction. Accumulator seeding and the apply's stored-row read join inside their existing snapshots. Only a winning visibility upsert replaces memo parts and deletes the old tail, including when a tombstone erases the memo. Both a bounded apply's single transaction and its staged flip count these writes and deletions toward the row budget. Image deletion removes the named images and their parts together, reducing a batch when necessary to stay within 3,000 changed rows.

A run's state and a history batch each begin with a prefix that names the
version of the layout: `TKW4` for the state and `TKH2` for the batch.
Readers also accept the supported earlier versions. So a changed layout
can't be misread:

- A newer version that the reader doesn't know raises `UnknownStoredForm`.
  The caller gets `UNAVAILABLE` and can retry on a node that understands it.
- A value without the prefix is damaged, or comes from a release that
  didn't write prefixes yet. It raises `BlobFormatError`, which names the
  kind of value, the run and the version found. The caller gets
  `UNAVAILABLE` with `internal history service error`.

Each commit adds the encoded size of its history batch to
`workflow_hot.history_size_bytes` under the same `FOR UPDATE` lock.
Describing a workflow, its row in the visibility lists and the advice to
continue as new all use that count.

### Implementation reference

The complete schema DDL, migration tooling, connection pool, and codec are specified in `.kiro/specs/dsql-schema-connection/` and implemented in `tokeira-storage/src/dsql/`.

## Suggested internal API shape

The storage API should expose the real contract, not a fake ORM abstraction:

- `load_current_execution`
- `load_hot`
- `commit_transition`
- `start_workflow_task`
- `start_activity_task`
- `renew_shard_lease`
- `find_dispatchable_*`
- `read_projection_page`
- `delete_projection_images`

## Debuggability

Storage should make it easy to answer:

- which transition sequence last committed,
- which history batch belongs to which transition,
- which epoch fenced the write,
- which task token started the current WFT/activity,
- which projection partition's oldest image has waited longest.

That means keeping identifiers explicit in rows, not buried in opaque blobs alone.

## Review questions

1. Do we want `dispatch_backlog` as a typed outbox table or keep it intentionally minimal and reconstructible?
2. Should `workflow_hot` include more denormalized counters to reduce reads, or should we keep it aggressively small?
3. Should the first milestone physically separate `core` and `proj` schemas, or begin with a smaller schema count and split later?

## References

[^dsql-migration]: Aurora DSQL migration guide: https://docs.aws.amazon.com/aurora-dsql/latest/userguide/working-with-postgresql-compatibility-migration-guide.html  
[^dsql-quotas]: Aurora DSQL quotas and limits: https://docs.aws.amazon.com/aurora-dsql/latest/userguide/CHAP_quotas.html  
[^dsql-pk]: Aurora DSQL primary key guidance: https://docs.aws.amazon.com/aurora-dsql/latest/userguide/working-with-primary-keys.html  
[^dsql-create-index]: Aurora DSQL asynchronous index creation: https://docs.aws.amazon.com/aurora-dsql/latest/userguide/working-with-create-index-async.html
