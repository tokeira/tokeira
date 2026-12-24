# Design Document

## Overview

A shard answers as soon as its lease write commits. Everything the acquisition sweep does today moves to a place where
it either isn't needed or runs while the shard answers:

- **Timeouts become durable.** Each commit writes the run's next due time on its `workflow_hot` row, in the statement
  that already writes the row. An index on `(shard_id, next_due_at)` lets the shard's owner read what falls due, the way
  the timer scanner reads `timer_bucket`. A due run gets a deadline check, which arms the run's deadlines in the
  existing trackers; the trackers fire them as they do today.
- **The derived-row repair leaves the acquisition.** Every commit already writes its derived rows in the same
  transaction, so on a store written only by current releases the repair finds nothing. Rows written by older releases
  are converted once, online, by the path the `online-upgrades` spec defines.
- **CHASM executions get a home shard and a due time**, like workflow runs, so only the owner fires their tasks and
  nothing reads every execution.
- **The controller notices a lost node by its silence** and hands its shards over without waiting for lease expiry.
  The lease's epoch, not its expiry, is what keeps a stale owner from committing, so the takeover is safe at once.
- **A node releases its leases when it shuts down**, after draining its commits in flight, and applies directives off
  its heartbeat path.
- **A process running alone fences its commits by its leases**, as a node under a controller does. Its replacement
  takes every lease at a new epoch, so a late commit of the dead process fails, and the 5-minute quiescence after an
  expired claim goes. The claim lapses after 6 seconds instead of 60.

The availability effect, in plain words: nothing stops answering because of stored data. A shard is unanswered for
one lease write after a start or a planned move, and for about 5 seconds of silence plus one lease write after a node
dies under a controller. A process running alone that crashes is replaced at most 6 seconds after its last claim
renewal, plus its replacement's start. Overdue work fires while the shard answers, oldest first, a fixed number of
checks at a time.

Sources: the current code at the Temporal 1.32 campaign's tip; Temporal v1.32.0 for the observable behaviour
(AGENTS.md §8); `docs/architecture/042-durable-actionable-state.md` and `090-failover-and-recovery.md`, whose direction
this completes ("new owners should not try to rehydrate every actor eagerly"; operations and timers "are found by
their source's shard owner, through an index by shard and due time"); and `spec/tla/30_bundle_lease.tla` for the lease.

## Dependencies and Non-Goals

Dependencies:

- **`online-upgrades`** owns how an existing store reaches this design: adding to the schema while the older release
  serves, moving each shard once to the new release, after which no older release writes its runs, and the data that
  waits until no older node is left. This spec defines the conversion of older rows, and what the new release does until
  it completes (Requirement 14). This design ships in a release after the Temporal 1.32 release.
- **`bundle-lease-fence`** owns the lease protocol. This spec adds one lease statement, a directed takeover, and extends
  its TLA+ model with it.
- **`dsql-derived-row-record`** owns the derived-kinds record on the same row. The deadline record follows its pattern:
  a value and the transition sequence it was computed for, written in the statement that writes the row.
- **`recovery-index`** owns `recovery_needed` and `recovery_entries`. This spec keeps `recovery_entries` as the way a
  deadline check arms a run, and retires `recovery_needed` once the conversion completes.
- **`load-driven-admission`** is unchanged: it refuses only client starts, on load.

Non-goals:

- Replacing the in-memory trackers. They stay as the precise timer for deadlines this node holds; the durable record is
  how deadlines are found, not how they are timed.
- Changing any timeout's meaning, any public API, the kernel, or the `Transition` type.
- Replacing the CHASM visibility repair with projection passes. That belongs to the visibility work; this spec pages
  the scan and restricts it to owned shards.
- The in-memory store's snapshot mode.

## Architecture

```mermaid
flowchart LR
    subgraph Commit path
        K[Kernel transition] --> C[DSQL commit]
        C -->|same statement| H[(workflow_hot<br/>next_due_at, next_due_seq)]
        C -->|same transaction| D[(derived rows)]
        C --> T[Trackers armed in memory]
    end
    subgraph Shard acquisition
        L[Lease write commits] --> A[Shard answers]
        A --> S1[Deadline scanner]
        A --> S2[Timer scanner]
        A --> S3[Dispatch discovery and operation scanners]
        A --> S4[Bulk-write recovery in the background]
        A --> S5[CHASM due scanner]
    end
    H -->|index shard_id, next_due_at| S1
    S1 -->|deadline check, paced| LN[Run's lane]
    LN -->|recovery_entries| T
    T -->|timeout command| K
```

The acquisition no longer has a `Sweeping` state. It writes the lease, marks the shard active and starts the
scanners. Each scanner reads only the head of its own index.

The deadline scanner sits beside the timer scanner and shares `deadline_wake`. Its work is a deadline check per due
run. The check doesn't fire anything itself: it loads the run and arms the trackers from `recovery_entries`, exactly
as the sweep does today for each candidate. The trackers then fire at the precise time, through the kernel's own
timeout rules. So the only new path to a timeout is "load and arm", which the sweep already exercises.

### The controller and leases

```mermaid
sequenceDiagram
    participant N1 as Node 1 (dies)
    participant C as Controller
    participant N2 as Node 2
    participant DB as shard_lease
    N1-->>C: heartbeats stop
    Note over C: 5 s without a heartbeat
    C->>N2: acquire shard 7, taking over from node 1
    N2->>DB: UPDATE owner, epoch+1 WHERE owner = node 1 AND epoch = e
    DB-->>N2: committed (epoch e+1)
    Note over N2: shard 7 answers
    N1--xDB: any late commit fails on the FOR KEY SHARE fence
```

## Components and Interfaces

### The next due time (`crates/tokeira-storage/src/recovery_index.rs`)

```rust
/// The earliest time at which `state` needs attention without any other input,
/// or `None` when it holds no deadline. Never later than any deadline
/// `recovery_entries(state)` arms.
#[must_use]
pub fn next_due(state: &WorkflowState) -> Option<time::OffsetDateTime>;
```

It lives beside `recovery_entries` and derives each deadline from the same entries, so the two can't drift. A
property test holds them together (Property 1). It is a pure function of state, as `recovery_needed` is, and it lives in
storage, not the kernel, for the same reason: it describes how work is found, not what work means.

The kinds and their times:

| Kind | Time | Source of the time |
|---|---|---|
| Workflow execution timeout | first run's start, plus start delay, plus the timeout | `WorkflowTimeoutSweepEntry` |
| Workflow run timeout | this run's start, plus start delay, plus the timeout | `WorkflowTimeoutSweepEntry` |
| Workflow task start-to-close | started time plus the task's timeout | `WftTimeoutSweepEntry` |
| Unstarted task schedule-to-start, sticky or speculative | the stored absolute deadline | `StickyDeadlineSweepEntry`, the kernel's speculative deadline |
| Speculative task start-to-close | started time plus the timeout | the kernel's speculative deadline |
| Activity schedule-to-start, start-to-close, schedule-to-close, heartbeat | each from the activity's info | `ActivitySweepEntry` |
| Nexus operation timeouts | each from the operation | `NexusSweepEntry` |
| Completion callback | scheduled time while `Scheduled`; retry time while `BackingOff` | `CompletionCallbackSweepEntry` |

A normal workflow task waiting to be dispatched isn't a deadline: its `workflow_dispatch` row already finds it.
Activity retries wait in `activity_dispatch` rows, and workflow start delays and user timers in `timer_bucket`.

### The deadline record (`crates/tokeira-storage/src/dsql/run_repository/commit.rs`)

`WORKFLOW_HOT_UPSERT_SQL` and `insert_workflow_hot` gain `next_due_at` and `next_due_seq`, bound from
`next_due(&state)` and the transition sequence the statement writes. The commit makes no new statement.

Writers outside a commit that write `state_data` or `transition_seq` (reset materialization's `insert_workflow_hot`,
staged publication, and any upgrade publication) bind the same two values. Writers that change neither, such as an
update of `shard_id` alone, leave them as they are.

A record is valid when `next_due_seq = transition_seq`. In the steady state every record is valid, because every
writer of state writes it. An invalid record can come only from a release that doesn't know the columns, and
Requirement 14 covers those.

### Due-run reads (`RunRepository`)

```rust
/// Runs of `shard` whose next due time is at or before `until`, oldest first,
/// after `after`, at most `limit`, read in the `Maintenance` class.
async fn list_due_runs(
    &self,
    shard: ShardId,
    until: OffsetDateTime,
    after: Option<&DueCursor>,
    limit: usize,
) -> Result<Vec<DueRun>>;

/// The earliest next due time in `shard`, if any.
async fn earliest_due(&self, shard: ShardId) -> Result<Option<OffsetDateTime>>;

/// Rewrite one run's deadline record, conditioned on `seen_seq` and fenced by `fence`.
/// Returns `false` when the run has moved on, which needs nothing more.
async fn rearm_deadline(
    &self,
    run_key: RunKey,
    seen_seq: i64,
    next_due_at: Option<OffsetDateTime>,
    fence: WriteFence,
) -> Result<bool>;

pub struct DueRun {
    pub run_key: RunKey,
    pub next_due_at: OffsetDateTime,
    pub next_due_seq: Option<i64>,
    pub transition_seq: i64,
}
```

`list_due_runs` is one range read on the new index:
`SELECT run_key, next_due_at, next_due_seq, transition_seq FROM workflow_hot WHERE shard_id = $1 AND next_due_at <= $2
… ORDER BY next_due_at, run_key LIMIT $3`. `rearm_deadline` reads the lease row `FOR KEY SHARE`, as every fenced
write does, and updates the two columns `WHERE run_key = $1 AND transition_seq = $2`. It never touches state.

The in-memory store implements the three methods over its own rows, with the same function.

### The deadline scanner (`crates/tokeira-runtime/src/deadline_scanner.rs`, new)

One task per owned shard, started when the shard answers and cancelled with it. Constants, fixed in code:

| Constant | Value | Why |
|---|---|---|
| Look-ahead | 5 s | Loads deadlines a little before they fall due, so the trackers fire on time. |
| Page | 100 runs | Matches the other scanners' pages. |
| Checks in flight per shard | 16 | Keeps catch-up from crowding live work out; a backlog of 100,000 runs at 10 ms a check drains in about a minute per shard. |
| Safety pass | 30 s | Bounds the delay if a wake is ever missed. |

The loop:

1. Read `earliest_due`. Sleep until the earlier of that time minus the look-ahead and the safety pass, or until a
   commit on this node wakes it with an earlier time (`deadline_wake`).
2. Read `list_due_runs` up to now plus the look-ahead, a page at a time.
3. For each run:
   - if the runtime holds this run's deadlines in memory at the row's `transition_seq` (the armed-run map below), skip
     it;
   - if a check for the run is in flight, skip it;
   - otherwise wait for a free check slot and submit a deadline check to the run's lane.
4. Repeat from 1.

The scanner holds nothing authoritative. A crash, a lost shard or a cancelled task loses only its place, and the next
owner starts again at the head, which holds exactly what is outstanding.

### The armed-run map (`crates/tokeira-runtime/src/runtime`)

A map from run key to the transition sequence at which this node last armed the run's deadlines. The lane writes it
when a commit arms trackers and when a deadline check arms them, and removes the run when its next due time becomes
none or the shard leaves. It lets the scanner skip runs whose deadlines the trackers already hold, without loading them.
It is a cache: losing it costs loads, never deadlines.

### The deadline check (`crates/tokeira-runtime/src/lane.rs`)

A lane command, `DeadlineCheck { run_key, seen_seq }`. The lane:

1. loads the run's state;
2. if the run doesn't exist, or is closed with `next_due(state)` none, calls `rearm_deadline` with `None`, which takes it
   out of the index;
3. otherwise inserts `recovery_entries(state)` into the trackers, as `sweep_shard_inner` does for a candidate today, and
   records the run in the armed-run map;
4. if the stored record is invalid or earlier than `next_due(state)`, calls `rearm_deadline` with the state's value.

A speculative workflow task isn't republished: its 5-second schedule-to-start deadline is in the record, so the scanner
reaches the run when it passes and the tracker applies the kernel's timeout. That is the path by which Temporal v1.32.0
recreates a speculative task lost with its owner (`service/history/api/recordworkflowtaskstarted/api.go:73 @
v1.32.0`).

### Shard acquisition (`crates/tokeira-runtime/src/runtime/membership.rs`, `recovery.rs`)

`acquire_shard` becomes:

1. take the lease (`try_acquire_bundle`, or `take_over_lost_bundle` when directed, below);
2. record the shard as active at the new epoch, so admission begins;
3. start the lease renewer, the timer scanner, the deadline scanner, the dispatch discovery passes, the operation
   scanners and the CHASM due scanner;
4. start bulk-write recovery in the background;
5. while the transition of Requirement 14 lasts, start the legacy pass in the background.

`sweep_shard_inner`, `RepairAcquisition` and the `Sweeping` state leave the acquisition. The repair functions stay in
storage for the background conversion of rows that older releases wrote (Requirement 14).

`self_assign_dsql_shards` keeps relinquishing stale leases and taking every lease, then binds the listener. With
`require_all`, it requires every lease write, not every sweep.

### Bulk-write recovery (`crates/tokeira-runtime/src/purge.rs`)

`run_bulk_write` gains `started_epoch BIGINT NULL`, written when a bulk write is recorded. `recover_bulk_writes` runs
after the shard answers and abandons a materialization only when its `started_epoch` is older than the acquisition's
epoch, or is NULL. A materialization started under this ownership is left alone, so serving during recovery is safe.

### CHASM home and due time (`crates/tokeira-storage/src/dsql/chasm_node.rs`, `crates/tokeira-runtime/src/chasm`)

- `chasm_node` gains `home_shard INTEGER NULL` and `next_due_at TIMESTAMPTZ NULL`, set on the root node only, with an
  index on `(home_shard, next_due_at)`. `home_shard` is `execution_home_bundle(namespace, business_id, shard_count)`,
  the function that homes workflows (`crates/tokeira-types/src/routing.rs`).
- `persist_dirty` writes the root's `next_due_at`, the earliest due time of its outbox tasks, in the transaction that
  writes the node batch.
- The closing transaction updates `chasm_current_execution.status`.
- A per-shard CHASM due scanner, shaped like the deadline scanner, loads due executions of owned shards and hands their
  due tasks to their handlers.
- An unserviceable execution is set aside: its `next_due_at` moves out by a backoff that starts at one minute and
  doubles to one hour, a metric counts it, and describe shows the reason. A later release that can serve it picks it
  up at its next due time. Nothing fails start.
- `spawn_outbox_rebuild`, `rebuild_outboxes_once` and `check_rebuilt_outboxes` are removed, with the start call that
  waits on them.
- The visibility repair scanner pages its read and reads only roots whose `home_shard` this node owns.

### Start reads (`crates/tokeira-engine/src/lib.rs`, `crates/tokeira-edge/src/namespace_cache`, `crates/tokeira-runtime/src/task_queue_config.rs`)

- `check_registered_archetypes` no longer counts pointers at start. Loading an execution whose archetype isn't
  registered fails that request with an error naming the archetype.
- Declared search attributes are seeded when a namespace is created. A release that adds a declaration seeds the existing
  namespaces in the background once its upgrade is finished (`online-upgrades`), not at start.
- Namespaces load by key on a cache miss. The full refresh runs in the background, a page at a time.
- A task queue's configuration loads on the queue's first poll or dispatch, and only queues in use are refreshed.

### Controller membership (`crates/tokeira-controller`, `crates/tokeira-runtime/src/membership.rs`, `apps/tokeira-controller`)

- The membership client sends a heartbeat every second from its own task. A second task applies directives one at a
  time, in order, releasing handovers before acquisitions.
- The controller records each heartbeat's arrival. Its expiry loop declares a node lost after 5 seconds without a
  heartbeat, or 5 seconds after its stream closed unless the same incarnation has reconnected.
- The controller's server and the client's channel send HTTP/2 keepalive pings every 2 seconds and close a connection
  that doesn't answer within 3.
- A directive to acquire a lost node's shard names the lost node. The node then uses `take_over_lost_bundle`:

```sql
UPDATE shard_lease
   SET owner = $2, epoch = epoch + 1, lease_expiry = $3, node_endpoint = $4
 WHERE shard_id = $1 AND owner = $5 AND epoch = $6
```

  with `$5` the lost node and `$6` the epoch just read. `epoch` is a key column, so this write conflicts with every
  `FOR KEY SHARE` read of the old epoch, and of two conflicting transactions DSQL fails the one that commits last
  (`bundle-lease-fence`). A late commit of the lost node therefore fails. If the takeover itself keeps failing on
  conflict, the lost node is still committing, so the node falls back to `try_acquire_bundle` at expiry.

### Graceful shutdown (`crates/tokeira-runtime/src/runtime/membership.rs`, `crates/tokeira-engine/src/lib.rs`)

On shutdown under a controller, for each owned shard: stop admitting new work, wait for commits in flight (at most 5
seconds), then `relinquish_bundle` with the current epoch. The heartbeat that follows reports the release, and the
controller directs a new owner at once. A shard whose release fails expires as today.

### A process running alone (`crates/tokeira-engine/src/node_claim.rs`, `self_assign_dsql_shards` in `crates/tokeira-engine/src/lib.rs`, `crates/tokeira-runtime/src/shard.rs`, `crates/tokeira-storage/src/dsql/control_lease.rs`)

- After it takes the single-node claim, `self_assign_dsql_shards` relinquishes and takes every lease as it does today,
  under the process's own owner name, and records each epoch in the runtime's shard owner. The runtime then calls
  `fence_writes` with that name, so `write_fence` returns `WriteFence::Lease` for every shard, as under a controller.
- Each relinquish and take changes the epoch, a key column. Of two conflicting transactions DSQL fails the one that
  commits last (`bundle-lease-fence`), so every transaction of the previous process that read the old epoch
  `FOR KEY SHARE` fails if it commits after the take. That is what makes the quiescence unnecessary.
- The process doesn't renew its shard leases. The fence compares owner and epoch, not expiry, and the claim keeps a
  second process out.
- The quiescence goes only once every write the process makes is fenced or recorded as safe when it lands after a
  takeover. The list, kept in this section when the work is done, starts from these paths:
  - commits through `commit_transition`, with the timer, dispatch and operation rows they write: fenced;
  - outbound delivery, which carries its source's fence;
  - publication through the guarded visibility sink, which orders publications by version;
  - the deployment registry's compare-and-swap commits;
  - bulk writes, which carry the epoch they started under (Requirement 8);
  - claim renewal and release, conditioned on the owner and the claim's fence token.
  A path found unfenced and unsafe gets the lease fence.
- The claim's constants become: held for 6 seconds (`OWNER_LEASE_DURATION`), renewed every 2 (`OWNER_RENEW_INTERVAL`),
  a failed renewal retried every 500 ms, a held claim tried for 8 seconds before refusing to start (`ACQUIRE_WINDOW`),
  and commits drained for at most 5 seconds before release (`RELEASE_DRAIN_TIMEOUT`). `EXPIRED_TAKEOVER_QUIESCENCE` and
  the hold's `Quiescing` phase go.
- Admission no longer closes at a local deadline. Safety now rests on the fence, so a renewal that fails only retries.
  The gate closes for good when a renewal finds another owner, or a fenced commit finds the lease moved.
- Cost: a renewal every 2 seconds is 30 writes a minute for the whole process, against 3 today.

## Data Models

| Table | Column or index | Type | Written by | Read by |
|---|---|---|---|---|
| `workflow_hot` | `next_due_at` | `TIMESTAMPTZ NULL` | every writer of state, in the same statement | the deadline scanner |
| `workflow_hot` | `next_due_seq` | `BIGINT NULL` | as above | the deadline scanner, to tell a valid record |
| `workflow_hot` | index `(shard_id, next_due_at)` | `ASYNC` | — | `list_due_runs`, `earliest_due` |
| `run_bulk_write` | `started_epoch` | `BIGINT NULL` | the bulk write's record | `recover_bulk_writes` |
| `chasm_node` | `home_shard` | `INTEGER NULL` | root node writes | the CHASM due scanner, the visibility repair |
| `chasm_node` | `next_due_at` | `TIMESTAMPTZ NULL` | `persist_dirty`, on the root | the CHASM due scanner |
| `chasm_node` | index `(home_shard, next_due_at)` | `ASYNC` | — | the CHASM due scanner |

Each column is an `ALTER TABLE … ADD COLUMN IF NOT EXISTS` and each index a `CREATE INDEX ASYNC IF NOT EXISTS`, one
statement per migration, in DSQL's DDL subset (`crates/tokeira-storage/AGENTS.md`). An older release ignores them.

In memory: the armed-run map (run key to transition sequence), each scanner's in-flight set, and its next wake. None is
authoritative.

## Correctness Properties

### Property 1: The next due time bounds every armed deadline

*For any* workflow state, `next_due(state)` is no later than any deadline `recovery_entries(state)` arms, and is `None`
exactly when `recovery_entries(state)` arms no deadline.

**Validates: Requirements 2.1, 2.2, 2.3**

### Property 2: Every record is valid and exact after any sequence of writers

*For any* sequence of commits, refused commits and writers outside a commit applied to a run, the run's deadline record
afterwards is valid and equals `next_due` of its stored state.

**Validates: Requirements 2.4, 2.5, 2.6**

### Property 3: No deadline is lost across owners

*For any* run history, any sequence of shard owner changes and crashes, and any interleaving of scanner passes, every
deadline that falls due is armed by the shard's current owner no later than the look-ahead after the scanner next reads
the index, and the index head at any moment holds exactly the runs with outstanding deadlines.

**Validates: Requirements 3.1, 3.2, 3.5, 3.6, 3.9, 4.3, 4.4**

### Property 4: Early, repeated and stale checks change nothing wrongly

*For any* state, any check time and any number of repeated deadline checks, the committed timeouts are exactly those
the kernel commits when each deadline is checked once at or after its time; a check on a node without the lease
commits nothing.

**Validates: Requirements 4.5, 5.1, 5.2, 5.3, 5.4**

### Property 5: The scanner loads only what it must

*For any* armed-run map and any page of due runs, the scanner submits a check for a run exactly when the map doesn't
hold it at the row's transition sequence and no check for it is in flight, and never has more checks in flight than the
fixed limit.

**Validates: Requirements 3.4, 3.5, 4.2**

### Property 6: Acquisition cost doesn't depend on stored data

*For any* stored content of a shard, the statements an acquisition makes before the shard answers are the same.

**Validates: Requirements 1.1, 1.2, 1.3, 6.1, 6.2**

### Property 7: Bulk-write recovery spares the current ownership

*For any* set of bulk-write records and any current epoch, recovery abandons exactly the materializations whose
`started_epoch` is older than the current epoch or absent.

**Validates: Requirements 8.1, 8.3**

### Property 8: A CHASM execution's due time and set-aside never block others

*For any* CHASM execution, its root's `next_due_at` equals the earliest due time of its outbox tasks; *for any* mix of
serviceable and unserviceable executions in a shard, every serviceable execution's due tasks are handed to their
handlers, and each unserviceable one's due time only moves later.

**Validates: Requirements 9.2, 9.5, 9.7, 9.8**

### Property 9: A directed takeover keeps the lease safe

In `spec/tla/30_bundle_lease.tla` extended with the directed takeover, `NoStaleOwnerCommit` and `NoSpuriousAbort` still
hold, and `LapsedLeaseResolves` still holds with the fallback. *For any* interleaving in the property-test model of the
lease, no commit of a node at an old epoch lands after the takeover commits.

**Validates: Requirements 11.6, 11.7, 11.8**

### Property 10: Heartbeats keep their interval through any directive

*For any* sequence of directives and acquisition durations, under a paused clock, the gap between consecutive
heartbeats never exceeds the interval plus scheduling slack, and every handover in a directive is released before any
acquisition in it starts.

**Validates: Requirements 12.1, 12.2, 12.3**

### Property 11: A lost node is declared within the bound

*For any* heartbeat arrival pattern, the controller declares a node lost exactly when 5 seconds pass without a
heartbeat, or 5 seconds after its stream closes without a reconnect of the same incarnation.

**Validates: Requirements 11.2, 11.3**

### Property 12: Shutdown hands every shard over

*For any* set of owned shards and commits in flight, a graceful shutdown leaves every lease released or, where the
release failed, expiring; no commit lands after its shard's release.

**Validates: Requirements 13.1, 13.3**

### Property 13: A replaced process never commits late

*For any* interleaving of a process's transactions in flight with a replacement's claim takeover and lease takes, no
transaction of the first process commits after the replacement's take of that shard's lease commits, and the
replacement admits work without a quiescence.

**Validates: Requirements 17.1, 17.2, 17.3, 17.5**

### Property 14: The claim closes admission only for another owner

*For any* sequence of renewal outcomes under a paused clock, admission stays open through failed renewals, closes for
good at the first renewal or fenced commit that finds another owner, and a waiting process takes an unrenewed claim
no later than one hold after its last renewal.

**Validates: Requirements 17.6, 17.7, 17.8, 17.10**

## Error Handling

| Condition | Internal handling | External effect |
|---|---|---|
| Lease write fails at acquisition | The shard stays unowned; the node reports it to the controller | The shard's requests get today's ownership error until another node owns it |
| `list_due_runs` fails | The scanner retries with backoff; the shard keeps answering | None; deadlines fire late by the retry time |
| Deadline check finds the run moved on | `rearm_deadline` returns `false`; nothing more | None |
| Deadline check on a node that lost the lease | The commit fails on the lease fence | None; the new owner's scanner reaches the run |
| Unserviceable CHASM execution | Set aside with backoff, metric, describe reason | That execution's tasks wait; every other execution and the start proceed |
| Execution of an unregistered archetype loaded | Request fails | An error naming the archetype, with the status today's load of an unknown archetype returns |
| Directed takeover conflicts repeatedly | Fall back to taking the lease at expiry | The shard answers at expiry, as today |
| Release at shutdown fails | Lease expires | The shard answers after expiry, as today |
| Bulk-write abandonment fails | Retried in the background, fenced | None for other runs |
| Claim renewal fails, alone | Retried every 500 ms; admission stays open | None |
| Renewal or fenced commit finds another owner, alone | Admission closes for good; the process stops | Requests to this process fail with today's unavailable error; the replacement answers |

## Departures From Temporal v1.32.0

| Concern | Temporal v1.32.0 | Tokeira | Why |
|---|---|---|---|
| Where a timeout is recorded | A timer task row per timeout; for activities, one for the earliest per workflow (`service/history/workflow/timer_sequence.go:118-165`) | One next due time per run, on the run's row | Tokeira's state lives on one mutable row per run, and derived work is found from indexes on that shape; a column fits it and adds no statement to a commit. The effect matches: the earliest deadline is durable and re-armed after it fires. |
| Finding pending tasks after a move | Saved queue read positions, checkpointed every 30 s; work after the checkpoint runs again (`service/history/queues/queue_base.go`) | The head of each index is the outstanding work | Tokeira deletes a row when its work settles, so there is no position to save and nothing re-runs beyond the in-flight checks. |
| Pacing catch-up | Fixed per-shard and host-wide read rates from dynamic config (`service/history/queue_factory_base.go:229-233`) | The `Maintenance` DSQL class and a fixed number of checks in flight | Tokeira sets no rates from configuration (load-driven admission). |
| Detecting a lost host | ringpop's gossip failure detector (`common/membership/ringpop/monitor.go`) | The controller's heartbeat silence, 5 s | Tokeira's membership runs through its controller, not gossip. |
| Taking a lost host's shard | A range-ID bump on the shard row as soon as the ring changes | An epoch bump on the lease row, conditioned on the lost owner and epoch, as soon as the controller declares the node lost | Same mechanism; the lease also carries an expiry, kept only as the fallback. |
| A process running alone | No such mode; every execution write compares the shard's range ID, and a new owner raises it before serving (`common/persistence/sql/shard.go:151-175`, `service/history/shard/context_impl.go:1160`) | Commits fenced by lease epoch; a replacement takes every lease at a new epoch; the claim keeps a second process out | Same mechanism; the claim only replaces the ring's single owner. |
| Handover at shutdown | Closing a shard writes nothing (`service/history/shard/controller_impl.go:189-201`) | Release after draining | Tokeira's leases otherwise wait for expiry; the release makes a planned handover immediate. |
| Namespaces at start | Listed once before serving when the store has no watch (`common/namespace/nsregistry/registry.go:216-238`) | Loaded by key on first use, full refresh in the background | AGENTS.md §13: start must not grow with stored data. |
| A task that can't be processed | Dropped with metrics, or moved to a dead-letter queue where enabled (`service/history/queues/executable.go:159-161`) | Kept, with its due time moved out by a backoff | Keeping it loses nothing and lets a later release serve it. |
| Speculative workflow task after a move | Not persisted; recreated by its 5 s schedule-to-start timeout | Persisted; reached by the deadline scanner at the same 5 s deadline, and the kernel applies the same timeout | Same observable behaviour. |

## Testing Strategy

- **Property-based tests** (`proptest`), each tagged `// Feature: durable-deadlines-immediate-serving, Property N`:
  Properties 1 and 2 in `crates/tokeira-storage`, over generated workflow states and writer sequences with the real
  `next_due` and `recovery_entries`; Properties 3, 4, 5 and 7 in `crates/tokeira-runtime`, over a model shard with the
  real kernel, the in-memory store and a paused clock; Property 6 with a statement-counting repository over generated
  shard contents; Property 8 in the CHASM runtime; Properties 10–12 in `crates/tokeira-controller` and the membership
  client under a paused clock; Property 13 in `crates/tokeira-runtime` over a model of two processes, the lease table
  and transactions held open across a takeover; Property 14 over the claim's pure decision functions in
  `crates/tokeira-engine/src/node_claim.rs`.
- **Model check.** `spec/tla/30_bundle_lease.tla` gains the directed takeover; TLC checks the three existing properties.
- **Unit tests** for fixed edges: each deadline kind's time; a run with only a normal waiting task has no due time; a
  speculative task's deadline after an owner change; a closed run leaves the index; an unregistered archetype's error.
- **DSQL integration tests** on a throwaway cluster: the statement budget with the record (no added statement); the
  write cost of the record and index through the lifecycle; a takeover of a shard with 100,000 runs pending, its reads
  and its time to answer; a directed takeover racing a stale owner's commits; a process running alone stopped with a
  transaction held open, its replacement's time to answer, and the held transaction's failed commit.
- **Simulation.** The turmoil scenarios gain a node that vanishes without closing its connection, and a rolling restart;
  both assert that every shard answers within the bounds of the Target State.

## Specs and Documentation This Changes

- `docs/architecture/042-durable-actionable-state.md`: timeouts gain a durable record; the takeover repair leaves the
  acquisition.
- `docs/architecture/090-failover-and-recovery.md`: acquisition is the lease write; catch-up runs while serving.
- `recovery-index`: `recovery_needed` is retired once the conversion completes; `recovery_entries` stays.
- `runtime-sweeper-recovery` and `shard-placement-membership`: the sweep before serving and the `Sweeping` state go.
- `bundle-lease-fence`: the directed takeover joins the protocol and its model, and a process running alone is fenced.
- `single-node-claim` and `managed-embedded-dsql`: the claim's constants shorten, the quiescence goes, and admission
  closes only for another owner.
- `crates/tokeira-storage/AGENTS.md`: the new migrations in its list.
