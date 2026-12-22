# Requirements Document

## Introduction

A Tokeira node takes a shard at start, after a restart, when another node fails, and when the controller moves shards
to balance load. Today the shard refuses work from the moment its lease is written until the node has re-read every
run that might hold a timeout and rewritten each one's derived rows. That wait grows with the data the shard holds, it
is paid again on every move, and it restarts from zero after a crash. Start also loads every CHASM execution ever
started before the listener opens, and every node repeats that load every 30 seconds.

Three facts in the design cause it:

- **Timeouts live only in memory.** Workflow run and execution timeouts, workflow task timeouts, activity timeouts,
  Nexus operation timeouts and completion-callback retries are armed in memory when a commit creates them. Nothing
  durable says when they fall due, so a new owner can learn them only by reading every run that might hold one. User
  timers don't have this problem: they live in `timer_bucket`, ordered by fire time, and the timer scanner reads only
  what is due.
- **An upgrade repair runs at every takeover.** The derived-row repair rewrites each candidate run's dispatch and
  operation rows from its state. It exists to bring rows written by older releases up to date, and its contract
  requires a shard that isn't serving.
- **A CHASM execution has no home shard and no due time.** So every node rebuilds every running execution's outbox,
  and a single execution no handler understands fails the whole start.

The controller also has two gaps that leave shards unanswered. It notices a lost node only when the node's connection
closes, so a host that vanishes without closing it is never noticed. And a node doesn't release its leases when it
shuts down, so the next owner waits up to 30 seconds for them to expire.

A process running alone, without a controller, has a longer gap. This is a `tokeirad` with no controller, or an
embedded engine. Its commits carry no fence, so after it crashes its replacement waits for the single-node claim to
expire, up to 60 seconds, and then 5 more minutes in case a transaction the dead process began still commits.

This feature makes every deadline durable and time-ordered, as user timers already are, and lets a shard answer as
soon as its lease is fenced. Overdue work is then found by its due time and caught up while the shard answers. CHASM
executions get a home shard and a due time. The controller notices a lost node from its silence and hands its shards
over without waiting for expiry, and a node releases its leases when it shuts down. A process running alone fences
its commits by its leases, as a node under a controller does, so its replacement answers once the claim lapses, with
no extra wait.

The rule this serves is AGENTS.md §13: nothing at start, shard takeover or lease renewal may hold serving for a time
that grows with stored data.

Scope:

- the DSQL store, the runtime's shard acquisition and timeout tracking, the deadline scanner, the CHASM outbox and its
  visibility repair, the engine's start path, the controller's membership, and the single-node claim of a process
  running alone;
- the in-memory store keeps working, and gains the same deadline function so the two stores behave alike.

Out of scope:

- how a store moves from one release to the next, which the `online-upgrades` spec defines: additions to the schema
  while the older release serves, and shards that move once to the new release. Requirement 14 states what this feature
  needs from it, and how rows written by older releases are converted;
- the in-memory store's snapshot mode, which holds its whole data set by design.

No public API behaviour changes. Where an owner change is observable, Tokeira matches Temporal v1.32.0 (AGENTS.md §8):
timeouts fire, a speculative workflow task lost with its owner is recreated by its schedule-to-start timeout, and a
task that can't be processed is set aside without stopping the shard. History stays the authority (AGENTS.md §3): every
durable record this feature adds is derived from committed state in the transaction that commits it. The kernel
doesn't change (AGENTS.md §2).

## Glossary

- **Shard**: an execution home, a bundle of runs that one node owns at a time. DSQL deployments default to 32.
- **Lease**: a shard's `shard_lease` row: owner, epoch and expiry. Every commit reads it `FOR KEY SHARE` and checks owner
  and epoch, so a node that has lost the lease can't commit (`bundle-lease-fence`).
- **Acquisition**: everything a node does between deciding to own a shard and the shard answering.
- **Answering**: the shard admits commands, polls and queries for its runs.
- **Deadline**: a time at which a run needs attention even if nothing else happens to it. The kinds are listed in
  Requirement 2.
- **Next due time**: the earliest deadline of a run, or none.
- **Deadline record**: two columns on `workflow_hot`: `next_due_at`, the next due time, and `next_due_seq`, the
  transition sequence it was computed for.
- **Valid deadline record**: one whose `next_due_seq` equals the row's `transition_seq`.
- **Deadline scanner**: the per-shard task that reads the head of the due index and hands due runs to their lanes.
- **Deadline check**: the command the scanner submits for a due run. The lane loads the run and arms its deadlines in the
  runtime's trackers, which fire them.
- **Overdue work**: deadlines that fell due while nobody owned the shard, or before the scanner reached them.
- **Catch-up pacing**: how work that has no waiting caller is kept from crowding live work out. The scanner keeps a
  fixed number of deadline checks in flight per shard. It reads in the DSQL connection director's `Maintenance` class,
  which takes one turn in each round while every connection is in use, as commits and reads do
  ([dsql-healthy-connections](../dsql-healthy-connections/requirements.md) Requirement 12).
- **CHASM execution**: a standalone activity or other CHASM archetype execution, stored as `chasm_node` rows with a
  current pointer in `chasm_current_execution`.
- **Home shard**: the shard that owns a run or execution, from its namespace and its workflow or business id.
- **Unserviceable execution**: a CHASM execution whose task no registered handler can process, or whose payload doesn't
  decode.
- **Planned handover**: a shard leaving a node that is still alive: a rebalance, a drain or a graceful shutdown.
- **Lost node**: a node the controller has declared gone, because its stream closed or its heartbeats stopped.
- **Directive**: a controller message telling a node which shards to acquire and which to hand over.
- **Process running alone**: a `tokeirad` without a controller, or an embedded engine. It assigns itself every shard.
- **Single-node claim**: the row of `tokeira_control_lease` that a process running alone holds, `tokeirad-owner` or
  `embedded-owner`, so that only one such process serves a store (`single-node-claim`, `managed-embedded-dsql`).
- **Quiescence**: the wait a process makes after it takes over an expired claim, before it admits work
  (`EXPIRED_TAKEOVER_QUIESCENCE`).

## Target State

Nothing a node does before a shard answers reads rows whose number grows with stored data. In plain words:

| Event | What stops answering | For how long | Grows with data |
|---|---|---|---|
| Process start, with or without a controller | Each shard | One lease write and a fixed number of reads. Seconds for the whole node. | No |
| Restart | As start | As start | No |
| Node failure under a controller | The lost node's shards | Until the controller notices the silence (5 seconds without a heartbeat), then one lease write | No |
| Rebalance or drain | The moved shard | The old owner drains its commits in flight, releases the lease, and the new owner writes it. About a second. | No |
| Graceful shutdown under a controller | Each of the node's shards | As a rebalance | No |
| Embedded engine start | As process start | As process start | No |
| Crash of a process running alone | The whole service | Until the replacement starts and the claim lapses, at most 6 seconds after the dead process's last renewal, then one lease write per shard | No |
| Graceful stop of a process running alone | The whole service | Commits in flight drain, at most 5 seconds; the claim is released; the replacement starts and writes one lease per shard | No |

Overdue work is caught up while the shard answers, oldest first, under catch-up pacing. A large backlog slows the
catch-up, never the shard's answers.

Every deadline has a durable record written in the transaction that creates it. Memory holds a copy for precise timing
and loses nothing when it is lost.

A CHASM execution belongs to its home shard. Only that shard's owner fires its tasks, and only by due time. An
unserviceable execution is set aside, reported, and never stops a start or a shard.

## Evidence From Current Code

All Tokeira paths are at the Temporal 1.32 campaign's tip, the code this feature builds on.

- **The shard refuses work until its sweep ends.** `acquire_shard` (`crates/tokeira-runtime/src/runtime/membership.rs`)
  records the shard as `Sweeping`, runs `sweep_shard_inner`, and only then marks it active. `owns()` returns nothing
  while it sweeps, so admission refuses work. The engine runs `self_assign_dsql_shards` before it binds the gRPC
  listener (`crates/tokeira-engine/src/lib.rs`), ten shards at a time (`SHARDS_RECOVERED_AT_ONCE`,
  `crates/tokeira-runtime/src/recovery.rs`). An embedded engine requires every shard.
- **The sweep reads every candidate run.** `sweep_shard_inner` pages `list_recovery_candidates_for_shard`, 100 runs a
  page, NULL `recovery_needed` rows first and then flagged ones
  (`crates/tokeira-storage/src/dsql/run_repository/visibility.rs`). For each run it runs the repair (workflow dispatch,
  outbound and activity dispatch, at least three transactions) and rebuilds the trackers from `recovery_entries`
  (`crates/tokeira-storage/src/recovery_index.rs`). It then walks the workflow-dispatch and activity-dispatch home
  indexes, and runs `recover_bulk_writes` (`crates/tokeira-runtime/src/purge.rs`). Nothing saves its progress.
- **The repair needs a closed shard.** The repair's contract requires the caller to hold the shard non-serving and to
  exclude every writer (`crates/tokeira-storage/src/api.rs`). `docs/architecture/042-durable-actionable-state.md` says
  the repair exists so that "a store written by an older release, or a rollback, is repaired before its shards serve".
- **Timeouts are in memory only.** 042 lists "Timeouts. Derived in memory; no row." The trackers are
  `WorkflowTimeoutTrackingState`, `WftTimeoutTrackingState`, `ActivityTrackingState`, `NexusTimeoutTrackingState` and
  `CompletionCallbackTrackingState`, armed on commit and rebuilt only by the sweep. `recovery_needed` marks a run with
  any pending work but says nothing about when it falls due.
- **User timers are already durable.** `timer_bucket` has the key `(shard_id, fire_at, run_key, timer_id)`, and the
  timer scanner looks ahead in durable storage and wakes at the next deadline (`crates/tokeira-runtime/src/scanner.rs`,
  200 ms maximum interval).
- **A speculative workflow task is republished by the sweep.** `sweep_shard_inner` publishes it to the fresh broker.
  The kernel gives it a 5-second schedule-to-start deadline (`SPECULATIVE_WFT_SCHEDULE_TO_START_TIMEOUT`,
  `crates/tokeira-kernel/src/kernel.rs`).
- **Bulk-write recovery assumes a shard that isn't answering.** `recover_bulk_writes` abandons every materialization
  recorded on the shard. Its doc comment relies on "the shard admits no commands yet", so none was started under the
  current ownership.
- **CHASM has no owner.** `scan_current_executions` (`crates/tokeira-storage/src/dsql/chasm_node.rs`) reads every
  pointer with status Running, across all shards. The engine runs the outbox rebuild before serving, and again every 30
  seconds on every node (`spawn_outbox_rebuild`, `crates/tokeira-engine/src/lib.rs`). A pointer's status is written at
  create and never at close, so the scan covers every execution not yet deleted. `check_rebuilt_outboxes`
  (`crates/tokeira-engine/src/chasm_extensions.rs`) fails the start if one execution is unserviceable. The visibility
  repair scanner reads every root with an unpaged `fetch_all` every 30 seconds on every node. The pointer table mirrors
  Temporal's `current_chasm_executions` "without a shard column" (`V069__chasm_current_execution.sql`).
- **Start reads that grow with stored data.** The archetype census counts the whole pointer table at start
  (`check_registered_archetypes`). Start lists every namespace and seeds declared search attributes for each. The
  task-queue configuration is read in full at start and again every second
  (`crates/tokeira-runtime/src/task_queue_config.rs`).
- **The controller notices a lost node only when its stream closes.** The membership service marks a node suspect only
  when its stream ends (`crates/tokeira-controller/src/connect_service.rs`, `mark_grace_period_for_stream`), and
  `expire_grace_periods` acts only on nodes already in grace (`crates/tokeira-controller/src/membership.rs`). The
  controller serves with a plain `axum::serve` and sets no keepalive (`apps/tokeira-controller/src/main.rs`). So a host
  that vanishes without closing its connection stays registered. Its leases expire, but no node is told to take its
  shards. This is read from the code and has not been reproduced.
- **A new owner waits for expiry.** `try_acquire_bundle` takes a lease only when it has no owner or has expired
  (`crates/tokeira-storage/src/dsql/run_repository/leases.rs`). The default duration is 30 seconds
  (`crates/tokeira-storage/src/dsql/config.rs`). Renewal runs every second.
- **Directives block heartbeats.** The membership client awaits each directive inside its stream loop
  (`crates/tokeira-runtime/src/membership.rs`), so it sends no heartbeat until every acquisition in the directive has
  swept. Acquisitions run before handovers.
- **Leases aren't released at shutdown.** Only `apply_drain` releases a lease, through the epoch-checked
  `relinquish_bundle`. A shutdown leaves the leases to expire.
- **A process running alone writes unfenced.** Its shard owner has no owner name, so `write_fence` returns
  `WriteFence::Unfenced` for every shard (`crates/tokeira-runtime/src/shard.rs`) and its commits read no lease. Only its
  single-node claim keeps a second process out (`crates/tokeira-engine/src/node_claim.rs`).
- **So its replacement waits after a crash.** The claim is held for 60 seconds and renewed every 20
  (`OWNER_LEASE_DURATION`, `OWNER_RENEW_INTERVAL`, `crates/tokeira-storage/src/dsql/control_lease.rs`). A process that
  takes over an expired claim then waits `EXPIRED_TAKEOVER_QUIESCENCE`, 5 minutes, "bounded by DSQL's transaction
  limit", before it admits work. A stopping process waits up to 30 seconds for admitted work before it releases the
  claim (`RELEASE_DRAIN_TIMEOUT`).
- **The fence needs no renewal.** The commit fence reads `owner, epoch` `FOR KEY SHARE` and compares both. It doesn't
  read the expiry (`FENCE_READ`, `crates/tokeira-storage/src/dsql/run_repository/mod.rs`).

The target behaviour, from Temporal v1.32.0:

- **A shard answers after its range-ID write.** Acquisition reads the shard row and writes it back with the range ID
  raised by one; execution state loads on first use; nothing is swept
  (`service/history/shard/context_impl.go @ v1.32.0`, `service/history/workflow/context.go @ v1.32.0`).
- **Timeouts are durable timer tasks**, written in the same transaction as the state change
  (`common/persistence/sql/execution.go @ v1.32.0`). For activities, only the earliest timeout of a workflow gets a timer
  task, re-armed when it fires (`service/history/workflow/timer_sequence.go:118-165 @ v1.32.0`).
- **A speculative workflow task lost with its owner is recreated by its schedule-to-start timeout.** It isn't persisted,
  and "ScheduleToStart timeout for speculative WFT will recreate it"
  (`service/history/api/recordworkflowtaskstarted/api.go:73 @ v1.32.0`). The timeout is 5 seconds
  (`service/history/tasks/workflow_task_timer.go:15-18 @ v1.32.0`).
- **A task that can't be processed is set aside.** Temporal records failure metrics and drops it, or moves it to a
  dead-letter queue where one is enabled, and the shard keeps serving (`service/history/queues/executable.go:159-161 @
  v1.32.0`).
- **CHASM executions live on shards.** `current_chasm_executions` has `shard_id` in its key
  (`schema/postgresql/v12/temporal/schema.sql:64-65 @ v1.32.0`).
- **A queue's settings load with the queue.** Task queue user data loads per partition when the partition loads
  (`service/matching/user_data_manager.go @ v1.32.0`).
- **Namespaces load before serving in polling mode.** The registry's `Start` lists every namespace once when the store
  doesn't support a watch, then re-lists every 2 seconds (`common/namespace/nsregistry/registry.go:216-238 @ v1.32.0`).
  Tokeira departs here: a namespace loads by its key on first use, so start doesn't grow with the namespace count
  (AGENTS.md §13).
- **A lost host is noticed by its silence.** Membership runs on ringpop's failure detector, which notices a host that
  stops answering probes, and shards move when the ring changes (`common/membership/ringpop/monitor.go @ v1.32.0`).
  Closing a shard writes nothing (`service/history/shard/controller_impl.go:189-201 @ v1.32.0`).
- **A stale owner's late write fails, and nobody waits for it.** Every execution write read-locks the shard row in its
  own transaction and compares the range ID (`common/persistence/sql/shard.go:151-175 @ v1.32.0`), and a new owner
  raises the range ID before it serves (`service/history/shard/context_impl.go:1160 @ v1.32.0`).

## Requirements

### Requirement 1: A shard answers once its lease is fenced

**User Story:** As an operator, I want a shard to answer as soon as its new owner holds the lease, so that a start,
restart, failover or rebalance never leaves it unanswered for a time that grows with stored data.

#### Acceptance Criteria

1. WHEN a node acquires a shard, THE node SHALL mark the shard active, and admission SHALL begin, as soon as the lease
   write commits.
2. THE acquisition SHALL NOT read runs, derived rows, timers or CHASM executions before the shard answers.
3. THE acquisition SHALL make a fixed number of storage statements before the shard answers, whatever the shard holds.
4. WHEN the engine starts, with or without a controller, THE engine SHALL bind its gRPC listener once the lease writes
   for its shards have committed, and SHALL NOT wait for any shard's catch-up.
5. WHEN an embedded engine starts, THE engine SHALL require every lease write to commit, and SHALL NOT require any
   catch-up to finish.
6. IF a lease write fails, THEN THE node SHALL report that shard as unowned and keep answering for every shard it holds.

### Requirement 2: Every deadline has a durable record

**User Story:** As an operator, I want every timeout and retry to be written down with its due time, so that a new owner
finds it by time instead of reading every run.

#### Acceptance Criteria

1. THE store SHALL compute each run's next due time as a pure function of the run's state: the earliest of
   - the workflow execution timeout and run timeout of an open run;
   - the start-to-close deadline of a started workflow task;
   - the schedule-to-start deadline of an unstarted workflow task, sticky or speculative, and the start-to-close
     deadline of a speculative task;
   - each open run's activity schedule-to-start, start-to-close, schedule-to-close and heartbeat deadlines;
   - each open run's Nexus operation timeouts;
   - the next attempt of each completion callback awaiting delivery: its scheduled time while `Scheduled`, its retry
     time while `BackingOff`.
2. THE next due time SHALL be no later than any deadline the runtime's trackers would arm from the same state.
3. THE next due time SHALL be none exactly when the state holds no deadline of the kinds in criterion 1.
4. WHEN a commit writes a run's `workflow_hot` row, THE commit SHALL write the run's deadline record in the same
   statement, with `next_due_seq` equal to the transition sequence it writes, adding no statement.
5. IF a commit refuses, conflicts or fails, THEN THE deadline record SHALL stay as it was, with the rest of the commit.
6. WHEN a writer outside a commit writes a run's state or transition sequence, THE writer SHALL write a valid
   deadline record in the same statement. A writer that changes neither SHALL leave the record as it is.
7. THE store SHALL index `workflow_hot` by `(shard_id, next_due_at)`.
8. THE in-memory store SHALL compute the same next due time and serve the same due-time queries.

### Requirement 3: The deadline scanner finds due runs by time

**User Story:** As an operator, I want each shard's owner to find due runs from the head of a time-ordered index, so
that finding work costs what is due, not what is stored.

#### Acceptance Criteria

1. WHILE a node owns a shard, THE node SHALL run one deadline scanner for it, started when the shard starts answering.
2. THE scanner SHALL read runs whose `next_due_at` falls within a look-ahead window, oldest first, a page at a time,
   and SHALL sleep until the earliest due time it holds, as the timer scanner does.
3. WHEN a commit on this node writes a next due time earlier than the scanner's next wake, THE scanner SHALL wake for
   it.
4. WHEN the scanner reaches a run whose deadlines this node already holds in memory for the row's transition sequence,
   THE scanner SHALL skip it without loading it.
5. WHEN the scanner reaches any other due run, THE scanner SHALL submit a deadline check to the run's lane, and SHALL
   NOT submit another for that run while the check is in flight.
6. WHEN a lane runs a deadline check, THE lane SHALL load the run and arm its deadlines in the trackers from its state,
   as the sweep arms them today, so that the trackers fire them.
7. WHEN a deadline check finds the run's stored next due time earlier than the state's, THE lane SHALL rewrite the
   deadline record, conditioned on the transition sequence it loaded and on the shard's lease.
8. WHEN a deadline check finds a run that is closed with no deadline left, or no longer exists, THE lane SHALL clear its
   deadline record, so that it leaves the head of the index.
9. THE scanner SHALL hold no authoritative state: a lost scanner, a crash or a restart SHALL lose no deadline.

### Requirement 4: Overdue work catches up without delaying answers

**User Story:** As an operator, I want deadlines that fell due during an outage to fire while the shard answers, so
that a backlog never makes the shard silent.

#### Acceptance Criteria

1. THE scanner SHALL read its pages in the DSQL `Maintenance` class.
2. THE scanner SHALL keep at most a fixed number of deadline checks in flight per shard, and SHALL submit the next
   only when one finishes.
3. THE scanner SHALL work through overdue runs oldest due first.
4. WHEN a node crashes during a catch-up, THE next owner SHALL start again from the head of the index, and the head
   SHALL hold exactly the deadlines still outstanding.
5. A deadline that fires late SHALL fire with the same effect it would have had on time: the kernel's own timeout rules
   decide what it does.

### Requirement 5: Firing is at-least-once and fenced

**User Story:** As a Tokeira developer, I want a deadline that fires twice, early or on a stale node to change nothing
wrongly, so that the scanner can be simple.

#### Acceptance Criteria

1. WHEN a deadline check or a tracker fires a deadline that has moved on, THE kernel SHALL reject the timeout as it
   rejects a stale one today.
2. WHEN a deadline fires before it is due, THE lane SHALL commit nothing for it and SHALL arm it again.
3. WHEN a node that has lost a shard's lease runs a deadline check, THE check's commit SHALL fail on the lease fence.
4. THE deadline record SHALL NOT decide whether a timeout happens: only the kernel, from committed state, SHALL decide.

### Requirement 6: Derived rows are never repaired at takeover

**User Story:** As an operator, I want a takeover to do no repair, so that a shard never has to stop answering to fix
rows.

#### Acceptance Criteria

1. THE acquisition SHALL NOT run the workflow dispatch, outbound or activity dispatch repairs.
2. THE acquisition SHALL NOT walk the workflow-dispatch or activity-dispatch home indexes.
3. THE commit SHALL CONTINUE TO write every derived row its state wants in the same transaction.
4. THE dispatch discovery passes and the operation scanners SHALL CONTINUE TO find work from the heads of their own
   indexes, started when the shard starts answering.
5. WHEN a dispatch row is stale, THE start transition SHALL CONTINUE TO reject it and the pass SHALL CONTINUE TO delete
   it.

### Requirement 7: Speculative workflow tasks after an owner change

**User Story:** As a workflow author using updates, I want a speculative workflow task to survive a shard move as it
does in Temporal, so that an in-flight update completes.

#### Acceptance Criteria

1. WHEN a shard changes owner while a run holds an unstarted speculative workflow task, THE new owner SHALL NOT
   republish the task at acquisition.
2. WHEN the task's schedule-to-start deadline passes, THE deadline scanner SHALL reach the run, and THE kernel SHALL
   apply its schedule-to-start timeout, as Temporal v1.32.0 recreates a lost speculative task through the same
   timeout.
3. THE node that commits a speculative task SHALL CONTINUE TO publish it when it commits.

### Requirement 8: Interrupted bulk writes are recovered while the shard answers

**User Story:** As an operator, I want an interrupted reset or bulk write to be cleaned up without holding the shard,
so that recovery of one run never delays the others.

#### Acceptance Criteria

1. THE bulk-write record SHALL hold the lease epoch of the acquisition that started it.
2. WHEN a shard starts answering, THE node SHALL recover the shard's bulk-write records in the background.
3. THE recovery SHALL abandon a materialization only when its record holds an epoch older than the current
   acquisition's, or holds none.
4. THE recovery SHALL fence each abandonment with the current acquisition's lease, as it does today.

### Requirement 9: CHASM executions have a home shard and a due time

**User Story:** As an operator, I want CHASM executions owned and scheduled like workflow runs, so that start and
steady state stop reading every execution on every node.

#### Acceptance Criteria

1. THE store SHALL assign each CHASM execution a home shard from its namespace and business id, with the same function
   that homes a workflow by its namespace and workflow id.
2. WHEN an execution's root node is written, THE store SHALL write the execution's next due time, the earliest of its
   outbox tasks' due times, in the same transaction.
3. THE store SHALL index CHASM executions by `(home shard, next due time)`.
4. WHEN an execution closes, THE closing transaction SHALL write the pointer's status.
5. WHILE a node owns a shard, THE node SHALL fire the outbox tasks of that shard's executions only, found by due time
   from the head of the index, under catch-up pacing.
6. THE engine SHALL NOT rebuild outboxes at start or in a periodic full scan.
7. IF an execution is unserviceable, THEN THE node SHALL set that execution aside by moving its next due time out
   with a growing backoff, record a metric, report it on describe, and keep answering for every other execution.
8. THE engine SHALL NOT fail a start because an execution is unserviceable.
9. THE CHASM visibility repair SHALL read a page at a time, and SHALL read only the executions of shards this node owns.

### Requirement 10: Start reads nothing that grows with stored data

**User Story:** As an operator, I want start to take seconds whatever the store holds, so that a restart is never an
outage.

#### Acceptance Criteria

1. THE engine SHALL NOT count CHASM pointers at start. WHEN an execution of an unregistered archetype is loaded, THE
   node SHALL fail that request with an error naming the archetype.
2. THE engine SHALL seed a namespace's declared search attributes when the namespace is created or a release adds a
   declaration, and SHALL NOT seed them for every namespace at start.
3. THE engine SHALL load a task queue's configuration when the queue is first used, and SHALL refresh only queues in
   use.
4. THE engine SHALL NOT wait for a full namespace listing before answering. A namespace not yet cached SHALL load by
   its own key on first use, and the full refresh SHALL run in the background, a page at a time.
5. THE engine SHALL NOT run a data conversion, a backfill or a repair at start.

### Requirement 11: The controller notices a lost node from its silence

**User Story:** As an operator, I want the controller to move a dead node's shards within seconds, however the node
died, so that a crash costs seconds, not minutes.

#### Acceptance Criteria

1. THE membership client SHALL send a heartbeat every second.
2. WHEN a node sends no heartbeat for 5 seconds, THE controller SHALL declare the node lost.
3. WHEN a node's stream closes, THE controller SHALL declare the node lost 5 seconds later, unless the node has
   reconnected with the same incarnation.
4. THE controller's server and the membership client SHALL send HTTP/2 keepalive pings, so that a dead connection
   closes.
5. WHEN the controller declares a node lost, THE controller SHALL direct new owners for its shards at once.
6. WHEN a node is directed to take a lost node's shard, THE node SHALL take the lease without waiting for its expiry,
   conditioned on the lease still naming the lost node at the epoch the node reads.
7. IF the lost node is still committing, THEN THE lease fence SHALL fail its commits once the new epoch commits.
8. IF the takeover keeps failing on conflict, THEN THE node SHALL fall back to taking the lease at expiry.

### Requirement 12: Directives never block heartbeats

**User Story:** As an operator, I want a node to keep reporting while it changes shards, so that the controller's view
stays current.

#### Acceptance Criteria

1. THE membership client SHALL apply directives outside the task that sends heartbeats.
2. WHEN a directive both hands shards over and acquires shards, THE node SHALL release the handovers first.
3. WHILE a directive is being applied, THE node SHALL CONTINUE TO send heartbeats at the usual interval.

### Requirement 13: Graceful shutdown releases leases

**User Story:** As an operator, I want a node that shuts down to hand its shards over at once, so that a rolling restart
never leaves a shard unanswered for the lease duration.

#### Acceptance Criteria

1. WHEN a node under a controller shuts down gracefully, THE node SHALL stop admitting new work for each shard, drain
   its commits in flight, and release the lease through the epoch-checked release.
2. WHEN a lease is released, THE controller SHALL direct a new owner at once.
3. IF a node can't release a lease before it stops, THEN THE lease SHALL expire as it does today.

### Requirement 14: Reaching this design on an existing store

**User Story:** As an operator with an existing store, I want to move to this design without stopping the service, so
that the change itself honours the rule it serves.

#### Acceptance Criteria

1. THE release that brings this design SHALL reach it on an existing store through the online upgrade path that the
   `online-upgrades` spec defines, and SHALL NOT require any node to be stopped.
2. THE schema change SHALL add the deadline record's columns, the CHASM home-shard and due-time columns, the
   bulk-write epoch, and their indexes, in DSQL's DDL subset, as additions that the older release ignores.
3. WHILE any node runs a release that doesn't write deadline records, OR any run's deadline record hasn't been
   converted, THE new release SHALL find that work as today's recovery does, but after the shard answers and under
   catch-up pacing.
4. WHILE that transition lasts, THE shard SHALL answer at once, and a timeout of a run last written by the older release
   MAY fire late, by up to the time the background pass takes to reach it.
5. WHEN every node runs the new release AND every run holds a valid deadline record, THE new release SHALL stop the
   background pass, and the `recovery_needed` column and its index SHALL become unused.

### Requirement 15: DSQL cost is measured

**User Story:** As an operator paying for DSQL usage, I want the cost of the deadline record measured before it is
relied on, so that the design rests on evidence.

#### Acceptance Criteria

1. THE implementation SHALL measure, on a throwaway cluster, the write cost of keeping the deadline record and its index
   through the lifecycle the live statement budget drives, and report it beside today's cost.
2. THE implementation SHALL measure the DSQL reads of a takeover of a shard holding at least 100,000 runs with pending
   work, before and after.
3. THE live statement budget SHALL pin each committed step's round trips with the deadline record in place, and SHALL
   show no added statement.

### Requirement 16: Unchanged behaviour

**User Story:** As a Tokeira developer, I want the change confined to how work is found and how shards move, so that
nothing a client sees changes.

#### Acceptance Criteria

1. THE kernel and its `Transition` type SHALL NOT change.
2. THE public API SHALL NOT change, and SHALL behave as Temporal v1.32.0 does for the same execution lineage.
3. THE runtime's trackers SHALL CONTINUE TO fire deadlines from memory for precise timing.
4. THE timer scanner, the dispatch discovery passes and the operation scanners SHALL CONTINUE TO work as they do.
5. THE scan cadence, the look-ahead window, the heartbeat and loss intervals, and the single-node claim's hold and
   renewal intervals SHALL be constants, not dynamic configuration.

### Requirement 17: A process running alone is replaced within seconds

**User Story:** As an operator running Tokeira as one process, I want a crash to cost seconds, so that a single
process is as responsive as one process can be.

#### Acceptance Criteria

1. WHILE a process runs alone, THE runtime SHALL fence every commit by its shard's lease, with the process as the
   owner, as it does for a node under a controller.
2. WHEN a process running alone takes the single-node claim, THE process SHALL take every shard's lease at a new
   epoch before it admits work.
3. IF a process that was replaced still has a transaction in flight, THEN THE lease fence SHALL fail that transaction's
   commit once its replacement's lease write commits.
4. THE implementation SHALL list every write a process running alone makes, and SHALL fence each one by the lease or
   record why it is safe when it lands after a takeover.
5. WHEN every such write is fenced or recorded as safe, THE claim takeover SHALL admit work without a quiescence.
6. THE single-node claim SHALL be held for 6 seconds and renewed every 2 seconds.
7. WHILE a process running alone can't confirm its claim, THE process SHALL keep admitting work and retry the renewal.
8. WHEN a renewal or a fenced commit finds another owner, THE process SHALL stop admitting work for good.
9. WHEN a process running alone stops gracefully, THE process SHALL drain its commits in flight for at most 5 seconds
   and then release the claim.
10. WHILE another process holds the claim, THE process SHALL CONTINUE TO retry for one hold and one renewal interval
    and then refuse to start.
