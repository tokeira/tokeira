# Requirements Document

## Introduction

This spec says how a store moves from one Tokeira release to the next. The new release does the work itself, inside its
running processes. The operator deploys it and runs no upgrade command.

- **A fleet keeps answering.** Each shard moves once from an old node to a new one, and is silent only for its own move.
  The operator replaces the controllers first, starts all the new nodes beside the old ones, and removes the old nodes
  when the new release says that every shard has moved.
- **A process running alone, or an embedded engine, doesn't keep answering.** Only one process may use the store, so
  there is a gap between the old one and the new one. From 0.9.x it is about 1 to 3 minutes. An unmodified 0.9.x process
  can't be asked to hand over.
- **Going back needs a backup** from the moment the first shard moves.
- **Schedules and running batch operations end with the 0.9.x process that holds them.** 0.9.x keeps both only in
  memory.

One idea carries the design: **shards move one way.** Once a node of the new release has held a shard, no node of an
older release can take it. So the new release can write run data in its new forms at once, because no older node will
ever write to that run again. Only data that every node shares has to wait until no old node is left.

Scope:

- the lease mark that makes shards move one way, and the controller that moves them;
- schema additions made while the older release serves;
- run data that older nodes can still read, and answers that clients can retry while releases are mixed;
- shared data, held in its older form until the upgrade is finished;
- the background visibility pass;
- the gap, and the handover, of a process running alone or an embedded engine;
- retiring the conversions that exist only for stores from before 0.7.0.

Out of scope:

- how a shard is taken over, which `durable-deadlines-immediate-serving` changes. Until then each move pays today's
  acquisition sweep;
- offering a lost node's shards again, which the `controller-silent-node` spec owns and this spec needs;
- what 1.32 does once it serves. That is Temporal v1.32.0 behaviour, owned by the 1.32 work.

Temporal v1.32.0 is the behavioural reference (AGENTS.md §8). History stays the authority (AGENTS.md §3). The kernel
doesn't change (AGENTS.md §2). No system workflow is involved: every record here is a durable row, in the style of
`crates/tokeira-runtime/src/deployment_registry.rs`.

## Glossary

- **Store**: one DSQL database that a Tokeira deployment serves.
- **Served store**: a store whose `shard_lease` table has a row, so some engine has run on it. Any other store is an
  **empty store**.
- **0.9.x**: releases 0.9.0 and 0.9.1. Both use schema version V136.
- **1.32**: Tokeira release 0.10.0, which brings Temporal v1.32.0 compatibility.
- **Data version**: a number that a release raises when it adds a migration, or stores something that the release before
  it can't read. 0.9.x has none, which counts as 0. 1.32's is 1.
- **Old node, new node**: during an upgrade, a node whose data version is below the highest one deployed, and a node at
  that version. In the upgrade to 1.32 they are 0.9.x nodes and 1.32 nodes.
- **Live node**: a node that a controller of the new release heard from in the last 30 seconds, or an old node that
  holds an unmarked lease that hasn't expired. The second part finds old nodes that only an older controller hears.
- **Fleet node**: a `tokeirad` that takes its shards from the placement controller.
- **Process running alone**: a `tokeirad` without a controller, or an embedded engine. It takes every shard itself.
- **Shard**: an execution home, which holds runs. A store on DSQL has 32 by default.
- **Lease**: a shard's row in `shard_lease`: owner, epoch and expiry. A fleet node's writes to a run fail once the epoch
  has moved (`bundle-lease-fence`). The autoscaler holds one lease of its own to elect a leader, which covers no run.
- **Marked lease**: a lease that records the data version of the node that took it, in a way that 0.9.x can't undo.
- **Moved shard, moved run**: a shard whose lease is marked, and a run on it.
- **The move**: the time from the first marked lease to the last.
- **Schema ledger**: the `schema_version` and `schema_compatibility` rows that every release checks when it starts.
- **Prepared migration**: one whose table, column or index exists, and which the ledger doesn't show yet.
- **State section**: an optional, tagged part of a run's stored state. A reader skips a tag it doesn't know.
- **Refusing envelope**: a version tag on stored bytes that makes an older release refuse all of them.
- **Finished**: said of an upgrade when every shard has moved and no old node has been heard from for 60 seconds.
- **Ownership claim**: the row of `tokeira_control_lease` that a process running alone holds (`single-node-claim`,
  `managed-embedded-dsql`).
- **Successor**: a process started beside a process running alone, to take its place.
- **Unresolved run**: a run whose Text value the visibility pass can't recover from verified evidence.

## Target State

What stops answering when a **fleet** is upgraded in the documented order:

| Step | What stops answering | For how long | Grows with stored data |
|---|---|---|---|
| Replacing the controllers | Nothing | — | — |
| Starting the new nodes, which add tables and columns | Nothing. Transactions that meet a schema change are retried | About 9 seconds a migration on an empty cluster | No |
| Moving the shards | Each shard, for its own move | Release, take and today's acquisition sweep. The sweep took about 24 seconds a shard with 4,700 open runs each | Yes, until `durable-deadlines-immediate-serving` removes the sweep |
| Removing the old nodes after the move | Nothing | — | — |
| The visibility pass | Nothing. Text queries match as 0.9.1 does until it ends | Not measured yet | The pass's length, never an answer |

Outside the documented order:

| What happens | Effect |
|---|---|
| New nodes are started before the controllers are replaced | They take no shard and report not ready. The old nodes keep serving |
| New nodes replace old ones one at a time | The first new node reports not ready, because there are fewer new nodes than old. The rollout halts and the old nodes keep serving |
| An old node is stopped before its shards have moved | Its shards wait as they do after a crash: until its leases lapse, 30 seconds after its last renewal, then a take and a sweep |
| The last new node is lost during the move | The shards that have moved wait for another new node. Old nodes can never take them |

What stops answering when a **process running alone** is upgraded from 0.9.x is the whole service, for the sum of:

| Part | How long | Grows with stored data |
|---|---|---|
| The old process waits for its open requests, worker polls included | Up to 60 seconds. Near zero with no waiting worker | No |
| Its drain, before it releases its claim | Usually a few seconds, 30 at most | No |
| The new process takes the claim | 250 milliseconds | No |
| The acquisition sweep, until each shard answers | 77 seconds for 32 shards with 151,000 runs to check, before the first answer. Small stores aren't measured | Yes, as above |

That is about 1 to 3 minutes. If the old process is killed or crashes before it releases its claim, the parts are 60
seconds until the claim expires, a fixed wait of 5 minutes, and the sweep: about 6 to 8 minutes. An embedded engine has
the same gap when its host is replaced.

**The point of no return** is the write that records 1.32's migrations in the ledger, just before the first marked
lease. Before it, removing 1.32 is enough and 0.9.x carries on. After it, 0.9.x refuses to start, and going back means
restoring a backup and losing what was written since.

## Evidence From Current Code

Tokeira paths are at tag `v0.9.1`, or at the campaign branch `compat/temporal-1.32` (`0633c979`) where they say "at the
tip". All of it comes from reading code, except the times, which come from live runs.

**Leases and placement**

- **Take, renew and release.** 0.9.1 takes a lease that has no owner or whose `lease_expiry` has passed, and advances
  the epoch. It refreshes, renews and releases a lease only by its own owner name (`TAKE_OVER_LEASE`, `REFRESH_LEASE`,
  `RENEW_LEASE`, `RELEASE_LEASE`, `crates/tokeira-storage/src/dsql/run_repository/leases.rs`). A node's owner name is a
  random id made at each start.
- **A process running alone releases every lease when it starts,** whoever holds it, by reading each owner and epoch
  first (`self_assign_dsql_shards`, `crates/tokeira-engine/src/lib.rs`). So a mark alone doesn't stop such a process.
  The schema ledger does, because it is checked earlier.
- **The controller offers only shards without an owner,** and spreads them over every node that has registered, whatever
  its release (`compute_desired_placement`, `crates/tokeira-controller/src/placement.rs`). It never asks a node to give
  a shard up, although nodes obey such a request (`apply_desired_placement`,
  `crates/tokeira-runtime/src/membership.rs`).
- **Controllers run side by side, and each knows only the nodes connected to it** (`LiveMembership`,
  `crates/tokeira-controller/src/membership.rs`; `shard-placement-membership` requirement 1.1).
- **A node reports its release when it registers,** in `RuntimeRegistration.version`, and nothing uses it. No message
  tells a node which release its controller runs (`proto/tokeira/internal/controller/v1/controller.proto`).
- **Writes to a run are fenced.** Each reads its lease row `FOR KEY SHARE` and checks owner and epoch (`FENCE_READ`,
  `crates/tokeira-storage/src/dsql/run_repository/mod.rs`). A process running alone writes without a fence.

**Which node a client reaches**

- **Worker polls and workflow task replies are forwarded to the right node. Other calls aren't.** A node that doesn't
  own the run's shard answers UNAVAILABLE (`ensure_local`, `crates/tokeira-edge/src/routing.rs`), and the client reaches
  the owner only when a retry arrives there. So an owner that gets no client traffic leaves its shards unanswered.
- **Readiness means "listening".** `/readyz` turns ready when the gRPC listener is bound, whatever the node owns
  (`TokeiradReadiness::mark_started`, `crates/tokeira-engine/src/observability.rs`). Nothing in 1.32's code changes that
  yet.
- **Routes can be 30 seconds old.** The controller sends one snapshot and ends the stream, and the node reconnects after
  1 to 30 seconds (`subscribe_routing`, `crates/tokeira-controller/src/connect_service.rs`;
  `crates/tokeira-edge/src/routing_cache.rs`). With no route, a node treats the run as its own (`route_workflow`,
  `crates/tokeira-edge/src/routing.rs`; the same at the tip).
- **Some calls make no ownership check,** for example activity options, pause and reset, activity replies by ID, and
  workflow options (`crates/tokeira-edge/src/workflow_service.rs`).
- **A write loads the run before it checks ownership** (`command_home`, `crates/tokeira-runtime/src/runtime/commit.rs`).
  If the run can be read, the answer is ABORTED, which clients retry. If it can't, the answer is INTERNAL, which some
  clients treat as permanent. Nothing is written in either case.

**What 0.9.1 can read**

- **State.** It reads the `TKW4` envelope and earlier, and skips a state section whose tag it doesn't know
  (`apply_state_extension`, `crates/tokeira-storage/src/codec.rs`). At the tip every close writes `TKW6`, and some open
  runs write `TKW5` or `TKW6` (`HotState`, same file). Both are refusing envelopes, and no release has written either.
- **History.** It reads `TKH2` and earlier. At the tip, a run whose worker sends its version, as the Go SDK's does, has
  `TKH3` batches.
- **Workflow task discovery stops at a run it can't read.** The error ends the page, and the next pass starts again at
  the head of the queue (`run_slice`, `crates/tokeira-runtime/src/discovery.rs`). Activity discovery skips only that run
  (`crates/tokeira-runtime/src/activity_discovery.rs`).
- **Work between shards.** The receiver reads the sender's state and one history batch. The sender reads the target's
  state. A failure is retried after 2, 4 and up to 64 seconds, and never given up
  (`crates/tokeira-runtime/src/outbound/driver.rs`).
- **Namespaces.** It reads document version 1 only, and one version 2 row fails the whole listing. At the tip every
  create or update writes version 2, and the version 1 encoder still exists (`crates/tokeira-storage/src/namespace.rs`).
- **Standalone activities have no shard.** Every node works on all of them
  (`crates/tokeira-runtime/src/chasm/rebuild.rs`).

**The schema**

- **0.9.1 looks only at the ledger.** It refuses a ledger row above V136 as `FutureSchema`, and doesn't look at the
  tables (`assess_schema_compatibility`, `crates/tokeira-storage/src/dsql/schema_compatibility.rs`). It checks once,
  when it starts. The controller and the autoscaler check nothing.
- **A migration and its ledger row are separate writes** (`crates/tokeira-storage/src/dsql/migration.rs`). One process
  migrates at a time, under a lease of its own.
- **All 136 migrations took 1,209 seconds** on an empty DSQL cluster in a live run.

**A process running alone**

- **How 0.9.1 stops.** It closes its listener, waits for open requests, cancels its background work, drains and releases
  its claim (`crates/tokeira-engine/src/lib.rs`). A worker poll lasts up to 60 seconds
  (`crates/tokeira-edge/src/long_poll.rs`). A stopping fleet node still obeys its controller until its open requests
  end.
- **How the claim changes hands.** It lasts 60 seconds. A new process tries every 5 seconds for 80 seconds, then
  refuses. Whoever takes a claim that expired waits 5 minutes before it admits work (`EXPIRED_TAKEOVER_QUIESCENCE`,
  `crates/tokeira-storage/src/dsql/control_lease.rs`; `crates/tokeira-engine/src/node_claim.rs`).

**Everything else this spec relies on**

- **Every take repairs the shard's work rows.** The sweep rewrites the rows of runs with work and walks both dispatch
  indexes before the shard answers (`sweep_shard_inner`, `crates/tokeira-runtime/src/recovery.rs`).
- **Schedules and batch operations live in the memory of one node** (`ScheduleStore`,
  `crates/tokeira-runtime/src/schedule.rs`; `BatchOperationStore`, `crates/tokeira-runtime/src/batch.rs`). A node
  answers schedule calls from its own memory. A scheduled start whose workflow belongs to another node's shard is
  recorded as failed and isn't tried again (`trigger_schedule_action`, `crates/tokeira-runtime/src/schedule.rs`).
- **1.32 refuses to start before a visibility upgrade** at the tip (`ensure_visibility_upgraded`,
  `crates/tokeira-engine/src/lib.rs`), and 0.9.1's Text matching is gone.
- **Old conversions leave markers.** They are single rows: `workflow_placement_upgrade` (V081),
  `outbound_recovery_upgrade` (V110), `chasm_backfill_marker` (V071) and `execution_visibility_attr_copy` (V091).

The behaviour this follows, from Temporal v1.32.0:

- **A newer schema is accepted:** "we only make backwards compatible schema changes"
  (`common/persistence/schema/version.go:9-31 @ v1.32.0`, called from
  `common/persistence/sql/sqlplugin/postgresql/db.go:118`).
- **Old record forms convert on read** and are written through on the next persist
  (`service/history/workflow/mutable_state_impl.go:519-533 @ v1.32.0`).
- **New persistence behaviour is switched on after a rollout,** by dynamic config: for example
  `history.enableTransitionHistory` (`common/dynamicconfig/constants.go:1888 @ v1.32.0`). Tokeira departs: durable rows
  replace dynamic config.

## Requirements

### Requirement 1: The new release upgrades the store itself

**User Story:** As an operator, I want to upgrade by deploying the new release, so that there is no upgrade command to
learn, to run in the right order or to forget.

#### Acceptance Criteria

1. THE upgrade from 0.9.x to 1.32 SHALL be done by 1.32's running processes, and SHALL NOT need an upgrade command.
2. WHILE a fleet is upgraded in the documented order, THE fleet SHALL answer for every shard, except for a shard during
   its own move.
3. IF a served store's schema is older than V136, THEN THE 1.32 process SHALL refuse to start, say that the store must
   be upgraded to 0.9.1 first, and write nothing.
4. THE upgrade documentation SHALL say for each step what stops answering, for how long, and whether that grows with
   stored data. WHERE it says that a fleet keeps answering, THE documentation SHALL also say that a process running
   alone and an embedded engine don't.

### Requirement 2: A marked lease never goes back

**User Story:** As a Tokeira developer, I want the lease row itself to keep older nodes off a moved shard, so that no
older controller, no restart and no late node can undo a move.

#### Acceptance Criteria

1. WHEN a node of 1.32 or later takes a shard's lease, THE node SHALL record its data version in the row, keep the real
   expiry in a column that 0.9.x doesn't read, and leave in `lease_expiry` a time that 0.9.x never sees pass.
2. WHEN that node renews the lease, THE node SHALL move only the real expiry.
3. WHEN that node releases the lease, THE node SHALL leave an owner name in the row, and let the real expiry pass at
   once.
4. THE node SHALL take a lease only if the lease's data version is at or below its own, and the lease has no owner or
   its expiry has passed. For a marked lease that is the real expiry.
5. EVERY take SHALL advance the epoch, except an owner's own refresh of a lease that hasn't expired. Every write of a
   fleet node to a run SHALL CONTINUE TO be fenced by owner and epoch.
6. WHILE a lease is marked, no take of 0.9.x SHALL change the row, and no refresh, renewal or release of 0.9.x SHALL
   change it unless it names the marked lease's own owner.
7. THE data version of a lease SHALL never fall.
8. THE autoscaler's leader lease SHALL NOT be marked.

### Requirement 3: The point of no return is one recorded moment

**User Story:** As an operator, I want to know exactly when going back stops being simple, so that I can still withdraw
the release before it and have a backup ready after it.

#### Acceptance Criteria

1. UNTIL 1.32's migrations are recorded in the ledger, THE store SHALL hold nothing that stops 0.9.x, and 0.9.x SHALL
   start and serve on it.
2. BEFORE any node takes a marked lease on a store from 0.9.x, THE node SHALL make sure that every migration of its
   release is recorded in the ledger.
3. WHEN those rows are recorded, 0.9.x SHALL refuse to start. Its own check does this for any migration above V136.
4. WHEN several nodes record those rows at once, or one is interrupted, THE ledger SHALL end with the same rows as if
   one node had recorded them.
5. WHEN a process is about to record them, THE process SHALL log that from now on going back means restoring a backup.
6. THE release notes and THE upgrade documentation SHALL say when that point is passed, that a backup must exist before
   it, and that writes made after the backup are lost by a restore.

### Requirement 4: The schema grows while the older release serves

**User Story:** As an operator, I want the new release to add its tables and columns while the old one serves, so that a
schema change adds nothing to the time that a shard or a process is silent.

#### Acceptance Criteria

1. WHEN a 1.32 node or process starts on a served store at V136, THE process SHALL prepare the migrations that are
   missing, before it takes a claim or a lease or registers with a controller.
2. EVERY prepared migration SHALL only add: a table, a nullable column, or an index.
3. THE process SHALL record a prepared migration in a table of its own, and SHALL NOT record it in the ledger.
4. WHILE migrations are prepared and not in the ledger, 0.9.x SHALL start and serve.
5. WHEN several processes start together, THE store SHALL let one prepare at a time. WHEN one is interrupted, THE next
   SHALL continue from the first migration that is missing.
6. A release SHALL NOT build an index over a table that can already hold rows, unless nothing in that release needs the
   index before it is built.
7. WHEN `tkr schema setup` runs on a served store from an older release, THE command SHALL prepare the migrations and
   leave the ledger as it is, and say that the first shard to move records them.
8. WHERE an embedded engine is configured with `DsqlMigrationPolicy::ValidateOnly`, THE engine SHALL refuse to start on
   a store that lacks its migrations, and write nothing.
9. WHEN a store is empty, THE schema SHALL CONTINUE TO be created as today, ledger rows included, and THE upgrade SHALL
   count as finished from the start.
10. THE 1.32 release SHALL NOT drop a table, a column or an index. A later release SHALL drop one only after its own
    upgrade is finished.

### Requirement 5: The controller moves shards one way

**User Story:** As an operator, I want the controller to move every shard to the new nodes in one sweep, so that
releases are mixed for minutes and no new node is left to carry the whole load.

#### Acceptance Criteria

1. WHEN a node of 1.32 or later registers, THE node SHALL report its data version. A node that reports none SHALL count
   as an old node.
2. THE controller SHALL record in the store each node that is connected to it, with its data version and the time, by
   the store's clock, at which it was last heard from.
3. EVERY controller SHALL take its decisions about the move from those rows and the lease rows, so that controllers
   running side by side decide alike.
4. WHILE no lease is marked and the store shows fewer live new nodes than live old nodes, THE controller SHALL offer no
   shard to a new node, and SHALL place shards on the old nodes as 0.9.1's controller does.
5. WHEN the store has shown at least as many live new nodes as live old nodes for 30 seconds, or a live old node is lost
   in that time, or no old node is live, THE controller SHALL begin the move.
6. WHEN the move has begun, THE controller SHALL offer shards to new nodes only, until every shard has moved, and SHALL
   NOT go back.
7. THE controller SHALL ask an old node to give up a shard only when the shard's next owner has a place free among the
   shards it takes at once.
8. WHEN a shard is given up or its lease lapses during the move, THE controller SHALL offer it to its next owner within
   250 milliseconds.
9. IF an old node is stopped or lost while it owns shards, THEN THE controller SHALL offer them to new nodes once their
   leases have lapsed, as `controller-silent-node` requires for any lost node.

### Requirement 6: A new node takes nothing from an older controller

**User Story:** As an operator, I want a new node to wait for the new controllers, so that starting things in the wrong
order can't pass the point of no return.

#### Acceptance Criteria

1. BEFORE a node of 1.32 or later registers, THE node SHALL ask the controller for its data version.
2. IF the controller can't answer, or answers with a version below the node's, THEN THE node SHALL NOT register, SHALL
   take no shard, and SHALL report not ready with the reason that the controllers must be replaced first.
3. WHILE that lasts, THE node SHALL keep asking.
4. IF a controller that hasn't given its data version offers the node a shard, THEN THE node SHALL refuse the offer and
   close the connection.

### Requirement 7: Clients can reach a shard as soon as it has moved

**User Story:** As a client of a fleet, I want my calls to reach the new owner of a shard, so that a move costs me a few
retries and not the length of the rollout.

#### Acceptance Criteria

1. WHILE the store shows fewer live new nodes than live old nodes and no lease is marked, THE new nodes SHALL report not
   ready, and give both counts as the reason.
2. WHEN there are enough new nodes, THE new nodes SHALL report ready, so that a load balancer sends them clients before
   the first shard moves.
3. THE upgrade documentation SHALL say that the old nodes must stay until the new release reports that every shard has
   moved, that up to twice the nodes run in that time, and what a platform that removes them earlier costs.
4. WHEN a shard's owner changes, THE controller SHALL send the change on every open routing stream at once.
5. WHILE a shard is between owners, THE controller SHALL name its next owner in the routes, so that an old node answers
   UNAVAILABLE and doesn't treat the shard's runs as its own.
6. WHILE no upgrade is under way, THE node's readiness SHALL CONTINUE TO mean what it means today.

### Requirement 8: The operator sees where the upgrade stands

**User Story:** As an operator, I want the new release to tell me what it is waiting for and how far it has got, so that
I know when to act without running a command.

#### Acceptance Criteria

1. THE nodes and THE controller SHALL export as metrics the number of shards, the number of shards that have moved, and
   whether the upgrade is finished.
2. WHILE an upgrade is under way, THE readiness answer SHALL say what is awaited: new controllers, more new nodes, or
   the shards that haven't moved.
3. THE process SHALL log when it prepares the schema, when it passes the point of no return, when every shard has moved,
   and when the upgrade is finished.
4. WHEN every shard has moved, THE log SHALL say that the old nodes can be removed.

### Requirement 9: Old nodes can read moved runs

**User Story:** As a Tokeira developer, I want an old node to be able to read a moved run's state, so that work between
shards and task discovery go on while releases are mixed.

#### Acceptance Criteria

1. THE 1.32 release SHALL store every new part of a run's state in optional state sections, and SHALL NOT write a
   refusing envelope for state.
2. WHEN 0.9.1's decoder reads a state that 1.32 wrote, THE decoder SHALL return the state without the new sections.
   Requirement 12 holds back the values that have no 0.9.1 form, and a buffered event of a new kind is the one
   exception.
3. WHERE a state derives a workflow task row, THE state SHALL be one that 0.9.1's decoder reads, so that no run can stop
   an old node's task discovery.
4. THE 1.32 release SHALL write new forms of history events at once.
5. THE 1.32 release SHALL read every form that 0.9.x wrote.
6. WHEN a 1.32 node has taken a shard, THE shard's work rows SHALL be the ones that 1.32 derives from each run's state,
   whatever 0.9.1 had written.

### Requirement 10: Work between shards is late and never lost

**User Story:** As a workflow developer, I want child starts, child results, signals and cancels to arrive while
releases are mixed, so that an upgrade never loses work.

#### Acceptance Criteria

1. IF an old node can't read what it needs to deliver or accept work from another shard, THEN THE work SHALL stay stored
   and be tried again until it is done.
2. WHEN the shards on both sides have moved, THE owner of the sending shard SHALL try waiting work again within 5
   seconds, and SHALL NOT wait for its retry interval of up to 64 seconds.
3. THE upgrade SHALL NOT make any work take effect twice.

### Requirement 11: Clients get answers they can retry

**User Story:** As a client, I want a node that can't serve my call to say so in a way that I retry, so that an upgrade
never looks like a permanent failure.

#### Acceptance Criteria

1. WHEN a call names a run on a shard that the node doesn't own, THE 1.32 node SHALL answer UNAVAILABLE before it loads
   the run.
2. IF a 1.32 node reads a stored form that it doesn't know, THEN THE node SHALL answer UNAVAILABLE and write nothing.
3. IF a 1.32 fleet node has no route for a run's shard and doesn't own the shard, THEN THE node SHALL answer
   UNAVAILABLE.
4. A process running alone SHALL CONTINUE TO treat every shard as its own.
5. THE upgrade documentation SHALL say that while releases are mixed, an old node can answer INTERNAL to a history read
   of a moved run, for up to 30 seconds after the controllers are replaced.

### Requirement 12: Shared data waits until the upgrade is finished

**User Story:** As an operator, I want data that every node reads to keep its older form until no old node is left, so
that one write from a new node can't stop the old ones.

#### Acceptance Criteria

1. THE upgrade of a fleet SHALL be finished when both of these hold: every shard's lease is marked with the new data
   version, and no controller has heard from an old node for 60 seconds.
2. ONLY a controller that has itself been running for at least 60 seconds SHALL judge the second fact.
3. THE upgrade of a process running alone SHALL be finished when it holds the ownership claim and every shard's lease is
   marked.
4. WHEN the upgrade is finished, THE release SHALL record that once, in a row guarded by compare-and-swap, and SHALL
   never withdraw it.
5. WHILE the upgrade isn't finished, THE 1.32 release SHALL write namespace documents in version 1.
6. WHILE the upgrade isn't finished, THE 1.32 release SHALL refuse to deprecate a namespace, to start a standalone
   activity with a start delay, to remove a search attribute, and to set a one-time versioning override.
7. EACH of those refusals SHALL be UNAVAILABLE, and say that the upgrade isn't finished.
8. WHILE the upgrade isn't finished, THE 1.32 release SHALL record a workflow task failure that a worker reports with
   the cause that 0.9.1 records for it.
9. WHEN the upgrade is finished, THE nodes SHALL use the new forms within 5 seconds, without a restart.

### Requirement 13: Visibility is rebuilt while serving

**User Story:** As an operator, I want visibility rebuilt in the background, so that a better index never holds back a
start.

#### Acceptance Criteria

1. THE start check `ensure_visibility_upgraded` SHALL be removed, and no start SHALL refuse a store because of
   visibility.
2. THE 1.32 projector SHALL write complete entries, ordered words included, from its first write.
3. WHILE the marker `visibility_text_unicode61_d2_v1` is incomplete, THE query compiler SHALL match Text as 0.9.1 does.
4. WHEN every shard's lease is marked, THE visibility pass SHALL start in the background, on the node that holds shard
   0.
5. FOR each published run, THE pass SHALL recover a missing Text value from the run's state at the published version, or
   from a matching pending entry, and write the run's ordered words.
6. THE pass SHALL read in the `Projection` connection class with a fixed number of runs in flight, keep its position in
   its marker row by compare-and-swap, and resume from it after a restart.
7. IF a run's published version moves while the pass works on it, THEN THE pass SHALL accept the newer publication.
8. WHEN the pass has reached every run, THE pass SHALL mark its marker complete, and THE query compiler SHALL switch to
   the new matching within 5 seconds.
9. THE stopped `tokeirad storage visibility-upgrade` apply SHALL be removed.

### Requirement 14: Unresolved runs are listed and fixed one at a time

**User Story:** As an operator, I want a damaged run to cost only its own Text matches, so that one bad record never
holds back the store.

#### Acceptance Criteria

1. IF the pass can't recover a run's Text value from verified evidence, THEN THE pass SHALL record the run and the
   reason, and carry on.
2. THE pass SHALL NOT invent, blank or guess a value.
3. WHILE a run is unresolved, THE run SHALL CONTINUE TO appear in lists and match every predicate that isn't on Text.
4. WHEN an unresolved run changes, THE projector's complete entry SHALL resolve it, and its record SHALL be removed.
5. THE `tokeirad storage visibility-upgrade` command SHALL offer `status`, listing the count and the unresolved runs,
   and a `repair` plan and apply for named runs only, each fenced by the run's published version.

### Requirement 15: A process running alone has a short gap, plainly stated

**User Story:** As an operator running Tokeira as one process, I want the gap of an upgrade to be known and as short as
0.9.x allows, so that I can plan for it.

#### Acceptance Criteria

1. THE upgrade documentation and THE release notes SHALL say that the whole service is silent while a process running
   alone or an embedded engine is replaced, give each part of the gap and its length, and say that 0.9.x can't be asked
   to hand over.
2. WHEN a process is started as a successor, THE process SHALL connect, prepare the schema and warm up while the old
   process serves, without taking the claim or a lease.
3. WHILE a successor waits, THE successor SHALL try to take the claim every 250 milliseconds, SHALL NOT give up, and
   SHALL say that it is waiting for the old process to stop.
4. WHEN a successor is prepared, THE successor SHALL listen and report ready, so that a platform that waits for the new
   process can stop the old one, and SHALL answer UNAVAILABLE for each shard that it hasn't recovered.
5. WHEN the successor holds the claim, THE successor SHALL record the ledger rows, take the leases, and answer for each
   shard as soon as that shard is recovered.
6. WHILE another process holds the claim, a process that wasn't started as a successor SHALL CONTINUE TO refuse after
   its acquire window, so that an accidental start doesn't upgrade a store in use.
7. WHEN a claim expired without a release, THE process that takes it SHALL CONTINUE TO wait 5 minutes before it admits
   work.
8. THE upgrade documentation SHALL tell the operator to allow the old process at least 100 seconds to stop, and what a
   kill before that costs.
9. THE upgrade documentation SHALL say that starting 1.32 on a store that no process is using upgrades it, with no
   further question, and that a process running alone takes every shard of the store it is given, a fleet's included.
10. THE embedded engine SHALL offer the same steps as calls: `Engine::prepare_successor` and `take_over`.

### Requirement 16: 1.32 hands over when it is asked

**User Story:** As an operator running Tokeira as one process, I want the upgrade after 1.32 to have a gap of seconds,
so that the long wait for open polls happens once.

#### Acceptance Criteria

1. WHEN a successor finds the claim held by a process of 1.32 or later, THE successor SHALL write a handover request on
   the claim row.
2. WHEN a process of 1.32 or later sees a handover request on its next renewal, or is asked to stop, THE process SHALL
   stop admitting work, end its open worker polls with an empty answer, drain its commits for at most 5 seconds, close
   its listener and release the claim.
3. AT most one process SHALL admit work at any time.

### Requirement 17: Schedules and batch operations of 0.9.x end with their process

**User Story:** As an operator, I want to be told before I begin that 0.9.x's schedules and running batch operations
won't survive, so that I can save them and create them again.

#### Acceptance Criteria

1. BEFORE its first step, THE upgrade documentation SHALL say that schedules and running batch operations held in the
   memory of a 0.9.x process end with that process, as they do at any restart of it, and that no backup holds them.
2. THE documentation SHALL have the operator save the definition of every schedule in every namespace before the
   upgrade, with calls made to each 0.9.x node directly, because a node knows only its own.
3. THE documentation SHALL have the operator create the schedules again after the last 0.9.x process has stopped, and
   SHALL say why not earlier: a 0.9.x node goes on starting workflows from its own copy.
4. THE documentation SHALL say that a 0.9.x node can't start a scheduled workflow on a moved shard and that this start
   is lost, that times missed before a schedule is created again aren't caught up by themselves, and how to start them
   with a backfill.
5. THE documentation SHALL say that a batch operation that is cut short leaves the runs it has reached changed, and that
   a repeated one can act on those runs again.
6. THE 1.32 release SHALL NOT read schedules or batch operations from a 0.9.x process.

### Requirement 18: The conversions from before 0.7.0 are retired

**User Story:** As a Tokeira developer, I want the conversions that every 0.9.x store has completed removed, so that no
start carries one.

#### Acceptance Criteria

1. THE 1.32 release SHALL NOT contain the execution-home placement conversion, the CHASM current-pointer backfill or its
   fallback read, the outbound recovery cutover, or the visibility attribute copy.
2. WHEN a 1.32 process starts, THE process SHALL check, in a fixed number of single-row reads, that the store is empty
   or that the placement, outbound recovery, CHASM backfill and visibility copy markers are all complete.
3. IF that check fails, THEN THE process SHALL refuse to start, say that the store must be upgraded through 0.9.1 first,
   and write nothing.
4. THE `tokeirad storage outbound-recovery` command and `docs/operations/outbound-recovery-cutover.md` SHALL be removed.

### Requirement 19: Later upgrades follow the same path

**User Story:** As a Tokeira developer, I want the upgrade after 1.32 to work the same way, so that every release rests
on one mechanism.

#### Acceptance Criteria

1. A release that stores anything its predecessor can't read, or adds a migration, SHALL raise the data version by one,
   and SHALL list each new form in its spec.
2. A release that does neither SHALL keep the data version, so that a fleet can move to it and back freely.
3. WHEN a release raises the data version, Requirements 2 to 12 SHALL hold for it, with the release before it in the
   place of 0.9.x.
4. IF the upgrade to the data version before its own isn't finished, THEN a process SHALL refuse to start and name that
   upgrade.
5. THE test suite SHALL read what the release writes with the previous release's own decoders, and SHALL fail when a new
   form isn't in the list.

### Requirement 20: The rules that rest on DSQL are proven first

**User Story:** As a Tokeira developer, I want what this design expects of DSQL shown on a live cluster before other
work relies on it, so that the design rests on evidence.

#### Acceptance Criteria

1. THE implementation SHALL show, on a throwaway cluster deleted afterwards, that no statement of 0.9.1's lease code
   changes a marked lease under an owner name other than its own, in any order with a 1.32 take, renewal and release.
2. THE implementation SHALL show there that a write fenced by the epoch from before a take fails after it.
3. THE implementation SHALL show there that `v0.9.1` binaries start and serve while 1.32's migrations are being prepared
   and afterwards, and how many of their transactions are retried.
4. THE results SHALL be recorded in the design before any later task relies on them.

### Requirement 21: The upgrade is proven from a real 0.9.1

**User Story:** As the owner of the release, I want the whole upgrade run from real 0.9.1 processes before 1.32 ships,
so that its first run isn't on an operator's data.

#### Acceptance Criteria

1. BEFORE 1.32 is released, THE implementation SHALL upgrade, on throwaway clusters deleted afterwards, a fleet of three
   `v0.9.1` nodes under load, and a `v0.9.1` process running alone, each on a store that `v0.9.1` filled.
2. THE fleet's store SHALL hold at least 100,000 runs, open and closed, in several namespaces, with timers, activities,
   children across shards, updates, continue-as-new chains and Text values, including a run whose visibility needs
   repair.
3. THE proof SHALL record how long each shard didn't answer, how long the move took, how long each background pass took,
   and each part of the gap of the process running alone. THE upgrade documentation SHALL give those times with the size
   of the store.
4. AFTER the upgrade, runs that 0.9.1 started SHALL complete under 1.32, their histories SHALL read back unchanged, and
   no work between shards SHALL be missing or doubled.
5. THE proof SHALL make each mistake that the Target State lists, and check its effect: new nodes before the
   controllers, one node at a time, an old node stopped early, a `v0.9.1` node restarted during the move, a second
   controller, and a process running alone that is killed.
6. THE proof SHALL withdraw 1.32 before the point of no return and show that 0.9.1 carries on, and SHALL restore a
   backup after it and show that 0.9.1 serves it.

### Requirement 22: Nothing else changes

**User Story:** As a Tokeira developer, I want this work confined to how upgrades run, so that nothing a client sees
changes once an upgrade is finished.

#### Acceptance Criteria

1. WHEN the upgrade is finished and the visibility pass has completed, THE public API SHALL behave as Temporal v1.32.0
   does for the same execution lineage.
2. THE kernel SHALL NOT change.
3. THE marks, the node sightings, the prepared migrations, the finished record and the handover SHALL be durable rows,
   and SHALL NOT be system workflows or dynamic configuration.
4. EVERY time and count in these requirements SHALL be a constant.
