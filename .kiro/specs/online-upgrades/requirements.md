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

- the marks on leases and ownership claims that make the move one way, and the controller that moves the shards;
- schema additions made while the older release serves;
- run data that older nodes can still read, and answers that clients can retry while releases are mixed;
- shared data, held in its older form until the upgrade is finished;
- the background visibility pass;
- the gap, and the handover, of a process running alone or an embedded engine;
- retiring the conversions that exist only for stores from before 0.7.0.

Out of scope:

- how a shard is taken over, which `durable-deadlines-immediate-serving` changes. Until then each move pays today's
  acquisition sweep;
- offering a lost node's shards again, which the `controller-silent-node` spec owns. This work brings it into the 1.32
  line first;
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
- **Places free**: how many more shards a new node can recover now, out of the ten that it recovers at once, or out of
  one while its last take is a failed one. A place is taken from the moment a shard is about to be offered until the
  node names the outcome of that offer.
- **Failing shard**: a shard, marked or not, whose last take failed and which no node, old or new, has served since. A
  take fails when the node can't get the lease or can't finish the recovery. A take that is refused because another node
  holds the shard, or that a drain or a stop refuses or ends, hasn't failed.
- **Moved shard, moved run**: a shard whose lease is marked, and a run on it.
- **The move**: the time from the first marked lease to the last.
- **Schema ledger**: the `schema_version` and `schema_compatibility` rows that every release checks when it starts.
- **Prepared migration**: one whose table, column or index exists, and which the ledger doesn't show yet.
- **State section**: an optional, tagged part of a run's stored state. A reader skips a tag it doesn't know.
- **Refusing envelope**: a version tag on stored bytes that makes an older release refuse all of them.
- **Finished**: said of an upgrade when every shard has moved, none is free or failing, and no old node has been heard
  from for 60 seconds.
- **Ownership claim**: the row of `tokeira_control_lease` that a process running alone holds: `tokeirad-owner` for a
  `tokeirad`, `embedded-owner` for an embedded engine (`single-node-claim`, `managed-embedded-dsql`).
- **Marked claim**: an ownership claim in a form that 0.9.x reads as held by another process, always.
- **Successor**: a process started beside a process running alone, to take its place.
- **Unresolved run**: a run whose Text value the visibility pass can't recover from verified evidence.

## Target State

What stops answering when a **fleet** is upgraded in the documented order:

| Step | What stops answering | For how long | Grows with stored data |
|---|---|---|---|
| Replacing the controllers | Nothing | — | — |
| Starting the new nodes, which add tables and columns | Nothing. Transactions that meet a schema change are retried | About 9 seconds a migration on an empty cluster | No |
| Moving the shards | Each shard, for its own move | Release, at most 250 milliseconds until the pass that offers it, one commit that reserves its place, take, and today's acquisition sweep. The sweep took about 24 seconds a shard with 4,700 open runs each | Yes, until `durable-deadlines-immediate-serving` removes the sweep |
| Removing the old nodes after the move | Nothing | — | — |
| The visibility pass | Nothing. Text queries match as 0.9.1 does until it ends | Not measured yet | The pass's length, never an answer |

Outside the documented order:

| What happens | Effect |
|---|---|
| New nodes are started before the controllers are replaced | They take no shard and report not ready. The old nodes keep serving |
| New nodes replace old ones one at a time | The first new node reports not ready, because there are fewer new nodes than old. The rollout halts and the old nodes keep serving |
| New nodes are started while a process running alone serves the store | They take no shard, report not ready and name that process. It keeps serving |
| An old node stays connected to a controller of the older release | Its shards don't move, and it goes on serving them. After a minute the new nodes name the shards and the node |
| An old node is stopped before its shards have moved | Its shards wait as they do after a crash: until its leases lapse, 30 seconds after its last renewal, then a take and a sweep |
| One new node can't recover shards, for example because its host can't reach DSQL | It gets one shard at a time. Each that fails goes to another new node, so that shard is silent for one failed try more, and for 30 seconds more if the node can't release the lease. If the node worked before it began to fail, up to ten shards that were given up or taken for it wait like that once |
| No new node can recover a certain shard | That shard answers nothing until its data or the release is repaired. No other shard is asked for, so the rest stay where they are and are served. After a minute the new nodes name the shard, the last node that tried and the error. If 1.32 can't recover any shard of the store, that is one shard for each new node |
| A new node is lost or stopped during the move | Up to ten shards that were given up or taken for it wait for places on the other new nodes, about one more sweep. If it was lost, those that it had taken wait for its leases to lapse first |
| A 1.32 controller's host is lost during the move | Up to ten shards for each new node connected to it may have been given up already. They wait until those nodes have noticed and connected to another controller, about 15 to 20 seconds if the controllers' address leads to one by then, and then for their own move. No other shard is asked for in that time |
| The last new node is lost during the move | The shards that have moved wait for another new node. Old nodes can never take them |
| A 0.9.x process running alone is started or is waiting when the first shard moves | It refuses. A `tokeirad` that was already waiting for its claim does so after at most 80 seconds |

While no node and no controller is lost or stopped, a shard is silent for its own move only. A new node recovers one
shard first, and then up to ten side by side. An old node is asked for a shard only when a new node has a place for it.
Until then the shard stays where it is and is served. A loss, a stop or a failed take in the middle can make shards wait
as the table says. The first shard of each node goes alone, which makes the move about one sweep longer and no shard
more silent.

Until the upgrade is finished, 1.32 also refuses a few calls with an answer that clients retry (Requirement 12.6). A
fleet's upgrade is finished about a minute after its last old node has gone, so old nodes that are left running keep
those calls refused. For a process running alone it is finished once it holds every shard.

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

Two things come before that gap. Behind a load balancer, a successor that is ready gets a share of the calls while the
old process still serves, and answers UNAVAILABLE, so those calls are retried and take longer. And on one host the two
processes need ports of their own. Where there is only one port, the old process has to stop first, and the start of the
new one adds to the gap.

**The point of no return** is the write that records 1.32's migrations in the ledger and marks both ownership claims,
just before the first marked lease. Before it, removing 1.32 is enough and 0.9.x carries on. After it, no 0.9.x process
can start serving, and going back means restoring a backup and losing what was written since.

## Evidence From Current Code

Tokeira paths are at tag `v0.9.1`, or at the campaign branch `compat/temporal-1.32` (`0633c979`) where they say "at the
tip". All of it comes from reading code, except the times, which come from live runs.

**Leases and placement**

- **Take, renew and release.** 0.9.1 takes a lease that has no owner or whose `lease_expiry` has passed, and advances
  the epoch. It refreshes, renews and releases a lease only by its own owner name (`TAKE_OVER_LEASE`, `REFRESH_LEASE`,
  `RENEW_LEASE`, `RELEASE_LEASE`, `crates/tokeira-storage/src/dsql/run_repository/leases.rs`). A node's owner name is a
  random id made at each start.
- **A process running alone releases every lease when it starts,** whoever holds it, by reading each owner and epoch
  first (`self_assign_dsql_shards`, `crates/tokeira-engine/src/lib.rs`). So a mark on the lease alone doesn't stop such
  a process. Its ownership claim has to.
- **The controller offers only shards without an owner,** and spreads them over every node that has registered, whatever
  its release (`compute_desired_placement`, `crates/tokeira-controller/src/placement.rs`). It never asks a node to give
  a shard up, although nodes obey such a request (`apply_desired_placement`,
  `crates/tokeira-runtime/src/membership.rs`).
- **Controllers run side by side, and each knows only the nodes connected to it** (`LiveMembership`,
  `crates/tokeira-controller/src/membership.rs`; `shard-placement-membership` requirement 1.1).
- **A node reports its release when it registers,** in `RuntimeRegistration.version`, and nothing uses it. No message
  tells a node which release its controller runs (`proto/tokeira/internal/controller/v1/controller.proto`).
- **A node reads its next message only when the last one is done.** Its stream loop waits for every take and sweep of a
  directive, and sends no heartbeat meanwhile. A refused take ends the stream, and the wait before the next one doubles
  up to 30 seconds and never starts again. A node gives shards up one after another (`run_stream`,
  `apply_desired_placement`, `crates/tokeira-runtime/src/membership.rs`; the same loop at the tip and at `a721223f`).
- **A node whose stream ends without an error never connects again** (`MembershipClient::run`, same file; the same at
  the tip and at `a721223f`). Today's controller never ends one that way. It waits for open streams when it stops
  (`serve_with_graceful_shutdown`, `apps/tokeira-controller/src/main.rs`), and they never end, so it runs until the
  platform kills it and the node sees a broken connection.
- **A node doesn't notice a controller whose host has gone silent.** It connects without a ping
  (`HttpClient::plaintext`, `crates/tokeira-runtime/src/membership.rs` and `crates/tokeira-edge/src/routing_cache.rs`;
  the same at the tip), and only the controller pings, from `a721223f` on (`MEMBERSHIP_KEEPALIVE_INTERVAL`,
  `apps/tokeira-controller/src/main.rs`). A 0.9.1 node opens a new routing stream every 1 to 30 seconds, because its
  controller ends each one. On a stream that stays open it only reads, so it would wait there until it is stopped.
- **A drain releases the shards that the node owns at that moment** (`apply_drain`,
  `crates/tokeira-runtime/src/membership.rs`), and a take doesn't look at it. That is safe today because the loop
  handles one directive after the other. A draining node refuses starts, signals and the like for the shards it has
  (`crates/tokeira-runtime/src/runtime/commit.rs`), and nothing asks it for a shard again.
- **A failed take costs a node its place in the fleet.** It ends the node's stream (`apply_desired_placement`,
  `crates/tokeira-runtime/src/membership.rs`), and the controller stops offering shards to a node without one. If the
  stream stayed, the same node would be picked again: placement takes the shard's number modulo the number of nodes
  (`compute_desired_placement`, `crates/tokeira-controller/src/placement.rs` at `a721223f`).
- **A failed recovery doesn't release the lease.** The node forgets the shard and stops renewing (`AcquisitionCleanup`,
  `crates/tokeira-runtime/src/runtime/membership.rs`), so the shard waits 30 seconds for the lease to lapse.
- **With `controller-silent-node`, a lease row with an owner counts as owned** until it has stood unchanged for 30
  seconds, whatever its expiry says (`LapseWatch`, `crates/tokeira-controller/src/placement.rs` at `a721223f`).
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
  `crates/tokeira-edge/src/routing.rs`; the same at the tip). A node that is told "not the owner" drops that shard's
  route (`invalidate_bundle`, `crates/tokeira-edge/src/routing_cache.rs`).
- **Some calls make no ownership check,** for example activity options, pause and reset, activity replies by ID, and
  workflow options (`crates/tokeira-edge/src/workflow_service.rs`).
- **A write loads the run before it checks ownership** (`command_home`, `crates/tokeira-runtime/src/runtime/commit.rs`).
  If the run can be read, the answer is ABORTED, which clients retry. If it can't, the answer is INTERNAL, which some
  clients treat as permanent. Nothing is written in either case.

**What 0.9.1 can read**

- **State.** It reads the `TKW4` envelope and earlier, and skips a state section whose tag it doesn't know
  (`apply_state_extension`, `crates/tokeira-storage/src/codec.rs`). At the tip every close writes `TKW6`, and some open
  runs write `TKW5` or `TKW6` (`HotState`, same file). Both are refusing envelopes, and no release has written either.
- **Payload metadata.** It decodes each value as text, so one value that isn't UTF-8 makes it refuse the whole record.
  At the tip a value is kept as bytes (`crates/tokeira-types/src/payload.rs`). Payloads sit in a run's state (memo,
  heartbeat details, last failure, last result, signal input), in a projection entry and a visibility row (the memo),
  and in a worker deployment (version metadata, compute configuration). One such projection entry stops its partition,
  and one such row fails the whole list (`decode_projection_rows`, `crates/tokeira-storage/src/dsql/projection_log.rs`;
  `row_to_execution`, `crates/tokeira-projection/src/dsql_store.rs`). 0.9.1 itself replaces such bytes with replacement
  characters when it accepts the payload (`payload_to_domain`, `crates/tokeira-proto/src/conversions/common.rs`).
- **Versioning overrides.** It refuses a state that holds one of the two kinds the tip adds: one-time, and pinned with a
  behaviour the server doesn't recognise (`VersioningOverride`, `crates/tokeira-kernel/src/state.rs` at the tip).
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
- **Standalone activities have no shard.** Every node works on all of them, and writes them back
  (`crates/tokeira-runtime/src/chasm/rebuild.rs`, `crates/tokeira-runtime/src/chasm/engine.rs`). The tip writes a
  failure to a new field, tag 45, and clears the one that 0.9.1 reads, tag 24. 0.9.1 then answers with the message
  alone, and drops every field it doesn't know, tags 41 to 47, when it writes the activity back
  (`crates/tokeira-chasm-activity/src/state.rs` and `statemachine.rs`, both releases).
- **Worker deployments.** It reads one that the tip wrote, and drops the suffix with per-queue routes and the public
  conflict token when it writes the deployment back. It does the same to the last provider check of a compute controller
  (`crates/tokeira-storage/src/dsql/codec.rs`, both releases).
- **Schedules and batch operations.** 1.32 stores them in SQL tables of their own, which 0.9.1 never reads, so they
  can't stop its start.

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
- **How the claim changes hands.** It lasts 60 seconds. A new `tokeirad` tries every 5 seconds for 80 seconds, then
  refuses. An embedded engine tries once and refuses. Whoever takes a claim that expired waits 5 minutes before it
  admits work (`EXPIRED_TAKEOVER_QUIESCENCE`, `crates/tokeira-storage/src/dsql/control_lease.rs`;
  `crates/tokeira-engine/src/node_claim.rs`; `acquire_embedded_ownership`, `crates/tokeira-engine/src/lib.rs`).
- **The ledger is checked before the claim, and not again.** So a `tokeirad` that is waiting for the claim when the
  ledger changes would still take a claim that is released to it, then every lease, and serve
  (`check_distributed_schema` and `take_node_claim`, `crates/tokeira-engine/src/lib.rs`).
- **A held claim** is a row with an owner whose `expires_at` hasn't passed (`acquisition_outcome`,
  `crates/tokeira-storage/src/dsql/control_lease.rs`). A fleet doesn't look at it. A process running alone doesn't renew
  its leases, so 30 seconds after its start they look abandoned, although it goes on writing.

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
3. WHEN that node releases the lease, THE node SHALL leave an owner name in the row, clear its endpoint, and set the
   real expiry to one fixed past date. EVERY reader of 1.32 SHALL take that date to mean that the lease is free now, so
   that no clock and no waiting is involved.
4. THE node SHALL take a lease only if the lease's data version is at or below its own, and the lease has no owner or
   its expiry has passed. For a marked lease that is the real expiry.
5. EVERY take SHALL advance the epoch, except an owner's own refresh of a lease that hasn't expired. Every write of a
   fleet node to a run SHALL CONTINUE TO be fenced by owner and epoch.
6. WHILE a lease is marked, no 0.9.x process SHALL change the row. The row itself SHALL refuse every take of 0.9.x, and
   every refresh, renewal and release under another owner's name. Criterion 10 SHALL keep out the one 0.9.x process that
   releases leases under the owner names it reads: one running alone.
7. THE data version of a lease SHALL never fall.
8. THE autoscaler's leader lease SHALL NOT be marked.
9. WHEN 1.32 records its migrations in the ledger, THE same transaction SHALL mark both ownership claims,
   `tokeirad-owner` and `embedded-owner`: an owner name that is never cleared again, an `expires_at` that 0.9.x never
   sees pass, and the real expiry and the data version in columns that 0.9.x doesn't read.
10. WHILE a claim is marked, no 0.9.x process SHALL take it, and a process that passed its schema check before the
    ledger changed SHALL be refused like any other. A process of 1.32 or later SHALL take it only if its data version is
    at or below the process's own.
11. WHILE another process holds either ownership claim, and for 5 minutes after either has expired without a release,
    1.32 SHALL NOT record the ledger, and so SHALL take no marked lease.
12. THE 1.32 release SHALL treat the two ownership claims as one: a process running alone SHALL take its own only while
    no other process holds either.

### Requirement 3: The point of no return is one recorded moment

**User Story:** As an operator, I want to know exactly when going back stops being simple, so that I can still withdraw
the release before it and have a backup ready after it.

#### Acceptance Criteria

1. UNTIL 1.32's migrations are recorded in the ledger, THE store SHALL hold nothing that stops 0.9.x, and 0.9.x SHALL
   start and serve on it. An ownership claim that 1.32 takes and releases before then SHALL keep the form of 0.9.x.
2. BEFORE any node takes a marked lease on a store from 0.9.x, THE node SHALL make sure that every migration of its
   release is recorded in the ledger.
3. WHEN those rows are recorded, 0.9.x SHALL refuse to start. Its own check does this for any migration above V136, and
   the marked claims do it for a process running alone that had already passed the check.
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

### Requirement 5: Shards move one way, side by side

**User Story:** As an operator, I want the controllers to move every shard to the new nodes in one sweep, several at a
time, so that releases are mixed for minutes, no new node is left to carry the whole load, and no shard waits behind
another.

#### Acceptance Criteria

1. WHEN a node of 1.32 or later registers, THE node SHALL report its data version. A node that reports none SHALL count
   as an old node.
2. THE controller SHALL record in the store each node that is connected to it, with its data version, its places free,
   and the time, by the store's clock, at which it was last heard from. WHILE shards move, THE controller SHALL do so
   with each heartbeat, and a new node SHALL send one at least every 5 seconds. A record from an earlier stream of a
   node SHALL NOT replace one from a later stream, and the time SHALL never go back.
3. EVERY controller SHALL take its decisions about the move from those rows and the lease rows, read in one snapshot, so
   that controllers running side by side decide alike.
4. WHILE no lease is marked, and the store shows fewer live new nodes than live old nodes or an ownership claim that
   Requirement 2.11 waits for, THE controller SHALL offer no shard to a new node, and SHALL place shards on the old
   nodes as 0.9.1's controller does.
5. WHEN neither has been so for 30 seconds, or a live old node is lost in that time, or no old node is live, THE
   controller SHALL begin the move, unless such a claim is held.
6. WHEN the move has begun, THE controller SHALL offer shards to new nodes only, until every shard has moved, and SHALL
   NOT go back.
7. THE controller SHALL ask each old node that it hears to give up a shard only when the shard's next owner has a place
   free, whichever controller hears that next owner. Only the places of a node that was heard from in the last 10
   seconds SHALL count. FOR a new node that hasn't recovered a shard since it started, THE controller SHALL ask for one
   shard at a time. WHILE any shard is failing, or has been free for more than 2 seconds, THE controller SHALL ask for
   no other.
8. WHEN a shard is given up or its lease lapses during the move, THE controller that hears its next owner SHALL offer it
   to that node within 250 milliseconds. IF the shard is still free after 2 seconds, THEN every controller SHALL offer
   it to a new node of its own with a place free. At any other time, THE controller SHALL offer a shard that was given
   up on its next pass. When a take has failed, Requirements 5.17 and 5.18 come before this.
9. IF an old node is stopped or lost while it owns shards, THEN THE controller SHALL offer them to new nodes once their
   leases have lapsed, as `controller-silent-node` requires for any lost node.
10. WHEN a node of 1.32 or later is offered shards, in an upgrade or at any other time, THE node SHALL take and recover
    up to ten side by side, none waiting for another's recovery, and SHALL go on reading its stream and sending
    heartbeats. WHEN the node is told to drain or to stop, THE node SHALL say so in its heartbeats, refuse every offer
    that hasn't started and every later one, end or await the takes under way, and release every shard that they took.
    THE node SHALL NOT report that it is safe to terminate while a take is under way.
11. WHEN a take ends, THE node SHALL name the shard and the outcome in a heartbeat at once: it serves, it failed and
    with what error, or it was refused. THE node SHALL do so for every offer, even if it has lost the shard again since,
    and SHALL keep its stream. IF a take fails after the node got the lease, THEN THE node SHALL release the lease at
    once.
12. WHEN a node's stream ends for any reason but the node's own stop, with an error or without one, THE 1.32 node SHALL
    connect again. THE wait before that SHALL start from its shortest after a stream that worked. Takes under way SHALL
    go on meanwhile, and their outcomes SHALL be named on the next stream.
13. THE 1.32 controller SHALL end a node's stream only with an error status, when it stops as well, because a 0.9.1 node
    that sees a stream end without one never connects again.
14. BEFORE a controller offers a shard during the move, THE controller SHALL commit that the place is taken. It SHALL
    give the place back only when the node names the outcome of the offer, and never because one heartbeat doesn't name
    the shard. WHEN a node's stream ends, or the node says that it drains or stops, THE controller SHALL record that the
    node has no place, at once.
15. WHILE a node of 1.32 or later is connected to a controller, THE node SHALL ping the membership connection and the
    routing connection after 5 seconds without traffic, and SHALL take 10 seconds without an answer as the end of the
    stream.
16. WHEN a take fails, in an upgrade or at any other time, THE controller that hears the node SHALL record the failure
    in the store, with the node, the time and the error, in the transaction that gives the place back. WHEN the shard
    serves, THE controller SHALL delete its failures.
17. WHILE a shard is failing, THE controllers SHALL offer it to a node that has a place free and hasn't failed it in the
    last 30 seconds. IF every node with a place free has, THEN THE controllers SHALL offer it to the one that failed it
    longest ago, and not before 5 seconds have passed since its last failure on any node.
18. WHILE a node's last take is a failed one, THE controllers SHALL give that node one shard at a time, in an upgrade or
    at any other time, and other free shards to the other nodes.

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

1. WHILE no lease is marked, and the store shows fewer live new nodes than live old nodes or an ownership claim that
   Requirement 2.11 waits for, THE new nodes SHALL report not ready, and give both counts or the claim's holder as the
   reason.
2. WHEN neither is so, THE new nodes SHALL report ready, so that a load balancer sends them clients before the first
   shard moves.
3. THE upgrade documentation SHALL say that the old nodes must stay until the new release reports that every shard has
   moved, that up to twice the nodes run in that time, and what a platform that removes them earlier costs.
4. WHEN a shard's owner changes, THE controller SHALL send the change on every open routing stream at once.
5. WHILE a shard is between owners, THE controller SHALL name its next owner in the routes, so that an old node answers
   UNAVAILABLE and doesn't treat the shard's runs as its own. WHEN the next owner has taken the shard, THE controller
   SHALL send its route again, because a node that asked too early has dropped it.
6. WHILE no upgrade is under way, THE node's readiness SHALL CONTINUE TO mean what it means today.

### Requirement 8: The operator sees where the upgrade stands

**User Story:** As an operator, I want the new release to tell me what it is waiting for and how far it has got, so that
I know when to act without running a command.

#### Acceptance Criteria

1. THE nodes and THE controller SHALL export as metrics the number of shards, the number of shards that have moved, and
   whether the upgrade is finished.
2. WHILE an upgrade is under way, THE readiness answer SHALL say what is awaited: new controllers, more new nodes, the
   end of a process running alone, or the shards that haven't moved.
3. THE process SHALL log when it prepares the schema, when it passes the point of no return, when every shard has moved,
   and when the upgrade is finished.
4. WHEN every shard has moved and none is free or failing, THE readiness answer and THE log SHALL say that the old nodes
   can be removed. Neither SHALL say that every shard has moved before that.
5. WHEN no shard has moved for a minute while some haven't, THE readiness answer and a log line SHALL name the shards
   left and their owners, and say of each owner whether a controller of the new release hears it.
6. WHEN a shard, moved or not, has been free or failing for a minute and the upgrade isn't finished, THE readiness
   answer and a log line SHALL name it, with the last node whose take of it failed and the error, or say that no take of
   it has failed.

### Requirement 9: Old nodes can read moved runs

**User Story:** As a Tokeira developer, I want an old node to be able to read a moved run's state, so that work between
shards and task discovery go on while releases are mixed.

#### Acceptance Criteria

1. THE 1.32 release SHALL store every new part of a run's state in optional state sections, and SHALL NOT write a
   refusing envelope for state.
2. WHEN 0.9.1's decoder reads a state that 1.32 wrote before the upgrade was finished, THE decoder SHALL return the
   state without the new sections. Requirement 12.6 holds back the values that have no 0.9.1 form, criterion 7 gives
   payload metadata one, and a state with a buffered event of a new kind is the only one that 0.9.1 refuses.
3. WHERE a state derives a workflow task row, THE state SHALL be one that 0.9.1's decoder reads, so that no run can stop
   an old node's task discovery.
4. THE 1.32 release SHALL write new forms of history events at once.
5. THE 1.32 release SHALL read every form that 0.9.x wrote.
6. WHEN a 1.32 node has taken a shard, THE shard's work rows SHALL be the ones that 1.32 derives from each run's state,
   whatever 0.9.1 had written.
7. WHILE the upgrade isn't finished, THE 1.32 release SHALL store a payload metadata value that isn't UTF-8 as the text
   that 0.9.1 makes of it, wherever 0.9.1 reads payloads from a run's state, a projection entry or a visibility row, and
   SHALL keep the exact bytes in a state section. Every answer of a 1.32 node from the run's state or history SHALL give
   the exact bytes. THE upgrade documentation SHALL say that a list shows that text for a memo published in this time:
   until the run is published again, and for good if the run has closed.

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
   of a moved run while its route is old or missing: for up to 30 seconds after the controller that it used has ended,
   and for a moment while that shard moves.

### Requirement 12: Shared data waits until the upgrade is finished

**User Story:** As an operator, I want data that every node reads to keep its older form until no old node is left, so
that one write from a new node can't stop the old ones.

#### Acceptance Criteria

1. THE upgrade of a fleet SHALL be finished when both of these hold: every shard's lease is marked with the new data
   version and no shard is free or failing, and no controller has heard from an old node for 60 seconds.
2. ONLY a controller that has itself been running for at least 180 seconds SHALL judge the second fact. That covers a
   stop timeout of up to 120 seconds, after which a platform kills a 0.9.x controller, and the 30 seconds that its nodes
   may take to connect to another. THE upgrade documentation SHALL give the 120 seconds as the longest stop timeout for
   the older controllers, say what a longer one can cost, and have the operator start the new nodes only when the last
   older controller has ended.
3. THE upgrade of a process running alone SHALL be finished when it holds the ownership claim, every shard's lease is
   marked, and every shard answers.
4. WHEN the upgrade is finished, THE release SHALL record that once, in a row guarded by compare-and-swap, and SHALL
   never withdraw it.
5. WHILE the upgrade isn't finished, THE 1.32 release SHALL write namespace documents in version 1.
6. WHILE the upgrade isn't finished, THE 1.32 release SHALL refuse a call that would:
   - deprecate a namespace;
   - start a standalone activity with a start delay;
   - remove a search attribute;
   - set a one-time versioning override, or a pinned one with a behaviour that 1.32 doesn't recognise;
   - set the current or the ramping version of a worker deployment (`SetWorkerDeploymentCurrentVersion`,
     `SetWorkerDeploymentRampingVersion`), if a task queue would keep a route that 0.9.1's form of the deployment can't
     hold;
   - store payload metadata that isn't UTF-8 in a worker deployment version (`CreateWorkerDeploymentVersion`,
     `UpdateWorkerDeploymentVersionMetadata`, `UpdateWorkerDeploymentVersionComputeConfig`);
   - check the stored compute configuration of a worker deployment version
     (`ValidateWorkerDeploymentVersionComputeConfig` without changes), because its result has to be stored.
7. EACH of those refusals SHALL be UNAVAILABLE, and say that the upgrade isn't finished.
8. WHILE the upgrade isn't finished, THE 1.32 release SHALL record a workflow task failure that a worker reports with
   the cause that 0.9.1 records for it.
9. WHEN the upgrade is finished, THE nodes SHALL use the new forms within 5 seconds, without a restart.
10. WHILE the upgrade isn't finished, THE 1.32 release SHALL store the failure of a standalone activity that closes in
    the field that 0.9.1 reads as well, so that an old node answers and calls back with the whole failure. AFTER an old
    node has written the activity back, 1.32 SHALL give the same outcome, and SHALL treat what 0.9.1 has dropped as it
    treats an activity that 0.9.1 ran.
11. WHILE the upgrade isn't finished, THE 1.32 release SHALL write worker deployments and compute controllers in 0.9.1's
    form, which an old node can write back without loss, and SHALL answer from them as 0.9.1 does: a deployment's
    conflict token changes with every write, a task queue's route comes from the deployment's own fields, and no compute
    provider is checked.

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
   process can stop the old one, and SHALL answer UNAVAILABLE for each shard that it hasn't recovered. THE upgrade
   documentation SHALL say that a load balancer then sends it calls that fail and are retried before the gap begins, and
   that two processes on one host need ports of their own.
5. WHEN the successor holds the claim, THE successor SHALL record the ledger rows with the marks on both claims, take
   the leases, and answer for each shard as soon as that shard is recovered.
6. WHILE another process holds the claim, a process that wasn't started as a successor SHALL CONTINUE TO refuse after
   its acquire window, so that an accidental start doesn't upgrade a store in use.
7. WHEN a claim expired without a release, THE process that takes it SHALL CONTINUE TO wait 5 minutes before it admits
   work, and before it records the ledger.
8. THE upgrade documentation SHALL tell the operator to allow the old process at least 100 seconds to stop, and what a
   kill before that costs.
9. THE upgrade documentation SHALL say that starting 1.32 on a store that no process is using upgrades it, with no
   further question, and that a process running alone takes every shard of the store it is given, a fleet's included.
10. THE embedded engine SHALL offer the same steps as calls: `Engine::prepare_successor` and `take_over`.

### Requirement 16: 1.32 hands over when it is asked

**User Story:** As an operator running Tokeira as one process, I want the upgrade after 1.32 to have a gap of seconds,
so that the long wait for open polls happens once.

#### Acceptance Criteria

1. WHEN a successor starts while a process of 1.32 or later, of an older release than its own, holds the claim, THE
   successor SHALL write a handover request on the claim row, and SHALL write the request's time again every 5 seconds
   while it waits.
2. THE successor SHALL ask only the process that held the claim when the successor started, known by its owner id. IF
   another process takes the claim before it, THEN THE successor SHALL wait and ask nobody.
3. WHEN a process of 1.32 or later sees on a renewal a request that is at most 15 seconds old by the store's clock, or
   is asked to stop, THE process SHALL stop admitting work, end its open worker polls with an empty answer, drain its
   commits for at most 5 seconds, close its listener and release the claim. IT SHALL ignore an older request, and any
   request while its own recovery of the shards isn't over.
4. WHEN a process takes the claim, THE same write SHALL clear the request.
5. WHEN a process has released the claim because of a request, THE process SHALL keep running, report not ready, admit
   nothing and ask nobody, until it is stopped. IF nobody has taken the claim 10 seconds after that release, THEN THE
   process SHALL take it back under the same owner id, open its listener again and serve. Once a successor has taken the
   claim, THE process SHALL stay idle whatever becomes of the successor, and THE upgrade documentation SHALL say so. A
   process that was asked to stop SHALL exit.
6. AT most one process SHALL admit work at any time.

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
7. THE 1.32 release SHALL keep its own schedules and batch operations in tables that 0.9.x doesn't read, so that none of
   them stops a start of 0.9.x. THE documentation SHALL say that 0.9.x doesn't see a schedule created on 1.32, should
   1.32 be withdrawn before the point of no return.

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
   place of 0.9.x. What they say about 0.9.1's own forms and code SHALL be read as that release's.
4. IF the upgrade to the data version before its own isn't finished, THEN a process SHALL refuse to start and name that
   upgrade.
5. THE test suite SHALL read what the release writes with the previous release's own decoders, and SHALL fail when a new
   form isn't in the list.

### Requirement 20: The rules that rest on DSQL are proven first

**User Story:** As a Tokeira developer, I want what this design expects of DSQL shown on a live cluster before other
work relies on it, so that the design rests on evidence.

#### Acceptance Criteria

1. THE implementation SHALL show, on a throwaway cluster deleted afterwards, that no statement of 0.9.1's lease code
   changes a marked lease under an owner name other than its own, in any order with a 1.32 take, renewal and release,
   and that no statement of its claim code takes a marked claim, in any order with the transaction that marks it.
2. THE implementation SHALL show there that a write fenced by the epoch from before a take fails after it.
3. THE implementation SHALL show there that `v0.9.1` binaries start and serve while 1.32's migrations are being prepared
   and afterwards, how many of their transactions are retried, whether a node gives up a shard, and how many connections
   the cluster holds.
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
   controllers, one node at a time, new nodes while a process running alone serves, an old node stopped early, a
   `v0.9.1` node restarted during the move, an old node that only a `v0.9.1` controller hears, and a process running
   alone that is killed. IT SHALL also run two controllers with the old nodes on one and the new nodes on the other, and
   a second `v0.9.1` process that waits for the claim when the successor takes it.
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
