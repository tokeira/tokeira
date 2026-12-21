# Requirements Document

## Introduction

This spec says how a store moves from one Tokeira release to the next. The work ships in two stages.

- **Stage one ships in 1.32.** The upgrade from 0.9.x to 1.32 stops the service once. The operator looks ahead with
  a read-only plan while 0.9.x serves, backs up, stops every Tokeira process, runs three commands and starts 1.32. The
  three commands plan the visibility upgrade, apply the schema and apply the visibility upgrade. Going back to 0.9.x
  means restoring the backup. The stop ends every schedule and every running batch operation, because 0.9.x keeps them
  only in memory: the operator saves the schedules first and creates them again in 1.32. 1.32 also records in the store
  the oldest release allowed to use it, and every node checks that record before it takes work.
- **Stage two ships after 1.32.** Every later upgrade runs while the service answers. It rests on the record that stage
  one puts in place, and brings the command that raises it.

**Why the first upgrade stops the service.** 1.32 stores many things in a form that 0.9.1 can't read. For example, every
run that closes, every workflow update and every changed namespace is written in a new form, so a 0.9.1 node beside a
1.32 node would fail on them. AGENTS.md §13 says that no upgrade stops the service. This upgrade is an exception to that
rule, and the exception covers the upgrade to 1.32 only. A short planned stop was accepted for this release because
holding back every changed form costs more than it is worth here.

**What later upgrades do.** They follow the path Temporal follows, in which old and new binaries never disagree about
the data they share:

1. The schema only gains things while the previous release serves.
2. The new release reads old and new forms, and writes the old ones until every node runs it.
3. The operator records that fact, as one confirmed step.
4. The new forms are written, and older data converts in the background while the service answers.
5. A release later, the old forms are removed.

Scope of stage one:

- the upgrade from 0.9.x to 1.32 with a planned stop;
- the store's release floor, and the check of it at every start and every take of work;
- the refusal of 0.9.x nodes by 1.32's controller;
- the live proof of the whole upgrade on a store that 0.9.1 created and filled.

Scope of stage two:

- the record of each node's release, the command that raises the floor, and the command that shows where an upgrade
  stands;
- schema changes, new stored forms, visibility rebuilds and data conversions that run while the service answers;
- the background conversion runner, which `durable-deadlines-immediate-serving` also uses for its deadline record;
- the handover of a process running alone;
- retiring the conversions that exist only for stores that 1.32 has already served.

Out of scope:

- how a shard is taken over, which `durable-deadlines-immediate-serving` changes;
- what 1.32 does once it serves. That is Temporal v1.32.0 behaviour, owned by the 1.32 work.

Temporal v1.32.0 is the behavioural reference (AGENTS.md §8). History stays the authority (AGENTS.md §3). The kernel
doesn't change (AGENTS.md §2). No system workflow is involved: every record here is a durable row guarded by
compare-and-swap, in the style of `crates/tokeira-runtime/src/deployment_registry.rs`.

## Glossary

- **Store**: one DSQL database that a Tokeira deployment serves.
- **Served store**: a store whose `shard_lease` table has a row, so some engine has run on it. Lease rows are never
  deleted. Any other store is an **empty store**.
- **0.9.x**: releases 0.9.0 and 0.9.1. Both use schema version V136.
- **1.32**: Tokeira release 0.10.0, which brings Temporal v1.32.0 compatibility. "1.32" is a label here. Floors compare
  Tokeira release numbers, never Temporal's.
- **1.32's migrations**: the schema migrations above V136 that the first 1.32 release brings. 0.9.x doesn't know them.
- **Tokeira process**: a `tokeirad` node, an embedded engine, the placement controller or the autoscaler.
- **Fleet node**: a `tokeirad` that takes its shards from the placement controller.
- **Process running alone**: a `tokeirad` without a controller, or an embedded engine. It takes every shard itself.
- **Lease**: a row of `shard_lease`: owner, epoch and expiry. A fleet node's writes to a run fail once the epoch has
  moved (`bundle-lease-fence`). The autoscaler holds one lease of its own to elect a leader, which covers no run.
- **Execution home**: a shard that holds runs. The autoscaler's lease isn't one.
- **Ownership claim**: the row of `tokeira_control_lease` that a process running alone holds, `tokeirad-owner` or
  `embedded-owner` (`single-node-claim`, `managed-embedded-dsql`).
- **Live**: said of a lease or claim that names an owner and hasn't expired.
- **Release floor**: one durable row stating the oldest release allowed to use the store. It is raised and never
  lowered.
- **Node release record**: a durable row that a node of a release after 1.32 writes, keyed by the owner name it writes
  into leases and claims, stating the release the node runs.
- **Schema command**: `tkr schema setup` for a fleet or a listener node, and `Engine::migrate` for an embedded engine.
- **Visibility upgrade**: the operator command that completes the visibility index that 1.32 needs: it restores missing
  Text values and stores the words of each Text value in order.
- **Unresolved run**: a run whose Text value can't be recovered from verified evidence.
- **Finishing an upgrade**: the operator command that raises the floor to the new release. It is part of stage two, and
  is the point after which going back means restoring a backup.
- **Old form, new form**: a stored format that the previous release can read, and one that only the new release can.
- **Lowering**: turning a value that would be written in a new form into what the previous release writes for the same
  outcome.
- **Expand migration**: one that only adds: a table, a nullable column, an index built in the background.
- **Contract migration**: one that removes or narrows something an older release uses.
- **Background conversion**: per-run work that brings data in an old form to the new one while the service answers.
- **Handover**: a process running alone giving its claim to a prepared successor, which takes it at once.
- **Derivation version**: a number naming how a release derives a run's work rows from its state: workflow dispatch,
  activity dispatch and operation rows (`docs/architecture/042-durable-actionable-state.md`).
- **Home-index walk**: a pass over every row of a shard's workflow-dispatch or activity-dispatch home index. It finds
  rows that no queue index reaches: rows of closed runs, rows whose run no longer exists, and activity rows without a
  queue digest.

## Target State

### Stage one: the upgrade from 0.9.x to 1.32

The service answers nothing from the moment the first process stops until 1.32 has taken its shards.

| Step | What stops answering | For how long | Grows with stored data |
|---|---|---|---|
| Visibility plan, run while 0.9.x serves | Nothing | It reads every published run once | The plan's length, never an answer |
| Backup | Nothing | — | — |
| Stopping every process | The whole service, from here on | Each process's graceful stop, then up to 30 seconds for the last leases to expire | No |
| Visibility plan, run again | Still the whole service | One read of every published run | Yes |
| Applying the schema | Still the whole service | A fixed number of statements, and one index built on a one-row table | No |
| Applying the visibility upgrade | Still the whole service | Every published run is read again in each step, and missing rows are written | Yes |
| Starting 1.32 | Each shard, until its owner has swept it | Today's acquisition sweep | Yes |

So the length of the stop grows with stored data. The live proof measures each step on a store of known size, and the
runbook gives those times so that an operator can estimate their own.

The timers and timeouts of runs keep counting while the service is stopped. Those that fall due fire when 1.32 has taken
their shard. For example, an activity whose heartbeat timeout falls inside the stop times out then, and is retried under
its retry policy.

Schedules and running batch operations are lost, because 0.9.x keeps both only in the memory of one node:

- **Schedules.** The operator saves each definition before the stop and creates it again once 1.32 answers. The new
  schedule begins at its creation, so the times that fell inside the stop aren't caught up by themselves. The operator
  can start them with a backfill. Runs that a schedule had already started go on like any other run.
- **Batch operations.** One that is running ends where it is. The runs it has reached stay changed, and the others
  aren't touched.

1.32 stores both durably, so no later upgrade loses them.

A new installation of 1.32 on an empty store applies every migration first, about 20 minutes on a fresh DSQL cluster in
a live run. That doesn't grow with data, and the service has never answered yet.

### Stage two: every later upgrade

| Step | What stops answering | For how long | Grows with stored data |
|---|---|---|---|
| Applying the new release's schema | Nothing | Index builds run in the background while the previous release serves | No |
| Rolling restart, two or more nodes | Each moved shard | One lease write once durable deadlines are in place, and today's acquisition sweep until then | No, once durable deadlines are in place |
| Upgrading a process running alone | The whole service | Up to one claim renewal interval for the predecessor to see the request, a drain of at most 5 seconds, then the successor's lease writes | No, once durable deadlines are in place |
| Finishing the upgrade | Nothing | — | No |
| Background conversions | Nothing. A run not yet converted keeps the old behaviour | The pass is paced behind live traffic | The pass's length, never an answer |
| Going back before finishing | Each moved shard, as a rolling restart | As a rolling restart | As a rolling restart |

## Evidence From Current Code

Tokeira paths are at the campaign branch `compat/temporal-1.32` (`0633c979`), or at a release tag where one is named.
The schema check, the ownership claim, the autoscaler and all 136 migrations are identical at `v0.9.1` and on that
branch.

What stops a 0.9.1 process:

- **A later schema stops it at start, and nothing else does.** 0.9.1 refuses any applied migration above V136 as
  `FutureSchema`, with "a later release migrated it" (`crates/tokeira-storage/src/dsql/schema_compatibility.rs` and
  `distributed_schema_admission` in `crates/tokeira-engine/src/lib.rs @ v0.9.1`). It knows nothing of a floor. The
  controller and the autoscaler make no schema check.
- **A running or paused fleet node is stopped by its lease.** A lease lasts 30 seconds and is renewed every second
  (`crates/tokeira-runtime/src/recovery.rs`). Every write to a run reads the lease row `FOR KEY SHARE` and checks owner
  and epoch. But the renewal checks shard, owner and epoch, and not the expiry (`RENEW_LEASE`,
  `crates/tokeira-storage/src/dsql/run_repository/leases.rs`). So a node paused for an hour can wake and renew a lease
  that nobody has taken since.
- **A process running alone is stopped by its claim only.** It writes without a fence. The claim lasts 60 seconds and
  is renewed every 20, and an expired claim can't be renewed (`crates/tokeira-storage/src/dsql/control_lease.rs`,
  `crates/tokeira-engine/src/node_claim.rs`). Whoever takes a claim that expired without a release waits 5 minutes
  before it admits work (`EXPIRED_TAKEOVER_QUIESCENCE`).
- **A graceful stop releases the claim and leaves the leases.** A fleet node's leases expire within 30 seconds of its
  last renewal.

What the maintenance commands check:

- **The schema command checks nothing about live processes.** `tkr schema setup` applies each missing migration and
  records it (`apps/tkr/src/commands/schema.rs`, `apply_connection` in
  `crates/tokeira-storage/src/dsql/migration.rs`). It would run beside a serving 0.9.1 node.
- **An embedded engine migrates during start,** under `DsqlMigrationPolicy::Automatic` (`apply_embedded_schema`,
  `crates/tokeira-engine/src/lib.rs`). So starting 1.32 once on a store from 0.9.x would shut 0.9.1 out.
- **The visibility apply does check.** It refuses without `--confirm-stopped-writers`, while a lease or claim is live,
  when the plan has changed, and while any run is unresolved (`approve`,
  `crates/tokeira-projection/src/dsql_upgrade.rs`). It keeps its position in durable rows and continues after an
  interruption. The digest covers the release's own migrations and the published runs, not the store's schema version.
- **1.32 refuses to serve before both have run.** `check_distributed_schema` refuses missing migrations, and
  `ensure_visibility_upgraded` refuses an incomplete visibility marker. Both run before the node takes a claim
  (`crates/tokeira-engine/src/lib.rs`).
- **The autoscaler's lease counts as live.** It takes the lease `ShardId(u32::MAX)` under a random owner name and never
  releases it (`crates/tokeira-autoscaler/src/leader.rs`). A stopped autoscaler's name stays in the row until another
  autoscaler takes it.

What would let a 0.9.x node back in:

- **A 0.9.1 node that loses its leases keeps running.** It checks the schema only at start. It reconnects to its
  controller for ever, whatever the error (`MembershipClient::run`, `crates/tokeira-runtime/src/membership.rs @
  v0.9.1`), and 1.32's controller understands its registration.
- **The controller gives every shard without an owner to the nodes that have registered,** whatever their release
  (`compute_desired_placement`, `crates/tokeira-controller/src/placement.rs`).
- **Taking a released lease advances its epoch** (`TAKE_OVER_LEASE`,
  `crates/tokeira-storage/src/dsql/run_repository/leases.rs`). So a 0.9.1 node that takes a lease again passes the lease
  fence, and 0.9.1 reads no floor.

What 0.9.1 keeps only in memory:

- **Schedules.** They are a map in the memory of the node that created them, and the map is empty at every start
  (`ScheduleStore`, `crates/tokeira-runtime/src/schedule.rs @ v0.9.1`). A node answers list and describe calls from its
  own map, and forwards none (`crates/tokeira-edge/src/grpc/workflow_service.rs @ v0.9.1`). A list shortens each
  schedule's times and leaves out its action's input and options. A describe returns the whole definition
  (`crates/tokeira-edge/src/translate/schedule.rs @ v0.9.1`).
- **Batch operations.** They are a map of the same kind (`BatchOperationStore`, `crates/tokeira-runtime/src/batch.rs @
  v0.9.1`). The work is a task of that node, and a graceful stop doesn't wait for it (`spawn_request`,
  `crates/tokeira-edge/src/interceptors.rs @ v0.9.1`).
- **A new schedule begins at its creation, and a backfill takes any range of times,** in Temporal v1.32.0 too
  (`chasm/lib/scheduler/generator_tasks.go:65-69` and `chasm/lib/scheduler/backfiller_tasks.go:177-189 @ v1.32.0`).

What 0.9.1 can't read:

- **Closed runs.** Every close writes a `TKW6` state envelope (`crates/tokeira-storage/src/codec.rs`). 0.9.1 reads
  `TKW4` and earlier.
- **Workflow updates.** Every update writes event kinds that 0.9.1 doesn't have, `WorkflowExecutionUpdateAcceptedV2`
  and `WorkflowExecutionUpdateCompletedV3`, inside a batch tagged `TKH2` like the old ones
  (`crates/tokeira-storage/src/codec/history_v2.rs`). So comparing tags doesn't show what 0.9.1 can read. Its own
  decoder does.
- **Namespaces.** Every create or update writes document version 2 (`crates/tokeira-storage/src/namespace.rs`). 0.9.1
  refuses any version but 1, and one such row fails its whole namespace listing.
- **Successors.** Continue-as-new, retry and cron handed on through an intent use payload version 2
  (`crates/tokeira-storage/src/outbound/intent_codec.rs`).

What the floor rests on:

- **Conflicts are found at commit.** A `FOR KEY SHARE` read conflicts with a write of a key column of the row, and
  whichever commits last fails (`bundle-lease-fence`). The lease's `epoch` is a key column through a unique index
  (V082). A renewal writes only the expiry, so it conflicts with no such read.
- **Nothing durable says which release a node runs.** A fleet node reports its version when it registers with the
  controller, and nothing uses it (`crates/tokeira-controller/src/connect_service.rs`).
- **Owner names are new at every start.** A node's owner name is a random id made when it starts, and so is the name in
  an ownership claim (`IncarnationId::new`, `crates/tokeira-types/src/ids.rs`; `crates/tokeira-engine/src/lib.rs`;
  `crates/tokeira-engine/src/node_claim.rs`).

What an upgrade after 1.32 builds on:

- **The takeover repairs work rows before a shard serves.** `sweep_shard_inner` rewrites the rows of recovery
  candidates, then walks the workflow-dispatch and activity-dispatch home indexes
  (`crates/tokeira-runtime/src/recovery.rs`). It needs a shard that isn't serving
  (`crates/tokeira-storage/src/api.rs`).
- **1.32 derives work rows differently from 0.9.1.** It chooses an activity's queue through `activity_dispatch_queue`
  (`crates/tokeira-kernel/src/state.rs`), gives no row to a Nexus operation whose delivery has stopped, and tells child
  starts apart by their initiating event.
- **The derived-row record exists.** `workflow_hot.derived_kinds` and `derived_kinds_seq` (V133, V134) say which work
  rows a run may hold (`crates/tokeira-storage/src/dsql/run_repository/derived_record.rs`). Nothing records which
  derivation wrote them.
- **Old conversions leave markers.** They are single rows: `workflow_placement_upgrade` (V081),
  `outbound_recovery_upgrade` (V110), `chasm_backfill_marker` (V071), and `visibility_text_unicode61_d2_v1` in
  `execution_visibility_attr_copy` (V091).

The behaviour later upgrades follow, from Temporal v1.32.0:

- **A newer schema is accepted:** "we only make backwards compatible schema changes"
  (`common/persistence/schema/version.go:9-31 @ v1.32.0`, called from
  `common/persistence/sql/sqlplugin/postgresql/db.go:118`). A separate tool applies schema changes while servers run
  (`tools/sql @ v1.32.0`).
- **Old record forms convert on read** and are written through on the next persist
  (`service/history/workflow/mutable_state_impl.go:519-533 @ v1.32.0`).
- **New persistence behaviour is switched on after a rollout,** by dynamic config: for example
  `history.enableTransitionHistory` (`common/dynamicconfig/constants.go:1888 @ v1.32.0`). Visibility stores move by
  dual write and a read switch (`common/persistence/visibility/visibility_manager_dual.go`,
  `SecondaryVisibilityWritingMode` and `EnableReadFromSecondaryVisibility` at `common/dynamicconfig/constants.go:60-73
  @ v1.32.0`). Tokeira departs: a durable record replaces dynamic config.

## Stage One Requirements: Ships in 1.32

### Requirement 1: The upgrade to 1.32 is one planned stop

**User Story:** As an operator, I want the upgrade to 1.32 written down as one ordered procedure, so that I know what
to run, how long the service is down and how to go back.

#### Acceptance Criteria

1. THE upgrade from 0.9.x to 1.32 SHALL be done with every Tokeira process stopped: nodes, embedded engines, the
   controller and the autoscaler.
2. THE runbook `docs/operations/upgrades.md` SHALL give the steps in this order: plan the visibility upgrade while
   0.9.x serves, save the schedules and back up, stop every process, plan again, apply the schema, apply the visibility
   upgrade, start 1.32, check that it answers and create the schedules again.
3. THE runbook SHALL say, for each step, what stops answering, for how long, and whether the time grows with stored
   data.
4. THE runbook SHALL list the mistakes that Tokeira can't detect, and what the operator must check in person for each.
5. THE runbook and THE schema command SHALL say that once a 1.32 migration is recorded, going back to 0.9.x means
   restoring the backup, and that writes made after the backup are then lost.
6. THE planned stop SHALL apply to the upgrade to 1.32 only. Requirement 13 governs every later upgrade.
7. BEFORE its first step, THE runbook SHALL say that the stop ends every schedule and every running batch operation, and
   that neither 1.32, nor 0.9.x started again, nor the backup brings them back.
8. THE runbook SHALL have the operator save the definition of every schedule in every namespace before the stop, with
   calls made to each 0.9.x node directly, because a node knows only its own schedules, and create the schedules again
   once 1.32 answers.
9. THE runbook SHALL say that a schedule's times between the stop and its new creation aren't caught up by themselves,
   and how to start them with a backfill.
10. THE runbook SHALL have the operator let running batch operations finish before the stop, or start them again once
    1.32 answers. It SHALL say that a repeated batch can also act on runs that the first one reached, for example by
    sending them a signal twice.

### Requirement 2: The schema command shuts 0.9.x out before it changes anything

**User Story:** As an operator, I want the schema step to refuse while an old process still runs and to lock old
processes out once it proceeds, so that no 0.9.x node writes to an upgraded store.

#### Acceptance Criteria

1. WHILE no 1.32 migration is recorded on a served store, IF a lease or an ownership claim is live, THEN THE schema
   command SHALL refuse, naming each owner and when its lease or claim expires.
2. THE autoscaler's lease SHALL count in that check.
3. WHEN the schema command refuses for that reason, THE command SHALL have recorded no migration, so that 0.9.x still
   starts.
4. WHILE no 1.32 migration is recorded on a served store, THE schema command SHALL proceed only if the operator
   confirms that every 0.9.x process is stopped and that a backup exists.
5. BEFORE the schema command records the first 1.32 migration on a served store, THE command SHALL do the following in
   one transaction: check again that no lease or claim is live, clear the owner and advance the epoch of every lease,
   and write the release floor. This is the closing transaction.
6. IF an old process takes or renews a lease or claim that already has a row while that transaction runs, THEN THE store
   SHALL let only one of the two commit.
7. WHEN a fleet node that was paused or cut off before that transaction resumes after it, THE store SHALL refuse the
   node's lease renewals and its writes to runs.
8. THE schema command SHALL leave an expired ownership claim as it is, so that a process that takes it later still waits
   5 minutes for the old process's last transactions.
9. WHEN the schema command was interrupted, THE next run SHALL continue from the first missing migration, and SHALL
   repeat the checks and the closing transaction if no 1.32 migration is recorded yet.
10. IF a served store's schema is older than V136, THEN THE schema command SHALL refuse, saying that the store must be
    upgraded to 0.9.1 first.
11. WHEN a 0.9.x node or embedded engine starts on a store where a 1.32 migration is recorded, THE process SHALL refuse
    to start. 0.9.x already does this for any migration above V136, so 1.32 SHALL number its migrations above V136.

### Requirement 3: The store records its release floor

**User Story:** As a Tokeira developer, I want the store itself to say which releases may use it, so that every later
upgrade can rest on a recorded fact.

#### Acceptance Criteria

1. THE store SHALL hold one release floor row, with the oldest release allowed to use the store.
2. WHEN 1.32's schema command, or an embedded engine starting on an empty store, applies 1.32's migrations, THE floor
   SHALL be written with 1.32's own release, on an empty store and on a store from 0.9.x alike.
3. THE floor row SHALL exist before the migration ledger records any migration above V136.
4. WHILE a floor row exists, THE 1.32 schema command SHALL leave it unchanged.
5. THE floor SHALL compare releases by major, minor and patch number, ignoring any pre-release suffix.
6. THE workspace version SHALL be 0.10.0 before any build can write a floor.

### Requirement 4: A binary uses only a store whose floor allows it

**User Story:** As an operator, I want a binary to refuse a store it is too old for, and to accept a newer schema that
its release may use, so that the upgrade after 1.32 can run without a stop.

#### Acceptance Criteria

1. WHEN a binary of 1.32 or later finds applied migrations beyond those it knows, THE binary SHALL verify the name and
   checksum of every migration it knows, and that the later versions follow on without a gap.
2. IF the release floor is at or below the binary's release, THEN THE binary SHALL accept the newer schema.
3. IF the release floor is above the binary's release, THEN THE binary SHALL refuse to start, with or without newer
   migrations. The message names the floor and says that going back needs a restore from a backup.
4. IF a store has a migration above V136 and no release floor, THEN THE binary SHALL refuse to start, with the
   instruction to run the schema command again.
5. THE checks that a binary makes on the migrations it knows SHALL CONTINUE TO give the results they give today.

### Requirement 5: Every take reads the floor

**User Story:** As an operator, I want a node that is too old to be unable to take work, so that a raised floor holds
even for a node that comes back late.

#### Acceptance Criteria

1. WHEN a process of 1.32 or later takes a lease or an ownership claim, THE process SHALL read the floor in the same
   transaction.
2. IF the floor is above the process's release, THEN THE take SHALL be refused, and THE process SHALL stop admitting
   work, report the reason to its controller if it has one, and exit with a message naming both releases.
3. WHEN a take is refused for that reason, THE process SHALL NOT retry it.
4. WHEN the floor is raised while a process takes a lease or claim, THE store SHALL let only one of the two commit.

### Requirement 6: The visibility upgrade runs while the service is stopped

**User Story:** As an operator, I want to learn of damaged runs before I commit to the upgrade, and to be able to
continue after an interruption, so that the stop is as short and as safe as it can be.

#### Acceptance Criteria

1. THE `tokeirad storage visibility-upgrade` command and the embedded maintenance calls SHALL offer a read-only plan,
   and an apply that takes the plan's digest and the confirmation that every writer is stopped.
2. WHILE the store is still at 0.9.x's schema, THE plan SHALL run on it, so that the operator learns the number of runs
   and any unresolved run while going back costs nothing.
3. WHILE 0.9.x serves, THE `tokeirad` command's plan SHALL run beside it without writing.
4. WHEN nothing but the schema command has written since a plan was made, THE plan's digest SHALL still be accepted.
5. IF 1.32's schema isn't applied, a lease or claim is live, the digest has changed, a run is unresolved, or the
   confirmation is missing, THEN THE apply SHALL refuse, name the reason and change no visibility row.
6. WHEN an apply was interrupted, THE same apply with the same digest SHALL continue from its durable position.
7. WHEN the upgrade is complete, A repeated apply SHALL report that and write nothing.
8. THE command SHALL NOT invent, blank or guess a Text value.

### Requirement 7: 1.32 refuses to serve a store that isn't ready

**User Story:** As an operator, I want an early start to be harmless, so that starting 1.32 in the wrong order costs
nothing but a refusal.

#### Acceptance Criteria

1. IF a listener node starts on a store that lacks any of 1.32's migrations, THEN THE node SHALL refuse to start and
   name the schema command.
2. IF a node or embedded engine starts on a store that holds a run or a visibility row and whose visibility upgrade
   isn't complete, THEN THE process SHALL refuse to start and name the visibility upgrade.
3. WHEN a start is refused, THE process SHALL have written nothing to the store and taken no lease or claim.

### Requirement 8: An embedded engine never upgrades a store by starting

**User Story:** As a developer embedding Tokeira, I want the schema step to be a call that I make, so that starting a
new version of my program can't shut the old one out by accident.

#### Acceptance Criteria

1. WHEN an embedded engine starts on a served store that lacks migrations it needs, THE engine SHALL refuse to start,
   with the instruction to call `Engine::migrate`, and SHALL write nothing.
2. THE `Engine::migrate` call SHALL apply the release's migrations with the checks and the confirmation of
   Requirement 2, and wait for their index builds, without starting a runtime.
3. WHEN an embedded engine starts on an empty store, THE engine SHALL CONTINUE TO create the schema itself.
4. WHEN an embedded engine starts on a served store, THE engine SHALL NOT wait for an index build.

### Requirement 9: The controller gives no shard to an older node

**User Story:** As an operator, I want a forgotten old node to be turned away by the new controller, so that it can't be
handed a shard of the upgraded store.

#### Acceptance Criteria

1. WHEN a node registers, THE controller SHALL compare the release the node reports with the oldest release the
   controller works with. For 1.32's controller that is 1.32.
2. IF the reported release is older, or can't be read as a release, THEN THE controller SHALL refuse the registration
   with a message naming both releases, and SHALL direct no shard to the node.

### Requirement 10: The conflict rules are proven on DSQL first

**User Story:** As a Tokeira developer, I want the conflict rules that 1.32 relies on proven on DSQL before it ships,
because a later release can't change how a 1.32 node reads the floor.

#### Acceptance Criteria

1. THE implementation SHALL show, on a throwaway cluster deleted afterwards, that a floor raise and a lease take can't
   both commit, and that a floor raise and a claim take can't both commit, in either order.
2. THE implementation SHALL show there that the schema command's closing transaction and an old process's take or
   renewal of a lease or claim that already has a row can't both commit, and that a write fenced by an epoch from before
   that transaction fails after it.
3. THE results SHALL be recorded in the design before any later task relies on them.

### Requirement 11: The whole upgrade is rehearsed and timed before release

**User Story:** As the owner of the release, I want the whole upgrade run on a real 0.9.1 store before 1.32 ships, so
that its first run isn't on an operator's data.

#### Acceptance Criteria

1. BEFORE 1.32 is released, THE upgrade SHALL be run by the runbook on a store that the 0.9.1 release created and
   filled, on a throwaway cluster that is deleted afterwards.
2. THE store SHALL hold at least 100,000 runs, open and closed, in several namespaces, with timers, activities,
   children, updates, continue-as-new chains and Text values, including a run whose visibility needs repair.
3. THE rehearsal SHALL record the time of every step, and the time from the last answer of 0.9.1 to the first answer of
   1.32 on each shard. THE runbook SHALL give those times with the size of the store.
4. AFTER the upgrade, runs that 0.9.1 started SHALL complete under 1.32, their histories SHALL read back unchanged, and
   visibility queries SHALL find them.
5. THE rehearsal SHALL make each mistake that this spec says is refused, and check the refusal: a live 0.9.1 node at the
   schema step, a 0.9.1 node started after it, a paused 0.9.1 fleet node resumed after it with 1.32's
   controller running, 1.32 started before each command, and each command interrupted and run again.
6. THE rehearsal SHALL restore the backup and show that 0.9.1 serves it.
7. THE rehearsal SHALL also show what the upgrade after 1.32 relies on. WHEN a later migration is recorded and the floor
   is still 1.32, 1.32 SHALL start and serve. WHEN the floor is then raised above 1.32, a running 1.32 node SHALL stop
   at its next take, and a new start of 1.32 SHALL be refused.
8. THE rehearsal SHALL save one schedule from a 0.9.1 node before the stop and create it again in 1.32, and SHALL check
   that it starts a run at its next time and that a backfill starts a run for a time inside the stop.

### Requirement 12: Stage one changes nothing else

**User Story:** As a Tokeira developer, I want this stage confined to how the upgrade runs, so that nothing a client
sees changes because of it.

#### Acceptance Criteria

1. WHEN 1.32 serves, THE public API SHALL behave as Temporal v1.32.0 does for the same execution lineage.
2. THE kernel SHALL NOT change.
3. THE floor SHALL be a durable row, and SHALL NOT be a system workflow or dynamic configuration.

## Stage Two Requirements: Ship After 1.32

"The new release" below is any release after 1.32, and "the previous release" is the one before it.

### Requirement 13: No later upgrade stops the service

**User Story:** As an operator, I want every upgrade after 1.32 to run while the service answers, and to be able to go
back until I finish it, so that a fault in a new release costs a rolling restart.

#### Acceptance Criteria

1. THE upgrade from 1.32, or from any later release, to the next release SHALL run while the service answers.
2. WHILE the floor is below the new release, THE previous release SHALL start and serve on the store.
3. WHILE the floor is below the new release, THE new release SHALL have written nothing that the previous release can't
   read.
4. WHILE the floor is below the previous release, a served store has no floor, or a background conversion that the
   previous release started is incomplete, THE new release's schema command SHALL refuse to apply, and THE new release
   SHALL refuse to start. The message names the step to finish first.
5. THE new release's schema command SHALL leave the floor unchanged, except where Requirement 18 raises it.
6. THE upgrade documentation SHALL say that releases are taken one at a time, and what stops answering at each step.

### Requirement 14: Each node records its release

**User Story:** As an operator, I want the store to know which release each node runs, so that an upgrade is finished
only when it is safe.

#### Acceptance Criteria

1. WHEN a node or embedded engine of a release after 1.32 has passed its start checks, THE process SHALL write its node
   release record under each owner name it uses in leases and claims, before it takes any lease or claim.
2. THE record SHALL be written without the controller; a process running alone records its own release.
3. THE owner name SHALL be new at every start, so that a record never speaks for a later process, such as a node that
   has gone back to 1.32.
4. A lease or claim whose owner has no node release record SHALL count as held by a release older than any floor. A 1.32
   node writes no record, so it blocks finishing until a node of the new release has taken its place.

### Requirement 15: Finishing an upgrade raises the floor

**User Story:** As an operator, I want one confirmed step that says every node runs the new release, so that nothing
older can use the store from then on.

#### Acceptance Criteria

1. THE `tokeirad storage finish-upgrade plan` command SHALL list the lease of every execution home that names an owner,
   and every ownership claim, each with its owner, its recorded release and whether it blocks. It SHALL show the floor
   now and the floor it would set, and say that after apply, going back needs a restore from a backup.
2. THE plan SHALL write nothing.
3. WHEN the operator runs `apply` with the plan's digest, THE command SHALL raise the floor only if every listed lease,
   and every ownership claim that hasn't expired, belongs to a node recorded at the target release or later, and the
   digest still matches.
4. IF a listed lease or an unexpired claim belongs to an older or unrecorded node, THEN THE command SHALL refuse and
   name each one. An expired lease SHALL count until another owner takes it.
5. THE plan SHALL show the autoscaler's lease, and THE command SHALL NOT let it block the raise.
6. THE target release SHALL be the release of the binary that runs the command, and its schema SHALL be applied in full.
7. WHILE leases are renewed and runs commit, THE apply SHALL NOT make a renewal or a run's commit fail.
8. WHEN a claim renewal that began before the claim expired races the raise, THE store SHALL let only one of the two
   commit.
9. WHILE the floor is already at the target release, THE plan SHALL say that nothing is left to raise, and THE apply
   SHALL write nothing.
10. THE floor SHALL never be lowered.
11. THE implementation SHALL show, on a throwaway cluster deleted afterwards, that finishing succeeds while leases are
    renewed every second and runs commit, and that none of those renewals and commits fails because of it.

### Requirement 16: The operator can see where the upgrade stands

**User Story:** As an operator, I want one read-only command that shows the state of the upgrade, so that I know that it
is complete.

#### Acceptance Criteria

1. THE `tokeirad storage upgrade-status` command SHALL show the floor, the schema version and any missing migration, the
   visibility upgrade's progress, and each lease and ownership claim with its owner, its recorded release and whether it
   is live.
2. THE command SHALL mark every owner that is unrecorded or older than the binary running the command.
3. THE command SHALL write nothing and read in the `Maintenance` connection class.

### Requirement 17: Schema additions are applied while the previous release serves

**User Story:** As an operator, I want to apply a release's schema while the previous release keeps serving, so that a
schema change never stops the service.

#### Acceptance Criteria

1. EVERY migration a release adds SHALL be an expand migration, unless Requirement 18 allows a contract migration.
2. THE `Engine::migrate` call SHALL work while the previous process serves the same store.
3. THE code of a release SHALL NOT depend on an index that the same release adds, unless start verifies that the index
   has finished building, or the dependent path waits for it in the background.

### Requirement 18: Contract migrations wait a release

**User Story:** As a Tokeira developer, I want removals to land only when nothing can still use the removed object, so
that a rolling upgrade or a return to the previous release never meets a missing table or index.

#### Acceptance Criteria

1. A contract migration SHALL ship in a release later than the one that stopped using the object.
2. THE schema command SHALL apply a contract migration only while the release floor is at or above the release that
   stopped using the object.
3. WHEN a contract migration is applied, THE schema command SHALL raise the floor to the release that introduced it.
4. THE removal of `chasm_current_run` and `execution_visibility_attr_index` SHALL follow this rule: their reads go in
   the release that retires the old conversions, and the tables go in a later release.
5. A release SHALL stop reading an old form only when the background conversion that retired the form must be complete
   before the release can start.

### Requirement 19: New forms wait for the floor

**User Story:** As an operator, I want the new release to write only what the previous release can read until every node
runs it, so that a run never fails on a node of the previous release during a rollout.

#### Acceptance Criteria

1. WHILE the floor is below the new release, THE new release SHALL write every stored value in a form the previous
   release reads.
2. WHILE the floor is below the new release, THE new release SHALL lower each event and state value that only a new
   form can hold to what the previous release records for the same outcome.
3. THE commit SHALL derive its work rows from the lowered state, and THE runtime SHALL cache the lowered state and
   events, so that memory, storage and work rows never disagree.
4. THE new release SHALL read both old and new forms at all times.
5. WHEN the floor reaches the new release, THE nodes SHALL write the new forms within 5 seconds of the raise, without a
   restart.
6. WHERE a release changes how a state derives its work rows, THE release SHALL derive as the previous release did until
   the floor reaches it.
7. EACH release SHALL list in its spec every new form it writes, and THE test suite SHALL prove the list complete by
   reading what the release writes below the floor with the previous release's own decoders.

### Requirement 20: Visibility is rebuilt while serving

**User Story:** As an operator, I want visibility rebuilt in the background, so that a better index never costs a stop.

#### Acceptance Criteria

1. WHERE a release changes what the visibility index stores for a run, THE release SHALL bring existing runs to it with
   a background pass, and THE start SHALL NOT refuse a store because that pass is incomplete.
2. WHILE the floor is below that release, THE projector SHALL write only rows that the previous release writes.
3. WHILE the pass's marker is incomplete, THE query compiler SHALL match as the previous release does.
4. WHEN the floor reaches that release, THE projector SHALL write complete entries and THE pass SHALL start.
5. FOR each published run, THE pass SHALL write the missing rows from the run's state at the published version, or from
   a matching pending entry, and SHALL NOT invent, blank or guess a value.
6. THE pass SHALL read in the `Projection` connection class with a fixed number of runs in flight, keep its position in
   its marker row, and resume from it after a restart.
7. IF a run's published version moves while the pass works on it, THEN THE pass SHALL accept the newer publication,
   which the projector wrote complete.
8. WHEN the pass has reached every run, THE pass SHALL mark its marker complete, and THE query compiler SHALL switch to
   the new matching within 5 seconds.

### Requirement 21: Unresolved runs are listed and fixed one at a time

**User Story:** As an operator, I want a damaged run to cost only its own matches, so that one bad record never holds
back the store.

#### Acceptance Criteria

1. IF the pass can't recover a run's value from verified evidence, THEN THE pass SHALL record the run and the reason,
   and carry on.
2. WHILE a run is unresolved, THE run SHALL CONTINUE TO appear in lists and match every predicate that doesn't need the
   missing value.
3. WHEN an unresolved run changes, THE projector's complete entry SHALL resolve it, and its record SHALL be removed.
4. THE `tokeirad storage visibility-upgrade` command SHALL offer `status`, listing the count and the unresolved runs,
   and a `repair` plan and apply for named runs only, each fenced by the run's published version.

### Requirement 22: Work rows convert in the background

**User Story:** As an operator, I want runs whose work rows an older derivation wrote brought up to date while the
shard answers, so that no takeover waits for a repair.

#### Acceptance Criteria

1. EVERY commit SHALL stamp the run with its derivation version, in the statement that writes the hot row.
2. A stamp that is NULL SHALL read as the derivation 1.32 uses.
3. THE derivation version SHALL increase only when a release changes the work rows a state derives.
4. WHEN a release commits a run whose stamp is older, or whose derived record an older release left, THE commit SHALL
   leave exactly the work rows the new state derives, and stamp the run.
5. WHEN the floor reaches a release with a newer derivation, THE shard owner SHALL convert every run of the shard with
   an older stamp or a stale record, in the background, each in a transaction fenced by the shard lease and the run's
   transition sequence.
6. WHILE a run waits for its conversion, a missing work row, or an activity row without a queue digest, MAY delay that
   run's work until the pass or a commit to the run reaches it. A stale row SHALL stay harmless: the start transition
   rejects a stale task row, and an operation executor re-checks the run's state before it acts.
7. THE takeover SHALL NOT repair work rows, and SHALL NOT walk the workflow-dispatch or activity-dispatch home indexes.
8. THE shard owner SHALL walk both home indexes in the background, and SHALL reconcile each run it finds there, in a
   transaction fenced by the shard lease and the run's transition sequence: rows no state derives are deleted, and
   activity rows without a queue digest are rewritten from the run's state.
9. THE home-index walks SHALL run once on each shard when the floor first reaches a release whose takeover doesn't walk
   the home indexes, and again whenever the floor reaches a release with a newer derivation.

### Requirement 23: Background conversions share one runner

**User Story:** As a Tokeira developer, I want every per-run conversion to run the same way, so that each one is paced,
resumable and safe without new machinery.

#### Acceptance Criteria

1. A background conversion SHALL be named, and SHALL keep one progress row per shard with its position and whether it is
   complete.
2. THE shard's owner SHALL run the shard's conversions while the shard answers, in the `Maintenance` connection class,
   with a fixed number of runs in flight.
3. EACH run SHALL convert in its own transaction, fenced by the shard lease and the run's transition sequence. A
   conflict with a live commit SHALL be retried or skipped, as a commit of the current release has converted the run.
4. THE runner SHALL resume from the shard's position after an owner change.
5. A conversion SHALL be complete only when every shard has completed it in a pass that started after the floor reached
   its release.
6. THE runner SHALL serve the work-row conversion of Requirement 22 and the deadline record of
   `durable-deadlines-immediate-serving`.
7. THE `upgrade-status` command SHALL show each background conversion's progress per shard, the visibility pass's
   progress and the unresolved count.

### Requirement 24: A process running alone hands over

**User Story:** As an operator running Tokeira as one process, I want an upgrade to cost seconds, so that one process
upgrades without a long gap.

#### Acceptance Criteria

1. WHEN a process is started as a successor, THE process SHALL connect, check the schema and the floor, record its
   release and build its runtime, without taking the claim or serving.
2. WHEN a prepared successor finds the claim held by a predecessor that knows of handovers, THE successor SHALL write a
   handover request on the claim row.
3. WHEN a predecessor sees a handover request on its next renewal, THE predecessor SHALL stop admitting work, drain its
   commits in flight for at most 5 seconds, close its listener and release the claim.
4. WHEN the predecessor stops gracefully for any other reason, THE predecessor SHALL release the claim after the same
   drain.
5. WHEN the claim is released, THE successor SHALL take it at once, take every lease at a new epoch, bind its listener
   and serve.
6. WHILE a successor waits for a handover, THE successor SHALL keep waiting without the usual acquire window, and SHALL
   report that it is waiting.
7. IF the predecessor doesn't know of handovers, as 1.32 doesn't, THEN THE successor SHALL take the claim when the
   predecessor's graceful stop releases it.

### Requirement 25: The old conversions are retired

**User Story:** As a Tokeira developer, I want the conversions that every store served by 1.32 has completed removed, so
that no release carries a conversion that stops the service.

#### Acceptance Criteria

1. THE release that retires them SHALL NOT contain the execution-home placement conversion, the CHASM current-pointer
   backfill or its fallback read, the outbound recovery cutover, the visibility attribute copy, the stopped visibility
   upgrade, or the closing step that shuts 0.9.x out.
2. WHEN a node of that release starts, THE node SHALL check, in a fixed number of single-row reads, that the store is
   empty, or that it has a release floor and the placement, outbound recovery, CHASM backfill and visibility markers are
   all complete.
3. IF that check fails, THEN THE node SHALL refuse to start, saying that the store must be upgraded through 1.32 first,
   and SHALL write nothing.
4. THE `tokeirad storage outbound-recovery` command and `docs/operations/outbound-recovery-cutover.md` SHALL be removed.

### Requirement 26: Stage two is measured live

**User Story:** As an operator, I want the first upgrade without a stop shown on a real store before I rely on it, so
that its promise rests on evidence.

#### Acceptance Criteria

1. THE implementation SHALL run, on a throwaway cluster deleted afterwards, a rolling upgrade of three nodes from 1.32
   to the next release, a return to 1.32 before finishing, then the upgrade again and finishing, and SHALL show that
   every shard keeps answering outside its own move.
2. THE implementation SHALL measure there each background pass on a store of at least 100,000 runs, and report its DSQL
   reads and writes and its effect on live latency.

### Requirement 27: Stage two changes nothing else

**User Story:** As a Tokeira developer, I want this stage confined to how upgrades run, so that nothing a client sees
changes once an upgrade is finished.

#### Acceptance Criteria

1. WHEN the floor has reached a release and its background passes have finished, THE public API SHALL behave as the
   Temporal release it targets does for the same execution lineage.
2. THE kernel SHALL NOT change.
3. THE raise of the floor, the node release records, the conversions and the handover SHALL be durable rows guarded by
   compare-and-swap, and SHALL NOT be system workflows or dynamic configuration.
4. THE pacing of every background pass, the 5-second switch and the drain bound SHALL be constants.
