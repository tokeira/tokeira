# Design Document

## Overview

One durable row says which releases may use a store: the **release floor**, the oldest release allowed. The work around
it ships in two stages.

**Stage one, in 1.32.** The upgrade from 0.9.x stops the service once. The schema command refuses while an old process
still holds anything, then shuts old processes out and writes the floor in one transaction. The visibility upgrade runs
while everything is stopped, and 1.32 then starts. From that moment every node reads the floor at start and whenever it
takes a lease or claim. The next release relies on that, so 1.32 must already do it.

**Stage two, after 1.32.** Every later upgrade follows one path while the service answers:

- **Expand.** The operator applies the new release's schema while the previous release serves. The previous release
  accepts the newer schema because the floor allows it, so a crashed node can still restart, and going back is a
  rolling restart.
- **Roll.** Nodes restart one at a time onto the new release, which reads every form and writes only the old ones.
- **Finish.** `tokeirad storage finish-upgrade` raises the floor once every lease and claim belongs to a node of the new
  release. After that, going back needs a restore from a backup, and the plan says so.
- **Convert.** Within seconds every node writes the new forms. Background passes convert what older releases wrote,
  behind live traffic.
- **Contract.** A later release removes the old forms, once the floor guarantees that nothing reads them.

**The planned stop is an exception to AGENTS.md §13, for the upgrade to 1.32 only.** 1.32 stores closed runs, workflow
updates, namespaces and successor intents in forms that 0.9.1 can't read. Serving both releases together would mean
writing each of them in its old form until the rollout ends. A short planned stop was accepted for this release because
holding back every changed form costs more than it is worth here.

**Availability, in plain words.** The upgrade to 1.32 silences the whole service from the first process stopped to
1.32's first answer. That time grows with stored data, because the visibility upgrade reads every published run and the
first start sweeps every shard. It also ends every schedule and every running batch operation, which 0.9.x keeps only
in memory. No later upgrade silences the service: a rolling restart costs each moved shard one
lease write, or today's acquisition sweep until durable deadlines are in place, and a process running alone is silent
for a few seconds while it hands over.

Sources:

- the code at the campaign branch commit and the release tag that the requirements name;
- `.kiro/specs/bundle-lease-fence/design.md` for how leases, epochs and DSQL conflicts work;
- Temporal v1.32.0 (AGENTS.md §8): a newer schema is accepted, record forms convert on read, and new persistence
  behaviour is switched on after a rollout;
- `docs/architecture/042-durable-actionable-state.md` for work rows;
- `crates/tokeira-runtime/src/deployment_registry.rs` for durable compare-and-swap records.

## Dependencies and Non-Goals

- **Stage one lands on the 1.32 campaign's work, before 1.32 is released.** The campaign brings the visibility upgrade
  command and the start refusal that stage one uses.
- **1.32 stores schedules and batch operations durably.** The 1.32 work owns that. It can't bring back what 0.9.x held
  in memory, so stage one has the operator carry the schedules across.
- **Stage two lands after 1.32 is released.** It relies on every served store having a floor, and on every 1.32 node
  obeying it.
- **`durable-deadlines-immediate-serving`** removes the takeover repair and the acquisition sweep. Its deadline record
  converts on stage two's runner, and its legacy pass runs for as long as the floor says an older release may write. So
  it ships in a release after 1.32. Until then, a rolling restart still sweeps each moved shard.
- **Non-goal:** an upgrade to 1.32 that runs while the service answers.
- **Non-goal:** a direct upgrade to 1.32 from a release before 0.9.0. Such a store goes through 0.9.1 first.
- **Non-goal:** going back past a raised floor other than by restoring a backup.

## What Ships in Which Stage

| Part | Stage | Why |
|---|---|---|
| Release floor, schema check, floor at every take | One | 1.32 must already obey the floor when the release after it raises it, and how a 1.32 node reads it can't be changed later |
| Closing transaction, embedded `migrate` | One | They keep 0.9.x off an upgraded store. Nothing in 0.9.x does that before a later schema is recorded |
| The controller's refusal of older nodes | One | A 0.9.x node that was already running makes no new schema check. 1.32's controller would give it a shard at a new epoch, which passes the lease fence |
| Node release records | Two | 1.32 needs none. An owner without a record counts as older than any floor, so a 1.32 node blocks finishing until it is replaced, as it should |
| `finish-upgrade` | Two | The next release's binary runs it. After the upgrade to 1.32 there is nothing to raise |
| `upgrade-status` | Two | A 1.32 node starts only when the schema, the floor and the visibility upgrade are in place, so its start already shows that the upgrade is done |
| The conversions inside start, and the outbound recovery command | Kept in 1.32, retired in stage two | On a store from 0.9.x their markers are complete, so start reads a fixed number of rows. A release can drop them once it can refuse a store that 1.32 never served |
| The takeover repair | Kept in 1.32, leaves in stage two | 1.32 derives work rows differently from 0.9.1, so the first takeover brings 0.9.1's rows up to date while the shard isn't serving |
| Contract migrations | Two | 1.32 removes nothing. The rule matters to the first release that does |
| The runtime's floor cache | Two | It decides which form to write. 1.32 always writes its own, so in stage one only takes and starts read the floor |
| Holding back new forms, the runner, online visibility, handover | Two | They exist to let two releases serve together |
| Tables and columns for stage two | Two | Each arrives with the code that uses it |

## The Upgrade From 0.9.x to 1.32

### Steps, as the operator follows them

`<locator>` is the server configuration of the store. All commands are 1.32's.

| Step | Command or action | What it checks and refuses |
|---|---|---|
| 1. Look ahead, while 0.9.x serves | `tokeirad storage visibility-upgrade --config <locator> plan` | Read-only. Shows the number of runs and any unresolved run |
| 2. Save the schedules, and back up | Save every schedule's definition from every node, as below. Let running batch operations finish. Then take a backup of the DSQL cluster | Nothing in Tokeira checks any of it |
| 3. Stop everything | Stop the autoscaler first, because it can start nodes. Then stop every node and embedded engine gracefully, then the controller | — |
| 4. Plan | Step 1's command again. Keep its digest | Shows live leases and claims: if there are any, wait 30 seconds and plan again. If a run is unresolved, start 0.9.x again and create the schedules in it: the store hasn't changed yet |
| 5. Apply the schema | `tkr schema setup --confirm-stopped-writers`, or `Engine::migrate` | Refuses while any lease or claim is live, without the confirmation, or if the schema is older than V136. Then shuts 0.9.x out |
| 6. Apply the visibility upgrade | `tokeirad storage visibility-upgrade --config <locator> apply --plan-digest <digest> --confirm-stopped-writers` | Refuses if the schema isn't 1.32's, a lease or claim is live, the plan has changed, or a run is unresolved |
| 7. Start 1.32 | Start the controller, then the nodes, then the autoscaler; or start the embedded engine. Check that every node is up and that a client's request is answered. Then create the schedules again | A node or embedded engine refuses a store that step 5 or 6 hasn't finished, so one that has started shows that both are done |

**The point of no return is step 5.** Until it records its first migration, 0.9.x can start again on the same store.
After it, going back means stopping everything, restoring the backup and starting 0.9.x on the restored cluster. Either
way the schedules are gone from step 3 on, and the operator creates them again.

**What the backup holds.** Writes made between the backup and the stop are lost by a restore. An operator who can't
accept that takes the backup after step 3. That lengthens the stop by the time the backup takes.

**An embedded host** does steps 4 to 6 in its own code: it opens the store with `embedded_maintenance_store`, plans and
applies with `visibility_maintenance`, and calls `Engine::migrate` between the two. The opener refuses while a lease or
claim is live, so an embedded host can't do step 1.

**Saving the schedules.** 0.9.x keeps a schedule only in the memory of the node that created it, and no node knows the
schedules of another. So the operator asks each node at its own address, not through a load balancer, and asks an
embedded engine through its own client:

- For each namespace, list the schedules, then describe each one and keep the whole answer. The list alone isn't enough,
  because it leaves out most of the action.
- Do it shortly before step 3. A schedule created or changed after that, or lost by a node that restarts, isn't in what
  was saved.
- In step 7, create each schedule from the saved definition, its paused state, remaining actions, memo and search
  attributes included. 1.32 stores it durably, so one call to any node is enough.
- The new schedule begins at its creation. Its times between the stop and then aren't caught up by themselves. Where
  they matter, run a backfill over that range.
- The new schedule doesn't know the runs that the old one started, so its overlap policy doesn't count them.

**Batch operations.** A graceful stop doesn't wait for a running batch operation, so let it finish before step 3. One
that is cut short leaves the runs it has reached changed and the others untouched, and no node remembers it. Starting it
again in 1.32 can also act on runs that it had reached, if they still match: a signal then arrives twice.

### What the service does while it is stopped

Workers and clients get connection errors, and the SDKs retry. The timers and timeouts of runs keep counting. Those that
fell due fire when 1.32 has swept their shard: a timer fires late, and an activity whose timeout fell inside the stop
times out and is retried under its retry policy. No schedule starts anything until the operator has created it again.

### When a step is missed

| Mistake | What happens | What refuses it |
|---|---|---|
| A node, embedded engine or autoscaler still runs at step 5 | The schema command names it and records nothing. 0.9.x keeps running | Requirement 2.1, new |
| 0.9.x is started again between steps 3 and 5 | It serves, without its schedules. Step 5 then refuses, as above. Its new writes aren't in the backup | Requirement 2.1, new |
| 0.9.x is started after step 5 | It refuses: "a later release migrated it" | 0.9.1's own schema check |
| A fleet node was paused or cut off during the upgrade and resumes | Its renewals and its writes to runs fail, because the epoch has moved. It then registers with the controller again, and 1.32's refuses it, so it gets no new lease | The lease fence, once step 5 has advanced the epochs; Requirement 9, new |
| Step 5 is interrupted | Neither release starts until the command has run again and finished, unless it stopped before the first migration was recorded; then 0.9.x still starts | Both schema checks |
| Step 6 is interrupted | 1.32 refuses to start. The same command with the same digest continues | The visibility marker |
| 1.32 is started before step 5 | It refuses, names the schema command and writes nothing. An embedded engine names `Engine::migrate` | The schema check; Requirement 8, new for embedded engines |
| 1.32 is started before step 6 | It refuses and names the visibility upgrade | The visibility marker |
| Step 5 is run although a run is unresolved | Step 6 refuses for the whole store. The operator repairs the evidence, or restores the backup | The visibility apply. Step 4 exists to prevent this |
| The store is older than 0.9.0 | Step 5 refuses and names 0.9.1 | Requirement 2.10, new |
| **A 0.9.x process that holds no lease and no claim still runs at step 5** | It isn't seen. A fleet node like that can still change namespaces and other settings, and 1.32's controller refuses it later | **Nothing at step 5. The operator checks** |
| **A 0.9.x controller is left running** | It hands shards to any node that registers with it, a forgotten 0.9.x node included | **Nothing. The operator checks** |
| **A 0.9.x autoscaler is started after step 5** | It makes no schema check, can take the leader's lease again and can start or stop nodes. It writes no run | **Nothing. The operator checks** |
| **A single 0.9.x process was suspended together with its clock, and wakes after step 5** | It believes its claim is good until its next renewal, at most 20 seconds, and can write to runs in that time, because its writes carry no fence | **Nothing. The operator checks** |
| **A schedule wasn't saved before step 3** | It is gone, and the backup doesn't hold it. The operator writes it again from their own records | **Nothing. The operator checks** |
| **The backup was skipped or is unusable** | There is no way back after step 5 | **Nothing. The command only asks** |

The six rows in bold are the ones the runbook tells the operator to check in person. 0.9.x can't be changed to detect
them, and a guard in 1.32 can't see a process that has written nothing.

A process running alone that was killed, not stopped, leaves its claim to expire. Step 5 refuses for up to 60 seconds,
and the first start of 1.32 as a single process then waits 5 minutes before it admits work, as any takeover of an
expired claim does. A graceful stop avoids both.

## Architecture

```mermaid
sequenceDiagram
    participant Op as Operator
    participant Old as 0.9.x processes
    participant Cmd as 1.32's commands
    participant DB as Store
    participant New as 1.32 nodes
    Op->>Cmd: visibility plan (0.9.x still serves)
    Op->>Old: save every schedule from every node, let batch operations finish
    Op->>Op: back up
    Op->>Old: stop every process
    Op->>Cmd: visibility plan, keep the digest
    Op->>Cmd: schema command, confirmed
    Cmd->>DB: refuse if a lease or claim is live
    Cmd->>DB: one transaction: clear every lease, advance every epoch, write the floor
    Cmd->>DB: record 1.32's migrations, which 0.9.x refuses at start
    Op->>Cmd: visibility apply with the digest
    Cmd->>DB: restore missing values, store ordered words, complete the marker
    Op->>New: start
    New->>DB: check schema, floor and marker, take leases reading the floor
    Op->>New: check that every node is up and answers, then create the schedules again
```

```mermaid
sequenceDiagram
    participant Op as Operator
    participant Cmd as New release's commands
    participant Old as Nodes, previous release
    participant New as Nodes, new release
    participant DB as Store
    Op->>Cmd: apply the new release's schema
    Cmd->>DB: expand migrations, the floor stays
    Note over Old: keeps serving, and a restart accepts the newer schema
    Op->>New: rolling restart, one node at a time
    Note over New: reads every form, writes old forms only
    Op->>Cmd: finish-upgrade plan, then apply with the digest
    Cmd->>DB: check every lease and claim, raise the floor
    Note over New: within 5 s: writes new forms
    New->>DB: background passes convert old rows, run by run, fenced
```

## Components and Interfaces: Stage One

### The release floor (`crates/tokeira-storage/src/dsql/release_floor.rs`, new)

The floor is a single row: `store_release_floor(name, release, revision, raised_at)`, with `name = 'store'`.

- **Revision is a key column.** `(name, revision)` has a unique index, so `revision` is a key column, like the lease's
  epoch (V082).
- **How a take reads it.** In its own transaction: `SELECT release, revision FROM store_release_floor WHERE name =
  'store' FOR KEY SHARE`.
- **How a later release raises it.** The raise writes `revision + 1`. That conflicts with every such read, and DSQL
  fails whichever of the two transactions commits last. 1.32 has no code that raises. Its reads have to be right for
  good, so this rule is checked live before anything relies on it, with the raise run as a plain statement
  (Requirement 10).

```rust
/// Major, minor and patch, ordered field by field. Pre-release and build suffixes are not part of a floor.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct Release { pub major: u16, pub minor: u16, pub patch: u16 }

pub struct ReleaseFloor { pub release: Release, pub revision: i64 }

pub trait ReleaseFloorRepository {
    /// None on a store that no floor-aware schema command has touched.
    async fn read(&self, tx: &mut Tx) -> Result<Option<ReleaseFloor>>;
    /// The same row `FOR KEY SHARE`, for a transaction that takes a lease or claim.
    async fn read_for_take(&self, tx: &mut Tx) -> Result<Option<ReleaseFloor>>;
    /// Writes revision 1, or leaves the row that is there.
    async fn write_first(&self, tx: &mut Tx, release: Release) -> Result<()>;
}
```

- **How releases are stored.** As `major.minor.patch` text, parsed into `Release`. No dependency is added.
- **The binary's own release.** It comes from the package version of `tokeira-build-info`, without a pre-release suffix.
  The workspace version is set to 0.10.0 before any build can write a floor. A build that still carried a 0.9 number
  would write a floor that no 1.32 store should have, and 1.32's controller would refuse it.
- **An in-memory store** belongs to one process, so it has no floor row and always allows its own release.

### Who writes the floor, when, and with which value

- **Who.** The schema command writes it: `tkr schema setup`, `Engine::migrate`, or an embedded engine creating the
  schema of an empty store. All three apply migrations through `crates/tokeira-storage/src/dsql/migration.rs`, so the
  code is there once.
- **When.** Just before the first migration above V136 is recorded. The table is created first, with its own
  migration's bytes, as `CONTROL_LEASE_BOOTSTRAP_SQL` already does for V067. The numbered migration then records it.
  So no store ever has a 1.32 schema and no floor.
- **Which value.** `OLDEST_COMPATIBLE_RELEASE`, a constant that every release sets. For 1.32 it is 1.32 itself: no 0.9
  release reads the floor, and none can read what 1.32 writes. An empty store and a store from 0.9.x get the same value.
- **Afterwards.** A patch release of 1.32 finds the floor at or below its own release and leaves it alone. The release
  after 1.32 sets its constant to 1.32, accepts the store, and raises the floor through `finish-upgrade`.

### The schema command shuts 0.9.x out (`crates/tokeira-storage/src/dsql/migration.rs`, `apps/tkr/src/commands/schema.rs`)

On a served store where no migration above V136 is recorded, the command does this before anything else:

1. Refuse if the ledger's head is older than V136, naming 0.9.1.
2. Read every lease and both ownership claims. Refuse if one is live, naming its owner and expiry.
3. Print what will happen: the migrations to apply, and that going back afterwards means restoring the backup and
   losing later writes. Go on only with `--confirm-stopped-writers`, or the same confirmation passed to
   `Engine::migrate`. `--yes` alone isn't enough.
4. Create `store_release_floor` if it is missing.
5. Run the **closing transaction**:
   - read both ownership claims `FOR UPDATE`, by key, and refuse if one is live;
   - refuse if any lease names an owner and hasn't expired;
   - `UPDATE shard_lease SET owner = NULL, epoch = epoch + 1, node_endpoint = NULL`, for every row;
   - insert the floor row, or leave the one that is there.
6. Apply the missing migrations as today, one statement each.

Why it is safe:

- **It writes every lease row,** released ones included, so a lease that an old node takes or renews at the same moment
  conflicts with it, and only one of the two commits. If the old node wins, the command checks again and refuses. A
  store has one lease row per shard, 32 by default, so the transaction is small.
- **A paused fleet node can't use its old lease.** Without this step it could: its renewal checks only the epoch, and
  0.9.1 allows a renewal of a lease that expired long ago if nobody took it. With the epoch advanced, its renewals and
  its writes to runs fail. It could still take a lease anew if a controller told it to, which is why 1.32's controller
  refuses it.
- **A stopped autoscaler's name leaves its row,** so no lease names an owner from 0.9.x.
- **An expired claim is left as it is.** Its next taker then still waits 5 minutes, which outlasts any transaction a
  killed single process had begun.
- **An interruption is safe at every point.** Before the first 1.32 migration is recorded, 0.9.x still starts, and the
  next run repeats every check. After it, 0.9.x can't start, and the next run applies what is missing.
- **Two gaps are caught later.** One is an old process that starts in the moment between the closing transaction and the
  first recorded migration. The other is an old process that takes, during that transaction, a shard or claim that has
  never had a row: it inserts the row, and an insert conflicts with nothing the transaction wrote. Neither is seen here.
  Each then holds a live lease or claim, and the visibility apply refuses because of it.

### The schema check (`crates/tokeira-storage/src/dsql/schema_compatibility.rs`)

The assessment stays pure. It gains the floor and the binary's release as inputs:

- **Known migrations.** Every migration the binary knows keeps today's name, checksum and digest checks. The digest is
  checked on the newest `schema_compatibility` row at or below the binary's own maximum, because a later release writes
  rows beyond it.
- **Newer migrations.** Versions beyond `maximum_readable_version` must follow on without a gap. They are accepted when
  `floor ≤ release`. An accepted newer schema takes no migration claim and writes nothing.
- **Refusals.** `BelowReleaseFloor { floor, release }` when the floor is above the binary, and `MissingReleaseFloor`
  when a migration above V136 is recorded without a floor.

### Start order (`crates/tokeira-engine/src/lib.rs`)

A 1.32 process does these in order, and stops at the first refusal having written nothing:

1. check the schema and the floor;
2. check the visibility marker, as `ensure_visibility_upgraded` does today;
3. take the ownership claim if it runs alone, or register with the controller;
4. take leases and sweep each shard, as today.

### Embedded engines (`crates/tokeira-engine/src/lib.rs`)

- **`Engine::migrate(&config, confirmation)`** runs the schema command's steps, waits for index builds and returns. It
  starts no runtime.
- **Start on a served store** never applies a migration and never waits for a build. When migrations are missing it
  refuses with "call `Engine::migrate` first", whatever the migration policy says.
- **Start on an empty store** still creates the schema, because nothing has been served yet. That takes as long as
  applying every migration: 1,209 seconds on a fresh DSQL cluster in a live run. It happens once and doesn't grow with
  data.

### The visibility upgrade (`crates/tokeira-engine/src/storage_maintenance.rs`, `crates/tokeira-projection/src/dsql_upgrade.rs`)

The command keeps its behaviour: a read-only plan, an apply bound to the plan's digest, a durable position, and the
refusals of Requirement 6. Stage one changes one thing: **the plan accepts a store at V136,** where today it needs
1.32's own schema. The plan reads only tables that exist at V136. So an operator learns of an unresolved run while 0.9.x
still serves, or at the latest before the step that can't be undone. The digest covers the binary's own migrations and
the published runs, so the schema command doesn't change it. The apply keeps the full schema check.

A plan made while 0.9.x serves shows live leases, and its digest is out of date as soon as a run is published. It tells
the operator about size and damage; the plan made after the stop is the one to apply.

### Floor reads at takes (`crates/tokeira-storage/src/dsql/run_repository/leases.rs`, `control_lease.rs`, runtime)

- **Every take reads the floor** in its transaction: `try_acquire_bundle`, which the autoscaler also uses, and the
  acquisition of `tokeirad-owner` and `embedded-owner`. The `schema-migration` claim doesn't, because it is taken before
  the floor's table exists.
- **Renewals don't.** A raise succeeds only when every lease and claim belongs to a node at the target release, so no
  renewal can carry an older node past it.
- **A node below the floor stops.** The take fails with `BelowReleaseFloor`, naming both releases. A fleet node stops
  admitting work, reports the reason through the drain state its heartbeat already carries, drains and exits. A process
  running alone fails its start. No path retries.

### The controller refuses older nodes (`crates/tokeira-controller/src/connect_service.rs`)

A node already reports its Tokeira version when it registers. The controller parses it and compares it with
`OLDEST_COMPATIBLE_RELEASE`, which is 1.32 for 1.32's controller. An older or unreadable version gets
`FAILED_PRECONDITION` with a message naming both releases. A 0.9.1 node answers that by reconnecting with a backoff, and
is never told to take a shard.

**Why the schema and the lease fence aren't enough.** Suppose a 0.9.1 node is paused through the upgrade and wakes when
1.32's controller is up. It checked the schema when it started and doesn't check again. Its old leases fail, but it
keeps running and registers. The closing transaction has cleared every lease's owner, and the controller gives shards
without an owner to whichever nodes have registered. The node would take them at a new epoch, so its writes would pass
the fence, and it reads no floor. It would then serve part of the upgraded store, and fail on every run that 1.32 has
closed or updated. Only the refusal prevents that.

**No store read is needed.** Once a later release raises the floor, a 1.32 node below it is stopped by its first take.

## Components and Interfaces: Stage Two

### Upgrading from one release to the next

- **The schema command leaves the floor alone.** Its closing step never runs, because every store it accepts already has
  a floor.
- **One release at a time.** `OLDEST_COMPATIBLE_RELEASE` is the release before. The schema command refuses to apply, and
  the binary refuses to start, while the floor is below that release, while a served store has no floor, or while a
  conversion the previous release started is incomplete. The message names the step to finish first. So a release only
  ever meets its predecessor's forms, and can drop a read path once the conversion that retired its form has completed.
- **Contract migrations.** Each carries `requires_floor` in the build-time migration list (`schema_contract`). The
  command applies one only when the floor is at least that value, and raises the floor to the introducing release when
  it does.

### Node release records (`crates/tokeira-storage/src/dsql/release_floor.rs`)

- **One row per owner.** `node_release(owner, release, recorded_at)`, written with an upsert once at start. The owner is
  the name the node writes into `shard_lease.owner` and `tokeira_control_lease.owner_id`. A process that uses two names
  writes two rows. It writes them after its schema, floor and marker checks and before it takes or registers anything.
- **A record speaks for one process.** Owner names are random ids made at each start. So a node that goes back to 1.32
  has a name without a record, and counts as older.
- **1.32 nodes have none,** and need none: an unrecorded owner blocks finishing until a node of the new release has
  taken its lease or claim.
- **Pruning.** `finish-upgrade apply` deletes records older than a day whose owner holds no lease or claim. The day
  spares a node that has recorded itself and hasn't taken its first lease yet.

### Finishing an upgrade (`apps/tokeirad`, `tokeirad storage finish-upgrade`)

This is the only code that raises the floor, apart from a contract migration. `ReleaseFloorRepository` gains the raise,
conditioned on the revision, which never lowers the release:

```rust
async fn raise(&self, tx: &mut Tx, expected: &ReleaseFloor, to: Release) -> Result<RaiseOutcome>;
```

**`plan --to <release>`** reads, without writing, the floor, the lease of every execution home, the autoscaler's lease
and both ownership claims. It joins `node_release` and prints JSON with:

- each owner, its recorded release or `unrecorded`, whether it is live, and whether it blocks;
- the digest of that list: owner, epoch or fence token, release and blocking state. It leaves out expiry times, which
  every renewal changes;
- the sentence "After apply, releases below `<release>` refuse to start on this store; going back needs a restore from
  a backup."

**`apply --to <release> --digest <d>`** first checks that `<release>` is its own release and that its schema is fully
applied, because the raise needs the unique index. Then it runs one transaction:

1. read the floor `FOR UPDATE`;
2. read each execution home's lease row `FOR KEY SHARE`, and each ownership claim `FOR UPDATE`, one by one by key, as
   DSQL's locking reads need;
3. rebuild the list and compare the digest;
4. refuse with the blockers if any remain;
5. raise the floor and prune old release records.

A conflict re-runs the transaction once and then refuses with "plan changed; plan again".

**Why leases are read `FOR KEY SHARE`.** Owners renew each lease every second, and every write to a run reads its lease
row `FOR KEY SHARE`. A `FOR UPDATE` read counts as a write of the row, so it would lose to renewals for ever on a busy
fleet and would fail live commits. `FOR KEY SHARE` lets renewals and commits through, because they write no key column.
A change of owner writes the epoch, a key column, so it still conflicts.

**Why claims are read `FOR UPDATE`, expired ones included.** A renewal that began before a claim expired could commit
beside the raise and leave an older process holding it. The lock makes the two conflict. There are two claim rows,
renewed every 20 seconds, so one retry is enough. An expired claim doesn't block, because nobody can renew it.

**Why the autoscaler's lease doesn't block.** Its owner writes no run, and a stopped autoscaler's random name can stay
in the row for ever. An autoscaler below the floor can't take the lease again, because its take reads the floor.

**When the floor is already at the target,** the plan says that nothing is left to raise.

### Status (`apps/tokeirad`, `tokeirad storage upgrade-status`)

It prints the floor, the schema version with any missing migration, the visibility marker and its position, and each
lease and claim with its owner, recorded release and whether it is live. It marks owners that are unrecorded or older
than its own release. It reads in the `Maintenance` class and writes nothing.

### The floor cache (`crates/tokeira-runtime`)

The runtime caches the floor. Every take refreshes it, and a timer refreshes it every 5 seconds. A failed refresh keeps
the last answer, which can only be too cautious because the floor never falls. The choice of form below reads the cache.

### Forms held back (`crates/tokeira-storage/src/codec.rs`, `crates/tokeira-runtime/src/lane.rs`)

- **Two levels.** `FormLevel::Previous` applies while the cached floor is below the binary's own release, and
  `FormLevel::Current` from then on. No release number is written into the code.
- **Lowering is pure and idempotent:** `lower_events(&mut [HistoryEvent])` and `lower_state(&mut WorkflowState)`. Where
  the previous release has no way to record something, such as a new kind of request, the edge refuses it below the
  floor as the previous release does.
- **Where lowering runs.** The lane lowers a transition's new state and events after the kernel returns and before the
  commit. The commit derives its work rows from the lowered state, and the lane caches the lowered values. The kernel
  doesn't change.
- **Other stored values are held back at their own encoders:** namespace documents, outbound intents, visibility rows
  and each table a release writes in a new form.
- **How the list is proven complete.** The previous release's decoders are a test dependency, taken from its tag. A test
  writes everything the release can write below the floor and reads it back with them. Comparing envelope tags isn't
  enough: 1.32 writes new event kinds inside a batch that carries the old tag.
- **Derivation follows the floor too.** A release that changes how a state derives its work rows keeps the previous
  derivation behind `FormLevel::Previous`.

### Visibility (`crates/tokeira-projection/src/dsql_upgrade.rs`, `dsql_store.rs`, `dsql_attributes.rs`)

This is used by a release that changes what the index stores for a run. A release that doesn't needs none of it.

- **The projector** writes no new row form at `FormLevel::Previous`.
- **The query compiler** keeps the previous release's matching while the pass's marker is incomplete. The marker is
  cached and refreshed every 5 seconds.
- **The pass** runs on the node that holds shard 0's lease, once the floor reaches the release. It pages publication
  keys from the position kept in its row of `execution_visibility_attr_copy`. For each run it:
  1. reads the published version and the run's evidence;
  2. writes the insert-only rows at that version, publishing a recovered entry through the guarded sink;
  3. reads the version again and accepts a move, because the projector wrote the newer entry complete.
  
  It advances its position by compare-and-swap on the old position, so if two owners process the same page they make
  the same writes and the loser drops its advance. It reads in the `Projection` class with 16 runs in flight.
- **Unresolved runs** go to `visibility_unresolved(publication_key, reason, published_epoch, published_seq, found_at)`.
  The projector deletes a run's row when it publishes a complete entry for it.
  - `tokeirad storage visibility-upgrade status` prints the counts and the list.
  - `repair plan --runs <keys>` and `repair apply --digest <d>` recover named runs from evidence the operator restored,
    each fenced by its published version.

### Work rows (`crates/tokeira-storage/src/dsql/run_repository/derived_record.rs`, `commit.rs`)

- **The stamp.** `workflow_hot.derived_version` is a nullable `SMALLINT`, written in the hot-row upsert beside
  `derived_kinds`. `DERIVATION_VERSION` starts at 1, which is 1.32's derivation, and NULL reads as 1. That is right for
  rows 0.9.1 wrote as well, because 1.32's takeover repair, which reads every dispatch row of the shard, brought them
  to its own derivation.
- **When a commit treats the record as unknown.** When the stamp is older than the derivation in force, or
  `derived_kinds_seq` differs from `transition_seq`. It then reads and rewrites every kind, as it does today for an
  unknown record.
- **The conversion.** `derived-rows` runs on the runner below. It selects runs whose stamp is older than the derivation
  in force, or whose stamp sequence is stale. For each one it locks the hot row `FOR UPDATE` with the expected
  `transition_seq`, derives the rows again, writes them and the record, and stamps the run. It doesn't advance
  `transition_seq`. It starts only when the floor reaches a release whose `DERIVATION_VERSION` is higher than its
  predecessor's.
- **The home-index walks.** Today `sweep_shard_inner` walks both dispatch home indexes before the shard serves, and the
  walk's time grows with the shard's rows. Two conversions take its place:
  - `workflow-dispatch-home` and `activity-dispatch-home` page `list_workflow_dispatch_for_home` and
    `list_activity_dispatch_home_page`. They reconcile each run they find with today's repair functions. Repair of a run
    that no longer exists deletes its rows.
  - They run once on each shard, when the floor first reaches a release whose takeover doesn't walk, which is the
    release that brings `durable-deadlines-immediate-serving`. They run again whenever the derivation changes. Until
    that release, the takeover walk stays where it is.
  - While they run, a stale row of a closed or vanished run is rejected by the start transition, and the discovery pass
    that meets it deletes it. An activity row without a queue digest isn't offered until the walk or a commit to its run
    rewrites it, so that activity waits but is never started wrongly.

### The background conversion runner (`crates/tokeira-runtime/src/conversion.rs`, new)

```rust
/// What a conversion pages: hot rows, or one of the two dispatch home indexes.
pub enum Source { Hot, WorkflowDispatchHome, ActivityDispatchHome }

pub trait Conversion: Send + Sync {
    fn name(&self) -> &'static str;
    fn source(&self) -> Source;
    /// The floor at which the conversion starts.
    fn release(&self) -> Release;
    /// From the narrow columns of a page of `workflow_hot`; a home-index source converts every run it finds.
    fn needs(&self, row: &HotRowHeader) -> bool;
    /// In a transaction fenced by the shard lease and the run's sequence.
    async fn convert(&self, tx: &mut Tx, run: &HotRowHeader) -> Result<Converted>;
}
```

- **Progress rows.** `background_conversion(name, shard_id, release, position, completed_at)`. The owner of a shard
  creates the shard's row the first time it runs the conversion with the floor at `release`.
- **How it runs.** While the shard answers, the owner pages the conversion's source for the shard in key order, 100 rows
  at a time, in the `Maintenance` class, with 16 runs in flight. It moves `position` after each page. A conflict with a
  live commit is skipped, because a commit of the current release leaves the run converted.
- **Completion.** A conversion is complete when every shard's row has `completed_at`. `upgrade-status` reports it.
- **Users.** `derived-rows`, the two home-index walks, and the deadline record of `durable-deadlines-immediate-serving`,
  whose `needs` is `next_due_seq IS DISTINCT FROM transition_seq`.
- **What the runner reports.** `older_release_may_write()` is true while the cached floor is below the binary's own
  release. `conversion_complete(name)` is true once every shard's row has `completed_at`. A component that keeps a
  fallback for older rows uses both.

### Handover of a process running alone (`crates/tokeira-engine/src/node_claim.rs`, `crates/tokeira-engine/src/lib.rs`, `apps/tokeirad`)

- **The request column.** `tokeira_control_lease.handover_to` is a nullable `TEXT`.
- **Starting a successor.** `tokeirad --successor`, or the embedded `Engine::prepare_successor` followed by `take_over`,
  does every start step except taking the claim and serving. Then it writes `handover_to = <its owner>` where the
  claim's owner is the current one.
- **What the predecessor does.** Its renewal, every 2 seconds once `durable-deadlines-immediate-serving` lands, returns
  `handover_to`. When it is set, the predecessor runs its graceful stop: it stops admitting work, drains commits for at
  most 5 seconds, closes its listener and releases the claim. A graceful stop for any other reason does the same.
- **What the successor does.** It polls the claim row every 250 ms without the acquire window. It takes the released
  claim, so no 5-minute wait applies, then takes every lease at a new epoch, binds its listener and serves.
- **A predecessor that doesn't know of handovers.** 1.32 ignores the column. The successor reports "prepared; waiting
  for the predecessor to stop" and takes the claim when the predecessor's graceful stop releases it.

### Retiring the old conversions

**What is removed:**

- `crates/tokeira-storage/src/placement_upgrade.rs`, `run_repository/placement.rs`, `placement_ready` and the engine's
  call to it;
- the CHASM backfill and the legacy branch of the current-pointer read in
  `crates/tokeira-storage/src/dsql/chasm_node.rs`;
- `outbound_upgrade.rs`, `run_repository/outbound_upgrade.rs`, `outbound_ready`, and the `tokeirad storage
  outbound-recovery` command;
- the visibility attribute copy, and the stopped visibility upgrade with its start refusal;
- the schema command's closing step.

**The start check that replaces them** passes when the store is empty, or when it has a floor row and all four markers
are complete: placement, outbound recovery, CHASM backfill and visibility words. The floor row alone isn't enough,
because 1.32 writes it before the visibility upgrade has run. If the check fails, start refuses with "upgrade this store
through 1.32 first" and writes nothing.

**Tables dropped later.** `chasm_current_run` and `execution_visibility_attr_index` lose their readers here. Contract
migrations drop them in a later release, which needs a floor at or above this release.

## Data Models

Stage one:

| Table | Column or index | Type | Written by | Read by |
|---|---|---|---|---|
| `store_release_floor` | `name` (key), `release`, `revision`, `raised_at` | `TEXT`, `TEXT`, `BIGINT`, `TIMESTAMPTZ` | schema command; from stage two, `finish-upgrade apply` | schema check, every take |
| `store_release_floor` | unique index `(name, revision)` | `ASYNC` | — | makes `revision` a key column |

Stage two, each in the release that first uses it:

| Table | Column or index | Type | Written by | Read by |
|---|---|---|---|---|
| `node_release` | `owner` (key), `release`, `recorded_at` | `TEXT`, `TEXT`, `TIMESTAMPTZ` | each node at start | `finish-upgrade`, `upgrade-status` |
| `background_conversion` | `(name, shard_id)` key, `release`, `position`, `completed_at` | `TEXT`, `INTEGER`, `TEXT`, `BYTEA NULL`, `TIMESTAMPTZ NULL` | the runner | the runner, `upgrade-status` |
| `visibility_unresolved` | `publication_key` (key), `reason`, `published_epoch`, `published_seq`, `found_at` | `TEXT`, `SMALLINT`, `BIGINT`, `BIGINT`, `TIMESTAMPTZ` | the visibility pass | `visibility-upgrade status`, `repair` |
| `workflow_hot` | `derived_version` | `SMALLINT NULL` | every commit, the conversion | commits, the conversion |
| `tokeira_control_lease` | `handover_to` | `TEXT NULL` | a successor | the claim's renewal |

**Migration rules.** Each table is one `CREATE TABLE IF NOT EXISTS`, each column one `ALTER TABLE … ADD COLUMN IF NOT
EXISTS`, and the index one `CREATE UNIQUE INDEX ASYNC IF NOT EXISTS`. One statement per migration, numbered above the
head at the time, in DSQL's DDL subset (`crates/tokeira-storage/AGENTS.md`). All of them are expand migrations.

**In memory,** in stage two: the floor cache, the visibility marker cache, and each runner's in-flight set. None of
these is authoritative.

## Feature Interactions

The planned stop meets every one of these with the service silent. Stage one changes no run's state, so each resumes
from what 0.9.1 committed.

- **Workflow pause:** a paused run stays paused through the upgrade, and unpauses under 1.32 as usual.
- **Activity pause:** a paused activity stays paused. Its attempt and heartbeat details are read from the state 0.9.1
  wrote.
- **Sticky queues:** workers reconnect to 1.32. A task on a sticky queue whose worker is gone times out to the normal
  queue, as after any restart.
- **Transient and speculative workflow tasks:** one that a worker held at the stop ends by its timeout, as after any
  restart.
- **Buffered events:** they are part of the state. 1.32 reads 0.9.1's, and in stage two lowering covers buffered events
  as it covers history.
- **Reset:** 1.32 can reset a run whose history 0.9.1 wrote, because it reads every older form.
- **Continue-as-new:** a successor intent that 0.9.1 left pending is delivered by 1.32, which reads version 1 intents.
- **Schedules and batch operations:** 0.9.1 commits neither, so neither resumes. The operator carries the schedules
  across.
- **Closed runs:** they aren't rewritten. Only their visibility rows gain what the visibility upgrade adds.

## Correctness Properties

Properties 1 to 5 belong to stage one, and 6 to 15 to stage two.

### Property 1: Nothing below the floor takes a lease or claim

*For any* interleaving of floor raises with takes of leases and claims by nodes of any release, no take by a node below
the floor commits after the raise that put it there. A take refused for that reason isn't tried again. A take by a node
that the floor allows is never refused because of the floor.

**Validates: Requirements 5.1, 5.2, 5.3, 5.4**

### Property 2: A store is accepted exactly when its floor allows it

*For any* ledger of a verified known prefix and any suffix, and any floor or none, the assessment accepts if and only if
the suffix has no gap, the floor is at or below the binary's release, and a floor exists whenever a migration above V136
is recorded. Every check on the known prefix gives the same result as without a floor.

**Validates: Requirements 3.5, 4.1, 4.2, 4.3, 4.4, 4.5**

### Property 3: The closing transaction shuts out every earlier owner

*For any* set of leases and claims, any interleaving with an old node's takes, renewals and fenced writes, and any point
at which the schema command is interrupted and run again:

- a run of the command that finds a live lease or claim records no migration;
- after the closing transaction commits, no lease row that it wrote names an earlier owner, and no write fenced by an
  earlier epoch commits;
- a take that inserted a row beside it leaves a live lease or claim, which the visibility apply's own check finds;
- expired claims are unchanged;
- whenever a migration above V136 is recorded, the floor row exists and holds 1.32;
- the repeated run ends in the same schema and floor as an uninterrupted one.

**Validates: Requirements 2.1, 2.2, 2.3, 2.5, 2.6, 2.7, 2.8, 2.9, 3.2, 3.3, 3.4**

### Property 4: 1.32 serves only a prepared store, and a refusal writes nothing

*For any* combination of applied migrations, floor row, visibility marker, stored rows and kind of process, start
proceeds exactly when the store is empty and the process may create its schema, or when the schema, the floor and the
marker are all in place. Every refusal names the step to run and leaves the store as it was.

**Validates: Requirements 7.1, 7.2, 7.3, 8.1, 8.3, 8.4**

### Property 5: The controller admits a node by its release

*For any* version text a node reports, the controller registers the node if and only if the text parses to a release at
or above the oldest it works with, and a node it refuses never appears in a placement.

**Validates: Requirements 9.1, 9.2**

### Property 6: The floor is raised only when it is safe, and never falls

*For any* interleaving of raises, takes, renewals, expiries and run commits, by nodes with and without a release record,
the floor's release never decreases. A raise commits only when every listed lease and every unexpired claim belongs to a
node recorded at the target, so an owner without a record always blocks it. No lease renewal or run commit fails because
of a raise, and a raise to the release the floor already has writes nothing.

**Validates: Requirements 14.4, 15.3, 15.4, 15.5, 15.7, 15.8, 15.9, 15.10**

### Property 7: Releases are taken one at a time, and removals wait

*For any* list of migrations, floor and set of conversion progress rows, the schema command applies a contract migration
only when the floor is at or above its requirement, and the floor it leaves is at least the introducing release. It
applies nothing, and the binary doesn't start, while the floor is below the previous release or a conversion the
previous release started is incomplete. Without a contract migration the floor is unchanged.

**Validates: Requirements 13.4, 13.5, 18.1, 18.2, 18.3, 18.5**

### Property 8: The previous release reads everything written below the floor

*For any* history of commits, publications and settings made while the floor is below the new release, lowering is
idempotent, and the previous release's own decoders accept every stored value and read back what was lowered. The new
release reads both forms.

**Validates: Requirements 13.2, 13.3, 19.1, 19.2, 19.4, 19.7**

### Property 9: Memory, storage and work rows agree below the floor

*For any* sequence of transitions at `FormLevel::Previous`, the lane's cached state equals the decoded stored state, and
the stored work rows equal what the previous release derives from that state.

**Validates: Requirements 19.3, 19.6**

### Property 10: Visibility writes and matches as the previous release until its switches

*For any* publication made while the floor is below the release, no new row form is written. *For any* predicate
compiled while the pass's marker is incomplete, the SQL equals the previous release's.

**Validates: Requirements 20.2, 20.3**

### Property 11: The visibility pass converges without inventing

*For any* interleaving of projector publications with the pass, every published run ends either complete at its
published version or recorded as unresolved. No value the pass writes comes from anything but verified evidence. The
marker completes only after every run has been reached.

**Validates: Requirements 20.4, 20.5, 20.6, 20.7, 20.8, 21.1, 21.3**

### Property 12: A converted run's rows are exactly what its state derives

*For any* mix of stamps, stale records, rows of closed or vanished runs, activity rows without a queue digest, and
concurrent commits, after the passes every run's work rows equal what its state derives under the derivation in force,
its stamp is current, and no dispatch row remains that no state derives. A commit of the current release leaves the
same for its run.

**Validates: Requirements 22.1, 22.2, 22.4, 22.5, 22.8, 22.9**

### Property 13: The runner is resumable and never overwrites a newer commit

*For any* sequence of owner changes and crashes, every run that needs a conversion is converted at least once after the
floor reaches its release, no conversion lands over a later commit, and completion is declared only when every shard has
finished a pass that began after the floor was raised.

**Validates: Requirements 23.1, 23.2, 23.3, 23.4, 23.5**

### Property 14: A handover leaves one process serving

*For any* timing of request, renewal, drain and stop, at most one process admits work at a time. No commit of the
predecessor lands after the successor's lease take. The successor serves within one renewal interval, plus 5 seconds,
plus its lease writes, after the request.

**Validates: Requirements 24.1, 24.2, 24.3, 24.4, 24.5, 24.6, 24.7**

### Property 15: A store that 1.32 never finished is refused without writing

*For any* combination of markers, floor row and store contents, start passes exactly when the store is empty, or the
floor row exists and all four markers are complete. The number of reads doesn't depend on the contents, and a refusal
writes nothing.

**Validates: Requirements 25.2, 25.3**

## Error Handling

| Stage | Condition | Internal handling | External effect |
|---|---|---|---|
| One | Schema command finds a live lease or claim | Refuses before recording anything | Names each owner and its expiry; 0.9.x can still run |
| One | Schema command without the confirmation | Refuses | Says to stop every 0.9.x process and to have a backup |
| One | Closing transaction conflicts with an old node | The checks run once more, then refuse | As a live lease or claim |
| One | Served store older than V136 | Refuses | Says to upgrade to 0.9.1 first |
| One | Embedded start with migrations missing on a served store | Refuses, writing nothing | Says to call `Engine::migrate` |
| One | Listener start with migrations missing | Refuses, writing nothing | Names `tkr schema setup` |
| One | Start before the visibility upgrade is complete | `VisibilityUpgradeRequired` | Names the visibility upgrade |
| One | Visibility apply with an unresolved run, a live lease, or a changed digest | Refuses, changing no visibility row | Names the runs, the count of live leases, or the changed plan |
| One | A migration above V136 and no floor | `MissingReleaseFloor` | Says to run the schema command again |
| One | Floor above the binary | `BelowReleaseFloor` at the schema check | Start refuses; names the floor and says that going back needs a restore from a backup |
| One | A take finds the floor above the node | The take is refused; the node stops admitting work and exits | Requests to that node fail with today's unavailable error; other nodes serve |
| One | A node below the controller's oldest release registers | Registration refused with `FAILED_PRECONDITION` | The node gets no shard; the message names both releases |
| Two | `finish-upgrade apply` finds a blocker, another release's number, or a missing migration | Refuses and names it | Nothing changes |
| Two | `finish-upgrade apply` conflicts | Checks again once, then refuses with "plan changed" | Nothing changes |
| Two | The previous release's upgrade isn't finished | Schema command and start refuse | Names the step to finish first |
| Two | Store that 1.32 never finished | Start refuses, writing nothing | Says to upgrade through 1.32 first |
| Two | Visibility evidence missing or contradictory | The run is recorded as unresolved | That run misses the new matches until repaired or changed |
| Two | A conversion conflicts with a live commit | Skipped | None; the commit converted the run |
| Two | A successor's predecessor never stops | The successor keeps waiting and reports it | The predecessor keeps serving |

## Departures From Temporal v1.32.0

| Concern | Temporal v1.32.0 | Tokeira | Why |
|---|---|---|---|
| The upgrade to this release | Servers accept a newer schema, so old and new can run together (`common/persistence/schema/version.go:9-31`) | One planned stop, for 1.32 only | 0.9.1 can't read what 1.32 stores, and holding back every changed form costs more than a short stop is worth here. |
| A newer schema | Accepted by comparing versions (`common/persistence/schema/version.go:9-31`) | Accepted when a durable floor allows it; known migrations still verified by checksum | Keeps Tokeira's stricter ledger for what a binary knows, and makes "too old to run here" a recorded fact. |
| Switching on new persistence behaviour | Dynamic config after rollout (`common/dynamicconfig/constants.go:1888`) | The floor, raised by one confirmed command | No dynamic config (load-driven admission), and the switch must be durable and fleet-wide at once. |
| Moving visibility | Dual write and a read switch, by dynamic config (`common/persistence/visibility/visibility_manager_dual.go`; `common/dynamicconfig/constants.go:60-73`) | One store, rebuilt in place behind a durable marker | Tokeira has one visibility store; the rebuild touches only what's missing. |
| Old record forms | Converted on read, written through on the next persist (`service/history/workflow/mutable_state_impl.go:519-533`) | The same, plus a background pass for rows that never change | An idle run would otherwise keep its old form for ever. |
| A process running alone | No such mode | A cooperative handover of the claim | One process can't answer while it restarts; the handover bounds that gap. |

## Testing Strategy

- **Property-based tests** (`proptest`), each tagged `// Feature: online-upgrades, Property N`:
  - Properties 1, 2, 3, 6, 7 and 15 in `crates/tokeira-storage`, over generated ledgers, floors, lease tables and
    interruption points, against pure models of the repository;
  - Property 4 in `crates/tokeira-engine`, over the start decision as a pure function;
  - Property 5 in `crates/tokeira-controller`;
  - Properties 8 and 9 over states and events that the kernel generates;
  - Properties 10 and 11 in `crates/tokeira-projection`;
  - Properties 12 and 13 in `crates/tokeira-runtime`, with the in-memory store and a paused clock;
  - Property 14 over the claim's pure decision functions.
- **Model check,** in stage two. `spec/tla/31_release_floor.tla` models the floor raise racing lease takes, claim takes,
  renewals and fenced writes, by nodes with and without a release record. Negative configurations show that a plain read
  of the floor and a raise that skips expired claims each break it. The closing transaction needs no model: each race
  that it has to win is between two writes of one row, which Property 3 and the live proof cover.
- **Unit tests** for fixed edges:
  - each refusal message;
  - release text parsing and ordering, 0.9.10 above 0.9.9 and 0.10.0 above both;
  - the visibility plan on a V136 schema, and its digest before and after the schema command;
  - an accepted newer schema takes no claim and writes nothing.
- **DSQL integration tests**, on a throwaway cluster deleted afterwards:
  - the conflict rules of Requirement 10;
  - in stage two, `finish-upgrade apply` while leases are renewed every second and runs commit.
- **The rehearsal of stage one** (Requirement 11), on a store that the `v0.9.1` binaries created and filled. It follows
  the runbook step by step, records each step's time, saves one schedule and creates it again, makes each mistake that
  is refused, and restores the backup. Then it records a later migration by hand and raises the floor by hand, because
  the release after 1.32 relies on what a 1.32 binary does with both, and nothing in 1.32 does either.
- **The live proof of stage two** (Requirement 26): a rolling upgrade of three nodes from 1.32 to the next release with
  a return before finishing, and each background pass on 100,000 runs.
- **Simulation**, in stage two. A turmoil scenario runs a rolling upgrade, a return, finishing and a handover, and
  asserts the Target State.

## Specs and Documentation This Changes

Stage one:

- **`docs/operations/upgrades.md`** (new): the steps above, each with what it refuses, what stops answering and its
  measured time; how to carry schedules across; the way back; and the mistakes the operator must check for in person.
- **`docs/operations/visibility-upgrade.md`:** the plan before the schema step, and a link to the runbook.
- **`crates/tokeira-storage/AGENTS.md`:** the release floor, the closing transaction and the new migrations.
- **`docs/testing/managed-embedded-dsql-live-aws.md` and `docs/testing/dsql-live-suites.md`:** the new live suites, and
  the suites that migrate an older served store.
- **Specs:**
  - `distributed-schema-startup-check` and `managed-embedded-dsql-schema-bootstrap`: the newer-schema rule;
  - `managed-embedded-dsql`: an embedded engine migrates a served store by a call, not by starting;
  - `bounded-visibility-apply`: the plan on a V136 schema;
  - `bundle-lease-fence` and `single-node-claim`: takes read the floor;
  - `shard-placement-membership`: the controller refuses older nodes.

Stage two:

- **`docs/operations/upgrades.md`:** the path from one release to the next, with finishing and the status command.
- **`docs/operations/visibility-upgrade.md`:** the background pass, `status` and `repair`.
- **`docs/operations/outbound-recovery-cutover.md`:** removed.
- **`crates/tokeira-storage/AGENTS.md`:** expand and contract migrations, and the CHASM pointer retirement rule restated
  with the floor.
- **`docs/architecture/042-durable-actionable-state.md`:** work rows written by an older derivation are converted in the
  background, and the "rows complete before serving" invariant applies only to the current derivation.
- **Specs:**
  - `outbound-dispatch-recovery`: its cutover retires;
  - `bounded-visibility-apply`: the copy and the stopped upgrade retire;
  - `dsql-derived-row-record`: the stamp;
  - `activity-dispatch` and `workflow-dispatch`: the home walks leave the takeover and run in the background, and rows
    without a queue digest may wait for them;
  - `single-node-claim`: the handover;
  - `durable-deadlines-immediate-serving`: its deadline conversion runs on the runner.
