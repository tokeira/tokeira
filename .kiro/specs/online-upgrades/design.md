# Design Document

## Overview

Every upgrade follows one path, and one durable row decides where a store is on it: the **release floor**, the oldest
release allowed to run against the store.

- **Expand.** The operator applies the new release's schema while the previous release serves. Floor-aware binaries
  accept a newer schema whenever the floor allows them, so a crashed node of the previous release can still restart,
  and a rollback is a rolling restart.
- **Roll.** Nodes restart one at a time onto the new release. Each records its release under its owner name. The new
  release reads every shape and writes only the old ones, so either release can take any shard.
- **Finish.** `tokeirad storage finish-upgrade` raises the floor once every lease and claim belongs to a node of the new
  release. That is the point of no return, and its plan says so.
- **Convert.** Within seconds every node writes the new shapes. Background passes convert what older releases wrote,
  each run in its own fenced transaction, behind live traffic. The visibility pass ends by switching Text matching.
- **Contract.** A later release removes the old shapes, once the floor guarantees nothing reads them.

The conversions that exist only for stores last run before 0.7.0 are retired: the binaries that wrote those shapes can't
be fenced or seen, so no online path from them exists. A store that old passes once through 0.9.x.

**Availability, in plain words.** None of these steps stops the service:

- applying the schema;
- each restart, which moves that node's shards;
- finishing the upgrade;
- the background passes.

Each moved shard is silent for one lease write once durable deadlines are in place, and until then for today's
acquisition sweep. A process running alone is silent for at most one claim renewal interval, plus a drain of at most 5
seconds, plus its successor's lease writes. A run not yet converted behaves as the previous release until its pass
reaches it, and Text queries keep 0.9.1's matching until the visibility pass ends. Those waits grow with stored data,
but they never hold an answer.

Sources:

- the code at the campaign branch and lane commit named in the requirements;
- Temporal v1.32.0 (AGENTS.md §8): a newer schema is accepted, record shapes convert on read, and new persistence
  behaviour is switched on after rollout;
- `docs/architecture/042-durable-actionable-state.md` for work rows;
- `crates/tokeira-runtime/src/deployment_registry.rs` for durable compare-and-swap records.

## Dependencies and Non-Goals

- **Lands after the 1.32 campaign merges into main,** and before any 1.32 release.
- **0.9.2 is cut separately from `v0.9.1`.** It must ship before 1.32.
- **`durable-deadlines-immediate-serving`** removes the takeover repair and the acquisition sweep. It builds on this
  spec in three ways:
  - its schema is applied by the path this spec defines;
  - its deadline record converts on this spec's runner;
  - its legacy pass runs for as long as the floor says an older release may write.
  
  So it lands after this spec's floor and runner. Until it lands, a rolling restart still sweeps each moved shard.
- **Non-goal:** online paths for stores last run before 0.7.0.
- **Non-goal:** rollback past a raised floor. That is a restore from a backup.
- **Non-goal:** the campaign's v1.32.0 behaviour once the floor allows the new shapes.

## Architecture

```mermaid
sequenceDiagram
    participant Op as Operator
    participant S as Schema command
    participant Old as Nodes, previous release
    participant New as Nodes, new release
    participant DB as Store
    Op->>S: apply the new release's migrations
    S->>DB: expand migrations; write the floor (previous floor-aware release)
    Note over Old: keeps serving; a restart accepts the newer schema
    Op->>New: rolling restart, one node at a time
    New->>DB: record release under owner name; take leases (reading the floor)
    Note over New: reads every shape, writes old shapes only
    Op->>S: finish-upgrade plan, then apply with the digest
    S->>DB: lock every lease and claim, check recorded releases, raise the floor
    Note over New: within 5 s: write new shapes
    New->>DB: background passes convert old rows, run by run, fenced
    Note over New: visibility pass ends: Text matching switches
```

```mermaid
flowchart LR
    F[(store_release_floor)] -->|read FOR KEY SHARE| A[Lease and claim takes]
    F -->|cached, refreshed every 5 s| W[Shape choice: codec, projector, derivation]
    F -->|checked at start| C[Schema check]
    R[(node_release)] --> P[finish-upgrade plan and apply]
    L[(shard_lease, tokeira_control_lease)] --> P
    P -->|raise revision+1| F
    W --> B[Background conversion runner]
    B --> D[(background_conversion)]
```

## Components and Interfaces

### The release floor (`crates/tokeira-storage/src/dsql/release_floor.rs`, new)

The floor is a single row: `store_release_floor(name, release, revision, raised_at)`, with `name = 'store'`.

- **Revision is a key column.** `(name, revision)` has a unique index, so `revision` is a key column, like the lease's
  epoch (V082).
- **How it is read.** Every lease take and claim take reads it `FOR KEY SHARE` in its own transaction:
  `SELECT release, revision FROM store_release_floor WHERE name = 'store' FOR KEY SHARE`.
- **How it is raised.** The raise writes `revision + 1`, so a take that read the old revision and commits later fails.
  Of two conflicting transactions, DSQL fails the one that commits last. This rule is checked live before anything
  relies on it (Requirement 16).

```rust
/// Major, minor and patch, ordered field by field. Pre-release and build suffixes are not part of a floor.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct Release { pub major: u16, pub minor: u16, pub patch: u16 }

pub struct ReleaseFloor { pub release: Release, pub revision: i64 }

pub trait ReleaseFloorRepository {
    /// None on a store that no floor-aware schema command has touched.
    async fn read(&self, tx: &mut Tx) -> Result<Option<ReleaseFloor>>;
    /// Conditioned on `expected.revision`; never lowers the release.
    async fn raise(&self, tx: &mut Tx, expected: &ReleaseFloor, to: Release) -> Result<RaiseOutcome>;
}
```

- **How releases are stored.** As `major.minor.patch` text, parsed into `Release`. No dependency is added.
- **The binary's own release.** It comes from `CARGO_PKG_VERSION` of `tokeira-build-info`, and a pre-release suffix
  is dropped. A 1.32 pre-release therefore counts as 1.32 for the floor, and only builds of the same line run beside
  it.

### Node release records (`crates/tokeira-storage/src/dsql/release_floor.rs`, `crates/tokeira-engine/src/lib.rs`)

- **One row per owner.** `node_release(owner, release, recorded_at)`, written with an upsert once at start, before any
  lease or claim is taken. The owner is the name the node writes into `shard_lease.owner` and
  `tokeira_control_lease.owner`.
- **Pruning.** `finish-upgrade apply` deletes records whose owner holds no lease or claim, so the table stays as small as
  the fleet.

### The schema check (`crates/tokeira-storage/src/dsql/schema_compatibility.rs`, `migration.rs`)

The assessment stays pure. It gains the floor and the binary's release as inputs:

- **Known migrations.** Every migration the binary knows keeps today's name, checksum and digest checks.
- **Newer migrations.** Versions beyond `maximum_readable_version` must follow on contiguously. They are accepted when
  `floor ≤ release`. With no floor, or a higher one, the check returns the new `BelowReleaseFloor { floor }` category.
  Its message says that going back needs a restore from a backup.
- **The schema command writes the floor.** `tkr schema setup` and the embedded migrate entry point first run the
  pre-0.7.0 check below. Then they apply the migrations and write the floor row if it is missing. Its value is the
  release's `OLDEST_COMPATIBLE_RELEASE`, a constant: `0.9.2` for 1.32.
- **One release at a time.** A release later than 1.32 sets `OLDEST_COMPATIBLE_RELEASE` to the release before it. Its schema
  command refuses to apply, and its binary refuses to start, while the floor is below that release, or while a
  conversion the previous release started is incomplete. The message names the step to finish first. So a release
  only ever meets its predecessor's shapes, and a release can drop a read path once the conversion that retired its
  shape has completed.
- **Contract migrations.** Each carries `requires_floor` in the build-time migration list (`schema_contract`). The
  command applies one only when the floor is at least that value, and raises the floor to the introducing release when
  it does.

### Finishing an upgrade (`apps/tokeirad`, `tokeirad storage finish-upgrade`)

**`plan --to <release>`** reads, without writing:

- the floor;
- every `shard_lease` row with a non-null owner;
- every `tokeira_control_lease` row that is unexpired.

For each row it joins `node_release` and prints JSON with:

- each owner, its recorded release or `unrecorded`, and whether it blocks;
- the digest of that list;
- the sentence: "After apply, releases below `<release>` refuse to start on this store; going back needs a restore from a
  backup."

**`apply --to <release> --digest <d>`** runs one transaction:

1. read the floor `FOR UPDATE`;
2. read the same lease and claim rows `FOR UPDATE`, so that any concurrent take or renewal of one conflicts;
3. recompute the list and compare the digest;
4. refuse with the blockers if any remain;
5. raise the floor and prune stale `node_release` rows.

A write conflict re-runs the check once and then refuses with "plan changed; plan again". Nothing here is a system
workflow. The command is a plan, confirm and apply in the AGENTS.md §4 style.

### Floor reads at takes (`crates/tokeira-storage/src/dsql/run_repository/leases.rs`, `control_lease.rs`, runtime)

- **Every take reads the floor.** `try_acquire_bundle`, `relinquish_bundle` plus take, the directed takeover of
  `durable-deadlines-immediate-serving`, and claim acquisition each read the floor `FOR KEY SHARE` in their transaction.
- **A node below the floor stops.** If the floor is above the node's release, the take is refused with
  `BelowReleaseFloor`. The node then stops admitting work and exits with that message. A controller-managed node
  reports it to the controller first.
- **The floor cache.** The runtime keeps the floor in a cache, which every take refreshes and a timer refreshes every 5
  seconds. The shape choices below read the cache.

### Shapes held back (`crates/tokeira-storage/src/codec.rs`, `crates/tokeira-runtime/src/lane.rs`)

- **Shape levels.** `ShapeLevel::V091` applies while the cached floor is below the binary's own release, and
  `ShapeLevel::Current` from then on. No release number is written into the code: once the floor reaches the
  release, its shapes are on.
- **Lowering is pure and idempotent:** `lower_events(&mut [HistoryEvent])` and `lower_state(&mut WorkflowState)`.
  - Events: they drop `user_metadata` and `event_group_markers`, and replace `NexusOperationCanceledWithFailure` with
    the `NexusOperationCanceled` that 0.9.1 records.
  - State: for each pending Nexus operation, they clear `last_attempt_complete_time` and `delivery_stopped`.
- **Where lowering runs.** At `ShapeLevel::V091` the lane lowers a transition's new state and events after the kernel
  returns and before the commit. The commit then derives its work rows from the lowered state, and the lane caches the
  lowered values. So memory, storage and rows agree. The kernel doesn't change.
- **The list is complete by construction.** The codec asserts that a lowered state encodes as TKW4 and lowered events
  encode as TKH2. The first task compares the 0.9.1 codec with the campaign's and lists every field and kind that
  forces a newer envelope.
- **Derivation follows the floor too.** If the campaign changed how a state derives its work rows, the old derivation
  is kept behind `ShapeLevel::V091` in the same way. The first task finds out whether it did.

### Visibility (`crates/tokeira-projection/src/dsql_upgrade.rs`, `dsql_store.rs`, `dsql_attributes.rs`)

- **No start refusal.** `ensure_visibility_upgraded` and both calls to it in `crates/tokeira-engine/src/lib.rs` go.
- **The projector.** At `ShapeLevel::V091` it writes no row with the ordered discriminator (`crate::text::ORDERED`).
  The task lists every row shape the campaign's projector writes and 0.9.1's doesn't, and holds each back.
- **Text compile.** `compile_text_token_compare`, 0.9.1's single-token membership compare with its refusal of more than
  one token, comes back. It is chosen while the cached `visibility_text_unicode61_d2_v1` marker is incomplete. The
  marker is refreshed every 5 seconds.
- **The pass.** It runs on the node that holds shard 0's lease, once the floor reaches 1.32. It pages publication keys
  from the position kept in the `visibility_text_unicode61_d2_v1` row of `execution_visibility_attr_copy`. For each run,
  it applies today's recover and order-words steps in one sequence:
  1. read the published version and the run's evidence;
  2. write the insert-only rows at that version, publishing a recovered entry through the guarded sink;
  3. re-read the version, and accept a move, because a 1.32 projector wrote the newer entry complete.
  
  It advances its position by compare-and-swap on the old position, so if two owners process the same page they make
  the same idempotent writes and the loser drops its advance. It reads in the `Projection` class with 16 runs in
  flight. At the end it marks both `visibility_text_original_repair_v1` and `visibility_text_unicode61_d2_v1` complete.
- **Unresolved runs.** These go to `visibility_unresolved(publication_key, reason, published_epoch, published_seq,
  found_at)`. The projector deletes a run's row when it publishes a complete entry for it.
  - `tokeirad storage visibility-upgrade status` prints the counts and the list.
  - `repair plan --runs <keys>` and `repair apply --digest <d>` recover named runs from evidence the operator restored,
    each fenced by its published version.

### Derived rows (`crates/tokeira-storage/src/dsql/run_repository/derived_record.rs`, `commit.rs`)

- **The stamp.** `workflow_hot.derived_version` is a nullable `SMALLINT`, written in the hot-row upsert beside
  `derived_kinds`. `DERIVATION_VERSION` starts at 1, which is 0.9.1's derivation, and NULL reads as 1.
- **When a commit treats the record as unknown.** When the stamp is older than the derivation in force, or
  `derived_kinds_seq` differs from `transition_seq`. It then reads and rewrites every kind, as it does today for an
  unknown record. The task verifies that this covers every kind, operation rows included.
- **The conversion.** `derived-rows` runs on the runner below. It selects runs whose stamp is older than the derivation
  in force, or whose stamp sequence is stale. For each one it locks the hot row `FOR UPDATE` with the expected
  `transition_seq`, re-derives, writes the rows and the record, and stamps the run. It doesn't advance
  `transition_seq`.
- **When it runs.** It starts only when the floor reaches a release whose `DERIVATION_VERSION` is higher than its
  predecessor's. If 1.32 keeps version 1, it never runs.
- **The home-index walks move here.** Today `sweep_shard_inner` walks the complete workflow-dispatch and
  activity-dispatch home indexes before the shard serves. They find what no queue index reaches: rows of closed runs,
  rows whose run no longer exists, and activity rows without a queue digest, which the queue index omits.
  - **Two conversions.** `workflow-dispatch-home` and `activity-dispatch-home` page `list_workflow_dispatch_for_home`
    and `list_activity_dispatch_home_page` on the runner below. They reconcile each run they find with today's repair
    functions, fenced by the shard lease and the run's transition sequence. Repair of a run that no longer exists
    deletes its rows.
  - **When they run.** Once on each shard, when the floor first reaches a release whose takeover doesn't walk, which
    is the release that brings `durable-deadlines-immediate-serving`; and again beside `derived-rows`, whenever the
    derivation changes. Until that release, the takeover walk stays where it is.
  - **While they run.** A stale row of a closed or vanished run is rejected by the start transition, and the discovery
    pass that meets it deletes it. An activity row without a queue digest isn't offered until the walk or a commit to
    its run rewrites it, so that activity waits but is never started wrongly. Every store run by 0.7.0 or later has
    had such rows rewritten at each takeover, so few if any remain.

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
- **How it runs.** While the shard answers, the owner pages the conversion's source for the shard in key order, 100
  rows at a time, in the `Maintenance` class, with 16 runs in flight. It moves `position` after each page. A conflict with a live
  commit is skipped, because a commit of the current release leaves the run converted.
- **Completion.** A conversion is complete when every shard's row has `completed_at`. `upgrade-status` reports it.
- **Users.** `derived-rows` and the two home-index walks above, and the deadline record of `durable-deadlines-immediate-serving`, whose `needs` is
  `next_due_seq IS DISTINCT FROM transition_seq`.
- **What the runner reports.** `older_release_may_write()` is true while the cached floor is below the binary's own
  release. `conversion_complete(name)` is true once every shard's row has `completed_at`. A component that keeps a
  fallback for older rows uses both.

### Handover of a process running alone (`crates/tokeira-engine/src/node_claim.rs`, `crates/tokeira-engine/src/lib.rs`, `apps/tokeirad`)

- **The request column.** `tokeira_control_lease.handover_to` is a nullable `TEXT`.
- **Starting a successor.** `tokeirad --successor`, or the embedded `Engine::prepare_successor` followed by
  `take_over`, does every start step except taking the claim and serving. It connects, checks the schema and the floor,
  records its release and builds its runtime. Then it writes `handover_to = <its owner>` where the claim's owner is the
  current one.
- **What the predecessor does.** Its renewal, every 2 seconds once `durable-deadlines-immediate-serving` lands, returns
  `handover_to`. When it is set, the predecessor runs its graceful stop: it stops admitting work, drains commits for at
  most 5 seconds, closes its listener and releases the claim. A graceful stop for any other reason does the same.
- **What the successor does.** It polls the claim row every 250 ms without the acquire window. It takes the released
  claim, so no quiescence applies, then takes every lease at a new epoch, binds its listener and serves.
- **A predecessor that isn't handover-aware.** 0.9.2 ignores the column. The successor reports "prepared; waiting for
  the predecessor to stop" and takes the claim when the predecessor's graceful stop releases it.

### Retiring pre-0.7.0 conversions

**What is removed:**

- `crates/tokeira-storage/src/placement_upgrade.rs`, `run_repository/placement.rs`, `placement_ready` and the engine's
  call to it;
- the CHASM backfill and the legacy branch of the current-pointer read in `crates/tokeira-storage/src/dsql/chasm_node.rs`;
- `outbound_upgrade.rs`, `run_repository/outbound_upgrade.rs`, `outbound_ready`, and the `tokeirad storage
  outbound-recovery` command;
- the visibility attribute copy.

**The start check that replaces them.** It passes when any of these holds:

- the floor row exists, because a floor-aware schema command ran this check before writing it;
- all four markers are complete;
- the store is empty, judged by the same first-key probes used today.

If it fails, it refuses with the 0.9.x instruction and writes nothing.

**Tables dropped later.** `chasm_current_run` and `execution_visibility_attr_index` lose their readers here. They are
dropped by contract migrations in a later release, which needs a floor at or above this release.

### Embedded migration (`crates/tokeira-engine/src/lib.rs`, `crates/tokeira-storage/src/dsql/migration.rs`)

- **Start on an empty store** still creates the schema, because nothing has been served yet. That takes as long as
  applying every migration: 1,209 seconds on a fresh DSQL cluster in a live run. It doesn't grow with data, and it
  happens once.
- **Start on a store holding data** never applies migrations and never waits for a build. It refuses with "call
  `Engine::migrate` first" when migrations are missing.
- **`Engine::migrate`** runs the schema command's steps without a runtime, so a host can call it while the previous
  process serves.

### 0.9.2 (`v0.9.1` line)

0.9.2 contains only two changes:

- the schema check accepts migrations beyond V136 when the floor is at or below 0.9.2;
- lease and claim takes read the floor `FOR KEY SHARE`, treat `undefined_table` as no floor, and stop above it.

No format, schema or other behaviour changes.

## Data Models

| Table | Column or index | Type | Written by | Read by |
|---|---|---|---|---|
| `store_release_floor` | `name` (key), `release`, `revision`, `raised_at` | `TEXT`, `TEXT`, `BIGINT`, `TIMESTAMPTZ` | schema command, `finish-upgrade apply` | schema check, every take, the floor cache |
| `store_release_floor` | unique index `(name, revision)` | `ASYNC` | — | makes `revision` a key column |
| `node_release` | `owner` (key), `release`, `recorded_at` | `TEXT`, `TEXT`, `TIMESTAMPTZ` | each node at start | `finish-upgrade`, `upgrade-status` |
| `background_conversion` | `(name, shard_id)` key, `release`, `position`, `completed_at` | `TEXT`, `INTEGER`, `TEXT`, `BYTEA NULL`, `TIMESTAMPTZ NULL` | the runner | the runner, `upgrade-status` |
| `visibility_unresolved` | `publication_key` (key), `reason`, `published_epoch`, `published_seq`, `found_at` | `TEXT`, `SMALLINT`, `BIGINT`, `BIGINT`, `TIMESTAMPTZ` | the visibility pass | `visibility-upgrade status`, `repair` |
| `workflow_hot` | `derived_version` | `SMALLINT NULL` | every commit, the conversion | commits, the conversion |
| `tokeira_control_lease` | `handover_to` | `TEXT NULL` | a successor | the claim's renewal |

**Migration rules.** Each table is one `CREATE TABLE IF NOT EXISTS`, each column one `ALTER TABLE … ADD COLUMN IF NOT
EXISTS`, and the index one `CREATE UNIQUE INDEX ASYNC IF NOT EXISTS`. One statement per migration, numbered above the
head at the time, in DSQL's DDL subset (`crates/tokeira-storage/AGENTS.md`). All of them are expand migrations: 0.9.2
ignores them.

**In memory:** the floor cache, the visibility marker cache, and each runner's in-flight set. None of these is
authoritative.

## Correctness Properties

### Property 1: The floor only rises, and nothing below it takes a lease

*For any* interleaving of floor raises, lease takes, claim takes and renewals in the model, the floor's release never
decreases, and no lease or claim is taken by a node below the floor after the raise that put it there commits.

**Validates: Requirements 5.3, 6.3, 6.4, 6.5, 6.6, 6.7, 14.3**

### Property 2: A newer schema is accepted exactly when the floor allows it

*For any* ledger of a verified known prefix and any suffix, and any floor, the assessment accepts if and only if the
suffix is contiguous and the floor is at or below the binary's release. Every check on the known prefix gives the same
result as before. A release later than 1.32 also refuses while the floor is below its predecessor.

**Validates: Requirements 3.1, 3.2, 3.3, 3.6, 3.7, 14.2**

### Property 3: Lowered values are what 0.9.1 can read

*For any* state and events the campaign's kernel produces, lowering is idempotent, touches only the listed fields and
kinds, and its result encodes as TKW4 and TKH2 and decodes back to itself under the old envelopes' decoders.

**Validates: Requirements 7.1, 7.2, 7.4**

### Property 4: Memory, storage and work rows agree below the floor

*For any* sequence of transitions at `ShapeLevel::V091`, the lane's cached state equals the decoded stored state, and
the stored work rows equal what that state derives.

**Validates: Requirements 7.3, 7.6**

### Property 5: Visibility writes and matches as 0.9.1 until its switches

*For any* publication made while the floor is below 1.32, no ordered-word row is written. *For any* Text predicate
compiled while the marker is incomplete, the SQL equals 0.9.1's.

**Validates: Requirements 8.2, 8.3**

### Property 6: The visibility pass converges without inventing

*For any* interleaving of projector publications with the pass, every published run ends either with complete
ordered-word cells at its published version or recorded as unresolved. No value the pass writes comes from anything
but verified evidence. The marker completes only after every run has been reached.

**Validates: Requirements 8.5, 8.6, 8.7, 8.8, 9.1, 9.2, 9.4**

### Property 7: A converted run's rows are exactly what its state derives

*For any* mix of stamps, stale records, rows of closed or vanished runs, activity rows without a queue digest, and
concurrent commits, after the passes every run's work rows equal what its state derives under the derivation in force,
its stamp is current, and no dispatch row remains that no state derives. A commit of the current release leaves the
same for its run.

**Validates: Requirements 10.1, 10.2, 10.4, 10.5, 10.8, 10.9**

### Property 8: The runner is resumable and never overwrites a newer commit

*For any* sequence of owner changes and crashes, every run that needs a conversion is converted at least once after
the floor reaches its release, no conversion lands over a later commit, and completion is declared only when every
shard has finished a pass that began after the floor was raised.

**Validates: Requirements 11.1, 11.2, 11.3, 11.4, 11.5**

### Property 9: A handover leaves one process serving

*For any* timing of request, renewal, drain and stop, at most one process admits work at a time. No commit of the
predecessor lands after the successor's lease take. The successor serves within one renewal interval, plus 5 seconds,
plus its lease writes, after the request.

**Validates: Requirements 12.1, 12.2, 12.3, 12.4, 12.5, 12.6, 12.7**

### Property 10: The pre-0.7.0 check reads a fixed amount and refuses without writing

*For any* combination of markers, floor row and store contents, start passes exactly when the floor row exists, or all
four markers are complete, or the store is empty. The number of reads doesn't depend on the contents, and a refusal
writes nothing.

**Validates: Requirements 1.2, 1.3, 1.4**

### Property 11: Contract migrations wait for the floor

*For any* list of migrations, floor and set of conversion progress rows, the schema command applies a contract
migration only when the floor is at or above its requirement, and the floor it leaves is at least the introducing
release. A release later than 1.32 applies nothing while the floor is below its predecessor or a conversion its
predecessor started is incomplete.

**Validates: Requirements 3.5, 4.1, 4.2, 4.4**

### Property 12: The previous release reads everything written below the floor

*For any* history of commits and publications made while the floor is below the new release, the previous floor-aware
release's decoders accept every stored value.

**Validates: Requirements 13.1, 13.2**

## Error Handling

| Condition | Internal handling | External effect |
|---|---|---|
| Newer schema, floor above the binary | `BelowReleaseFloor` at the schema check | Start refuses; the message names the floor and says going back needs a restore from a backup |
| A take finds the floor above the node | The take is refused; the node stops admitting work and exits | Requests to that node fail with today's unavailable error; other nodes serve |
| `finish-upgrade apply` finds a blocker | Refuses and names each one | Nothing changes |
| `finish-upgrade apply` conflicts | Checks again once, then refuses with "plan changed" | Nothing changes |
| Pre-0.7.0 store | Start refuses, writing nothing | The message says to upgrade through 0.9.x |
| Embedded start with migrations missing on a store holding data | Refuses | The message says to call `Engine::migrate` |
| Visibility evidence missing or contradictory | The run is recorded as unresolved | That run misses Text matches until repaired or changed |
| A conversion conflicts with a live commit | Skipped | None; the commit converted the run |
| A successor's predecessor never stops | The successor keeps waiting and reports it | The predecessor keeps serving |

## Departures From Temporal v1.32.0

| Concern | Temporal v1.32.0 | Tokeira | Why |
|---|---|---|---|
| A newer schema | Accepted by comparing versions (`common/persistence/schema/version.go:9-31`) | Accepted when a durable floor allows it; known migrations still verified by checksum | Keeps Tokeira's stricter ledger for what a binary knows, and makes "too old to run here" a recorded fact, not an assumption. |
| Switching on new persistence behaviour | Dynamic config after rollout (`common/dynamicconfig/constants.go:1888`) | The floor, raised by one confirmed command | No dynamic config (load-driven admission), and the switch must be durable and fleet-wide at once. |
| Moving visibility | Dual write and a read switch, by dynamic config (`common/persistence/visibility/visibility_manager_dual.go`; `common/dynamicconfig/constants.go:60-73`) | One store, rebuilt in place behind a durable marker | Tokeira has one visibility store; the rebuild touches only what's missing. |
| Old record shapes | Converted on read, written through on the next persist (`service/history/workflow/mutable_state_impl.go:519-533`) | The same, plus a background pass for rows that never change | An idle run would otherwise keep its old shape for ever. |
| A process running alone | No such mode | A cooperative handover of the claim | One process can't answer while it restarts; the handover bounds that gap. |

## Testing Strategy

- **Property-based tests** (`proptest`), each tagged `// Feature: online-upgrades, Property N`:
  - Properties 1, 2, 10 and 11 in `crates/tokeira-storage`, over generated ledgers, floors and lease tables, against
    pure models of the repository;
  - Properties 3, 4 and 12 over states and events the campaign's kernel generates;
  - Properties 5 and 6 in `crates/tokeira-projection`;
  - Properties 7 and 8 in `crates/tokeira-runtime`, with the in-memory store and a paused clock;
  - Property 9 over the claim's pure decision functions.
- **Model check.** `spec/tla/` gains the floor raise racing lease and claim takes, checked with TLC.
- **Unit tests** for fixed edges:
  - each refusal message;
  - a NULL stamp reading as version 1;
  - `NexusOperationCanceledWithFailure` lowering;
  - 0.9.1's refusal of a multi-token Text value before the switch.
- **DSQL integration tests**, on a throwaway cluster deleted afterwards:
  - the floor raise conflicting with a concurrent lease take, claim take and renewal;
  - a rolling upgrade of three nodes from 0.9.2 to the new release with a rollback before finishing;
  - the visibility pass, the derived-row conversion and the home-index walks on 100,000 runs, with their reads, writes
    and live latency.
- **0.9.2.** Its own tests, plus a mixed run against a store migrated by the new release.
- **Simulation.** A turmoil scenario runs a rolling upgrade, a rollback, finishing, and a process-alone handover, and
  asserts the Target State.

## Specs and Documentation This Changes

- **`docs/operations/upgrades.md`** (new): the path from 0.9.1 through 0.9.2 to 1.32, each command, and what stops
  answering at each step.
- **`docs/operations/visibility-upgrade.md`:** rewritten for the background pass, `status` and `repair`.
- **`docs/operations/outbound-recovery-cutover.md`:** removed.
- **`crates/tokeira-storage/AGENTS.md`:**
  - the release floor;
  - expand and contract migrations;
  - contract migrations wait a release and need the floor;
  - the CHASM pointer retirement rule restated with the floor.
- **`docs/architecture/042-durable-actionable-state.md`:** work rows written by an older derivation are converted in the
  background, and the "rows complete before serving" invariant applies only to the current derivation.
- **Specs:**
  - `distributed-schema-startup-check` and `managed-embedded-dsql-schema-bootstrap`: the newer-schema rule and embedded
    migration;
  - `outbound-dispatch-recovery`: its cutover retires;
  - `bounded-visibility-apply`: the copy retires;
  - `dsql-derived-row-record`: the stamp;
  - `activity-dispatch` and `workflow-dispatch`: the home walks leave the takeover and run in the background, and
    rows without a queue digest may wait for them;
  - `single-node-claim`: the handover;
  - `durable-deadlines-immediate-serving`: its deadline conversion runs on the runner.
