# Requirements Document

## Introduction

Every Tokeira upgrade runs while the service keeps answering. Today none of the data conversions does: each one
assumes that old and new binaries never touch the same data at the same time, so each needs every writer stopped.

- **Two conversions run inside start:** the execution-home placement and the CHASM pointer backfill. Start waits for
  both, so their time grows with stored data.
- **Two are commands that need every writer stopped:** outbound recovery and the visibility upgrade. The 1.32 work
  adds a start refusal for the second, so as it stands every 0.9.1 store would stop for the length of the visibility
  upgrade.
- **The derived-row repair runs at every shard takeover,** and its contract needs a shard that isn't serving.
- **Each binary refuses a schema newer than it knows,** so once a new release's schema is applied, no node of the
  previous release can start again, and rollback is impossible.
- **New data shapes are written at once.** The 1.32 work writes history batches and state in envelopes 0.9.1 can't
  decode, so during a rolling upgrade a run written that way fails on any 0.9.1 node.

This feature puts every upgrade on one path, the one Temporal follows: old and new binaries never disagree about the
data they share.

1. The schema only gains things while the old release serves.
2. The new release reads both shapes and writes the old one until every node runs it.
3. The operator then records that fact, as one confirmed step.
4. The new shapes are written, and the remaining data converts in the background while serving.
5. The old shapes are removed a release later.

The requirements below put each existing conversion on this path.

The rule this serves is AGENTS.md §13: no upgrade stops the service.

Scope:

- the store's release floor, the record of each node's release, and the command that raises the floor;
- the schema check, the schema commands and the embedded engine's migration;
- the shapes the 1.32 work writes, held back until the floor allows them;
- the visibility upgrade, made online;
- the derived-row conversion and the background conversion runner, which `durable-deadlines-immediate-serving` also
  uses for its deadline record;
- the handover of a process running alone;
- retiring the conversions that exist only for stores last run before 0.7.0;
- a 0.9.2 patch release that honours the floor, and nothing else.

Out of scope:

- how a shard is taken over, which `durable-deadlines-immediate-serving` changes. Until that lands, a rolling restart
  still pays today's acquisition sweep on each moved shard;
- the 1.32 campaign's behaviour once the floor allows the new shapes. That is v1.32.0 behaviour, owned by the campaign.

Temporal v1.32.0 is the behavioural reference (AGENTS.md §8). The public API doesn't change, except that two features
behave as in 0.9.1 until the floor is raised: command annotations in history, and Nexus attempt data. History stays the
authority (AGENTS.md §3). The kernel doesn't change (AGENTS.md §2). No system workflow is involved: every record here is
a durable row guarded by compare-and-swap, in the style of `crates/tokeira-runtime/src/deployment_registry.rs`.

## Glossary

- **Store**: one DSQL database that a Tokeira deployment serves.
- **1.32**: the Tokeira release that brings Temporal v1.32.0 compatibility. Its version number is chosen when it is cut.
  Floors compare Tokeira release versions, never Temporal's.
- **Release floor**: one durable row stating the oldest release allowed to run against the store. It is raised and
  never lowered.
- **Floor-aware release**: a release that reads the release floor: 0.9.2, 1.32 and every later release.
- **Node release record**: a durable row, keyed by the owner name a node writes into leases and claims, stating the
  release the node runs.
- **Finishing an upgrade**: the operator command that raises the floor to the new release, once every lease that names
  an owner, and every unexpired claim, belongs to a node recorded at that release or later. After it, going back to the previous release means
  restoring from a backup.
- **Old shape, new shape**: a data format that the previous release can read, and one that only the new release can.
- **Lowering**: turning a value that would be written in a new shape into what the previous release writes for the same
  outcome.
- **Expand migration**: one that only adds: a table, a nullable column, an index built in the background.
- **Contract migration**: one that removes or narrows something an older release uses.
- **Background conversion**: per-run work that brings data written in an old shape to the new one while the service
  answers. Each run converts in its own fenced transaction.
- **Process running alone**: a `tokeirad` without a controller, or an embedded engine. It holds the single-node claim
  (`single-node-claim`, `managed-embedded-dsql`).
- **Handover**: a process running alone giving its claim to a prepared successor, which takes it at once.
- **Derivation version**: a number naming how a release derives a run's work rows from its state: workflow dispatch,
  activity dispatch and operation rows (`docs/architecture/042-durable-actionable-state.md`).
- **Home-index walk**: a pass over every row of a shard's workflow-dispatch or activity-dispatch home index. It finds
  rows that no queue index reaches: rows of closed runs, rows whose run no longer exists, and activity rows written
  without a queue digest.
- **Unresolved run**: a run whose Text visibility value the visibility pass can't recover from verified evidence.
- **0.7.0 floor**: stores last run by 0.6.x or older are not upgraded directly; they pass through 0.9.x first.

## Target State

What stops answering, in plain words:

| Step | What stops answering | For how long | Grows with data |
|---|---|---|---|
| Applying the new release's schema | Nothing | Index builds run in the background while the old release serves | No |
| Rolling restart, two or more nodes | Each moved shard | One lease write, once durable deadlines are in place; until then, today's acquisition sweep | No, once durable deadlines are in place |
| Upgrading a process running alone | The whole service | Up to one claim renewal interval for the predecessor to see the request, its drain of at most 5 seconds, then the successor's lease writes | No, once durable deadlines are in place |
| Finishing the upgrade | Nothing | — | No |
| Background conversions | Nothing. A run not yet converted keeps the old behaviour until the pass reaches it | The pass is paced behind live traffic | The pass's length, never an answer |
| Text matching switch | Nothing. Text queries keep 0.9.1's matching until the visibility pass finishes | — | The wait for the switch, never an answer |
| Rollback before finishing | Each moved shard, as a rolling restart | As a rolling restart | As a rolling restart |
| A store last run by 0.6.x or older | The new release refuses to start; the old one keeps serving | — | — |
| First start on an empty store | Nothing yet: the service has never answered | As long as applying every migration, about 20 minutes on a fresh DSQL cluster in a live run | No |

After finishing, rolling back is a restore from backup, and the command's plan says so before it is confirmed.

## Evidence From Current Code

Tokeira paths are at the campaign branch `compat/temporal-1.32` (`0bd4c750`), or at the lane commit `9a76d356`, which
the campaign merges at its next checkpoint, where noted. Release facts come from the tags `v0.4.0` to `v0.9.1`.

- **Older binaries can't be fenced or seen.** Commits read no lease before 0.6.0: `FOR KEY SHARE` first appears in
  `v0.6.0`. A node without a controller takes no claim before 0.7.0: `tokeirad-owner` first appears in `v0.7.0`.
- **Every store run by 0.7.0 or later has done four conversions:**
  - **Placement:** the runtime refuses to build until placement is complete (`placement_ready`,
    `crates/tokeira-runtime/src/runtime/mod.rs`, since `v0.6.0`).
  - **Outbound recovery:** start refuses until it has been applied (`ensure_outbound_prepared`, since `v0.7.0`).
  - **CHASM pointers:** the backfill runs at every start from `v0.4.0` and sets `chasm_backfill_marker`.
  - **Visibility attributes:** `copy_legacy_attributes()` runs at start in `v0.7.0` to `v0.9.1`.
  
  Their markers are single rows: `workflow_placement_upgrade` (V081), `outbound_recovery_upgrade` (V110),
  `chasm_backfill_marker` (V071) and `execution_visibility_attr_copy` (V091).
- **A binary refuses any migration it doesn't know.** The check walks the `schema_version` ledger and rejects a version
  above `maximum_readable_version` as `FutureSchema`, and an unrecognised one as `UnknownMigration`
  (`crates/tokeira-storage/src/dsql/schema_compatibility.rs`). `schema_compatibility` records, per schema version, the
  release that wrote it and a digest (V066, `persist_compatibility` in `crates/tokeira-storage/src/dsql/migration.rs`).
  0.9.1 carries the same check: its refusal says "a later release migrated it".
- **Listener nodes validate; the operator migrates.** `tkr schema setup` applies migrations while servers run
  (`apps/tkr/src/commands/schema.rs`). The embedded engine migrates during start with `SchemaMigrationPolicy::Automatic`
  and waits for each `ASYNC` index (`wait_for_async_index`, `crates/tokeira-storage/src/dsql/migration.rs`), inside its
  start deadline.
- **Drops have shipped with the change that stopped using the object.** V083 drops `activity_state`. V131 and V132 drop
  indexes that 0.6.x used. All three are in `v0.7.0`, the release that adds their replacements, V129 and V130.
- **The 1.32 work writes envelopes 0.9.1 can't decode:**
  - `HISTORY_BATCH_V3` (TKH3) whenever an event carries user metadata or event group markers, or is
    `NexusOperationCanceledWithFailure` (`requires_v3`, `crates/tokeira-storage/src/codec.rs`; on the campaign branch);
  - `NEXUS_ATTEMPT_ENVELOPE` (TKW5) whenever a pending Nexus operation holds `last_attempt_complete_time` or
    `delivery_stopped` (`state_envelope`, same file; at `9a76d356`).
  
  0.9.1 decodes TKH2 and earlier for history, and TKW4 and earlier for state. Its history events have no field for
  command annotations.
- **The visibility upgrade stops the service as written.** At `9a76d356`:
  - `ensure_visibility_upgraded` refuses any store holding data until the `visibility_text_unicode61_d2_v1` marker is
    complete (`crates/tokeira-projection/src/dsql_upgrade.rs`);
  - `docs/operations/visibility-upgrade.md` says to stop every writer for the apply;
  - Text predicates require ordered-word cells (`value_discriminator = '~u1'`, `crates/tokeira-projection/src/dsql_store.rs`);
  - 0.9.1's single-token Text matching, `compile_text_token_compare`, is gone.
- **The derived-row record exists.** `workflow_hot.derived_kinds` and `derived_kinds_seq` (V133, V134) say which work
  rows a run may hold, stamped with the sequence they describe. An older release's commit makes the stamp stop matching
  (`crates/tokeira-storage/src/dsql/run_repository/derived_record.rs`). Nothing records which derivation wrote them.
- **The takeover walks both dispatch home indexes before the shard serves.** After repairing the recovery
  candidates, `sweep_shard_inner` pages the complete workflow-dispatch and activity-dispatch home indexes and
  reconciles every run it finds, so that rows of closed runs, rows whose run no longer exists and activity rows
  without a queue digest are put right first (`crates/tokeira-runtime/src/recovery.rs`). The `activity-dispatch`
  design requires it: rows without a queue digest "are enumerated by the home walk and rewritten from authority before
  that execution home serves". The walk reads every dispatch row of the shard, so its time grows with stored rows.
- **The takeover repair needs a silent shard:** "The caller must hold this execution home non-serving and exclude every
  authoritative writer for the whole acquisition" (`crates/tokeira-storage/src/api.rs`).
- **Nothing durable says which release a node runs.** `RuntimeRegistration` carries a version to the controller, which
  keeps it in memory and never uses it (`crates/tokeira-controller/src/membership.rs`). A process running alone doesn't
  register.
- **The commit fence reads a key column.** `FENCE_READ` reads `owner, epoch` `FOR KEY SHARE`. `epoch` is a key column
  through a unique index (V082), so a write that changes it conflicts with every such read
  (`crates/tokeira-storage/src/dsql/run_repository/mod.rs`).

The target behaviour, from Temporal v1.32.0:

- **A newer schema is accepted:** "we only make backwards compatible schema changes"
  (`common/persistence/schema/version.go:9-31 @ v1.32.0`, called from
  `common/persistence/sql/sqlplugin/postgresql/db.go:118`). Schema changes are applied by a separate tool
  (`tools/sql @ v1.32.0`) while servers run.
- **Old record shapes convert on read** and are written through on the next persist
  (`service/history/workflow/mutable_state_impl.go:519-533 @ v1.32.0`).
- **New persistence behaviour is switched on after a rollout,** by dynamic config: for example
  `history.enableTransitionHistory` (`common/dynamicconfig/constants.go:1888 @ v1.32.0`). Visibility stores move by
  dual write and a read switch (`common/persistence/visibility/visibility_manager_dual.go`,
  `SecondaryVisibilityWritingMode` and `EnableReadFromSecondaryVisibility` at `common/dynamicconfig/constants.go:60-73
  @ v1.32.0`). Tokeira departs: a durable record replaces dynamic config.

## Requirements

### Requirement 1: Stores last run before 0.7.0 pass through 0.9.x

**User Story:** As a Tokeira developer, I want the conversions that exist only for pre-0.7.0 stores retired, so that no
release carries a conversion that stops the service.

#### Acceptance Criteria

1. THE release SHALL NOT contain the execution-home placement conversion, the CHASM current-pointer backfill or its
   fallback read, the outbound recovery cutover, or the visibility attribute copy.
2. WHEN a node starts, THE node SHALL check, in a fixed number of single-row reads, that the store is empty or that the
   placement, outbound recovery, CHASM backfill and visibility copy markers are all complete.
3. IF that check fails, THEN THE node SHALL refuse to start with a message saying the store was last run by a release
   before 0.7.0 and must be upgraded through 0.9.x first.
4. WHEN the check fails, THE node SHALL write nothing to the store.
5. THE `tokeirad storage outbound-recovery` command and `docs/operations/outbound-recovery-cutover.md` SHALL be removed.

### Requirement 2: Schema additions are applied while the old release serves

**User Story:** As an operator, I want to apply a release's schema while the previous release keeps serving, so that a
schema change never stops the service.

#### Acceptance Criteria

1. EVERY migration a release adds SHALL be an expand migration, unless Requirement 4 allows a contract migration.
2. WHEN a node starts, THE node SHALL NOT wait for an index build.
3. WHEN an embedded engine starts on a store that holds data and lacks migrations it needs, THE engine SHALL refuse to
   start with the instruction to call its migrate entry point.
4. THE embedded engine's migrate entry point SHALL apply the release's migrations and wait for their index builds
   without starting a runtime, so a host can call it while the previous process serves.
5. WHEN an embedded engine starts on an empty store, THE engine SHALL CONTINUE TO create the schema itself.
6. THE code of a release SHALL NOT depend on an index that the same release adds, unless start verifies the index has
   finished building, or the dependent path waits for it in the background.

### Requirement 3: A floor-aware binary accepts a newer schema the floor allows

**User Story:** As an operator, I want the previous release to keep starting after the new schema is applied, so that a
crashed node can come back and I can roll back.

#### Acceptance Criteria

1. WHEN a floor-aware binary finds applied migrations beyond those it knows, THE binary SHALL verify the name and
   checksum of every migration it knows, and that the later versions are contiguous.
2. IF the release floor is at or below the binary's release, THEN THE binary SHALL accept the newer schema.
3. IF the release floor is above the binary's release, OR the store has newer migrations and no release floor, THEN THE
   binary SHALL refuse to start, with a message naming the floor and saying that going back needs a restore from a
   backup.
4. THE schema command of a floor-aware release SHALL write the release floor when it first applies that release's
   migrations, set to the oldest floor-aware release its migrations are safe for.
5. WHEN a contract migration is applied, THE schema command SHALL raise the floor to the release that introduced it.
6. THE checks that a binary makes today on the migrations it knows SHALL NOT change.
7. WHERE a release is later than 1.32, THE release's schema command SHALL refuse to apply, and THE binary
   SHALL refuse to start, while the floor is below the previous release or a background conversion that the previous
   release started is incomplete. The message names the step to finish first.

### Requirement 4: Contract migrations wait a release

**User Story:** As a Tokeira developer, I want removals to land only when nothing can still use the removed object, so
that a rolling upgrade or a rollback never meets a missing table or index.

#### Acceptance Criteria

1. A contract migration SHALL ship in a release later than the one that stopped using the object.
2. THE schema command SHALL apply a contract migration only while the release floor is at or above the release that
   stopped using the object.
3. THE removal of `chasm_current_run` and `execution_visibility_attr_index` SHALL follow this rule: their reads go in
   the release that retires the conversions, and the tables go in a later release.
4. A release SHALL stop reading an old shape only when the background conversion that retired the shape must be
   complete before it can start.

### Requirement 5: Each node records its release

**User Story:** As an operator, I want the store to know which release each live node runs, so that the upgrade is
finished only when it is safe.

#### Acceptance Criteria

1. WHEN a floor-aware node of 1.32 or later starts, THE node SHALL write its node release record under the owner name
   it uses in leases and claims, before it takes any lease or claim.
2. THE controller SHALL NOT be needed to record a release; a process running alone records its own.
3. A lease or claim whose owner has no node release record SHALL count as held by a release older than any floor it
   could be raised to.

### Requirement 6: Finishing an upgrade raises the floor

**User Story:** As an operator, I want one confirmed step that says every node runs the new release, so that the new
shapes are written only when nothing older can read the store.

#### Acceptance Criteria

1. THE `tokeirad storage finish-upgrade plan` command SHALL list every lease that names an owner and every unexpired
   claim, with its owner and recorded release, the floor now and the floor it would set, and SHALL say that after apply, going back needs a restore from a
   backup.
2. THE plan SHALL write nothing.
3. WHEN the operator runs `apply` with the plan's digest, THE command SHALL raise the floor only if every lease that
   names an owner and every unexpired claim belongs to a node recorded at the target release or later, and the digest
   still matches.
4. IF any such lease or claim belongs to an older or unrecorded node, THEN THE command SHALL refuse and name each one.
   An expired lease still counts until another owner takes it, so a node cut off from the store can't return below
   the floor.
5. THE floor SHALL never be lowered.
6. WHEN the floor is raised while a node takes a lease or claim, THE store SHALL let only one of the two commit, so no
   node below the floor ends up holding one.
7. WHEN a floor-aware node takes a lease or claim, THE node SHALL read the floor in the same transaction, and IF the
   floor is above its release, THEN THE node SHALL stop and report that it is below the floor.

### Requirement 7: New shapes wait for the floor

**User Story:** As an operator, I want the new release to write only what the previous release can read until every
node runs it, so that a run never fails on a node of the previous release during a rollout.

#### Acceptance Criteria

1. WHILE the floor is below 1.32, THE 1.32 release SHALL write history batches as TKH2 and state as TKW4.
2. WHILE the floor is below 1.32, THE 1.32 release SHALL lower each event and state value that only the new envelopes
   can hold to what 0.9.1 records for the same outcome:
   - an event's command annotations and group markers are not kept;
   - `NexusOperationCanceledWithFailure` is recorded as 0.9.1 records a canceled operation;
   - a pending Nexus operation keeps no last-attempt completion time and is never marked delivery-stopped.
3. THE commit SHALL derive its work rows from the lowered state, and THE runtime SHALL cache the lowered state and
   events, so that memory, storage and derived rows never disagree.
4. THE 1.32 release SHALL read both the old and the new envelopes at all times.
5. WHEN the floor reaches 1.32, THE nodes SHALL write the new envelopes within 5 seconds of the raise, without a
   restart.
6. A release that changes how a state derives its work rows SHALL derive as the previous release did until the floor
   reaches it.
7. Every later release SHALL hold back each new shape it writes in the same way, and SHALL list them in its spec.

### Requirement 8: The visibility upgrade runs while serving

**User Story:** As an operator, I want visibility rebuilt in the background, so that the upgrade never stops the
service and Text matching improves once it is done.

#### Acceptance Criteria

1. THE start check `ensure_visibility_upgraded` SHALL be removed, and no start SHALL refuse a store because of
   visibility.
2. WHILE the floor is below 1.32, THE projector SHALL write only row shapes that 0.9.1 writes, and no ordered-word
   cells.
3. WHILE the `visibility_text_unicode61_d2_v1` marker is incomplete, THE query compiler SHALL match Text as 0.9.1
   does: a single token, compared for membership, with 0.9.1's refusal of more than one.
4. WHEN the floor reaches 1.32, THE projector SHALL write complete entries, ordered-word cells included.
5. WHEN the floor reaches 1.32, THE visibility pass SHALL start in the background. For each published run, it SHALL
   recover a missing Text value from the run's state at the published version, or from a matching pending entry, and
   SHALL write the run's ordered-word cells.
6. THE visibility pass SHALL read in the `Projection` connection class with a fixed number of runs in flight, keep its
   position in its marker row, and resume from it after a restart.
7. IF a run's published version moves while the pass works on it, THEN THE pass SHALL accept the newer publication,
   which a 1.32 projector wrote complete.
8. WHEN the pass reaches the end, THE pass SHALL mark `visibility_text_unicode61_d2_v1` complete, and THE query compiler
   SHALL switch to ordered-word matching within 5 seconds.
9. THE stopped `tokeirad storage visibility-upgrade` apply SHALL be removed.

### Requirement 9: Unresolved runs are listed and fixed one at a time

**User Story:** As an operator, I want a damaged run to cost only its own Text matches, so that one bad record never
holds back the store.

#### Acceptance Criteria

1. IF the pass can't recover a run's Text value from verified evidence, THEN THE pass SHALL record the run and the
   reason, and carry on.
2. THE pass SHALL NOT invent, blank or guess a value.
3. WHILE a run is unresolved, THE run SHALL CONTINUE TO appear in lists and match every predicate other than Text.
4. WHEN an unresolved run changes, THE projector's new complete entry SHALL resolve it, and its record SHALL be
   removed.
5. THE `tokeirad storage visibility-upgrade` command SHALL offer `status`, listing the count and the unresolved runs, and
   a `repair` plan and apply that target named runs only, each fenced by the run's published version.

### Requirement 10: Derived rows convert in the background

**User Story:** As an operator, I want runs whose work rows an older derivation wrote brought up to date while the
shard answers, so that no takeover waits for a repair.

#### Acceptance Criteria

1. EVERY commit SHALL stamp the run with its derivation version, in the statement that writes the hot row.
2. A stamp that is NULL SHALL read as the derivation 0.9.1 uses.
3. THE derivation version SHALL increase only when a release changes the work rows a state derives.
4. WHEN the current release commits a run whose stamp is older, OR whose derived record an older release left, THE
   commit SHALL leave exactly the work rows the new state derives, and stamp the run.
5. WHEN the floor reaches a release with a newer derivation, THE shard owner SHALL convert every run of the shard
   with an older stamp or a stale record, in the background, each in a transaction fenced by the shard lease and the
   run's transition sequence.
6. WHILE a run waits for its conversion, a missing work row, or an activity row without a queue digest, MAY delay that
   run's work until the pass or a commit to the run reaches it, and a stale row SHALL stay harmless: the start
   transition rejects a stale task row, and an operation executor re-checks the run's state before it acts.
7. THE takeover SHALL NOT repair derived rows, and SHALL NOT walk the workflow-dispatch or activity-dispatch home
   indexes.
8. THE shard owner SHALL walk the workflow-dispatch and activity-dispatch home indexes in the background, and SHALL
   reconcile each run it finds there, in a transaction fenced by the shard lease and the run's transition sequence:
   rows no state derives are deleted, and activity rows without a queue digest are rewritten from the run's state.
9. THE home-index walks SHALL run once on each shard when the floor first reaches a release whose takeover doesn't
   walk the home indexes, and again whenever the floor reaches a release with a newer derivation.

### Requirement 11: Background conversions share one runner

**User Story:** As a Tokeira developer, I want every per-run conversion to run the same way, so that each one is
paced, resumable and safe without new machinery.

#### Acceptance Criteria

1. A background conversion SHALL be named, and SHALL keep one progress row per shard with its position and whether it
   is complete.
2. THE shard's owner SHALL run the shard's conversions while the shard answers, in the `Maintenance` connection class,
   with a fixed number of runs in flight.
3. EACH run SHALL convert in its own transaction, fenced by the shard lease and the run's transition sequence; a
   conflict with a live commit SHALL be retried or skipped, as a commit of the current release has converted it.
4. THE runner SHALL resume from the shard's position after an owner change.
5. A conversion SHALL be complete only when every shard has completed it in a pass that started after the floor
   reached its release.
6. THE runner SHALL serve the derived-row conversion of Requirement 10 and the deadline record of
   `durable-deadlines-immediate-serving`.

### Requirement 12: A process running alone hands over

**User Story:** As an operator running Tokeira as one process, I want an upgrade to cost seconds, so that one process
upgrades without a long gap.

#### Acceptance Criteria

1. WHEN a process is started as a successor, THE process SHALL connect, check the schema and the floor, record its
   release and build its runtime, without taking the claim or serving.
2. WHEN a prepared successor finds the claim held by a handover-aware predecessor, THE successor SHALL write a handover
   request on the claim row.
3. WHEN a predecessor sees a handover request on its next renewal, THE predecessor SHALL stop admitting work, drain its
   commits in flight for at most 5 seconds, close its listener and release the claim.
4. WHEN the predecessor stops gracefully for any other reason, THE predecessor SHALL release the claim after the same
   drain.
5. WHEN the claim is released, THE successor SHALL take it at once, take every lease at a new epoch, bind its listener
   and serve.
6. WHILE a successor waits for a handover, THE successor SHALL keep waiting without the usual acquire window, and SHALL
   report that it is waiting.
7. IF the predecessor isn't handover-aware, THEN THE successor SHALL take the claim when the predecessor's graceful
   stop releases it.

### Requirement 13: Rollback is possible until the upgrade is finished

**User Story:** As an operator, I want to roll back a bad release during its rollout, so that a fault in the new
release costs a rolling restart, not a restore.

#### Acceptance Criteria

1. WHILE the floor is below the new release, THE previous floor-aware release SHALL start and serve on the store.
2. WHILE the floor is below the new release, THE new release SHALL have written nothing that the previous release
   can't read.
3. WHEN the floor has been raised, A binary below the floor SHALL refuse to start, saying that going back needs a
   restore from a backup.
4. THE upgrade documentation SHALL state the supported path, from 0.9.1 to 0.9.2 to 1.32, each step rolling. It SHALL
   say that going from 0.9.1 straight to 1.32 also runs without stopping, but leaves no rollback once the 1.32 schema is
   applied.

### Requirement 14: 0.9.2 honours the floor and changes nothing else

**User Story:** As an operator on 0.9.1, I want a 0.9.2 that lets me roll back during the 1.32 rollout, so that the
first online upgrade is as safe as the later ones.

#### Acceptance Criteria

1. THE 0.9.2 release SHALL be cut from the 0.9 line at `v0.9.1`.
2. WHEN 0.9.2 finds migrations beyond V136, THE binary SHALL apply Requirement 3's check against the release floor,
   with 0.9.2 as its release.
3. WHEN 0.9.2 takes a lease or the single-node claim, THE node SHALL read the floor in the same transaction, treat a
   missing floor table as no floor, and stop if the floor is above 0.9.2.
4. THE 0.9.2 release SHALL NOT change any other behaviour, schema or format of 0.9.1.

### Requirement 15: The operator can see the upgrade

**User Story:** As an operator, I want one read-only command that shows where the upgrade stands, so that I know when
to finish it and when it is done.

#### Acceptance Criteria

1. THE `tokeirad storage upgrade-status` command SHALL show the floor, each lease and claim with its owner and recorded
   release, each background conversion's progress per shard, the visibility pass's progress, and the
   unresolved count.
2. THE command SHALL write nothing and read in the `Maintenance` connection class.

### Requirement 16: DSQL behaviour the design relies on is checked live

**User Story:** As a Tokeira developer, I want the conflict rules the floor relies on proven on DSQL, so that the
design rests on evidence.

#### Acceptance Criteria

1. THE implementation SHALL show, on a throwaway cluster deleted afterwards, that raising the floor conflicts with a
   concurrent lease take and a concurrent claim take that read it, and that only one of each pair commits.
2. THE implementation SHALL measure the visibility pass, the derived-row conversion and the home-index walks on a
   store of at least 100,000 runs, and report their DSQL reads and writes and their effect on live latency.

### Requirement 17: Unchanged behaviour

**User Story:** As a Tokeira developer, I want this feature confined to how upgrades run, so that nothing a client sees
changes once the upgrade is finished.

#### Acceptance Criteria

1. WHEN the floor has reached 1.32 and the visibility pass has finished, THE public API SHALL behave as Temporal
   v1.32.0 does for the same execution lineage.
2. THE kernel SHALL NOT change.
3. THE floor, the conversions and the handover SHALL be durable rows guarded by compare-and-swap, and SHALL NOT be
   system workflows or dynamic configuration.
4. THE pacing of every background pass, the 5-second switch and the drain bound SHALL be constants.
