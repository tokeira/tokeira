# AGENTS — tokeira-storage

Crate-local rules. The root `AGENTS.md` still applies; this refines it for storage.
On conflict, the stricter rule wins.

## The one boundary: migrations are the authoritative schema, and they are unforgiving

DSQL migrations live in `crates/tokeira-storage/migrations/` as `VNNN__snake_case.sql`,
one statement per file. `build.rs` embeds them at compile time; the runner
(`src/dsql/migration.rs`) is forward-only, checksum-verified, and rejects version gaps
and duplicates. There is no hand-maintained schema dump — the migrations directory IS
the schema.

This file is the **canonical** home of the root heading *Adding or Changing a DSQL
Migration* (the root keeps the name and points here). The rules:

- **Baseline lock discipline.** The tracked baseline through V165 prevents
  uncoordinated edits and makes any migration/lock mismatch a build failure. Before
  Tokeira declares its first durable release baseline, an explicitly approved schema
  re-cut may replace a locked migration only when migration bytes, baseline metadata,
  schema contract and digests, build information, tests, and this policy are updated as
  one reviewed unit. After that first durable release, migrations are strictly
  forward-only: never edit, rename, reorder, or delete a baseline-locked migration;
  every schema change is a new migration above the current head, including any
  supported, idempotent `ALTER TABLE` operation.
- **Contiguous versions.** No gaps or duplicate `VNNN`; the immutable prefix now ends
  at V165. V068 (the per-run history size) was the first forward-only migration above
  the original V067 baseline; V069–V071 add the archetype pointer and backfill marker;
  V072–V073 add the recovery flag and its index; V074–V076 add workflow dispatch
  and its queue/home indexes; V077–V080 add the bulk-write record, its shard index,
  and run-key indexes on `request_dedupe` and `dispatch_backlog`; V081 adds the
  stopped-cluster workflow placement progress row; V082 makes the lease's `epoch` a key
  column with a unique index on `shard_lease (shard_id, epoch)`; V083 drops the unused
  `activity_state` table, which takes its three indexes with it; V084–V087 add the
  parts table for a run's values over the part size and the count columns beside
  `workflow_hot.state_data` and `history_batch`'s two values; V088–V091 add the
  versioned visibility attribute cells, their lookup index, the values stored once
  per image and the copy's progress row (`bounded-visibility-apply`); V092–V095 add the
  parts tables and count columns of CHASM nodes' data and worker invocation requests;
  V096 adds the sticky execution-home workflow-dispatch index; V097–V100 add visibility
  image and memo parts and their count columns. V101–V119 add recoverable outbound
  operations/intents, successor reservations, staged publication, provenance and
  checked preparation; V120–V126 preserve source/target and parent-lineage evidence
  through logical deletion; V127 holds immutable large-state preparation parts.
  V128–V132 add the activity queue digest and complete discovery indexes, then
  retire the superseded raw-queue and shard-due indexes. V133–V134 add the derived-row
  record to `workflow_hot` (`dsql-derived-row-record`). V135–V136 add durable namespace records and their unique name index. Namespace
  document version 2 holds the namespace's state apart from a `DeleteNamespace` in
  progress, with its delay and conditional post-reclaim removal deadline. Version 1
  has one deleted flag, and 0.9.1 reads nothing else. Read both versions.
  Write version 1 until the store's upgrade is finished and version 2 from
  then on. Use the repository's `SharedForms` decision.
  V137–V139 add the durable batch operations: one row per job with its lease and progress,
  the parts of a request or stop reason too large for the row, and an index of the jobs
  that still run, by when any node may take them. V140–V143 add the durable schedules: one row per schedule with its
  lease, wake time and three documents, the index of wake times by bucket, the values
  too large for the row, and the index of requests that a schedule's node hasn't seen.
  The keys of these tables stay below the size that DSQL refuses
  (`src/key_size_tests.rs`). A look that every node repeats reads nothing that its index
  doesn't have: while DSQL's planner takes a table for a small one, it prefers the whole
  primary key to an index with a lookup (`src/dsql/look_plan_tests.rs`).
  V144 records finished data upgrades in `store_upgrade`. V145–V148 add nullable
  `held_until` and `data_version` to shard and control leases. V149–V150 record
  node sightings and failed shard takes. V151 records the runs whose Text values the
  background visibility pass couldn't restore. V152–V154 add the holder's
  release and the requester and request time to the ownership claims. V155 adds the
  cluster's Nexus endpoints. Its unique name is a constraint of the new table and no
  `ASYNC` index, because an index that is still being built lets two rows with one name
  in. V156–V165 add the fast path (`src/fast_path.rs`): its logs with their owners, the
  segments, the stored copies of active and of finished runs with two indexes each, the
  parts of a copy too large for its row, and the last run of each workflow ID. These are
  the first migrations of data version 2. The next schema change is V166. The release
  target must include every migration needed by unconditional startup, including the CHASM
  marker check with activity gates off.
- **Online preparation above V136.** The older release serves, writes and restarts
  while a migration runs. `online_ddl_tests.rs` checks the first three rules:
  - **Only add:** a table with `IF NOT EXISTS`, a nullable column with
    `ADD COLUMN IF NOT EXISTS` and no default, or an `ASYNC IF NOT EXISTS` index.
    The older release goes on writing rows and doesn't know the new column.
  - **No index on a table that can hold rows,** which is every table up to V136,
    because a node's start waits while the index builds over them. An exception
    needs a reason in the test: nothing in this release needs the index before it
    is built.
  - **Drop nothing** until the upgrade of the release that stopped using the object
    is finished, because the older release reads and writes it until then. A drop
    therefore belongs to a later release.
  - **Record before the first shard moves, and never by hand.** The runner writes
    `schema_version` and `schema_compatibility` in the transaction that marks both
    ownership claims. Rows written without the marks let a 0.9.1 process that
    waits for its claim start serving.
- **DSQL DDL subset always.** One statement per file; secondary indexes created `ASYNC`;
  no `CHECK` constraints (validate in the application); no `BIGSERIAL` (generate IDs
  in-app). `src/dsql/validation.rs` (`DdlValidator`) enforces the safe subset — if it
  rejects your DDL, the DDL is wrong, not the validator.

## Recording an online upgrade

Prepare additive DDL while older nodes serve. On a served store record the
prepared prefix, compatibility digest and both standalone ownership marks
in one transaction before any older node gives up a shard. A new node
must record once the fleet has had at least as many new nodes as older
ones for 30 seconds, or sooner if the older node count falls during that
wait and there are still enough new nodes. With no older node left, a
fleet node waits for its first offer. A standalone process must hold its own
unexpired fence and finish quiescence first. Never mark a shard through a
take or release before the schema reaches the release target.

Creating a store records the release target, the finished data upgrade and
the completed marker of every conversion in one transaction, and leaves
ownership claims unmarked. The records of all migrations above V136 go into
that transaction too. Otherwise a creation that stops at an earlier release's
target would leave a store that this release serves without the markers, and
that no release could open afterwards. A new conversion adds its marker to
`complete_markers` (`src/dsql/migration/creation.rs`). No later start
completes a marker: only the conversion itself does, when it has reached
its end. Any shard row in `shard_lease` counts as served, even after
release or expiry. The autoscaler's leader row covers no shard and does
not count. A served store is never completed as new.

## Keeping stored data readable

While a store is upgraded, nodes of the previous release and of the new
one read the same rows. [`src/codec.rs`](src/codec.rs) describes the
stored values and gives the reasons for the rules on them.

- A release that adds a migration or stores something its predecessor
  can't read raises `DATA_VERSION` in `tokeira-types` by one. Otherwise
  keep it unchanged. Each increase needs a migration: a store shows that
  a release's migrations are recorded by the last version in
  `schema_version`, and without a new one it would look like the store of
  the release before.
- List each new stored form, meaning whatever the previous release can't
  take as it stands, in its spec and in
  [the list of forms](src/previous_release/forms.rs). Give it an example in
  [the checks against that list](src/previous_release/tests/listed.rs),
  which fail on a form that isn't listed. Check what the previous release
  reads and, for shared records, what survives a write by that release.
- Put each new part of a run's state in an optional tagged section after
  the state. The previous release skips a section that it doesn't know.
  If that release can also rewrite the run, losing the section must be
  safe.
- **Never change the layout under a released tag.** A different layout
  takes a new tag, and no tag is used twice. The sections of all records
  share one row of tags, and `src/codec.rs` names the next free one.
- Keep the positional fields of a run's state as they are. Another
  positional layout needs a new envelope version, the prefix that names
  the layout. A node of the previous release refuses such a run, and one
  refused run stops it from finding the workflow tasks of every run
  behind it. So don't change the layout while that release can still
  read the store.
- What the previous release reads in the positional fields must be true,
  or safe for what it does with the run. Where it has no form for a
  value, store a substitute there and the exact value in a section. The
  rule that makes the substitute is part of the format. Another
  substitute takes a new tag.
- The previous release must derive the same work rows for work it can
  discover, including the build that an activity follows. Otherwise its
  queue can silently skip a waiting task.
- Always write each history event in the form Tokeira 0.9.1 reads. Put
  extra details in a section after the last event, keyed by position in
  the batch. Extra bytes between events would change where the old reader
  finds the next event.

## Lease expiry

Outside the lease statements, never read `shard_lease.lease_expiry` alone.
Use `BundleLease::lease_until` or `COALESCE(held_until, lease_expiry)` because
a marked row keeps a date in 2200 for earlier readers. For standalone
ownership claims use `COALESCE(held_until, expires_at)` for the same reason.
Schema claims must still work before the columns exist.

## CHASM pointer retirement

Only `chasm_current_execution` resolves a current pointer. Never read or write
`chasm_current_run`. Keep the old table until an upgrade permits its removal.
Startup requires the completion row in `chasm_backfill_marker` on served stores.

## Connection management is a DSQL survival invariant

`max_idle_conns` MUST equal `max_conns` (root file). Idle decay under DSQL's
cluster-wide 100 conn/sec rate limit causes rate-limit storms. The reservoir, its live
count, and the fleet-wide connection ledger (`src/dsql/ledger/`) exist to respect
100/sec and 10k-concurrent; do not bypass them with ad-hoc `driver.Open()`-style connection
creation.

## Determinism in tests

`bug_condition_exploration_tests.rs` and `preservation_property_tests.rs` are
proptest-based. Storage logic that draws on iteration order of a `HashMap` while
producing observable output (ordering, RNG-paired effects) is a determinism hazard —
prefer ordered structures or sort before emitting.

## Where things belong instead

- Workflow *semantics* → `tokeira-kernel` (pure). Storage persists bytes; it never
  decides transition correctness.
- Runtime orchestration of commits (fencing, lane ownership) → `tokeira-runtime`.
  Storage exposes the repository; the runtime decides when and under what fence to call it.
