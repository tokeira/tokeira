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

- **Baseline lock discipline.** The tracked baseline through V143 prevents
  uncoordinated edits and makes any migration/lock mismatch a build failure. Before
  Tokeira declares its first durable release baseline, an explicitly approved schema
  re-cut may replace a locked migration only when migration bytes, baseline metadata,
  schema contract and digests, build information, tests, and this policy are updated as
  one reviewed unit. After that first durable release, migrations are strictly
  forward-only: never edit, rename, reorder, or delete a baseline-locked migration;
  every schema change is a new migration above the current head, including any
  supported, idempotent `ALTER TABLE` operation.
- **Contiguous versions.** No gaps or duplicate `VNNN`; the immutable prefix now ends
  at V143. V068 (the per-run history size) was the first forward-only migration above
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
  progress, with its delay and conditional post-reclaim removal deadline. Version 1,
  with one deleted flag, still decodes; only version 2 is written, and no column changed.
  V137–V139 add the durable batch operations: one row per job with its lease and progress,
  the parts of a request or stop reason too large for the row, and an index of the jobs
  that still run, by when any node may take them. V140–V143 add the durable schedules: one row per schedule with its
  lease, wake time and three documents, the index of wake times by bucket, the values
  too large for the row, and the index of requests that a schedule's node hasn't seen.
  The keys of these tables stay below the size that DSQL refuses
  (`src/key_size_tests.rs`). A look that every node repeats reads nothing that its index
  doesn't have: while DSQL's planner takes a table for a small one, it prefers the whole
  primary key to an index with a lookup (`src/dsql/look_plan_tests.rs`).
  The next schema change is V144. The
  release target must include every migration needed by unconditional startup,
  including CHASM backfill with activity gates off.
- **DSQL DDL subset always.** One statement per file; secondary indexes created `ASYNC`;
  no `CHECK` constraints (validate in the application); no `BIGSERIAL` (generate IDs
  in-app). `src/dsql/validation.rs` (`DdlValidator`) enforces the safe subset — if it
  rejects your DDL, the DDL is wrong, not the validator.

## CHASM pointer retirement

`chasm_current_run` is read-only compatibility state. Retire it only through a later
migration after a full release with `chasm_current_execution_backfill` set in
`chasm_backfill_marker` and no fallback reads served during that release. Never write
legacy pointers; new starts and deletes use `chasm_current_execution`.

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
