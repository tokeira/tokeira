# Bounded Visibility Apply — Bugfix Design

## Overview

The fix returns the DSQL attribute index to the schema decision's generation pattern, with values stored once:
- **Index rows at a version.** A new table, `execution_visibility_attr_cell`, keys each index row by its image's
  version. A run's rows at its visibility row's current version are its attributes, and queries match only those.
- **The flip.** The apply writes an image's rows at its version, then advances the run's row under the version guard.
  That advance is what makes the new rows the run's attributes. Rows below the current version are deleted afterwards.
- **Small images stay in one transaction.** When the rows fit, the writes, the advance and the deletes share one
  transaction, as now. When they don't, each step takes transactions of at most 2,500 rows.
- **Values once.** A second new table, `execution_visibility_attr_value`, holds each attribute's encoded value once
  per image. The component List hydration and the load's used-versions seed read it.
- **Upgrade.** The operator copies the index, restores missing Text and builds ordered words
  with all writers stopped. Both engines require the final completion marker.

## Glossary

- **Image**: one `ProjectionRecord`, a run's full visibility state at one transition.
- **Version**: an image's `(authority_epoch, source_transition_seq)`, compared lexicographically. The version guard
  writes an image's row only when its version is strictly newer than the stored row's (`upsert_execution_row`).
- **Current version**: the version of the run's row in `execution_visibility_current`.
- **Cell**: one index row for a scalar value, list element, distinct internal Text token,
  tokenless sentinel or ordered sequence of Text words.
- **Value**: an attribute's whole encoded `SearchAttrValue` (`codec::encode`).
- **Flip**: the transaction that advances the run's row to an image's version under the guard.
- **Cleanup**: deleting a run's cells and values below its current version.
- **Orphan**: a cell written at a version the run's row never takes. This happens when an apply is interrupted after
  writing some cells, or its image is superseded before its flip.
- **Budget**: 2,500 rows written per transaction, under DSQL's 3,000.
- **The copy**: the one-time move of the old index's rows into the new tables, with its position and completion in
  a progress row of its own.

## Bug Details

### Bug Condition

```
isBugCondition(previous, image) =
    1 + cells(previous) + cells(image) + deltas(previous, image) > 3,000
  or bytes(the apply's transaction) > 10 MiB
```

Here `cells(x)` is the number of index rows `stored_attr_cells` gives for x's attributes, and `deltas` is the number of
rollup rows `compute_rollup_deltas` gives. Each of today's index rows also carries its attribute's whole value, so the
row count is reached before the byte count for values within the limits. The condition holds for images within the
search-attribute limits:
- a 2 KiB `Text` value holds about 690 distinct tokens;
- 40 KiB holds 19 such values, so about 13,000 cells.

### Examples

1. **A first apply.** Five Text attributes with 694 distinct tokens each need 3,475 cells,
   including five ordered sequences. They require more than one transaction.
2. **An update.** Two images of three such attributes each have 2,085 cells. Replacing all
   those cells in one transaction would exceed the row limit even though each image alone fits.
3. **Repetition.** A 2 KiB `KeywordList` of 400 elements writes its whole value 400 times, about 800 KiB.
4. **The pass repeats it.** The refused image stays in the log. Every pass sends its thousands of statements again,
   one per cell, before DSQL refuses the transaction.

## Expected Behavior

Expected behaviour is criteria 2.1 to 2.7 of [bugfix.md](bugfix.md).

### Preservation Requirements

From bugfix.md 3.1 to 3.6:
- **The guard and its transaction.** The version guard, the primary-key read and the rollup deltas stay as they are,
  in the transaction that writes the run's row.
- **Failed applies.** A failed apply keeps its images.
- **Filters.** Filters match what they match today.
- **Tombstones.** A tombstone removes a run's attributes.
- **Memory and the edge.** The in-memory store and the edge's limits are untouched.

## Root Cause

1. **The replace is inside the apply's transaction.** V052's comment records why: "attribute sets are tiny". The
   schema decision chose the generation pattern instead and kept every transaction small. It named the 3,000-row limit
   as a secondary reason (DECISION-visibility-dsql-schema.md, Decision 3 and H4).
2. **Every index row carries the value.** `upsert_search_attr_index_row` binds the whole encoded value into
   `value_data` on each row, because the hydration and the seed read it from any one row.
3. **One statement per cell.** `upsert_search_attr_index_row` sends an `INSERT` for each cell.

## Correctness Properties

### Property 1: Any image within the limits applies

_For any_ image whose attributes are within the search-attribute limits (100 keys, 2 KiB a value, 40 KiB in all), and
any previous image, the apply commits. Every transaction it commits writes at most 2,500 rows, and together they write
exactly the image's cells and values at its version.

**Validates: Requirements 2.1, 2.3**

### Property 2: A query matches one image

_For any_ interleaving of the steps that apply two or more images of one run (cell writes, flips and cleanups), by
one projector or two, the cells any query matches for the run are exactly the cells of the image at the run's current
version.

**Validates: Requirements 2.2, 2.4**

### Property 3: Cleanup never touches the current image

_For any_ such interleaving, no cleanup deletes a cell or value at or above the run's current version.

**Validates: Requirement 2.4**

### Property 4: Values read as before

_For any_ image, the hydrated attributes and the seeded used-versions list read from the value table equal those read
from today's index.

**Validates: Requirements 2.5, 2.7**

### Property 5: The copy keeps every answer

_For any_ legacy index, the copy preserves the encoded values and internal cells at the published
version, including across interruptions and concurrent copies. Public Text comparisons use
the ordered cells after the full upgrade.

**Validates: Requirements 2.6, 2.7**

## Fix Implementation

### Schema

Four migrations, at the next free numbers after large-value-parts' V084–V087 (V088–V091 as of this writing):

```sql
CREATE TABLE IF NOT EXISTS execution_visibility_attr_cell (
    namespace_id          UUID             NOT NULL,
    run_key               UUID             NOT NULL,
    authority_epoch       BIGINT           NOT NULL,
    source_transition_seq BIGINT           NOT NULL,
    attr_id               BIGINT           NOT NULL,
    attr_type             SMALLINT         NOT NULL,
    value_discriminator   TEXT             NOT NULL,
    keyword_value         TEXT,
    int_value             BIGINT,
    bool_value            BOOLEAN,
    double_value          DOUBLE PRECISION,
    datetime_value        TIMESTAMPTZ,
    text_token            TEXT,
    PRIMARY KEY (namespace_id, run_key, authority_epoch, source_transition_seq,
                 attr_id, attr_type, value_discriminator)
);
```

```sql
CREATE INDEX ASYNC IF NOT EXISTS idx_execution_visibility_attr_cell_lookup
    ON execution_visibility_attr_cell
    (namespace_id, attr_id, attr_type, keyword_value, run_key, authority_epoch, source_transition_seq);
```

```sql
CREATE TABLE IF NOT EXISTS execution_visibility_attr_value (
    namespace_id          UUID     NOT NULL,
    run_key               UUID     NOT NULL,
    authority_epoch       BIGINT   NOT NULL,
    source_transition_seq BIGINT   NOT NULL,
    attr_id               BIGINT   NOT NULL,
    attr_type             SMALLINT NOT NULL,
    value_data            BYTEA    NOT NULL,
    PRIMARY KEY (namespace_id, run_key, authority_epoch, source_transition_seq, attr_id, attr_type)
);
```

```sql
CREATE TABLE IF NOT EXISTS execution_visibility_attr_copy (
    name          TEXT        NOT NULL,
    position_data BYTEA,
    completed_at  TIMESTAMPTZ,
    PRIMARY KEY (name)
);
```

What each piece is for:
- **The cell table** keeps V052's typed columns and discriminator, puts the version into the key, and drops
  `value_data`.
- **The index** is V053's, with the version after the run key. An equality on a keyword then returns the run and the
  version it matches against, from the index alone.
- **The value table** holds one row per attribute per image.
- **The copy's progress** is the row named `visibility_attr_cell_copy` in `execution_visibility_attr_copy`: the
  position the copy has reached, and when it finished.
- **The old table.** `execution_visibility_attr_index` and V053's index stay, unread, until a later migration drops
  them.

### The apply

`apply_row` in `crates/tokeira-projection/src/dsql_store.rs`:

1. **Cells and values.** Build the image's cells as `stored_attr_cells` does today, and encode each attribute's value
   once.
2. **The first transaction.** As today, read the run's row by its primary key and check the version guard. Then count
   the run's cells and values below the image's version: two reads over the run's key prefix, with
   `(authority_epoch, source_transition_seq) < ($e, $s)`.
3. **One transaction when it fits.** Do this when `1 + new cells + older cells + new values + older values + deltas`
   is at most 2,500. In the same transaction:
   - write the image's cells at its version, with `ON CONFLICT DO NOTHING`: an interrupted three-step attempt of the
     same image leaves its cells at that version;
   - upsert the row under the guard;
   - write the values at the version;
   - delete the cells and values below the version;
   - add the rollup deltas;
   - commit.
   This is today's single transaction, with the old rows deleted by version instead of all at once.
4. **Otherwise, three steps.**
   - **Write the cells.** End the first transaction without writing. Write the image's cells at its version, in
     transactions of at most 2,500 rows, with `ON CONFLICT DO NOTHING`, so a retried or concurrent apply of the same
     image writes the same rows. Cells at a version the run's row hasn't reached match no query.
   - **The flip.** In a transaction of its own: read the row by its primary key, check the guard, upsert the row, write
     the values at the version, delete the values below it when they fit in the transaction (cleanup deletes them
     otherwise), add the deltas, and commit. When the guard fails, the image
     is current (`ApplyOutcome::Current`). If another apply flipped this same image, the cells are the run's
     attributes; otherwise they are orphans.
   - **Cleanup.** Delete the run's cells, then its values, below the version, in transactions of at most 2,500 rows.
     Each one finds the 2,500th key below the version in key order and deletes the rows up to it, until none are
     left.
   The cell writes and the cleanup run outside the stripe's locks, since they touch no counter. The flip takes them as
   the single transaction does, in the order that [projection-passes](../projection-passes/design.md) gives under
   *Stripe locks*.
5. **Statements.** Every statement that writes cells writes at most 128 rows, the batch size
   [projection-batched-apply-and-failure-policies](../projection-batched-apply-and-failure-policies/requirements.md)
   gives for multi-row statements. Today it is one statement per cell.

**Outcomes.** An apply reports `Advanced` when the row advanced: the single transaction committed, or the flip did. A
failure while writing cells fails the apply, so the pass keeps the image and the next pass rewrites the same cells. A
failed flip retries on a write conflict, as today. A failed cleanup still reports `Advanced`, since the row advanced and
nothing left behind matches a query. The run's next apply counts and deletes what's left.

**Why the flip exposes a complete image.** Two facts make this hold:
- Cleanup deletes only rows below the run's current version.
- The guard advances the row to a version only while the row is below it.

So while an image's cells are being written, the current version is below the image's, and no cleanup deletes any of
them. If a newer image's flip commits first, this image's flip fails the guard. After a flip, the image's cells fall
below the current version only once a newer image's flip has committed. Two projectors of one partition, as during a
move, keep this, since each step reads and writes in its own transaction.

**Orphans** match nothing:
- one below the current version goes at the run's next cleanup;
- one above it is removed by the cleanup of the first newer image that passes it.
A run's deletion tombstone is newer than all its images, so its cleanup removes everything that remains.

**Tombstones** go through the same apply. A tombstone has no attributes, so its flip writes no cells or values, and its
cleanup removes every older row.

**The trait's single-attribute writes.** On DSQL, `upsert_search_attr_index` and `remove_search_attr_index` replace one
attribute's cells and value at the run's current version, read in the same transaction. Nothing on DSQL calls them
outside tests.

### Queries

Every predicate on cells matches the run's current version:
- **Correlated forms** (`NOT EXISTS` for `IS NULL` and `!=`) add
  `cell.authority_epoch = execution_visibility_current.authority_epoch AND cell.source_transition_seq =
  execution_visibility_current.source_transition_seq`.
- **Uncorrelated forms** become
  `(run_key, authority_epoch, source_transition_seq) IN (SELECT run_key, authority_epoch, source_transition_seq FROM
  execution_visibility_attr_cell WHERE ...)`. That covers keyword and keyword list equality, internal Text membership and
  the typed comparisons.
- **Count grouped by a custom attribute** joins cells at the run's version.

A List or Count reads the row and its cells in one statement, and a component List in one transaction. So the version
and the cells always come from one snapshot. Rows still below the version before cleanup, and orphans, match nothing.
The scan metric labels the new table.

### Reading values

- **Component hydration.** `hydrate_component_attributes` reads values from `execution_visibility_attr_value` for the
  listed runs, keeping the row at each run's listed version, in the list's own transaction. It no longer needs
  `DISTINCT`.
- **The seed.** `READ_APPLIED_PROJECTION_SEED` joins `execution_visibility_attr_value` on the run and the row's version
  and `r.attr_id`, where it joined the index. Projection-passes criterion 2.4 is unchanged: the load still reads the
  applied value in the same snapshot as the state.

### The copy

`tokeirad storage visibility-upgrade apply` runs `copy_legacy_attributes` first.
Its `visibility_attr_cell_copy` position and completion belong only to this copy.
For example, an operator with a complete copy proceeds directly to Text recovery.
No engine invokes the copy.

Each copy transaction:
1. Reads the progress row `FOR UPDATE`, and stops if `completed_at` is set.
2. Takes the position from `position_data`: the last `execution_visibility_current` key it finished,
   `(namespace_id, archetype_id, run_key)`, and the old table's key within that run while the run is split across
   transactions. A split run finishes first.
3. Reads the next page of runs after the position, with each run's version. Each statement fixes a key prefix and
   takes a range on the next column, which the primary key serves as a seek, so paging moves past runs that have no
   attributes without rereading the table.
4. Copies each run's old rows into cells at the run's version, and one value per `(attr_id, attr_type)`, on the server.
   The old layout puts the whole value on every row of an attribute, so its first row in key order gives it. The old
   table's key prefix `(namespace_id, run_key)` serves each run's read.
5. Stops adding runs before its writes, the progress row's update included, would pass 2,500 rows. A run that
   doesn't fit is split: a chunk takes half the room left, and each value goes with the chunk that holds its
   attribute's first row, so a chunk of n rows writes at most 2n.
6. Writes the new position in the same transaction, with `ON CONFLICT DO NOTHING` on every row it copies.

An empty page completes the copy. Concurrent copiers serialize on the progress
row and retry conflicts with backoff. Writers stay stopped and publication by
the repair step waits for copy completion. Thus an unfinished copy sees exactly
the version to which each old row belongs. A committed position remains valid
across restarts. No step clears a marker or writes the legacy table.

### Budget

`TRANSACTION_ROW_BUDGET = 2_500` leaves room under DSQL's 3,000 rows for the row and its deltas.

Internal Text tokens occupy a discriminator and a typed column. An ordered
cell adds a three-byte discriminator and `1 + words + 2 × folded bytes` bytes
of text. For example, `A a b` takes ten bytes as `/61/61/62/`. The existing
2 KiB value and 40 KiB aggregate limits bound the expansion. Restoration and
rebuilding use at most 128 cells per statement, also limiting variable bytes to
a storage part per batch and isolating an exceptionally large pair. A transaction
with 128 ordered cells and their originals writes at most 256 rows. Publication
uses the normal staged or single-transaction path.

### Upgrade

Stop all writers, apply the release's forward migrations and complete required
outbound preparation. Review `tokeirad storage visibility-upgrade plan` and run
`apply --plan-digest <digest> --confirm-stopped-writers` with the same configuration.
The [operations page](../../../docs/operations/visibility-upgrade.md) gives the commands.
The normal DSQL connection director serves maintenance without starting a runtime,
claiming a node or opening a listener.

The read-only plan counts every case and shows the first 100 keys and versions
per case, plus the first 100 unresolved keys overall and the full unresolved
count. It reports row estimates and hashes every key in order, including keys
outside the samples. For example, changing the version of the 101st activity
changes the digest without changing the sample. The plan reads publications and
registry names in pages of 256. For a registry that fills a page, each image
looks up only its own names.

Apply checks the digest, confirmation, writer leases and unresolved count before
reserving progress. It saves the approval in the repair marker before the copy
moves. The target inventory hashes the schema, registry, identities, target
versions, deletion status and encoded Text values incrementally. This stays
stable as the command completes its own writes. A changed target blocks resumption.

1. Copy the index as above.
2. Under `visibility_text_original_repair_v1`, check published live runs in namespaces
   with registered Text against authoritative state. For example, if state and publication
   both have sequence seven and state contains `東京`, restore a missing original at
   seven with the writer's builder, including its sentinel and ordered cell.
   Compare the discriminator and token of every internal cell with the writer's
   distinct words or tokenless sentinel. Model the copy by keeping versioned cells
   on conflict and the first legacy discriminator's original when absent. A stored
   original requires all its internal cells. A missing original or a publication
   in progress can have a partial set. Every existing cell must agree.

   For standalone activities verify identity and decode the root's attributes
   strictly. At equal versions use the same comparison and restoration as for a
   workflow. If the root is newer, publish its complete image through the repair
   scanner's adapter. For example, a root at (0, 8) advances visibility at (0, 7).
   Compare epoch first, then transition count. An older root blocks apply.
   A component UUID never identifies a workflow for this purpose. Other registered
   components preserve tokenless values with a sentinel in every supported layout.
   Rebuild their ordered words from stored originals without loading the library.

   For newer workflow state prefer a matching pending image. Otherwise build the full
   projection at the state's sequence with its history statistics and seeded deployment
   accumulator. If the state is absent, only a newer matching pending deletion can
   retire a live publication. Use the normal guarded sink for these images, including
   rollups and cleanup, and verify the published identity, version and deletion status.
   Skip published deletion fences. Missing evidence, older state, inconsistent identities,
   undecodable bytes and incompatible values block apply. The supported state envelope
   boundary is v0.2.0. Raw v0.1.x databases require recreation.
3. Under `visibility_text_unicode61_d2_v1`, read the published originals and insert
   missing ordered cells. Verify every existing sequence, including those the second
   step supplies. This completion marker admits both engines.

Each of the last two steps records its own last complete key after a page of at most
256 publications. Internal tokens precede the atomic original and ordered-cell pair.
A crash before the checkpoint replays the page with insert-only writes and guarded
publication, so no rollup repeats. Each batch reads the publication under
`FOR UPDATE` so a concurrent advance conflicts even when the batch writes only
attribute rows. The cursor update checks the prior progress row under
`FOR UPDATE` and retries conflicts. A repeated apply checks completion before
writer leases can block it. It reports completion without writes even after restart.

A normal engine start reads the final marker before ownership. Without it, fixed
first-key probes distinguish an empty store from published, pending or unprojected
work. Only an empty store may establish completion at startup. This keeps startup
independent of the number of executions. Memory needs no migration.

An embedded host receives a specific refusal when maintenance is required.
For example, a publication without the final marker gives
`EmbeddedEngineStartError::VisibilityUpgradeRequired` with instructions to
complete any required outbound recovery before reviewing and applying the plan
through `tokeira_engine::visibility_maintenance`. Startup checks visibility first,
but outbound recovery can advance workflow state beyond the published version.
An outbound preparation refusal gives `EmbeddedEngineStartError::OutboundRecoveryRequired`
with the action for the observed state. Both messages use fixed text so a host
can display them safely. A failed database probe still gives a redacted phase error.

An embedded host can prepare a stopped DSQL store without DynamoDB. Stop every
engine before planning and run only one maintenance process.
`tokeira_engine::embedded_maintenance_store(&config)` opens the configured
cluster with a process-local connection ledger. A managed cluster requires
its ready descriptor so an inspection cannot create a cluster. The opener
checks the schema without migrating it and returns the same typed schema
refusals as embedded startup. It never retires DSQL leases. A live owner
claim or shard lease gives `OutboundPreparationError::LiveLeases` because
another engine may still be writing. The opener takes no ownership claim.
Connection, schema read and lease read failures give the host a phase error
without a database error chain. The engine logs the redacted outer cause once.
It shuts down on refusal and preserves the refusal if shutdown also fails.

The host calls `plan_outbound_recovery` and `apply_outbound_recovery` on the
run repository before `visibility_maintenance` on the store. It checks
`complete` for outbound recovery and `completed()` for visibility and shuts
the store down before restart.

An in-memory snapshot records lease owners without expiry times. An owned
lease therefore never expires in a restored copy and blocks outbound apply.
Both startup and maintenance use `restore_maintenance_snapshot(&bytes)` to
retire the previous engine's leases in a private copy. Invalid snapshots
give the host a `tokeira_engine::SnapshotError`. The host uses the same
outbound calls on the copy. There is no file lock. Every
process that writes the snapshot must stay stopped until the host replaces
the file with the completed snapshot.

### Specs this changes

The code PR aligns these:
- **[projection-passes](../projection-passes/design.md)**, "Deleting and the accumulator": the seed's SQL reads the
  value table at the row's version, and the bullet "The value is stored verbatim" names the value table. Its criterion
  2.4 is unchanged.
- **[chasm-foundation](../chasm-foundation/reference/DECISION-visibility-dsql-schema.md)**: a note under Decision 3 and
  H4 that the cell and value tables restore the generation pattern V052 departed from, with values stored once.
- **[chasm-extension-visibility](../chasm-extension-visibility/design.md)**: component hydration reads the value table.
- **[dsql-projection-persistence](../dsql-projection-persistence/requirements.md)**: criterion 7 still calls the
  search-attribute methods stubs. It is aligned to the methods as they now are.

### Documentation

- **`docs/testing/dsql-live-suites.md`**: the new live tests.
- **`docs/diagrams/projection-plane.svg`**: it names the attribute index.
- **`crates/tokeira-storage/AGENTS.md`**: the list of migrations.
- **The crate docs** in `dsql_store.rs` and its `dsql_attributes.rs` module: the apply, cleanup and copy.

## Testing Strategy

### Exploratory Bug Condition Checking

Live tests on an ephemeral cluster, run on the current code before the fix:
1. **A first apply** (example 1): five `Text` attributes registered in the test namespace, each a 2 KiB value of
   distinct tokens. Predicted: the apply fails with DSQL's limit error on every attempt, and the run has no visibility
   row.
2. **An update** (example 2): the first image applies; the second fails on every attempt; a filter on one of the second
   image's tokens matches nothing; one on the first image's matches the run.

### Property-Based Tests

Tagged `// Feature: bounded-visibility-apply, Property N: <title>`.
- **Property 1**: the apply's planner, a pure function from the image's cells and values and the counts below its
  version to the transactions it will commit, over generated images within the limits. Every transaction is within the
  budget, and the union is the image's cells and values.
- **Properties 2 and 3**: a model of the protocol over sets of cells and values keyed by version and a current version.
  Its steps are the cell batches, guarded flips and cleanups of two or more images, interleaved by generated schedules,
  with a query check after every step.
- **Property 4**: for generated images, the values decoded from the value table equal those decoded from today's
  index rows.
- **Property 5**: the copy's decisions over a model of the old index, with generated budgets and page sizes. Every
  step writes at most the budget, the copy always progresses, and it ends with every old row at its run's version and
  one value per attribute. A restart, or a second copier taking turns, runs the same steps from the stored position.

### Unit Tests

- Every query shape from the compiler names the version match.
- The cleanup's predicate is strictly below the version.
- Cells are written by statements of at most 128 rows.
- Both engines check completion before claiming ownership. Neither starts the copy.

### Live Tests

On an ephemeral cluster:
1. **The exploration tests**, which pass after the fix.
2. **Interleaved applies**: two projectors apply interleaved large images of one run, with a test hook between steps.
   Filters checked at every hook match exactly one image's tokens. A staged apply interrupted before its flip, by a
   failed cell batch, leaves the previous image matching, and its retry applies the image whole.
3. **Cleanup and orphans**: no cells or values are left below the current version after cleanup. Cells of an
   interrupted apply match nothing, and the run's next newer image removes them.
4. **The copy**: an old index written with V052's statements is copied with a small budget, so runs split.
   - A copy stopped part-way resumes from its stored position, not the head, and every filter and value then matches
     the old index.
   - Two copies at once both finish without an error.
   - A copy after completion writes nothing.
   - An incomplete store refuses embedded startup with the maintenance command. The
     read-only plan and resumed apply restore released layouts, publish newer state
     and deletion evidence, then admit the engine. A second apply changes nothing.
5. **The seed**: projection-passes' seed tests, through the value table.
6. **EXPLAIN**:
   - equality on a keyword uses the lookup index;
   - the version-correlated probes read the cell table through one of its indexes with an index condition, never a
     full scan;
   - the cleanup's delete uses the cell table's primary key;
   - the copy's per-run read uses the old table's key prefix;
   - the copy's pages of runs seek the current table's primary key.

### Negative controls

Each is patched in alone, and each must fail its test:
1. Cleanup deletes at or below the current version: live test 1 fails, because the image's tokens are gone.
2. Queries without the version match: live test 3 fails, because an old image's token matches before cleanup.
3. The single-transaction check leaves out the older rows: exploration test 2 fails with DSQL's limit.
4. The flip before the cells are written: the interrupted apply in live test 2 fails, because the run matches neither
   image.
5. The copy writes cells one version above the row's: live test 4 fails, because old runs match nothing.
6. The seed reads no value at the row's version: live test 5 fails, because the list is missing.
7. The copy keeps its position in memory: live test 4's resume fails, because the restarted copy starts from the head.

### Preservation Checking

These pass unchanged:
- the projection store's live tests;
- `dsql_projection_persistence`;
- the passes' live tests;
- the projection-accumulator live tests;
- the visibility filter tests on both stores.
