# Implementation Plan

## Overview

First, show the defect with live tests that fail on the current code. Then:
- add the cell and value tables;
- write each image's cells at its version and flip the run's row to it;
- clean up below the version, and match queries to it;
- read values once;
- copy the old index, which only the releases from 0.7.0 to 0.9.1 do;
- align the specs and documentation, and prove it all on an ephemeral cluster.

## Tasks

- [x] 1. Exploration, before the fix
  - [x] 1.1 Write the design's two exploratory live tests: a first apply and an update, each past 3,000 rows within the
    search-attribute limits
    - _Requirements: 1.1, 1.2_
  - [x] 1.2 Run them on the current code on an ephemeral cluster, and confirm each fails as the design predicts
    - _Requirements: 1.1, 1.2_

- [x] 2. The schema
  - [x] 2.1 Add the migrations for `execution_visibility_attr_cell`, its lookup index,
    `execution_visibility_attr_value` and the copy's progress row, `execution_visibility_attr_copy`, at the next free
    numbers
    - _Requirements: 2.2, 2.5_
  - [x] 2.2 Bring the schema contract, the release's schema target and the bootstrap tests' table list up to date
    - _Requirements: 2.6_

- [x] 3. The apply
  - [x] 3.1 Build the image's cells and its values, each value encoded once
    - _Requirements: 2.5_
  - [x] 3.2 Add the planner: count the cells and values below the version in the first transaction, and choose one
    transaction or three steps within the 2,500-row budget
    - _Requirements: 2.1, 2.3_
  - [x] 3.3 Write the single transaction: cells at the version, the guarded row, the values, the deletes below the
    version and the deltas
    - _Requirements: 2.2, 2.3, 3.1_
  - [x] 3.4 Write the three steps: cell batches outside the stripe lock, the flip under it, and cleanup by key in
    transactions of at most 2,500 rows
    - _Requirements: 2.1, 2.3, 2.4_
  - [x] 3.5 Write cells by statements of at most 128 rows
    - _Requirements: 2.3_
  - [x] 3.6 Take tombstones and the trait's single-attribute writes through the new layout
    - _Requirements: 2.2, 3.4_

- [x] 4. Match every query predicate, and Count grouped by a custom attribute, to the run's current version
  - _Requirements: 2.2, 3.3_

- [x] 5. Read the component hydration and the used-versions seed from the value table at the row's version
  - _Requirements: 2.5, 2.7_

- [x] 6. The copy, which later releases don't have
  - The two records below are about the code up to 0.9.1 and about a command that was never released. `online-upgrades`
    retires both: its task 9.1 removes the copy, and its group 7 restores Text values and ordered words while nodes
    serve.
  - [x] 6.1 Add the copy: the progress row read `FOR UPDATE`, pages of runs from the stored position, each run's old
    rows at its version and one value per attribute, at most 2,500 rows a transaction with the position written in it,
    completion, and conflicted transactions run again
    - _Requirements: 2.6_
  - [x] 6.2 Run visibility maintenance with every writer stopped.
    - DONE. The daemon plans and applies the copy, Text recovery and ordered-word rebuild
      with independent progress. Embedded and listener-backed startup check completion
      before ownership. Fixtures cover released layouts, interruptions and refusals.
    - DONE. Recovery republishes newer activity roots, checks internal tokens and
      guards batches against publication changes. Extension components use stored
      originals. Tests cover bounded samples, digest coverage and retries after restart.
    - DONE. `maintenance_refusals_reach_the_host_without_database_details` checks
      the redacted instructions, including outbound recovery before visibility review.
      `maintenance_redacts_connection_and_probe_failures` checks that the host
      sees only the failed phase for connection, schema and lease read errors.
      `maintenance_snapshot_errors_downcast_through_the_engine_api` checks
      typed refusals for corrupt, unsupported and padded snapshots.
    - DONE. The operations examples compile against the public engine API.
      `interrupted_snapshot_reports_outbound_recovery_before_runtime_start`
      checks the startup refusal, blocked apply with an owned lease, recovery
      on a private copy and restart. `maintenance_checks_schema_before_leases_and_refuses_live_writers`
      checks the order and types of the maintenance refusals.
    - _Requirements: 2.6, 2.7_

- [x] 7. Write property tests for Properties 1 to 5
  - **Property 1: Any image within the limits applies**
  - **Property 2: A query matches one image**
  - **Property 3: Cleanup never touches the current image**
  - **Property 4: Values read as before**
  - **Property 5: What the copy left is completed, and nothing is invented** (its test is that of Property 14 of
    `online-upgrades`)
  - **Validates: Requirements 2.1-2.7**

- [x] 8. Write the unit tests listed in the design
  - _Requirements: 2.2-2.6_

- [x] 9. Align the specs and documentation listed in the design
  - _Requirements: 2.5, 2.6_

- [x] 10. Run the live tests, the `EXPLAIN` checks and the negative controls on an ephemeral cluster
  - _Requirements: 2.1-2.7_

- [x] 11. Document the visibility upgrade.
  - DONE. The operations page describes the background pass, its status, each reason why a run
    can't be restored, and the repair of single runs, from an embedded host too.
  - _Requirements: 2.1, 2.6_

- [x] 12. Checkpoint:
  - the exploration tests pass;
  - each negative control fails its test;
  - the live tests pass on an ephemeral cluster;
  - the full bar of root `AGENTS.md` §10.4 passes.

## Notes

- Property tests use `proptest` where their inputs are generated.
- The live runs follow `docs/testing/dsql-live-suites.md`, on an ephemeral cluster deleted when the run ends.
- The in-memory store needs no change.
- The old table stays, unread, until a later migration drops it after a full release with the copy's completion
  recorded.
