# Implementation Plan

## Overview

The work lands after the Temporal 1.32 campaign merges into main and before any 1.32 release. 0.9.2 is cut separately,
from `v0.9.1`, and ships first.

In order:

1. measure what the campaign changed, and prove the floor's conflict rule on DSQL, before anything relies on either;
2. the release floor, node release records and the schema check;
3. finishing an upgrade, and the floor read at every take;
4. holding back the new shapes;
5. the background conversion runner and the derived-row conversion;
6. visibility;
7. the handover of a process running alone, and embedded migration;
8. retiring the pre-0.7.0 conversions;
9. 0.9.2;
10. the live proof and the documents.

## Tasks

- [ ] 1. What the campaign changed, and the floor's conflict rule
  - [ ] 1.1 Compare the 0.9.1 codec and kernel types with the release's. List every event field, event kind and state
    field that forces TKH3 or TKW5, and every row shape the projector writes that 0.9.1 doesn't. Record the lists in the
    design.
    - _Requirements: 7.1, 7.2, 7.7, 8.2_
  - [ ] 1.2 Compare how 0.9.1 and the release derive work rows from the same state, over generated states. Record
    whether the derivation changed, and if so, which kinds.
    - _Requirements: 7.6, 10.3_
  - [ ] 1.3 On a throwaway cluster, deleted afterwards: show that a floor raise conflicts with a concurrent lease take,
    claim take and claim renewal that read it `FOR KEY SHARE`, and that only one of each pair commits. Record the result
    in the design before any later task relies on it.
    - _Requirements: 6.6, 16.1_

- [ ] 2. The floor, node releases and the schema check
  - [ ] 2.1 Add the migrations for `store_release_floor`, its `(name, revision)` unique index, `node_release`,
    `background_conversion`, `visibility_unresolved`, `workflow_hot.derived_version` and
    `tokeira_control_lease.handover_to`. One statement each, in DSQL's DDL subset. Move the schema contract, the
    baseline lock, the build information and the migration-count tests to the new head, and name the migrations in
    `crates/tokeira-storage/AGENTS.md`.
    - _Requirements: 2.1, 4.1_
  - [ ] 2.2 Add `Release`, `ReleaseFloor` and `ReleaseFloorRepository` in `crates/tokeira-storage/src/dsql/release_floor.rs`
    and the in-memory store, with the raise conditioned on the revision and never lowering.
    - _Requirements: 6.5_
  - [ ] 2.3 Extend the schema assessment with the floor and the binary's release: accept a contiguous newer suffix when
    the floor allows it, refuse with `BelowReleaseFloor` otherwise, and refuse a release later than 1.32 while its
    predecessor's upgrade is unfinished. Leave every check on known migrations unchanged.
    - _Requirements: 3.1, 3.2, 3.3, 3.6, 3.7_
  - [ ] 2.4 Write the property test for Property 2
    - **Property 2: A newer schema is accepted exactly when the floor allows it**
    - **Validates: Requirements 3.1, 3.2, 3.3, 3.6, 3.7, 14.2**
  - [ ] 2.5 Make the schema command write the floor when it is missing, mark contract migrations with
    `requires_floor`, apply them only above it, and raise the floor when one is applied.
    - _Requirements: 3.4, 3.5, 4.2, 4.4_
  - [ ] 2.6 Write the property test for Property 11
    - **Property 11: Contract migrations wait for the floor**
    - **Validates: Requirements 3.5, 4.1, 4.2, 4.4**
  - [ ] 2.7 Write the node release record at start, before any take, under the owner name each node uses, for
    controller-managed nodes and processes running alone alike.
    - _Requirements: 5.1, 5.2_

- [ ] 3. Finishing an upgrade, and the floor at every take
  - [ ] 3.1 Read the floor `FOR KEY SHARE` in `try_acquire_bundle`, the relinquish-and-take path, and claim acquisition
    and renewal. Refuse a take below the floor, and stop the node with `BelowReleaseFloor`.
    - _Requirements: 6.7_
  - [ ] 3.2 Add the floor cache to the runtime, refreshed by every take and every 5 seconds.
    - _Requirements: 7.5, 17.4_
  - [ ] 3.3 Add `tokeirad storage finish-upgrade plan` and `apply`, as the design describes: the list, the digest, the
    sentence on rollback, the locked check, the raise and the prune.
    - _Requirements: 5.3, 6.1, 6.2, 6.3, 6.4_
  - [ ] 3.4 Write the property test for Property 1
    - **Property 1: The floor only rises, and nothing below it takes a lease**
    - **Validates: Requirements 5.3, 6.3, 6.4, 6.5, 6.6, 6.7, 14.3**
  - [ ] 3.5 Extend the TLA+ model in `spec/tla/` with the floor raise racing takes and renewals, and check it with TLC.
    - _Requirements: 6.6_
  - [ ] 3.6 Add `tokeirad storage upgrade-status`.
    - _Requirements: 15.1, 15.2_

- [ ] 4. Checkpoint: the floor is written, read at every take and raised only by the command; the crate's tests pass.

- [ ] 5. Holding back the new shapes
  - [ ] 5.1 Add `ShapeLevel`, `lower_events` and `lower_state` for every item task 1.1 lists, and have the codec assert
    that lowered values encode as TKW4 and TKH2.
    - _Requirements: 7.1, 7.2_
  - [ ] 5.2 Write the property test for Property 3
    - **Property 3: Lowered values are what 0.9.1 can read**
    - **Validates: Requirements 7.1, 7.2, 7.4**
  - [ ] 5.3 Lower in the lane after the kernel returns and before the commit, derive the commit's rows from the
    lowered state, and cache the lowered values. If task 1.2 found a derivation change, keep the old derivation behind
    `ShapeLevel::V091`. The kernel doesn't change.
    - _Requirements: 7.3, 7.6, 17.2_
  - [ ] 5.4 Write the property test for Property 4
    - **Property 4: Memory, storage and work rows agree below the floor**
    - **Validates: Requirements 7.3, 7.6**
  - [ ] 5.5 Switch to `ShapeLevel::Current` from the floor cache without a restart. Unit-test the switch within 5
    seconds of a raise.
    - _Requirements: 7.4, 7.5_
  - [ ] 5.6 Write the property test for Property 12, with 0.9.1's decoders vendored as test fixtures.
    - **Property 12: The previous release reads everything written below the floor**
    - **Validates: Requirements 13.1, 13.2**

- [ ] 6. The background conversion runner and derived rows
  - [ ] 6.1 Add the `Conversion` trait and the runner in `crates/tokeira-runtime/src/conversion.rs`: progress rows,
    paging, pacing, fencing, resumption, completion, `older_release_may_write` and `conversion_complete`. Every record
    is a durable row guarded by compare-and-swap.
    - _Requirements: 11.1, 11.2, 11.3, 11.4, 11.5, 11.6, 17.3_
  - [ ] 6.2 Write the property test for Property 8
    - **Property 8: The runner is resumable and never overwrites a newer commit**
    - **Validates: Requirements 11.1, 11.2, 11.3, 11.4, 11.5**
  - [ ] 6.3 Stamp `derived_version` in the hot-row upsert, read NULL as 1, and treat an older stamp as an unknown
    record in the commit.
    - _Requirements: 10.1, 10.2, 10.3, 10.4_
  - [ ] 6.4 Add the `derived-rows` conversion, started only when the floor reaches a release with a newer derivation.
    Remove the takeover repair's call from the acquisition once `durable-deadlines-immediate-serving` has landed;
    until then, leave the acquisition as it is.
    - _Requirements: 10.5, 10.6, 10.7_
  - [ ] 6.5 Move the workflow-dispatch and activity-dispatch home walks out of `sweep_shard_inner` and onto the runner,
    as the `workflow-dispatch-home` and `activity-dispatch-home` conversions, started as the design says. Leave the
    takeover walk in place until `durable-deadlines-immediate-serving` removes the takeover repair.
    - _Requirements: 10.6, 10.7, 10.8, 10.9_
  - [ ] 6.6 Write the property test for Property 7
    - **Property 7: A converted run's rows are exactly what its state derives**
    - **Validates: Requirements 10.1, 10.2, 10.4, 10.5, 10.8, 10.9**

- [ ] 7. Checkpoint: below the floor nothing new is written; the runner converts behind live commits; the bar passes.

- [ ] 8. Visibility
  - [ ] 8.1 Remove `ensure_visibility_upgraded` and both calls to it.
    - _Requirements: 8.1_
  - [ ] 8.2 Hold back the ordered-word rows and every other row shape task 1.1 lists while the floor is below 1.32.
    - _Requirements: 8.2, 8.4_
  - [ ] 8.3 Bring back 0.9.1's single-token Text compile, chosen while the marker cache says the words marker is
    incomplete, and switch within 5 seconds of completion.
    - _Requirements: 8.3, 8.8_
  - [ ] 8.4 Write the property test for Property 5
    - **Property 5: Visibility writes and matches as 0.9.1 until its switches**
    - **Validates: Requirements 8.2, 8.3**
  - [ ] 8.5 Build the visibility pass from today's recover and order-words steps: shard 0's owner, the CAS position,
    the `Projection` class, the version re-check, completion of both markers.
    - _Requirements: 8.5, 8.6, 8.7, 8.8_
  - [ ] 8.6 Record unresolved runs, remove a run's record when the projector publishes it complete, and add
    `visibility-upgrade status` and the targeted `repair` plan and apply. Remove the stopped apply.
    - _Requirements: 8.9, 9.1, 9.2, 9.3, 9.4, 9.5_
  - [ ] 8.7 Write the property test for Property 6
    - **Property 6: The visibility pass converges without inventing**
    - **Validates: Requirements 8.5, 8.6, 8.7, 8.8, 9.1, 9.2, 9.4**

- [ ] 9. A process running alone, and embedded migration
  - [ ] 9.1 Add `tokeirad --successor`, `Engine::prepare_successor` and `take_over`, the `handover_to` request, the
    predecessor's drain on seeing it, and release after every graceful stop.
    - _Requirements: 12.1, 12.2, 12.3, 12.4, 12.5, 12.6, 12.7_
  - [ ] 9.2 Write the property test for Property 9
    - **Property 9: A handover leaves one process serving**
    - **Validates: Requirements 12.1, 12.2, 12.3, 12.4, 12.5, 12.6, 12.7**
  - [ ] 9.3 Add `Engine::migrate`, make embedded start create the schema only on an empty store, and refuse with the
    migrate instruction on a store holding data with migrations missing. Remove every index wait from start.
    - _Requirements: 2.2, 2.3, 2.4, 2.5, 2.6_

- [ ] 10. Retiring the pre-0.7.0 conversions
  - [ ] 10.1 Add the start check: the floor row, or all four markers, or an empty store, in a fixed number of reads,
    refusing with the 0.9.x instruction and writing nothing. Run it in the schema command too. First confirm, at each
    tag from `v0.7.0` to `v0.9.1`, that start leaves all four markers complete on any store it serves, empty or not.
    - _Requirements: 1.2, 1.3, 1.4_
  - [ ] 10.2 Write the property test for Property 10
    - **Property 10: The pre-0.7.0 check reads a fixed amount and refuses without writing**
    - **Validates: Requirements 1.2, 1.3, 1.4**
  - [ ] 10.3 Remove the placement conversion, the CHASM backfill and its fallback read, outbound recovery with its
    command and runbook, and the visibility attribute copy, with their tests.
    - _Requirements: 1.1, 1.5, 4.3_

- [ ] 11. Checkpoint: no start converts, waits for an index or refuses because of visibility; the bar passes.

- [ ] 12. 0.9.2
  - [ ] 12.1 On a branch from `v0.9.1`: accept a contiguous newer suffix when the floor is at or below 0.9.2, read the
    floor at every take with a missing table read as no floor, and stop above it. Nothing else changes.
    - _Requirements: 14.1, 14.2, 14.3, 14.4_
  - [ ] 12.2 Test 0.9.2 against a store migrated by the release: it starts, serves and reads what the release wrote
    below the floor, and stops once the floor is raised.
    - _Requirements: 13.1, 13.2, 13.3, 14.2, 14.3_

- [ ] 13. Live proof and documents
  - [ ] 13.1 On a throwaway cluster, deleted afterwards:
    - a rolling upgrade of three nodes from 0.9.2 to the release, a rollback before finishing, then the upgrade again
      and finishing;
    - the visibility pass, the derived-row conversion and the home-index walks on 100,000 runs, with their reads,
      writes and live latency.
    - _Requirements: 13.1, 16.2_
  - [ ] 13.2 Add a turmoil scenario for a rolling upgrade, a rollback, finishing and a handover, asserting the Target
    State.
    - _Requirements: 12.5, 13.1, 17.1_
  - [ ] 13.3 Write `docs/operations/upgrades.md`, rewrite `docs/operations/visibility-upgrade.md`, update
    `crates/tokeira-storage/AGENTS.md` and `docs/architecture/042-durable-actionable-state.md`, and update the specs
    the design lists, to the contract as it now stands.
    - _Requirements: 4.3, 13.4_

- [ ] 14. Checkpoint: the full bar passes; the live results are recorded here.

## Task Dependency Graph

```json
{
  "waves": [
    { "id": 0, "tasks": ["1.1", "1.2", "1.3", "2.1", "12.1"] },
    { "id": 1, "tasks": ["2.2", "2.7", "8.1", "10.3"] },
    { "id": 2, "tasks": ["2.3", "3.1", "3.2", "10.1"] },
    { "id": 3, "tasks": ["2.4", "2.5", "3.3", "3.5", "5.1", "6.1", "6.3", "10.2"] },
    { "id": 4, "tasks": ["2.6", "3.4", "5.2", "5.3", "6.2", "6.4"] },
    { "id": 5, "tasks": ["5.4", "5.5", "5.6", "6.5", "8.2", "8.3", "9.3"] },
    { "id": 6, "tasks": ["6.6", "8.4", "8.5", "9.1", "12.2"] },
    { "id": 7, "tasks": ["3.6", "8.6", "9.2"] },
    { "id": 8, "tasks": ["8.7"] },
    { "id": 9, "tasks": ["13.1", "13.2", "13.3"] }
  ]
}
```

## Notes

- Every property-based test carries `// Feature: online-upgrades, Property N` and the invariant in one line
  (AGENTS.md §9).
- Live tests run on an ephemeral cluster created for the run and deleted after it, never on PostgreSQL as a stand-in.
- No constant in this spec is dynamic configuration (AGENTS.md §1, load-driven admission).
- 0.9.2 is released from its own branch and doesn't merge into main. Main carries its behaviour from the start, because
  1.32 is floor-aware.
