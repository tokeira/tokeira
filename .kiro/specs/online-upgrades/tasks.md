# Implementation Plan

## Overview

The work ships in two stages.

**Stage one ships in 1.32.** It lands on the 1.32 campaign's work before 1.32 is released. In order:

1. prove the conflict rules on DSQL, before anything relies on them;
2. the release floor, the schema check, and the schema command that shuts 0.9.x out;
3. the floor at every take, and the controller's refusal of older nodes;
4. the visibility plan on 0.9.x's schema;
5. the runbook, and the rehearsal on a store that 0.9.1 created.

**Stage two ships after 1.32.** Tasks 8, 9, 10 and 13 belong to the first release after 1.32. Task 11 belongs to the
release that brings `durable-deadlines-immediate-serving` or changes how work rows are derived, whichever is first. Task
12 belongs to the first release that changes what the visibility index stores. Task 14 can land in any of them. In
order:

1. measure what the release changed, and take releases one at a time;
2. release records, finishing and status;
3. hold back the new forms;
4. the background conversion runner and the work rows;
5. visibility;
6. the handover of a process running alone;
7. retiring the old conversions;
8. the live proof and the documents.

## Tasks

### Stage one: ships in 1.32

- [ ] 1. The conflict rules, on DSQL
  - [ ] 1.1 On a throwaway cluster, deleted afterwards, with the table and index of task 2.1 created by hand and the
    raise run as a plain statement: show that a floor raise and a lease take, and a floor raise and a claim take, that
    read the floor `FOR KEY SHARE` can't both commit, in either order. Show that the closing transaction and an old
    process's take or renewal of a lease or claim that already has a row can't both commit, and that a write fenced by
    an earlier epoch then fails. Record the results in the design before any later task relies on them.
    - _Requirements: 2.6, 2.7, 5.4, 10.1, 10.2, 10.3_

- [ ] 2. The floor, the schema check and the schema command
  - [ ] 2.1 Add the migrations for `store_release_floor` and its `(name, revision)` unique index, one statement each, in
    DSQL's DDL subset, numbered above V136. Move the schema contract, the baseline lock, the build information and the
    migration-count tests to the new head, and name the migrations in `crates/tokeira-storage/AGENTS.md`.
    - _Requirements: 2.11, 3.1_
  - [ ] 2.2 Set the workspace version to 0.10.0. Add `Release`, `ReleaseFloor`, `ReleaseFloorRepository` and
    `OLDEST_COMPATIBLE_RELEASE` in `crates/tokeira-storage/src/dsql/release_floor.rs`, with the plain read, the read for
    a take and the first write.
    - _Requirements: 3.5, 3.6_
  - [ ] 2.3 Extend the schema assessment with the floor and the binary's release: accept a newer suffix without a gap
    when the floor allows it, and refuse with `BelowReleaseFloor` or `MissingReleaseFloor` otherwise. Leave every check
    on known migrations unchanged.
    - _Requirements: 4.1, 4.2, 4.3, 4.4, 4.5_
  - [ ] 2.4 Write the property test for Property 2
    - **Property 2: A store is accepted exactly when its floor allows it**
    - **Validates: Requirements 3.5, 4.1, 4.2, 4.3, 4.4, 4.5**
  - [ ] 2.5 Put the closing step in the migration runner, for `apply`, `apply_connection` and `apply_decision` alike:
    the V136 check, the live lease and claim check, the floor table from its migration's own bytes, and the closing
    transaction. Run it before the first migration above V136 is recorded, and again on every run until one is.
    - _Requirements: 2.1, 2.2, 2.3, 2.5, 2.6, 2.7, 2.8, 2.9, 2.10, 3.2, 3.3, 3.4_
  - [ ] 2.6 Write the property test for Property 3
    - **Property 3: The closing transaction shuts out every earlier owner**
    - **Validates: Requirements 2.1, 2.2, 2.3, 2.5, 2.6, 2.7, 2.8, 2.9, 3.2, 3.3, 3.4**
  - [ ] 2.7 Make `tkr schema setup` print what it will do and that going back means restoring the backup, and require
    `--confirm-stopped-writers` on a served store until a 1.32 migration is recorded.
    - _Requirements: 1.5, 2.4_
  - [ ] 2.8 Add `Engine::migrate` with the same checks and confirmation. Make embedded start create the schema only on
    an empty store, refuse a served store with migrations missing, and never wait for an index build on a served store.
    Move the live suites that migrate an older served store by starting an engine to `Engine::migrate`.
    - _Requirements: 8.1, 8.2, 8.3, 8.4_
  - [ ] 2.9 Put the start checks in the design's order: schema and floor, visibility marker, then claim or registration,
    then leases.
    - _Requirements: 7.1, 7.2, 7.3_
  - [ ] 2.10 Write the property test for Property 4
    - **Property 4: 1.32 serves only a prepared store, and a refusal writes nothing**
    - **Validates: Requirements 7.1, 7.2, 7.3, 8.1, 8.3, 8.4**

- [ ] 3. The floor at every take, and the controller
  - [ ] 3.1 Read the floor `FOR KEY SHARE` in `try_acquire_bundle` and in the acquisition of both ownership claims.
    Refuse a take below the floor with `BelowReleaseFloor`; stop, report and exit without a retry.
    - _Requirements: 5.1, 5.2, 5.3, 5.4_
  - [ ] 3.2 Write the property test for Property 1
    - **Property 1: Nothing below the floor takes a lease or claim**
    - **Validates: Requirements 5.1, 5.2, 5.3, 5.4**
  - [ ] 3.3 Make the controller refuse to register a node older than `OLDEST_COMPATIBLE_RELEASE`, or one whose version
    it can't read.
    - _Requirements: 9.1, 9.2_
  - [ ] 3.4 Write the property test for Property 5
    - **Property 5: The controller admits a node by its release**
    - **Validates: Requirements 9.1, 9.2**

- [ ] 4. The visibility upgrade while stopped
  - [ ] 4.1 Let the plan, in `tokeirad storage visibility-upgrade` and in the embedded maintenance calls, read a store
    at V136. Keep the full schema check on the apply. Unit-test that the digest is the same before and after the schema
    command, that a repeated and an interrupted apply behave as required, and that no refusal changes a visibility row.
    - _Requirements: 6.1, 6.2, 6.3, 6.4, 6.5, 6.6, 6.7, 6.8_

- [ ] 5. Checkpoint: a store has a floor before it has a 1.32 migration, every start and every take reads it, and no
  0.9.x node can take a shard from 1.32's controller; the bar passes.

- [ ] 6. The runbook, the rehearsal and the documents
  - [ ] 6.1 Write `docs/operations/upgrades.md`: the steps in order, what each refuses, what stops answering and whether
    it grows with stored data, the way back, and the mistakes that the operator must check for in person. Say first that
    the stop ends every schedule and running batch operation. Say how to save the schedules from each node, create them
    again and backfill the times they missed, and what repeating a batch does. Say that the stop
    applies to this upgrade only. Put the plan before the schema step in `docs/operations/visibility-upgrade.md`.
    - _Requirements: 1.1, 1.2, 1.3, 1.4, 1.5, 1.6, 1.7, 1.8, 1.9, 1.10_
  - [ ] 6.2 Write the tool that fills a store through the public API of the `v0.9.1` release binaries: at least 100,000
    runs, as Requirement 11 describes, including one run whose visibility needs repair.
    - _Requirements: 11.2_
  - [ ] 6.3 On a throwaway cluster, deleted afterwards, follow the runbook on that store. Time every step and the
    silence of each shard. Make each mistake that the design's table says is refused. Check the runs, histories and
    queries afterwards. Save one schedule from a 0.9.1 node before the stop, create it again in 1.32, and check its next
    run and a backfill over the stop. Restore the backup and serve it with 0.9.1. On the upgraded store, record a later
    migration by hand and start 1.32 on it, then raise the floor by hand and check that a running node stops at its next
    take and that a new start is refused. Put the times and the store's size in the runbook, and record the results
    here.
    - _Requirements: 11.1, 11.3, 11.4, 11.5, 11.6, 11.7, 11.8, 12.1_
  - [ ] 6.4 Update the other documents and specs that the design lists for stage one, to the contract as it now stands.
    - _Requirements: 4.2, 8.1, 9.2, 12.2, 12.3_
  - [ ] 6.5 Deferral sweep for stage one. Search code comments for `online-upgrades`, this spec's task numbers, the
    names stage one adds, and deferral phrases ("lands with", "deferred to", "until", "once … lands", "later change",
    `TODO`). Rewrite each to the delivered behaviour or remove it. A deferral that stays names the work it awaits.
    - _Requirements: 12.3_

- [ ] 7. Checkpoint: the full bar passes, the rehearsal's results are recorded, and 1.32 can be released.

### Stage two: ships after 1.32

- [ ] 8. What the release changed, and one release at a time
  - [ ] 8.1 Take the previous release's decoders from its tag as a test dependency. Write everything the new release can
    write, read it back with them, and list every form they refuse, drop or misread in the release's spec.
    - _Requirements: 19.1, 19.7_
  - [ ] 8.2 Compare how the two releases derive work rows from the same state, over generated states. Record whether the
    derivation changed, and which kinds.
    - _Requirements: 19.6, 22.3_
  - [ ] 8.3 Set `OLDEST_COMPATIBLE_RELEASE` to the previous release, leave the floor as it is when the schema is
    applied, and refuse to apply or start while the previous release's upgrade is unfinished. Mark contract migrations
    with `requires_floor`, apply them only above it, and raise the floor when one is applied.
    - _Requirements: 13.4, 13.5, 17.1, 18.1, 18.2, 18.3, 18.5_
  - [ ] 8.4 Write the property test for Property 7
    - **Property 7: Releases are taken one at a time, and removals wait**
    - **Validates: Requirements 13.4, 13.5, 18.1, 18.2, 18.3, 18.5**
  - [ ] 8.5 Show that `Engine::migrate` works while the previous process serves, and that no path of the release needs
    an index it adds before the index is built.
    - _Requirements: 17.2, 17.3_

- [ ] 9. Release records, finishing and status
  - [ ] 9.1 Add the migration for `node_release`. Write the record at start, after the start checks and before any take,
    under each owner name the process uses, for fleet nodes and processes running alone alike. Keep owner names new at
    every start.
    - _Requirements: 14.1, 14.2, 14.3_
  - [ ] 9.2 Add the raise to `ReleaseFloorRepository`, and `tokeirad storage finish-upgrade plan` and `apply` as the
    design describes: the list, the digest without expiry times, lease rows read `FOR KEY SHARE`, claim rows read `FOR
    UPDATE`, the autoscaler's lease shown and not counted, the raise, the prune, and the answer when nothing is left to
    raise.
    - _Requirements: 14.4, 15.1, 15.2, 15.3, 15.4, 15.5, 15.6, 15.7, 15.8, 15.9, 15.10_
  - [ ] 9.3 Write the property test for Property 6
    - **Property 6: The floor is raised only when it is safe, and never falls**
    - **Validates: Requirements 14.4, 15.3, 15.4, 15.5, 15.7, 15.8, 15.9, 15.10**
  - [ ] 9.4 Write `spec/tla/31_release_floor.tla` with its negative configurations, check it with TLC, and add it to
    `spec/README.md`.
    - _Requirements: 14.4, 15.3, 15.4, 15.8, 15.10_
  - [ ] 9.5 On a throwaway cluster, deleted afterwards: finishing while leases are renewed every second and runs commit
    fails none of them, and a take racing it never leaves an older owner holding a lease or claim.
    - _Requirements: 15.7, 15.11_
  - [ ] 9.6 Add `tokeirad storage upgrade-status`.
    - _Requirements: 16.1, 16.2, 16.3_

- [ ] 10. Holding back the new forms
  - [ ] 10.1 Add the floor cache to the runtime, refreshed by every take and every 5 seconds, and `FormLevel`.
    - _Requirements: 19.5, 27.4_
  - [ ] 10.2 Add `lower_events` and `lower_state` for every item task 8.1 lists, hold back the other stored forms at
    their encoders, and refuse below the floor what the previous release can't record.
    - _Requirements: 13.3, 19.1, 19.2_
  - [ ] 10.3 Write the property test for Property 8
    - **Property 8: The previous release reads everything written below the floor**
    - **Validates: Requirements 13.2, 13.3, 19.1, 19.2, 19.4, 19.7**
  - [ ] 10.4 Lower in the lane after the kernel returns and before the commit, derive the commit's rows from the lowered
    state, and cache the lowered values. If task 8.2 found a change, keep the previous derivation behind
    `FormLevel::Previous`. The kernel doesn't change.
    - _Requirements: 19.3, 19.6, 27.2_
  - [ ] 10.5 Write the property test for Property 9
    - **Property 9: Memory, storage and work rows agree below the floor**
    - **Validates: Requirements 19.3, 19.6**
  - [ ] 10.6 Switch to `FormLevel::Current` from the floor cache without a restart. Unit-test the switch within 5
    seconds of a raise.
    - _Requirements: 19.4, 19.5_

- [ ] 11. The background conversion runner and work rows
  - [ ] 11.1 Add the migrations for `background_conversion` and `workflow_hot.derived_version`, the `Conversion` trait
    and the runner in `crates/tokeira-runtime/src/conversion.rs`: progress rows, paging, pacing, fencing, resumption,
    completion, `older_release_may_write` and `conversion_complete`. Show its progress in `upgrade-status`.
    - _Requirements: 23.1, 23.2, 23.3, 23.4, 23.5, 23.6, 23.7, 27.3_
  - [ ] 11.2 Write the property test for Property 13
    - **Property 13: The runner is resumable and never overwrites a newer commit**
    - **Validates: Requirements 23.1, 23.2, 23.3, 23.4, 23.5**
  - [ ] 11.3 Stamp `derived_version` in the hot-row upsert, read NULL as 1, and treat an older stamp as an unknown
    record in the commit.
    - _Requirements: 22.1, 22.2, 22.3, 22.4_
  - [ ] 11.4 Add the `derived-rows` conversion, started only when the floor reaches a release with a newer derivation.
    Remove the takeover repair's call from the acquisition with `durable-deadlines-immediate-serving`.
    - _Requirements: 22.5, 22.6, 22.7_
  - [ ] 11.5 Move the workflow-dispatch and activity-dispatch home walks out of `sweep_shard_inner` and onto the runner,
    as the `workflow-dispatch-home` and `activity-dispatch-home` conversions, in the same release as task 11.4's
    removal.
    - _Requirements: 22.6, 22.7, 22.8, 22.9_
  - [ ] 11.6 Write the property test for Property 12
    - **Property 12: A converted run's rows are exactly what its state derives**
    - **Validates: Requirements 22.1, 22.2, 22.4, 22.5, 22.8, 22.9**

- [ ] 12. Visibility, for a release that changes what the index stores
  - [ ] 12.1 Hold back every new row form while the floor is below the release, and keep the previous release's matching
    while the marker cache says the pass is incomplete. Switch within 5 seconds of completion. Don't refuse a start.
    - _Requirements: 20.1, 20.2, 20.3, 20.8_
  - [ ] 12.2 Write the property test for Property 10
    - **Property 10: Visibility writes and matches as the previous release until its switches**
    - **Validates: Requirements 20.2, 20.3**
  - [ ] 12.3 Build the pass: shard 0's owner, the compare-and-swap position, the `Projection` class, the version
    re-check and the marker.
    - _Requirements: 20.4, 20.5, 20.6, 20.7, 20.8_
  - [ ] 12.4 Add the migration for `visibility_unresolved`, record unresolved runs, remove a run's record when the
    projector publishes it complete, and add `visibility-upgrade status` and the targeted `repair` plan and apply.
    - _Requirements: 21.1, 21.2, 21.3, 21.4_
  - [ ] 12.5 Write the property test for Property 11
    - **Property 11: The visibility pass converges without inventing**
    - **Validates: Requirements 20.4, 20.5, 20.6, 20.7, 20.8, 21.1, 21.3**

- [ ] 13. A process running alone
  - [ ] 13.1 Add the migration for `tokeira_control_lease.handover_to`, `tokeirad --successor`,
    `Engine::prepare_successor` and `take_over`, the predecessor's drain on seeing the request, and release after every
    graceful stop.
    - _Requirements: 24.1, 24.2, 24.3, 24.4, 24.5, 24.6, 24.7_
  - [ ] 13.2 Write the property test for Property 14
    - **Property 14: A handover leaves one process serving**
    - **Validates: Requirements 24.1, 24.2, 24.3, 24.4, 24.5, 24.6, 24.7**

- [ ] 14. Retiring the old conversions
  - [ ] 14.1 Add the start check: an empty store, or a floor row and all four markers, in a fixed number of reads,
    refusing with the 1.32 instruction and writing nothing. Run it in the schema command too. First confirm that 1.32
    leaves all four markers complete on every store it serves, one created by 1.32 included.
    - _Requirements: 25.2, 25.3_
  - [ ] 14.2 Write the property test for Property 15
    - **Property 15: A store that 1.32 never finished is refused without writing**
    - **Validates: Requirements 25.2, 25.3**
  - [ ] 14.3 Remove the placement conversion, the CHASM backfill and its fallback read, outbound recovery with its
    command and runbook, the visibility attribute copy, the stopped visibility upgrade and the closing step, with their
    tests.
    - _Requirements: 18.4, 25.1, 25.4_

- [ ] 15. Checkpoint: below the floor nothing new is written, the runner converts behind live commits, and no start
  converts anything; the bar passes.

- [ ] 16. The live proof and the documents
  - [ ] 16.1 On a throwaway cluster, deleted afterwards: a rolling upgrade of three nodes from 1.32 to the release, a
    return before finishing, then the upgrade again and finishing; and each background pass on 100,000 runs, with its
    reads, writes and live latency.
    - _Requirements: 13.1, 13.2, 26.1, 26.2_
  - [ ] 16.2 Add a turmoil scenario for a rolling upgrade, a return, finishing and a handover, asserting the Target
    State.
    - _Requirements: 13.1, 24.5, 27.1_
  - [ ] 16.3 Update `docs/operations/upgrades.md` for the path from one release to the next, and the other documents and
    specs that the design lists for stage two, to the contract as it now stands.
    - _Requirements: 13.6, 18.4_
  - [ ] 16.4 Checkpoint: the full bar passes; the live results are recorded here.
    - _Requirements: 26.1, 26.2_
  - [ ] 16.5 Deferral sweep for stage two, as task 6.5 does it, over the names stage two adds.
    - _Requirements: 27.3_

## Task Dependency Graph

```json
{
  "waves": [
    { "id": 0, "tasks": ["1.1"] },
    { "id": 1, "tasks": ["2.1", "2.2", "6.2"] },
    { "id": 2, "tasks": ["2.3", "2.5", "3.1", "3.3", "4.1"] },
    { "id": 3, "tasks": ["2.4", "2.6", "2.7", "2.8", "3.2", "3.4"] },
    { "id": 4, "tasks": ["2.9"] },
    { "id": 5, "tasks": ["2.10", "6.1"] },
    { "id": 6, "tasks": ["6.3", "6.4"] },
    { "id": 7, "tasks": ["6.5"] },
    { "id": 8, "tasks": ["8.1", "8.2", "8.3", "9.1", "10.1", "14.1"] },
    { "id": 9, "tasks": ["8.4", "8.5", "9.2", "9.6", "10.2", "11.3", "13.1", "14.2", "14.3"] },
    { "id": 10, "tasks": ["9.3", "9.4", "9.5", "10.3", "10.4", "11.1", "12.1", "13.2"] },
    { "id": 11, "tasks": ["10.5", "10.6", "11.2", "11.4", "12.2", "12.3"] },
    { "id": 12, "tasks": ["11.5", "12.4"] },
    { "id": 13, "tasks": ["11.6", "12.5"] },
    { "id": 14, "tasks": ["16.1", "16.2", "16.3"] },
    { "id": 15, "tasks": ["16.4", "16.5"] }
  ]
}
```

## Notes

- Waves 0 to 7 are stage one, and waves 8 to 15 are stage two.
- "1.32" is a label in this spec for Tokeira release 0.10.0.
- Migration numbers are the next free ones when a task lands. Only the migration files, the baseline lock, the schema
  contracts, the build information, the count tests and `crates/tokeira-storage/AGENTS.md` name them.
- Every property-based test carries `// Feature: online-upgrades, Property N` and the invariant in one line
  (AGENTS.md §9).
- Live tests run on an ephemeral cluster created for the run and deleted after it, never on PostgreSQL as a stand-in.
- No constant in this spec is dynamic configuration (AGENTS.md §1, load-driven admission).
