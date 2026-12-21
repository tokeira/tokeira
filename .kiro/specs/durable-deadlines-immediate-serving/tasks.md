# Implementation Plan

## Overview

The work lands after the Temporal 1.32 campaign merges into main, because it changes the runtime, storage and start
path that the campaign also edits. It needs the `online-upgrades` machinery for its schema and for the transition on
existing stores. That machinery is the second stage of `online-upgrades`, so this work ships in a release after 1.32.

In order:

1. the deadline record and its measurement on a throwaway cluster, before anything relies on it;
2. the scanner and the deadline check;
3. serving at the lease;
4. CHASM;
5. start reads;
6. the controller, directives, shutdown, and fencing a process running alone;
7. the transition on existing stores;
8. the live proof, the documents this changes, and the specs it supersedes.

## Tasks

- [ ] 1. The deadline record
  - [ ] 1.1 Add the migrations for `workflow_hot.next_due_at`, `workflow_hot.next_due_seq` and the `(shard_id,
    next_due_at)` index, one statement each, in DSQL's DDL subset. Move the schema contract, the baseline lock, the
    build information and the migration-count tests to the new head, and name the migrations in
    `crates/tokeira-storage/AGENTS.md`.
    - _Requirements: 2.4, 2.7, 14.2_
  - [ ] 1.2 Add `next_due` to `crates/tokeira-storage/src/recovery_index.rs`, derived from the same entries as
    `recovery_entries`.
    - _Requirements: 2.1, 2.2, 2.3_
  - [ ] 1.3 Write the property test for Property 1
    - **Property 1: The next due time bounds every armed deadline**
    - **Validates: Requirements 2.1, 2.2, 2.3**
  - [ ] 1.4 Bind `next_due_at` and `next_due_seq` in `WORKFLOW_HOT_UPSERT_SQL`, `insert_workflow_hot` and every
    writer outside a commit that writes state or the transition sequence. Give the in-memory store the same record.
    - _Requirements: 2.4, 2.5, 2.6, 2.8_
  - [ ] 1.5 Write the property test for Property 2
    - **Property 2: Every record is valid and exact after any sequence of writers**
    - **Validates: Requirements 2.4, 2.5, 2.6**
  - [ ] 1.6 Measure on a throwaway cluster, deleted afterwards: the statement budget with the record in place, and the
    write cost of the record and its index through the budget's lifecycle, beside today's. If the index churn costs
    more than the reads it saves, keep the record no later than the truth and move it later only when it fires
    (`rearm_deadline`), and record the measured choice in the design.
    - _Requirements: 15.1, 15.3_

- [ ] 2. Checkpoint: the record is written by every writer, the measurement is recorded, and the crate's tests pass.

- [ ] 3. Finding due runs
  - [ ] 3.1 Add `list_due_runs`, `earliest_due` and `rearm_deadline` to `RunRepository`, for DSQL and the in-memory
    store. `rearm_deadline` reads the lease `FOR KEY SHARE` and conditions on the transition sequence.
    - _Requirements: 3.2, 3.7, 3.8, 5.3_
  - [ ] 3.2 Add the armed-run map, written by the lane when a commit or a check arms a run's deadlines.
    - _Requirements: 3.4_
  - [ ] 3.3 Add the `DeadlineCheck` lane command: load, arm from `recovery_entries`, re-arm or clear the record.
    - _Requirements: 3.6, 3.7, 3.8, 5.2, 7.2_
  - [ ] 3.4 Add `crates/tokeira-runtime/src/deadline_scanner.rs`, sharing `deadline_wake`, with the look-ahead, page,
    checks-in-flight and safety-pass constants fixed in code. Read in the `Maintenance` class.
    - _Requirements: 3.1, 3.2, 3.3, 3.5, 3.9, 4.1, 4.2, 4.3, 16.5_
  - [ ] 3.5 Write the property test for Property 3
    - **Property 3: No deadline is lost across owners**
    - **Validates: Requirements 3.1, 3.2, 3.5, 3.6, 3.9, 4.3, 4.4**
  - [ ] 3.6 Write the property test for Property 4
    - **Property 4: Early, repeated and stale checks change nothing wrongly**
    - **Validates: Requirements 4.5, 5.1, 5.2, 5.3, 5.4**
  - [ ] 3.7 Write the property test for Property 5
    - **Property 5: The scanner loads only what it must**
    - **Validates: Requirements 3.4, 3.5, 4.2**

- [ ] 4. Serving at the lease
  - [ ] 4.1 Make `acquire_shard` mark the shard active once the lease commits and start the scanners; remove the
    `Sweeping` state, `sweep_shard_inner` and `RepairAcquisition` from the acquisition. Keep the repair functions in
    storage for the conversion.
    - _Requirements: 1.1, 1.2, 1.3, 6.1, 6.2, 6.3, 6.4, 6.5_
  - [ ] 4.2 Stop republishing speculative workflow tasks at acquisition.
    - _Requirements: 7.1, 7.2, 7.3_
  - [ ] 4.3 Make `self_assign_dsql_shards` bind the listener once every lease write commits; make `require_all`
    require lease writes only.
    - _Requirements: 1.4, 1.5, 1.6_
  - [ ] 4.4 Write the property test for Property 6
    - **Property 6: Acquisition cost doesn't depend on stored data**
    - **Validates: Requirements 1.1, 1.2, 1.3, 6.1, 6.2**
  - [ ] 4.5 Add `run_bulk_write.started_epoch`, write it when a bulk write is recorded, and run `recover_bulk_writes`
    in the background, abandoning only older or unmarked materializations.
    - _Requirements: 8.1, 8.2, 8.3, 8.4, 14.2_
  - [ ] 4.6 Write the property test for Property 7
    - **Property 7: Bulk-write recovery spares the current ownership**
    - **Validates: Requirements 8.1, 8.3**

- [ ] 5. Checkpoint: a shard answers at the lease in every runtime and engine test; the bar passes.

- [ ] 6. CHASM
  - [ ] 6.1 Add `chasm_node.home_shard`, `chasm_node.next_due_at` and their index; write them on the root in
    `persist_dirty`; write the pointer's status in the closing transaction.
    - _Requirements: 9.1, 9.2, 9.3, 9.4, 14.2_
  - [ ] 6.2 Add the per-shard CHASM due scanner and the set-aside backoff; remove `spawn_outbox_rebuild`,
    `rebuild_outboxes_once`, `check_rebuilt_outboxes` and the start call that waits on them.
    - _Requirements: 9.5, 9.6, 9.7, 9.8_
  - [ ] 6.3 Page the CHASM visibility repair and restrict it to owned shards.
    - _Requirements: 9.9_
  - [ ] 6.4 Write the property test for Property 8
    - **Property 8: A CHASM execution's due time and set-aside never block others**
    - **Validates: Requirements 9.2, 9.5, 9.7, 9.8**

- [ ] 7. Start reads
  - [ ] 7.1 Remove the archetype census from start and fail the load of an unregistered archetype with an error naming
    it.
    - _Requirements: 10.1_
  - [ ] 7.2 Seed declared search attributes at namespace creation and by the release step that adds a declaration.
    - _Requirements: 10.2_
  - [ ] 7.3 Load namespaces by key on a cache miss and run the full refresh in the background, a page at a time.
    - _Requirements: 10.4_
  - [ ] 7.4 Load a task queue's configuration on first use and refresh only queues in use.
    - _Requirements: 10.3_
  - [ ] 7.5 Remove every data conversion, backfill and repair from the engine's start path, leaving each to its online
    upgrade.
    - _Requirements: 10.5_

- [ ] 8. Checkpoint: start reads no stored data that grows with use; the bar passes.

- [ ] 9. The controller, directives, shutdown and a process running alone
  - [ ] 9.1 Send heartbeats every second from their own task; apply directives on a second task, one at a time,
    handovers first.
    - _Requirements: 11.1, 12.1, 12.2, 12.3_
  - [ ] 9.2 Write the property test for Property 10
    - **Property 10: Heartbeats keep their interval through any directive**
    - **Validates: Requirements 12.1, 12.2, 12.3**
  - [ ] 9.3 Declare a node lost after 5 seconds of silence, or 5 seconds after its stream closes without a reconnect;
    add HTTP/2 keepalive to the controller's server and the client's channel.
    - _Requirements: 11.2, 11.3, 11.4, 11.5_
  - [ ] 9.4 Write the property test for Property 11
    - **Property 11: A lost node is declared within the bound**
    - **Validates: Requirements 11.2, 11.3**
  - [ ] 9.5 Add `take_over_lost_bundle` and the directive field naming the lost node; fall back to expiry on repeated
    conflict. Extend `spec/tla/30_bundle_lease.tla` with the takeover and check it with TLC.
    - _Requirements: 11.6, 11.7, 11.8_
  - [ ] 9.6 Write the property test for Property 9
    - **Property 9: A directed takeover keeps the lease safe**
    - **Validates: Requirements 11.6, 11.7, 11.8**
  - [ ] 9.7 Release each lease at graceful shutdown after draining commits in flight; have the controller direct a new
    owner on release.
    - _Requirements: 13.1, 13.2, 13.3_
  - [ ] 9.8 Write the property test for Property 12
    - **Property 12: Shutdown hands every shard over**
    - **Validates: Requirements 13.1, 13.3**
  - [ ] 9.9 Fence a process running alone: after the claim, take every lease at a new epoch under the process's owner
    name, record the epochs in the shard owner and call `fence_writes`; leave the leases unrenewed.
    - _Requirements: 17.1, 17.2, 17.3_
  - [ ] 9.10 List every write a process running alone makes; fence each by the lease or record in the design why it is
    safe when it lands after a takeover; then remove `EXPIRED_TAKEOVER_QUIESCENCE` and the `Quiescing` phase.
    - _Requirements: 17.4, 17.5_
  - [ ] 9.11 Write the property test for Property 13
    - **Property 13: A replaced process never commits late**
    - **Validates: Requirements 17.1, 17.2, 17.3, 17.5**
  - [ ] 9.12 Shorten the claim: hold 6 s, renewal every 2 s, retry every 500 ms, try a held claim for 8 s, drain at
    most 5 s; close admission only when a renewal or a fenced commit finds another owner.
    - _Requirements: 17.6, 17.7, 17.8, 17.9, 17.10, 16.5_
  - [ ] 9.13 Write the property test for Property 14
    - **Property 14: The claim closes admission only for another owner**
    - **Validates: Requirements 17.6, 17.7, 17.8, 17.10**

- [ ] 10. The transition on existing stores
  - [ ] 10.1 Keep today's candidate pass, without the repair, as a background pass after the shard answers, under
    catch-up pacing, for as long as the `online-upgrades` machinery reports that an older release may write or that the
    deadline conversion hasn't completed.
    - _Requirements: 14.1, 14.3, 14.4_
  - [ ] 10.2 Define the deadline conversion for `online-upgrades`: page the recovery index for rows without a valid
    deadline record and write each record conditioned on its transition sequence. Stop the background pass when it
    completes.
    - _Requirements: 14.5_

- [ ] 11. Live proof and documents
  - [ ] 11.1 On a throwaway cluster, deleted afterwards: a takeover of a shard holding 100,000 runs with pending work,
    its reads and its time to answer, before and after; a directed takeover racing a stale owner's commits; a process
    running alone stopped with a transaction held open, its replacement's time to answer and the held commit's failure.
    - _Requirements: 15.2, 17.3_
  - [ ] 11.2 Add turmoil scenarios for a node that vanishes without closing its connection and for a rolling restart,
    asserting the Target State's bounds.
    - _Requirements: 1.1, 11.2, 13.1_
  - [ ] 11.3 Update `docs/architecture/042-durable-actionable-state.md`, `docs/architecture/090-failover-and-recovery.md`
    and the specs this changes (`recovery-index`, `runtime-sweeper-recovery`, `shard-placement-membership`,
    `bundle-lease-fence`, `single-node-claim`, `managed-embedded-dsql`) to the contract as it now stands.
    - _Requirements: 16.1, 16.2, 16.3, 16.4_

- [ ] 12. Checkpoint: the full bar passes; the live results are recorded here.

## Task Dependency Graph

```json
{
  "waves": [
    { "id": 0, "tasks": ["1.1", "1.2"] },
    { "id": 1, "tasks": ["1.3", "1.4"] },
    { "id": 2, "tasks": ["1.5", "1.6"] },
    { "id": 3, "tasks": ["3.1", "3.2", "4.5", "6.1", "7.1", "7.2", "7.3", "7.4", "9.1", "9.3", "9.9"] },
    { "id": 4, "tasks": ["3.3", "4.6", "6.2", "6.3", "9.2", "9.4", "9.5", "9.10"] },
    { "id": 5, "tasks": ["3.4", "6.4", "9.6", "9.7", "9.11", "9.12"] },
    { "id": 6, "tasks": ["3.5", "3.6", "3.7", "4.1", "9.8", "9.13"] },
    { "id": 7, "tasks": ["4.2", "4.3", "4.4", "7.5"] },
    { "id": 8, "tasks": ["10.1", "10.2"] },
    { "id": 9, "tasks": ["11.1", "11.2", "11.3"] }
  ]
}
```

## Notes

- Every property-based test carries `// Feature: durable-deadlines-immediate-serving, Property N` and the invariant in
  one line (AGENTS.md §9).
- Live tests run on an ephemeral cluster created for the run and deleted after it; never on PostgreSQL as a stand-in.
- No constant in this spec is dynamic configuration (AGENTS.md §1, load-driven admission).
