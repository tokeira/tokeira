# Implementation Plan

## Overview

Each numbered group of tasks is one pull request into `main`, apart from the checkpoints. `main` can be released after
any of them.

The order follows the risk:

- **First what helps without any rest.** Group 1 makes looks cheaper and repairs two small faults. It changes no timing.
- **Then the parts that all loops share**, with their tests, before a loop uses them.
- **Then the loops, in two steps.** Group 4 takes the three that rest everywhere, because only the shard's owner writes
  their rows. Group 5 takes those that rest only in a process running alone. The simulation tests come with group 4, and
  group 5 adds its loops to them.

## Tasks

- [x] 1. Cheaper looks and two repairs
  - [x] 1.1 Read the last row of a stream of outgoing work with one plain statement, and open a transaction only if
    there is a row: `do_read_operation_page` and `do_read_intent_page` in `run_repository/outbound.rs`,
    `do_published_preparations` in `run_repository/preparation/reconcile.rs`.
    - _Requirements: 1.6_
  - [x] 1.2 Read a page of workflow tasks with one plain statement: `do_list_workflow_dispatch_page` in
    `run_repository/workflow_dispatch.rs`.
    - _Requirements: 1.6_
  - [x] 1.3 Let the copy of the task-queue settings take an entry, from a local write or a refresh, only if its stored
    revision is newer than the one it holds (`crates/tokeira-runtime/src/task_queue_config.rs`). An entry that a refresh
    doesn't find goes only if no local write put it there since the refresh began. Test a refresh that overlaps a local
    write, a removal included, and two local writes whose answers come in the other order.
    - _Requirements: 2.1_
  - [x] 1.4 Announce a commit's timers on every answer but a certain conflict (`crates/tokeira-runtime/src/lane.rs`),
    those of the next run included. Test a commit that is applied and answers with an error.
    - _Requirements: 2.1, 2.2_

- [ ] 2. The shared parts
  - [ ] 2.1 Add `LookTimes` to `crates/tokeira-clock/src/look_times.rs`.
    - _Requirements: 1.1, 1.2, 1.3, 2.2, 2.3_
  - [ ] 2.2 Write the property test for Property 1, against a model that keeps the whole sequence
    - **Property 1: When the next look is**
    - **Validates: Requirements 1.1, 1.2, 1.3, 2.2, 2.3**
  - [ ] 2.3 Add `StoreWakes` and `Written` to `crates/tokeira-storage/src/wakes.rs`. Every wait and every notice goes
    through the hint gate of the tests.
    - _Requirements: 1.4, 2.1, 2.3, 5.3_
  - [ ] 2.4 Fill `Written` in the functions of the design's table and tell it once the transaction is over, on DSQL. The
    functions that write the rows take it as a parameter, so that no transaction can leave it out.
    - _Requirements: 1.4, 1.5, 2.1_
  - [ ] 2.5 Do the same in the store in memory. Several servers on one such store get a handle each, with its own
    `StoreWakes`.
    - _Requirements: 1.4, 1.5, 2.1_
  - [ ] 2.6 Write the property test for Property 2, on the store in memory in every run and on DSQL as a live test with
    a few dozen commits
    - **Property 2: What is written wakes its part, and nothing else**
    - **Validates: Requirements 1.4, 1.5, 2.1**
  - [ ] 2.7 Return the next due time from the looks at timers, schedules and activities, on both stores, each in the
    statement that it has today. Add the three to `crates/tokeira-storage/src/dsql/look_plan_tests.rs`.
    - _Requirements: 2.2, 2.5_
  - [ ] 2.8 Add the two metrics to `tokeira-observability`, with the ten names of the loops.
    - _Requirements: 5.1_

- [ ] 3. Checkpoint: the bar passes, and no loop behaves differently yet.

- [ ] 4. The loops that rest everywhere
  - [ ] 4.1 Timer scanner: a `LookTimes` for each shard in place of the common full pass
    (`crates/tokeira-runtime/src/scanner.rs`, `deadline_wake.rs`).
    - _Requirements: 1.1, 1.2, 1.3, 2.2, 3.1, 3.2_
  - [ ] 4.2 Outbound driver: a `LookTimes` for each stream, rounds only over the streams that are due, and wake-ups by
    stream (`crates/tokeira-runtime/src/outbound/driver.rs`).
    - _Requirements: 1.1, 1.2, 1.3, 1.4, 2.1, 3.1, 3.2_
  - [ ] 4.3 Add resting streams and wake-ups to `spec/tla/42_outbound_discovery.tla`. It shows that a row in a resting
    stream always has a wake-up under way, and that the longest wait of a busy stream is today's. Add a negative
    configuration in which a wake-up during a look is forgotten.
    - _Requirements: 2.1, 2.3_
  - [ ] 4.4 Sticky sweep: a `LookTimes` for each shard, woken for one second after the commit
    (`crates/tokeira-runtime/src/workflow_delivery/sweep.rs`).
    - _Requirements: 1.1, 1.2, 1.3, 2.1, 3.1, 3.2_
  - [ ] 4.5 Count the looks and the resting parts of these three.
    - _Requirements: 5.1_
  - [ ] 4.6 Write the property test for Property 4, for these three loops
    - **Property 4: Trouble keeps the pace**
    - **Validates: Requirements 1.4, 3.1**
  - [ ] 4.7 Write the simulation test for Property 3 in `tools/simulation`, for these three loops: the same workload
    with loops that rest and with loops that never do, and commits whose answers are lost
    - **Property 3: Nothing is later than today**
    - **Validates: Requirements 2.1, 2.2, 2.4, 2.5**
  - [ ] 4.8 Write the simulation test for Property 5: processes stopped at any point, and shards that change hands
    - **Property 5: A new owner looks at everything first**
    - **Validates: Requirements 3.2, 3.4**
  - [ ] 4.9 Write the simulation test for Property 6: wake-ups dropped and delayed at random, on one server and in a
    fleet. It fails if a wake-up exists that the gate doesn't see
    - **Property 6: Lost wake-ups cost time only**
    - **Validates: Requirements 3.3, 5.3**
  - [ ] 4.10 Add the example of a timer that is due in the 59th second of a rest.
    - _Requirements: 2.2_

- [ ] 5. The loops that rest in a process running alone
  - [ ] 5.1 Make the token `may_rest` in `crates/tokeira-engine/src/lib.rs` and give it to the loops of this group.
    - _Requirements: 4.1, 4.2_
  - [ ] 5.2 Projectors: a `LookTimes` for each partition (`crates/tokeira-projection/src/projector.rs`), with
    `tokeira-clock` as a new dependency within the workspace.
    - _Requirements: 1.1, 1.2, 1.3, 2.4, 3.1_
  - [ ] 5.3 Schedule driver: a `LookTimes` with the next due time, on the loop's monotonic clock
    (`crates/tokeira-runtime/src/schedule/driver.rs`).
    - _Requirements: 1.1, 1.2, 1.3, 2.2, 2.5, 3.1_
  - [ ] 5.4 Workflow and activity discovery: a `LookTimes` for each registered queue, woken by the store
    (`crates/tokeira-runtime/src/discovery.rs`, `activity_discovery.rs`).
    - _Requirements: 1.1, 1.2, 1.3, 1.4, 2.1, 2.2, 3.1_
  - [ ] 5.5 Task-queue settings, abandoned batches and namespaces: a look every ten seconds once `may_rest` has fired,
    and today's pace after a failed look.
    - _Requirements: 1.3, 3.1, 3.2_
  - [ ] 5.6 Count the looks and the resting parts of these loops.
    - _Requirements: 5.1_
  - [ ] 5.7 Write the property test for Property 7
    - **Property 7: Only what may rest does**
    - **Validates: Requirements 4.1, 4.2**
  - [ ] 5.8 Add the loops of this group to the tests of Properties 3, 4, 5 and 6.
    - _Requirements: 1.4, 2.1, 2.2, 2.4, 2.5, 3.1, 3.2, 3.3, 3.4, 5.3_
  - [ ] 5.9 Write the test for Property 8: ten simulated minutes with the store in memory, idle and under the light
    load, with no run stored and with 10,000. It counts the statements that DSQL would get for each call, those that
    begin and end a transaction included
    - **Property 8: A quiet server sends little**
    - **Validates: Requirements 1.6, 1.7, 1.8, 5.2**
  - [ ] 5.10 Write the test for Property 9, in the runs of 5.9
    - **Property 9: The metrics tell the truth**
    - **Validates: Requirements 5.1**
  - [ ] 5.11 Add the examples of the design: a schedule due during a rest and one created for the next second, a task
    without a waiting worker, a reset on a queue that has rested for a minute, a workflow task and a later activity
    whose commit answers with an error, and a batch whose lease lapses.
    - _Requirements: 2.1, 2.2, 2.5, 3.1_

- [ ] 6. Checkpoint: the bar passes, Temporal's functional suites have no new failure, and an idle server stays below
  500 statements in the test of 5.9.

- [ ] 7. Proof on DSQL and documentation
  - [ ] 7.1 Compare the number of statements that 5.9 assumes for each call with what DSQL receives, in a live test with
    one call of each kind.
    - _Requirements: 5.2_
  - [ ] 7.2 Measure one idle server for ten minutes on a build without this feature and for ten minutes on one with it:
    statements and DPU. Run it once, on a cluster made for the run and deleted after it, once the estimate is approved.
    Record the figures in the design.
    - _Requirements: 1.6, 5.4_
  - [ ] 7.3 Describe in the operator's documentation which loops rest and when, the two metrics, and what gets slower
    after a fault. Bring `docs/architecture/042-durable-actionable-state.md` and `spec/README.md` in line.
    - _Requirements: 5.1_

- [ ] 8. Deferral sweep
  - Search the code for this spec's name, for the names it introduces, and for comments that speak of a pass every
    second or every 200 ms. Rewrite those that are no longer true.
  - _Requirements: 1.3, 5.1_

## Task Dependency Graph

```json
{
  "waves": [
    { "id": 0, "tasks": ["1.1", "1.2", "1.3", "1.4", "2.1", "2.3", "2.8"] },
    { "id": 1, "tasks": ["2.2", "2.4", "2.5", "2.7"] },
    { "id": 2, "tasks": ["2.6"] },
    { "id": 3, "tasks": ["4.1", "4.2", "4.3", "4.4"] },
    { "id": 4, "tasks": ["4.5", "4.6", "4.7", "4.8", "4.9", "4.10"] },
    { "id": 5, "tasks": ["5.1"] },
    { "id": 6, "tasks": ["5.2", "5.3", "5.4", "5.5"] },
    { "id": 7, "tasks": ["5.6", "5.7", "5.8", "5.9", "5.11"] },
    { "id": 8, "tasks": ["5.10", "7.1", "7.2", "7.3"] },
    { "id": 9, "tasks": ["8"] }
  ]
}
```

## Notes

- Every property test carries `// Feature: quiet-scanners, Property N` and the invariant in one line (AGENTS.md §9), and
  runs at least 100 cases.
- Tasks that run on DSQL (2.6, 7.1, 7.2) need an estimate and an approval first. They use a cluster made for the run and
  never PostgreSQL in its place. None needs a high rate.
- No migration, no setting and no change to the kernel is part of this.
- [fast-path](../fast-path/tasks.md) touches the same process but none of the same files, apart from the metrics and the
  wiring in `crates/tokeira-engine/src/lib.rs`. The two can be built side by side.
