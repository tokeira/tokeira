# Implementation Plan

## Overview

The prototype in `spikes/tokeira-fastpath` stays on its branch. Its code moves into `crates/tokeira-fastpath` piece by
piece, each piece rewritten where the design asks for it.

Each numbered group of tasks is one pull request into `main`. `main` can be released after any of them: until group 10
no namespace can opt in, so nothing of the fast path runs before that.

The order follows two risks:

- **The price comes first.** A workflow may cost 0.8 DPU, or 1.5 if a pass deletes it alone. Group 2 measures the
  statements on DSQL before anything is built on them.
- **The model comes before the features.** Group 4 brings a test workload with a model of what must be true after any
  fault. Every later group adds its feature to that workload, so the earlier properties are checked again with it.

## Tasks

- [x] 1. Groundwork in the existing crates
  - [x] 1.1 Add `RunKey::on_fast_path` and `is_on_fast_path` to `crates/tokeira-types/src/ids.rs`. Test that no key that
    `RunKey::derive` can make carries the mark.
    - _Requirements: 1.9_
  - [x] 1.2 Add `ConfirmedClaim` to `crates/tokeira-engine/src/node_claim.rs`, on a clock that counts sleep
    (`CLOCK_BOOTTIME` on Linux). Each renewal that worked reports the moment before it was sent. Turn on the feature
    `time` of `rustix`.
    - _Requirements: 7.4, 7.5_
  - [x] 1.3 Add `ChasmNodeRepository::persist_continuation`, by default unsupported, and
    `ChasmEngine::update_and_start`. Implement it for the store in memory. `tokeira-kernel` and `tokeira-chasm` don't
    change.
    - _Requirements: 6.5_
  - [x] 1.4 Make the shared rules usable from the new crate: `effective_priority` and its ready queue,
    `DispatchRateLimits`, the circuit breaker, `run_growth_limits`, and the builders of next runs, workflow tasks and
    outgoing calls that the prototype uses. Take from the prototype's changes to `tokeira-runtime`, `tokeira-edge` and
    `tokeira-storage` only what the new crate needs, and document each item that becomes public.
    - _Requirements: 5.1, 12.1, 12.2, 12.4_
  - [x] 1.5 Let a `StartLimit` be built with other measurements than the normal engine's, and add the one from a
    request's arrival to the hand-over to the writer. The normal engine's limit and its tests don't change.
    - _Requirements: 13.1_

- [x] 2. The tables and the store
  - [x] 2.1 Add the migrations for the six `fast_path_*` tables and their four indexes, one statement each, from the
    next free number on. Move the schema contract, the baseline lock, the build information and the counts in tests, and
    name the migrations in `crates/tokeira-storage/AGENTS.md`.
    - _Requirements: 14.7, 15.1_
  - [x] 2.2 Add `crates/tokeira-storage/src/fast_path.rs`: `FastPathStore`, `Append`, `AppendError` and the row types,
    with the limits on bytes and rows.
    - _Requirements: 7.1, 8.4, 9.2, 14.7_
  - [x] 2.3 Implement it for DSQL in `src/dsql/fast_path.rs` by the design's rules for statements: owner check inside
    the key arrays, no `RETURNING`, plain inserts, trimming by range, each row named once, and a unique violation told
    apart by its constraint.
    - _Requirements: 7.1, 7.2, 7.3, 9.2, 9.7_
  - [x] 2.4 Implement it in memory. It fails on an update or deletion that finds no row and on an insert that finds one.
    For tests it can lose an answer, fail before or after the write, refuse content, stop at a named point, and let
    another owner in between any two steps.
    - _Requirements: 1.8, 17.1_
  - [x] 2.5 Write the property test for Property 4, with a small model of DSQL's snapshots for the steps of a statement
    - **Property 4: Only the owner writes**
    - **Validates: Requirements 7.1, 7.2, 7.3**
  - [x] 2.6 Add the DSQL tests of the statements: each with its cost and time, the sum for a one-activity workflow, a
    full append of the keeper with its commit, and a check of each plan that no rows are fetched one by one. Run them on
    a cluster made for the run and deleted after it, once the estimate is approved. If a sum is over its limit, drop the
    two indexes on the namespace and find a namespace's runs by reading the tables in pages. Record the figures in the
    design.
    - _Requirements: 17.4, 17.9_

- [x] 3. Checkpoint: the bar passes, the price is known, and the design holds the measured figures.

- [x] 4. The crate: records, writer, memory and start
  - [x] 4.1 Create `crates/tokeira-fastpath` as a member of the workspace, with module docs and the lint wall. It has no
    cargo feature and reads no environment variable.
    - _Requirements: 1.6_
  - [x] 4.2 Write the records and frames of format version 1 (`record.rs`), with the mark at each segment that says how
    it begins. Keep recorded files of every record, byte for byte.
    - _Requirements: 15.3_
  - [x] 4.3 Write the writer (`writer.rs`): changes over 8 MiB, reading back after an unclear answer, growing pauses,
    refusal after 5 seconds, content that DSQL refuses, a row that exists already, and being replaced.
    - _Requirements: 5.2, 5.3, 5.4, 5.5, 5.6, 6.1, 6.4, 7.2_
  - [x] 4.4 Write the table of runs in memory (`residents.rs`) with its stages and pins, and 65,536 locks.
    - _Requirements: 8.7_
  - [x] 4.5 Write the start (`serving.rs`): read the log rows, check version and number of logs, take over in two steps,
    read the tails in pages of 8 MiB side by side, rebuild the runs, serve.
    - _Requirements: 5.3, 6.2, 6.3, 7.1, 10.1, 10.2, 15.2, 15.4_
  - [x] 4.6 Move the workflow component, the backend, children, calls to other runs, callbacks, Nexus and updates from
    the prototype. Mark every key that the fast path derives, and route by the mark and not by what memory knows. Leave
    out `failure.rs`, which nothing uses. Two things differ from the prototype. A worker's Nexus task that nobody
    answers follows the runtime's limit and not the prototype's. And the principals of a batch of events lie beside that
    batch in the data, not in a list behind the whole history, because every change would carry the whole list again.
    The methods of the edge's interface come with 8.1, where each of them gets its decision.
    - _Requirements: 1.9, 2.1, 6.6_
  - [x] 4.7 Write the test workload with its model: any sequence of starts, signals, updates, completions, timers,
    children, chains, callbacks and deletions over several namespaces, with faults and restarts, on Tokio's paused
    clock.
    - _Requirements: 17.1_
  - [x] 4.8 Write the property test for Property 1
    - **Property 1: The run key names the path**
    - **Validates: Requirements 1.9, 10.3**
  - [x] 4.9 Write the property test for Property 2
    - **Property 2: A restart changes nothing**
    - **Validates: Requirements 5.2, 5.3, 6.2, 6.3, 6.4, 9.4**
  - [x] 4.10 Write the property test for Property 5
    - **Property 5: Nothing is seen before it is durable**
    - **Validates: Requirements 6.1**
  - [x] 4.11 Write the property test for Property 11
    - **Property 11: Size and content harm only their own change**
    - **Validates: Requirements 5.2, 5.5**
  - [x] 4.12 Write the property test for Property 12
    - **Property 12: The fast path outlives an outage**
    - **Validates: Requirements 5.4, 5.6, 6.4**
  - [x] 4.13 Write the property test for Property 21
    - **Property 21: Versions**
    - **Validates: Requirements 15.2, 15.3, 15.4**

  - [x] 4.14 Measure one change of a run with a history near 50 MiB, on one core. Each change encodes the whole history,
    and holds a thread of the runtime while it does. Record the time in the design.
    - _Requirements: 5.1, 5.2_

- [ ] 5. Checkpoint: the prototype's own tests pass on the new crate, the cost of a change to the largest history is
  known, and the bar passes.

- [ ] 6. Finished runs leave memory and the log stays short
  - [x] 6.1 Write the stored form of a run, whole and in parts, and rebuild a run from it with the code that rebuilds it
    from the log. A state that doesn't fit the row goes into parts too, after those of the history. Keep recorded files
    of the form. Test with random runs that each comes back as it was, also one with 8 MiB of state, and that a new copy
    leaves the full parts of the history alone.
    - _Requirements: 8.3, 15.2, 15.3_
  - [x] 6.2 Write the keeper (`keeper.rs`): the oldest runs first, at a pace set by the bytes that its copies cover, the
    trim in every append, parts of large runs, and the brake.
    - _Requirements: 8.1, 9.1, 9.2, 9.5, 9.6, 9.7, 9.8_
  - [x] 6.3 Give each kind of debt its place: a visibility record in the `Stored` record, up to a quarter of the tail's
    bound, and every other debt in the table of active runs. Move a copy when its debt is paid. Put a run whose rows are
    refused at the end of the log as a whole, add the bytes of such records to the tail's bound, and try to store the
    run again only if that frees something else or the run has changed.
    - _Requirements: 8.6, 9.2, 9.8_
  - [ ] 6.4 Drop settled runs from memory, and read a run or a workflow ID from the store when memory doesn't know it:
    one read for all who wait, and an unknown ID never treated as a free one. Write into the last-run row whether the
    run has taken calls that other runs may repeat (`WorkflowData::taken`), and give those to the next run of its ID.
    - _Requirements: 8.1, 8.2, 8.3, 8.5, 8.7, 10.3, 10.6_
  - [ ] 6.5 Write the loader (`loader.rs`): cut runs first, then by `due_at`, overdue deadlines side by side, and the
    rule for a server that comes back with less memory.
    - _Requirements: 10.3, 10.4, 10.5_
  - [x] 6.6 Keep the number and the bytes of the running workflows in the log row, and for each segment of the tail the
    difference that its records make (`Record::adds`). Measure what a small waiting workflow takes in memory beside the
    bytes of its data, set the fixed amount of a run (`RUN_BYTES`) by it, and record it in the design.
    - _Requirements: 13.2_
  - [x] 6.7 Write the property test for Property 3
    - **Property 3: Trimming changes nothing**
    - **Validates: Requirements 9.2, 9.3, 9.4, 10.2, 13.2**
  - [ ] 6.8 Write the property test for Property 7, with a visibility store that lags and stops, running workflows with
    large states, and one run whose rows are refused and that is larger than the tail's bound
    - **Property 7: Memory and tails stay within bounds**
    - **Validates: Requirements 8.1, 8.2, 8.7, 9.1, 9.5, 9.8, 13.2, 13.3**
  - [ ] 6.9 Write the property test for Property 8
    - **Property 8: Where a run is makes no difference**
    - **Validates: Requirements 2.1, 8.3, 8.5, 10.3**
  - [ ] 6.10 Write the property test for Property 19
    - **Property 19: One bad copy harms one run**
    - **Validates: Requirements 10.6**
  - [ ] 6.11 Write the property test for Property 20
    - **Property 20: Deadlines that fell due during the outage**
    - **Validates: Requirements 10.4, 10.5**
  - [ ] 6.12 Test a start on 1,000,000 finished and 10,000 running workflows with the store in memory: its time, and the
    rows it reads against an empty store with an equal tail.
    - _Requirements: 10.1, 17.7_
  - [ ] 6.13 Measure with the log in memory what storing and trimming add to the CPU of a workflow and to the mean wait
    of a change, and fail above the bounds.
    - _Requirements: 9.7, 17.6_

- [ ] 7. Starts and chains
  - [ ] 7.1 Decide a start by the last run of its ID, in memory or by its last-run row, with the request IDs that
    v1.32.0 compares and the three cases that read the run as well. Send lookups together.
    - _Requirements: 8.4, 8.5_
  - [ ] 7.2 Add `SignalWithStartWorkflowExecution`: one change for start and signal, a repeated signal recognised while
    the workflow runs, and the reuse policy after that.
    - _Requirements: 4.1, 4.2, 4.3, 4.4, 4.5_
  - [ ] 7.3 Write a chain's close and its next run as one record through `update_and_start`, with the close's times.
    Date the next run later than the close by the close's event ID in nanoseconds, because the edge makes task IDs from
    an event's time and number (`event_task_id`), and `TestWorkflowContinueAsNewTaskID` wants them to grow along the
    chain. A next run that is too large refuses the close.
    - _Requirements: 6.5_
  - [ ] 7.4 Write the property test for Property 9, against a model that follows v1.32.0's rules
    - **Property 9: Starts decide by the last run**
    - **Validates: Requirements 4.1, 4.2, 4.3, 4.4, 4.5, 8.4, 8.5, 13.1**
  - [ ] 7.5 Write the property test for Property 10
    - **Property 10: A close and its next run are one**
    - **Validates: Requirements 6.5**
  - [ ] 7.6 Write the property test for Property 18
    - **Property 18: Owed work is done once**
    - **Validates: Requirements 6.6, 8.6**

- [ ] 8. What is served, and how much
  - [ ] 8.1 Write the Contract Policy as a table in the router, for every method of the runtime interface and every
    refused field, without a default arm. Test each entry with its message, and the poll of a versioned worker.
    - _Requirements: 2.1, 2.2, 2.3, 2.4_
  - [ ] 8.2 Fail a workflow task that carries a refused command, as v1.32.0 fails one with bad attributes.
    - _Requirements: 3.1, 3.2, 3.3, 3.4_
  - [ ] 8.3 Apply the growth limits before a change is handed over, and let the change that terminates a run through.
    - _Requirements: 5.1_
  - [ ] 8.4 Give matching the five priority levels, the rate limits of the queue and of the worker, and the circuit
    breaker. Answer `DescribeTaskQueue` from it.
    - _Requirements: 12.1, 12.2, 12.3, 12.4_
  - [ ] 8.5 Refuse starts for load: the fast path's own `StartLimit`, the running workflows' share of memory, and a tail
    over one and a half times its bound. Compute the bounds from the memory that the process may use. Have the DSQL
    store measure around its own acquire how long an append waits for a connection, and record it in the fast path's own
    `StorageSignals::permit_wait`, which `spawn_for_fast_path` reads and the pool never shares. Test that more work than
    one core can do, with the log in memory, sets the limit.
    - _Requirements: 13.1, 13.2, 13.3, 13.4_
  - [ ] 8.6 Write the property test for Property 13
    - **Property 13: A refused command fails its task only**
    - **Validates: Requirements 3.1, 3.2, 3.3, 3.4**
  - [ ] 8.7 Write the property test for Property 14, with both engines
    - **Property 14: Growth limits are the normal engine's**
    - **Validates: Requirements 5.1**
  - [ ] 8.8 Write the property test for Property 17
    - **Property 17: Tasks come in order and within limits**
    - **Validates: Requirements 12.1, 12.2**

- [ ] 9. Visibility and deletion
  - [ ] 9.1 Bring the prototype's batch into `tokeira-projection` with plain inserts and updates by key arrays, and add
    the check of the logs' owner and the removal of a record with its attributes and counters. Add the batch to the DSQL
    tests of 2.6.
    - _Requirements: 7.3, 14.1, 14.6_
  - [ ] 9.2 Write the visibility writer: 8 connections at most, runs that change now before those that a start noted,
    and the records that `Stored` says are owed.
    - _Requirements: 8.6, 13.5_
  - [ ] 9.3 Delete on request: a finished run at once, a running one after its termination has reported to its parent
    and applied its policy, both with the mark in the run.
    - _Requirements: 14.1, 14.2, 14.3_
  - [ ] 9.4 Delete at the end of retention in passes at least 50 minutes apart, and trim what is left of deleted runs.
    Test that a pass reads no run but those that are due.
    - _Requirements: 11.4, 14.6, 14.7, 14.8, 14.9_
  - [ ] 9.5 Implement `NamespaceDeletionApi` for fast-path namespaces, and go on with a deletion after a restart.
    - _Requirements: 14.4, 14.5_
  - [ ] 9.6 Write the property test for Property 15, also with a run in the log whose rows are refused
    - **Property 15: Quiet means silent**
    - **Validates: Requirements 9.6, 11.1, 11.2, 11.3, 11.5**
  - [ ] 9.7 Write the property test for Property 16
    - **Property 16: What is deleted is gone**
    - **Validates: Requirements 11.4, 14.1, 14.2, 14.3, 14.4, 14.5, 14.6, 14.8, 14.9**

- [ ] 10. Opting in
  - [ ] 10.1 Read `tokeira.fast_path` in `RegisterNamespace` and check it in `UpdateNamespace`. Store the flag in the
    namespace's record, with version 3 for a fast-path namespace only.
    - _Requirements: 1.1, 1.2, 1.3, 1.4, 1.10_
  - [ ] 10.2 Open the fast path in `tokeira-engine` at the start or at the first registration, and stop it before the
    claim is given up. Refuse it under a controller. Check answers from memory against `ConfirmedClaim`.
    - _Requirements: 1.5, 1.6, 1.7, 1.8, 5.7, 7.4, 7.5_
  - [ ] 10.3 Export the metrics, count fast-path runs in the normal engine's counters, and log why the fast path stopped
    and what to do.
    - _Requirements: 16.1, 16.2, 16.3, 16.4_
  - [ ] 10.4 Write the property test for Property 6
    - **Property 6: Answers end with the claim**
    - **Validates: Requirements 7.4, 7.5**
  - [ ] 10.5 Write the property test for Property 22
    - **Property 22: The mark**
    - **Validates: Requirements 1.1, 1.2, 1.3, 1.4, 1.10**
  - [ ] 10.6 Write the integration tests of the design's Testing Strategy through the real gRPC edge with the store in
    memory.
    - _Requirements: 1.5, 1.6, 1.7, 1.8, 2.2, 2.3, 2.4, 5.7, 13.5, 16.1, 16.2, 16.3, 16.4_
  - [ ] 10.7 Run Temporal's functional tests with every namespace on the fast path, by a switch in the fork that adds
    the key at registration. Name the reason for each failure, and fix those that have none.
    - _Requirements: 2.1, 17.8_
  - [ ] 10.8 Prepare the crate for publishing, and add its page to `docs/crates/`. Write an operator's page: how to opt
    in, what is refused, what stops answering and for how long, what it costs, and what each metric means. Say whom it
    is for: a fast-path namespace is meant for short-lived workflows only, workflows that are expected to live long
    belong in a normal namespace, and nothing on the fast path is tuned for them. Name one limit for users as well: one
    run takes about one change for each durable step. In the prototype that was about 80
    changes a second at 12 ms a step, and it is fewer while the keeper stores. Many signals to one workflow, or many
    children of one parent, meet that limit. The page gives the figure as measured again on the finished build. Update
    `docs/architecture/000-overview.md`.
    - _Requirements: 1.2, 2.2, 16.4_

- [ ] 11. Proof on DSQL, on one cluster made for it and deleted afterwards, with a few hundred workflows at a low rate,
  once the estimate is approved
  - [ ] 11.1 Stop the process at every point of an append, of storing and of trimming, with four logs and the mixed
    workload, and find no lost, doubled or changed run.
    - _Requirements: 17.1, 17.9_
  - [ ] 11.2 Run two processes on one store and show that the first changes nothing after the second has taken over.
    - _Requirements: 17.2_
  - [ ] 11.3 Count the fast path's statements over ten idle minutes with a waiting worker and a distant timer.
    - _Requirements: 11.1, 17.3_
  - [ ] 11.4 Measure one start with the tails at their bound, filled by a few large appends. Set the tail's bounds by it
    and record them in the design.
    - _Requirements: 10.1, 17.7_
  - [ ] 11.5 Measure CPU and median latency beside the normal engine on one machine, at a rate that both hold, with the
    share of storing and trimming. Measure how many changes a second one run takes, and put that on the operator's page.
    - _Requirements: 17.5, 17.6_

- [ ] 12. Deferral sweep
  - Search the code for this spec's name, for the names it introduces, and for comments that promise a later change.
    Rewrite those that are no longer true. Say in the operator's page and in the crate's docs only what is delivered.
  - _Requirements: 1.6, 2.2, 15.1_

## Task Dependency Graph

```json
{
  "waves": [
    { "id": 0, "tasks": ["1.1", "1.2", "1.3", "1.4", "1.5", "2.1", "2.2"] },
    { "id": 1, "tasks": ["2.3", "2.4"] },
    { "id": 2, "tasks": ["2.5", "2.6"] },
    { "id": 3, "tasks": ["4.1", "4.2"] },
    { "id": 4, "tasks": ["4.3", "4.4"] },
    { "id": 5, "tasks": ["4.5", "4.6"] },
    { "id": 6, "tasks": ["4.7", "4.8", "4.11", "4.12", "4.13", "4.14"] },
    { "id": 7, "tasks": ["4.9", "4.10", "6.1", "8.1", "8.2", "8.3", "8.4", "9.1"] },
    { "id": 8, "tasks": ["6.2", "6.4", "6.6", "8.6", "8.7", "8.8"] },
    { "id": 9, "tasks": ["6.3", "6.5", "7.1", "7.3", "9.2"] },
    { "id": 10, "tasks": ["6.7", "6.8", "6.9", "6.10", "6.11", "6.12", "6.13", "7.2", "8.5", "9.3", "9.4"] },
    { "id": 11, "tasks": ["7.4", "7.5", "7.6", "9.5", "9.6", "10.1"] },
    { "id": 12, "tasks": ["9.7", "10.2", "10.3"] },
    { "id": 13, "tasks": ["10.4", "10.5", "10.6"] },
    { "id": 14, "tasks": ["10.7", "10.8", "11.1", "11.2", "11.3", "11.4", "11.5"] },
    { "id": 15, "tasks": ["12"] }
  ]
}
```

## Notes

- Every property test carries `// Feature: fast-path, Property N` and the invariant in one line (AGENTS.md §9), and runs
  at least 100 cases.
- Tasks that run on DSQL need an estimate and an approval first. They use a cluster made for the run and never
  PostgreSQL in its place. No task needs a high rate on DSQL.
- [quiet-scanners](../quiet-scanners/requirements.md) touches the same process but none of the same files, apart from
  the metrics and the wiring in `crates/tokeira-engine/src/lib.rs`. The two can be built side by side.
- Reasons that aren't obvious from a line above: 2.1 needs the next free migration number, so only one branch at a time
  may add migrations. 8.1 comes before the router carries real traffic, so that no refused call is ever served by
  accident. 10.1 comes last of all features, because a namespace can't leave the fast path again.
