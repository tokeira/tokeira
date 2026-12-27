# Implementation Plan: Admission That Follows Load

## Overview

The plan lands in three code PRs. Each group is test-first: it starts with the test that pins its behaviour.

- **First PR (tasks 1–3): task polls lose their count.** The poll gate holds a place only under the
  emergency cap, refuses at once over it, and no poll waits for admission. This removes the failure the
  measured run showed, on its own, and changes nothing about starts.
- **Second PR (tasks 4–12, 14 and 15): start admission.** The measurements, the start limit, the checks at the
  new-run points, the refusal, the configuration, the wiring and the metrics.
- **Third PR (tasks 16–26): the limit acts only on clear overload, and sees it.** The probe waits behind the whole
  queue, late probes and work in progress count, and each latency target gets a minimum. A first limit needs five
  overloaded ticks in a row and ten starts a second, and background work can read whether the engine is overloaded.
  The wait for an activation slot becomes a signal (task 22), with the two numbers its test gave. The scheduling
  delay is reported and decides nothing (task 26). The PR is written against the single connection pool of
  [dsql-healthy-connections](../dsql-healthy-connections/design.md), and lands after it. The validation runs (task 13)
  use this PR's rule, and finish before it merges.

Property tests use `proptest`. Properties of pure logic run 256 cases. Properties that drive a runtime or an
engine run 64, each on a fresh Tokio runtime. No test sleeps: `StartLimit` takes the time as an argument, and the
tick-loop tests use Tokio's paused time. One test, of the probe, works for 0.2 s of real time (task 16.1).

## Tasks

- [x] 1. The poll gate
  - [x] 1.1 Property test: Property 11 — the poll gate counts open polls exactly
    - In `crates/tokeira-edge/src/long_poll.rs`, generate a cap or none, and interleavings of task polls of
      the three kinds across a few namespaces. Each poll ends by a task, an empty response, an error or a
      dropped future. Assert that a poll is refused exactly when the cap is reached as it arrives, that
      `try_acquire` returns at once, and that after every end the open count equals the polls not yet ended.
      Without a cap, assert that no poll is refused.
    - Tag: `// Feature: load-driven-admission, Property 11: The poll gate counts open polls exactly`
    - _Requirements: 6.1, 6.2, 6.3, 6.4, 6.5_
    - DONE — 256 cases of a cap from 1 to 6 or none and up to 64 steps. Each poll is a future shaped like
      the handlers: it takes a place, keeps the permit and waits on a oneshot for its end. It is polled with
      a no-op waker, so no runtime or clock is involved. A refusal is the future's first step; an admitted
      poll is pending after it. After every step the places taken equal the polls still open.
  - [x] 1.2 Reshape `LongPollGate`
    - `LongPollGate::new(cap: Option<NonZeroU32>)` and `try_acquire() -> EdgeResult<LongPollPermit>`. The
      permit holds a semaphore permit only under a cap.
    - Remove `LongPollConfig`, the 250 ms `acquire_timeout` and `EdgeError::LongPollAdmissionTimeout`.
    - The three poll handlers in `workflow_service.rs` call `try_acquire()` where they await `acquire()`, and
      keep the permit in the handler's future.
    - Update every constructor and test that built the gate with `LongPollConfig`.
    - _Requirements: 6.1, 6.2, 6.4, 6.5_
    - DONE — as listed, with `available_permits` removed too (nothing read it). Every other constructor,
      in the edge, the engine's delivery harness and `tokeirad`'s round-trip test, builds an uncapped gate.
      The edge test that held the gate's only place now expects the activity poll's concurrent-limit
      refusal instead of DEADLINE_EXCEEDED.
  - [x] 1.3 The concurrent-limit refusal
    - In `grpc/errors.rs`, map `EdgeError::TooManyLongPolls` to
      `resource_exhausted_status(ConcurrentLimit, Namespace, message)`. Remove the
      `LongPollAdmissionTimeout` arm.
    - Add one example test asserting RESOURCE_EXHAUSTED, the `ResourceExhaustedFailure` detail's cause and
      scope, and the message.
    - _Requirements: 6.3_
    - DONE — the message stays `too many concurrent long polls`, as the design's error table says. v1.32.0's
      reads `namespace concurrent poller limit exceeded`; the mapping's comment records why Tokeira's
      differs: the emergency cap counts every task poll in the process together.

- [x] 2. The cap from configuration
  - [x] 2.1 Refuse a cap of 0
    - In `TokeiraConfig::validate`, refuse `emergency.cap_poll_admission = 0` with an error naming the field.
      Add an example test, and keep the existing config proptest generating caps of at least 1.
    - _Requirements: 6.6_
    - DONE — the message is `must be positive; leave it unset for no cap`. The emergency-warnings proptest
      already generated caps from 1. The key reference's description, "Emergency-only cap on concurrent
      poll admission.", still holds and is unchanged.
  - [x] 2.2 Build the gate from the cap
    - In `build_service_stack_with_storage` (`crates/tokeira-engine/src/lib.rs`), build the gate from
      `effective_config.emergency.cap_poll_admission`.
    - Add engine tests. With a cap of 1, a second open task poll is refused at once with the concurrent-limit
      refusal. Without a cap, 64 concurrent task polls are all accepted.
    - _Requirements: 6.1, 6.3, 6.4_
    - DONE — `crates/tokeira-engine/tests/poll_admission.rs`, over the in-process endpoint on the in-memory
      store. With a cap of 1 and a workflow poll open, an activity poll and a Nexus poll on another queue
      are each refused with the exact status, detail and message, inside a bound well short of the 59 s an
      admitted poll would park. The open poll then gets a task, and the next poll is admitted. Without a
      cap, 64 workflow polls with distinct identities all show as pollers and stay parked. Admission is
      observed through `DescribeTaskQueue`, which lists a poller only once the gate has admitted it.

- [x] 3. Checkpoint: first PR green
  - Run the §10.4 bar. Add a hand-written `changed` changie fragment: task polls are no longer refused for
    their number, and a poll over the emergency cap gets RESOURCE_EXHAUSTED with cause CONCURRENT_LIMIT.
  - Tick tasks 1–3 with DONE records in this PR.
  - DONE — the bar passed: fmt, `cargo lint` with no warnings, check, 5,372 tests passed and 11 skipped
    under nextest, doctests and docs. The fragment also says a cap of 0 is refused. `cargo test -p
    tokeira-edge` on its own does not build the edge's unit tests, because
    `namespace_cache/repository/tests.rs` needs `tokeira-runtime`'s `test-support`, which only the
    workspace build turns on; that predates this change and the workspace bar is unaffected.

- [x] 4. Measurements
  - [x] 4.1 Property test: Property 7 — the histogram's p99 is close and never low
    - In `tokeira-observability`, generate multisets of durations below the last bucket. Record them, drain,
      and compare `LatencyHistogram::p99` with the exact p99.
    - Tag: `// Feature: load-driven-admission, Property 7: The histogram's p99 is close and never low`
    - _Requirements: 3.4_
    - DONE — 256 cases of 1 to 2,000 durations, drawn from three ranges so small, large and mixed sets all
      occur. The reported p99 is never below the exact p99 and at most one eighth above it, the width of one
      bucket.
  - [x] 4.2 Implement `LatencyHistogram`
    - Microseconds, eight buckets per doubling, about 200 `AtomicU64` counters. `record` does one relaxed
      add; `drain_into` and `p99` work as the design describes. Export it from the crate root.
    - _Requirements: 3.2, 3.4_
    - DONE — 193 counters: eight exact ones below 8 µs, eight per doubling from 8 µs to about 67 s, and an
      open-ended last one. `p99` answers the upper bound of the bucket holding the 99th-percentile sample,
      the last bucket's lower bound if the p99 falls there, and `None` for no samples; `samples` counts a
      drained set.
  - [x] 4.3 Record the DSQL measurements
    - Add `StorageSignals` in `tokeira-storage`. `DsqlConnectionDirector` creates one and exposes `signals()`.
    - `ClassBudgets::acquire` records `permit_wait` beside `record_dsql_class_permit_wait_duration`.
    - `DsqlRunRepository` takes the handle when built. Its `record_commit_operation_result` records
      `commit_time` and counts `commits` for `commit_transition` and `commit_transition_for_bundle`, and counts
      `failed_commits` for the `error` outcome only.
    - Example tests: a permit taken at once still records a wait; a serialization conflict and a lost lease
      fence count as commits but not failures.
    - _Requirements: 3.1, 3.2_
    - DONE — as listed, with one change: commits are recorded at `commit_transition` only. A bundle commit
      runs through `commit_transition` once under `commit_transition_for_bundle`, so recording both
      operations would count it twice. The repository takes the director's handle through its acquirer.
      Tests: a permit taken at once and one taken after a wait each record one wait; across a duplicate, a
      conflict result, a serialization error, a lost fence, a plain error and a bundle wrapper, five commits
      are timed and one counts as failed.

- [x] 5. The start limit
  - [x] 5.1 Property test: Property 2 — the rule matches its reference model
    - In `crates/tokeira-runtime/src/admission/`, write a reference model from the design's rule table.
      Generate tick sequences with non-decreasing times, readings, and admitted and refused counts. Assert
      that each tick's decision and the limit after it equal the model's.
    - Tag: `// Feature: load-driven-admission, Property 2: The rule matches its reference model`
    - _Requirements: 3.9, 4.2, 4.3, 4.4, 4.5, 4.6, 4.7, 4.8, 4.9_
    - DONE — 256 cases. The reference model keeps its time in whole milliseconds and its limits as plain
      arithmetic from the rule table; limits are compared to a relative 1e-9.
  - [x] 5.2 Property test: Property 3 — the rule's safety bounds hold
    - Same generator. Check the outputs alone, without the model: the 6 s cooldown, the deepest cut, no cut
      that raises, the floor, raises only on healthy binding ticks, and no raise or reopen on an overloaded
      tick.
    - Tag: `// Feature: load-driven-admission, Property 3: The rule's safety bounds hold`
    - _Requirements: 4.4, 4.5, 4.7, 4.9_
    - DONE — 256 cases on the same generator, checking each bound from the outputs alone.
  - [x] 5.3 Property test: Property 1 — an open limit admits every start
    - Tag: `// Feature: load-driven-admission, Property 1: An open limit admits every start`
    - _Requirements: 4.1_
    - DONE — 256 cases of up to three groups of starts by call, in either mode, against an open limit: every
      start is admitted and counted.
  - [x] 5.4 Property test: Property 4 — the bucket admits at the limit, with a tenth-of-a-second burst
    - Generate a set limit and start times over an interval with no tick. Assert the upper bound, and the
      lower bound when starts arrive faster than the limit throughout.
    - Tag: `// Feature: load-driven-admission, Property 4: The bucket admits at the limit, with a tenth-of-a-second burst`
    - _Requirements: 2.4, 4.10_
    - DONE — two properties of 256 cases. The upper bound holds for any start times. For the lower bound, a
      bucket of two or more tokens gets starts just faster than the limit; one of fewer than two tokens can
      lose part of a token's refill on each start it admits, so its stream is made dense enough that those
      losses add up to less than one token. The test states this beside the generator.
  - [x] 5.5 Property test: Property 5 — shadow mode decides as `on` and refuses nothing
    - Feed one generated sequence to a shadow limit and an `on` limit. Compare answers, would-be refusals
      against refusals by call, decisions and limits.
    - Tag: `// Feature: load-driven-admission, Property 5: Shadow mode decides as on and refuses nothing`
    - _Requirements: 5.2, 5.3, 5.4, 7.6_
    - DONE — 256 cases, recording through a `DebuggingRecorder`: the shadow limit's would-be refusals by
      call equal the `on` limit's refusals by call, and every decision and limit matches.
  - [x] 5.6 Property test: Property 8 — decisions are reproducible
    - Tag: `// Feature: load-driven-admission, Property 8: Decisions are reproducible`
    - _Requirements: 8.1_
    - DONE — 256 cases: two limits fed one generated sequence give equal answers, decisions and limits.
  - [x] 5.7 Implement `StartLimit`, `Decision` and `StartRefusedForLoad`
    - New module `crates/tokeira-runtime/src/admission/`.
    - `new(refuse)`, `admit`, `admit_at` and `tick_at`. While open, `admit` is one atomic load and one atomic
      add. The rule state and the bucket sit behind a `Mutex`. The admitted counts cover the window's three
      ticks. The quiet run is counted in ticks. A shadow limit's would-be refusals are not counted as
      admitted.
    - `StartRefusedForLoad` carries the message `The server is at capacity; retry the start after a backoff.`
    - _Requirements: 2.3, 2.4, 4.1, 4.2, 4.3, 4.4, 4.5, 4.6, 4.7, 4.8, 4.9, 4.10, 5.2, 5.3, 5.4, 8.1_
    - DONE — as listed. The limit's time line is Tokio's clock from its creation, so `admit` and a
      hand-driven `tick_at` agree, and paused-time tests see virtual time. Calls are labelled by a
      `StartCall` enum rather than strings. Example tests cover the message, a full bucket on a set, a cut
      clipping the bucket, a limit at the floor admitting one start a second, and a shadow limit's would-be
      refusals counting as binding.

- [x] 6. Signals and the tick loop
  - [x] 6.1 Property test: Property 6 — readings follow the signal rules
    - Generate per-tick drained counts and commit counts over more than 600 ticks. Compare each reading with
      a reference that applies the resolution, the window p99, the 600-tick baseline, the ceiling, the 1%
      error target and the 100-sample minimum.
    - Tag: `// Feature: load-driven-admission, Property 6: Readings follow the signal rules`
    - _Requirements: 3.4, 3.5, 3.6, 3.7, 3.8, 3.9, 3.10_
    - DONE — 256 cases of 601 to 660 ticks against a reference reduction, with quiet early ticks so the
      baseline moves. It is the slowest test here, about 26 s in a debug build, inside nextest's 60 s
      warning.
  - [x] 6.2 Implement the readings
    - `SignalReading`, the per-signal windows and baselines, and the constants from the design's tables:
      resolutions, ceilings, the 100-sample minimum and the 1% error target. All are fixed in code.
    - _Requirements: 3.3, 3.4, 3.5, 3.6, 3.7, 3.8, 3.9, 3.10_
    - DONE — the ceilings are 50 ms for `scheduling_delay`, 250 ms for `commit_time` and 100 ms for
      `permit_wait`, each with a 1 ms resolution, until the shadow run sets them. A signal never measured
      has its ceiling as target.
  - [x] 6.3 Implement the probe and the tick loop
    - `admission::spawn(limit, storage, shutdown)`: the 5 ms yield probe and a 1 s interval with
      `MissedTickBehavior::Delay`. The loop drains, reads, ticks and reports, and stops on the shutdown
      token. A guard opens the limit and logs an error if the loop ends while the engine runs.
    - Tests under Tokio's paused time: the probe records one sample per yield, a tick drains every
      measurement once, and dropping the loop opens a set limit.
    - _Requirements: 3.1, 3.2_
    - DONE — as listed, plus: without DSQL only the scheduling delay is measured, and the loop ticks once a
      second and stops on shutdown. The guard is built before the loop's task is spawned, so a task dropped
      before it first runs still opens the limit. The cadence test waits on virtual time with `sleep_until`,
      because `advance` skips loop iterations that have not run yet.

- [x] 7. Checkpoint: measurements, limit and loop green
  - `cargo clippy -p tokeira-observability -p tokeira-storage -p tokeira-runtime --all-targets --locked` is
    clean, and `cargo nextest run -p` of the same crates passes.
  - DONE — covered by the workspace bar in task 11, which runs both over every crate.

- [x] 8. Reporting
  - [x] 8.1 Property test: Property 12 — every decision is reported
    - Record through `metrics-util`'s `DebuggingRecorder`, as the runtime's other metric tests do, and
      capture the log lines. Generate tick and start sequences, then assert the gauges, the one decision
      count per tick, the refused counters by call, and a log line on exactly the set, cut and reopen ticks.
      Each log line must name every signal above its target.
    - Tag: `// Feature: load-driven-admission, Property 12: Every decision is reported`
    - _Requirements: 7.1, 7.2, 7.3, 7.4, 7.5, 7.7_
    - DONE — 256 cases, with a local `DebuggingRecorder` and a captured log. A log line appears on exactly
      the set, cut and reopen ticks, at `warn` for a set or cut and `info` for a reopen, and names exactly
      the signals over target.
  - [x] 8.2 Export the metrics and the log line
    - Register the six metrics from the design in the runtime's `METRIC_NAMES`.
    - The tick loop sets the gauges and counts the decision. `admit` counts refusals and would-be refusals by
      call.
    - A `set` or `cut` logs one `warn` line; a `reopen` logs one `info` line.
    - _Requirements: 7.1, 7.2, 7.3, 7.4, 7.5, 7.6, 7.7_
    - DONE — with two changes from the design's table. The names carry the runtime's segment,
      `tokeira_runtime_admission_*`, because the runtime's metric-name check requires its own prefix; the
      design still lists `tokeira_admission_*`. And a signal with no measurement sets its value gauge to NaN
      rather than leaving it unset, so a dashboard shows a gap instead of the last value. The log line reads
      as the design's example.

- [x] 9. The checks at the workflow new-run points
  - [x] 9.1 Property test: Property 9 — only a start that creates a run is refused, and a refusal writes nothing
    - Beside the lifecycle tests in `tokeira-runtime`, on the in-memory store. Use a limit that refuses
      every start. Generate the workflow-id state, the call kind (start, signal-with-start,
      Update-with-Start), the conflict and reuse policies and the request id.
    - Assert that the call is refused exactly when, admitted, it would create a run; that the store is
      unchanged on a refusal; and that otherwise the result matches admission off.
    - Tag: `// Feature: load-driven-admission, Property 9: Only a start that creates a run is refused, and a refusal writes nothing`
    - _Requirements: 1.2, 1.3, 1.4, 2.5_
    - DONE — 64 cases, each on a fresh current-thread runtime with paused time. A workflow id is absent,
      running, or closed in one of five ways; the store is copied, and the same call goes to a runtime whose
      limit refuses every start and to one with none. Refused exactly when the new run key appears in the
      open copy; on a refusal the store is byte-for-byte unchanged; otherwise both answers match. Examples:
      a TERMINATE_EXISTING start is refused before the running workflow is terminated, and an engine-own
      start never asks the limit.
  - [x] 9.2 Check at the new-run points
    - `TokeiraRuntime` gains `start_limit: Option<Arc<StartLimit>>` and a setter.
    - `start_workflow_with_policy_refusing_new_run`, `signal_with_start_workflow_refusing_new_run` and
      `execute_multi_operation_refusing_new_run` pass their call label to private bodies. The plain variants
      pass none.
    - The check goes after `refuse_new_run()` and `refuse(&refusals.own)` on every new-run branch, and on
      signal-with-start's start branch. Each call takes at most one place.
    - Start and signal-with-start return `StartRefusedForLoad`. Update-with-Start returns the new
      `MultiOperationError::StartRefusedForLoad`.
    - If a changed function is tracked by the behavioural ledger, refresh the ledger in the same commit.
    - _Requirements: 1.1, 1.2, 1.3, 1.4, 1.6, 2.4, 2.5_
    - DONE — as listed. Each call holds a flag so a retried body asks the limit at most once. Two functions
      the behavioural ledger tracks changed; refreshing the ledger left its evidence unchanged.
  - [x] 9.3 The refusal at the edge
    - Add `EdgeError::StartRefusedForLoad(String)`, mapped to the overloaded refusal, HTTP 429 and the label
      `start_refused_for_load`. Add the downcast in `From<anyhow::Error>`.
    - Map `MultiOperationError::StartRefusedForLoad` to `MultiOperationFailure::Start` in
      `workflow_service.rs`.
    - Example tests for the exact status, detail and message of each refused call, including the
      multi-operation failure's two legs.
    - _Requirements: 2.1, 2.2, 2.3_
    - DONE — as listed. The refusal shares `LaneOverloaded`'s mapping: RESOURCE_EXHAUSTED with
      SYSTEM_OVERLOADED and SYSTEM. Tests check the single refusal and the multi-operation failure, whose
      start leg carries the refusal with its detail and whose update leg is aborted; the edge's
      error-mapping proptest generates the new variant.
  - [x] 9.4 The check for `StartActivityExecution`
    - `ActivityBridge` gains `start_limit: Option<Arc<StartLimit>>`. `start_activity`'s initializer asks for
      a place once per call. Without one, it aborts creation, and the bridge answers
      `EdgeError::StartRefusedForLoad`.
    - Example tests: a refused start creates no execution, and a start that returns an existing execution
      is not counted.
    - _Requirements: 1.2, 1.4, 2.1, 2.5_
    - DONE — as listed. The CHASM engine runs the initializer only once policy has decided to create, and
      before anything is written. A fenced retry re-runs it, so a flag keeps the place the call already
      holds; a second flag tells the limit's abort apart from the engine's own errors. A staged activity
      task is the engine's own start and passes no limit.

- [x] 10. Configuration and engine wiring
  - [x] 10.1 `emergency.start_admission`
    - Add `StartAdmission` and the field as the configuration-foundation design specifies, with a warning
      for a non-default mode and an entry in `documentation.rs`.
    - Regenerate the configuration reference with `cargo run -p compatibility-docs --locked -- write`.
    - Extend the config round-trip proptest to cover the field. Add example tests for the default and for a
      rejected value.
    - _Requirements: 5.1, 5.7_
    - DONE — as listed. An unknown value fails the parse naming the field and the three values. The
      round-trip proptest now also generates the poll cap.
  - [x] 10.2 Wire the limit
    - In `build_service_stack_with_storage`, for `on` or `shadow`, build one `StartLimit`. Hand it to the
      runtime and the activity bridge. Spawn the tick loop with the DSQL director's `signals()`, or `None`
      for the in-memory store, under the engine's shutdown token.
    - For `off`, build none of these. Expose the limit through `test-support`.
    - _Requirements: 5.2, 5.3, 5.4, 5.5, 5.6, 5.7_
    - DONE — as listed. `build_service_stack_with_storage` takes the storage signals as an argument: the
      DSQL stack passes its director's, the in-memory stack `None`. The tick loop runs only where the stack
      runs its background work, so a manually driven stack's limit stays open unless a test drives it.
      `Engine::start_limit` and `ManualStack::start_limit` expose it under `test-support`, with
      `ManualOptions::start_admission`; `StartLimit` gains two test-support seams, one that refuses every
      start and one that reads the counts since the last tick.
  - [x] 10.3 Property test: Property 10 — nothing but a client's new-run start consults the limit
    - In `tokeira-engine`, on an in-memory engine whose limit is driven to its floor and kept binding.
      Generate sequences of WorkflowService calls from the *Calls* table and engine-own starts: child,
      continue-as-new, retry, cron, scheduled and reset.
    - Assert that only client starts that create a run are refused, and that the limit's counters move only
      for those.
    - Tag: `// Feature: load-driven-admission, Property 10: Nothing but a client's new-run start consults the limit`
    - _Requirements: 1.1, 1.5, 1.6_
    - DONE — 64 cases on pairs of manual stacks, one with a limit that refuses every start and one in mode
      `off`. Up to six calls from eighteen kinds, each on its own ids, seeded before the limit is driven.
      The four creating starts are refused and move the refused count by one; every other call, including
      child, continue-as-new, retry, cron and reset, succeeds as with admission off and moves no count. A
      scheduled run is not driven, as a manual stack runs no schedule engine; the schedule engine starts
      runs through `start_workflow_with_policy`, which never asks the limit. A cron's first delay elapses
      while seeding, because a manual stack does not offer an already scheduled workflow task to a poll
      after its clock jumps a minute.
  - [x] 10.4 Engine integration tests
    - Mode `off` builds no limit and no tick loop.
    - In mode `on`, with the limit driven to 1 start a second through `tick_at`, the second of two immediate
      `StartWorkflowExecution` calls over gRPC gets the overloaded refusal, and no run is added.
    - The Temporal Rust SDK client retries that refusal and succeeds once the bucket refills.
    - _Requirements: 2.1, 2.4, 2.5, 5.5, 5.6_
    - DONE — as listed, as unit tests in `crates/tokeira-engine/src/start_admission_tests.rs`, since the
      engine's integration tests do not build with `test-support`. The SDK test records on the current
      thread and checks that the first attempt was refused.

- [x] 11. Checkpoint: second PR green
  - Run the §10.4 bar. Add a hand-written `added` changie fragment for start admission and its mode.
  - DONE — the bar passed: fmt, `cargo lint` with no warnings, check, 5,425 tests passed and 11 skipped
    under nextest, doctests and docs. The first, cold run had one engine test refused for load; the Notes
    record it. The fragment names the refusal and the three modes.

- [x] 12. Documentation
  - In [055-admission-control](../../../docs/architecture/055-admission-control.md) and
    [065-runtime-auto-tune](../../../docs/architecture/065-runtime-auto-tune.md), name the signals and the
    metrics where they describe edge admission.
  - In [015-configuration](../../../docs/architecture/015-configuration.md), add `start_admission` beside the
    other emergency switches.
  - _Requirements: 5.1, 7.1, 7.2, 7.3, 7.4, 7.5, 7.6_
  - DONE — 055 gains a *Start admission* section: the calls, the four signals and their targets, the rule in
    plain words, the refusal, the modes and the six metrics. 065 names the signals and metrics where it
    describes edge admission, and 015 shows the switch with its three values. The configuration reference and
    example config are regenerated.

- [x] 13. Validation runs of the third PR's rule
  - [x] 13.1 The corpus suites, at default settings
    - Run the functional conformance corpus's suites in which a limit has been set or a start refused, three times
      each, with `start_admission` left at its default. They run on a developer's or a test machine, at no AWS
      cost. In the corpus's names, without `Test` and `Suite` around them: Activity, AdvancedVisibility, Callbacks
      (CHASM and HSM), ChildWorkflow, ContinueAsNew, NilSearchAttribute, ResetWorkflow, ScheduleV1,
      SignalWorkflow (Legacy), TaskQueue, UpdateWithStart, WFTFailureReportedProblems, Workflow and
      WorkflowUpdate.
    - Expect no `set` and no refused start. Report every `confirm` and `few_starts` tick with its signal and value.
      Record the scheduling delay and the wait for a slot in every suite, since no earlier run measured either this
      way.
    - _Requirements: 1.5, 4.11, 4.15, 5.1_
    - DONE — 45 runs of the 15 suites, with the v1.32.0 corpus and an in-memory engine. No start was refused and no
      tick was a `confirm` or a `few_starts`. Each suite failed the same tests as with the limit in mode `shadow`. The
      wait for a slot was at most 0.1 ms. The scheduling delay was at most 45.1 ms outside ScheduleV1. There it
      reached 8.4 s in each run, and in two of them the metrics endpoint gave no answer for 5 s. The cause was the
      search for a schedule's next times (`compute_next_times`), and no start: for a calendar that fires a year from
      now, each `DescribeSchedule` walked a year second by second on a worker thread.
  - [x] 13.2 An in-memory engine out of CPU
    - On a test machine, pin an in-memory engine to a few cores, in mode `shadow`. Step the start rate from half
      of what it can finish to twice that. Record the scheduling delay, the wait for a slot, the decisions and the
      workflow latency each second. No AWS cost.
    - It needs the probe of task 16. See whether any target for the scheduling delay would tell the rates the engine
      can finish from those above them, and whether the wait for a slot does.
    - In modes `on` and `shadow`, offer 150% and 300% for 90 seconds and then 50%. Record how fast the limit falls and
      what finishes meanwhile.
    - _Requirements: 3.1, 3.14, 3.16, 3.18, 3.20, 4.3, 5.3_
    - DONE — on one core and on two, 300% on two alone (*What the in-memory run found*). No target for the scheduling
      delay tells the rates apart. The wait for a slot does from 200% on, and not at 150%. No limit is set at 150%.
      With the optimised build on two cores at 300%, it neither helps nor harms. A debug build offered far more than it
      finishes finished fewer workflows with the limit than without it, in three pairs of runs.
  - [x] 13.3 One overload on DSQL, with 50 connections, in modes `on` and `shadow`
    - It follows 13.1, 13.2 and task 22. It needs the owner's yes, with an estimate made that day, because it costs
      money. The load runs on a second host.
    - It measures the build in which this rule stands together with the repaired in-memory store, the one connection
      pool, and the faster handing out of waiting tasks, as a release has them.
    - Each part has a new process and a fresh cluster of its own, so both begin alike. Both clusters are made at the
      start, side by side. Delete the first as soon as its numbers are read, and confirm by a listing that both are
      gone.
    - Before each part, 100 workflows in ten seconds must all finish. They are not measured. If they don't, end the run.
    - The connection quota given to the engine holds it to 50 connections. In mode `on` the load is 100 workflows a
      second for 1 minute, which it should finish, then 250 for 4 minutes and 50 for 1.
    - If at least 95% finish at 250 and no limit is set, the same process gets 100 for 1 minute, 500 for 3 and 50 for 1,
      once. If at least 95% finish at 500 too and no limit is set, the run ends there and says that it has shown nothing
      about the limit.
    - The second part runs in mode `shadow`, with the load at which the first part set a limit, its first minute at 100
      included. Leave it out if no limit was set, or if the first part already changes the rule.
    - Record each second, and keep the file: every signal and target, the waits of each class, the limit, the
      overloaded state, the decision, starts admitted and refused, workflows finished, and their latency.
    - From the first step, compare the wait for a slot with half its minimum.
    - From the overload, name the signal that crosses first and how many seconds after the rate rose, and say how fast
      and how far the limit falls. Expect no poll or completion to be refused. Report how many of the admitted
      workflows finish; that has no result of its own.
    - Count a workflow as finished if its client had the result within 30 seconds. Say first how many finished of those
      begun at 100 a second, then compare the last minute of the overload in the two modes. Decision 7 of the design
      names the results that change the rule.
    - _Requirements: 2.1, 3.9, 3.11, 3.13, 3.15, 4.2, 4.3, 4.6, 6.1, 7.8_
    - DONE — none of the results that change the rule (*What the DSQL run found*). At 100 a second all 6,000 workflows
      finished in both modes, and the wait for a slot was under 0.1 ms. At 250 that wait passed its target after 5
      seconds, the first limit, 231, came after 9, and its lowest was 100. Of the workflows begun in the last minute at
      250, 10,874 of 15,000 finished with the limit and 3,329 without it. Only starts were refused. 97 to 99% of what was
      admitted in a minute finished. 250 a second set a limit, so 500 was not offered. It is one run of each mode, on one
      engine, with one kind of workflow.

- [x] 14. Deferral sweep
  - Search code comments for `load-driven-admission`, this plan's task numbers, `StartLimit`,
    `StartRefusedForLoad`, `LongPollGate`, `cap_poll_admission`, `start_admission`, and phrases such as
    "lands with", "deferred to", "until", "once … lands", "later change" and `TODO`.
  - Rewrite stale comments to the delivered behaviour, or remove their deferrals. Keep any remaining deferral
    accurate and name the work it awaits.
  - _Requirements: 1.1, 5.1, 6.1_
  - DONE — no stale deferral was found in code comments.

- [x] 15. Checkpoint: second PR ready
  - If tasks 13 and 14 changed code, re-run the §10.4 bar. Tick tasks 4–15 with DONE records in this PR.
  - DONE — tasks 4–12 and 14 are ticked with their records. The validation runs of task 13 use the third PR's
    build.

- [x] 16. The probe waits behind the whole queue, and counts all the time it was late
  - [x] 16.1 Example test: the probe has its turn last
    - In `tick_tests.rs`, a multi-thread runtime with one worker. A task on it spawns 200 tasks that each work for
      1 ms, and then takes one turn of the probe. All 200 have run before the probe has its turn, and it reads at
      least 200 ms.
    - It fails on today's probe, which has its turn after 60 of them and reads 60 ms.
    - _Requirements: 3.1, 3.18_
    - DONE — `the_probe_has_its_turn_behind_everything_that_is_ready`. With the old probe it reads 60 ms.
  - [x] 16.2 Property test: Property 19 — the scheduling delay never falls silent
    - In `crates/tokeira-runtime/src/admission/`, on the function that turns one turn's lateness into samples.
      Generate turns that are 0 to 10 s late, many of them by more than 50 ms, and ticks 1 to 3 s apart.
      It fails on today's one sample a turn.
    - Tag: `// Feature: load-driven-admission, Property 19: The scheduling delay never falls silent`
    - _Requirements: 3.8, 3.13, 3.14_
    - DONE — `the_scheduling_delay_never_falls_silent`, 256 cases.
  - [x] 16.3 Implement it
    - In `tick.rs`, `probe_once` wakes itself and returns pending, once, in place of `tokio::task::yield_now()`. Say in
      its comment why: Tokio puts a task woken while it runs at the back of the queue, and `yield_now` does not.
    - The probe is due 5 ms after its last turn ended, measures from then, and records one sample for each 5 ms it was
      late, or one of zero if it was on time. It keeps when it is due where the tick can read it, so that a probe still
      waiting counts.
    - Example test on Tokio's paused clock: a turn 22 ms late leaves 22, 17, 12, 7 and 2 ms.
    - Correct the module comment. It says that a yielded task goes to the back of its worker's queue, which is not so,
      and that the probe takes 200 samples a tick. Correct the one that says a late probe must not catch up.
    - This comes before task 13.2, which would otherwise measure a signal that stays low when it matters.
    - _Requirements: 3.1, 3.13, 3.14, 3.16, 3.18_
    - DONE — `SchedulingDelay` holds what ended and when the probe under way is due. The example is
      `a_late_turn_counts_for_all_the_time_it_was_late`.

- [x] 17. Work in progress counts, and every commit is timed
  - [x] 17.1 Property test: Property 21 — work that never ends is seen
    - Beside Property 6, through the tick loop's own reduction, for each latency signal in turn. Add the example of
      one commit that never ends on a node that takes 20 starts a second: the signal has no value.
    - Tag: `// Feature: load-driven-admission, Property 21: Work that never ends is seen`
    - _Requirements: 3.8, 3.9, 3.13_
    - DONE — `work_that_never_ends_is_seen` in `stream_tests.rs`, and the example
      `one_commit_that_never_ends_says_nothing_about_a_quiet_node`.
  - [x] 17.2 Property test: Property 17 — exactly the commits' and the reads' waits count
    - In `tokeira-storage`, beside the class admission tests, with Tokio's paused time and a fixed number of held
      connections. Generate operations of the five classes that are granted at once, granted later, dropped while
      they wait, or left waiting.
    - Tag: `// Feature: load-driven-admission, Property 17: Exactly the commits' and the reads' waits count`
    - _Requirements: 3.11, 3.12, 3.13, 7.11_
    - DONE — `exactly_the_commits_and_the_reads_waits_count` in `dsql/connection/wait_tests.rs`, on a paused clock and
      with no database.
  - [x] 17.3 Implement `WorkTimes` and the waits
    - `WorkTimes` in `tokeira-observability`. `StorageSignals` holds one for commits and one for waits.
    - In `ClassAdmission::acquire`, a queued `commit` or `read` begins a timer, which ends at the grant, at an error
      or where the waiting future is dropped. One that is granted at once records its near-zero wait. The class
      histogram takes the same waits for all five classes. Take these times from Tokio's clock: the code reads the
      system's, which paused-time tests can't move.
    - Add an example test: waits of 5 s in classes `projection` and `maintenance`, while commits and reads are
      served at once, leave the p99 of `permit_wait` under 1 ms.
    - _Requirements: 3.1, 3.11, 3.12, 3.13, 7.11_
    - DONE — as listed. The example is `long_waits_of_the_nodes_own_work_leave_the_signal_alone`.
  - [x] 17.4 Time every commit once
    - `do_commit_guarded`, `do_commit_transition_pair`, `do_commit_successor_fallback`, `do_publish_preparation`,
      `persist_new_execution` and `persist_dirty` each begin one timer and count one outcome. Correct the comment on
      `record_commit_signal` that says every DSQL commit passes through `commit_transition`.
    - Example tests with the live-database tests: each of the six leaves one sample, a bundle commit leaves one and
      not two, a serialization conflict is no failure, and a commit held open counts with its time so far.
    - _Requirements: 3.13, 3.17_
    - DONE — `measure_commit` wraps each of the six. Its tests, in `commit_signal_tests.rs`, use a pool that gives no
      connection, so they need no database: each of the six leaves one sample and counts while it waits, and one that
      is given up leaves its time and no outcome. What counts as a failure is
      `commit_signals_count_failures_only_for_the_error_outcome`, and it covers the serialization conflict. No test
      drives the six to their end against a live database.

- [x] 18. Targets that an engine which keeps up never reaches
  - [x] 18.1 Property test: Property 13 — an engine that keeps up never refuses a start
    - In `crates/tokeira-runtime/src/admission/`, generate work with beginnings and ends, not readings. Up to 1 in 100
      of each signal's samples is slow, without a bound, and any number of starts arrive. Include long quiet spells
      first, so that the baselines are as low as they can be, and quiet nodes with one commit that never ends.
    - Tag: `// Feature: load-driven-admission, Property 13: An engine that keeps up never refuses a start`
    - _Requirements: 3.4, 3.6, 3.8, 3.10, 3.13, 4.1, 4.12_
    - DONE — `an_engine_that_keeps_up_never_refuses_a_start` in `stream_tests.rs`.
  - [x] 18.2 Property test: Property 6 — readings follow the signal rules
    - Change the reference: no resolution; the work in progress joins the window; fewer than 100 samples give the
      second-longest time in progress; the target is held between minimum and ceiling and taken to its bucket's end; a
      value above its target means that the true one is above it too. Add the two examples of equality: a p99 in the
      target's own bucket is not above it, and one in the next bucket is.
    - _Requirements: 3.4, 3.5, 3.6, 3.7, 3.8, 3.9, 3.10, 3.13_
    - DONE — `readings_follow_the_signal_rules`, and the two examples of equality.
  - [x] 18.3 Example test: the recorded readings
    - Keep the readings of the requirements' *What the signals read* as a table in the test. Each one from an engine
      that kept up with 10 starts a second or more is at most half its signal's minimum.
    - Read the healthy series at 100 starts a second from
      `crates/tokeira-runtime/tests/fixtures/start-admission-healthy-50-connections.csv`, which is there already. Tick
      by tick, it never sets a limit and never counts as overloaded.
    - In each run at 1,000 starts a second, at least one signal is above its highest target. With 9,000 connections
      both the commit time and the wait for a connection are. With 50 only the wait is: a commit took at most 122.9 ms.
    - _Requirements: 3.6, 3.9_
    - DONE — `the_constants_stand_clear_of_what_was_recorded` and `the_recorded_healthy_engine_refuses_nothing`. The
      wait for a slot has its own test (task 22.4).
  - [x] 18.4 Implement the targets
    - `LatencyHistogram::bucket_end` in `tokeira-observability`. In `signals.rs`, `LatencySpec` loses
      `resolution` and gains `minimum`. Set the constants from the design's *Signals* table, each with its reason
      and the measurement behind it as its comment. The wait for a slot gets its two in task 22.
    - _Requirements: 3.3, 3.5, 3.6, 3.8, 3.10_
    - DONE — as listed.

- [x] 19. When a limit is set
  - [x] 19.1 Property tests: Properties 2 and 3 — the rule and its bounds
    - Give the reference model the `confirm` and `few_starts` rows, the rates by the time that really passed, the
      busiest rate and the lowest limit of 10. Check from the outputs alone that a set follows five overloaded ticks in
      a row and at least 10 admitted starts for each second of the window, that it is 0.9 times the busiest rate or 10,
      and that no cut raises the limit. Generate runs of 1 to 8 overloaded ticks, ticks from a moment to 5 s apart, and
      admitted rates on both sides of 10. Add the examples of criteria 4.2 and 4.3.
    - _Requirements: 3.9, 4.2, 4.3, 4.4, 4.5, 4.6, 4.7, 4.8, 4.9, 4.11, 4.12, 4.15_
    - DONE — `the_rule_matches_its_reference_model`, `the_rules_safety_bounds_hold`, and an example each for the
      busiest tick, the time that passed, four ticks and few starts.
  - [x] 19.2 Property test: Property 22 — late ticks don't stop the cut
    - Drive the bucket and the rule together from an open limit, with starts at one even rate from the first tick on,
      and check each due tick at which the limit was above 30. It fails on today's `admitted_rate`, which divides by a
      fixed 3 s.
    - Tag: `// Feature: load-driven-admission, Property 22: Late ticks don't stop the cut`
    - _Requirements: 4.2, 4.3_
    - DONE — `late_ticks_dont_stop_the_cut`.
  - [x] 19.3 Property test: Property 18 — one short stall refuses no start
    - From work with beginnings and ends, as in 18.1. Place the stalls anywhere between two ticks, for every signal and
      several at once.
    - Tag: `// Feature: load-driven-admission, Property 18: One short stall refuses no start`
    - _Requirements: 3.13, 4.2, 4.15, 9.1_
    - DONE — `one_short_stall_refuses_no_start` in `stream_tests.rs`.
  - [x] 19.4 Property test: Property 14 — ten starts a second are never refused
    - Generate any readings, and start times with no more than 10 in any one second. Assert that every start is
      admitted, whether or not a limit is set.
    - Tag: `// Feature: load-driven-admission, Property 14: Ten starts a second are never refused`
    - _Requirements: 4.9, 4.10, 4.11_
    - DONE — `ten_starts_a_second_are_never_refused`.
  - [x] 19.5 Property test: Property 4 — the bucket admits at the limit, with a bounded burst
    - Change the bound to `L × T + max(10, 0.1 × L)`, and the tag to the property's name.
    - _Requirements: 2.4, 4.10_
    - DONE — both tests of Property 4 have the new bound.
  - [x] 19.6 Implement the rule
    - One constant of 10 starts a second serves the threshold, the lowest limit and the burst. The window keeps each
      tick's length beside its admitted starts, and `admitted_rate` divides by the lengths. The first limit takes the
      busiest rate. Add `Decision::Confirm` and `Decision::FewStarts`, labels `confirm` and `few_starts`.
    - _Requirements: 4.2, 4.3, 4.9, 4.10, 4.11, 4.12, 4.15, 7.4_
    - DONE — `ALWAYS_ADMITTED` is the one constant.

- [x] 20. The overloaded state, and what an operator sees
  - [x] 20.1 Property test: Property 15 — the overloaded state follows the ticks
    - Tag: `// Feature: load-driven-admission, Property 15: The overloaded state follows the ticks`
    - _Requirements: 9.1, 9.2, 9.3, 9.5_
    - DONE — `the_overloaded_state_follows_the_ticks`.
  - [x] 20.2 Property test: Property 12 — every decision is reported
    - Add the overloaded gauge, the `confirm` and `few_starts` counts, and the log lines at the start and end of an
      overload without a limit. At most one line a tick.
    - _Requirements: 7.1, 7.2, 7.3, 7.4, 7.5, 7.7, 7.8, 7.9, 7.10_
    - DONE — `every_decision_is_reported`.
  - [x] 20.3 Example tests: mode `off`, and a tick loop that ends
    - Extend `failing_open_opens_a_set_limit` and `dropping_the_tick_loop_opens_a_set_limit`: the engine is overloaded
      before, and is not after, with and without a limit set.
    - An engine in mode `off` hands its background work no start limit, and the work reads it as not overloaded.
    - _Requirements: 9.6, 9.7_
    - DONE — `failing_open_opens_the_limit_and_ends_the_overload` and
      `dropping_the_tick_loop_opens_the_limit_and_ends_the_overload`. An engine in mode `off` has no `StartLimit` to
      hand on.
  - [x] 20.4 Implement the state
    - `StartLimit::is_overloaded`, one atomic load. The rule keeps `overloaded`, `overloaded_ticks` and
      `healthy_ticks`. The guard lowers the flag when it opens the limit.
    - Register `tokeira_runtime_admission_engine_overloaded`.
    - Batch work that shares one pace while the node is overloaded reads this state. Where it reads that the limit
      is not open, change that one call, and the sentences in its spec that say "while the start limit is set".
    - _Requirements: 7.4, 7.7, 7.8, 7.9, 7.10, 9.1, 9.2, 9.3, 9.4, 9.5, 9.6, 9.7_
    - DONE — as listed. The gauge's name has the word `engine` because the metric manifest asks for four words after
      `tokeira_`. The batches of a node read the state (`NodePace` in `tokeira-edge`), and share one pace while it
      says overloaded, with or without a limit: `batches_that_overload_a_node_without_starts_share_one_pace`.

- [x] 21. One place a call
  - [x] 21.1 Property test: Property 16 — a call takes one place
    - Beside the lifecycle tests, with a store that makes a call lose a chosen number of races or fail a chosen
      number of commits, and a limit with one place left. In `tokeira-edge`, the same for a create whose fence is
      lost. The code already does this; the test keeps it.
    - Tag: `// Feature: load-driven-admission, Property 16: A call takes one place`
    - _Requirements: 4.13, 4.14_
    - DONE — `a_call_takes_one_place` in the runtime and `a_create_takes_one_place_however_often_its_fence_is_lost` in
      the edge.

- [x] 22. The wait for an activation slot
  - [x] 22.1 Property test: Property 20 — a run's own queue is not a wait for a slot
    - In `crates/tokeira-runtime/src/lane/run_queues.rs`, extend the model with a number of slots and a time.
    - Tag: `// Feature: load-driven-admission, Property 20: A run's own queue is not a wait for a slot`
    - _Requirements: 3.15, 3.16_
    - DONE — `a_runs_own_queue_is_not_a_wait_for_a_slot`, and the example of 500 commands for one run.
  - [x] 22.2 Example test: an engine with every slot taken
    - In `crates/tokeira-engine/src/start_admission_tests.rs`, an engine on the in-memory store, with a store hook that
      holds every commit and Tokio's paused time. Start two more runs than the engine has slots. `activation_wait`
      reads above its highest target, and the engine becomes overloaded.
    - It fails on an engine that measures the wait and never hands it to the tick loop.
    - _Requirements: 3.13, 3.15, 3.16, 9.1_
    - DONE — `an_engine_with_every_slot_taken_is_overloaded`. `InMemoryStore::stall_commits` is the hook.
  - [x] 22.3 Record it
    - `RunQueues` keeps when each ready run became ready, from a time its callers pass, and `pop_ready` answers it.
      The dispatcher records it into the node's `ActivationWaits`. Each tick adds the waits of the runs still in the
      ready orders. `admission::spawn` takes the `ActivationWaits` with every store.
    - Take these times from Tokio's clock. `lane.rs` reads the system's, which paused-time tests can't move: every wait
      in task 22.4 would read about zero.
    - `activation_wait` joins the signals and is reported like the others. Add it to the generators of Properties 13,
      18 and 21.
    - _Requirements: 3.1, 3.13, 3.15, 3.16, 7.1, 7.2_
    - DONE — as listed.
  - [x] 22.4 The offline tests that set its minimum and ceiling
    - `activation_wait_separates_load_the_node_can_finish_from_overload`, in
      `crates/tokeira-runtime/tests/activation_wait_load.rs`, as the design describes it: one test for each of its 36
      combinations, so that each has its own process and its own time limit. The in-memory store has no delay of its
      own, so the test wraps it in one that adds it to each commit.
    - On the first run, print the readings of every load and choose the two numbers by the design's rule. Write them,
      with the readings behind them, into `LatencySpec`'s comments and the design's tables. Then the tests check them.
    - Report how long the largest case takes. Nextest ends a test after 180 s.
    - _Requirements: 3.6, 3.15, 3.16_
    - DONE — 500 ms and 1 s, from the readings in the design. The slowest of the 36 cases took 8.6 s in a debug build
      on an x86-64 machine with 8 cores.
  - [x] 22.5 If no two numbers meet the rule, stop and ask the owner
    - Nothing of this PR lands. Report the readings. Without this signal, the PR would be worse than the rule in the
      code in one measured overload: with 50 connections at 250 starts a second no workflow finished, the rule in the
      code refuses there, and this one would not.
    - If the owner decides to land the rest without the signal, change the spec first. In the requirements: criteria
      3.1, 3.15 and 3.16. In the design: *The wait for an activation slot*, *Availability*, *Known Limits*, Property 20,
      and decisions 2 and 7. Here: the overview and tasks 13.1, 13.2, 13.3 and 23.2. The run of 13.3 then has to wait
      for the signal, so say when it follows, before the release or after it.
    - _Requirements: 3.6, 3.15_
    - DONE — not needed: two numbers meet the rule.

- [ ] 23. Test engines and documents
  - [ ] 23.1 Every test engine in the default mode
    - Remove `crates/tokeira-engine/tests/support/limits_engine.rs`. Its five users (`payload_admission_limits`,
      `run_growth_limits`, `signal_update_limits`, `workflow_task_command_limits` and `continue_as_new_advice`)
      start their engine with `Engine::start()`. They send payloads of a megabyte or more, so they are the test
      that a debug build's slow moments refuse nothing.
    - _Requirements: 4.11, 4.15, 5.1_
  - [x] 23.2 Architecture documents
    - In [055-admission-control](../../../docs/architecture/055-admission-control.md), *Start admission*: the
      minimums, the wait for a slot, work in progress, the five ticks, the ten starts a second, which waits count, the
      overloaded state, the new gauge and the `confirm` and `few_starts` labels. Add what an operator reads when
      `overloaded` is 1, from the design's *What an operator reads*. In
      [065-runtime-auto-tune](../../../docs/architecture/065-runtime-auto-tune.md), the new gauge and signal.
    - In dsql-healthy-connections, say that `permit_wait` takes the waits of `commit` and `read` alone, those given up
      and those still going on included. In its [design](../dsql-healthy-connections/design.md): *Owning
      relationships*, the paragraph on the permit wait in *Class admission*, and the decision on how the classes take
      turns, which says that longer visibility waits can make the start limit refuse starts. In its
      [requirements](../dsql-healthy-connections/requirements.md): the note *The start limit*, which says the same.
    - _Requirements: 3.12, 3.13, 7.8, 9.4_
    - DONE — as listed.

- [ ] 24. Checkpoint: third PR green
  - Run the §10.4 bar. Add a hand-written `changed` changie fragment: new workflow starts are refused only under an
    overload that lasts, and never below ten a second.

- [x] 25. Deferral sweep
  - Search code comments for `load-driven-admission`, this plan's task numbers, `StartLimit`, `LatencySpec`,
    `resolution`, `is_overloaded`, `permit_wait`, `limits_engine`, and phrases such as "lands with", "deferred to",
    "until", "once … lands", "later change" and `TODO`.
  - Rewrite stale comments to the delivered behaviour, or remove their deferrals. Keep any remaining deferral
    accurate and name the work it awaits.
  - _Requirements: 3.13, 4.11, 9.4_
  - DONE — none is left.

- [x] 26. The scheduling delay is reported and decides nothing
  - [x] 26.1 Tests first
    - Property 23, through the tick loop's own reduction: the same stream of work and starts, once with a probe that is
      always on time and once with one that is late by anything at all, makes the same decisions.
    - Tag: `// Feature: load-driven-admission, Property 23: The scheduling delay decides nothing`
    - Example tests on Tokio's paused clock, with every run given its slot at once and a probe that is 195 ms late in
      every 200 ms: a limit of 90 that is refusing starts does not fall, no overload begins, and an overload and its
      limit end after a healthy minute.
    - In Properties 13 and 18, let the probe be late by anything. Property 21 keeps the three kinds of work that are
      load signals.
    - They fail while the scheduling delay has a target.
    - _Requirements: 3.19, 3.20_
    - DONE — `the_scheduling_delay_decides_nothing` in `stream_tests.rs`, and the three `a_late_probe_alone_…` tests
      in `tick_tests.rs`. With a target of 53.2 ms the limit in them falls from 90 to 31 in 60 seconds.
  - [x] 26.2 Implement it
    - `SignalReading::target` becomes an `Option`, and the scheduling delay's is `None`. Its value keeps the window, and
      its baseline, minimum and ceiling go. The target gauge has no `scheduling_delay` series. Say in the comment why
      the delay is measured at all, and why no target would do.
    - The two architecture documents of task 23.2 say what it is for and what it doesn't do.
    - _Requirements: 3.1, 3.19, 3.20, 7.1, 7.2_
    - DONE — as listed.
  - [x] 26.3 Measure again
    - Task 13.2 and the slot-wait test, with this change in the build.
    - _Requirements: 3.20, 4.3_
    - DONE — the design's numbers for an in-memory engine out of CPU are from this build. Those for the slot-wait test
      are the highest and the lowest of two runs, one of them with this build.

## Task Dependency Graph

```json
{
  "1": [],
  "2": ["1"],
  "3": ["1", "2"],
  "4": ["3"],
  "5": ["3"],
  "6": ["4", "5"],
  "7": ["4", "5", "6"],
  "8": ["7"],
  "9": ["7"],
  "10": ["8", "9"],
  "11": ["10"],
  "12": ["11"],
  "14": ["12"],
  "15": ["14"],
  "16": ["15"],
  "17": ["15"],
  "18": ["16", "17"],
  "19": ["18"],
  "20": ["19"],
  "21": ["15"],
  "22": ["17", "18", "20"],
  "23": ["18", "19", "20", "22"],
  "26": ["16", "18", "22"],
  "24": ["16", "17", "18", "19", "20", "21", "22", "23", "26"],
  "13": ["24"],
  "25": ["13", "24"]
}
```

## Notes

- **Three PRs.** The first stands alone and changes only polls. The second carries start admission. The third
  changes when the limit is set, and touches no answer on the wire.
- **Order with the single connection pool.** The pool lands first, then the third PR, both before the release. The
  other order is safe too, but worse. Until the pool lands, a wait can also mean that a reserve held back an idle
  connection, so a limit could be set beside connections nobody uses. The lookup of a start's search attributes
  would still wait as `projection`, where no signal counts it. And the pool rewrites `ClassAdmission::acquire`, so
  recording the waits before it means writing that part twice.
- **What the runs may change.** Tasks 13.1, 13.2 and 22.4 set or move the minimum and the ceiling of the wait for a
  slot, by the rule in the design's *How a minimum is chosen*. Task 13.3 may do the same for the others. The window,
  the five ticks, the cut, the cooldown, the raise, the reopen, the ten starts a second and the burst are fixed by the
  requirements, and a run that argues against one of them goes back to the spec, not into code.
- **Standalone Nexus operations.** Tokeira does not serve `StartNexusOperationExecution` yet. The change that
  serves it adds the check from its CHASM create initializer, with call label
  `start_nexus_operation_execution`, as the design says. No task here builds it.
- **Boundaries.** `tokeira-kernel` and `tokeira-chasm` are not touched, and no dependency is added. Build
  with `--locked`.
