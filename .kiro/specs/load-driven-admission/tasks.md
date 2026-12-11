# Implementation Plan: Admission That Follows Load

## Overview

The plan lands in two code PRs. Each group is test-first: it starts with the test that pins its behaviour.

- **First PR (tasks 1–3): task polls lose their count.** The poll gate holds a place only under the
  emergency cap, refuses at once over it, and no poll waits for admission. This removes the failure the
  measured run showed, on its own, and changes nothing about starts.
- **Second PR (tasks 4–15): start admission.** The measurements, the start limit, the checks at the new-run
  points, the refusal, the configuration, the wiring and the metrics. The validation runs (task 13) use this
  PR's build and finish before it merges. That way `main` never carries mode `on` with constants nobody has
  measured.

Property tests use `proptest`. Properties of pure logic run 256 cases. Properties that drive a runtime or an
engine run 64, each on a fresh Tokio runtime. No test sleeps or reads a clock: `StartLimit` takes the time as
an argument, and the tick-loop tests use Tokio's paused time.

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

- [ ] 13. Validation runs on the second PR's build
  - [ ] 13.1 Shadow run
    - On the 16-core load rig, run mode `shadow` and step the start rate from 2,000 to 14,000 a second.
      Record each signal's value and target per step, and where the first would-be cut falls.
    - Set the ceilings, the resolutions and the probe interval in code from the run. Record the numbers in
      this task's DONE record.
    - _Requirements: 3.3, 3.6, 3.10, 5.3_
  - [ ] 13.2 Mode `on` at 13,000 and 14,000 a second
    - Record median and p99 workflow latency against the 12,000-a-second values, refused starts by call, and
      that no task poll was refused.
    - _Requirements: 2.1, 4.2, 4.6, 6.1_
  - [ ] 13.3 The functional conformance corpus with the default mode
    - Run it per the harness runbook. Report every decision other than `open` from the decision counter and
      the log line, and every refused start.
    - _Requirements: 1.5, 5.1_

- [x] 14. Deferral sweep
  - Search code comments for `load-driven-admission`, this plan's task numbers, `StartLimit`,
    `StartRefusedForLoad`, `LongPollGate`, `cap_poll_admission`, `start_admission`, and phrases such as
    "lands with", "deferred to", "until", "once … lands", "later change" and `TODO`.
  - Rewrite stale comments to the delivered behaviour, or remove their deferrals. Keep any remaining deferral
    accurate and name the work it awaits.
  - List gaps this spec does not close in `## Notes` for a decision.
  - _Requirements: 1.1, 5.1, 6.1_
  - DONE — no stale deferral was found in code comments; the gaps are listed under *Notes*.

- [x] 15. Checkpoint: second PR ready
  - If tasks 13 and 14 changed code, re-run the §10.4 bar. Tick tasks 4–15 with DONE records in this PR.
  - DONE — tasks 4–12 and 14 are ticked with their records. Task 13 has not run; it needs the 16-core load
    rig, and this PR stays a draft until it has.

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
  "13": ["11"],
  "14": ["12", "13"],
  "15": ["14"]
}
```

## Notes

- **Two PRs.** The first PR stands alone and changes only polls: starts are still never refused, as today.
  The second PR carries every requirement on starts. Its validation runs come before it merges, because the
  default mode is `on`.
- **What the runs may change.** Task 13.1 may move the ceilings, the resolutions and the probe interval.
  They are design constants. The window, the cut, the cooldown, the raise, the reopen, the floor and the
  burst are fixed by the requirements, and a run that argues against one of them goes back to the spec, not
  into code.
- **Standalone Nexus operations.** Tokeira does not serve `StartNexusOperationExecution` yet. The change that
  serves it adds the check from its CHASM create initializer, with call label
  `start_nexus_operation_execution`, as the design says. No task here builds it.
- **Boundaries.** `tokeira-kernel` and `tokeira-chasm` are not touched, and no dependency is added. Build
  with `--locked`.
- **Gaps for a decision.**
  - The design's metric table still names `tokeira_admission_*`; the runtime exports
    `tokeira_runtime_admission_*`, as its metric-name check requires. The table should follow.
  - The design says a signal's value gauge is not set while the signal has no measurement; it is set to NaN,
    so a dashboard shows a gap. The design should say so.
  - Mode `on` is the default for every engine, test engines included, and `Engine::start()` runs it. An
    in-memory engine's scheduling-delay target is 2 ms at its idle baseline, twice the 1 ms resolution.
    Encoding or decoding a payload of megabytes holds a runtime worker for longer than that in a debug
    build. The engine then sets a limit near a test's own few starts a second and refuses its next
    raw-gRPC start, which no SDK is there to retry. `payload_admission_limits` hit this in a workspace bar
    and in CI. The five engine test files that push payloads of a megabyte or more
    (`payload_admission_limits`, `run_growth_limits`, `signal_update_limits`,
    `workflow_task_command_limits` and `continue_as_new_advice`) now start their engine with admission
    `off`, through `tests/support/limits_engine.rs`: they check payload, history and command limits, not
    admission. Every other engine built from the default configuration still runs mode `on`, as does an
    embedder's engine in its own CI. Whether that default holds on a busy test host is for the shadow run's
    resolution and a decision.
