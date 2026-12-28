# Implementation Plan: A Healthy Number of DSQL Connections

## Overview

The plan lands in three code PRs. Each group is test-first: it starts with the tests that pin its behaviour.

- **First PR (tasks 1–9): one ledger.**
  - It measures what the design assumes, adds the Service Quotas client and builds the ledger: its pure
    policy, its two stores, the quota reader and `Ledger` itself.
  - Both of today's reservoirs then book every new connection from the ledger, in place of the rate limiter
    and the embedded coordinator.
  - Nodes still hold today's targets. But a refusal now pauses the whole fleet, one probe ends the pause, the
    rate and the ceiling are learned, and no node paces itself.
- **Second PR (tasks 10–21): a healthy share.**
  - It adds the process limits, one reservoir, demand, class admission and the director's changes.
  - It retires the settings and the directive, and updates the documentation and the sibling specs' texts.
    The documentation states what the operator provides: the ledger's table, the permissions and the
    open-file limit.
  - Its validation runs (task 19) use this PR's build and finish before it merges.
- **Third PR (task 22): one pool.** It removes the class reserves. Every class takes any free connection,
  and the classes take turns only when every connection is in use. The turns, the count of connections held,
  the deadlines that keep leases, the alert and the documentation land together, because each states or relies
  on the others.

Property tests use `proptest`:

- Properties of pure logic run 256 cases: the ledger's policy, the process limits' arithmetic and the
  configuration.
- Properties that drive a reservoir, class admission or membership run 64 cases, each on a fresh Tokio
  runtime with paused time.
- Fleet simulations run 64 cases at ten nodes and 16 at a hundred.

No test sleeps or reads a clock. The policy takes the time as an argument. `Ledger` and the reservoir take
the engine's `WallClock` and run on Tokio's paused time.

## Tasks

- [ ] 1. Measurements on a throwaway cluster
  - [ ] 1.1 Live probes for the requirements' open questions
    - In `crates/tokeira-storage/tests/dsql_connection_limits_live.rs`, under feature `dsql-integration`,
      add one short test for each question. Each runs against an ephemeral cluster and a scratch DynamoDB
      table, never in the default suite:
      - whether a connect refused with `53400` costs a token from the cluster's rate, and whether one
        refused with `53300` does;
      - how large a burst DSQL accepts on a cluster that has been idle;
      - how soon a client sees a connection that DSQL closes, idle and at 60 minutes;
      - whether a protocol `Sync` costs compute: 100 and then 1,000 idle connections, each pinged once a
        second, against an idle phase;
      - how long a conditional DynamoDB update takes in the cluster's Region, and at what write rate one
        item throttles;
      - the engine's memory per open connection, with sqlx's statement cache at 100 and at a size that holds
        every statement.
    - Record each result in this task's DONE record.
    - Some of the design rests on these answers: the pause and the stepped burst assume a refused connect
      costs a token, the stepped burst tops out at 1,000, `IDLE_CHECK_INTERVAL` assumes a `Sync` may cost
      compute (Decision 1), and the statement cache stays at 100 (Decision 7). If a result says otherwise,
      amend the spec before task 3 starts.
    - _Requirements: 2.10, 4.3, 5.9, 7.1, 10.1_
    - MEASURED SO FAR — The probes in `tests/dsql_connection_limits_live.rs` ran on two throwaway clusters and
      a scratch DynamoDB table, all deleted afterwards. An idle cluster accepted 1,500 connects in 1.2 s with
      none refused, more than the published burst of 1,000. Right after, it refused almost everything for
      several seconds: 25 of 1,000 connected after 5 s quiet. Its enforcement lags and charges the overage
      back, which the pause and the stepped burst assume. Whether a refused connect costs a token is
      inconclusive: after 5 s of refused connects at 300 a second, 479 of 1,000 connected after 5 s quiet, and
      the run cannot separate that from the earlier over-admission. DSQL closed an idle and a pinged
      connection at 60 minutes; the client saw it only on the next use, as an unexpected EOF within about 5
      ms. A `Sync` costs at most about 3×10⁻⁶ DPU (1,000 a second showed 0.05–0.17 DPU a minute); opening a
      connection costs about 0.01 DPU. A conditional DynamoDB update took 17.7 ms at p50 and 25.6 ms at p99
      from outside the cluster's Region, and one item sustained about 1,000 writes a second, throttling the
      rest. Not yet measured: what a `53300` refusal costs (it needs a cluster's whole 10,000 connections),
      and memory per connection (both probes were refused for the rate on a cluster just drained; Decision 7
      waits on a rerun). No result contradicts the design.

- [x] 2. The Service Quotas client
  - Add `aws-sdk-servicequotas` to `tokeira-storage`, under its `dsql` feature, as the design names it. This
    waits on approval of the design's new dependencies.
  - Commit `Cargo.lock` in the same commit. Check `git status` and a `--locked` build before committing.
  - _Requirements: 2.1_
  - DONE — `aws-sdk-servicequotas` under the `dsql` feature, with `Cargo.lock`, in a commit of its own.

- [x] 3. The ledger's rate policy
  - The policy lives in `crates/tokeira-storage/src/dsql/ledger/policy.rs`, and its property tests in
    `ledger/policy_tests.rs`. It reads no clock and does no I/O: the time and the items' state are
    arguments.
  - [x] 3.1 Property test: Property 5 — the learned rate never exceeds its start
    - Generate sequences of `53400` refusals and elapsed times. Assert that:
      - the rate and burst never exceed 90 a second and 900;
      - a refusal raises the level by one, at most once a second, and the rate and burst never fall below
        one a second and 10 connections;
      - the level falls by one only after `LEVEL_RECOVERY` with no `53400`.
    - Tag: `// Feature: dsql-healthy-connections, Property 5: The learned rate never exceeds its start`
    - _Requirements: 2.10, 2.11, 2.12_
    - DONE — In `ledger/policy_tests.rs`, tagged.
  - [x] 3.2 Property test: Property 6 — the fleet stays within the learned rate
    - Generate several nodes that agree on the time, and any interleaving of their admission requests at
      any priority against one rate item. Assert that in every window of length W, the admissions number at
      most `learned rate × W + open burst`.
    - Tag: `// Feature: dsql-healthy-connections, Property 6: The fleet stays within the learned rate`
    - _Requirements: 5.1, 5.4, 5.5_
    - DONE — In `ledger/policy_tests.rs`, tagged. Each node keeps its own place in the lines.
  - [x] 3.3 Property test: Property 7 — lower priorities leave headroom
    - For any rate item, assert that a `Refill` admission leaves at least a tenth of the open burst and a
      `Rotation` admission at least half, and that a `Needed` admission is granted whenever the learned rate
      allows one.
    - Tag: `// Feature: dsql-healthy-connections, Property 7: Lower priorities leave headroom`
    - _Requirements: 8.1, 8.2, 8.3_
    - DONE — In `ledger/policy_tests.rs`, tagged.
  - [x] 3.4 Property test: Property 8 — nodes waiting at one priority take turns
    - Generate two to five nodes asking at one priority, each with at most one booking at a time, and any of
      these: nodes that stop asking, crash or ask again; bookings at another priority; a pause; and the order
      in which the store applies their updates. Assert that:
      - of two nodes that keep asking, neither receives three admissions in a row that had to wait while the
        other waits;
      - no node that has kept asking since it took its place has that place skipped;
      - every node that waits while it keeps asking books in the end.
    - Tag: `// Feature: dsql-healthy-connections, Property 8: Nodes waiting at one priority take turns`
    - _Requirements: 8.4_
    - DONE — In `ledger/policy_tests.rs`, tagged: two to five nodes that stop, crash and come back, with
      bookings at another priority, pauses and any store order. `spec/tla/50_connection_turns.tla` and
      `52_connection_line.tla` check the line's rules, each with a counterexample for every rule dropped.
  - [x] 3.5 Property test: Property 14 — a refusal pauses the fleet, and one probe ends the pause
    - Generate refusals (`53400`, `53300`, and failures before DSQL answers), probe outcomes (connected,
      refused, timed out, failed before DSQL answered, the probing node gone) and elapsed times. Assert that:
      - only a `53400` or `53300` starts a pause, a refusal within a pause that is not the probe's leaves the
        pause as it is, and nothing shortens one;
      - no admission is granted during a pause, and at most one probe is in flight;
      - each pause after a refused probe is twice the last, up to 30 s;
      - a probe that times out or fails before DSQL answers passes to the next node that asks, without
        doubling the pause, and a probe whose node is gone passes after `PROBE_TIMEOUT`;
      - after a probe connects, the bucket is empty at the first step and the arrival time has not fallen.
    - Tag: `// Feature: dsql-healthy-connections, Property 14: A refusal pauses the fleet, and one probe ends the pause`
    - _Requirements: 7.1, 7.2, 7.3, 7.4, 7.5_
    - DONE — In `ledger/policy_tests.rs`, tagged. It also asserts that a probe that connects empties every
      line.
  - [x] 3.6 Property test: Property 15 — after a quiet second, the burst reopens in steps
    - Generate admission histories that include a quiet second, a gap of exactly one second included, or
      that start with no rate item. Assert that:
      - at most `FIRST_STEP` admissions follow at once;
      - each later step opens only after the step before was admitted whole, without a refusal, and has stood
        for `STEP_SETTLE`;
      - a refusal or a quiet second sets the step back to the first.
    - Tag: `// Feature: dsql-healthy-connections, Property 15: After a quiet second, the burst reopens in steps`
    - _Requirements: 7.6_
    - DONE — In `ledger/policy_tests.rs`, tagged.
  - [x] 3.7 Implement the rate policy
    - `Priority`, `Refusal`, the rate item's state as the design's data model lists it, and the rate
      constants.
    - Admission: the generic cell rate algorithm on `tat_us`, at one interval of the learned rate per
      admission. Each priority has its own tolerance and lead. The update carries three more conditions: no
      pause or probe is under way, `level` and `step` are those the node computed with, and the node's place
      is the front of its line or the line is still empty.
    - The line: joining it, booking from its front, the front's deadline from the latest slot a booking can
      leave, the wait behind the front within half of `FRONT_GRACE`, the skip of a lapsed front, and the
      probe's success starting every line afresh.
    - Refusals, the pause and probe, the stepped burst and the learned level.
    - _Requirements: 2.10, 2.11, 2.12, 5.4, 5.5, 7.1, 7.2, 7.3, 7.4, 7.5, 7.6, 8.1, 8.2, 8.3, 8.4_
    - DONE — `ledger/policy.rs` and `ledger/policy/rate.rs`, with `FRONT_GRACE` 1 s and `PLACE_TIME` 5 ms.

- [x] 4. The ledger's count policy
  - [x] 4.1 Property test: Property 3 — the limit in use follows the latest successful read
    - Generate sequences of quota reads, each a cluster's value, an account's value with no cluster value,
      or a failure. Assert that:
      - the limit is 10,000 until a read succeeds;
      - after that, it is the latest successful read, preferring the cluster's value;
      - exactly one warning is logged per run of failures.
    - Tag: `// Feature: dsql-healthy-connections, Property 3: The limit in use follows the latest successful read`
    - _Requirements: 2.1, 2.2, 2.3, 2.4, 2.5_
    - DONE — In `ledger/policy_tests.rs`, tagged.
  - [x] 4.2 Property test: Property 4 — the ceiling stays within nine tenths and moves as refusals say
    - Generate sequences of limits, `53300` refusals with the fleet's held count, and elapsed times. Assert
      that:
      - the ceiling never exceeds nine tenths of the limit in use;
      - a refusal below the ceiling sets the ceiling to the held count;
      - the ceiling rises only after `CEILING_RECOVERY` with no `53300`, by at most one step each time.
    - Tag: `// Feature: dsql-healthy-connections, Property 4: The ceiling stays within nine tenths and moves as refusals say`
    - _Requirements: 2.7, 2.8, 2.9_
    - DONE — In `ledger/policy_tests.rs`, tagged.
  - [x] 4.3 Property test: Property 9 — the fleet stays within the ceiling
    - Generate growths, releases, lapses and ceiling changes. Include processes that stop between allocating
      and recording their allocation. Assert the property's three clauses after every step.
    - Tag: `// Feature: dsql-healthy-connections, Property 9: The fleet stays within the ceiling`
    - _Requirements: 3.5, 5.6, 5.7_
    - DONE — In `ledger/policy_tests.rs`, tagged.
  - [x] 4.4 Property test: Property 10 — every node reaches its fair share
    - Generate fleets in which one node holds less than its fair share. Assert that within three refresh
      intervals after other nodes hold unused connections above their fair share, the refresh decisions
      let the node allocate up to its fair share.
    - Tag: `// Feature: dsql-healthy-connections, Property 10: Every node reaches its fair share`
    - _Requirements: 3.1, 3.3_
    - DONE — In `ledger/policy_tests.rs`, tagged.
  - [x] 4.5 Property test: Property 11 — demand moves only spare connections
    - Generate fleet states: allocations, held, in use, callers waiting, recent peaks, the `short_until_us`
      and `want_until_us` marks and `unallocated`. Assert the property's four clauses for every node's
      decision.
    - Tag: `// Feature: dsql-healthy-connections, Property 11: Demand moves only spare connections`
    - _Requirements: 3.2, 3.4, 3.6, 3.7_
    - DONE — In `ledger/policy_tests.rs`, tagged.
  - [x] 4.6 Property test: Property 12 — a lapsed entry's allocation is released once
    - Generate interleavings of several nodes sweeping the same lapsed entry, each sweep conditional on the
      entry's expiry. Assert that its allocation is added to `unallocated` exactly once.
    - Tag: `// Feature: dsql-healthy-connections, Property 12: A lapsed entry's allocation is released once`
    - _Requirements: 5.6_
    - DONE — In `ledger/policy_tests.rs`, tagged. `spec/tla/51_connection_allocation.tla` checks the same
      through stalls and crashes, and keeps the counterexample of a release that keeps its expiry.
  - [x] 4.7 Property test: Property 13 — out of reach, a node keeps to its share
    - Generate store outages, with and without an earlier read, and the connections opened during them.
      Assert that:
      - a node that has read the fleet admits no more than its fair share of the learned rate and burst,
        within its last allocation;
      - a node that never read it admits none;
      - when the store answers, the rate item is charged one interval for each connection opened.
    - Tag: `// Feature: dsql-healthy-connections, Property 13: Out of reach, a node keeps to its share`
    - _Requirements: 6.1, 6.2, 6.3, 6.4_
    - DONE — In `ledger/policy_tests.rs`, tagged.
  - [x] 4.8 Property test: Property 24 — item writes stay under DynamoDB's per-item limit
    - Generate fleet sizes from 1 to 1,000 nodes and any demand. From the refresh interval, the learned rate
      and four attempts per admission, assert that each item's writes stay under 1,000 a second.
    - Tag: `// Feature: dsql-healthy-connections, Property 24: Item writes stay under DynamoDB's per-item limit`
    - _Requirements: 5.9_
    - DONE — In `ledger/policy_tests.rs`, tagged.
  - [x] 4.9 Implement the count policy
    - The count and shard items' state, `LimitSource`, `LedgerView`, `NodeUse` and the remaining constants.
    - The limit in use and its warning; the ceiling's fall on `53300` and its stepped rise.
    - The fair share, and the refresh table's decisions: allocate, mark short or wanting, release.
    - The refresh interval, the lapse and lapse detection.
    - The out-of-reach limiter, at the node's fair share of the learned rate and burst and within its last
      allocation, and the charge when the store answers again.
    - _Requirements: 2.1, 2.2, 2.3, 2.4, 2.5, 2.7, 2.8, 2.9, 3.1, 3.2, 3.3, 3.4, 3.5, 3.6, 3.7, 5.6, 5.7,
    - DONE — `ledger/policy/count.rs`. A release renews the node's entry with a new expiry.
      5.9, 6.1, 6.2, 6.3, 6.4_

- [x] 5. The ledger's stores
  - [x] 5.1 Store contract tests
    - In `ledger/store_tests.rs`, write one suite of cases. It runs against `InProcessLedgerStore` in the
      default suite, and against `DynamoDbLedgerStore` on a scratch table under `dsql-integration`. The
      cases:
      - a failed condition changes nothing and returns the item as it was;
      - connections are allocated only while `unallocated` covers them;
      - only an existing entry is renewed;
      - a lapse sweep removes the entry and releases its allocation in one transaction, and is refused when
        the expiry has changed;
      - a missing rate item reads as level 0, no pause and a quiet second;
      - a missing count item is created as the ceiling less the entries' allocations;
      - one batch read returns the rate item, the count item and the 64 shard items.
    - _Requirements: 5.2, 5.3, 5.6, 5.7_
    - DONE — `ledger/store_tests.rs`. The in-process run is in the default suite. The DynamoDB run is written
      under `dsql-integration` and has not yet run against a table.
  - [x] 5.2 Implement `LedgerStore`, `DynamoDbLedgerStore` and `InProcessLedgerStore`
    - `DynamoDbLedgerStore` works over the table at `infrastructure.dsql.rate_limiter_table`:
      - the rate item keeps the key `dsql_connect_gcra#{endpoint}` and its `tat_us`, so old and new nodes
        share one arrival time during a rolling upgrade;
      - busy and idle updates stay one conditional update with no read first;
      - a refresh reads every item in one `BatchGetItem`;
      - a lapse sweep is one `TransactWriteItems`, and a `TransactionCanceledException` leaves the lapse to
        the next refresh.
    - `InProcessLedgerStore` applies each operation atomically, with the same conditions and results.
    - _Requirements: 5.2, 5.3, 5.6, 5.7, 5.9_
    - DONE — `ledger/store.rs` and `ledger/item.rs`.

- [x] 6. The quota reader
  - [x] 6.1 Example tests
    - The account is read first. The cluster's ARN is built from the endpoint's first label and Region, with
      the partition and account taken from the account read's quota ARN.
    - A cluster with no value of its own (`NoSuchResourceException`) gives the account's value, with source
      `account`. A failed read keeps the last value.
    - Reads come every `QUOTA_READ_INTERVAL`, within its jitter.
    - A node whose read differs from the count item updates the limit, its source and the ceiling's target,
      conditional on the limit it read there. A raised target is reached through the stepped rise; a lowered
      one takes effect at once.
    - Feed the reader recorded `GetServiceQuota` results through a seam over its two calls, so no mocking
      dependency is added. The live test in task 18 covers the calls themselves.
    - _Requirements: 2.1, 2.2, 2.3, 2.4, 2.5_
    - DONE — Six example tests in `quota.rs`, over a seam on the reader's two calls.
  - [x] 6.2 Implement `QuotaReader` and `ServiceQuotasReader` in `crates/tokeira-storage/src/dsql/quota.rs`
    - The reader signs with the default credentials chain in the cluster's Region. Each read must answer
      within `QUOTA_CALL_TIMEOUT`.
    - _Requirements: 2.1, 2.2, 2.3, 2.4, 2.5_
    - DONE — `quota.rs`. The calls themselves wait for task 18's live test.

- [x] 7. `Ledger`
  - [x] 7.1 Example tests over `InProcessLedgerStore`, on paused time
    - `admit` waits at most its lead (1 s for `Needed`, 100 ms otherwise), and a node holds at most one
      booking per priority.
    - A failed condition is retried up to four times, and the item it returns corrects the node's view.
    - A probe's result reaches the ledger through `Admission::succeeded` and `Admission::refused`.
    - A store failure past the SDK's retries enters out-of-reach mode, and the store's return leaves it.
    - A node that never read the store starts, opens nothing and warns once, naming the table.
    - The view is published on every refresh and every change.
    - _Requirements: 5.1, 6.2, 6.4, 6.5, 7.4, 7.5_
    - DONE — `ledger/tests.rs`, on paused time. It also checks that a node waiting on a probe asks again
      within a refresh interval.
  - [x] 7.2 Implement `Ledger` in `ledger/mod.rs`
    - `in_dynamodb`, `in_memory`, `start`, `view`, `admit`, `grow`, `report_use` and `leave`, and
      `Admission`'s `succeeded` and `refused`.
    - The refresh loop: one batch read, the lapse sweeps, the entry's renewal and the refresh table's
      decisions. The quota reads. Out-of-reach mode.
    - The ledger's gauges: the limit (label `source`), the fleet ceiling, the connections the fleet holds,
      the learned rate, the learned burst and `tokeira_dsql_connection_ledger_unreachable`.
    - The counters: admissions by priority, refusals by SQLSTATE, pauses, and probes by outcome.
    - One log line for each change of the ceiling or the learned rate, naming the new value and what changed
      it.
    - _Requirements: 2.1, 2.2, 2.3, 2.4, 2.5, 5.1, 5.2, 5.3, 5.4, 5.5, 5.6, 5.7, 6.1, 6.2, 6.3, 6.4, 6.5,
    - DONE — `ledger/mod.rs`; the gauges and counters in `metrics.rs`.
      7.1, 7.2, 7.3, 7.4, 7.5, 8.1, 8.2, 8.3, 8.4, 13.3, 13.4, 13.5, 13.6_

- [x] 8. Both reservoirs book from the ledger
  - [x] 8.1 Fleet simulations
    - In `crates/tokeira-storage/src/dsql/reservoir/fleet_tests.rs`, extend the simulated cluster with its
      limit, burst and rate, refused probes, connections outside the ledger, and store outages.
    - Nodes run the production `Ledger` over one `InProcessLedgerStore`. At ten and at a hundred nodes,
      assert Properties 6, 8, 13, 14 and 16, one test each:
      - Tag: `// Feature: dsql-healthy-connections, Property 6: The fleet stays within the learned rate`
      - Tag: `// Feature: dsql-healthy-connections, Property 8: Nodes waiting at one priority take turns`
      - Tag: `// Feature: dsql-healthy-connections, Property 13: Out of reach, a node keeps to its share`
      - Tag: `// Feature: dsql-healthy-connections, Property 14: A refusal pauses the fleet, and one probe ends the pause`
      - Tag: `// Feature: dsql-healthy-connections, Property 16: Connections survive pauses and refusals`
    - _Requirements: 5.4, 5.5, 6.1, 6.3, 7.1, 7.2, 7.3, 7.4, 7.7, 8.4_
    - DONE — Five simulations, each at 10 and 100 nodes. Taking turns runs 80 s: a long line moves on about
      120 places a second, faster than the learned rate but slower than the burst, so bookings wait only once
      the burst is spent.
  - [x] 8.2 Wire the ledger into both reservoirs
    - The refiller asks at `Needed` while callers wait or while the node holds fewer than its starting
      connections, and at `Refill` otherwise.
    - It reports a `53400` or `53300` through the connect's `Admission`, with the node's held count. The
      connection factory's refusal error carries the SQLSTATE as a field. Nothing else is a refusal: a DNS
      failure, a transport error or a timeout frees the attempt's place, and the next admission tries again.
      Its exponential backoff goes.
    - The fixed in-flight limit of 8 becomes a semaphore the size of the learned burst. A probe's connect is
      bounded by `PROBE_TIMEOUT`.
    - Each reservoir follows the view's allocation, and asks `grow` for more only while callers wait with
      every place taken. The refresh loop moves all other allocations.
    - `EmbeddedReservoir` books from a `Ledger` over `InProcessLedgerStore`. It keeps its fixed refill lanes
      until it retires in task 11.
    - A directive still lowers a node's target until task 15 retires it. Its rate share is ignored, because
      the fallback limiter it fed is gone.
    - `DsqlStore::connect` builds the `Ledger` from `config.coordination`, and starts even when the table does
      not answer. The tests' database-URL path uses `InProcessLedgerStore`. A reservoir that shuts down
      calls `leave`.
    - Remove `distributed_bucket.rs`, its tests and `connection_coordinator.rs`. Update `scenario_tests.rs`
      and `tests/dsql_reservoir_live.rs`.
    - Every connect still mints its token from the one shared credential cache.
    - _Requirements: 5.1, 5.2, 5.3, 5.5, 5.8, 7.1, 7.7, 8.1_
    - DONE — Both reservoirs book every connect from the ledger, and the old bucket, its tests and the
      coordinator are gone. `tests/dsql_reservoir_live.rs` compiles against the ledger and has not run on a
      live cluster since.

- [x] 9. Checkpoint: first PR green
  - Run the §10.4 bar. Add a hand-written `changed` changie fragment: a refusal from DSQL now pauses every
    node's new connections until one probe connects.
  - Tick tasks 1–9 with DONE records in this PR.
  - DONE — The full bar is green: 5,458 tests passed and 11 skipped. Three fragments: the refusal's pause,
    the table's new `GetItem` and `BatchGetItem` permissions, and the quota read. Task 1 stays open until a
    `53300` refusal's cost and memory per connection are measured.

- [x] 10. Process limits
  - [x] 10.1 Property test: Property 21 — process limits are respected
    - Generate open-file limits, memory limits, other use, per-connection costs and held counts. Assert the
      property's three clauses.
    - Tag: `// Feature: dsql-healthy-connections, Property 21: Process limits are respected`
    - _Requirements: 4.1, 4.2, 4.4, 4.6, 4.7_
  - [x] 10.2 Add `rustix`'s `process` feature to `tokeira-storage`
    - `rustix` 1 is already in the lockfile, but check `git status` and a `--locked` build before
      committing. This waits on approval of the design's new dependencies.
    - _Requirements: 4.1_
  - [x] 10.3 Implement `ProcessLimits` in `crates/tokeira-storage/src/dsql/process_limits.rs`
    - At startup, raise the soft `RLIMIT_NOFILE` to the hard limit. Count the files in use from
      `/proc/self/fd`.
    - The memory limit is cgroup v2 `memory.max` where it is set, and `MemTotal` otherwise. Use is the
      resident set from `/proc/self/statm`. The cost of a connection is the largest slope seen as the
      reservoir fills.
    - `max_connections(held)` returns the most the process allows and the limit that set it.
    - Without `/proc` or a cgroup, apply no memory bound and say so once at startup (Decision 4).
    - Below five connections, refuse to start, with an error naming the limit, its value and how to raise it.
      Warn once each time a limit holds the node below its fair share.
    - _Requirements: 4.1, 4.2, 4.3, 4.4, 4.5, 4.6, 4.7_
    - DONE — Use is the resident set read from `VmRSS` in `/proc/self/status`, which counts what the process
      touched as `statm` does, in kibibytes. A connection's cost is the largest slope over the last ten
      connections opened. Open files allow `limit − 2 × other`, and memory `(limit − 2 × other) / cost`.
      `rustix` 1 takes its `process` feature under `dsql`; the lockfile gains one line.
  - [x] 10.4 Keep a serving node's connections when everything else needs the room
    - Allow the larger of the headroom rule and the first 50 connections that fit, and never fewer than five,
      for opening as for closing. Hold only a start to the headroom rule alone.
    - Keep the headroom of memory at an eighth or more, so that a cost that reads too high can't let the pool
      fill the memory.
    - Close connections for a limit only once every reading of ten seconds allowed fewer, as long as an eighth
      of the limit is free. Once less is free, close at once what isn't allowed, until the eighth is free
      again. Report the number kept to the ledger.
    - Warn, at most once a minute, when a limit makes the node close connections.
    - Go by the last reading when one fails, and take a file table that is full for full. Open nothing then,
      and close none of the first 50. After a connect that fails for want of a file, wait for a second.
    - Extend Property 21 with the lower bound, and generate other use up to the whole of each limit. Drive a
      loaded pool through half, nine tenths and all of each limit. Let clients come to a full pool, and memory
      grow beside one in small containers, also with a cost from a tenth to ten times the real one.
    - _Requirements: 4.2, 4.4, 4.9, 4.10, 4.11, 4.12, 4.13, 4.14_
    - DONE — `process_limits.rs` has the arithmetic and what is kept. `LiveCount` holds two numbers, one for
      opening and one for closing. The tests in `reservoir/scenario_tests.rs` run on a described host with a
      paused clock. No run has put a real process under such pressure.

- [x] 11. One reservoir
  - [x] 11.1 Property test: Property 17 — replacement runs at an even pace, replacement first
    - With a fake connection factory, generate held counts and admission outcomes. Assert that turns are
      `LIFETIME / H` apart, that each replacement is in the ready stack before the old connection is retired,
      and that a refused turn retires nothing.
    - Tag: `// Feature: dsql-healthy-connections, Property 17: Replacement runs at an even pace, replacement first`
    - _Requirements: 9.1, 9.2, 9.3_
  - [x] 11.2 Property test: Property 18 — no connection is handed out too old
    - Generate connection histories. Assert that no checkout returns a connection older than 54 min 15 s,
      and that every connection is retired by then, whether or not a replacement was admitted.
    - Tag: `// Feature: dsql-healthy-connections, Property 18: No connection is handed out too old`
    - _Requirements: 9.4, 9.5_
  - [x] 11.3 Property test: Property 19 — dead idle connections leave
    - With a fake factory whose server can close connections, generate ready sets and checkouts. Assert the
      property's four clauses.
    - Tag: `// Feature: dsql-healthy-connections, Property 19: Dead idle connections leave`
    - _Requirements: 10.1, 10.2, 10.5_
  - [x] 11.4 Property test: Property 20 — a caller giving up never costs a connection
    - Drop the operation's future at every point of an exchange: during `BEGIN`, a statement and a commit.
      Generate settles that succeed, fail, or pass `SETTLE_TIMEOUT`. Assert that the connection returns to
      service, or is retired only because settling failed or timed out.
    - Tag: `// Feature: dsql-healthy-connections, Property 20: A caller giving up never costs a connection`
    - _Requirements: 10.3, 10.4_
  - [x] 11.5 Property test: Property 22 — serving starts with one connection per class
    - Generate connect timings. Assert that serving begins at the earlier of five connections held and 30 s,
      and that the refiller keeps filling afterwards.
    - Tag: `// Feature: dsql-healthy-connections, Property 22: Serving starts with one connection per class`
    - _Requirements: 11.1, 11.2, 11.3_
  - [x] 11.6 Implement the one reservoir
    - `EmbeddedReservoir` retires. The embedded director keeps its startup deadline, its shutdown drain and
      its owner gate, over the one `Reservoir` (Decision 5).
    - The ready stack: checkout takes the connection returned most recently, waiters wait on a `Notify`, the
      stack is unbounded, and rotation, the age scan and the idle check take entries from anywhere in it.
      An example test checks that checkout takes the connection returned most recently.
    - `ReservoirEntry` loses `max_lifetime`, and gains `last_used` and a state of `Ready`, `InUse`,
      `Unsettled` or `Retiring`.
    - The sizer sets the live count's target to `min(allocation, process max)` on every view.
    - The rotator takes a turn every `LIFETIME / held`, on the ready connection opened longest ago, with a
      `Rotation` admission. The random lifetime jitter goes, and the scanner retires every connection at the
      hand-out age.
    - Liveness: ping a connection idle for `CHECKOUT_PING_IDLE` before handing it out, within `PING_TIMEOUT`,
      and take the next one on a failure. Ping each connection idle for `IDLE_CHECK_INTERVAL`, paced evenly
      (Decision 1). Retire a connection whose ping fails and free its place at once.
    - The settler: a permit dropped mid-exchange, and `guard_transaction_start`, mark the connection
      *unsettled* instead of *bad*. The settler pings, rolls back and returns the connection to the ready
      stack. It closes one that fails to settle or passes `SETTLE_TIMEOUT`. A settling connection counts as
      held but cannot be checked out.
    - Warmup: serve once the node holds its starting connections, or after `WARMUP_TIMEOUT` with a warning
      naming the number held.
    - `ReservoirConfig` loses `target_ready`, `inflight_limit` and `lifetime_jitter`. Update the module
      documentation of `operation.rs` to the liveness checks.
    - _Requirements: 3.5, 3.6, 4.2, 4.4, 7.7, 9.1, 9.2, 9.3, 9.4, 9.5, 10.1, 10.2, 10.3, 10.4, 10.5, 11.1,
      11.2, 11.3_
    - DONE — `EmbeddedReservoir` is gone; the embedded director runs the one `Reservoir` over an
      `InProcessLedgerStore`. A fake DSQL server drives Properties 17–20, and a scenario test Property 22.
      The refiller fills to one below the limit, keeping a place for rotation. Rotation turns are timed
      from when each was due, so a connect does not stretch the interval, and the held count is read
      again every second. A rotation told to wait its turn in the line waits, as the refiller does, and
      one that takes the probe connects within `PROBE_TIMEOUT`. A turn that finds every place taken while
      no caller waits retires the old connection without a replacement, which returns the node to the
      fill level. The settler also takes a cancelled transaction start, a failed operation with its
      `ROLLBACK` queued, and a failed checkout ping.

- [x] 12. Demand moves connections
  - [x] 12.1 Fleet simulations
    - At ten and at a hundred nodes, some of them held below their fair share by process limits, assert
      Properties 9, 10, 11, 17 and 22, one test each:
      - Tag: `// Feature: dsql-healthy-connections, Property 9: The fleet stays within the ceiling`
      - Tag: `// Feature: dsql-healthy-connections, Property 10: Every node reaches its fair share`
      - Tag: `// Feature: dsql-healthy-connections, Property 11: Demand moves only spare connections`
      - Tag: `// Feature: dsql-healthy-connections, Property 17: Replacement runs at an even pace, replacement first`
      - Tag: `// Feature: dsql-healthy-connections, Property 22: Serving starts with one connection per class`
    - _Requirements: 3.1, 3.2, 3.3, 3.4, 3.5, 3.6, 3.7, 5.6, 5.7, 9.1, 11.1_
    - DONE — The simulations run the production refiller, follower, rotation pace and rotation booking
      over `InProcessLedgerStore`, with a simulated scanner and rotation turn. Every fourth node's process
      allows half an even share for Property 9, and every fifth a third for Property 10. Property 9 also
      has a fifth of the fleet leave or lapse and rejoin. Property 17 holds every node's count from below
      and checks every turn against the pace over one lifetime.
  - [x] 12.2 Wire demand into the reservoir
    - The reservoir reports its use to the ledger: held, in use, callers waiting at each priority, and the
      recent peak over `PEAK_WINDOW`.
    - The refresh loop's decisions reach the sizer as the node's allocation.
    - The node's entry carries its process maximum. The fair share counts a capped node for at most that
      maximum and shares the rest among the others; a node above its maximum releases what it does not
      use.
    - To release part of an allocation, the refresh lowers the allocation in the view first; the reservoir
      retires idle connections to meet it, and a later refresh releases it. It never retires a connection in
      use, and never releases one for being idle.
    - The node's gauges: `tokeira_dsql_connections_fair_share`, `tokeira_dsql_connections_allocation`,
      `tokeira_dsql_connections_held` with label `limited_by`, and `tokeira_dsql_connections_in_use`. One log
      line for each change of the fair share.
    - _Requirements: 3.1, 3.2, 3.3, 3.4, 3.5, 3.6, 3.7, 13.1, 13.2, 13.6_
    - DONE — The gauges are `tokeira_dsql_node_connection_fair_share`,
      `tokeira_dsql_node_connection_allocation`, `tokeira_dsql_node_connections_held` with label
      `limited_by`, and `tokeira_dsql_node_connections_in_use`: Tokeira's metric names take at least four
      segments after `tokeira_`. The node reports one count of callers waiting, since every caller waits at
      `needed`. The fair share is water-filled: a node capped below an even share counts for its maximum,
      and the rest is shared among the others. An entry without a process maximum counts as unbounded.

- [x] 13. Class admission
  - [x] 13.1 Property test: Property 23 — classes never wait beside a free connection
    - Generate interleavings of acquires and releases across classes, with changing peaks and held counts.
      Assert the property's three clauses.
    - Tag: `// Feature: dsql-healthy-connections, Property 23: Classes never wait beside a free connection`
    - _Requirements: 12.1, 12.2, 12.3, 12.4, 12.5_
  - [x] 13.2 Implement `ClassAdmission` in `crates/tokeira-storage/src/dsql/connection.rs`
    - It replaces `ClassBudgets` and `default_allocations`. Reserves are `max(1, recent peak)` for `commit`
      and `control`, and waiters wake in arrival order, control first, then commit, then the rest.
    - An operation holds at most one admission. Find every caller that acquires a second admission while it
      holds one, and make it run on the connection it holds.
    - Report each class's reserve, connections in use and wait on the existing class metrics. Load-driven
      admission keeps reading the wait.
    - _Requirements: 12.1, 12.2, 12.3, 12.4, 12.5, 12.6_
    - DONE — The one caller that took a second admission while it held one, the generation advance,
      reads on the connection it holds. The class metrics keep their names; the total gauge carries the
      reserve.
  - [x] 13.3 Size `commit_concurrency_ceiling` from the process limits
    - It becomes the process limits' maximum at startup, capped by the fleet ceiling, and stays fixed for
      the director's life (Decision 3). `tokeira-runtime`'s `lane.rs` reads it once. Update
      `tests/dsql_lane_concurrency.rs`.
    - _Requirements: 12.2_
    - DONE — `commit_concurrency_ceiling` is the reservoir's concurrency ceiling at startup.

- [x] 14. The director and the engine
  - Remove `apply_connection_budget` and `ConnectionBudget`. `reservoir_target()` reports the sizer's
    target, and `ready_connections()` is unchanged.
  - In `crates/tokeira-engine/src/lib.rs`, build `ProcessLimits` and the `Ledger` for `tokeirad` and the
    embedded engine, and pass them to `Reservoir::start`. A process too small to start fails with the error
    from `ProcessLimits`.
  - _Requirements: 1.5, 4.7, 5.2, 5.3, 11.1_
  - DONE — The engine logs one warning for each retired setting at startup, and builds the pool
    without them.

- [x] 15. Settings and directives lose their effect
  - [x] 15.1 Property test: Property 1 — settings have no effect
    - In `tokeira-config`, generate configurations that set any of the retired keys to any values. Assert
      that each loads, builds the same pool as with the keys absent, and logs one warning per key set.
    - Tag: `// Feature: dsql-healthy-connections, Property 1: Settings have no effect`
    - _Requirements: 1.1, 1.2, 1.3, 1.4_
  - [x] 15.2 Property test: Property 2 — directives have no effect
    - In `tokeira-runtime`'s membership, generate sequences of connection budget directives. Assert that the
      node's allocation, target and class admission are what they would be with none.
    - Tag: `// Feature: dsql-healthy-connections, Property 2: Directives have no effect`
    - _Requirements: 1.5_
  - [x] 15.3 Retire the settings
    - Each key below becomes an `Option`, defaulting to `None`. At load, each one set logs one warning naming
      it, then is dropped:
      - `capacity.dsql`: `max_connections`, `connection_rate_per_second`, `burst_capacity`;
      - the controller's `dsql_connection_rate_budget`, `dsql_connection_capacity_budget`,
        `budget_interval_secs` and `membership.budget_directive_validity_secs` (Decision 2);
      - the embedded engine's four `limits` fields. Their range checks go.
    - `DsqlPoolConfig` loses `connection_rate_per_second` and `burst_capacity`. Update every test that sets
      a removed field.
    - _Requirements: 1.1, 1.2, 1.3, 1.4_
  - [x] 15.4 Retire the directive
    - Remove the controller's budget loop and `compute_connection_budget`. The controller no longer sends
      `ConnectionBudgetDirective`.
    - In `controller.proto`, document the message as no longer sent, and keep it so mixed versions still
      decode each other. Regenerate the checked-in bindings.
    - `tokeira-runtime`'s `membership.rs` drops its `apply_connection_budget` calls, and logs a directive it
      receives at debug level.
    - _Requirements: 1.5_
    - DONE — The controller's four budget settings, and the embedded engine's `limits`, load and are
      ignored with one warning each.

- [x] 16. Checkpoint: second PR's code green
  - Run the §10.4 bar.
  - DONE — The full bar is green: 5,464 tests passed and 11 skipped. The live tests compile and pass
    clippy under `dsql-integration`, and the turmoil simulator builds.

- [x] 17. Documentation and the sibling specs
  - [x] 17.1 The configuration documents
    - `config.example.toml`, [015-configuration](../../../docs/architecture/015-configuration.md) and
      `crates/tokeira-config/src/documentation.rs` drop `[capacity.dsql]`.
    - Regenerate the configuration reference with `cargo run -p compatibility-docs -- write`, and check it
      with `-- check`.
    - _Requirements: 1.2, 1.3, 1.4_
  - [x] 17.2 Connection management
    - Rewrite [060-connection-management](../../../docs/architecture/060-connection-management.md) to the
      delivered design: the ledger in place of the rate limiter, fleet capacity, the admission path,
      startup, the embedded engine, lifetimes, liveness, settling, demand, process limits and metrics.
    - _Requirements: 13.1, 13.2, 13.3, 13.4, 13.5_
    - IN THE LEDGER PR: the ledger in place of the rate limiter, fleet capacity, startup, the embedded engine,
      lifetimes, shutdown and the ledger's metrics, as delivered there. Liveness, settling, demand, process
      limits and the second PR's gauges remain.
    - DONE — 060 now also covers process limits, liveness and settling, demand, the rotator's pace, class
      admission, and the node and class gauges.
  - [x] 17.3 The sibling specs' texts
    - Take a §6 snapshot first. Each amended clause names the requirement of this spec that replaces it.
    - Amend every clause the requirements' Contract Policy lists, in
      [dsql-reservoir-redesign](../dsql-reservoir-redesign/requirements.md),
      [shard-placement-membership](../shard-placement-membership/requirements.md) and
      [managed-embedded-dsql](../managed-embedded-dsql/requirements.md).
    - In dsql-reservoir-redesign, also extend 13.3's retirement reasons with `dead_idle` and `unsettled`.
    - _Requirements: 1.3, 1.4, 1.5, 5.10, 6.2_
    - DONE — shard-placement-membership's requirements and design, managed-embedded-dsql's Requirement 6,
      Properties 1, 9 and 10 and their tasks, and dsql-reservoir-redesign's clauses now point here. The
      controller's budget loop, allocation row, settings and directive expiry are gone from the
      shard-placement-membership design, and dsql-observability-metrics no longer lists the two budget
      operations.
  - [x] 17.4 What the engine needs where it runs
    - In 060-connection-management, and in the configuration guide's entry for
      `infrastructure.dsql.rate_limiter_table`, state what the operator provides, as the design lists it:
      - the ledger's table: its key, on-demand billing, time to live on `ttl_epoch`, the cluster's Region,
        and its name when the key is unset;
      - the permissions on it: `GetItem`, `UpdateItem` and `BatchGetItem`;
      - `servicequotas:GetServiceQuota` on the DSQL connection quota;
      - an open-file hard limit of at least 65,536, and how to raise it.
    - The warnings for a table the engine cannot read, a refused quota read and a process limit point to
      that section.
    - _Requirements: 2.6, 4.8, 5.10_
    - IN THE LEDGER PR: the table, its three permissions and the quota permission, in 060's "What the Engine
      Needs Where It Runs" and the configuration entry. The open-file limit and the warnings' pointers to the
      section remain.
    - DONE — The open-file and memory needs are in 060, and the configuration entry names the quota
      permission and the open-file limit. The warnings for the table, the quota read and a process limit
      point to the section.

- [x] 18. Live tests of the new code
  - Under `dsql-integration`, on an ephemeral cluster and a scratch table:
    - the quota reader against a real account: the account's value, and a cluster's own value or
      `NoSuchResourceException`;
    - a checkout ping, and settles after a caller dropped mid-statement and mid-transaction;
    - two processes sharing one scratch table, driven into a `53400` storm: both pause, one probe goes, and
      the burst reopens in steps;
    - the statement round trips per workflow at a large target, against a target of 50. The ready stack
      should keep them at the warm count.
  - _Requirements: 2.1, 7.1, 7.2, 7.4, 7.5, 7.6, 10.2, 10.3_
  - DONE — On a throwaway cluster, the account's quota read 10,000 and the cluster had no value of its own,
    so the reader took the account's. An aged connection was pinged in about 13 ms before it was handed out.
    A connection whose caller gave up mid-statement was back in service when the statement ended, and one
    abandoned mid-transaction within 30 ms, with nothing of either transaction visible. DSQL does not
    support `pg_backend_pid`, so a session closed under the pool is covered by the fake server only. In the
    storm both nodes paused at the first `53400`, and only probes went, one at a time, each refusal doubling
    the pause. DSQL refused new connections for about half a minute after the other client stopped; the
    fifth probe connected, and the burst reopened from its first step. A node of 500 made as many round
    trips per workflow as its warm count and prepared no statement once warm.

- [x] 19. Validation runs on the second PR's build
  - [x] 19.1 The load rig at 100 and 250 new workflows a second
    - Run the requirements' evidence steps again. The pass condition is no wait for a read permit while the
      cluster has connections to spare. If latency moves, check per-connection plan caching first.
    - _Requirements: 3.1, 3.2, 12.2_
    - DONE — On the same rig and a fresh cluster, with start admission only observing as in the evidence
      runs, the node held 8,999 connections about two minutes after it started. At 100 a second all 12,000
      workflows completed, p99 366 ms against 480 ms before. At 250 a second all 30,000 completed, p99
      318 ms, where before every start timed out. The read permit wait p99 stayed under a microsecond, no
      sample showed a read waiter, and at most 95 connections were in use. Latency fell rather than rose,
      so plan caching needed no check; the live test of a node of 500 found no statement prepared once warm.
  - [x] 19.2 Restart after an overload
    - Measure how long a restarted node takes to recover its shards and listen. If it is still slow, record
      it for a separate defect, as the requirements' notes say.
    - _Requirements: 11.1_
    - DONE — A step at 1,000 a second left tens of thousands of runs open. The restarted node was still not
      listening an hour later. It brought its shards back one at a time, about 200 seconds apart, and had 17
      of 32 back within the hour. It used about 3% of one core, at most 31 connections were in use, and no
      read waited for a permit, so the larger read share did not shorten it. It is still slow, so it is a
      separate defect.

- [x] 20. Deferral sweep
  - Search code comments for `dsql-healthy-connections`, this plan's task numbers, `distributed_bucket`,
    `DistributedTokenBucket`, `ConnectionCoordinator`, `EmbeddedReservoir`, `ClassBudgets`,
    `default_allocations`, `apply_connection_budget`, `target_ready`, `inflight_limit`, `lifetime_jitter`,
    `FALLBACK_RATE`, and phrases such as "lands with", "deferred to", "until", "later change" and `TODO`.
  - Rewrite stale comments to the delivered behaviour, or remove their deferrals. Keep any remaining
    deferral accurate, naming the work it waits on.
  - List gaps this spec does not close in `## Notes` for a decision.
  - _Requirements: 1.1, 5.5_
  - DONE — No code comment names this spec, a task number, a retired type or setting, or a deferral. The
    class metric's recorder and one projection comment no longer speak of class budgets.

- [x] 21. Checkpoint: second PR ready
  - If tasks 17–20 changed code, run the §10.4 bar again.
  - Add hand-written changie fragments: `changed` for a node that holds its fair share of the cluster's
    connections, and `deprecated` for the connection settings that are now ignored with a warning.
  - Tick tasks 10–21 with DONE records in this PR.
  - DONE — Tasks 17–20 changed only comments, docs and one recorder's name, and the bar ran after them.
    Two fragments: a node holds its fair share, and the connection settings are ignored with a warning.
    Tasks 18 and 19 run on a live cluster and stay open, as does task 1.

- [ ] 22. One pool
  - Tasks 22.1–22.3 and 22.6–22.11 come first, then the checkpoint 22.4, then the live check 22.5.
  - [x] 22.1 Property tests: Properties 23, 25 and 26
    - Rewrite Property 23's test to its new clauses, and add Properties 25 and 26. Generate interleavings
      across the five classes, a flood of any one class or of several, waiters that give up, changing held
      counts and hold times. Let the connections held fall below the operations admitted.
    - Tags: `// Feature: dsql-healthy-connections, Property 23: No operation waits beside a free connection`,
      `Property 25: Every waiting class moves under any flood`, `Property 26: A renewal's wait is bounded`
    - Add the example test that pins the case that shut reads out: ten connections, nine taken by `control`
      and released within the last minute, and a `read` admitted at once.
    - Replace the tests in `connection.rs` that hold the reserves in place:
      - `reads_take_free_connections_but_never_the_reserves`;
      - `waiters_wake_control_first_then_commit_then_the_rest`;
      - `a_waiter_is_admitted_when_the_reserve_before_it_falls`;
      - `an_admission_never_takes_from_another_class_reserve`;
      - `classes_wait_only_when_every_free_connection_is_reserved_for_another`.
    - Keep `a_waiter_that_gives_up_leaves_no_place_behind`, `a_new_connection_admits_a_waiter`,
      `the_peak_window_keeps_only_what_can_still_be_the_most` (the node's own recent peak still uses it) and
      `the_commit_ceiling_is_fixed_by_the_reservoir_at_startup`.
    - _Requirements: 12.1, 12.2, 12.3, 12.4, 12.5, 12.6, 12.7, 12.9, 12.10, 14.5_
    - DONE — The three properties are in `connection/admission_tests.rs`. They step operations that arrive,
      finish, give up and hear of their grant late, against a model of the lines and the turns, while the
      connections held rise and fall. The test of threads that give up as their grant is sent found a fault in
      the admission it replaced, which could lose a connection's place for good; the new one gives it back.
  - [x] 22.2 One pool in `ClassAdmission`, in `crates/tokeira-storage/src/dsql/connection.rs`
    - Remove the reserves, the class peaks and the timer for a peak to fall. Keep the watcher that grants
      waiters when the connections held change. Give each class a line of its own and grant by the turn
      cycle, passing `projection` over every second round and starting afresh at `control` when every line is
      empty.
    - Keep `permit_wait` and the class metrics. `tokeira_dsql_pool_class_budget_total` reports the
      connections the node holds.
    - _Requirements: 12.1, 12.2, 12.3, 12.4, 12.5, 12.6, 12.7, 12.8, 12.9, 12.10_
    - DONE — One mutex guards the operations in use and the five lines. A permit travels in the grant, so a
      waiter that gives up returns it by dropping it.
  - [x] 22.3 Documentation
    - [060-connection-management](../../../docs/architecture/060-connection-management.md)'s Admission
      Path and Metrics describe one pool, the turns, which classes a client's call takes, how long each
      operation waits and the class budget gauge, as delivered. They no longer say that admissions never
      outnumber the connections held.
    - Check that the DSQL admission part of [055-admission-control](../../../docs/architecture/055-admission-control.md),
      and every other document in the requirements' second table of siblings, still say what was delivered.
    - Rewrite the comments that describe reserves or the old order:
      - `connection.rs`: the module documentation, `Supply`, `ClassAdmission`, the watcher and
        `record_metrics`;
      - `crates/tokeira-storage/src/api.rs`: `DbClass`, which gives an order of priority and separate budgets,
        and its `Projection` and `Maintenance`, which name only part of what takes them;
      - `metrics.rs`: `record_dsql_pool_class_admission`;
      - `run_repository/leases.rs`: the single `control` permit below a target of 15;
      - `crates/tokeira-runtime/src/recovery.rs`: `REPAIRS_AT_ONCE`, where `maintenance` waits behind commits,
        and the renewer's documentation, for a renewal that waits until its deadline;
      - `crates/tokeira-runtime/tests/dsql_lane_concurrency.rs`: the permits of the `Commit` class.
    - Then search the storage, runtime, projection and engine crates for `reserve`, `class budget` and
      `recent peak` in comments, and correct what this task made untrue.
    - _Requirements: 12.8_
    - DONE — 060 describes the pool, the turns, the waits, the classes and the gauge. The other documents
      already said what was delivered. Two more comments changed: the embedded migration's in `migration.rs`,
      and the worker-task clean-up's in the engine. `dsql-live-suites.md` lists the new live test.
  - [x] 22.4 Checkpoint: third PR green
    - Run the §10.4 bar. Add a hand-written changie fragment, `fixed`: storage operations no longer wait
      beside idle connections.
    - Tick tasks 22.1–22.4 and 22.6–22.11 with DONE records in the PR.
    - DONE — The bar passed: 5,537 tests, none failed. Its first documentation build failed on two links to
      private items. After that fix the documentation of the whole workspace built, and the storage crate's
      lints and documentation tests ran again. The live tests' code passes the lints too; task 22.5 runs it.
  - [ ] 22.5 Live check, once the owner approves its cost
    - Estimate the AWS cost first. Run `child_fan_out_live_starts_every_child` on a fresh ephemeral cluster
      after a schema warm-up. It passes when all 100 children start and the class gauges show no read waiting
      while a connection is free. Report each class's wait.
    - Run task 22.11's live tests on the same cluster.
    - _Requirements: 12.1, 12.7, 12.16_
  - [x] 22.6 The count of connections held, in `crates/tokeira-storage/src/dsql/reservoir.rs`
    - Property test: Property 28. Tag: `// Feature: dsql-healthy-connections, Property 28: The count of
      connections held never runs ahead`. Hold the ledger's answer back while the refiller and the rotator each
      have a place, and assert that no operation is admitted on it.
    - `try_charge_for_refill` and `try_charge` count the place and mark it as being opened in one change.
      `Connecting` then starts before the ledger is asked, in `refill` and in `rotation_turn`.
    - In `rotation_turn`, put the replacement in the ready stack before it stops counting as being opened, and
      before the attempt is reported to the ledger. The simulated refill and turn in
      `reservoir/fleet_tests.rs` count their places the same way.
    - _Requirements: 12.3, 12.12_
    - DONE — The place itself carries whether it is being opened, so the two can never disagree, and the type
      `Connecting` is gone. The property is in `reservoir/held_tests.rs`. The rotator reports an attempt last,
      because a report is a write to the ledger's store.
  - [x] 22.7 Leases are kept
    - Property test: Property 27, over the production renewer. Tag: `// Feature: dsql-healthy-connections,
      Property 27: Leases are kept`. Example cases: ten connections with 32 and with 64 renewers under a flood
      of every other class, and a node that holds none to four connections while every connect is refused.
    - Extend `a_node_that_cannot_connect_reports_its_capacity_spent`: a `control` operation that states a
      deadline waits until it, and a `read` still gives up after a second.
    - `ClassAdmission::acquire` and the checkout after it take an optional deadline.
      `DsqlConnectionDirector::acquire_control` and `acquire_shutdown_control` take one.
    - `renew_bundle` takes the lease's deadline. The renewer passes it, and ends a renewal's wait when its shard
      is released or the node stops. When the deadline passes, it logs one warning that names the shard.
    - Give DSQL 4 s to answer a renewal that has its connection. Without an answer, retire the connection and
      renew again, without counting a failure. Add an example test for the limit and for the next renewal.
    - The owner claim's acquisition, renewal and release, and the embedded engine's schema step, state their
      deadlines. Every other `control` operation states none.
    - Add an example test for each of those four on a node that holds no connection: it waits until its
      deadline, and takes a connection that opens before then.
    - _Requirements: 14.1, 14.2, 14.3, 14.4, 14.6, 14.7, 14.8_
    - DONE — The property and its cases are in `recovery/renewal_tests.rs`, over the production renewer and
      class admission. The four operations' examples, and one for the embedded engine's ownership step, are in
      `node_claim/deadline_tests.rs`. The limit of a renewal's answer has its examples in
      `run_repository/control_permit_tests.rs`, and `runtime/recovery_wait_tests.rs` shows that a renewer keeps
      its shard through silences until the lease ends. Shutting a fleet node's director down closes admission
      first, so no wait outlasts it. That is the last step of `tokeirad`'s stop, after the owner claim's
      release, and with it the node leaves the ledger. The order is in `crates/tokeira-engine/src/node_stop.rs`,
      with its tests.
  - [x] 22.8 One admission for each operation
    - `acquire` panics, in builds with debug assertions, when the operation that asks or one around it already
      holds an admission. Add an example test. If the bar finds an operation that takes two, make it run on
      the connection it holds.
    - Run `DsqlVisibilityStore::apply` and `apply_deletion` in `in_operation`, under the span names they have.
      They use `#[instrument]` alone, so the check would not see an apply that asked for a second admission while
      it held its connection, and they are the operations that gain a second lock (task 22.11).
      `upsert_execution`, which only tests call on DSQL, moves with them.
    - `run_repository/control_permit_tests.rs` leaves one connection free, not two: `store_with_one_control_permit`
      takes `MIN_TARGET - 1` reads. With two free, a second admission would be granted and the test would pass
      without guarding anything.
    - _Requirements: 12.13_
    - DONE — The check runs from the moment an operation asks, so it also stops one that would have waited.
      Nested operations share it. No operation in the suites takes two.
  - [x] 22.9 What a client's call reads from visibility is `read`
    - `DsqlVisibilityStore` (`crates/tokeira-projection/src/dsql_store.rs`) comes in two forms over one database:
      the clients' store and the visibility writer's. In the clients' store, `list_executions`,
      `list_component_executions`, `count_from_rollup`, the functions behind `count_executions`, `resolve_attr`
      and `get_row` take `read`. In the writer's, everything takes `projection`.
    - In `crates/tokeira-engine/src/lib.rs`, the query service, the operator API, the component queries and the
      CHASM engine's visibility sink hold the clients' store. The projectors and the repair scan hold the
      writer's. The CHASM engine's sink is built from the projectors' today, so it needs its own.
    - Add an example test that leaves each of these reads waiting while every connection is in use, and checks
      whose line it joined: a list and a count whose query names a custom search attribute, the look-ups of a
      start, of an upsert and of an activity's row, and the look-ups of an image that a projector applies.
    - _Requirements: 12.11, 12.16_
    - DONE — `DsqlVisibilityStore::new` is the clients' store, and `writer()` gives the writer's over the same
      shared locks. The example test, in `dsql_class_tests.rs`, starts every operation of both forms.
  - [x] 22.10 The alert, the dashboards and the class metrics
    - `DsqlClassBudgetSaturation` fires on a class's waiters, grouped by `instance` and `class`, and its summary
      and description name both and say that operations wait for a DSQL connection. Change it in both shipped
      copies, `platforms/compose/observability/alerts/observability-alerts.yaml` and
      `platforms/ecs/observability/alerts/observability-alerts.yaml`.
    - In both copies of `storage-projection-health.json`, the Class Budgets panel's description says that
      waiters mean that every connection the node holds is in use.
    - Add the example test for the class metrics: connections in use, waiters and waits for each class, and the
      class budget gauge equal to the connections held.
    - _Requirements: 12.8, 12.14_
    - DONE — The example test is `each_class_reports_its_connections_its_waiters_and_its_waits`.
  - [x] 22.11 What a client's call writes is `commit`, and no client waits behind a lock of the writer's
    - In the clients' store, an apply, a tombstone, its clean-up and `register_attr` take `commit`.
    - `complete_run_preparation` (`crates/tokeira-storage/src/dsql/run_repository/preparation/reconcile.rs`) takes
      `commit`, like the other steps of a preparation.
    - An apply takes its own store's lock for the run's stripe, then its connection, then the stripe's lock that
      both stores share, and only then opens its transaction. Opened before the shared lock is held, the
      transaction could read counters from before the other store's commit. `apply_single` and `flip` open it
      straight after they acquire today, so the lock goes between the two. After a write conflict an apply gives
      the connection and the shared lock back before it pauses. Say why in the comment on `stripes`.
    - Add example tests, each while every connection is in use:
      - an activity's row, a tombstone, a registration and the end of a preparation each join the line of
        `commit`;
      - with an apply of the writer's waiting for its turn, a client's delete of a run in the same stripe joins
        the line of `commit`.
    - Add live tests, which run with task 22.5:
      - extend `dsql_concurrent_applies_in_one_stripe_never_conflict` to applies of both stores;
      - record the class of every connection that each client's call in the design's table takes, with no
        projector and no scan running.
    - _Requirements: 12.15, 12.16, 12.17_
    - DONE — Example tests also follow an apply's locks over connections that the test itself answers. The
      live tests compile and wait for task 22.5. The new one, `client_class_tests::live` in the engine, runs
      on the 32 homes that the fan-out measurement prepares. It passes over `control`, which the node's
      renewals take every second.

- [x] 23. A wrong count of free connections corrects itself
  - [x] 23.1 The correction, in `crates/tokeira-storage/src/dsql/ledger/`
    - Property test: Property 29. Tag: `// Feature: dsql-healthy-connections, Property 29: A wrong count is
      corrected once`.
    - `policy/count.rs` gains `Miscount`: what a node's refreshes have seen of a difference, and the update that
      corrects it. A refresh compares after its sweeps, from the snapshot it has. A write to the count item that
      fails doesn't keep it from renewing the node's entry.
    - Add example tests over real `Ledger`s, each through its own way to one in-process store that loses, repeats
      or holds back answers, or refuses writes: a sole node whose first answer is lost, a node killed at its
      start, a release that applies twice, a share lowered while the count item is missing, two nodes that correct
      at once, a node that stalls between its two writes, one that takes long or several tries to register again,
      a release that keeps failing or comes after its correction, and a count item that takes no writes for longer
      than a lapse, which the log shows as one outage. Add random runs with and without faults, and one of busy
      fleets of 3 and 20 nodes.
    - Add unit tests that a correction doesn't put off the ceiling's rise, and applies once though the ceiling
      changes in the same microsecond.
    - Add the correction to the stores' contract cases, which also run against DynamoDB.
    - _Requirements: 5.11_
    - DONE — The tests are in `ledger/tests/miscount.rs`, `policy_tests.rs` and `store_tests.rs`. 060 says how long
      a wrong count lasts and no longer asks the operator to delete the item. The model
      `51_connection_allocation.tla` keeps its scope: the correction is outside it.
  - [x] 23.2 Live check: the stores' contract cases against a DynamoDB table
    - _Requirements: 5.11_
    - DONE — All ten cases pass on a real table, the correction's among them.

## Task Dependency Graph

```json
{
  "1": [],
  "2": [],
  "3": ["1"],
  "4": ["3"],
  "5": ["4"],
  "6": ["2", "4"],
  "7": ["5", "6"],
  "8": ["7"],
  "9": ["8"],
  "10": ["9"],
  "11": ["10"],
  "12": ["11"],
  "13": ["11"],
  "14": ["12", "13"],
  "15": ["11"],
  "16": ["14", "15"],
  "17": ["16"],
  "18": ["16"],
  "19": ["16"],
  "20": ["17", "18", "19"],
  "21": ["20"],
  "22": ["21"],
  "23": ["22"]
}
```

## Notes

- **Four PRs.**
  - The first stands alone. Nodes keep today's targets, but every connection is booked from one ledger, and
    a refusal pauses the fleet.
  - The second carries the healthy share. Its validation runs come before it merges, because they show
    whether `main` still overloads at 250 a second.
  - The third carries one pool, whole, in one PR. It lands before the 1.32 release, and before the start
    limit's rule, which is set against the waits that one pool gives.
  - The fourth is small: a wrong count of free connections corrects itself. It lands before the 1.32 release too.
- **The operator provides the environment.** The ledger's table, its permissions, the quota permission and
  the open-file limit are the operator's to provide. The engine documents them (task 17.4) and warns when
  one is missing. No task changes a platform definition.
- **What this plan waits on.**
  - Approval of the two new dependencies (tasks 2 and 10.2).
  - Rulings on the design's decisions. A ruling that changes the design amends the spec before the task it
    touches starts:
    - Decision 1 → task 11.6;
    - Decision 2 → task 15.3;
    - Decision 3 → task 13.3;
    - Decision 4 → task 10.3;
    - Decision 5 → task 11;
    - Decision 6 → tasks 4 and 7;
    - Decision 7 → task 1.1, whose measurement decides it;
    - Decisions 8, 9 and 10 → tasks 22.1 and 22.2;
    - Decision 11 → task 22.9;
    - Decision 12 → task 22.7;
    - Decision 13 → task 22.10;
    - Decision 14 → task 22.11.
- **Load-driven admission.** Its validation runs wait on this plan's second PR, because a fixed pool decides
  where `main` overloads.
- **Changie fragments.** Each fragment's body is one sentence of 8 to 180 characters.
- **Boundaries.** `tokeira-kernel`, `tokeira-chasm` and the platform definitions are not touched. Task 22.10
  changes only the alert and dashboard files shipped beside them.
  No Temporal behaviour is involved. Build with `--locked`. Only tasks 2 and 10.2 change `Cargo.lock`.
