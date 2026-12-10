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
  - Its validation runs (task 19) use this PR's build and finish before it merges.
- **Third PR (tasks 22–23): platform definitions.** They add the quota permission, the ledger's batch read
  and the open-file limit. This PR stands alone and may land at any point. Without it, the engine cannot
  read the quota and uses 10,000, and a low open-file limit holds a node below its fair share. Both warn.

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

- [ ] 2. The Service Quotas client
  - Add `aws-sdk-servicequotas` to `tokeira-storage`, under its `dsql` feature, as the design names it. This
    waits on approval of the design's new dependencies.
  - Commit `Cargo.lock` in the same commit. Check `git status` and a `--locked` build before committing.
  - _Requirements: 2.1_

- [ ] 3. The ledger's rate policy
  - The policy lives in `crates/tokeira-storage/src/dsql/ledger/policy.rs`, and its property tests in
    `ledger/policy_tests.rs`. It reads no clock and does no I/O: the time and the items' state are
    arguments.
  - [ ] 3.1 Property test: Property 5 — the learned rate never exceeds its start
    - Generate sequences of `53400` refusals and elapsed times. Assert that:
      - the rate and burst never exceed 90 a second and 900;
      - a refusal raises the level by one, at most once a second, and the rate and burst never fall below
        one a second and 10 connections;
      - the level falls by one only after `LEVEL_RECOVERY` with no `53400`.
    - Tag: `// Feature: dsql-healthy-connections, Property 5: The learned rate never exceeds its start`
    - _Requirements: 2.10, 2.11, 2.12_
  - [ ] 3.2 Property test: Property 6 — the fleet stays within the learned rate
    - Generate several nodes that agree on the time, and any interleaving of their admission requests at
      any priority against one rate item. Assert that in every window of length W, the admissions number at
      most `learned rate × W + open burst`.
    - Tag: `// Feature: dsql-healthy-connections, Property 6: The fleet stays within the learned rate`
    - _Requirements: 5.1, 5.4, 5.5_
  - [ ] 3.3 Property test: Property 7 — lower priorities leave headroom
    - For any rate item, assert that a `Refill` admission leaves at least a tenth of the open burst and a
      `Rotation` admission at least half, and that a `Needed` admission is granted whenever the learned rate
      allows one.
    - Tag: `// Feature: dsql-healthy-connections, Property 7: Lower priorities leave headroom`
    - _Requirements: 8.1, 8.2, 8.3_
  - [ ] 3.4 Property test: Property 8 — nodes waiting at one priority take turns
    - Generate two nodes that ask continuously at one priority, each with at most one booking at a time, and
      the order in which the store applies their updates. Assert that over any window their admissions
      differ by at most two.
    - Tag: `// Feature: dsql-healthy-connections, Property 8: Nodes waiting at one priority take turns`
    - _Requirements: 8.4_
  - [ ] 3.5 Property test: Property 14 — a refusal pauses the fleet, and one probe ends the pause
    - Generate refusals (`53400`, `53300`, and failures before DSQL answers), probe outcomes (connected,
      refused, timed out, failed before DSQL answered, the probing node gone) and elapsed times. Assert that:
      - only a `53400` or `53300` starts or extends a pause, and nothing shortens one;
      - no admission is granted during a pause, and at most one probe is in flight;
      - each pause after a refused probe is twice the last, up to 30 s;
      - a probe that times out or fails before DSQL answers passes to the next node that asks, without
        doubling the pause, and a probe whose node is gone passes after `PROBE_TIMEOUT`;
      - after a probe connects, the bucket is empty and the burst is at its first step.
    - Tag: `// Feature: dsql-healthy-connections, Property 14: A refusal pauses the fleet, and one probe ends the pause`
    - _Requirements: 7.1, 7.2, 7.3, 7.4, 7.5_
  - [ ] 3.6 Property test: Property 15 — after a quiet second, the burst reopens in steps
    - Generate admission histories that include a quiet second, or that start with no rate item. Assert that:
      - at most `FIRST_STEP` admissions follow at once;
      - each later step opens only after the step before was admitted without a refusal;
      - a refusal or a quiet second sets the step back to the first.
    - Tag: `// Feature: dsql-healthy-connections, Property 15: After a quiet second, the burst reopens in steps`
    - _Requirements: 7.6_
  - [ ] 3.7 Implement the rate policy
    - `Priority`, `Refusal`, the rate item's state as the design's data model lists it, and the rate
      constants.
    - Admission: the generic cell rate algorithm on `tat_us`, at one interval of the learned rate per
      admission. Each priority has its own tolerance and lead. The update carries two more conditions: no
      pause or probe is under way, and `level` and `step` are those the node computed with.
    - Refusals, the pause and probe, the stepped burst and the learned level.
    - _Requirements: 2.10, 2.11, 2.12, 5.4, 5.5, 7.1, 7.2, 7.3, 7.4, 7.5, 7.6, 8.1, 8.2, 8.3, 8.4_

- [ ] 4. The ledger's count policy
  - [ ] 4.1 Property test: Property 3 — the limit in use follows the latest successful read
    - Generate sequences of quota reads, each a cluster's value, an account's value with no cluster value,
      or a failure. Assert that:
      - the limit is 10,000 until a read succeeds;
      - after that, it is the latest successful read, preferring the cluster's value;
      - exactly one warning is logged per run of failures.
    - Tag: `// Feature: dsql-healthy-connections, Property 3: The limit in use follows the latest successful read`
    - _Requirements: 2.1, 2.2, 2.3, 2.4, 2.5_
  - [ ] 4.2 Property test: Property 4 — the ceiling stays within nine tenths and moves as refusals say
    - Generate sequences of limits, `53300` refusals with the fleet's held count, and elapsed times. Assert
      that:
      - the ceiling never exceeds nine tenths of the limit in use;
      - a refusal below the ceiling sets the ceiling to the held count;
      - the ceiling rises only after `CEILING_RECOVERY` with no `53300`, by at most one step each time.
    - Tag: `// Feature: dsql-healthy-connections, Property 4: The ceiling stays within nine tenths and moves as refusals say`
    - _Requirements: 2.7, 2.8, 2.9_
  - [ ] 4.3 Property test: Property 9 — the fleet stays within the ceiling
    - Generate growths, give-backs, lapses and ceiling changes. Include processes that stop between taking
      room and recording it. Assert the property's three clauses after every step.
    - Tag: `// Feature: dsql-healthy-connections, Property 9: The fleet stays within the ceiling`
    - _Requirements: 3.5, 5.6, 5.7_
  - [ ] 4.4 Property test: Property 10 — every node reaches its fair share
    - Generate fleets in which one node holds less than its fair share. Assert that within three refresh
      intervals after other nodes hold unused connections above their fair share, the refresh decisions
      let the node take room up to its fair share.
    - Tag: `// Feature: dsql-healthy-connections, Property 10: Every node reaches its fair share`
    - _Requirements: 3.1, 3.3_
  - [ ] 4.5 Property test: Property 11 — demand moves only spare connections
    - Generate fleet states: allocations, held, in use, callers waiting, recent peaks, the `short_until_us`
      and `want_until_us` marks and `unallocated`. Assert the property's four clauses for every node's
      decision.
    - Tag: `// Feature: dsql-healthy-connections, Property 11: Demand moves only spare connections`
    - _Requirements: 3.2, 3.4, 3.6, 3.7_
  - [ ] 4.6 Property test: Property 12 — a lapsed entry's room returns once
    - Generate interleavings of several nodes sweeping the same lapsed entry, each sweep conditional on the
      entry's expiry. Assert that its allocation is added to `unallocated` exactly once.
    - Tag: `// Feature: dsql-healthy-connections, Property 12: A lapsed entry's room returns once`
    - _Requirements: 5.6_
  - [ ] 4.7 Property test: Property 13 — out of reach, a node keeps to its share
    - Generate store outages, with and without an earlier read, and the connections opened during them.
      Assert that:
      - a node that has read the fleet admits no more than its fair share of the learned rate and burst,
        within its last allocation;
      - a node that never read it admits none;
      - when the store answers, the rate item is charged one interval for each connection opened.
    - Tag: `// Feature: dsql-healthy-connections, Property 13: Out of reach, a node keeps to its share`
    - _Requirements: 6.1, 6.2, 6.3, 6.4_
  - [ ] 4.8 Property test: Property 24 — item writes stay under DynamoDB's per-item limit
    - Generate fleet sizes from 1 to 1,000 nodes and any demand. From the refresh interval, the learned rate
      and four attempts per admission, assert that each item's writes stay under 1,000 a second.
    - Tag: `// Feature: dsql-healthy-connections, Property 24: Item writes stay under DynamoDB's per-item limit`
    - _Requirements: 5.9_
  - [ ] 4.9 Implement the count policy
    - The count and shard items' state, `LimitSource`, `LedgerView`, `NodeUse` and the remaining constants.
    - The limit in use and its warning; the ceiling's fall on `53300` and its stepped rise.
    - The fair share, and the refresh table's decisions: take room, mark short or wanting, give back.
    - The refresh interval, the lapse and lapse detection.
    - The out-of-reach limiter, at the node's fair share of the learned rate and burst and within its last
      allocation, and the charge when the store answers again.
    - _Requirements: 2.1, 2.2, 2.3, 2.4, 2.5, 2.7, 2.8, 2.9, 3.1, 3.2, 3.3, 3.4, 3.5, 3.6, 3.7, 5.6, 5.7,
      5.9, 6.1, 6.2, 6.3, 6.4_

- [ ] 5. The ledger's stores
  - [ ] 5.1 Store contract tests
    - In `ledger/store_tests.rs`, write one suite of cases. It runs against `InProcessLedgerStore` in the
      default suite, and against `DynamoDbLedgerStore` on a scratch table under `dsql-integration`. The
      cases:
      - a failed condition changes nothing and returns the item as it was;
      - room is taken only while `unallocated` covers it;
      - only an existing entry is renewed;
      - a lapse sweep removes the entry and returns its allocation in one transaction, and is refused when
        the expiry has changed;
      - a missing rate item reads as level 0, no pause and a quiet second;
      - a missing count item is created as the ceiling less the entries' allocations;
      - one batch read returns the rate item, the count item and the 64 shard items.
    - _Requirements: 5.2, 5.3, 5.6, 5.7_
  - [ ] 5.2 Implement `LedgerStore`, `DynamoDbLedgerStore` and `InProcessLedgerStore`
    - `DynamoDbLedgerStore` works over the table at `infrastructure.dsql.rate_limiter_table`:
      - the rate item keeps the key `dsql_connect_gcra#{endpoint}` and its `tat_us`, so old and new nodes
        share one arrival time during a rolling upgrade;
      - busy and idle updates stay one conditional update with no read first;
      - a refresh reads every item in one `BatchGetItem`;
      - a lapse sweep is one `TransactWriteItems`, and a `TransactionCanceledException` leaves the lapse to
        the next refresh.
    - `InProcessLedgerStore` applies each operation atomically, with the same conditions and results.
    - _Requirements: 5.2, 5.3, 5.6, 5.7, 5.9_

- [ ] 6. The quota reader
  - [ ] 6.1 Example tests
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
  - [ ] 6.2 Implement `QuotaReader` and `ServiceQuotasReader` in `crates/tokeira-storage/src/dsql/quota.rs`
    - _Requirements: 2.1, 2.2, 2.3, 2.4, 2.5_

- [ ] 7. `Ledger`
  - [ ] 7.1 Example tests over `InProcessLedgerStore`, on paused time
    - `admit` waits at most its lead (1 s for `Needed`, 100 ms otherwise), and a node holds at most one
      booking per priority.
    - A failed condition is retried up to four times, and the item it returns corrects the node's view.
    - A probe's result reaches the ledger through `Admission::succeeded` and `Admission::refused`.
    - A store failure past the SDK's retries enters out-of-reach mode, and the store's return leaves it.
    - A node that never read the store opens nothing and warns once, naming the table.
    - The view is published on every refresh and every change.
    - _Requirements: 5.1, 6.2, 6.4, 6.5, 7.4, 7.5_
  - [ ] 7.2 Implement `Ledger` in `ledger/mod.rs`
    - `start`, `view`, `admit`, `refused`, `grow`, `give_back` and `report_use`.
    - The refresh loop: one batch read, the lapse sweeps, the entry's renewal and the refresh table's
      decisions. The quota reads. Out-of-reach mode.
    - The ledger's gauges: the limit (label `source`), the fleet ceiling, the connections the fleet holds,
      the learned rate, the learned burst and `dsql_connection_ledger_unreachable`.
    - The counters: admissions by priority, refusals by SQLSTATE, pauses, and probes by outcome.
    - One log line for each change of the ceiling or the learned rate, naming the new value and what changed
      it.
    - _Requirements: 2.1, 2.2, 2.3, 2.4, 2.5, 5.1, 5.2, 5.3, 5.4, 5.5, 5.6, 5.7, 6.1, 6.2, 6.3, 6.4, 6.5,
      7.1, 7.2, 7.3, 7.4, 7.5, 8.1, 8.2, 8.3, 8.4, 13.3, 13.4, 13.5, 13.6_

- [ ] 8. Both reservoirs book from the ledger
  - [ ] 8.1 Fleet simulations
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
  - [ ] 8.2 Wire the ledger into both reservoirs
    - The refiller asks at `Needed` while callers wait or while the node holds fewer than its starting
      connections, and at `Refill` otherwise.
    - It reports a `53400` or `53300` to the ledger with the node's held count. Nothing else is a refusal: a
      DNS failure, a transport error or a timeout frees the attempt's place, and the next admission tries
      again. Its exponential backoff goes.
    - The fixed in-flight limit of 8 becomes a semaphore the size of the learned burst. A probe's connect is
      bounded by `PROBE_TIMEOUT`.
    - Each reservoir takes room for its target through `grow`, and gives room back through `give_back` as it
      retires connections.
    - `EmbeddedReservoir` books from a `Ledger` over `InProcessLedgerStore`.
    - `DsqlStore::connect` builds the `Ledger` from `config.coordination`. The tests' database-URL path uses
      `InProcessLedgerStore`.
    - Remove `distributed_bucket.rs`, its tests and `connection_coordinator.rs`. Update `scenario_tests.rs`
      and `tests/dsql_reservoir_live.rs`.
    - Every connect still mints its token from the one shared credential cache.
    - _Requirements: 5.1, 5.2, 5.3, 5.5, 5.8, 7.1, 7.7, 8.1_

- [ ] 9. Checkpoint: first PR green
  - Run the §10.4 bar. Add a hand-written `changed` changie fragment: a refusal from DSQL now pauses every
    node's new connections until one probe connects.
  - Tick tasks 1–9 with DONE records in this PR.

- [ ] 10. Process limits
  - [ ] 10.1 Property test: Property 21 — process limits are respected
    - Generate open-file limits, memory limits, other use, per-connection costs and held counts. Assert the
      property's three clauses.
    - Tag: `// Feature: dsql-healthy-connections, Property 21: Process limits are respected`
    - _Requirements: 4.1, 4.2, 4.4, 4.6, 4.7_
  - [ ] 10.2 Add `rustix`'s `process` feature to `tokeira-storage`
    - `rustix` 1 is already in the lockfile, but check `git status` and a `--locked` build before
      committing. This waits on approval of the design's new dependencies.
    - _Requirements: 4.1_
  - [ ] 10.3 Implement `ProcessLimits` in `crates/tokeira-storage/src/dsql/process_limits.rs`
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

- [ ] 11. One reservoir
  - [ ] 11.1 Property test: Property 17 — replacement runs at an even pace, replacement first
    - With a fake connection factory, generate held counts and admission outcomes. Assert that turns are
      `LIFETIME / H` apart, that each replacement is in the ready stack before the old connection is retired,
      and that a refused turn retires nothing.
    - Tag: `// Feature: dsql-healthy-connections, Property 17: Replacement runs at an even pace, replacement first`
    - _Requirements: 9.1, 9.2, 9.3_
  - [ ] 11.2 Property test: Property 18 — no connection is handed out too old
    - Generate connection histories. Assert that no checkout returns a connection older than 54 min 15 s,
      and that every connection is retired by then, whether or not a replacement was admitted.
    - Tag: `// Feature: dsql-healthy-connections, Property 18: No connection is handed out too old`
    - _Requirements: 9.4, 9.5_
  - [ ] 11.3 Property test: Property 19 — dead idle connections leave
    - With a fake factory whose server can close connections, generate ready sets and checkouts. Assert the
      property's four clauses.
    - Tag: `// Feature: dsql-healthy-connections, Property 19: Dead idle connections leave`
    - _Requirements: 10.1, 10.2, 10.5_
  - [ ] 11.4 Property test: Property 20 — a caller giving up never costs a connection
    - Drop the operation's future at every point of an exchange: during `BEGIN`, a statement and a commit.
      Generate settles that succeed, fail, or pass `SETTLE_TIMEOUT`. Assert that the connection returns to
      service, or is retired only because settling failed or timed out.
    - Tag: `// Feature: dsql-healthy-connections, Property 20: A caller giving up never costs a connection`
    - _Requirements: 10.3, 10.4_
  - [ ] 11.5 Property test: Property 22 — serving starts with one connection per class
    - Generate connect timings. Assert that serving begins at the earlier of five connections held and 30 s,
      and that the refiller keeps filling afterwards.
    - Tag: `// Feature: dsql-healthy-connections, Property 22: Serving starts with one connection per class`
    - _Requirements: 11.1, 11.2, 11.3_
  - [ ] 11.6 Implement the one reservoir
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

- [ ] 12. Demand moves connections
  - [ ] 12.1 Fleet simulations
    - At ten and at a hundred nodes, some of them held below their fair share by process limits, assert
      Properties 9, 10, 11, 17 and 22, one test each:
      - Tag: `// Feature: dsql-healthy-connections, Property 9: The fleet stays within the ceiling`
      - Tag: `// Feature: dsql-healthy-connections, Property 10: Every node reaches its fair share`
      - Tag: `// Feature: dsql-healthy-connections, Property 11: Demand moves only spare connections`
      - Tag: `// Feature: dsql-healthy-connections, Property 17: Replacement runs at an even pace, replacement first`
      - Tag: `// Feature: dsql-healthy-connections, Property 22: Serving starts with one connection per class`
    - _Requirements: 3.1, 3.2, 3.3, 3.4, 3.5, 3.6, 3.7, 5.6, 5.7, 9.1, 11.1_
  - [ ] 12.2 Wire demand into the reservoir
    - The reservoir reports its use to the ledger: held, in use, callers waiting at each priority, and the
      recent peak over `PEAK_WINDOW`.
    - The refresh loop's decisions reach the sizer as the node's allocation.
    - To give room back, the reservoir retires that many idle connections first, then returns the room. It
      never retires a connection in use, and never gives one back for being idle.
    - The node's gauges: `dsql_connections_fair_share`, `dsql_connections_allocation`,
      `dsql_connections_held` with label `limited_by`, and `dsql_connections_in_use`. One log line for each
      change of the fair share.
    - _Requirements: 3.1, 3.2, 3.3, 3.4, 3.5, 3.6, 3.7, 13.1, 13.2, 13.6_

- [ ] 13. Class admission
  - [ ] 13.1 Property test: Property 23 — classes never wait beside a free connection
    - Generate interleavings of acquires and releases across classes, with changing peaks and held counts.
      Assert the property's three clauses.
    - Tag: `// Feature: dsql-healthy-connections, Property 23: Classes never wait beside a free connection`
    - _Requirements: 12.1, 12.2, 12.3, 12.4, 12.5_
  - [ ] 13.2 Implement `ClassAdmission` in `crates/tokeira-storage/src/dsql/connection.rs`
    - It replaces `ClassBudgets` and `default_allocations`. Reserves are `max(1, recent peak)` for `commit`
      and `control`, and waiters wake in arrival order, control first, then commit, then the rest.
    - An operation holds at most one admission. Find every caller that acquires a second admission while it
      holds one, and make it run on the connection it holds.
    - Report each class's reserve, connections in use and wait on the existing class metrics. Load-driven
      admission keeps reading the wait.
    - _Requirements: 12.1, 12.2, 12.3, 12.4, 12.5, 12.6_
  - [ ] 13.3 Size `commit_concurrency_ceiling` from the process limits
    - It becomes the process limits' maximum at startup, capped by the fleet ceiling, and stays fixed for
      the director's life (Decision 3). `tokeira-runtime`'s `lane.rs` reads it once. Update
      `tests/dsql_lane_concurrency.rs`.
    - _Requirements: 12.2_

- [ ] 14. The director and the engine
  - Remove `apply_connection_budget` and `ConnectionBudget`. `reservoir_target()` reports the sizer's
    target, and `ready_connections()` is unchanged.
  - In `crates/tokeira-engine/src/lib.rs`, build `ProcessLimits` and the `Ledger` for `tokeirad` and the
    embedded engine, and pass them to `Reservoir::start`. A process too small to start fails with the error
    from `ProcessLimits`.
  - _Requirements: 1.5, 4.7, 5.2, 5.3, 11.1_

- [ ] 15. Settings and directives lose their effect
  - [ ] 15.1 Property test: Property 1 — settings have no effect
    - In `tokeira-config`, generate configurations that set any of the retired keys to any values. Assert
      that each loads, builds the same pool as with the keys absent, and logs one warning per key set.
    - Tag: `// Feature: dsql-healthy-connections, Property 1: Settings have no effect`
    - _Requirements: 1.1, 1.2, 1.3, 1.4_
  - [ ] 15.2 Property test: Property 2 — directives have no effect
    - In `tokeira-runtime`'s membership, generate sequences of connection budget directives. Assert that the
      node's allocation, target and class admission are what they would be with none.
    - Tag: `// Feature: dsql-healthy-connections, Property 2: Directives have no effect`
    - _Requirements: 1.5_
  - [ ] 15.3 Retire the settings
    - Each key below becomes an `Option`, defaulting to `None`. At load, each one set logs one warning naming
      it, then is dropped:
      - `capacity.dsql`: `max_connections`, `connection_rate_per_second`, `burst_capacity`;
      - the controller's `dsql_connection_rate_budget`, `dsql_connection_capacity_budget`,
        `budget_interval_secs` and `membership.budget_directive_validity_secs` (Decision 2);
      - the embedded engine's four `limits` fields. Their range checks go.
    - `DsqlPoolConfig` loses `connection_rate_per_second` and `burst_capacity`. Update every test that sets
      a removed field.
    - _Requirements: 1.1, 1.2, 1.3, 1.4_
  - [ ] 15.4 Retire the directive
    - Remove the controller's budget loop and `compute_connection_budget`. The controller no longer sends
      `ConnectionBudgetDirective`.
    - In `controller.proto`, document the message as no longer sent, and keep it so mixed versions still
      decode each other. Regenerate the checked-in bindings.
    - `tokeira-runtime`'s `membership.rs` drops its `apply_connection_budget` calls, and logs a directive it
      receives at debug level.
    - _Requirements: 1.5_

- [ ] 16. Checkpoint: second PR's code green
  - Run the §10.4 bar.

- [ ] 17. Documentation and the sibling specs
  - [ ] 17.1 The configuration documents
    - `config.example.toml`, [015-configuration](../../../docs/architecture/015-configuration.md) and
      `crates/tokeira-config/src/documentation.rs` drop `[capacity.dsql]`.
    - Regenerate the configuration reference with `cargo run -p compatibility-docs -- write`, and check it
      with `-- check`.
    - _Requirements: 1.2, 1.3, 1.4_
  - [ ] 17.2 Connection management
    - Rewrite [060-connection-management](../../../docs/architecture/060-connection-management.md) to the
      delivered design: the ledger in place of the rate limiter, fleet capacity, the admission path,
      startup, the embedded engine, lifetimes, liveness, settling, demand, process limits and metrics.
    - _Requirements: 13.1, 13.2, 13.3, 13.4, 13.5_
  - [ ] 17.3 The sibling specs' texts
    - Take a §6 snapshot first. Each amended clause names the requirement of this spec that replaces it.
    - [dsql-reservoir-redesign](../dsql-reservoir-redesign/requirements.md):
      - the clauses the requirements' Contract Policy lists;
      - and these, which also name a retired mechanism: 2.1, 2.2 and 3.1 (the first-in, first-out channel);
        4.1, 4.3, 7.1, 7.2, 7.4–7.7, 14.2, 14.7, 15.2 and 15.5 (the rate limiter and its one item); 4.5 and
        12.4 (the refiller's backoff); 4.6 and 11.3 (the lifetime jitter); 9.3 and 12.1 (the class
        semaphore); 12.3 (the fallback gauge); 13.3 (the retirement reasons); 14.3 (a startup failure when
        the table cannot be reached, where Requirement 6.2 waits); and 16.3–16.5 (an unsettled connection
        goes to the settler).
    - [shard-placement-membership](../shard-placement-membership/requirements.md): 1.1.5, 4.3a, 9.1, 9.2 and
      9.3.
    - [managed-embedded-dsql](../managed-embedded-dsql/requirements.md): 6.5–6.12 and the default resource
      envelope.
    - _Requirements: 1.3, 1.4, 1.5_

- [ ] 18. Live tests of the new code
  - Under `dsql-integration`, on an ephemeral cluster and a scratch table:
    - the quota reader against a real account: the account's value, and a cluster's own value or
      `NoSuchResourceException`;
    - a checkout ping, and settles after a caller dropped mid-statement and mid-transaction;
    - two processes sharing one scratch table, driven into a `53400` storm: both pause, one probe goes, and
      the burst reopens in steps;
    - the statement round trips per workflow at a large target, against a target of 50. The ready stack
      should keep them at the warm count.
  - _Requirements: 2.1, 7.1, 7.2, 7.4, 7.5, 7.6, 10.2, 10.3_

- [ ] 19. Validation runs on the second PR's build
  - [ ] 19.1 The load rig at 100 and 250 new workflows a second
    - Run the requirements' evidence steps again. The pass condition is no wait for a read permit while the
      cluster has connections to spare. If latency moves, check per-connection plan caching first.
    - _Requirements: 3.1, 3.2, 12.2_
  - [ ] 19.2 Restart after an overload
    - Measure how long a restarted node takes to recover its shards and listen. If it is still slow, record
      it for a separate defect, as the requirements' notes say.
    - _Requirements: 11.1_

- [ ] 20. Deferral sweep
  - Search code comments for `dsql-healthy-connections`, this plan's task numbers, `distributed_bucket`,
    `DistributedTokenBucket`, `ConnectionCoordinator`, `EmbeddedReservoir`, `ClassBudgets`,
    `default_allocations`, `apply_connection_budget`, `target_ready`, `inflight_limit`, `lifetime_jitter`,
    `FALLBACK_RATE`, and phrases such as "lands with", "deferred to", "until", "later change" and `TODO`.
  - Rewrite stale comments to the delivered behaviour, or remove their deferrals. Keep any remaining
    deferral accurate, naming the work it waits on.
  - List gaps this spec does not close in `## Notes` for a decision.
  - _Requirements: 1.1, 5.5_

- [ ] 21. Checkpoint: second PR ready
  - If tasks 17–20 changed code, run the §10.4 bar again.
  - Add hand-written changie fragments: `changed` for a node that holds its fair share of the cluster's
    connections, and `deprecated` for the connection settings that are now ignored with a warning.
  - Tick tasks 10–21 with DONE records in this PR.

- [ ] 22. Platform definitions
  - [ ] 22.1 EKS (`platforms/eks/helpers.tkd` and `helpers.tkdp`)
    - Grant the engine's role `servicequotas:GetServiceQuota` on `arn:aws:servicequotas:*:*:dsql/L-AA07A0EE`,
      as a fixed-resource inline policy.
    - Add `dynamodb:BatchGetItem` to its grant on the rate limiter table. The ledger reads its items in one
      batch, and today's grant has only `GetItem`, `PutItem` and `UpdateItem`. Check the Service
      Authorization Reference for the actions `TransactWriteItems` needs, and grant any that are missing.
    - Confirm that the node image's container runtime gives the engine a hard open-file limit of at least
      65,536. The engine raises its soft limit to the hard one. If the hard limit is lower, set it.
    - Assert the grants in `platforms/eks/tests/definition.rs`.
    - _Requirements: 2.6, 4.8, 5.2_
  - [ ] 22.2 Compose
    - Set `ulimits.nofile` to at least 65,536 on the `tokeirad` service, adding the field to
      `tokeira-compose`'s service kind. Compose runs with the operator's own credentials, so it grants
      nothing.
    - _Requirements: 4.8_
  - [ ] 22.3 ECS
    - The ECS platform definition is advanced outside this repository. Hand its owners the same two grants
      for the engine's task role, and a `nofile` ulimit of at least 65,536 on its task definition.
    - _Requirements: 2.6, 4.8_
  - If any of these needs a change to a platform framework crate, stop and propose the smallest shape for
    approval first.

- [ ] 23. Checkpoint: third PR green
  - Run the §10.4 bar. Add a hand-written `changed` changie fragment: the platform definitions let the
    engine read its cluster's connection quota and hold a large number of connections.
  - Tick tasks 22–23 with DONE records in this PR.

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
  "22": [],
  "23": ["22"]
}
```

## Notes

- **Three PRs.**
  - The first stands alone. Nodes keep today's targets, but every connection is booked from one ledger, and
    a refusal pauses the fleet.
  - The second carries the healthy share. Its validation runs come before it merges, because they show
    whether `main` still overloads at 250 a second.
  - The third may land at any point.
- **What this plan waits on.**
  - Approval of the two new dependencies (tasks 2 and 10.2).
  - Rulings on the design's seven decisions. A ruling that changes the design amends the spec before the
    task it touches starts:
    - Decision 1 → task 11.6;
    - Decision 2 → task 15.3;
    - Decision 3 → task 13.3;
    - Decision 4 → task 10.3;
    - Decision 5 → task 11;
    - Decision 6 → tasks 4 and 7;
    - Decision 7 → task 1.1, whose measurement decides it.
- **Gaps in the spec this plan found.**
  - The design's platform section grants only the quota read. The ledger's batch read also needs
    `dynamodb:BatchGetItem`, which today's grants lack. Task 22.1 adds it, and the design should name it.
  - The requirements' table of replaced sibling clauses misses some clauses of dsql-reservoir-redesign. Task
    17.3 lists them, and the table should too. One is a change of behaviour, not only of names: that spec's
    14.3 fails startup when the rate limiter table cannot be reached, where this spec's Requirement 6.2 waits
    and warns.
- **Load-driven admission.** Its validation runs wait on this plan's second PR, because a fixed pool decides
  where `main` overloads.
- **Changie fragments.** Each fragment's body is one sentence of 8 to 180 characters.
- **Boundaries.** `tokeira-kernel` and `tokeira-chasm` are not touched, and no platform framework crate is.
  No Temporal behaviour is involved. Build with `--locked`. Only tasks 2 and 10.2 change `Cargo.lock`.
