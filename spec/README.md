# Tokeira TLA+ Specs

This directory is the beginning of a **small, readable, executable specification stack** for Tokeira.

The goal is not to formalize everything at once.
The goal is to formalize the parts of the system where concurrency, retries, stale routing, batching, or failure could violate durable-execution semantics.

For the first pass, the focus is intentionally narrow:

- model the **semantic contract** of a workflow run,
- relate that contract directly to `tokeira-kernel`,
- make the spec readable by engineers who are new to TLA+.

## What is in this directory

```text
spec/
  README.md
  refinement/
    kernel.md
  tla/
    00_execution_contract.tla
    00_execution_contract.cfg
    30_bundle_lease.tla
    30_bundle_lease.cfg
    30_bundle_lease_for_update.cfg
    31_one_way_lease.tla
    31_one_way_lease.cfg
    31_one_way_lease_next.cfg
    40_dispatch_handoff.tla
    40_dispatch_handoff.cfg
    40_dispatch_handoff_order.cfg
    40_dispatch_handoff_migration.cfg
    40_dispatch_handoff_stale_rows.cfg
    41_dispatch_repair.tla
    41_dispatch_repair.cfg
    41_dispatch_repair_pages.cfg
    42_outbound_discovery.tla
    42_outbound_discovery.cfg
    42_outbound_discovery_one_home.cfg
    42_outbound_discovery_rests.cfg
    42_outbound_discovery_rests_one_home.cfg
    43_activity_timeouts.tla
    43_activity_timeouts.cfg
    43_activity_timeouts_no_replays.cfg
    43_activity_timeouts_schedule_to_start.cfg
    50_connection_turns.tla
    50_connection_turns_two.cfg
    50_connection_turns_aging.cfg
    50_connection_turns_line.cfg
    51_connection_allocation.tla
    51_connection_allocation.cfg
    51_connection_allocation_three.cfg
    52_connection_line.tla
    52_connection_line.cfg
    52_connection_line_short.cfg
    negative/
      30_bundle_lease_*.cfg
      31_one_way_lease_*.cfg
      40_dispatch_handoff_*.cfg
      41_dispatch_repair_restart_slices.cfg
      41_dispatch_repair_retained_retry.cfg
      41_dispatch_repair_skips_deletes.cfg
      42_outbound_discovery_continue.cfg
      42_outbound_discovery_forgotten_wake.cfg
      42_outbound_discovery_full_sweeps.cfg
      42_outbound_discovery_reset.cfg
      42_outbound_discovery_woken_first.cfg
      43_activity_timeouts_*.cfg
      50_connection_turns_*.cfg
      51_connection_allocation_*.cfg
      52_connection_line_*.cfg
```

### `refinement/kernel.md`

This is the bridge between the specification and the Rust code.
It explains:

- which parts of the system the kernel owns,
- which parts belong to storage/runtime/projection instead,
- how abstract spec variables map onto Rust types,
- how to evolve the kernel and the spec together.

### `tla/00_execution_contract.tla`

This is the first executable TLA+ model.
It intentionally models a **small semantic subset** of Tokeira:

- `Start`
- `Signal`
- `WorkflowTaskStarted`
- `WorkflowTaskCompleted`
- `ActivityResolved`
- `TimerDue`

It models the behavior of **a single workflow run**.
That is deliberate.
It keeps the first spec readable and lets us pin down the kernel's semantic contract before we add storage fencing, current-run pointers, bundle leases, broker reservations, or projection prefixes.

### `tla/00_execution_contract.cfg`

This is the TLC model configuration for the first spec.
It gives the constants small finite values so TLC can exhaustively explore the state space.

### `tla/30_bundle_lease.tla`

This models how a bundle's lease fences writes on Aurora DSQL, which takes no locks.
DSQL adjudicates conflicts at commit time, and of two conflicting transactions, whichever commits last fails.
The model encodes AWS's conflict rules between key writes, updates of non-key columns, `SELECT ... FOR UPDATE` and `SELECT ... FOR KEY SHARE`.
A plain `SELECT` never conflicts.

The protocol it checks:

- `epoch` is a key column, through a unique index on `(shard_id, epoch)`;
- every run commit, creation and deletion reads the lease row `FOR KEY SHARE` in its own transaction and checks owner and epoch;
- only an acquisition or a release writes `epoch`. Renewal updates the real expiry and the address without `FOR UPDATE`;
- an owner whose lease has expired by its own clock stops starting commits.

It checks that no run write commits unless its node owns the lease at the epoch it checked (`NoStaleOwnerCommit`).
It checks that renewals and the owner's other commits never abort the owner's commits (`NoSpuriousAbort`).
And it checks that an expired lease is eventually taken over, renewed or released (`LapsedLeaseResolves`).

The last property depends on the owner stopping at its expiry.
Under DSQL's rule, a fenced commit that lands first aborts a concurrent takeover, so an owner that keeps committing can starve every takeover.
Safety never depends on the owner stopping; failover does.

| Configuration | What it exercises | Expected |
|---|---|---|
| `30_bundle_lease.cfg` | the protocol above: two nodes, two runs, three epochs | pass |
| `30_bundle_lease_for_update.cfg` | run writes that read the lease `FOR UPDATE`, with `NoSpuriousAbort` unchecked | pass: safe, but contended |
| `negative/30_bundle_lease_plain_read.cfg` | a plain read of the epoch inside the commit | `NoStaleOwnerCommit` fails |
| `negative/30_bundle_lease_separate_check.cfg` | the epoch checked in its own transaction before the commit | `NoStaleOwnerCommit` fails |
| `negative/30_bundle_lease_epoch_not_key.cfg` | `epoch` outside any unique index | `NoStaleOwnerCommit` fails |
| `negative/30_bundle_lease_renew_for_update.cfg` | renewal that reads the lease `FOR UPDATE` | `NoSpuriousAbort` fails |
| `negative/30_bundle_lease_commit_for_update.cfg` | run writes that read the lease `FOR UPDATE` | `NoSpuriousAbort` fails |
| `negative/30_bundle_lease_no_self_fence.cfg` | an owner that keeps committing after its lease expires | `LapsedLeaseResolves` fails |

The address is outside the model. Like the real expiry it is outside the unique key, so renewing it cannot change the fence.

The conflict rules the model takes from AWS's documentation are also checked on a real cluster, through Tokeira's own SQLx client, by `crates/tokeira-storage/tests/dsql_lease_fence.rs`.
Each of its ten cases runs two transactions on one lease row in a fixed interleaving and checks which commit DSQL refuses.

| Rule the model assumes | Live case | DSQL's answer |
|---|---|---|
| `FOR KEY SHARE` reads don't conflict | two fenced run commits | both commit |
| an update of non-key columns doesn't conflict with `FOR KEY SHARE` | a renewal and a fenced run commit, in each order | both commit |
| a write of a key column conflicts with `FOR KEY SHARE` | a takeover and a fenced run commit, in each order | the later commit is refused |
| `FOR UPDATE` conflicts with `FOR KEY SHARE` | a renewal that reads `FOR UPDATE` and a fenced run commit, in each order | the later commit is refused |
| only a key column's change fences | a change of owner alone, then a fenced run commit | both commit |
| `epoch` fences only through a unique index | a takeover on a lease keyed on `shard_id` alone, then a fenced run commit | both commit |
| a plain read never conflicts | a takeover, then a run commit that read the epoch plainly | both commit |

The `FOR UPDATE` cases are the live counterpart of `negative/30_bundle_lease_renew_for_update.cfg`, the lease keyed on `shard_id` of `negative/30_bundle_lease_epoch_not_key.cfg`, and the plain read of `negative/30_bundle_lease_plain_read.cfg`.
The suite creates its own probe tables and needs no migrations; run it under the `dsql-live` profile ([docs/testing/dsql-live-suites.md](../docs/testing/dsql-live-suites.md)).

### `tla/31_one_way_lease.tla`

This models how a shard moves to a new release once and never back, while processes of 0.9.1 still run on the same store.
0.9.1 can't read everything that the new release stores.
So once a node of the new release has held a shard, no process of 0.9.1 may take the shard or write to its runs again.
0.9.1 can't be changed, so the rows that it reads have to keep it out.

The protocol it checks:

- the new release writes a lease in a marked form: the expiry that 0.9.1 reads never passes, and the real one sits in a column of its own;
- a release leaves an owner name that no process has, so 0.9.1 sees neither a free lease nor one of its own;
- a lease is marked only once the ledger of migrations is complete, and from then on 0.9.1 refuses to start;
- the step that completes the ledger also marks both ownership claims, so a process of 0.9.1 that checked the ledger earlier never gets one;
- that step is refused while another process holds a claim, and for 5 minutes after a claim expired without a release;
- a process that takes over such a claim doesn't release its own during those 5 minutes, but leaves it to expire if it stops, so the next process waits as well;
- a renewal of a claim keeps the form that the row has when it is written.

The mark on the lease isn't enough alone.
A process of 0.9.1 without a controller releases every lease under the owner and epoch that it reads, and writes to runs without a fence.
Only its claim keeps it out.

It checks that no process of 0.9.1 changes a marked lease or claim (`NoOldChangeOfMark`), and that none of its writes lands on a run while the shard's lease is marked (`NoOldWriteAfterMove`).
It checks that a mark means a complete ledger (`LedgerBeforeMark`), and that no process of 0.9.1 gets a claim once the ledger is complete (`NoOldStartAfterRecord`).
And it checks that a marked lease that is free or has lapsed is taken in the end, while a process of the new release runs (`MovedShardIsServed`).

The last property needs weak fairness for the new release's attempts to take the lease.
For a process that runs alone it also needs its attempts at the claim, and time that passes for a claim that nobody renews.
It asks nothing of 0.9.1.

The model has one shard, its two claims and one process of each kind.
Processes crash and start again without limit, and the number of epochs has no bound; the module says how that stays finite.
Two processes of any one kind break none of the invariants either.
Two processes of the new release that run alone want the same claim, though: if new ones keep starting for ever, and each takes the claim and ends before it serves, the shard can stay unserved.
It takes the 5 minutes as given: that long after its claim expired, a process of 0.9.1 has no write left to land.
DSQL's conflicts, which `30_bundle_lease.tla` covers, are outside the model, and so is what two processes of the new release do to each other.

The upgrade after that begins with a release that writes the marked form itself, under a lower version.
Its own statements then keep it from a shard that has moved: it takes a lease or a claim only at or below its version.
`31_one_way_lease_next.cfg` checks the same rules for that pair.

| Configuration | What it exercises | Expected |
|---|---|---|
| `31_one_way_lease.cfg` | the protocol above | pass |
| `31_one_way_lease_next.cfg` | the upgrade after that, from a release that marks its own takes with a lower version | pass |
| `negative/31_one_way_lease_release_clears_owner.cfg` | a release that clears the owner | `NoOldChangeOfMark` fails |
| `negative/31_one_way_lease_expiry_passes.cfg` | a marked lease whose expiry 0.9.1 sees pass | `NoOldChangeOfMark` fails |
| `negative/31_one_way_lease_mark_before_ledger.cfg` | a take that marks the lease before the ledger is complete | `LedgerBeforeMark` fails |
| `negative/31_one_way_lease_claims_unmarked.cfg` | a complete ledger with the claims left unmarked | `NoOldStartAfterRecord` fails |
| `negative/31_one_way_lease_beside_held_claim.cfg` | the ledger completed while another process holds its claim | `NoOldWriteAfterMove` fails |
| `negative/31_one_way_lease_no_settling.cfg` | the ledger completed as soon as such a claim has expired | `NoOldWriteAfterMove` fails |
| `negative/31_one_way_lease_early_release.cfg` | a claim taken over from an expired one and released before its 5 minutes are over | `NoOldWriteAfterMove` fails |
| `negative/31_one_way_lease_old_form_renewal.cfg` | a claim's renewal that writes 0.9.1's form after the marks | `NoOldStartAfterRecord` fails |
| `negative/31_one_way_lease_release_keeps_name.cfg` | a lease of 0.9.1 freed under its owner's name | `NoOldChangeOfMark` fails |
| `negative/31_one_way_lease_next_takes_higher.cfg` | in the upgrade after that, the release before takes a free lease of a higher version | `NoOldChangeOfMark` fails |

A broken rule can fail other properties too, so each negative lists only its target.

The steps of 0.9.1 are its code at tag `v0.9.1`.
For the new release, the table names the functions that take each step; the marked form is what the protocol adds to them.
Code anchors below are in `crates/tokeira-storage/src/dsql/` and, where stated, in `crates/tokeira-engine/src/`.

| Action | Code |
|---|---|
| `OldNodeStarts`, `OldAloneChecks` | engine `lib.rs`: `check_distributed_schema`, and `apply_embedded_schema` for an embedded engine |
| `OldNodeTakes`, `OldNodeRefreshes`, `OldNodeRenews`, `OldNodeReleases` | `run_repository/leases.rs`: `INSERT_LEASE` and `TAKE_OVER_LEASE`, `REFRESH_LEASE`, `RENEW_LEASE`, `RELEASE_LEASE` |
| `OldNodeWrites` | `run_repository/mod.rs`: `check_fence`, in the write's own transaction |
| `OldAloneTakesClaim`, `OldAloneTakesExpiredClaim` | engine `lib.rs`: `take_node_claim`, and `acquire_embedded_ownership` for an embedded engine; `control_lease.rs`: `acquisition_outcome` |
| `OldAloneSettles`, `ClaimSettles` | `control_lease.rs`: `EXPIRED_TAKEOVER_QUIESCENCE`; engine `node_claim.rs`: `after_attempt` |
| `OldAloneRenewsClaim`, `OldAloneReleasesClaim` | `control_lease.rs`: `RENEW_CLAIM_SQL`, `RELEASE_CLAIM_SQL`; engine `node_claim.rs`: `Hold::stop` and `Hold::drained` |
| `OldAloneReadsLease`, `OldAloneReleasesLease`, `OldAloneTakesLease` | engine `lib.rs`: `self_assign_dsql_shards`, and `self_assigned_shard_cleanup` when an embedded engine stops |
| `NewNodeRecords`, `NewAloneRecords` | `migration/online.rs`: `record_prepared`; `control_lease/ownership.rs`: `decide_marks` |
| `NewTakesLease`, `NewNodeRenewsLease`, `NewReleasesLease` | `run_repository/leases.rs`: `try_acquire_bundle`, `renew_bundle`, `relinquish_bundle` |
| `NewAloneFreesLease` | engine `alone.rs` chooses the lease in `take`. Runtime `runtime/membership.rs` checks the version in `take_self_assigned_shard` before release. The model allows a release under another owner's name too, so its safety checks cover more releases than DSQL permits. It cannot establish when a fleet lease becomes available to a process running alone. |
| `NewAloneTakesClaim`, `NewAloneTakesExpiredClaim`, `NewAloneSettles` | engine `lib.rs`: `take_node_claim`, `acquire_embedded_ownership`; `control_lease/ownership.rs`: `decide_take` and `TAKE` |
| `NewAloneRenewsClaim`, `NewAloneReleasesClaim` | `control_lease/ownership.rs`: `RENEW` and `RELEASE`; engine `node_claim.rs`: `Hold::stop` and `Hold::drained` |
| `Marking...` | the functions of the `New...` action with the same ending, in a release with a lower data version |

TLC 1.8.0 and tla-rs 0.24.12 agree on every configuration.

| Configuration | Both checkers |
|---|---|
| `31_one_way_lease.cfg` | Pass; 53,400 distinct states |
| `31_one_way_lease_next.cfg` | Pass; 66,908 distinct states |
| `negative/31_one_way_lease_release_clears_owner.cfg` | `NoOldChangeOfMark` fails |
| `negative/31_one_way_lease_expiry_passes.cfg` | `NoOldChangeOfMark` fails |
| `negative/31_one_way_lease_mark_before_ledger.cfg` | `LedgerBeforeMark` fails |
| `negative/31_one_way_lease_claims_unmarked.cfg` | `NoOldStartAfterRecord` fails |
| `negative/31_one_way_lease_beside_held_claim.cfg` | `NoOldWriteAfterMove` fails |
| `negative/31_one_way_lease_no_settling.cfg` | `NoOldWriteAfterMove` fails |
| `negative/31_one_way_lease_early_release.cfg` | `NoOldWriteAfterMove` fails |
| `negative/31_one_way_lease_old_form_renewal.cfg` | `NoOldStartAfterRecord` fails |
| `negative/31_one_way_lease_release_keeps_name.cfg` | `NoOldChangeOfMark` fails |
| `negative/31_one_way_lease_next_takes_higher.cfg` | `NoOldChangeOfMark` fails |

### `tla/40_dispatch_handoff.tla`

The [activity mapping](refinement/activity-dispatch.md) records concrete slot and
incarnation identity and the boundary between modeled authority and receipt
replay. Replay is observation; its request UUID and response are checked by
executable properties, not by this model.

This models how a scheduled task reaches a worker when dispatch is durable state rather than a message.
The commit that schedules a task also writes a dispatch row.
Queue homes find rows with discovery passes that start at the head of the queue every time.
Claiming a task writes nothing, and the run's start transition, which checks the task's incarnation, is the only fence.
Notifications, broker memory, offers and start replies may all be lost.
The design it checks is the proposed [042-durable-actionable-state](../docs/architecture/042-durable-actionable-state.md).

It is a sibling of `00_execution_contract`, not a refinement of it.
It keeps only the part of a run's state that dispatch depends on, and models the layers around it: storage rows, brokers, pollers and shard ownership.
Activity tasks have the same shape.

It checks, using weak fairness only and none on notifications:

- at most one start commits per incarnation, and never for a stale incarnation;
- a serving shard has exactly the dispatch rows its committed state derives;
- an incarnation that stays wanted, on a queue a compatible poller serves, is eventually started or no longer wanted;
- a sticky incarnation, which only a notification announces, is eventually started or converted into one that discovery can find.

Each configuration exercises one shape, and each file under `negative/` breaks one part of the protocol.
Every negative control must fail: a property that no broken variant violates proves nothing.

| Configuration | What it exercises | Expected |
|---|---|---|
| `40_dispatch_handoff.cfg` | one run, two queue homes that overlap, sticky incarnations | pass |
| `40_dispatch_handoff_order.cfg` | two runs; the head run's routing class has no poller | pass |
| `40_dispatch_handoff_migration.cfg` | writes by an old release, repaired at acquisition | pass |
| `40_dispatch_handoff_stale_rows.cfg` | stale rows left in place, with `RowsAreWanted` unchecked | pass |
| `negative/40_dispatch_handoff_no_incarnation_check.cfg` | a start that doesn't check the incarnation | a start-safety invariant fails |
| `negative/40_dispatch_handoff_bare_limit.cfg` | discovery that reads a fixed window with no paging | `EventuallyResolved` fails |
| `negative/40_dispatch_handoff_durable_cursor.cfg` | discovery that continues after a durable cursor | `EventuallyResolved` fails |
| `negative/40_dispatch_handoff_no_sticky_timeout.cfg` | no sticky schedule-to-start timeout | `StickyConverts` fails |
| `negative/40_dispatch_handoff_reconcile_skips_inserts.cfg` | acquisition that leaves rows missing | `WantedRowsExist` fails |
| `negative/40_dispatch_handoff_reconcile_skips_deletes.cfg` | acquisition that leaves stale rows | `RowsAreWanted` fails |

The stale-rows configuration shows why the two row invariants are separate: a stale dispatch row only costs an offer that the start transition rejects, while a missing one can stop work for ever.

### `tla/41_dispatch_repair.tla`

This concrete companion adds three blocked ordering positions before a serviceable
task, one- and two-row discovery slices, a retained failure retry, and interrupted
acquisition across the NULL/true recovery phases and the complete home-row walk.
Each repair changes at most one run. `abstractRow` holds the acquisition image
while the home is non-serving: intermediate repairs are stuttering steps and
`Activate` is the abstract `Reconcile` step. `NonServingStutters` also checks that
an interrupted repair cannot expose its partial row image. The model uses weak fairness for
protocol actions and a finite `MaxFaults` budget; it assumes no notification delivery.
It does not model competing durable owners or replace the deferred lease fence.

| Concrete action/property | Code and test anchor |
|---|---|
| `Slice`, `EventuallyResolved` | `discovery.rs`: continuation survives a page slice; `workflow_dispatch_live_query_plans` traverses equal-time deep pages |
| `Start`, `Retry`, `AtMostOneStartPerIncarnation` | Kernel logical task sequence and start validation; storage atomic reference traces |
| `Repair`, `NextWalk`, both row invariants | `recovery.rs::sweep_shard_inner` and `reconcile_workflow_dispatch_run`; `workflow_dispatch_generated_complete_repair` on both stores |
| `Fault`, `Activate`, `EventuallyServing`, `NonServingStutters` | `serving_gate.rs`, acquisition cleanup and `runtime::repair_tests`; no partial acquisition serves |

TLC 1.8.0 and tla-rs 0.24.12 agreed on 2026-12-22. Every positive configuration
of both `40_dispatch_handoff` and `41_dispatch_repair` passed. Every negative
configuration failed on its target. The existing stale-rows positive configuration
still omits `RowsAreWanted`; its weaker result does not establish complete repair.

| New configuration | Both checkers |
|---|---|
| `41_dispatch_repair.cfg` | Pass; 264 reachable states |
| `41_dispatch_repair_pages.cfg` | Pass; 209 reachable states |
| `negative/41_dispatch_repair_restart_slices.cfg` | `EventuallyResolved` fails |
| `negative/41_dispatch_repair_retained_retry.cfg` | `AtMostOneStartPerIncarnation` fails |
| `negative/41_dispatch_repair_skips_deletes.cfg` | `RowsAreWanted` fails |

Run from `spec/tla`, with `TLC_JAR` pointing to the installed TLC jar. Substitute
each module's positive and negative configuration for `CONFIG`:

```sh
java -cp "$TLC_JAR" tlc2.TLC -workers 2 -noGenerateSpecTE -metadir /tmp/tlc-dispatch -config CONFIG MODULE.tla
tla MODULE.tla --config CONFIG --max-states 20000000 --max-depth 10000
```

TLC 1.8.0 names the temporal property that fails. The run also repeated each
liveness negative with only its target in `PROPERTIES`. All four target checks
failed: bare limit, durable cursor and restart-every-slice on
`EventuallyResolved`, and disabled sticky timeouts on `StickyConverts`.

### `tla/42_outbound_discovery.tla`

This models the outbound driver's discovery rounds over a fixed set of active
home/kind streams, bounded by pages per round, global admission and admission per
home. Rows arrive without fairness; admitted attempts weakly fairly retire or fail
back to pending, and completions can interleave with visits. A full home is visited
without reading a page. Payloads, row cursors, backoff and ownership changes are
outside this scheduling model.

Four rules choose the next stream:

- `reset`: walk in home/kind key order, then set `previous` to the round's first
  stream after every round. The next round starts after that stream.
- `continue`: keep walking after the last stream, across round boundaries.
- `full`: use `reset` only when the round visited every stream; otherwise continue.
- `home`: walk homes in key order. Read each home's kinds in key order from its
  offset, wrapping within the home, then advance that offset by one. Carry a
  partial home visit into the next round.

`Rests` says whether a stream rests once a read has found no row in it:

- `never`: no stream rests. Every place of the order is a read.
- `yes`: the driver's rule. An arrival wakes its stream, and the wake ends as the
  stream's next read begins. The order goes on by the same number of places in each
  round, and passes over a stream that rests and isn't woken. After the last place,
  the round reads streams out of turn, up to the pages of a round in all, and none
  that it has read already. The driver reads one with work out of turn only until two
  scans after a commit into it are over. The model has no scans and allows it always.
- `forgets`: like `yes`, but the wake ends only as the read ends. An arrival during a
  read that finds nothing is forgotten.
- `first`: like `yes`, but woken streams get the places of the order.

The look that a resting stream gets for safety after a while is left out, so nothing
here depends on it.

`TypeOK` checks the state domains. `AdmissionBounded` checks both admission caps.
`BoundedWait` checks the maximum number of the order's places between two turns of a
stream: N + K − 2 places, or 2N − 2 when a round can visit every stream. With one home,
the two bounds are equal. Rounds have as many places with rests as without, so resting
streams don't put off the turn of another. A read out of turn doesn't count as a turn, so
it doesn't put one off either. This is about turns only. It says nothing
about how long a round takes, nor whether a stream finds room for an attempt when its turn
comes: a visit to a full home counts, too. So that a read out of turn doesn't take all of
that room, it leaves two of the eight places in a home that has a stream with work. And
once such a stream has lacked places, the driver reads none of that home out of turn until
the stream has had enough at its turn. The model leaves this out, and the Rust tests
`rows_that_wake_a_stream_take_no_place_from_a_stream_with_work` and
`a_read_out_of_turn_leaves_places_for_the_streams_in_the_order` check it.

`ReadOnce` checks that no round visits a stream twice. A round that begins within a home
has one place less than there are streams, because a full circle would come to one of them
again.

`RestingRowIsWoken` says that a row in a resting stream always has a wake under way, and
`WokenIsVisited` that every woken stream gets a visit and no longer rests. That is no
promise that its row is read. The visit reads nothing if the home is full, and then the
stream waits for a turn at which there is a place. How long that takes isn't modelled.
`FirstPickRotates` requires every kind to lead its home infinitely often under weakly fair
rounds and attempt completion. The Rust property also checks the stronger bound: every kind
leads once in every K home visits.

`EventuallyOffered` fails under every rule. A home's kinds share its admission,
and nothing is reserved: another kind can take the available slots before a
pending row is offered. Fair stream visits and rotating first picks do not imply
fair delivery of every row. This property is retained in the module as a limit,
not enabled in the nine configurations.

| Configuration | What it exercises | Expected |
|---|---|---|
| `42_outbound_discovery.cfg` | `home`, two homes, two kinds, two visits per round | pass |
| `42_outbound_discovery_one_home.cfg` | `home`, one home, three kinds, up to a full sweep per round | pass |
| `42_outbound_discovery_rests.cfg` | The first one with streams that rest | pass |
| `42_outbound_discovery_rests_one_home.cfg` | The second one with streams that rest, and one read more than places | pass |
| `negative/42_outbound_discovery_continue.cfg` | `continue`, one home and full sweeps | `FirstPickRotates` fails |
| `negative/42_outbound_discovery_forgotten_wake.cfg` | An arrival during a read that finds nothing is forgotten | `RestingRowIsWoken` fails |
| `negative/42_outbound_discovery_full_sweeps.cfg` | `full`, two homes and partial rounds | `FirstPickRotates` fails |
| `negative/42_outbound_discovery_reset.cfg` | `reset`, two homes and partial rounds | `BoundedWait` fails |
| `negative/42_outbound_discovery_woken_first.cfg` | Woken streams take the places of the order | `BoundedWait` fails |

Code anchors below are in `crates/tokeira-runtime/src/outbound/` unless stated otherwise.

| Action/property | Code and test anchor |
|---|---|
| `Init` | `driver.rs::Discovery::default`; empty admission and attempt maps in `run` |
| `Arrive` | `RunRepository::commit_transition`; `driver_tests.rs::many_homes_discover_new_row_within_one_cycle` commits after discovery has started |
| `Tick`, `EndKeep` | `driver.rs::run` and `visit_streams`: a round every 100 ms, or at once after a commit if every stream rests; partial visits survive the round |
| `PlacesNow`, `ReadOnce` | `driver.rs::Discovery::visit_budget`, and the set `read` in `visit_streams` for the reads out of turn |
| `Read`, `EndRead` | `driver.rs::visit`; the wake ends in `LookTimes::begin`, before the page is read. `driver_rest_tests.rs::a_row_that_is_committed_during_a_look_leads_to_another` |
| `PassOver`, `VisitEarly` | `driver.rs::Discovery::next_due`, `StreamScan::waits_out_of_turn` and `take_written`; `driver_rest_tests.rs::no_commit_moves_the_turn_of_a_busy_stream`, `a_row_that_is_committed_during_a_round_belongs_to_it` |
| `VisitHomeWithin`, `VisitHomeLast` | `driver.rs::Discovery::next`; `driver_tests.rs::discovery_rotates_each_homes_starting_kind` checks order, wrap and offset advancement |
| `VisitKeyOrder`, `EndFirst` | Comparison rules with no current code: `reset` is the driver's rule before per-home rotation; `continue` and `full` are alternatives the model rejects |
| `VisitStream`, `AdmissionBounded` | `driver.rs::run`, `MAX_IN_FLIGHT` and `MAX_PER_HOME`; `admission_is_bounded_and_shutdown_drops_blocked_attempts`, `blocked_home_cannot_take_another_homes_admission` |
| `Retire`, `Fail` | `driver.rs::run`, joined attempts and retry backoff; `finite_rounds_find_lower_insertions_and_pass_failing_first_rows` |
| `TypeOK` | `driver.rs::Discovery`, `StreamKind`, typed work keys and counters |
| `BoundedWait` | `discovery_rotates_each_homes_starting_kind`, `many_homes_discover_new_row_within_one_cycle`; with rests `no_commit_moves_the_turn_of_a_busy_stream` |
| `RestingRowIsWoken`, `WokenIsVisited` | `StoreWakes::outgoing` tells of each committed row; `driver_rest_tests.rs::a_commit_has_only_its_own_stream_read_and_at_once` |
| `FirstPickRotates` | `discovery_rotates_each_homes_starting_kind`, `backlogged_first_kind_cannot_starve_another_kind`: 32 homes, 128 first-kind rows and one cancellation, delivered within four home visits |
| `EventuallyOffered` (not guaranteed) | Shared home admission in `driver.rs::run`; the starvation regression checks immediate completions, not all possible interleavings |

TLC 1.8.0 and tla-rs 0.24.12 agree on every configuration.
Each liveness negative lists only its target in `PROPERTIES`, and TLC names it.

| Configuration | Both checkers |
|---|---|
| `42_outbound_discovery.cfg` | Pass; 2,088 distinct states |
| `42_outbound_discovery_one_home.cfg` | Pass; 568 distinct states |
| `42_outbound_discovery_rests.cfg` | Pass; 78,088 distinct states |
| `42_outbound_discovery_rests_one_home.cfg` | Pass; 14,743 distinct states |
| `negative/42_outbound_discovery_continue.cfg` | `FirstPickRotates` fails |
| `negative/42_outbound_discovery_forgotten_wake.cfg` | `RestingRowIsWoken` fails |
| `negative/42_outbound_discovery_full_sweeps.cfg` | `FirstPickRotates` fails |
| `negative/42_outbound_discovery_reset.cfg` | `BoundedWait` fails |
| `negative/42_outbound_discovery_woken_first.cfg` | `BoundedWait` fails |

### `tla/43_activity_timeouts.tla`

This models how an activity's timeout deadlines are tracked in memory, and how the timeout scanner turns a due deadline into a commit.
The run's committed state is the authority: every commit advances the run's transition sequence and is fenced by it.
The tracking cache is derived from that state.
Each entry keeps the anchors its deadline is computed from, and the sequence of the committed image they came from.

The protocol it checks:

- the start, heartbeat and retry paths update the cache after their commit, and each update carries the image its commit wrote;
- an update applies unless the entry already holds a later image, and then takes that image's anchors, keeping a cached heartbeat at or after the image's start;
- the scanner reloads an entry from its read of the run by the same rule;
- a requested reload stays requested until the scanner takes the entry, and no update clears it;
- a stale rejection keeps the entry and requests a reload;
- a timeout's commit, a terminal resolution through the run's lane or a retry, rechecks the observed attempt and timeout against every image it loads, including after a conflict.

The order is the transition sequence, not the attempt: a reset can set a started activity back to attempt 1, and a later schedule can reuse an activity ID, but every commit advances the sequence.

Workers race the scanner, and each update can land long after its commit.
A worker may act on a start it learned from a replayed start request, and a start's caller may lose the outcome of a commit that applied.
That start makes no update, and the cache misses it until the full pass reloads the entry.

It checks that an open activity with a started attempt keeps a tracking entry (`StartedAttemptTracked`).
It checks that a started attempt's entry becomes due no later than the attempt's earliest committed deadline, unless that start's update is still pending, a reload is requested, the scanner is examining the entry, or a lost start awaits the next full pass (`StartedDeadlineTracked`).
And it checks that a timeout commit applies only to the attempt it was computed for (`TimeoutForObservedAttempt`), and only while the observed timeout still holds for the committed anchors (`TimeoutStillDue`).

Temporal evaluates an activity's timers from mutable state under the workflow lock and skips a timer of an earlier attempt (`service/history/timer_queue_active_task_executor.go @ v1.32.0`).
Here the fenced commit and its recheck stand in for that lock.

Shard ownership, pause, option updates, cancel requests, resets and eligibility are outside the model.
So are writers that carry no image: the publisher's schedule record, the lane's own inserts and option resets, and recovery.
A later image applies over what they write, and the full pass reloads what they leave stale.

| Configuration | What it exercises | Expected |
|---|---|---|
| `43_activity_timeouts.cfg` | the protocol above: two attempts, one heartbeat, and workers that may act on a replayed start or lose a start's outcome | pass |
| `43_activity_timeouts_no_replays.cfg` | workers that act only after their start reply | pass |
| `43_activity_timeouts_schedule_to_start.cfg` | a schedule-to-start timeout that can race the start | pass |
| `negative/43_activity_timeouts_no_attempt_check.cfg` | validation that ignores the attempt | `TimeoutForObservedAttempt` fails |
| `negative/43_activity_timeouts_no_deadline_check.cfg` | validation that does not re-evaluate the observed timeout | `TimeoutStillDue` fails |
| `negative/43_activity_timeouts_no_recheck.cfg` | validation on the first load only, not after a conflict | `TimeoutForObservedAttempt` fails |
| `negative/43_activity_timeouts_stale_drops.cfg` | a stale rejection that drops the entry | `StartedAttemptTracked` fails |
| `negative/43_activity_timeouts_late_worker_retry.cfg` | a worker retry's update that applies whenever the entry exists | `StartedDeadlineTracked` fails |
| `negative/43_activity_timeouts_start_by_revision.cfg` | a start's update that applies only under the revision read after its load, and a heartbeat's update that sets only the heartbeat time | `StartedDeadlineTracked` fails |
| `negative/43_activity_timeouts_start_by_revision_scanner_retry.cfg` | the same rules, with a scanner retry's update that applies only under its captured revision | `StartedDeadlineTracked` fails |
| `negative/43_activity_timeouts_reload_by_revision.cfg` | a scanner reload that applies only under its captured revision | `StartedDeadlineTracked` fails |
| `negative/43_activity_timeouts_updates_clear_refresh.cfg` | updates that clear a requested reload | `StartedDeadlineTracked` fails |

The first four negative controls each drop a rule the code already follows.
The last five are the tracking rules before updates carried their image, and each loses a started attempt's deadline:

- `late_worker_retry`: a worker's failure update lands after the next attempt's start and resets the entry to an unstarted attempt;
- `start_by_revision`: a heartbeat from a worker that learned of the start from a replayed request updates the entry first, and the start's own update is dropped;
- `start_by_revision_scanner_retry`: the scanner's retry update lands after the next attempt's start has loaded, and that start's update is dropped;
- `reload_by_revision` and `updates_clear_refresh`: after a start's outcome is lost and the full pass requests a reload, a late update of an earlier image cancels the scanner's reload, or clears the request before the scanner takes it.

Code anchors below are in `crates/tokeira-runtime/src/` unless stated otherwise.

| Action/property | Code and test anchor |
|---|---|
| `StartReplyTracks`, `BeatReplyLands`, `FailReplyLands`, `RetryReplyApplies` | `activity_timeout.rs::TrackedActivity::adopt`, through `record_started_at` and `record_committed` after the start, heartbeat and retry commits in `runtime/activity.rs`; the regressions in `runtime/activity_timeout_commit_tests.rs` for the first three update traces above, and `property_tracking_updates_apply_in_image_order` |
| `StartReplyLost`, `FullPass` | `AcquisitionEntries::begin_full_pass`; `runtime/activity_tracking_order_tests.rs::full_pass_repairs_a_start_that_found_no_tracking_entry` |
| `ScanSelect`, `ScanLoad`, `ScanReadNone`, `ScanReadRetry`, `ScanReadTerminal`, `Refreshed` | `scan_activity_timeouts_at`: `mark_attempted` takes a requested reload, and `refresh_scanned_if` reloads the entry through `adopt`; `activity_timeout_deadline_tests.rs::reload_replaces_superseded_attempt_cache` |
| `UpdatesKeepRefresh` | `acquisition_tracking.rs`: `update` and `update_if` leave a requested reload, and `upsert_if` carries it over; `late_retry_update_keeps_a_requested_reload` |
| `LaneStale`, `RetryStale`, `StartedAttemptTracked` | `request_refresh` after a stale rejection; the `final_timeout_rechecks_*` tests check that the entry stays and owes a reload |
| `LaneLoad`, `LaneCommit`, `LaneConflict`, `TimeoutForObservedAttempt`, `TimeoutStillDue` | `ActivityTimeoutCheck::validate` on every image the lane loads; `final_timeout_rechecks_*` |
| `RetryLoad`, `RetryCommit`, `RetryConflict`, `RetryWrongAttempt` | `runtime/activity.rs::commit_activity_retry`, which validates every load; `timeout_retry_rechecks_heartbeat_after_*` |

TLC 1.8.0 and tla-rs 0.24.12 agree on every configuration.

| Configuration | Both checkers |
|---|---|
| `43_activity_timeouts.cfg` | Pass; 1,395,400 distinct states |
| `43_activity_timeouts_no_replays.cfg` | Pass; 455,993 distinct states |
| `43_activity_timeouts_schedule_to_start.cfg` | Pass; 1,494,108 distinct states |
| `negative/43_activity_timeouts_no_attempt_check.cfg` | `TimeoutForObservedAttempt` fails |
| `negative/43_activity_timeouts_no_deadline_check.cfg` | `TimeoutStillDue` fails |
| `negative/43_activity_timeouts_no_recheck.cfg` | `TimeoutForObservedAttempt` fails |
| `negative/43_activity_timeouts_stale_drops.cfg` | `StartedAttemptTracked` fails |
| `negative/43_activity_timeouts_late_worker_retry.cfg` | `StartedDeadlineTracked` fails |
| `negative/43_activity_timeouts_start_by_revision.cfg` | `StartedDeadlineTracked` fails |
| `negative/43_activity_timeouts_start_by_revision_scanner_retry.cfg` | `StartedDeadlineTracked` fails |
| `negative/43_activity_timeouts_reload_by_revision.cfg` | `StartedDeadlineTracked` fails |
| `negative/43_activity_timeouts_updates_clear_refresh.cfg` | `StartedDeadlineTracked` fails |

### `tla/50_connection_turns.tla`

This models how nodes take turns booking new DSQL connections from the fleet's rate item, once the burst is spent and every booking waits for the pace.
Every node asks continuously at one priority and holds one booking at a time.
A booking takes the next free slot when the slot lies within the node's lead of now.
Bookings made at one instant are applied by DynamoDB in any order, and the model lets that order be anything.
Time is discrete and kept relative to now; a node asks exactly when its timer fires.

Three rules decide when a node that could not book asks again:

- `next_ask`: one lead before the next free slot;
- `aging`: as `next_ask`, but a waiting node's lead grows with how long it has waited, up to a cap, so of two waiting nodes the one that has waited longer asks first for the same slot;
- `line`: the rate item keeps a line, and only the node at the head of the line may book while anyone is in it, as the ledger does.

It checks that neither node of a pair books three times in a row after waiting while the other waits (`TurnsTaken`), that no node waits longer than one booking by each other node (`BoundedWait`), and that every node that waits books in the end (`EveryWaitEnds`).

`next_ask` holds for two nodes and fails from four.
A node told to wait asks one lead before the next free slot, but so does a node coming back from its last booking, which is told to wait in the same instant.
They ask together, the store's order decides, and the returning node can win every time while one node waits for ever.
The 100-node fleet simulation in `reservoir/fleet_tests.rs` failed the same way under `next_ask`, because nodes told the same instant wake in the same millisecond.

Aging holds only while the longest wait in a fair rotation fits under its cap; past the cap every waiting node asks at once again.
The cap must stay under the 900 ms between a refill's lead and a caller's, or a waiting refill would overtake a caller's need.
A fair rotation outgrows that at about 80 waiting nodes at the learned rate, and at about one at the floor.
The line holds at any size. Nodes that stop, crash or sit out a pause while in the line are the subject of `52_connection_line.tla`.

| Configuration | What it exercises | Expected |
|---|---|---|
| `50_connection_turns_two.cfg` | `next_ask`, two nodes | pass |
| `50_connection_turns_aging.cfg` | aging, six nodes, a cap covering the rotation | pass |
| `50_connection_turns_line.cfg` | a line, six nodes | pass |
| `negative/50_connection_turns_next_ask.cfg` | `next_ask`, four nodes | `EveryWaitEnds` fails |
| `negative/50_connection_turns_next_ask_turns.cfg` | `next_ask`, four nodes | `TurnsTaken` fails |
| `negative/50_connection_turns_aging_cap.cfg` | aging, six nodes, a cap shorter than the rotation | `BoundedWait` fails |

Code anchors below are in `crates/tokeira-storage/src/dsql/` unless stated otherwise.

| Action/property | Code and test anchor |
|---|---|
| `Book`, `Wait` under `line` | `ledger/policy/rate.rs::plan_admission`, which joins, books from the front or an empty line, or waits, and `behind`; `next_ask_us`; `ledger/mod.rs::Shared::admit` and `admit_fleet` |
| `TurnsTaken` | `ledger/policy_tests.rs::nodes_waiting_at_one_priority_take_turns` (two to five nodes); `reservoir/fleet_tests.rs::nodes_asking_at_one_priority_take_turns` (10 and 100 nodes) |
| `next_ask`, `aging` | Rules the ledger does not use |

TLC 1.8.0 and tla-rs 0.24.12 agree on every configuration.

| Configuration | Both checkers |
|---|---|
| `50_connection_turns_two.cfg` | Pass; 20 distinct states |
| `50_connection_turns_aging.cfg` | Pass; 38,900 distinct states |
| `50_connection_turns_line.cfg` | Pass; 20,678 distinct states |
| `negative/50_connection_turns_next_ask.cfg` | `EveryWaitEnds` fails |
| `negative/50_connection_turns_next_ask_turns.cfg` | `TurnsTaken` fails |
| `negative/50_connection_turns_aging_cap.cfg` | `BoundedWait` fails |

### `tla/51_connection_allocation.tla`

This models how the fleet allocates DSQL connections under its ceiling.
The count item holds `unallocated`, the ceiling less every node's allocation.
Each node keeps an entry with its allocation and an expiry, and holds no more connections than its allocation.
A node changes its own allocation in two writes: it allocates from the count item before writing its entry, and releases by lowering its entry before the count item.
An entry not renewed after a stall or a crash lapses, and any node that reads it plans a sweep: one transaction that removes the entry, only while its expiry is the one read, and releases the allocation read.

It checks that every connection under the ceiling is counted in exactly one place: unallocated, in an entry, in transit between a node's two writes, or lost when the second write never came (`AllocationConserved`, with a ghost `lost`).
It checks that the connections the ledger accounts for fit in what it has allocated (`AccountedWithinAllocation`).
And it checks that a running node whose entry lapsed during a stall accounts for its connections again (`Reaccounted`).

A node's own moves and its leaving are modelled one at a time, as the `allocating` mutex makes them in the code.

What a node lost between its two writes stays lost in the model.
In the code, later refreshes find it and return it to `unallocated` (`policy/count.rs::Miscount`), and `ledger/tests/miscount.rs` checks that over real ledgers.

The sweep's expiry check is sound only if every write of an entry writes a new expiry.
A refresh releases before it renews, so a node that resumes from a stall may lower an entry that has already lapsed.
Should the lowered entry keep its expiry (`keep_expiry`), a sweep planned from an earlier read still applies and releases the allocation it read, and the node's own write then releases the same connections again.
The ledger gives the lowered entry a new expiry, as a renewal does (`fresh`), and that holds.

| Configuration | What it exercises | Expected |
|---|---|---|
| `51_connection_allocation.cfg` | a release with a new expiry; two nodes, one stall, one crash | pass |
| `51_connection_allocation_three.cfg` | the same with three nodes | pass |
| `negative/51_connection_allocation_keep_expiry.cfg` | a release keeping the expiry | `AllocationConserved` fails |
| `negative/51_connection_allocation_count_first.cfg` | a release that adds to `unallocated` before lowering the entry | `AllocationConserved` fails |
| `negative/51_connection_allocation_unchecked.cfg` | a sweep that ignores the expiry | `AllocationConserved` fails |

Code anchors below are in `crates/tokeira-storage/src/dsql/ledger/`.

| Action/property | Code and test anchor |
|---|---|
| `Allocate`, `Renew` | `mod.rs::Shared::allocate`, then `renew` at the end of the refresh or after `grow`; `policy/count.rs::plan_allocate`; `store_tests.rs::connections_are_allocated_only_while_unallocated_covers_them`, `only_an_existing_entry_is_renewed` |
| `ReleaseFirst`, `ReleaseSecond` | `mod.rs::Shared::release`, which renews the entry with a new expiry and then applies `plan_release` |
| `RegisterCount`, `RegisterEntry` | `mod.rs::Shared::register`, `policy/count.rs::plan_register` |
| `PlanSweep`, `Sweep`, `Leave` | `policy/count.rs::plan_sweeps` and `EntryUpdate::Remove`; `store.rs`, a transaction in both stores; `mod.rs::Shared::leave`; `store_tests.rs::a_lapse_sweep_releases_the_allocation_once_and_only_for_the_expiry_it_read` |

TLC 1.8.0 and tla-rs 0.24.12 agree on every configuration.

| Configuration | Both checkers |
|---|---|
| `51_connection_allocation.cfg` | Pass; 7,603 distinct states |
| `51_connection_allocation_three.cfg` | Pass; 383,217 distinct states |
| `negative/51_connection_allocation_keep_expiry.cfg` | `AllocationConserved` fails |
| `negative/51_connection_allocation_count_first.cfg` | `AllocationConserved` fails |
| `negative/51_connection_allocation_unchecked.cfg` | `AllocationConserved` fails |

### `tla/52_connection_line.tla`

This models the line on the rate item when the nodes in it misbehave: they stop asking, crash, come back, or sit out a pause, while bookings at other priorities push the slot back and a faster pace pulls it forward.
A node that cannot book takes a place at the end of the line, and only the front place may book while the line has places.
Every booking or skip that moves the front on also sets the next front's deadline.
The front lapses once its deadline has passed and, by the slot as it stands, it could have booked for `Grace` since the pace that slot is taken at came into force; any node in the line may then skip it.
The pace speeds up when a burst step opens at a booking, once the step before it was admitted whole and has settled, or when the learned level falls back; either moves the slot earlier for every node at once.
A node behind judges the front by the step the item holds, not one a booking would open.
The front asks again when its slot comes within reach, and within half a `Grace` whatever the slot.
A node behind the front asks again at its turn, at the front's lapse, or after half a `Grace`, whichever is soonest.
The write that records the probe's success starts every line afresh.
Time is discrete and kept relative to now, as in `50_connection_turns.tla`.

It checks that no node holds two places (`OnePlace`), that no node that has kept asking since it took its place is skipped (`NoLiveSkip`), that of two nodes neither books three times in a row after waiting, by bookings that had to wait, while the other waits, between pauses (`TurnsTaken`), and that every node that waits while it keeps asking books in the end (`EveryWaitEnds`).
A booking that did not have to wait comes from the open burst, which goes to whichever node asks first, so it is no turn.

Each negative drops one rule:

- `no_skip`: the front never lapses, so a crashed front holds up its line for ever;
- `second_only`: only the place right behind the front may skip it, so a line stops behind two crashed nodes;
- `front_clock`: the front lapses at its deadline alone, and a booking at another priority that pushed its slot back gets it skipped;
- `slot_only`: the front lapses once its slot has been within reach for `Grace`, and a node that skips a stopped front at once skips the live node behind it;
- `keep_line`: the probe's success leaves the lines, and a node that learns of it late is skipped;
- `at_lapse`: a node behind waits until its turn or the lapse however far off, and becomes the front with its deadline at the very moment it asks;
- `short_grace`: the rules as designed, with a `Grace` no longer than the time a front that keeps asking takes to ask;
- `front_sleeps`: the front asks again only when its slot comes within reach, and a level that falls back while it sleeps gets it skipped;
- `no_pace_time`: the front lapses by the slot as it stands, however recently the pace that put it there came into force, and a level that falls back gets it skipped before it can ask;
- `judge_ahead`: a node behind judges the front by the slot at a step only a booking would open, and skips a front that has not yet asked since the step became ready;
- `judge_ahead_now`: as `judge_ahead`, counting that step from now, so a line whose front stopped asking waits for good, since nothing at its priority books to open the step.

| Configuration | What it exercises | Expected |
|---|---|---|
| `52_connection_line.cfg` | three nodes, a crash, a stop, a booking at another priority, a pause, and one step that opens or level that falls back, moving the slot as far as it matters | pass |
| `52_connection_line_short.cfg` | the same with a lead three intervals long and a pace change of two intervals | pass |
| `negative/52_connection_line_no_skip.cfg` | `no_skip` | `EveryWaitEnds` fails |
| `negative/52_connection_line_second_only.cfg` | `second_only`, two crashes | `EveryWaitEnds` fails |
| `negative/52_connection_line_front_clock.cfg` | `front_clock` | `NoLiveSkip` fails |
| `negative/52_connection_line_slot_only.cfg` | `slot_only` | `NoLiveSkip` fails |
| `negative/52_connection_line_keep_line.cfg` | `keep_line`, a node that learns of the probe late | `NoLiveSkip` fails |
| `negative/52_connection_line_at_lapse.cfg` | `at_lapse`, with the short configuration | `NoLiveSkip` fails |
| `negative/52_connection_line_short_grace.cfg` | the design with a `Grace` of one tick | `NoLiveSkip` fails |
| `negative/52_connection_line_front_sleeps.cfg` | `front_sleeps` | `NoLiveSkip` fails |
| `negative/52_connection_line_no_pace_time.cfg` | `no_pace_time` | `NoLiveSkip` fails |
| `negative/52_connection_line_judge_ahead.cfg` | `judge_ahead` | `NoLiveSkip` fails |
| `negative/52_connection_line_judge_ahead_now.cfg` | `judge_ahead_now`, with no pause or crash | `EveryWaitEnds` fails |

The older negatives change no pace, so they check what they checked before.

Code anchors below are in `crates/tokeira-storage/src/dsql/ledger/`.

| Action/property | Code and test anchor |
|---|---|
| `Join` | `policy/rate.rs::plan_admission`, `AdmissionPlan::Join`; `mod.rs::Shared::admit_fleet`, which keeps the place in `Asking` |
| `Book`, `WaitFront` | `policy/rate.rs::plan_admission`, with `front_deadline_us`, from the latest arrival time a busy booking can leave; the front's wait for a spent burst is bounded by half of `FRONT_GRACE` |
| `Ready`, `BookSlot` | `policy/rate.rs::plan_admission`, which opens the next step at a booking once the step in force was admitted whole and has settled |
| `Fall` | `policy/rate.rs::plan_level_recovery`, which sets `LevelAt` |
| `JudgedSlot`, `JudgedPaceIn` | `policy/rate.rs::plan_admission`, which judges at the step the item holds, from `StepAt` and `LevelAt`, and `Line::lapses_at_us` |
| `WaitBehind`, `Skip` | `policy/rate.rs::behind` and `Line::lapses_at_us` |
| The probe's success | `policy/rate.rs::plan_probe_result`, which sets every line's done count to its end |
| `Crash`, `Quit`, `Return` | `mod.rs::Shared::admit`, which forgets a place older than the item's idle expiry |
| `NoLiveSkip`, `TurnsTaken`, `EveryWaitEnds` | `policy_tests.rs::nodes_waiting_at_one_priority_take_turns`; `a_refusal_pauses_the_fleet_and_one_probe_ends_the_pause` for the probe's success; `a_front_waiting_on_a_spent_burst_asks_again_within_half_a_grace`, `a_step_that_only_a_booking_would_open_does_not_lapse_the_front` and `a_level_that_has_just_fallen_does_not_lapse_the_front` for the pace |

TLC 1.8.0 and tla-rs 0.24.12 agree on every configuration.

| Configuration | Both checkers |
|---|---|
| `52_connection_line.cfg` | Pass; 7,555,681 distinct states |
| `52_connection_line_short.cfg` | Pass; 1,318,358 distinct states |
| `negative/52_connection_line_no_skip.cfg` | `EveryWaitEnds` fails |
| `negative/52_connection_line_second_only.cfg` | `EveryWaitEnds` fails |
| `negative/52_connection_line_front_clock.cfg` | `NoLiveSkip` fails |
| `negative/52_connection_line_slot_only.cfg` | `NoLiveSkip` fails |
| `negative/52_connection_line_keep_line.cfg` | `NoLiveSkip` fails |
| `negative/52_connection_line_at_lapse.cfg` | `NoLiveSkip` fails |
| `negative/52_connection_line_short_grace.cfg` | `NoLiveSkip` fails |
| `negative/52_connection_line_front_sleeps.cfg` | `NoLiveSkip` fails |
| `negative/52_connection_line_no_pace_time.cfg` | `NoLiveSkip` fails |
| `negative/52_connection_line_judge_ahead.cfg` | `NoLiveSkip` fails |
| `negative/52_connection_line_judge_ahead_now.cfg` | `EveryWaitEnds` fails |

## What this first spec does **not** model

This is just as important as what it *does* model.

Out of scope for `00_execution_contract`:

- `current_execution` and single-current-run semantics,
- request dedupe persistence,
- atomic storage commit,
- bundle leases / epochs / stale routing,
- edge pollers and broker reservations,
- sticky routing,
- projections and visibility,
- archival,
- autoscaling,
- multi-run interactions.

Those belong to later specs.

The first spec should answer only this question:

> Given a run's current semantic state, which commands are allowed, and what semantic transition do they produce?

That question is the heart of `tokeira-kernel`.

## Why start with the kernel

Tokeira's architecture is intentionally layered:

- the **kernel** owns semantic transitions,
- **storage** owns atomic durability,
- **runtime** owns activation, routing, parking, and broker interactions,
- **projection** owns derived read models.

The first spec should therefore map to the pure part of the system first.
If the kernel is unclear, every higher-level protocol becomes harder to reason about.

## How to read the first spec

If you are new to TLA+, read `00_execution_contract.tla` in this order:

1. The large header comment at the top.
2. The helper definitions:
   - `NoWFT`
   - `ScheduleWorkflowTask`
   - `TypeInvariant`
3. `Init`
4. The actions:
   - `Start`
   - `Signal`
   - `WorkflowTaskStarted`
   - `WorkflowTaskComplete*`
   - `ActivityResolved`
   - `TimerDue`
5. `Next`
6. `Spec`
7. The invariants at the end.

Do **not** try to learn all of TLA+ before reading the file.
Read it as a very explicit state machine.

## Running the spec on Apple Silicon macOS

There are two sane paths:

- **recommended:** VS Code + TLA+ extension
- **minimal:** command-line TLC

### Option A: VS Code (recommended)

1. Install Java 17.

   The easiest Homebrew route on Apple Silicon is:

   ```bash
   brew install --cask temurin@17
   export JAVA_HOME=$(/usr/libexec/java_home -v 17)
   java -version
   ```

2. Install Visual Studio Code.
3. Install the **TLA+** extension from the TLA+ Foundation (`tlaplus.vscode-ide`).
4. Open the repository root, or at minimum the `spec/` directory, in VS Code.
5. Open `spec/tla/00_execution_contract.tla`.
6. Use the command palette and search for `TLA+`.
7. Run the parser / model checker commands from the extension.

If the extension cannot find Java, set the extension's `Java Home` setting or make sure `java` is visible on your `PATH`.

### Option B: command-line TLC

1. Install Java 17 as above.
2. Download `tla2tools.jar` from the `tlaplus/tlaplus` releases page.
3. From this directory, run:

   ```bash
   cd spec/tla
   java -jar /path/to/tla2tools.jar -config 00_execution_contract.cfg 00_execution_contract.tla
   ```

### Optional: parsing only

If you want only a syntax / parsing pass:

```bash
cd spec/tla
java -cp /path/to/tla2tools.jar tla2sany.SANY 00_execution_contract.tla
```

### Checking the protocol models with TLC

Run every configuration of a module. Those at the top level must pass, and each one under `negative/` must report a violation.
`-metadir` keeps TLC's working files out of the tree, and `-noGenerateSpecTE` stops it from writing a trace module beside the spec for each violation.

```bash
cd spec/tla
for module in 30_bundle_lease 31_one_way_lease 40_dispatch_handoff 41_dispatch_repair 42_outbound_discovery 43_activity_timeouts; do
  for cfg in "$module"*.cfg negative/"$module"_*.cfg; do
    java -cp /path/to/tla2tools.jar tlc2.TLC -workers auto -noGenerateSpecTE -metadir /tmp/tlc -config "$cfg" "$module.tla"
  done
done
```

The slowest configurations, `40_dispatch_handoff.cfg` and `30_bundle_lease_for_update.cfg`, explore about 240,000 and 284,000 distinct states and take about a minute each.
The largest, `43_activity_timeouts.cfg` and `43_activity_timeouts_schedule_to_start.cfg`, explore about 1.4 and 1.5 million distinct states and take about 20 seconds each; the others take seconds.

### Option C: tla-rs

[tla-rs](https://github.com/fabracht/tla-rs) is a TLA+ model checker written in Rust that reads the same modules and configuration files.
It is useful for fast feedback and for its interactive explorer (`-i`).
Treat TLC as the reference, and record a result only when both agree.

```bash
cargo install tla-checker --version 0.24.12 --locked
cd spec/tla
tla 40_dispatch_handoff.tla --config 40_dispatch_handoff.cfg --max-states 20000000 --max-depth 10000
```

Run the install inside the repository, where the pinned Rust toolchain applies.

With 0.24.12, tla-rs and TLC 1.8.0 agree on every configuration of every module here: each positive configuration passes with the same number of distinct states, and each negative fails on its target.

Its default limits (1,000,000 states and depth 100) are smaller than models like this may need, so set them explicitly.
It runs on one thread, so the larger configurations take several minutes, and `52_connection_line.cfg` takes close to an hour.

If the two checkers disagree, TLC is the reference.
Write each action as a flat conjunction, one action per outcome, rather than branching with `CASE` or `IF` over primed assignments.
tla-rs 0.21.2 misjudged the fairness of the branching form in a draft of `30_bundle_lease`.

## What TLC will do on the first run

The configuration deliberately uses:

- a tiny finite set of activity IDs,
- a tiny finite set of timer IDs,
- a small `MaxTransitions` bound.

That keeps the state space finite and makes the first model-check run fast enough for a newcomer.

If you make the constants much larger, TLC will explore far more states.
That is not wrong, but it is easy to surprise yourself.

## How this should evolve

As Tokeira evolves, the intended spec sequence is:

1. `00_execution_contract.tla`
2. `10_history_authority.tla`
3. `20_current_execution.tla`
4. `30_bundle_lease.tla`, written.
5. `31_one_way_lease.tla`, written.
6. `40_dispatch_handoff.tla`, written. It replaces the planned `40_broker_reservations.tla`: claiming a task writes nothing, so there are no broker reservations to model.
7. `41_dispatch_repair.tla`, written.
8. `42_outbound_discovery.tla`, written.
9. `43_activity_timeouts.tla`, written.
10. `70_projection_prefix.tla`

Each later spec should either:

- refine an earlier spec, or
- state clearly why it is a sibling protocol.

## Contribution rules for spec changes

When changing `tokeira-kernel`:

1. Check whether the semantic contract changed.
2. If it did, update `refinement/kernel.md`.
3. If it changed allowed transitions or state meaning, update `00_execution_contract.tla`.
4. If the bug lives in storage/runtime/projection instead, add or update the later spec in the correct layer.

The aim is not maximal formality.
The aim is to keep the executable specification aligned with the executable system.
