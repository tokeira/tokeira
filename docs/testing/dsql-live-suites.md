# DSQL live suites

These suites require an operator-selected Aurora DSQL database and connect only when
their environment gates are set. Most require `dsql-integration`; the CHASM, task-queue
policy and worker-deployment unit tests listed below require `--features dsql` and also
compile in the default suite. Live execution is outside the default validation and CI.
Run from the repository root with `--locked`; keep endpoints, URLs, credentials, and
resource identities in the operator environment rather than in committed files or shared
output.

Run every live suite with the repository's `dsql-live` nextest profile
(`.config/nextest.toml`): it runs one test at a time, never retries, and allows each
test forty minutes. On a new cluster the first test that migrates applies the whole
embedded corpus one migration at a time, and waits for each asynchronous index build to
finish before the next migration starts. With the current corpus that took 1,209 s, just
over twenty minutes, and the time grows with every migration added. The profile's limit
is about twice that, so the first test has room for the migration and its own work; the
default profile's three-minute ceiling would kill it.

On a new cluster, apply the schema once before the first suite, so that no suite's test
carries the migration and a slow or failed migration shows up as itself. Run the
[plain migration runner test](#plain-migration-runner-paths) while the database is still
empty, with `TOKEIRA_DSQL_MIGRATION_RUNNER_TEST_DATABASE_URL` set to the same URL as
`TOKEIRA_DSQL_TEST_DATABASE_URL`. It applies the corpus through the path
`tkr schema setup` uses and leaves the schema in place, so each suite's own migration
finds nothing to apply. [Schema-bootstrap recovery](#schema-bootstrap-recovery) and
[the activity state drop](#the-activity-state-drop) also need an empty database: give
each a new cluster of its own, where it applies the whole corpus itself.

The [activity-dispatch verification matrix](activity-dispatch-verification.md)
adds strict live selections: nine shared 100-case storage properties, three
physical race/fence entries, one transaction-limit refusal and one production-shaped
query-plan fixture. Its
101-run acquisition requires a separate 4096-home database. Activity read counts
run first on one isolated eight-home database, followed serially by the four
engine activity queue-home entries; do not mix either database with shared
fixtures. The storage selection is `test(activity_dispatch_live_)`; use
`--no-tests fail`, and `--run-ignored all` for runtime/edge and activity engine
selections. Missing configuration is a refusal, never a successful live check.

## Shared-cluster order and isolation

The [storage contract suite](storage-contract-tests.md) adds paired generated
memory/DSQL assertions, strict ignored live entries and multi-page acquisition.
On its disposable database, run its commit-generated projection cases first,
then its other new storage cases and
`storage_contract_live_acquisition_spans_recovery_pages`, with owned-row/lease
cleanup, before the preparation-sensitive sequence below. The new fixtures
prepare 4096 homes; the existing placement fixtures then reset their marker to
eight homes. The new acquisition must precede that reset. Use immutable nextest
archives and retain per-property case
receipts as described in that matrix; a default pass does not establish live
coverage.

Run the preparation-sensitive suites in these separate commands, in this order,
before any suite that acquires a shard lease. A nextest filter does not specify
execution order. Placement preparation rejects every live lease, including the
lease left by `dsql_shard_leasing::stale_epoch_is_fenced_after_expired_takeover`.
The activity-input runtime fixture also prepares placement and belongs before
lease-taking suites. Its repository and runtime use the same eight homes as
the placement and acquisition fixtures.
The child-release runtime cases also prepare placement, and run after the activity-input suite.

```bash
cargo nextest run -p tokeira-storage --features dsql-integration --locked --profile dsql-live --test-threads 1 -E 'test(workflow_dispatch_live_generated_complete_repair)'
cargo nextest run -p tokeira-storage --features dsql-integration --locked --profile dsql-live --test-threads 1 -E 'test(placement_live_)'
cargo nextest run -p tokeira-runtime --features dsql-integration --locked --profile dsql-live --test dsql_activity_inputs --test-threads 1
cargo nextest run -p tokeira-runtime --features dsql-integration --locked --profile dsql-live --run-ignored all --test-threads 1 -E 'test(child_release_live_)'
cargo nextest run -p tokeira-runtime --features dsql-integration --locked --profile dsql-live --test-threads 1 -E 'test(workflow_dispatch_live_acquisition_rejects_superseded_tracker_installs)'
```

Run the child fan-out measurement against a **separate freshly migrated disposable
database**, selected through `TOKEIRA_DSQL_TEST_DATABASE_URL`. It prepares placement
for DSQL's default 32 homes and acquires all of them, so the outbound driver has 256
streams. The placement marker records the shard count and refuses another, so this
measurement can't share the eight-home sequence's database. It releases all 32
homes, and deletes and purges every run it made; `--no-capture` shows its report.

```bash
cargo nextest run -p tokeira-runtime --features dsql-integration --locked --profile dsql-live --run-ignored all --test-threads 1 --no-capture -E 'test(child_fan_out_live_starts_every_child)'
```

Run activity read counts against a **separate empty disposable database**, selected
through `TOKEIRA_DSQL_TEST_DATABASE_URL`, followed by recovery, retirement,
competing starts and takeover on that same database. Read counts bootstrap the
schema and prepare eight homes before the first lease. Each engine entry requires
that bootstrapped schema and prepares the same eight homes before taking any lease;
each case purges its runs and releases its leases. Keep these commands serial and
separate: a filter does not establish their order.

```bash
cargo nextest run -p tokeira-edge --features dsql-integration --locked --profile dsql-live --run-ignored all --no-tests fail -E 'test(activity_dispatch_live_read_counts)'
cargo nextest run -p tokeira-engine --features dsql-integration --locked --profile dsql-live --run-ignored all --no-tests fail -E 'test(activity_queue_home_live_recovery)'
cargo nextest run -p tokeira-engine --features dsql-integration --locked --profile dsql-live --run-ignored all --no-tests fail -E 'test(activity_queue_home_live_retirement)'
cargo nextest run -p tokeira-engine --features dsql-integration --locked --profile dsql-live --run-ignored all --no-tests fail -E 'test(activity_queue_home_live_competing_starts)'
cargo nextest run -p tokeira-engine --features dsql-integration --locked --profile dsql-live --run-ignored all --no-tests fail -E 'test(activity_queue_home_live_takeover)'
```

The read fixture asserts all 16 pushed/discovered, warm/cold, inline/split and
zero/one-conflict combinations, plus same-request and handoff replay. It retains
publication, acquisition, offer and discovery reads separately from start counts.
Each engine entry executes 100 generated cases over authenticated internal gRPC.
Prompt push and retirement are tested obligations, not proved latency bounds.

Run the queue-home remote-start read baseline against a **separate freshly
migrated disposable database**, selected through `TOKEIRA_DSQL_TEST_DATABASE_URL`.
Its two runtimes acquire eight-home shards and recover every eligible run in
those homes. Placement tests retain work there, which can exhaust this fixture's
four-connection reservoir before the measured start. Database isolation preserves
all 16 scenarios, exact read assertions and production admission behavior. The
baseline closes and deletes each run and releases both leases between scenarios.
Its report also lists reads outside the start: `outside-start`, `normal-discovery`,
`sticky-recovery` and the two publication-fallback scopes. Assertions compare the
exact logical counts of every start phase and its physical SQL. Background reads do
not enter the start metric, and unexpected start phases still fail.
This isolated check may also run after the shared-database campaign; keep the
live test processes serial.

```bash
cargo nextest run -p tokeira-edge --features dsql-integration --locked --profile dsql-live --lib -E 'test(queue_home_delivery_live_read_baseline)'
```

The sticky-page contracts, the runtime acquisition check and the engine's fenced
starts may follow on the baseline's database, in that order. The sticky fixtures
use reserved homes. The other two prepare the same eight homes, and each
relinquishes its leases before it ends. The fenced starts run 100 generated
takeover and stale-incarnation schedules and 100 queue-home movements through real
gRPC, terminating and purging each run; they take about ten minutes.

```bash
cargo nextest run -p tokeira-storage --features dsql-integration --locked --profile dsql-live --lib -E 'test(queue_home_delivery_live_sticky_)'
cargo nextest run -p tokeira-runtime --features dsql-integration --locked --profile dsql-live --lib -E 'test(workflow_dispatch_live_acquisition)'
cargo nextest run -p tokeira-engine --features dsql-integration --locked --profile dsql-live --lib -E 'test(queue_home_delivery_live_fenced_starts)'
```

Restore the shared-suite database selection before the remaining commands.
Retain any failed shared-cluster attempt separately from the isolated baseline's
source/archive identity, actual scenario count and cleanup evidence.

Then run the remaining suites below. The generated complete-repair contract uses
1024 logical homes and selects identities that derive to reserved home 1023; other
shared-cluster fixtures use homes below 256. Both complete repair walks assert that
every inspected key belongs to the current generated case, then remove its hot
and dispatch rows. The contract still runs 100 cases under the unchanged timeout.
Run it again after the bulk-write and other dispatch suites to exercise isolation
against their leftovers. The projection-log pagination fixture uses a fresh
positive partition and fresh run keys, then removes only those keys. Run its
suite again after storage suites to check isolation without clearing their logs.

Capture these counts before the first suite and after each suite to identify which
fixtures leave work on shard zero. Keep the suite name and counts with local run
results; the queries expose no workflow identifiers.

```sql
SELECT COUNT(*) AS shard_zero_recovery_candidates
FROM workflow_hot
WHERE shard_id = '746f6b65-6972-612d-7368-617200000000'
  AND (recovery_needed = true OR recovery_needed IS NULL);
SELECT COUNT(*) AS shard_zero_dispatch_rows
FROM workflow_dispatch
WHERE shard_id = '746f6b65-6972-612d-7368-617200000000';
```

The read-only `dsql_shared_cluster_counts` integration probe runs the same
queries through SQLx. Set `TOKEIRA_DSQL_COUNTS_OUTPUT` to an operator-selected
local file, then run that test with the URL gate and `dsql-integration` enabled.
It writes only counts, or a `not bootstrapped` schema status on a fresh cluster.
It neither creates tables nor takes a lease.

Run the statement budget against a **separate freshly migrated disposable
database**, selected through `TOKEIRA_DSQL_TEST_DATABASE_URL`: another suite's
leftover runs would add their recovery work to its counts. It migrates the
database, prepares eight homes and acquires all of them with fenced writes, as
a controller-placed node does. Then it drives one workflow through its start,
two activities (one heartbeat, one failure and its retry), a signal, a timer
and its close. It asserts the round trips of every committed commit against
the budget pinned in the test; an attempt that loses a race and rolls back is
reported, not pinned, since whether one happens depends on timing. It checks
the production round-trip metric (`tokeira_dsql_operation_round_trips`)
against its own count of each committed attempt, and that each names its
cause. It plans every distinct statement it saw with
`EXPLAIN (GENERIC_PLAN, VERBOSE)`. Set `TOKEIRA_DSQL_STATEMENT_REPORT` to keep
the counts, commit times, background statements and plans. Set
`TOKEIRA_DSQL_STATEMENT_REPEAT` to run that many more lifecycles after the
measured one and report their window, so the cluster's per-minute DPU metrics
can be divided by lifecycle. It releases its homes before it ends.

```bash
cargo nextest run -p tokeira-runtime --features dsql-integration --locked --profile dsql-live --test dsql_statement_budget --test-threads 1
```

The same file's second test compares the round trips of a workflow on a node of 50
connections and on one of 500. It also needs `TOKEIRA_DSQL_TEST_REGION`, because the
larger node reads the cluster's own connection limit from Service Quotas, and an
open-file limit above 500. At each target it fills the reservoir, runs the lifecycle ten
times to warm it, then ten times more while counting the statements each connection
prepares, which sqlx reports no event for. It asserts that the larger node prepares
nothing once warm: handing out the connection returned most recently keeps the work on
the few connections at the top of the ready stack, so a workflow's round trips stay at
the warm count whatever the node's size. `--no-capture` prints both targets' counts.

```bash
cargo nextest run -p tokeira-runtime --features dsql-integration --locked --profile dsql-live --test dsql_statement_budget --no-capture -E 'test(dsql_round_trips_at_a_large_target_stay_at_the_warm_count)'
```

Run the lane-concurrency check against a **separate freshly migrated disposable
database**, selected through `TOKEIRA_DSQL_TEST_DATABASE_URL`, or in the
preparation-sensitive order above, before any suite that leaves a lease. It
migrates the database, prepares eight homes and acquires all of them with
fenced writes. Its runtime has one lane and its store holds at most nine
connections, so the lane runs up to nine activations of different runs at once.
It starts three times that many runs and signals each eight times, every run
concurrently with the others. It asserts that every submit is answered, that
each run's history holds its start and every signal once and in order, and that
same-lane commits overlapped without exceeding the connections held. A commit
counts from its first statement to its COMMIT, which both run while it holds its
connection. It deletes and purges every run and releases its homes before it
ends. `--no-capture` shows one summary line: runs, signals, the activation
bound, the connections held, the peak of concurrent commits, the attempts and
the elapsed time.

```bash
cargo nextest run -p tokeira-runtime --features dsql-integration --locked --profile dsql-live --test dsql_lane_concurrency --test-threads 1 --no-capture
```

## URL-gated storage and projection

Set `TOKEIRA_DSQL_TEST_DATABASE_URL` to a connection URL for a disposable test database.
The four integration suites fall back to `DATABASE_URL` when that variable is unset
and return without connecting when neither is set. The five CHASM tests, the lease-fence
check, the task-queue policy and worker-deployment tests, the projection store's and
passes' tests and the projection-log test use only `TOKEIRA_DSQL_TEST_DATABASE_URL` and
return without connecting when it is unset. The
seven projection-accumulator tests are ignored by default, use only that variable, and
fail when it is unset.
These suites connect through SQLx directly rather than the IAM connector. The database must permit schema setup and test-data writes; do not
point them at a database holding application data.

| Suite | Tests | Coverage |
|---|---:|---|
| Storage `dsql_shard_leasing` | 5 | Lease ownership and fencing, and every lease state an acquire can meet |
| Storage `dsql_on_conflict_counts` | 6 | The row count DSQL returns for an `ON CONFLICT` statement that leaves its row unwritten, and the answers of the slot, action, provenance, configuration and backlog operations built on one |
| Storage `dsql_embedded_ownership` | 1 | Embedded ownership lifecycle |
| Storage `dsql_lease_fence` | 1 | The conflict rules the lease-fence model assumes, through SQLx: ten interleavings of fenced run commits, renewals and takeovers on the suite's own probe tables, including the weaker fences the model rejects; no migrations; `dsql-integration`, URL gate only |
| Projection `dsql_projection_persistence` | 6 | Visibility persistence and queries, a partition's projection-log pages, and the attribute-index rows the projection-accumulator seed reads |
| Storage `dsql_archetype_scoped_business_ids` | 1 | CHASM Property 8: scoped pointers and backfill; `--features dsql`, URL gate only |
| Storage `dsql_chasm_node_store_round_trips_and_fences` | 1 | CHASM nodes, atomic pointers and fencing; `--features dsql`, URL gate only |
| Storage `dsql_concurrent_starts_fence_pointer_and_roll_back_losing_nodes` | 1 | Concurrent CHASM creates and superseding pointers reject stale admission without orphaned nodes; `--features dsql`, URL gate only |
| Storage `dsql_a_chasm_execution_commits_only_with_its_pointer` | 1 | A new execution's nodes commit only when the current-run pointer held what the start expected; `--features dsql`, URL gate only |
| Storage `dsql_a_backfill_returns_what_it_copied` | 1 | Each CHASM backfill call returns the pointers it copied; `--features dsql`, URL gate only |
| Projection `dsql_store::tests` | 5 | A visibility row is replaced only by a newer version; an apply's counters commit with its row; a failed read of the stored row fails the apply; the apply reads its row through the primary key; and concurrent applies in one rollup stripe, of the clients' store and of the writer's, never conflict; `--features dsql-integration`, URL gate only |
| Engine `client_class_tests::live` | 1 | Every kind of client call that uses the visibility store or ends a run's preparation takes only `read` and `commit` connections, on an embedded node with no projector and no scan running; `--features dsql-integration`, URL gate only. The node acquires every shard of the default placement, so run it on a database that no eight-home fixture has prepared |
| Projection `dsql_store::passes_tests` | 5 | Projection passes: images below, above and behind a pass's position all applied; two projectors of one partition outliving a failure, with Count exact; images deleted only once their run's used-versions list is applied, a failed apply keeping its images and an older partition never read; failed applies on a counter or a read keeping their images, with Count exact; and one partition's applies a second, its runs in the four rollup stripes a partition holds under the default partition count, the stripes applied together, with Count exact; set `TOKEIRA_PROJECTION_THROUGHPUT_OUTPUT` to keep the figures; `--features dsql-integration`, URL gate only |
| Projection `dsql_store::bounded_apply_tests` | 10 | A memo over 1 MiB applies and reads back whole. The bounded visibility apply: a first apply and an update past 3,000 index rows; interleaved large applies of one run matching one image at every step; a staged apply interrupted before its flip keeping the previous image; orphans matching nothing, and cleanup leaving nothing below the run's version; the copy of the earlier attribute index resuming from its stored position, two copies at once, and a finished copy writing nothing and taking no lock; and the cell statements' plans; `--features dsql-integration`, URL gate only |
| Engine `live_embedded_attr_copy` | 1 | The embedded engine, started on the cluster by its identity, copies the earlier attribute index before anything applies an image. It restarts the cluster's copy, so run it after the other suites; `--features dsql-integration`, gated on the test URL and `TOKEIRA_DSQL_TEST_CLUSTER_ID`, `TOKEIRA_DSQL_TEST_CLUSTER_ARN`, `TOKEIRA_DSQL_TEST_ENDPOINT` and `TOKEIRA_DSQL_TEST_REGION` |
| Storage `dsql::projection_log::tests::live` | 1 | A partition of 2,000 images paged in key order and deleted by name, a key at most once, with the page reads and the delete through the primary key; set `TOKEIRA_PROJECTION_LOG_PLAN_OUTPUT` to save the plans; `dsql-integration`, URL gate only |
| Storage `dsql_task_queue_policy_survives_repository_recreation` | 1 | A task queue's stored policy survives recreating the repository; `--features dsql`, URL gate only |
| Storage `dsql_worker_deployment_repository_cas_and_pagination_match_contract` | 1 | Worker-deployment compare-and-set and pagination follow the repository contract; `--features dsql`, URL gate only |
| Storage `dsql_projection_accumulator_*` | 8 | Projection-accumulator contracts: commit images, legacy seeds, the seed from the newer of image and applied value, failure isolation, growth accounting, reset boundaries, mixed writers and pruning, and snapshot races; `dsql-integration`, ignored by default |
| Storage `workflow_dispatch_live_atomic_reference_traces` | 1 | 100 generated atomic state/dispatch cases, reset materialization, duplicate/CAS rejection, rollback, and deletion; `dsql-integration`, URL gate only |
| Storage `workflow_dispatch_live_ordered_pages` | 1 | Normal/Exact paging, home scans including sticky rows, reset boundaries, speculative legacy delivery, and forced digest collisions; `dsql-integration`, URL gate only |
| Storage `queue_home_delivery_live_sticky_pages` | 1 | 100 shared generated bounded sticky traversals and cursor mutations on reserved homes, removing only the fixture's own keys; `dsql-integration`, URL gate only |
| Storage `queue_home_delivery_live_sticky_query_plans` | 1 | Actual first and deep continuation SQL over 8,192 fixture rows: sticky partial-index bounds and bounded primary-key payload lookups; set `TOKEIRA_QUEUE_HOME_PLAN_OUTPUT` to save plans; `dsql-integration`, URL gate only |
| Edge `queue_home_delivery_live_read_baseline` | 1 | 16 actual remote starts: normal/sticky, warm/cold, inline/split state, and one injected commit conflict or none, with logical run loads and physical read SQL attributed by node and phase; `dsql-integration`, URL gate only |
| Engine `queue_home_delivery_live_fenced_starts` | 1 | Property 3 on DSQL: 100 generated takeover and stale-incarnation schedules, each refusing the former writer's commit and starting under the new epoch, and 100 queue-home movements with an offer held on the wire; real gRPC between runtimes with peer credentials; `dsql-integration`, URL gate only; run after the read baseline, as above |
| Edge `activity_dispatch_live_read_counts` | 1 | 16 pushed/discovered, warm/cold, inline/split, zero/one-conflict combinations: queue owner 0 loads, execution owner 1 or 2 with a conflict; same-request and handoff replay each add a receipt observation. Exact start/replay SQL and separate background phases; `dsql-integration`, ignored, URL required; bootstraps an isolated eight-home database before the four engine entries |
| Engine `activity_queue_home_live_recovery` | 1 | 100 generated publication, retry and recovery cases with finite request/reply loss or refusal and durable discovery recovery; `dsql-integration`, ignored, URL required; first after activity read counts on the same bootstrapped isolated eight-home database |
| Engine `activity_queue_home_live_retirement` | 1 | 100 generated acquisition retirement and queue-home movement cases, including late results and replacement isolation; `dsql-integration`, ignored, URL required; follows recovery on the same database |
| Engine `activity_queue_home_live_competing_starts` | 1 | 100 generated competing-start, conflict and receipt-replay cases; one committed start and only its request may replay; `dsql-integration`, ignored, URL required; follows retirement on the same database |
| Engine `activity_queue_home_live_takeover` | 1 | 100 generated execution-owner takeover cases; the superseded fence cannot commit a start; `dsql-integration`, ignored, URL required; follows competing starts on the same database |
| Storage `workflow_dispatch_live_reset_uses_execution_home` | 1 | Eight-shard reset placement of hot state, timers and dispatch before any follow-up commit, with execution home distinct from the successor run-hash shard; `dsql-integration`, URL gate only |
| Storage `workflow_dispatch_live_generated_ordered_traversal` | 1 | Property 3: 100 generated ordered traversals, ties, multiple execution homes, read-only pages and mutations behind a cursor; `dsql-integration`, URL gate only |
| Storage `workflow_dispatch_live_generated_sticky_recovery` | 1 | Property 7: 100 generated durable deadline, affinity-reset, paused, speculative, closed and legacy cases, with normal rediscovery after timeout; `dsql-integration`, URL gate only |
| Storage `workflow_dispatch_live_generated_complete_repair` | 1 | Property 8: 100 generated two-walk repairs, interrupted head restarts, stale/orphan/sticky rows, NULL/false recovery flags and unchanged authoritative bytes; `dsql-integration`, URL gate only |
| Storage `workflow_dispatch_live_repair_decode_and_encoding_failures_preserve_authority` | 1 | Wrong-home, corrupt hot bytes and invalid sequence encoding abort repair without partial changes; `dsql-integration`, URL gate only |
| Storage `workflow_dispatch_live_fenced_repair_*` | 2 | Property 9: 100 generated repair interleavings plus ten fixed insertion/deletion controls; takeover and release in both commit orders, renewal, successor writes and terminal fence loss; `dsql-integration`, URL gate only |
| Runtime `workflow_dispatch_live_fenced_repair_final_gate` | 1 | Property 9: 100 generated empty-home final-gate interleavings with real lease changes and matching local cancellation, expiry or replacement; `dsql-integration`, URL gate only |
| Runtime `child_release_live_` | 2 | Property 20: a deleted parent's owed release reaches a real poll, and a release intent reaching a child that a cancel request already opened retires without a second workflow task; real time; ignored by default; runtime `dsql-integration`; run after storage schema bootstrap, in the preparation-sensitive order above |
| Runtime `child_fan_out_live_starts_every_child` | 1 | A measurement: one parent whose single workflow task starts 100 children, with all 32 default DSQL homes acquired and 256 outbound streams. It reports the time to a ready runtime, the time until every child exists and the parent has recorded every start, the outbound driver's attempt outcomes, the parent's commits, the lane's OCC retries and commit latency, and each operation class's waits for a connection. It fails if the children haven't all started within 15 minutes, or if two looks in a row, a tenth of a second apart, find an operation waiting beside a free connection. It releases all 32 homes and deletes and purges every run it made across them. Real time; ignored by default; runtime `dsql-integration`; run it on its own freshly migrated disposable database, as above |
| Runtime `workflow_dispatch_live_acquisition_rejects_superseded_tracker_installs` | 1 | Real lease acquisition, interrupted recovery and rejected old-generation installs in all recovery trackers; runtime `dsql-integration`, URL gate only; run after storage schema bootstrap |
| Storage `workflow_dispatch_live_query_plans` | 1 | Before/after queue Live/Exact and actual home page SQL, including full traversal of deep equal-time pages, with 16,384 seeded rows; set `TOKEIRA_WORKFLOW_DISPATCH_PLAN_OUTPUT` to save plans, selectivity, returned-row/page-statement counts and traversal durations; `dsql-integration`, URL gate only |
| Storage `placement_live_` | 4 | Stopped-cluster hot/timer relocation, concurrent starters and late-page exclusion, raw legacy-encoded lease refusal, corruption diagnostics, reset preservation, duplicates/orphans, exact joined continuation plans and screening latency; `dsql-integration`, URL gate only |
| Storage `dsql_bulk_` (`bulk_write_tests`) | 13 | The paged bulk writes: spills of more than 3,000 rows or 10 MiB, the deletion of a run owning more than 3,000 rows, resets whose copied history is over 1 MiB or 10 MiB or whose successor holds 3,500 timers, a reset of a closed workflow, a start between a reset's commit and its materialization, a purge resumed by two purges at once, an abandoned materialization refusing its open transaction, a 120-batch deletion across numeric key widths, exact deletions for short and full history pages, and a refused page stopping its attempt even when its hold clears before return; `dsql-integration`, URL gate only |
| Storage `dsql_lease_fence_` (`lease_fence_tests`) | 11 | The bundle lease fence through Tokeira's repository: stale transition commits and a deletion held after their fence reads while another node takes the home over, each aborted and refused on its retry; a materialization stopped between its transactions and a recovery switch, both refused after a takeover; 100 generated lease histories in which only a change of ownership writes the epoch; a lost fence under each loss and write, changing nothing; the owner's renewals and refreshes beside its writes in flight; a write that commits first aborting a takeover; and 100 generated interleavings of fenced writes with renewals, refreshes, takeovers and releases; `dsql-integration`, URL gate only |
| Storage `workflow_dispatch_live_generated_legacy_disposal` | 1 | Property 10: 100 interrupted disposal and concurrent-commit cases, preserving deferred unknown/corrupt copies and authoritative state; covered legacy activity copies are now also disposable; `dsql-integration`, URL gate only |
| Storage `workflow_dispatch_live_disposal_rolls_back_cancelled_page_and_keeps_bounds` | 1 | Cancellation before page commit leaves legacy rows intact; resumed pages inspect at most 64 keys; `dsql-integration`, URL gate only |
| Storage `dsql_transaction_limits` | 6 | DSQL's transaction limits, apart from the bulk writes' budgets: 3,000 rows, deleted rows included and rows read `FOR UPDATE` not; 9 MiB of values but not 10, deleted rows not counted; 1 MiB a value; `dsql-integration`, URL gate only |
| Storage `history_event_tests` | 4 | The one-lookup read of a history event: each event of batches of one and of several events and of a reset successor's copied batches; the lookup's plan on a run of 5,000 batches, for an event near the end and one near the start: a backward scan of the primary key with both key columns in its index condition, no sort, and the limit pushed down to storage, which returns one row; and dispatch rows and backlog entries an earlier release wrote with an activity's input; set `TOKEIRA_HISTORY_EVENT_PLAN_OUTPUT` to save the plans; `dsql-integration`, URL gate only |
| Storage `large_value_tests` | 17 | Values over the part size, stored in parts: a 2 MiB payload and a batch of nearly 4 MiB, read back by each read of history; a state that grows over the part size and shrinks below it, up to 7.5 MiB; a reset of a base whose history and state are over the part size; a deletion whose purge leaves no part; 8 generated sequences of state sizes, each write leaving exactly its state's parts; a purge held after each of its transactions, a history read held before it reads its parts while a purge runs, and a load held before it reads its parts while a commit replaces the state, each reading whole values; a row of two parts of the part size, which DSQL commits; CHASM nodes whose data grows to 6 MiB and shrinks, read back by each read of their execution; 8 generated sequences of a node's data sizes, each write leaving exactly its parts; an execution's deletion leaving no part; a load of a node held before it reads its parts while a persist replaces the data, reading one version whole; and worker invocation requests on each side of the part size, up to 2 MiB, read back by each read of their action and stored whole only within the part size; `dsql-integration`, URL gate only |
| Projection `dsql_store::large_value_tests` | 4 | Generated grow/shrink sequences leave exactly the current memo's parts, including tombstones and rejected older images; staged flips and standalone upserts replace parts; a list held between its row and parts reads returns one version while another apply replaces the memo; `dsql-integration`, URL gate only |
| Storage visibility cases in `dsql::large_value_tests` | 3 (included above) | An image over 1 MiB commits and reads back; generated image deletions leave no parts; a split image seeds a legacy accumulator from its whole context; `dsql-integration`, URL gate only |
| Engine `large_value_visibility::live` | 2 | Real starts carry a memo through the event, state, image and visibility row; generated sizes cover both sides of the part size and whole values have no count or parts; a memo exactly at the 2 MiB admission limit follows the same path; `dsql-integration`, URL gate only |
| Runtime `dsql_statement_budget` | 1 | A measurement and a budget: the statements and round trips of every commit of one workflow's lifecycle on a fenced node, checked against the production round-trip metric, the reads around each, the node's background statements, and the generic plan of every distinct statement; runtime `dsql-integration`, URL gate only; run it on its own freshly migrated disposable database, as above |
| Runtime `dsql_activity_inputs` | 3 | Activity inputs read from history: six pending activities with inputs of about 200 KB each, three activities scheduled in one batch, and a reset successor's activities delivered from its copied batches; runtime `dsql-integration`, URL gate only; run after storage schema bootstrap |
| Runtime `workflow_dispatch_live_lost_publication_offered_by_next_pass`, `activity_dispatch_live_lost_publication_offered_by_next_pass` and `activity_dispatch_live_backlog_counts_rows_without_pollers` | 3 | A workflow task and an activity task whose post-commit publication fails reach a parked poll by the next discovery pass, within two discovery periods, without a restart; with no poller, DescribeTaskQueue counts due activity rows in their priority bands and leaves out a row due later; runtime `dsql-integration`, ignored, URL required; they prepare 4096 homes, so run them after storage schema bootstrap and before the eight-home placement fixtures |

Run the suites and their test cases serially against the selected database. The shard
fixtures reuse a deterministic shard ID across nextest's separate test processes:

```bash
cargo nextest run -p tokeira-storage --features dsql-integration --locked --profile dsql-live --test dsql_shard_leasing --test-threads 1
cargo nextest run -p tokeira-storage --features dsql-integration --locked --profile dsql-live --test dsql_on_conflict_counts --test-threads 1
cargo nextest run -p tokeira-storage --features dsql-integration --locked --profile dsql-live --test dsql_embedded_ownership --test-threads 1
cargo nextest run -p tokeira-storage --features dsql-integration --locked --profile dsql-live --test dsql_lease_fence --test-threads 1
cargo nextest run -p tokeira-projection --features dsql-integration --locked --profile dsql-live --test dsql_projection_persistence --test-threads 1
cargo nextest run -p tokeira-projection --features dsql-integration --locked --profile dsql-live --test-threads 1 -E 'test(/^dsql_store::tests::dsql_/)'
cargo nextest run -p tokeira-projection --features dsql-integration --locked --profile dsql-live --test-threads 1 -E 'test(/^dsql_store::passes_tests::/)'
cargo nextest run -p tokeira-projection --features dsql-integration --locked --profile dsql-live --test-threads 1 -E 'test(/^dsql_store::bounded_apply_tests::/)'
cargo nextest run -p tokeira-projection --features dsql-integration --locked --profile dsql-live --test-threads 1 -E 'test(/^dsql_store::large_value_tests::/)'
cargo nextest run -p tokeira-engine --features dsql-integration --locked --profile dsql-live --test large_value_visibility --test-threads 1 -E 'test(/^live::/)'
cargo nextest run -p tokeira-engine --features dsql-integration --locked --profile dsql-live --test live_embedded_attr_copy --test-threads 1
cargo nextest run -p tokeira-engine --features dsql-integration --locked --profile dsql-live --lib --test-threads 1 -E 'test(/^client_class_tests::live::/)'
cargo nextest run -p tokeira-storage --features dsql-integration --locked --profile dsql-live --test-threads 1 -E 'test(/^dsql::projection_log::tests::live::/)'
cargo nextest run -p tokeira-storage --features dsql --locked --profile dsql-live --test-threads 1 -E 'test(=dsql::chasm_node::tests::dsql_archetype_scoped_business_ids) | test(=dsql::chasm_node::tests::dsql_chasm_node_store_round_trips_and_fences) | test(=dsql::chasm_node::tests::dsql_concurrent_starts_fence_pointer_and_roll_back_losing_nodes) | test(=dsql::chasm_node::tests::dsql_a_chasm_execution_commits_only_with_its_pointer) | test(=dsql::chasm_node::tests::dsql_a_backfill_returns_what_it_copied)'
cargo nextest run -p tokeira-storage --features dsql --locked --profile dsql-live --test-threads 1 -E 'test(=dsql::task_queue_config::tests::dsql_task_queue_policy_survives_repository_recreation) | test(=dsql::worker_deployment_repository::tests::dsql_worker_deployment_repository_cas_and_pagination_match_contract)'
cargo nextest run -p tokeira-storage --features dsql-integration --locked --profile dsql-live --test-threads 1 --run-ignored only -E 'test(/^dsql::run_repository::projection_accumulator_tests::/)'
```

The accumulator tests run for about 45 minutes in all. The longest two take about 14
minutes each, inside the profile's twenty-minute limit.

A green result with the URL gates unset is not live evidence. Record the revision, suite,
and outcome after a credentialed run. Leave out the connection URL, the run's date and
times, and the Region.

The sticky-page fixtures reserve homes above 1,000,000 and delete only their generated
keys. The plan fixture and generated contract write dispatch rows directly: they test
read selection and pagination, independently of atomic maintenance's existing contracts.
Their reserved homes do not add recovery work to other suites. Run their checks serially:

```bash
cargo nextest run -p tokeira-storage --features dsql-integration --locked --profile dsql-live --lib -E 'test(queue_home_delivery_live_sticky_)'
```

The workflow-dispatch tests use only `TOKEIRA_DSQL_TEST_DATABASE_URL`, apply the
embedded migrations, and await ASYNC index readiness. Run them serially on an
ephemeral cluster. The generated transaction suite also runs for several minutes.

```bash
cargo nextest run -p tokeira-storage --features dsql-integration --locked --profile dsql-live --test-threads 1 -E 'test(workflow_dispatch_live_) & !test(workflow_dispatch_live_generated_complete_repair) & !test(workflow_dispatch_live_acquisition_rejects_superseded_tracker_installs)'
```

The disposal continuation probe `workflow_dispatch_live_disposal_bounds_activity_prefix_and_passes_corruption`
checks the SQL used by the running adapter. Set `TOKEIRA_WORKFLOW_DISPOSAL_PLAN_OUTPUT`
to retain its plan locally. It verifies a 64-key activity prefix, corrupt-row deferral,
and an indexed continuation bound without a filtered workflow-only table scan.

The placement suite uses the same gate and migrated database. Its screening
fixture inserts 12,288 hot rows and timers, explains the exact first/deep joined
page SQL, and measures the unchanged placement pass. Set
`TOKEIRA_PLACEMENT_REPORT` to a local output path to retain the plans and the
explicitly labelled extrapolation. Test-only marker resets require a disposable
database with every other writer stopped.

```bash
cargo nextest run -p tokeira-storage --features dsql-integration --locked --profile dsql-live --test-threads 1 -E 'test(placement_live_)'
```

The runtime acquisition check reuses the migrated database from the storage
preparation suites above. It must precede lease-taking suites. It adds no dependency;
its opt-in feature enables
the existing DSQL storage dependency. Run it serially in the same cluster lifecycle:

```bash
cargo nextest run -p tokeira-runtime --features dsql-integration --locked --profile dsql-live --lib -E 'test(workflow_dispatch_live_acquisition)'
```

The bulk-write tests and the limits probe also use only `TOKEIRA_DSQL_TEST_DATABASE_URL`.
The bulk-write tests apply the embedded migrations; the probe creates and writes only its own
table, `dsql_limits_probe`. Run them serially on an ephemeral cluster:

```bash
cargo nextest run -p tokeira-storage --features dsql-integration --locked --profile dsql-live --test-threads 1 -E 'test(dsql_bulk_)'
cargo nextest run -p tokeira-storage --features dsql-integration --locked --profile dsql-live --test dsql_transaction_limits --test-threads 1
```

The lease-fence tests also use only `TOKEIRA_DSQL_TEST_DATABASE_URL` and apply the embedded
migrations. They hold writes and acquisitions at test-only pause points, so each takeover
lands at a chosen moment. Each test takes the leases of the homes its runs live on and
clears them when it finishes. Run them serially:

```bash
cargo nextest run -p tokeira-storage --features dsql-integration --locked --profile dsql-live --test-threads 1 -E 'test(/^dsql::run_repository::lease_fence_tests::/)'
```

The workflow repair fence suites run after preparation-sensitive suites, alongside
the lease-taking suites. Storage owns home 241 of 256, cleans its recovery candidates
and dispatch keys after each case, and clears its lease. Runtime owns empty home 242
of 256 and releases its leases after each case. Neither scans shard 0 or another
suite's home. Storage bootstraps schema before the runtime suite:

```bash
cargo nextest run -p tokeira-storage --features dsql-integration --locked --profile dsql-live --lib --test-threads 1 -E 'test(workflow_dispatch_live_fenced_repair_)'
cargo nextest run -p tokeira-runtime --features dsql-integration --locked --profile dsql-live --lib --test-threads 1 -E 'test(workflow_dispatch_live_fenced_repair_final_gate)'
```

The fixed storage controls keep every other writer off the repair's dispatch key.
Only the lease changes while repair is paused. Generated cases additionally permit
successor writes, and use execution homes different from run-hash mappings. A
negative control that removes the repair fence must preserve its write pause point;
otherwise it tests a broken barrier instead of the ownership invariant. The runtime
control invalidates the original acquisition immediately before its local comparison;
it does not add a separate database read before activation. URL-unset returns count
as skipped live coverage, even when the test harness reports success.

The history-event tests also use only `TOKEIRA_DSQL_TEST_DATABASE_URL` and apply the
embedded migrations. The runtime's activity-input tests reuse the migrated database from
a preceding storage test, as the acquisition check does. Run the activity-input
suite in the preparation-sensitive order above, before lease-taking suites. Both
commands run serially in the same cluster lifecycle:

```bash
cargo nextest run -p tokeira-storage --features dsql-integration --locked --profile dsql-live --test-threads 1 -E 'test(/^dsql::run_repository::history_event_tests::/)'
cargo nextest run -p tokeira-runtime --features dsql-integration --locked --profile dsql-live --test dsql_activity_inputs --test-threads 1
```

The large-value tests also use only `TOKEIRA_DSQL_TEST_DATABASE_URL` and apply the
embedded migrations. They hold purges, history reads and loads at test-only pause
points. Run them serially:

```bash
cargo nextest run -p tokeira-storage --features dsql-integration --locked --profile dsql-live --test-threads 1 -E 'test(/^dsql::(run_repository::)?large_value_tests::/)'
```

## Endpoint-gated IAM connector

Set both `TOKEIRA_DSQL_TEST_ENDPOINT` and `TOKEIRA_DSQL_TEST_REGION` for an existing
cluster. `dsql_connector_iam` returns without connecting when either is unset. The standard
AWS credential chain must supply an identity authorized for the connector's `admin`
connection, as described in the [managed lifecycle prerequisites](managed-embedded-dsql-live-aws.md#prerequisites).

```bash
cargo nextest run -p tokeira-storage --features dsql-integration --locked --profile dsql-live --test dsql_connector_iam
```

This test builds the production `ConnectionFactory`, creates an IAM-authenticated TLS
connection, and checks `SELECT 1`. It does not provision a cluster or change schema, and
it does not use either URL gate above. It proves the connector path that the URL-gated
suites bypass.

To see the key exchange selected by the cluster, set the same endpoint and Region
and run the ignored TLS probe. Use the full endpoint hostname so certificate
verification covers the same name the client sends to DSQL.

```bash
cargo nextest run -p tokeira-storage --features dsql-integration --locked --profile dsql-live \
  --run-ignored only --no-capture -E 'test(dsql_live_tls_key_exchange)'
```

The probe sends a PostgreSQL SSL request and verifies the TLS certificate and
hostname. It stops before authentication. A result of `X25519MLKEM768` means
the peer chose hybrid post-quantum key exchange. A classical result such as
`X25519` also passes.

## Reservoir load

`dsql_reservoir_live` drives reservoirs through the production `ConnectionFactory` with the
same two variables: a burst of operations through a small reservoir, a connection storm from
eight reservoirs refilling past the cluster's connection burst, and 24 reservoirs of 50
starting together through one shared rate limiter table. The shared start also needs
`TOKEIRA_DSQL_TEST_RATE_LIMITER_TABLE`, a DynamoDB table in the same Region with a string
partition key named `pk`, and returns early without it. Use a throwaway cluster and table:
the storm bypasses the shared rate limiter, and each test spends the cluster's connection
burst, so run them one at a time. Each prints what it measured. The cluster's burst takes
ten seconds to refill, so a shared start that follows the storm sooner reports connects
refused for the rate: the shared table does not know what the storm spent.

```bash
cargo nextest run -p tokeira-storage --features dsql-integration --locked --profile dsql-live \
  --test-threads 1 --no-capture --test dsql_reservoir_live
```

The connection ledger's store cases run against DynamoDB under `dsql-integration`: against
the same table when `TOKEIRA_DSQL_TEST_RATE_LIMITER_TABLE` and `TOKEIRA_DSQL_TEST_REGION`
are set, or against DynamoDB Local when `TOKEIRA_DYNAMODB_LOCAL_ENDPOINT` names one, and
they return early otherwise. Each case writes items of its own:

```bash
cargo nextest run -p tokeira-storage --features dsql-integration --locked \
  -E 'test(/ledger::store_tests::dynamodb::/)'
```

Three more groups run inside the storage crate, gated on the same variables:

- **The quota reader** asks Service Quotas for the account's connection limit and then for
  the cluster's own, and checks that the reader takes the cluster's value where there is
  one and the account's otherwise. It needs `servicequotas:GetServiceQuota` and touches
  nothing on the cluster.
- **The checkout ping and the settler** run on real connections. A connection idle past a
  second is pinged before it is handed out. A caller that gives up during a slow statement,
  or with a transaction open, costs no connection: the settler reads what is owed, rolls
  back, and the same connection serves the next operation with nothing of the abandoned
  transaction visible. They create one scratch table, `tokeira_live_settle`.
- **Two nodes through a storm.** The test starts a second process, the test binary running
  only its node test, and both nodes book from the table in
  `TOKEIRA_DSQL_TEST_RATE_LIMITER_TABLE`. Another client spends the cluster's burst
  outside the ledger, and both nodes refill into the empty bucket. It asserts that a
  `53400` pauses both nodes, that only probes connect until one connects, one at a time
  and each refused one followed by a longer pause, and that the burst then reopens from
  its first step and grows a step at a time. It spends the cluster's connection burst, so
  run it last and alone.

```bash
cargo nextest run -p tokeira-storage --features dsql-integration --locked --profile dsql-live \
  --lib --no-capture -E 'test(/^dsql::quota::live_tests::/) | test(/^dsql::reservoir::live_tests::connection_live_a/)'
cargo nextest run -p tokeira-storage --features dsql-integration --locked --profile dsql-live \
  --lib --no-capture -E 'test(/^dsql::reservoir::live_tests::connection_live_two_nodes/)'
```

## Schema-bootstrap recovery

The ignored `dsql_schema_bootstrap` test requires both
`TOKEIRA_DSQL_SCHEMA_BOOTSTRAP_TEST_DATABASE_URL` and
`TOKEIRA_DSQL_SCHEMA_BOOTSTRAP_TEST_ACK=MUTATE_DISPOSABLE_EMPTY_DATABASE`. It has no
`DATABASE_URL` fallback. It refuses a database whose current schema already contains
relations, then seeds the interrupted bootstrap state and migrates through the embedded
target. It never resets or cleans the database; use a new disposable empty database for
each run, including after an interruption.

```bash
cargo nextest run -p tokeira-storage --features dsql-integration --locked --profile dsql-live \
  --test dsql_schema_bootstrap --run-ignored only \
  -E 'test(=token_zero_empty_ledger_state_converges_through_the_embedded_target)'
```

The same test binary holds the ignored V068 upgrade test, which needs a separate
database already at V068 and its own acknowledgement. The filter above leaves it out;
the [V068 upgrade regression](managed-embedded-dsql-live-aws.md#v068-upgrade-regression)
section of the managed runbook describes how to run it.

## Plain migration runner paths

The ignored `dsql_migration_runner` test requires
`TOKEIRA_DSQL_MIGRATION_RUNNER_TEST_DATABASE_URL` and
`TOKEIRA_DSQL_MIGRATION_RUNNER_TEST_ACK=MIGRATE_DISPOSABLE_EMPTY_DATABASE`, and refuses a
database whose current schema already contains relations. It migrates the full embedded
corpus through `MigrationRunner::apply_connection`, which `tkr schema setup` uses, then
checks that `MigrationRunner::apply` finds nothing to apply. Set
`TOKEIRA_DSQL_MIGRATION_RUNNER_TEST_FIRST=pool` to run the two paths the other way round.
Use a new empty database for each run. A full migration with its index builds takes
about twenty minutes, as above.

```bash
cargo nextest run -p tokeira-storage --features dsql-integration --locked --profile dsql-live \
  --test dsql_migration_runner --run-ignored only
```

## The activity state drop

The ignored `dsql_activity_state_drop` test requires
`TOKEIRA_DSQL_ACTIVITY_STATE_DROP_TEST_DATABASE_URL` and
`TOKEIRA_DSQL_ACTIVITY_STATE_DROP_TEST_ACK=MUTATE_DISPOSABLE_EMPTY_DATABASE`, and refuses a
database whose current schema already contains relations. It runs these steps:
1. Migrates the database to the target of the release before the drop, and writes 4,000
   `activity_state` rows in transactions of 1,000.
2. Migrates it with `MigrationRunner::apply_connection`, which `tkr schema setup` uses, and
   checks that no `activity_state` table or index remains and that a validate-only
   assessment finds the schema compatible.
3. Forgets the drop's ledger row and applies the drop again under the automatic policy,
   as the embedded engine does after a crash.
4. Rebuilds an earlier release's table, with rows and indexes, for the automatic policy to
   drop.

Use a new empty database for each run. Its two migrations together apply the whole
corpus, about twenty minutes as above, before the rebuilt indexes add their own builds.

```bash
cargo nextest run -p tokeira-storage --features dsql-integration --locked --profile dsql-live \
  --test dsql_activity_state_drop --run-ignored only
```

## Distributed startup schema check

The three ignored `distributed_schema_live_tests` in `tokeira-engine` start a
listener-backed distributed node, as `tokeirad` with `infrastructure.storage = "dsql"`
starts, against an existing cluster and the DynamoDB rate limiter table its nodes share.
Set `TOKEIRA_DSQL_DISTRIBUTED_ENDPOINT`, `TOKEIRA_DSQL_DISTRIBUTED_REGION` and
`TOKEIRA_DSQL_DISTRIBUTED_RATE_LIMITER_TABLE`; each test fails when one is unset. Run these
tests serially (`--test-threads 1`). Use a separate fixture from placement suites that
deliberately use a different home count. The table needs only a string partition key named
`pk`. The standard AWS credential chain must supply an identity authorized for the
connector's `admin` connection and for the table.

```bash
cargo nextest run -p tokeira-engine --features dsql-integration --lib --locked --profile dsql-live \
  --test-threads 1 --run-ignored only -E 'test(/distributed_schema_live_tests::/)'
```

Each test first applies the embedded migrations and forgets any ledger version past what
the release reads, so the tests run in any order and again on the same cluster. The first
run on a new cluster applies the whole corpus.
- One test forgets the target's ledger row, and one records a version past the maximum
  readable one. Each start must be refused, and must leave as it found them the ledger,
  the compatibility record, the shard leases and both listener addresses. Each test then restores the ledger.
- The third starts a node on the target schema and calls `GetSystemInfo`.

## Single-node claim

The ignored `single_node_claim_live_tests` test in `tokeira-engine` starts listener-backed
distributed nodes without a controller on one cluster, with the environment and the
table of the distributed schema check's tests. Run it after those tests, so that a new
cluster's first migration doesn't count against its time limit.

```bash
cargo nextest run -p tokeira-engine --features dsql-integration --lib --locked --profile dsql-live \
  --test-threads 1 --run-ignored only -E 'test(/single_node_claim_live_tests::/)'
```

The test removes the `tokeirad-owner` claim, then:
- starts node A, then node B beside it. B tries for 80 s and refuses, naming A's claim. It
  leaves both its listener addresses free, and the ledger, the shard leases and A's claim as
  they were;
- stops A cleanly, which releases the claim, and starts B at once;
- starts A again and crashes it without a release. B serves only once A's hold has
  expired and 5 minutes more have passed on the database's clock;
- gives the claim to another owner with SQL. B's next renewal is fenced, B's server
  drains, and B returns an error.

The crash step waits out a full quiescence, so the test takes about seven minutes. It
removes the claim when it ends.

## Embedded takeover

The ignored `live_embedded_takeover` suite uses the same environment as
`live_embedded_attr_copy`: `TOKEIRA_DSQL_TEST_DATABASE_URL`,
`TOKEIRA_DSQL_TEST_CLUSTER_ID`, `TOKEIRA_DSQL_TEST_CLUSTER_ARN`,
`TOKEIRA_DSQL_TEST_ENDPOINT`, and `TOKEIRA_DSQL_TEST_REGION`. It returns without
connecting when any is unset. Run it serially on a disposable cluster with no other
engine running: it removes the `embedded-owner` claim before starting.

```bash
cargo nextest run -p tokeira-engine --features dsql-integration --locked --profile dsql-live \
  --test live_embedded_takeover --test-threads 1 --run-ignored only
```

It starts an embedded engine with a clean claim, drops it without shutdown, and waits
for its hold to expire on the database's clock. Its successor must report an expired
takeover and wait out quiescence, then serve calls every few seconds for at least 65
seconds. The claim must still name the successor with a future expiry, and shutdown
must release it. This catches renewal starting too late to preserve the takeover
claim. The suite takes about seven minutes on a migrated cluster; a new cluster's
first migration takes additional time.

## Managed lifecycle

The [managed embedded DSQL live-AWS runbook](managed-embedded-dsql-live-aws.md) covers the
separate ignored test that creates and destroys a billable cluster and starts the full
embedded engine. Follow its acknowledgement, credential, descriptor, and recovery rules.
The connector migration needs this lifecycle run as well as the endpoint test and every
URL-gated test. They run on a credentialed operator host; the managed runbook adds a
longer override for its lifecycle test to the `dsql-live` profile, because cluster
lifecycle operations take longer still.

## Child replacement

The `dsql::run_repository::pair::child_replacement_live_tests` entries use
`dsql-integration` and return before connecting when `TOKEIRA_DSQL_TEST_DATABASE_URL`
is unset. Run them serially on the disposable cluster:

```bash
cargo nextest run -p tokeira-storage --features dsql-integration --locked --offline --profile dsql-live -E 'test(child_replacement_live_)'
```

- `child_replacement_live_all_or_nothing`: a refused successor rolls back both runs;
  an accepted pair closes the incumbent, creates the child and moves current together.
- `child_replacement_live_source_close_conflicts_with_guard_read`: source close after
  the transaction's guard read invalidates its entire destination pair at commit.
- `child_replacement_live_moved_pointer`: a displaced current execution refuses both writes.
- `child_replacement_live_duplicate`: provenance identifies an exact repeat after the
  source operation has retired, without repeating either effect.

Compilation alone does not establish live coverage.

## Atomic successors

`dsql::run_repository::atomic_successors_live_tests::atomic_successors_live` is gated by
`TOKEIRA_DSQL_TEST_DATABASE_URL` and `dsql-integration`. It returns early when the URL is unset.
Run it on a disposable cluster:

```bash
cargo nextest run -p tokeira-storage --features dsql-integration --locked --offline --profile dsql-live -E 'test(atomic_successors_live)'
```

The four parts check workflow-task continue-as-new, retry and cron closes plus run-timeout retry;
rollback when a successor key already exists; refusal when SQL has moved the current pointer;
and an oversized pair whose close and successor each fit separately. The large fixture keeps input,
memo and header below their payload limits and history below its per-transition limit. Its combined
write set repeats the memo in successor state and projection. The offline property separately checks
that runtime size fallback reaches the successor lane while the node drains.

The missing-successor-write control must fail the first part. The skipped-pointer-condition control
must fail the third part. No live success is implied by compilation or the URL-unset early return.

## Namespace repository

The namespace contract exercises create, duplicate-name and duplicate-ID refusal,
name/ID reads, enumeration including tombstones, revision-conditional replacement,
rename and rename collision, stale-write refusal, and deletion. It creates unique
names and deletes its records on success. The live entry is ignored by default;
missing configuration fails an explicitly selected run.

```bash
cargo nextest run -p tokeira-storage --features dsql --locked --profile dsql-live --run-ignored all --no-tests fail -E 'test(dsql_namespace_contract)'
```

Select an ephemeral cluster with `TOKEIRA_DSQL_TEST_DATABASE_URL`. This entry
applies the embedded migrations before testing, including V135 (namespace records)
and V136 (the asynchronous unique name index).

The namespace contract also checks deletion-delay/deadline persistence and verifies
that deleting a renamed record by ID preserves a new registration of its old name.

## Batch operations

The batch contract creates a job, claims, renews, commits and releases its lease,
stops it, deletes it and creates it again under the same ID, and checks that a write
naming the earlier job, claim or version is refused each time. It stores requests at the
part size, one byte over it and well above it, with a stop reason that needs parts of its
own, reads each back, and checks that a deletion leaves no part. It stores two job IDs of
1,000 bytes, the longest there are, that differ only in the last one. It pages through one
namespace, through the whole table, and through the running jobs that nobody holds. Two
callers then create, claim and stop one job at the same moment, and exactly one of each
pair must succeed without an error to the other. Last, among 4,000 finished jobs and 1,000
that nodes hold, the look for the 1,000 others must read one page of
`idx_batch_operation_running` and nothing else.

```bash
cargo nextest run -p tokeira-storage --features dsql --locked --profile dsql-live --run-ignored all --no-tests fail -E 'test(dsql_batch_operation_contract)'
```

Select an ephemeral cluster with `TOKEIRA_DSQL_TEST_DATABASE_URL`. The entry applies the
embedded migrations before testing, including V137 (batch operations), V138 (their parts)
and V139 (the index of running ones). Missing configuration fails an explicitly selected run.

## Schedules

The schedule contract creates, loads, claims, renews, commits and deletes schedules, and
checks that a write naming an earlier life, version or claim is refused each time. It
accepts requests while another node holds the lease, loses a commit's answer before and
after the write, and repeats requests after a deletion. It stores a definition of 2 MiB
and counts the parts that each write leaves. A schedule ID of 977 bytes, the longest there
is, must fit the table's key and both indexes. Pairs of callers then create and claim one
schedule at the same moment, and a request meets a commit. Exactly one of each pair must
succeed, without an error to the other. A lease is left to end by itself, which takes 30
seconds, and the schedule must then come due without another write. Last, among 11,000
schedules, the look for due ones must read one range of `idx_schedule_wake` for each of
the 16 buckets, and the look for a node's own requests one range of `idx_schedule_asked`.
No step of either plan may filter, or return more rows than its limit: 16 for each bucket
and 64 for the node. DSQL's lowest step, the B-tree scan, reads an index in pages of 100
entries. It may read one page of each range, although one bucket has more than 1,000
schedules that are due.

Both contracts check these plans twice, with the planner's statistics as they are after
the rows were written, and again after `ANALYZE`. Set `TOKEIRA_LOOK_PLAN_OUTPUT` to a file
to keep every plan, with the number of rows that the planner expects and the plans of some
statements that no node sends. A failure prints the same. The batch contract also adds what
DSQL charges for the renewal of a batch, once with a small request and once with one that
fills its row.

```bash
cargo nextest run -p tokeira-storage --features dsql --locked --profile dsql-live --run-ignored all --no-tests fail -E 'test(dsql_schedule_contract)'
```

Select an ephemeral cluster with `TOKEIRA_DSQL_TEST_DATABASE_URL`, and one that no server
uses: the contract takes every due schedule it finds. The entry applies the embedded
migrations before testing, including V140 (schedules), V141 (their wake times), V142
(their large values) and V143 (the requests that wait for a node). Missing configuration
fails an explicitly selected run.
