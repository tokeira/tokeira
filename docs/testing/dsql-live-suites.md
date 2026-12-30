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
test forty minutes. A first migration can exceed the default three minutes. The plain
runner starts independent index builds together and validates each batch before recording
any version in it. The embedded engine's fenced creation path validates one index at a time.

On an empty DSQL store, `time_preparation_from_the_previous_schema` measured 313 seconds
for the plain runner to create the schema through V136 and 9.5 seconds to prepare that
store through V154. The three index builds overlapped, taking 5 to 6 seconds each.
Each other preparation step took 0.11 to 0.17 seconds. The probe measures schema work.
The rehearsal measures how long calls to older nodes wait.

On a new cluster, apply the schema once before the first suite, so that no suite's test
carries the migration and a slow or failed migration shows up as itself. Run the
[plain migration runner test](#plain-migration-runner-paths) while the database is still
empty, with `TOKEIRA_DSQL_MIGRATION_RUNNER_TEST_DATABASE_URL` set to the same URL as
`TOKEIRA_DSQL_TEST_DATABASE_URL`. It applies the corpus through the path
`tkr schema setup` uses and leaves the schema in place, so each suite's own migration
finds nothing to apply. [Schema-bootstrap recovery](#schema-bootstrap-recovery) and
[the activity state drop](#the-activity-state-drop) also need an empty database: give
each a new cluster of its own, where it applies the whole corpus itself.

A command below that is a plain `cargo test` has no time limit: its test builds a whole
schema and then does long work of its own.

**Each test beside another release needs a cluster and a limiter table of its own.** It
installs the older schema into an empty database, and the 0.9.1 controller derives the
table's name from the cluster's.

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
cleanup. The activity fixture has a separate runtime entry,
`activity_dispatch_live_acquisition_spans_recovery_pages`. Use immutable nextest
archives and retain the case receipts described
in that matrix. A default pass does not establish live coverage.

The storage contract selection `test(storage_contract_live_)` includes
`storage_contract_live_history`, `storage_contract_live_recovery`,
`storage_contract_live_legacy_recovery`, `storage_contract_live_limit_binding`,
`storage_contract_live_commit_outcomes`, `storage_contract_live_competing_commits`,
`storage_contract_live_lease_fence`, `storage_contract_live_starts_after_a_current_run`,
`storage_contract_live_projection_pages` and `storage_contract_live_projection_deletion`.
Use the [contract matrix](storage-contract-tests.md) for the fixture and order of each.

Each shared-cluster suite that opens an engine sets the four conversion markers
for its own shard count before starting. Stop the previous engine first and run
these commands serially. The conversion markers impose no order on the suites.

```bash
cargo nextest run -p tokeira-storage --features dsql-integration --locked --profile dsql-live --test-threads 1 -E 'test(workflow_dispatch_live_generated_complete_repair)'
cargo nextest run -p tokeira-runtime --features dsql-integration --locked --profile dsql-live --test dsql_activity_inputs --test-threads 1
cargo nextest run -p tokeira-runtime --features dsql-integration --locked --profile dsql-live --run-ignored all --test-threads 1 -E 'test(child_release_live_)'
cargo nextest run -p tokeira-runtime --features dsql-integration --locked --profile dsql-live --test-threads 1 -E 'test(workflow_dispatch_live_acquisition_rejects_superseded_tracker_installs)'
```

Run the child fan-out measurement against a **separate freshly migrated disposable
database**, selected through `TOKEIRA_DSQL_TEST_DATABASE_URL`. It acquires all
32 homes, so the outbound driver has 256 streams. It releases all 32
homes, and deletes and purges every run it made; `--no-capture` shows its report.

```bash
cargo nextest run -p tokeira-runtime --features dsql-integration --locked --profile dsql-live --run-ignored all --test-threads 1 --no-capture -E 'test(child_fan_out_live_starts_every_child)'
```

Run activity read counts against a **separate empty disposable database**, selected
through `TOKEIRA_DSQL_TEST_DATABASE_URL`, followed by recovery, retirement,
competing starts and takeover on that same database. Read counts bootstrap the
schema before the first lease. Each engine entry requires
that bootstrapped schema and uses the same eight homes.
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
those homes. Work left by other tests can exhaust this fixture's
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
use reserved homes. The other two use the same eight homes, and each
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
database, acquires eight homes with fenced writes, as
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
database**, selected through `TOKEIRA_DSQL_TEST_DATABASE_URL`. It
migrates the database, acquires eight homes with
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

Measure how fast a pile of waiting workflow tasks drains against a **separate
freshly migrated disposable database**, selected through
`TOKEIRA_DSQL_TEST_DATABASE_URL`. The test migrates the database, acquires eight
homes and commits 1,000 runs whose first task waits, without telling the node of
them. Then 128 polls take the tasks. It asserts that each task is delivered once,
and deletes and purges every run and releases its homes before it ends.
`--no-capture` shows one summary line: the tasks, the polls, the elapsed time, the
rate, and the pages and runs that discovery read. The rate depends on the cluster
and on where the test runs, so compare two builds from one machine on one cluster.

```bash
cargo nextest run -p tokeira-runtime --features dsql-integration --locked --profile dsql-live --test dsql_backlog_drain --test-threads 1 --no-capture
```

## URL-gated storage and projection

Set `TOKEIRA_DSQL_TEST_DATABASE_URL` to a connection URL for a disposable test database.
The four integration suites fall back to `DATABASE_URL` when that variable is unset
and return without connecting when neither is set. Four CHASM tests, the lease-fence
check, the task-queue policy and worker-deployment tests, the projection store's and
passes' tests and the projection-log test use only `TOKEIRA_DSQL_TEST_DATABASE_URL` and
return without connecting when it is unset. The nine tests in the projection accumulator's module are ignored by default, use only
that variable, and fail when it is unset.
These suites connect through SQLx directly rather than the IAM connector. The database must permit schema setup and test-data writes; do not
point them at a database holding application data.

| Suite | Tests | Coverage |
|---|---:|---|
| Storage `dsql_shard_leasing` | 5 | Lease ownership and fencing, and every lease state an acquire can meet |
| Storage `dsql_on_conflict_counts` | 6 | The row count DSQL returns for an `ON CONFLICT` statement that leaves its row unwritten, and the answers of the slot, action, provenance, configuration and backlog operations built on one |
| Storage `dsql_embedded_ownership` | 1 | Embedded ownership lifecycle |
| Storage `dsql_lease_fence` | 1 | The conflict rules the lease-fence model assumes, through SQLx: ten interleavings of fenced run commits, renewals and takeovers on the suite's own probe tables, including the weaker fences the model rejects; no migrations; `dsql-integration`, URL gate only |
| Projection `dsql_projection_persistence` | 9 | Visibility persistence and queries, a partition's projection-log pages, and the attribute-index rows the projection-accumulator seed reads. Include the ignored `dsql_text_parameter_refuses_nul` to check rejection of a NUL in a text parameter |
| Storage `dsql_archetype_scoped_business_ids` | 1 | CHASM Property 8: scoped pointers ignore old rows; `--features dsql`, URL gate only |
| Storage `dsql_chasm_node_store_round_trips_and_fences` | 1 | CHASM nodes, atomic pointers and fencing, also of a deletion on the root's version; `--features dsql`, URL gate only |
| Storage `dsql_concurrent_starts_fence_pointer_and_roll_back_losing_nodes` | 1 | Concurrent CHASM creates and superseding pointers reject stale admission without orphaned nodes; `--features dsql`, URL gate only |
| Storage `dsql_a_chasm_execution_commits_only_with_its_pointer` | 1 | A new execution's nodes commit only when the current-run pointer held what the start expected; `--features dsql`, URL gate only |
| Projection `dsql_store::tests` | 5 | A visibility row is replaced only by a newer version; an apply's counters commit with its row; a failed read of the stored row fails the apply; the apply reads its row through the primary key; and concurrent applies in one rollup stripe, of the clients' store and of the writer's, never conflict; `--features dsql-integration`, URL gate only |
| Engine `client_class_tests::live` | 1 | Every kind of client call that uses the visibility store or ends a run's preparation takes only `read` and `commit` connections, on an embedded node with no projector and no scan running; `--features dsql-integration`, URL gate only. The node acquires every shard of the default placement, so run it on a database that no eight-home fixture has prepared |
| Projection `dsql_store::passes_tests` | 5 | Projection passes: images below, above and behind a pass's position all applied; two projectors of one partition outliving a failure, with Count exact; images deleted only once their run's used-versions list is applied, a failed apply keeping its images and an older partition never read; failed applies on a counter or a read keeping their images, with Count exact; and one partition's applies a second, its runs in the four rollup stripes a partition holds under the default partition count, the stripes applied together, with Count exact; set `TOKEIRA_PROJECTION_THROUGHPUT_OUTPUT` to keep the figures; `--features dsql-integration`, URL gate only |
| Projection `dsql_store::bounded_apply_tests` | 7 | A memo over 1 MiB applies and reads back whole. The bounded visibility apply: a first apply and an update past 3,000 index rows; interleaved large applies of one run matching one image at every step; a staged apply interrupted before its flip keeping the previous image; orphans matching nothing, and cleanup leaving nothing below the run's version; and the cell statements' plans; `--features dsql-integration`, URL gate only |
| Projection `dsql_store::text_match_tests` | 1 | Text predicates and their `AND`, `OR` and `NOT` over the same stored rows, by the previous release's statements and by the compiler's before the visibility upgrade is complete; `--features dsql-integration`, URL gate only |
| Projection `dsql_store::rebuild_tests` | 8 | The visibility pass's statements: a publication and the record of the version before it exclude each other in both commit orders, and in 20 races of the calls that production makes; rows restored for a version that has moved aren't committed, and an insert that finds rows already there says so; a run gets its ordered words and loses its record; a registry of more than a page, with a damaged registration that fails nothing else; the pages of the records; the plans of the page and record reads, through the primary keys; and an ordinary publication runs as many statements as before; `--features dsql-integration`, URL gate only |
| Storage `a_pending_images_live_read_seeks_the_primary_key` | 1 | The plan of the read of a run's waiting images: the projection log's primary key by partition, fanout and run; `dsql-integration`, ignored, URL required |
| Engine `live_embedded_attr_copy` | 1 | The embedded engine, started on the cluster by its identity, serves a store whose visibility pass hasn't run. A pass writes nothing while the copy of the search attributes that 0.9.1 makes is unfinished. With that finished it runs beside a projector over what each earlier release left, both ways of matching Text are checked against the values, unresolved runs are listed and repaired, and the engine starts again. It changes the markers of an empty, dedicated database; `--features dsql-integration`, gated on the test URL and `TOKEIRA_DSQL_TEST_CLUSTER_ID`, `TOKEIRA_DSQL_TEST_CLUSTER_ARN`, `TOKEIRA_DSQL_TEST_ENDPOINT` and `TOKEIRA_DSQL_TEST_REGION` |
| Storage `dsql::projection_log::tests::live` | 1 | A partition of 2,000 images paged in key order and deleted by name, a key at most once, with the page reads and the delete through the primary key; set `TOKEIRA_PROJECTION_LOG_PLAN_OUTPUT` to save the plans; `dsql-integration`, URL gate only |
| Storage `dsql_task_queue_policy_survives_repository_recreation` | 1 | A task queue's stored policy survives recreating the repository; `--features dsql`, URL gate only |
| Storage `dsql_worker_deployment_repository_cas_and_pagination_match_contract` | 1 | Worker-deployment compare-and-set and pagination follow the repository contract; `--features dsql`, URL gate only |
| Storage `dsql_worker_deployment_bytes_are_those_of_0_9_1_and_a_suffix` | 1 | A stored worker deployment without a suffix is byte for byte what 0.9.1 writes, and one with a suffix starts with those bytes; `--features dsql`, URL gate only |
| Storage `dsql_projection_accumulator_*` | 8 | Projection-accumulator contracts: commit images, legacy seeds, the seed from the newer of image and applied value, failure isolation, growth accounting, reset boundaries, mixed writers and pruning, and snapshot races; `dsql-integration`, ignored by default |
| Storage `dsql_a_waiting_image_is_found_in_another_partition_only_when_asked` | 1 | The visibility pass's read of a run's waiting image: the run's own partition alone, or every partition when the caller asks; in the accumulator's module; `dsql-integration`, ignored by default |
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
| Storage `workflow_dispatch_live_fenced_repair_*` | 2 | Property 9: 100 generated repair interleavings plus twelve fixed insertion/deletion controls; takeover and release in both commit orders, a takeover's second attempt with and without a renewal before it, renewal, successor writes and terminal fence loss; `dsql-integration`, URL gate only |
| Runtime `workflow_dispatch_live_fenced_repair_final_gate` | 1 | Property 9: 100 generated empty-home final-gate interleavings with real lease changes and matching local cancellation, expiry or replacement; `dsql-integration`, URL gate only |
| Runtime `child_release_live_` | 2 | Property 20: a deleted parent's owed release reaches a real poll, and a release intent reaching a child that a cancel request already opened retires without a second workflow task; real time; ignored by default; runtime `dsql-integration`; run after storage schema bootstrap |
| Runtime `child_fan_out_live_starts_every_child` | 1 | A measurement: one parent whose single workflow task starts 100 children, with all 32 default DSQL homes acquired and 256 outbound streams. It reports the time to a ready runtime, the time until every child exists and the parent has recorded every start, the outbound driver's attempt outcomes, the parent's commits, the lane's OCC retries and commit latency, and each operation class's waits for a connection. It fails if the children haven't all started within 15 minutes, or if two looks in a row, a tenth of a second apart, find an operation waiting beside a free connection. It releases all 32 homes and deletes and purges every run it made across them. Real time; ignored by default; runtime `dsql-integration`; run it on its own freshly migrated disposable database, as above |
| Runtime `workflow_dispatch_live_acquisition_rejects_superseded_tracker_installs` | 1 | Real lease acquisition, interrupted recovery and rejected old-generation installs in all recovery trackers; runtime `dsql-integration`, URL gate only; run after storage schema bootstrap |
| Storage `workflow_dispatch_live_query_plans` | 1 | Before/after queue Live/Exact and actual home page SQL, including full traversal of deep equal-time pages, with 16,384 seeded rows; set `TOKEIRA_WORKFLOW_DISPATCH_PLAN_OUTPUT` to save plans, selectivity, returned-row/page-statement counts and traversal durations; `dsql-integration`, URL gate only |
| Storage `dsql_bulk_` (`bulk_write_tests`) | 13 | The paged bulk writes: spills of more than 3,000 rows or 10 MiB, the deletion of a run owning more than 3,000 rows, resets whose copied history is over 1 MiB or 10 MiB or whose successor holds 3,500 timers, a reset of a closed workflow, a start between a reset's commit and its materialization, a purge resumed by two purges at once, an abandoned materialization refusing its open transaction, a 120-batch deletion across numeric key widths, exact deletions for short and full history pages, and a refused page stopping its attempt even when its hold clears before return; `dsql-integration`, URL gate only |
| Storage `leases::upgrade::live` | 18 | Migration recording, ownership claims, concurrent placement, consistent snapshots, newer and nullable reports, heartbeat age and stream cleanup. Requires `dsql-integration` and the test URL. Ignored by default. |
| Storage `dsql::shared_forms::tests::live` | 2 | What a starting process reads about the end of an upgrade: `dsql_start_reads_each_state_of_an_upgrade` goes through every state of the table in a private schema that it creates and drops, on sessions opened before the table exists; `dsql_start_finds_the_end_in_a_store_this_release_created` applies the migrations and expects them to have recorded the end, which shows something only on a new, empty cluster. Requires `dsql-integration` and the test URL. Ignored by default. |
| Storage marked leases (`lease_fence_tests`) | 5 | Mixed lease statements and concurrent pairs from both releases, a controller listing through schema preparation, and old-epoch writes across a marked take. Requires `dsql-integration` and the test URL. |
| Storage `dsql_lease_fence_` (`lease_fence_tests`) | 12 | The bundle lease fence through Tokeira's repository: stale transition commits and a deletion held after their fence reads while another node takes the home over, each aborted and refused on its retry; a materialization stopped between its transactions and a recovery switch, both refused after a takeover; 100 generated lease histories in which only a change of ownership writes the epoch; a lost fence under each loss and write, changing nothing; the owner's renewals and refreshes beside its writes in flight; a write that commits first and aborts a takeover's first attempt, whose second takes the lapsed lease or is refused after a renewal; and 100 generated interleavings of fenced writes with renewals, refreshes, takeovers and releases; `dsql-integration`, URL gate only |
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
| Runtime `workflow_dispatch_live_lost_publication_offered_by_next_pass`, `activity_dispatch_live_lost_publication_offered_by_next_pass` and `activity_dispatch_live_backlog_counts_rows_without_pollers` | 3 | A workflow task and an activity task whose post-commit publication fails reach a parked poll by the next discovery pass, within two discovery periods, without a restart; with no poller, DescribeTaskQueue counts due activity rows in their priority bands and leaves out a row due later; runtime `dsql-integration`, ignored, URL required. They use 4096 homes on a bootstrapped database. |

Run the suites and their test cases serially against the selected database. The shard
fixtures reuse a deterministic shard ID across nextest's separate test processes:

```bash
cargo nextest run -p tokeira-storage --features dsql-integration --locked --profile dsql-live --test dsql_shard_leasing --test-threads 1
cargo nextest run -p tokeira-storage --features dsql-integration --locked --profile dsql-live --test dsql_on_conflict_counts --test-threads 1
cargo nextest run -p tokeira-storage --features dsql-integration --locked --profile dsql-live --test dsql_embedded_ownership --test-threads 1
cargo nextest run -p tokeira-storage --features dsql-integration --locked --profile dsql-live --test dsql_lease_fence --test-threads 1
cargo nextest run -p tokeira-projection --features dsql-integration --locked --profile dsql-live --test dsql_projection_persistence --test-threads 1 --run-ignored all
cargo nextest run -p tokeira-projection --features dsql-integration --locked --profile dsql-live --test-threads 1 -E 'test(/^dsql_store::tests::dsql_/)'
cargo nextest run -p tokeira-projection --features dsql-integration --locked --profile dsql-live --test-threads 1 -E 'test(/^dsql_store::passes_tests::/)'
cargo nextest run -p tokeira-projection --features dsql-integration --locked --profile dsql-live --test-threads 1 -E 'test(/^dsql_store::bounded_apply_tests::/)'
cargo nextest run -p tokeira-projection --features dsql-integration --locked --profile dsql-live --test-threads 1 -E 'test(/^dsql_store::rebuild_tests::/)'
cargo nextest run -p tokeira-storage --features dsql-integration --locked --profile dsql-live --lib --run-ignored only -E 'test(a_pending_images_live_read_seeks_the_primary_key)'
cargo nextest run -p tokeira-projection --features dsql-integration --locked --profile dsql-live --test-threads 1 -E 'test(/^dsql_store::large_value_tests::/)'
cargo nextest run -p tokeira-engine --features dsql-integration --locked --profile dsql-live --test large_value_visibility --test-threads 1 -E 'test(/^live::/)'
cargo nextest run -p tokeira-engine --features dsql-integration --locked --profile dsql-live --test live_embedded_attr_copy --test-threads 1
cargo nextest run -p tokeira-engine --features dsql-integration --locked --profile dsql-live --lib --test-threads 1 -E 'test(/^client_class_tests::live::/)'
cargo nextest run -p tokeira-storage --features dsql-integration --locked --profile dsql-live --test-threads 1 -E 'test(/^dsql::projection_log::tests::live::/)'
cargo nextest run -p tokeira-storage --features dsql --locked --profile dsql-live --test-threads 1 -E 'test(=dsql::chasm_node::tests::dsql_archetype_scoped_business_ids) | test(=dsql::chasm_node::tests::dsql_chasm_node_store_round_trips_and_fences) | test(=dsql::chasm_node::tests::dsql_concurrent_starts_fence_pointer_and_roll_back_losing_nodes) | test(=dsql::chasm_node::tests::dsql_a_chasm_execution_commits_only_with_its_pointer)'
cargo nextest run -p tokeira-storage --features dsql --locked --profile dsql-live --test-threads 1 -E 'test(=dsql::task_queue_config::tests::dsql_task_queue_policy_survives_repository_recreation) | test(/^dsql::worker_deployment_repository::tests::dsql_/)'
cargo nextest run -p tokeira-storage --features dsql-integration --locked --profile dsql-live --test-threads 1 --run-ignored only -E 'test(/^dsql::run_repository::projection_accumulator_tests::/)'
```

The accumulator tests run for about 45 minutes in all. The longest two take about 14
minutes each, inside the profile's forty-minute limit.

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

The runtime acquisition check reuses the migrated database from the storage
suites above. It adds no dependency and its opt-in feature enables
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

The same command runs the marked lease cases. On home 241 they compare
each step of 100 generated histories with the row model, then exercise all
25 pairs of statements from 0.9.1 and the current release against each
initial row in both commit orders. Both transactions evaluate their
predicates before either commits. If both write, the second commit must
fail with SQLSTATE `40001`. A transaction that matched no row makes no
change. The final row must match the model. The pairs include a standalone
release under the name read from a 0.9.1 lease against that holder's
refresh and renewal, in both commit orders.

A shared contract moves an unmarked lease between writes in 100 generated
cases. Another case pauses the old writer after its fence read and commits
the marked take first. The listing case needs permission to create and
drop a private schema. It checks the autoscaler before preparation and
uses one repository to list the lease with neither column, then one,
then both. It refuses a take and a release that would mark the row
before the schema reaches the target. The embedded ownership test
also needs permission to create and drop a private schema so that the
two production claim names are isolated from other writers.
Each upgrade test creates and drops a private schema. It installs the
V136 migration records and the lease and metadata tables used by preparation.

- A reader follows online preparation. A marked take fails until the node
  records the migrations. Repeating the recording leaves the leases alone.
- Two repositories record concurrently. Both succeed, each migration has
  one row, both claims are marked and a third repository sees the recording
  before any shard moves.
- Recording on the same repository between the lease and report reads
  leaves the open snapshot unchanged. The next snapshot sees the recording.
- The first finish sets the time and a second keeps it. An open row can
  finish, two concurrent callers record it once and a later release's
  open row stays open.
- A held claim blocks recording and the next snapshot still shows the
  migrations as unrecorded.
- Both the snapshot and the placement check still show a held claim after the upgrade finishes.
- Both the view and the lease listing remain readable beside newer claims,
  leases and reports.
- Reports with null fields leave the view readable. A sighting without
  a contact time falls outside the read window.
- The sweep removes day-old stream records and preserves newer ones even
  after their nodes leave the view.
- The shared contract checks reservations, stream ordering, contact gaps,
  bounded failure messages and cleanup by the serving owner.
- Two simultaneous reports for one node commit in both orders. The second
  commit must return `40001`. Its retry leaves the higher stream in place.
- A failed take races a service report in both orders, with and without an
  existing failure. A repeat clears an insert the first delete could not see.
- A take commits between the lease and sighting reads. Both observations
  must still show the state before the take.
- A delayed control permit and a retry both count toward heartbeat age.
- A seven-second heartbeat age and a 31-second gap check database interval
  arithmetic, monotonic contact time and the start of continuous contact.

```bash
cargo nextest run -p tokeira-storage --features dsql-integration --locked --profile dsql-live --run-ignored ignored-only --test-threads 1 -E 'test(leases::upgrade::live)'
```

The workflow repair fence suites run alongside the lease-taking suites. Storage owns home 241 of 256, cleans its recovery candidates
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
a preceding storage test, as the acquisition check does. Both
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

## Connection limits of the database

The ignored tests in `dsql_connection_limits_live` measure Aurora DSQL and not Tokeira:
how many connections a cluster takes and how fast, and what each costs. Most of them use
up a cluster's whole limit, so each needs a throwaway cluster, and none belongs to a
release's checks. The reason beside `#[ignore]` says what each one uses.

## Additional isolated database checks

Use a migrated, disposable database for each command and set
`TOKEIRA_DSQL_TEST_DATABASE_URL`. The hot run probe needs the storage contract
fixture. The two external delivery tests use eight shards and sixteen partitions.
They exercise `external_live_local_retries_after_current_run_moves` and
`external_live_peer_retries_after_current_run_moves` separately. Keep other traffic
off the database when measuring division queries.

```bash
cargo nextest run -p tokeira-storage --features dsql-integration --locked --profile dsql-live --run-ignored only -E 'test(hot_run_live_point_reads_seek_the_primary_key)'
cargo nextest run -p tokeira-storage --features dsql-integration --locked --profile dsql-live --run-ignored only -E 'test(dsql_transaction_start_cancellation_and_preservation)'
cargo nextest run -p tokeira-projection --features dsql-integration --locked --profile dsql-live --run-ignored only -E 'test(dsql_cancelled_visibility_start_preserves_next_write)'
cargo nextest run -p tokeira-projection --features dsql-integration --locked --profile dsql-live --run-ignored only -E 'test(measure_workflow_division_queries)'
cargo nextest run -p tokeira-runtime --features dsql-integration --locked --profile dsql-live --test-threads 1 --run-ignored only -E 'test(/external_live_(local|peer)_retries_after_current_run_moves/)'
```

## Schema-bootstrap recovery

The ignored `dsql_schema_bootstrap` test requires both
`TOKEIRA_DSQL_SCHEMA_BOOTSTRAP_TEST_DATABASE_URL` and
`TOKEIRA_DSQL_SCHEMA_BOOTSTRAP_TEST_ACK=MUTATE_DISPOSABLE_EMPTY_DATABASE`. It has no
`DATABASE_URL` fallback. It refuses a database whose current schema already contains
relations, then seeds the interrupted bootstrap state and migrates through the embedded
target. The finished store must pass the checks of
[a new store](#a-new-store-has-nothing-to-convert).
The test never resets or cleans the database; use a new disposable empty database for
each run, including after an interruption.

```bash
cargo nextest run -p tokeira-storage --features dsql-integration --locked --profile dsql-live \
  --test dsql_schema_bootstrap --run-ignored only \
  -E 'test(=token_zero_empty_ledger_state_converges_through_the_embedded_target)'
```

The same test binary holds the ignored V068 upgrade test
`v68_upgrade_installs_chasm_tables_and_reaches_the_target`. It needs a separate
database already at V068 and its own acknowledgement. The filter above leaves it out;
the [V068 upgrade regression](managed-embedded-dsql-live-aws.md#v068-upgrade-regression)
section of the managed runbook describes how to run it.

## Plain migration runner paths

The ignored `dsql_migration_runner` test requires
`TOKEIRA_DSQL_MIGRATION_RUNNER_TEST_DATABASE_URL` and
`TOKEIRA_DSQL_MIGRATION_RUNNER_TEST_ACK=MIGRATE_DISPOSABLE_EMPTY_DATABASE`, and refuses a
database whose current schema already contains relations. It migrates the full embedded
corpus through `MigrationRunner::apply_connection`, which `tkr schema setup` uses, then
checks that `MigrationRunner::apply` finds nothing to apply. The store routes by 4096
shards, as the storage contract suite does. Set
`TOKEIRA_DSQL_MIGRATION_RUNNER_TEST_FIRST=pool` to run the two paths the other way round.
Use a new empty database for each run.

```bash
cargo nextest run -p tokeira-storage --features dsql-integration --locked --profile dsql-live \
  --test dsql_migration_runner --run-ignored only
```

## A new store has nothing to convert

The ignored test of `dsql_creation`, `a_new_store_has_nothing_to_convert`, requires
`TOKEIRA_DSQL_CREATION_TEST_DATABASE_URL` and
`TOKEIRA_DSQL_CREATION_TEST_ACK=MIGRATE_DISPOSABLE_EMPTY_DATABASE`, and refuses a
database whose current schema already contains relations. It creates a store for eight
shards, then checks that every conversion is recorded as finished, that two starts
serve without writing a marker, and that a start with another shard count is refused.
It repeats the last migration through each creation path with missing markers
and with unfinished markers for another shard count. Creation must complete
the markers for eight shards, even when the autoscaler has already taken its
leader lease. Finally, with a shard lease present, creation must prepare the
last migration and leave the recorded version and the markers unchanged.

Use a new empty database for each run. The first migration takes most of the time.

```bash
cargo nextest run -p tokeira-storage --features dsql-integration --locked --profile dsql-live \
  --test dsql_creation --run-ignored only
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
corpus before the rebuilt indexes add their own builds.

```bash
cargo nextest run -p tokeira-storage --features dsql-integration --locked --profile dsql-live \
  --test dsql_activity_state_drop --run-ignored only
```

## Prepare a served store

Use a fresh disposable database. Set `TOKEIRA_DSQL_PREPARE_TEST_DATABASE_URL`
and `TOKEIRA_DSQL_PREPARE_TEST_ACK=MIGRATE_DISPOSABLE_EMPTY_DATABASE`.
`two_preparers_then_two_recorders` refuses a database that already has tables. It
installs the V136 prefix, inserts a shard lease, then races two preparers and two
recorders. It checks the catalog, both sets of migration records and the absence of a
finished upgrade. Repeating either operation must add nothing. The one test takes
about fifteen minutes, nearly all of it for the schema.

```bash
cargo test -p tokeira-storage --features dsql-integration --locked \
  --test dsql_prepare -- --ignored --nocapture
```

Use a separate empty disposable database with the same acknowledgement
for the claim races. The test installs only the tables used by recording
and the V136 and prepared migration identities. It rewinds these rows
between cases. No other process should use this database.

```bash
cargo nextest run -p tokeira-storage --features dsql-integration --locked --profile dsql-live \
  --lib --run-ignored only -E 'test(dsql_recording_races_claim_writers_in_both_orders)'
```

The test records with a live owner, renews and releases it, then takes
the newly inserted embedded claim. It also holds two transactions open
at once. A missing, free or long-expired claim pits the 0.9.1 insert or
take against recording. On a live claim recording refuses and rolls back
beside a renewal or release. The same test races two recorders and a
recorder beside an embedded take. Each case runs in both orders. When
both transactions write, the second commit must fail with `40001`.

Repeat the command on another empty database with
`test(dsql_different_kinds_of_take_conflict_in_both_commit_orders)`.
It races a new listener against a new embedded owner. Only the later
snapshot sees both claims. In either commit order the loser must get
`40001`, then see the winner holding the claim on retry.

On another empty database use `test(dsql_handover_requests_follow_the_holder)`.
It checks the age of a request at renewal, release and retake under the same
owner, a request addressed to a previous owner, and the 0.9.1 statements on
a row with all three handover columns set. Ten requests race ten renewals
on a marked claim. Every renewal must succeed.

## Start three nodes together on a new store

Use a fresh disposable DSQL cluster with an empty database and its own DynamoDB
rate limiter table. Set the three `TOKEIRA_DSQL_DISTRIBUTED_*` variables described
below. The controller expects the table name to end in `-dsql-rate-limiter`.
Build the controller and daemon from the same checkout and Cargo profile as the test.

```bash
cargo build --locked -p tokeirad -p tokeira-controller-bin
cargo test -p tokeira-engine --features dsql-integration --locked \
  --test live_schema_beside_previous_release -- --ignored --nocapture --exact \
  three_current_nodes_start_together_and_serve_on_a_new_store
```

The test installs the current schema and starts all three nodes before waiting for
any to listen. Every shard must get an owner, and each node must report the expected
server version. Each node that owns shards must serve a workflow through its own
endpoint. The last node to register may own none, because no shard moves between
nodes of one release for balance. Delete the disposable cluster and table after
collecting the results.

On another fresh cluster and table, run
`queries_reach_the_worker_of_an_idle_workflow_at_another_node` in the same way. It
queries workflows whose queue is at home at another node than the workflow, and
answers through a third node. A query that finds the worker's cache gone must reach
the ordinary queue once the cache's time has passed. The next one goes there at once.

## Prepare beside Tokeira 0.9.1

Use another fresh disposable DSQL cluster with an empty database and its own
DynamoDB rate limiter table. Set the three `TOKEIRA_DSQL_DISTRIBUTED_*` variables
described below. The table name must end in `-dsql-rate-limiter` because the
0.9.1 controller derives it from the cluster name. Set `TOKEIRA_PREVIOUS_TOKEIRAD`
and `TOKEIRA_PREVIOUS_CONTROLLER` to the corresponding 0.9.1 binaries.

Run these tests with `cargo test`. Installing the 0.9.1 schema on a new cluster takes
about a quarter of an hour, and the `dsql-live` profile of nextest ends a test after
forty minutes.

```bash
cargo test -p tokeira-engine --features dsql-integration --locked \
  --test live_schema_beside_previous_release -- --ignored --nocapture --exact \
  previous_nodes_serve_during_preparation_and_restart_afterward
```

The test installs V136 and starts a controller and three nodes on loopback with
32 shards. If a node owns nothing then, it releases some shards once, so that each
node owns some. It runs workflows through every node for at least 30 seconds, until
the nodes have had time to follow that move. From then on a call may take 10 seconds.

Then every node gets five starts a second for shards that it owns, beside the
workflows, and the test prepares the migrations. Don't expect an answer to these
starts until the preparation is over. A change of the schema makes the open
transactions conflict, 0.9.1 then runs a start again from the beginning, and the
changes follow each other closely. So the test asks for this:

- the preparation takes at most 30 seconds,
- every node takes the starts that were sent while the schema changed. None waits
  longer than the preparation took plus three seconds,
- a start that is sent after the preparation takes at most three seconds,
- no start is refused. A 0.9.1 node can pass the conflict on to the client as INTERNAL,
  with DSQL's OC001 or, after its last retry, with "lane OCC retry exhausted". Both
  together may happen to five starts of each node. They may happen to any call while the
  schema changes and in the 15 seconds after it, and at no other time. From a node of this
  release neither is ever allowed,
- the preparation moves no shard, and every run started beside it is still there,
- one node, restarted afterward, serves again, and the other nodes keep their shards.
  Calls that need the restarted node may take 70 seconds. Until it listens again it may
  also break off the calls that it has open, and the workflow goes on. Any other error
  still ends the test.

If only the starts were bad, the test still tries the restart and fails at the end.

It prints how long the preparation and each statement took, the starts and the longest
waits of each node, how many INTERNAL answers of each allowed kind each node gave, to
starts and to all calls, the retried calls, the open connections and the changes of
ownership.

Run the two tests below in the same way, each with a fresh disposable cluster
and limiter table. Both use loopback and the same binaries. Allow at least twenty
minutes for each of the three tests, most of it for the schema.

- `previous_listener_waiting_at_recording_refuses_the_mark` starts
  two listeners without a controller. The second must report a held
  claim. After the first drains, a storage client takes its claim and
  records the migrations. The waiter refuses when another five-second
  retry would exceed its 80-second window. It must name the holder and
  leave all shard owners and epochs unchanged after the real hold expires.
  If the waiter takes the claim first, the test reports the race before
  recording. Repeat on a fresh store.
- `previous_fleet_reads_marked_shards_and_standalone_refuses_marked_claims`
  keeps the schema at V136, marks two leases with SQL and checks the
  controller's routes before and after restarting a node. The other
  shards must stay with their holders. After the fleet stops, the test
  marks both claims directly. A standalone listener must refuse even
  though its schema check still passes.

The tests stop the processes on exit. Delete each disposable cluster
and its test table after collecting the results.

## Take over from Tokeira 0.9.1 while others wait

This test has a process of this release replace one of 0.9.1 that runs alone, while two
more of 0.9.1 wait for the same claim. Prepare a cluster, a limiter table and the variables
as for the tests above. It also starts this release's `tokeirad`, which it looks for in
Cargo's directory of its own profile. Build it there first, with the controller beside it:

```bash
cargo build --locked -p tokeirad -p tokeira-controller-bin
cargo test -p tokeira-engine --features dsql-integration --locked \
  --test live_schema_beside_previous_release -- --ignored --nocapture --exact \
  previous_listeners_that_wait_beside_a_takeover_never_get_anything
```

It installs V136 and starts a `tokeirad` of 0.9.1 without a controller, which completes 20
workflows and gets one more that nobody works on. No worker waits. After the leases of its
shards have lapsed, this release's `tokeirad` starts with `[runtime] successor = true`, and
then the two of 0.9.1.

When the first process stops, either release may be the next to have the claim, and both
would be right. The test needs this release to have it. So it halts each of the two with
SIGSTOP right after a look at the claim, stops the first process, and lets the two go on as
soon as the successor has the claim. They then look at once, usually before the successor
has recorded its migrations.

The test asks for this:
- every shard of the successor takes a start within 70 seconds of the stop. The test prints
  how long the claim, the first shard and the last one took, and the successor's own log
  line with the parts of that time,
- the ledger then stands at this release's target, the claim is marked for this release with
  an expiry in the year 2200, and the successor holds every shard,
- the first of the two goes on waiting for at least fifteen seconds and is then stopped. The
  second refuses after its 80 seconds and names the successor. Neither ever listens for
  clients or takes the claim,
- another process of 0.9.1 that starts then refuses the schema, before it asks for the claim,
- no claim or lease changes its owner in all that time. The successor meanwhile completes
  the workflow that was left, and a new one every second.

Allow twenty minutes, most of it for the schema.

## Run Tokeira 0.9.1 nodes under this release's controller

The first step of a fleet's upgrade replaces its controllers. This test shows
that nodes of 0.9.1 go on under them. Prepare a cluster, a limiter table and the
`TOKEIRA_DSQL_DISTRIBUTED_*` variables as in the section above. Set
`TOKEIRA_PREVIOUS_TOKEIRAD` to the 0.9.1 `tokeirad` and `TOKEIRA_CONTROLLER` to
this release's `tokeira-controller`. The test doesn't read
`TOKEIRA_PREVIOUS_CONTROLLER`.

```bash
cargo build --locked -p tokeira-controller-bin
export TOKEIRA_CONTROLLER="$PWD/target/debug/tokeira-controller"
cargo test -p tokeira-engine --features dsql-integration --locked \
  --test live_schema_beside_previous_release -- --ignored --nocapture --exact \
  previous_nodes_follow_this_releases_controller
```

It installs V136 and starts the controller and three nodes on loopback with 32
shards, on a schema that nobody prepares. The nodes must take every shard, and
the controller must route to each owner. The test then kills a node that owns
shards, and the other two must own them within a minute. Last it stops the
controller, starts it again and waits up to 70 seconds until it hears both nodes
again. No shard may move meanwhile. It prints how long the takeover and the
return of the nodes took. Allow at least twenty minutes, most of it for the
schema.

## Rehearse an upgrade

The suites above ask one question each. A rehearsal runs a whole upgrade under traffic:
programs of both releases on one store, a store that is full of work, and a measure of
what a client notices. `upgrade_rehearsal` holds the tools for it. Its ignored tests are
the *stages* of a run, and a script starts them one after another or side by side:

| Stage | What it does |
|---|---|
| `schema` | Writes the previous release's schema into an empty database, and records how far the database's clock is from this machine's. It takes about fifteen minutes. If it breaks off, take a new database: it can't go on with a half-written schema. |
| `serve` | Starts programs of any release and runs them until it is stopped. Meanwhile it starts, stops and kills programs when a script orders it. It fails if one ends that nobody ended. |
| `fill` | Makes runs of every kind, open and closed. A fill that broke off is run again: what exists is left alone. |
| `hold` | Leaves a workflow task running, with a signal in the buffer behind it, on half of the rich open runs. The server ends such a task after two minutes, so this comes right before an upgrade. |
| `load` | Starts runs at a steady rate, each with an activity and a signal, and counts every call. A call whose longest attempt took half a second, or that a server refused, also gets a line of its own. |
| `probe` | Signals one run on each shard four times a second and records each silence over 400 ms, the one before the first signal included. It also records each answer that a client would have taken as final. |
| `between` | Starts units at a steady rate. In each one a run starts eight children, and signals and cancels eight other runs. At the end it reads all histories. Each piece must stand once on both sides, and it fails if one doesn't. |
| `nexus` | One of three parts. `begin` starts eight Nexus operations that nobody takes. `make` creates their endpoints on nodes that aren't ready yet. `end` creates one more endpoint, and fails if an operation doesn't complete. |
| `watch` | Looks once a second at what each program says about its readiness, its connections and how far the upgrade is, and at the store's shard leases, claims, prepared migrations, upgrade record and last word of each node. It records what changed, and when it couldn't look. |
| `balance` | Runs nginx in front of the nodes that say they are ready, and spreads single calls over them. |
| `remember` | Saves histories, descriptions, counts and lists before an upgrade, through the release that is running. |
| `finish` | Looks at the damaged run (see below), tells every run that waits to end, answers the activities that are running, and waits until the runs of the fill are over. |
| `compare` | Asks the same questions again after an upgrade and lists every difference, together with everything it couldn't read. It fails if there is one. |
| `summary` | Makes tables from the recording. The first one says what went wrong and what nobody saw: read it before the others. It also copies what the programs logged about the upgrade. |

Run the stages with `cargo test`, not with nextest, whose `dsql-live` profile ends a
test after forty minutes:

```bash
cargo test -p tokeira-engine --features dsql-integration --locked \
  --test upgrade_rehearsal -- --ignored --exact fill
```

All stages of a run share the folder in `TOKEIRA_REHEARSAL_DIR`:

| File | Content |
|---|---|
| `recording.jsonl` | One line for each event, with its time and stage: programs started and ended, calls that failed, counts, silences. |
| `logs/` | One log for each program. |
| `nodes.txt` | The addresses of the nodes that `serve` started. The other stages follow it, so nodes can join and leave under their traffic. |
| `ids.tsv` | Every ID that the fill made, with its kind, namespace and shard. |
| `answers.tsv` | Every numbered signal that a server said it had taken. |
| `programs.tsv` | Every program that runs, with its name and its two addresses. |
| `balancer.txt` | The balancer's address. |
| `remembered.bin` | What `remember` saved. |
| `differences.txt` | What `compare` found, one difference a line. |
| `summary.md` | The tables. |
| `orders.txt` | What a script tells `serve` to do, one order a line. The script makes the file and only adds to it. |
| `orders-done.tsv` | What came of each order: the number of its line in `orders.txt`, `done` or `failed`, and a text. |
| `serving` | The process ID of `serve`, for as long as its programs run. |
| `serve.lock` | Held by the one `serve` that may use the folder. |
| `peer.json` | The credential that the nodes share. Don't pass the folder on with this file in it. |

The variables:

| Variable | Stage | Meaning |
|---|---|---|
| `TOKEIRA_REHEARSAL_DIR` | all | The folder of the run. |
| `TOKEIRA_DSQL_DISTRIBUTED_ENDPOINT`, `_REGION`, `_RATE_LIMITER_TABLE` | `schema`, `serve`, `fill`, `hold`, `watch`, `finish`, `compare` | The database and its table for connections, named `<cluster_name>-dsql-rate-limiter`. |
| `TOKEIRA_REHEARSAL_STORE=memory` | all but `schema` | No database: one process running alone keeps its state in memory, in a single shard. It serves to try the kit. |
| `TOKEIRA_REHEARSAL_SHARDS` | all | The number of shards; 32, and 1 for a store in memory. |
| `TOKEIRA_REHEARSAL_PROGRAMS` | `serve` | The programs, in the order in which they start; see below. |
| `TOKEIRA_PREVIOUS_TOKEIRAD`, `TOKEIRA_PREVIOUS_CONTROLLER`, `TOKEIRA_CURRENT_TOKEIRAD`, `TOKEIRA_CURRENT_CONTROLLER`, `TOKEIRA_LATER_TOKEIRAD`, `TOKEIRA_LATER_CONTROLLER` | `serve` | The programs' files. Only those that are started are needed. |
| `TOKEIRA_REHEARSAL_START_SECONDS` | `serve` | How long a program may take until it listens; 1200. |
| `TOKEIRA_REHEARSAL_START_ADMISSION` | `serve` | `emergency.start_admission` for releases after 0.9.1. Without it they keep their default, and may refuse starts; the load counts those refusals apart. |
| `TOKEIRA_REHEARSAL_ADDRESSES` | all that send calls | Addresses to use instead of `nodes.txt`, with commas between them. For traffic by way of the balancer it is the content of `balancer.txt`. |
| `TOKEIRA_REHEARSAL_PATIENCE` | all that send calls | How many seconds a call is tried before it counts as failed; 70. |
| `TOKEIRA_REHEARSAL_POLLERS` | `fill`, `hold`, `load`, `between`, `nexus`, `finish` | Workflow-task pollers in each namespace; 16. |
| `TOKEIRA_REHEARSAL_RUNS` | `fill`, `hold` | How many runs: a total, or `closed:N,waiting:N,rich-closed:N,rich-open:N`. `hold` needs the value that the fill had. |
| `TOKEIRA_REHEARSAL_AT_ONCE` | `fill`, `hold` | How many runs are worked on side by side; 64. |
| `TOKEIRA_REHEARSAL_DUE_SECONDS` | `fill` | When the timers and retries of the rich open runs come due; 3600. |
| `TOKEIRA_REHEARSAL_RATE` | `load`, `between` | Runs a second; 10. For `between`, units a second; 2. A unit is 17 runs. |
| `TOKEIRA_REHEARSAL_SECONDS` | `load`, `probe`, `between` | How long the stage runs; 60. A probe takes 1800 at most, because a run takes no more than 10,000 signals. |
| `TOKEIRA_REHEARSAL_NEXUS` | `nexus` | The part: `begin`, `make` or `end`. |
| `TOKEIRA_REHEARSAL_NEXUS_BLOCKED` | `nexus` | `true` for one more operation, whose endpoint is missing until `end`. Give it to `begin` and to `end`. Only a release that waits for a missing endpoint can pass it. |
| `TOKEIRA_NGINX` | `balance` | The nginx program. |
| `TOKEIRA_REHEARSAL_REMEMBER` | `remember` | How many workflows at most, spread over all kinds; 2000. |
| `TOKEIRA_REHEARSAL_FINISH_SECONDS` | `finish`, `nexus` | How long the runs may take to end; 600. It has to reach beyond the time at which the timers of the rich open runs come due. An operation that waited long is tried again only after some minutes. |

A program is `<role>:<release>`. The role is `controller`, `node`, `alone` or
`successor`; the release is `previous`, `current` or `later`. `@1` after it gives a node
the second controller, and `+` starts the program again whenever it ends:

```bash
export TOKEIRA_REHEARSAL_PROGRAMS="controller:previous node:previous node:previous node:previous"
```

`@0` after a controller gives it the address of the first one, which must have ended: the
nodes have their controller's address in their configuration. The controllers count from
0 in the order in which they were started, the replaced ones included. A `successor` is a
process alone that waits for the one before it. Its release has to know the setting
`[runtime] successor`.

The order of a run is `schema`; `serve` and then `watch` in the background; `fill`,
`remember`, and `hold` right before the upgrade; `load` and `probe` side by side while
it happens; `finish`, `compare` and `summary` after both have ended.

**With programs of 0.9.1, one node must have every shard while `fill` runs:**
`controller:previous node:previous`. The fill starts a Nexus operation in each namespace,
and 0.9.1 passes no Nexus task from one node to another. An operation begins only if one node
has both the caller's shard and the home of the task queue, so with several nodes `fill` can
wait for it in vain. Then stop `serve`, free the shards with
[the statement in the guide](../operations/upgrades.md#the-shards-of-a-09x-node-that-has-stopped),
start `serve` with all nodes, and run `fill` once more. It leaves alone what exists, and makes
the schedules, the batch operation and the Nexus endpoints again, which ended with the first
node.

`serve` changes its programs while the clients call. Each step of an upgrade is a line
that a script adds to `orders.txt`:

| Order | What `serve` does |
|---|---|
| `start <program>` | Starts one more program. A controller must take connections before the order is done. A node or a successor only has to be started, and it gets traffic once its `/readyz` says 200. |
| `stop <seconds> <name>...` | Sends SIGTERM to all of these at once, and SIGKILL to each that still runs after so many seconds. |
| `kill <name>` | Sends SIGKILL. A program with `+` comes back. |

A program's name is its role, its number in the order of the starts and its release, as in
`node-1-previous`; `programs.tsv` has the names. `serve` takes one order after another. It
leaves alone the lines that were there before it started, and a line counts once it has
its end. An order that can't be carried out is answered with `failed` and ends nothing, so
the script has to look:

```bash
order() {
  local number
  echo "$*" >> "$TOKEIRA_REHEARSAL_DIR/orders.txt"
  number=$(($(wc -l < "$TOKEIRA_REHEARSAL_DIR/orders.txt")))
  until grep -s "^$number"$'\t' "$TOKEIRA_REHEARSAL_DIR/orders-done.tsv"; do sleep 1; done
}
order stop 120 controller-0-previous
order start controller:current@0
order start node:current
```

[Upgrades](../operations/upgrades.md) says which step waits for what. Two waits are long:
the upgrade ends two minutes after the last older node has gone. If the controller that the
node was connected to stops or is killed together with it, that can take up to twenty
minutes. Then the new release starts its pass over the visibility rows by itself. `finish`
and `compare` have to wait until the pass is complete, because until then a list or a count
can miss a run. This says it, with the configuration that `serve` wrote for one of the new
nodes:

```bash
tokeirad storage visibility-upgrade \
  --config "file:$TOKEIRA_REHEARSAL_DIR/node-4-current.toml" status
```

`serve` is ready when the file `serving` is there. The file never comes if a program
doesn't start, so a script that waits for it also has to look whether `serve` is still
running. Stop it with `kill -TERM "$(cat serving)"` and wait until that file has gone
before you delete the store.

When it is stopped, it first ends the nodes side by side and then the controllers, which
takes up to three and a half minutes. It refuses a folder in which another `serve` has its
programs.

A stage also stops when the
process that started it ends, and no program outlives its stage. Only a stage that is
killed with SIGKILL leaves its programs behind; the recording has their process IDs.

`balance` is for a run that is to have a real balancer. nginx tries no second node for
a call, so the client sees each refusal and its next attempt goes to the next node in
turn. The probe always goes to the nodes themselves: behind a balancer it would measure
how long the balancer takes to find a shard's owner.

`between` is for the time in which the shards move. When a run signals another one, a
server first writes the signal into the other run and then notes at the sender that it
did. If the sender's shard moves in between, its next owner only sees that the signal is
under way and sends it again, and that must not count twice. The stage loses no answer on
purpose. It keeps enough work under way that some of it is at this point when a shard
moves, and it records each piece that was applied 300 ms or more before its sender knew
of it. Compare the times and the sender's shard in those lines with the moves that `watch`
recorded. If none of them fits, the run hasn't shown a repeated delivery. The tests in
`outbound/mixed_release_tests.rs` of `tokeira-runtime` do lose answers on purpose, but
stand-ins take the place of the 0.9.1 nodes there.

`nexus` needs all three parts, in this order. `begin` runs while the nodes of 0.9.1 serve.
`make` runs with the address of a new node in `TOKEIRA_REHEARSAL_ADDRESSES`, while that
node's `/readyz` still says 503, so that the endpoints are there before the first shard
moves. `end` runs after the last node of 0.9.1 has gone. Both record which endpoints the
nodes list.

With `TOKEIRA_REHEARSAL_NEXUS_BLOCKED=true`, `end` waits until the operation without an
endpoint is shown as blocked, with the reason `endpoint not registered`. It watches it for
65 seconds, in which no attempt may be counted. Then it creates the endpoint, and records
how long the operation takes to go on. The description shows the last attempt of an old
node until the next one is due, so `end` can take ten minutes longer.

`compare` can't tell everything. It reads the histories of the workflows that were
remembered and of those that got a numbered signal, and it counts the others. A
description is compared for closed runs only, because an open one changes. It doesn't
read the schedules and the batch operation: 0.9.1 keeps both in one node's memory, so
they don't outlive that node.

With a database, the fill damages one run: it deletes the row that finds the run by the
value of a Text search attribute. The new release has to write that row again, or to name
the run as unresolved. `finish` looks for the row with SQL before it ends any run, because
the end of a run writes all of its rows anew and would hide a loss. A list can't show this:
0.9.1 answers it from another table. If the run changed before `finish` looked, nothing is
proven, and `compare` says so.

The traffic behaves as a client behind a load balancer does. A node refuses a call for a
shard that another node owns, so each attempt of a call goes to the next node, and the
recording has the number of attempts. A silence under 400 ms isn't recorded, but the
first commit after a pause and a distant database can take longer than that without any
refusal. The recording therefore has, for each silence, both its length and the time
from the first refusal; a silence with no refusal is a slow commit.

Each stage searches the logs for AWS key IDs and signed addresses when it ends, and
fails if it finds one.

The tests that aren't ignored are the kit's own. They need no database:

```bash
cargo nextest run -p tokeira-engine --features dsql-integration --locked \
  -E 'binary(upgrade_rehearsal)'
```

### Start new nodes beside a serving 0.9.1 fleet

`a_current_node_prepares_beside_a_previous_fleet` is a whole test and not a stage. It
takes the first step of an upgrade as an operator does. One controller and three nodes of
0.9.1 serve 32 shards, a client starts three runs a second, and nodes of this release
start beside them. The first one prepares the schema. When half of the migrations are
done, a node of 0.9.1 is killed and starts again. Two more new nodes follow, and all three
wait for two minutes. Then the test takes them away and restarts the whole older fleet,
one node after another.

It fails unless, all that time:

- the recorded schema stays 0.9.1's, and no lease and no claim gets a data version;
- the older nodes that weren't restarted keep their shards with the same epochs;
- no new node says that it is ready or that a shard has moved, none registers with the older
  controller, and none owns a shard;
- every call succeeds within 70 seconds, and every run completes with its signal once. An
  INTERNAL answer with OC001 or with "lane OCC retry exhausted" is allowed, both together
  five times for each older node, and only while the schema changes and for 15 seconds
  after it. The summary says how many of each kind each node gave.

It uses the kit's parts, so it leaves the same recording and summary. The folder has to be
new, and so has the cluster:

```bash
export TOKEIRA_REHEARSAL_DIR=...              # a new folder
export TOKEIRA_DSQL_DISTRIBUTED_ENDPOINT=... TOKEIRA_DSQL_DISTRIBUTED_REGION=...
export TOKEIRA_DSQL_DISTRIBUTED_RATE_LIMITER_TABLE=...   # <cluster_name>-dsql-rate-limiter
export TOKEIRA_PREVIOUS_TOKEIRAD=... TOKEIRA_PREVIOUS_CONTROLLER=...
export TOKEIRA_CURRENT_TOKEIRAD=...
cargo test -p tokeira-engine --features dsql-integration --locked \
  --test upgrade_rehearsal -- --ignored --exact \
  a_current_node_prepares_beside_a_previous_fleet
```

It takes about 40 minutes, a quarter of an hour of it for 0.9.1's schema. The recording's
event `connections_together` compares the connections that all six nodes hold with the sum
in the limiter's table. 0.9.1 doesn't write its number there, so that sum is too small
while both releases run.

## Distributed startup schema check

The five ignored `distributed_schema_live_tests` in `tokeira-engine` start a
listener-backed distributed node, as `tokeirad` with `infrastructure.storage = "dsql"`
starts, against an existing cluster and the DynamoDB rate limiter table its nodes share.
Set `TOKEIRA_DSQL_DISTRIBUTED_ENDPOINT`, `TOKEIRA_DSQL_DISTRIBUTED_REGION` and
`TOKEIRA_DSQL_DISTRIBUTED_RATE_LIMITER_TABLE`; each test fails when one is unset. Run these
tests serially (`--test-threads 1`). The table needs only a string partition key named
`pk`. The standard AWS credential chain must supply an identity authorized for the
connector's `admin` connection and for the table.

```bash
cargo nextest run -p tokeira-engine --features dsql-integration --lib --locked --profile dsql-live \
  --test-threads 1 --run-ignored only -E 'test(/distributed_schema_live_tests::/)'
```

Each test first removes the claims and frees the shard leases that another has left. Then
it applies the embedded migrations and forgets any ledger version past what the release
reads. So the tests run in any order and again on the same cluster, also after one that
failed half way. The first run on a new cluster applies the whole corpus, so start with one
of them under plain `cargo test` there.
- One test removes the shard leases to simulate an empty store and forgets the target's
  applied and prepared rows. Another records a version past the maximum
  readable one. Each start must be refused, and must leave as it found them the ledger,
  the compatibility record, the shard leases and both listener addresses. Each test then restores the ledger.
- The third starts a node on the target schema and calls `GetSystemInfo`.
- The fourth, `live_visibility_pass_starts_after_the_finish`, starts a workflow with a
  Text attribute. Then it leaves the store as 0.9.1 would: without the run's ordered words,
  without the marker of the visibility pass, and with the upgrade unfinished. The last
  shard's lease can't be taken at first, so a new node can't finish the upgrade. For four
  seconds the node must serve, write neither the words nor the marker, and match one word
  at a time. Once it can take that lease, it must record the finish by itself, and its pass
  must write both, all within a minute. Within 5 seconds of that, the node must find the
  run by two words in order. The workflow and its attribute stay in the `default` namespace.
- The fifth interrupts each conversion in turn on a served store. The node must
  refuse before taking a claim and leave the schema, leases and markers unchanged.

## Single-node claim

The thirteen ignored `single_node_claim_live_tests` in `tokeira-engine` start listener-backed
distributed nodes without a controller on one cluster, with the environment and the
table of the distributed schema check's tests. Run them after those tests, so that a new
cluster's first migration doesn't count against their time limit.

```bash
cargo nextest run -p tokeira-engine --features dsql-integration --lib --locked --profile dsql-live \
  --test-threads 1 --run-ignored only -E 'test(/single_node_claim_live_tests::/)'
```

Each test begins as those do. A node that starts after another has stopped in order must
get each shard at its first try, also when that one ran for less than the 30 seconds of a
shard's lease.

`one_node_without_a_controller_serves_a_cluster`:
- starts node A, then node B beside it. B tries for 80 s and refuses, naming A's claim. It
  leaves both its listener addresses free, and the ledger, the shard leases and A's claim as
  they were;
- stops A cleanly, which releases the claim, and starts B at once;
- starts A again and crashes it without a release. B serves only once A's hold has
  expired and 5 minutes more have passed on the database's clock;
- gives the claim to another owner with SQL. B's next renewal is fenced, B's server
  drains, and B returns an error.

The refusal and the crash step make this the longest test, with about eight minutes.

`a_server_hands_over_to_a_later_release` checks that the successor holds the claim
and the old listener stops serving while its process remains alive.
`a_dead_successor_is_replaced_by_the_old_process` stops the successor during drain
and waits until each shard answers at the original process again.

`an_old_process_started_again_leaves_its_successor_alone` ends the old process after such a
handover and starts it again with the same settings, as a supervisor does. It must give up
after 80 seconds and name the successor. Another one of the old release that starts with
`[runtime] successor = true` must go on waiting, and must not ask for the claim. Neither may
serve. The successor takes four starts a second meanwhile, and must keep its claim and every
shard. The test takes about two minutes.

`a_stop_with_waiting_workers_takes_seconds` stops a node while ten workers poll an empty
queue. The claim must be free within 2 seconds, every poll must be answered without a
task, and the next node must start at once.

Three stop a node that is still starting:
- `a_start_stopped_while_it_prepares_the_schema_frees_it` puts the schema back to the one
  that 0.9.1 serves on, and stops a node as soon as that holds the `schema-prepare` lease.
  The node must free the lease before it has prepared everything. The next node must do the
  rest and serve at once, and the test brings the schema back to the target.
- `a_stopped_start_gives_the_claim_back` stops node B while it waits for A's claim, then
  stops A. The next node must start at once.
- `a_start_stopped_after_its_claim_releases_it` puts the schema back to the one that 0.9.1
  serves on. Its nodes fetch the keys of a token issuer while they build, from an address
  of the test that doesn't answer. It stops one node there, which has its claim by then.
  For another it takes the `embedded-owner` claim first and then lets the node go on, so
  that this one can't record the release's migrations. It stops that node after its claim's
  next renewal. Each must free the claim, and leave the ledger, the
  compatibility record and the shard leases as they were and no claim marked for this
  release. A node must then start, and the test brings the schema back to the target.

`each_shard_answers_before_the_last_one` keeps one shard's lease from being taken. The
node must serve the other shards meanwhile, and this one soon after it can be taken.

Four start a node with `[runtime] successor = true`:
- `a_successor_takes_over_from_a_running_process` has it wait beside node A for 100 s,
  longer than other nodes do, and then stops A, on which ten workers wait for tasks. The
  successor must have the claim within 3 seconds of the stop, record this release's
  migrations and serve. Every poll must be answered without a task.
- `clients_see_no_refused_connection_from_a_successor` connects to the successor every
  50 ms, from the moment it waits for node A until it serves. No connection may be refused,
  and each call must be answered or get UNAVAILABLE.
- `a_successor_waits_for_an_embedded_engine_too` puts the schema back to the one that 0.9.1
  serves on, and prepares this release's migrations without recording them. It holds the
  `embedded-owner` claim first, and takes it again while the successor builds with its own
  claim, where it also waits for the keys of an issuer. The successor must give its claim
  back, wait, and record the migrations and serve once the other claim is free.
- `an_expired_claim_keeps_its_five_minutes` crashes node A. The successor must not serve
  before A's hold has expired and 5 minutes more have passed. It takes about six minutes.

## Embedded takeover

The suite has three tests. That of an expired claim needs an empty database of its own.
Runs left by lease tests can cause the visibility check to refuse startup.

The ignored `live_embedded_takeover` suite uses the same environment as
`live_embedded_attr_copy`: `TOKEIRA_DSQL_TEST_DATABASE_URL`,
`TOKEIRA_DSQL_TEST_CLUSTER_ID`, `TOKEIRA_DSQL_TEST_CLUSTER_ARN`,
`TOKEIRA_DSQL_TEST_ENDPOINT`, and `TOKEIRA_DSQL_TEST_REGION`. It returns without
connecting when any is unset. Run it serially on a disposable cluster with no other
engine running: it removes both owner claims before starting.

```bash
cargo nextest run -p tokeira-engine --features dsql-integration --locked --profile dsql-live \
  --test live_embedded_takeover --test-threads 1 --run-ignored only
```

- `embedded_expired_takeover_renews_through_quiescence_and_serving` starts an embedded
  engine with a clean claim, drops it without shutdown, and waits for its hold to expire
  on the database's clock. Its successor must report an expired takeover and wait out
  quiescence, then serve calls every few seconds for at least 65 seconds. The claim must
  still name the successor with a future expiry, and shutdown must release it. This
  catches renewal starting too late to preserve the takeover claim. It takes about seven
  minutes on a migrated cluster; a new cluster's first migration takes additional time.
- `an_embedded_start_that_runs_out_of_time_leaves_the_ledger_alone` puts the store back to
  V136, with this release's migrations prepared, and starts an engine with a limit of 1,
  2, 4 and 8 seconds until one starts in time. Each start before that must leave V136 the
  last recorded version, the leases as they were and no claim marked for this release.
- `an_embedded_engine_finishes_the_upgrade` starts an engine on the same kind of store. It
  must record every migration, and `store_upgrade` must say within a minute that the
  upgrade is finished.

## Embedded startup and handover

Use the five embedded takeover settings above. Give `live_embedded_startup_errors`
a fresh, empty cluster of its own. Its
`embedded_startup_errors_identify_schema_policy_and_held_claims` checks which
startup errors identify the schema policy and the current holder.

```bash
cargo nextest run -p tokeira-engine --features dsql-integration --locked --profile dsql-live \
  --test live_embedded_startup_errors --run-ignored only
```

`live_embedded_successor` has three live tests. Give the first two exclusive use of a
disposable cluster. Both first remove both claims, which an aborted test may have left.
`prepare_then_shutdown_then_take_over` shuts down the first engine after preparing
the next. `take_over_first_and_obey_the_request` starts the take first and waits
for the handover request. Both must preserve access to an existing workflow.

```bash
cargo nextest run -p tokeira-engine --features dsql-integration --locked --profile dsql-live \
  --test live_embedded_successor --test-threads 1 --run-ignored only -E 'test(take_over)'
```

`preparing_takes_nothing_and_the_previous_release_can_start` needs a fresh, empty cluster
of its own, and also the binaries and distributed settings from
[Prepare beside Tokeira 0.9.1](#prepare-beside-tokeira-091). Point both sets of settings at
the same cluster. The test installs V136, and 0.9.1 starts once and stops, so that all the
data in the store is its own. Then a successor is prepared and withdrawn. It must take
nothing, and 0.9.1 must be able to start again.

```bash
cargo nextest run -p tokeira-engine --features dsql-integration --locked --profile dsql-live \
  --test live_embedded_successor --run-ignored only -E 'test(preparing_takes_nothing)'
```

## Managed lifecycle

The [Rust SDK experiment](../../spikes/temporal-rust-sdk-v0-7-embedded/README.md)
has separate settings and an acknowledgement for the ignored `retry_pending_shutdown`
tests. Select `managed_dsql_worker_shutdown_at_retryable_failure_boundary_exits_cleanly`
and `managed_dsql_dedicated_worker_thread_shutdown_exits_cleanly` there.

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

## Nexus endpoints

The endpoint contract creates, reads, changes and deletes endpoints through one node and
reads each change through another. It checks the refusals of a taken name, an old version
and an unknown ID, and pages through the listing while endpoints go away. In each of 20
rounds eight callers on two nodes create one name at the same moment. Exactly one must
succeed, and each other one must be told that the name is taken. A starting node must
accept the table together with the index that its constraint made. A name of 987 bytes
must fit that index, and one more byte is refused. An endpoint whose description and URL
have 983,040 bytes each must be stored, read, listed and deleted, and also take a task
queue's name of that length in place of the URL. Among 500 endpoints, the lookup
by name must read one entry of `nexus_endpoint_name_key` and one row, before and after
`ANALYZE`. Last it changes the rows of `store_upgrade`, and the time since when the
endpoints are complete must be that of the first finished upgrade, or none.

```bash
cargo nextest run -p tokeira-storage --features dsql --locked --profile dsql-live --run-ignored all --no-tests fail -E 'test(dsql_nexus_endpoint_contract)'
```

Select an ephemeral cluster with `TOKEIRA_DSQL_TEST_DATABASE_URL`. An empty one is enough:
the entry applies the embedded migrations before testing, including V155 (Nexus endpoints).
Missing configuration fails an explicitly selected run.

## The fast path's store

`dsql_fast_path_contract` does on DSQL what the same tests do in memory, with two nodes on
one store. It takes the four logs over, writes and reads segments of up to 983,040 bytes,
and stores, moves and deletes runs, one of them in 13 parts. An append whose segment number
is taken, or that takes a row for new which is there, must fail and leave nothing. After
the other node has taken a log over, no append and no claim of the first may change a row.
Neither may an append, a takeover or a claim that arrives after it has been repeated.

`dsql_fast_path_costs` puts 2,000 active and 2,000 finished runs of 2 KiB into the store
and runs each statement under `EXPLAIN (ANALYZE, VERBOSE)`, before and after `ANALYZE`, in
a transaction that it rolls back. No step of a plan may run more than twice, because a step
that runs once for each row makes a statement several times slower. None may read more than
three times the rows that the statement needs, or 300 if it needs fewer than 100: DSQL's
lowest step, the B-tree scan, reads an index in pages of 100 entries. So a look for one row
that reads 300 passes here, and shows only in its cost.

From the costs the test adds up what a workflow with one activity takes at a low rate, with
its deletion. It does so twice for each of the two measurements: for a deletion pass that
finds 55 runs, and for one that finds only this run and has nothing else to write. All
statements of the pass are for the same runs: the look for those that are due, the reads of
their rows, the look for their parts, and the append that deletes them. The store reads 55
rows of this size in three statements, and the sum has the cost of each. It fails if the
sum is over 0.8 DPU for the pass with 55 runs, or over 1.5 DPU for the pass with one. The
visibility record is counted with the 0.12 DPU that were measured before, because that
store isn't in this crate. Its removal isn't counted, because nobody has measured it. Last,
the test times five appends of each of three sizes with their commits, the largest with 55
runs that move from one table to the other. Set `TOKEIRA_LOOK_PLAN_OUTPUT` to a file to keep
the plans, both costs of each statement, the sums and the times.

```bash
cargo nextest run -p tokeira-storage --features dsql-integration --locked --profile dsql-live --run-ignored all --no-tests fail -E 'test(dsql_fast_path_)'
```

Select an ephemeral cluster with `TOKEIRA_DSQL_TEST_DATABASE_URL`, and one that no server
uses. The entries apply the embedded migrations before testing, including V156 to V165 (the
fast path's tables). Beside those, one run of both should take about 1,300 DPU and send 15
MiB in some 900 statements. That is an estimate from the prices of single statements.
Missing configuration fails an explicitly selected run.

## Schedules

The schedule contract first writes 11,000 schedules and reads the plans of two looks. The
look for due ones must read two ranges of `idx_schedule_wake` for each of the 16 buckets,
one for those that are due and one for the next time within two minutes, and the look for a
node's own requests one range of `idx_schedule_asked`. No step of either plan may filter,
or return more rows than its limit: 16 for the due ones of a bucket, one for its next time
and 64 for the node. Each bucket is checked by itself and must have both ranges. Two buckets
have nothing within the two minutes, and there the second range may not read a single entry.
DSQL's lowest step, the B-tree scan, reads an index in pages of 100 entries. It may read one
page of each range, although one bucket has more than 1,000 schedules that are due. The test
deletes the 11,000 schedules again.

Then the contract creates, loads, claims, renews, commits and deletes schedules, and
checks that a write naming an earlier life, version or claim is refused each time. It
accepts requests while another node holds the lease, loses a commit's answer before and
after the write, and repeats requests after a deletion. It stores a definition of 2 MiB
and counts the parts that each write leaves. A schedule ID of 977 bytes, the longest there
is, must fit the table's key and both indexes. Pairs of callers then create and claim one
schedule at the same moment, and a request meets a commit. Exactly one of each pair must
succeed, without an error to the other. A lease is left to end by itself, which takes 30
seconds, and the schedule must then come due without another write.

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
uses. Schedules of others that come due within the hour would change the plans, and the
contract would take them. So the test fails before it writes a schedule if it finds one. Run
it before other tests that leave schedules on the cluster. The entry applies the embedded
migrations before testing, including V140 (schedules), V141 (their wake times), V142
(their large values) and V143 (the requests that wait for a node). Missing configuration
fails an explicitly selected run.

## Next due times and wake-ups

A look for due timers or activity tasks also returns when the next one is due, if that is
within two minutes. `a_look_at_timers_reads_few_rows_however_many_wait` writes 4,002
timers of two shards and explains the look at one shard from five places. The other
shard's timers come half a second earlier. `activity_dispatch_live_query_plans` explains
the look at a queue with 8,192 tasks from four places, beside its other checks. The part of
a plan that finds the next time must read one index alone and return one row. For timers
that may be `idx_timer_bucket_shard_fire` or the primary key, since both begin with the
shard and the time. The test prints which one it was. Each step of that part must be in the
plan and have run once. Where nothing comes due within two minutes, each must say that it
read nothing. What is due must come from exactly one other range of such an index, which
ends at the present and has no filter. No step may sort more than a page. The plans are
checked before and after `ANALYZE`, and `TOKEIRA_LOOK_PLAN_OUTPUT` keeps them.

`dsql_what_is_written_wakes_its_part_and_nothing_else` makes every kind of write that a
background loop looks for, and then 36 generated ones. After each, the looks say what they
find, and the write must have told the loops of that and of nothing else. Only a waiting
workflow task that was written again as it was may be told of too. `--no-capture` shows
how many statements the test sent and how long it took.

```bash
cargo nextest run -p tokeira-storage --features dsql-integration --locked --profile dsql-live --run-ignored all --no-tests fail --no-capture -E 'test(a_look_at_timers_reads_few_rows) | test(activity_dispatch_live_query_plans) | test(dsql_what_is_written_wakes_its_part)'
```

Select an ephemeral cluster with `TOKEIRA_DSQL_TEST_DATABASE_URL`, and one that no server
uses. What the tests write stays there. Missing configuration fails an explicitly selected
run.

## Outbound scans

Each shard's owner scans the shard's outbound operations, close intents and published runs
in pages of 100, forever. Three entries, one for each table, check what a page reads. Each
writes 4,000 rows, of which 2,000 belong to the scan. Of these, the rows 1,501 to 1,800
can't be decoded. The entry for the published runs writes 36,000 more, of runs in 20 shards
that are done with, as a store in use has many of those. A page that begins before the
damaged rows must return the 100 sound rows behind them. Then five pages are explained: from
the start, from the middle, before and behind the damaged rows, and of the last 100 rows.
No step of a plan may return more than 300 rows, or leave out more than 300 by a filter. The
plans are checked with the planner's statistics as they are after the rows were written, and
again after `ANALYZE`.

A failure lists the pages that read more, with the number of rows. The number for the last
100 rows says whether DSQL finds a page's place in the index: if it is about 1,900, the
place is only a filter, and each read goes over all the earlier rows. If only the other
pages read more, DSQL reads ahead behind the page, or reads another index than the one that
begins with the shard. The plan says which. Set `TOKEIRA_LOOK_PLAN_OUTPUT` to a file to
keep every plan.

```bash
cargo nextest run -p tokeira-storage --features dsql-integration --locked --profile dsql-live --run-ignored all --no-tests fail -E 'test(scan_plan_live_tests)'
```

Select an ephemeral cluster with `TOKEIRA_DSQL_TEST_DATABASE_URL`. The damaged rows stay
there. Missing configuration fails an explicitly selected run.

A fourth entry counts statements. A look at a shard without outbound work, and one at a
queue without workflow tasks, must each be one statement outside a transaction. The entry
then writes two close intents, and holds a look at them after its first statement, which
reads the last one. Meanwhile another connection removes that one, and writes one before it
and one behind it. The look must return exactly the two that are then there up to the row it
had read, and the next look all three.

```bash
cargo nextest run -p tokeira-storage --features dsql-integration --locked --profile dsql-live --run-ignored all --no-tests fail -E 'test(outbound_live_looks_are_one_statement_and_miss_nothing)'
```
