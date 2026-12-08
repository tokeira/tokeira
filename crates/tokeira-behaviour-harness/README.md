# Behavioural evidence harness

This unpublished crate contains scenario records, a direct fixture and the
behavioural ledger. The fixture tests check execution mechanics and repeatability;
source-only public transaction comparisons also contribute decision evidence.

`src/scenario.rs`, `program.rs`, `rpc.rs` and `replay.rs` contain versioned scenario,
worker-program and replay data. Records use strict JSON, with protobuf JSON for
upstream messages. An explicit `$protobuf` byte escape preserves invalid or
noncanonical well-known values needed by negative cases; decoding recursively
rejects unknown wire fields too. Unknown versions, envelope fields and nested protobuf fields
are rejected. The typed RPC vocabulary covers both complete public services and
is checked against their descriptors. Programs retain upstream commands plus
worker waiting, cancellation and attempt choices; responses are explicit until
an interpreter supplies them.

`src/cluster.rs` and `src/cluster/` compile only in the crate's test build. Their
engine, runtime and identity support arrives through dev-dependencies. Ordinary
workspace library builds therefore retain the production feature configuration.
Every fixture uses the manual engine builder, a fresh seeded identity source,
an injected TestClock and the builder's task owner. Namespace and search-attribute
setup uses service requests; queues are materialized through UpdateTaskQueueConfig.
Manual stacks share one test-only Nexus HTTP client per process, amortizing native
certificate loading across cases. Idle pooling is disabled so connections cannot
survive their Tokio runtime through the shared client. Background stacks retain
their independent clients and normal pooling.
Eager and standalone activities have explicit per-stack feature modes. Other
named modes and Nexus queue setup fail as Input rather than silently defaulting.
Setup identity bindings are explicit client values and consume no allocator draws.

Calls dispatch directly through generated service traits with metadata and raw
status details preserved. Calls send their remaining deadline through Tonic's
grpc-timeout encoder by default. An explicit grpc-timeout metadata entry wins;
setting send_deadline to false without that entry omits the header. The local
call deadline always remains a backstop, and its expiry records FixtureDeadline
as the reply source, distinct from Service replies. History reads retain every
page and drain page tokens. Handles cannot be reused. Completed call results
remain resolvable for the scenario; task tokens require a live, unconsumed task.
Polls return independently of their held tasks' responses. Pending requests and
held tasks have finite deadlines; NextDeadline considers only those obligations.
Omitted execution timeouts use the setup default for direct starts,
signal-with-start and the start operation inside ExecuteMultiOperation. Overlap
children share a launch barrier; quiescence runs only its declared passes and
advances within its finite bounds. Scheduler choices and fault choices remain
empty without their instrumentation.

`TestCluster::replay` opts into store-boundary scheduling with the explicit
choices in a `ReplayCase`. It parks asynchronous store entries, drains all
outstanding fixture wakes, and releases one entry from the set ordered by
`OperationKey`. Missing choices select zero, indices are reduced modulo the set
size, singleton sets consume nothing, and the retained vector drops unused
suffixes. Failure context includes the consumed vector. Store faults and hint
policies come from `fault_choices`; invalid method/fault combinations are Input
errors. Synchronous store
methods retain indivisible entry/completion observations because their contracts
do not permit suspension.

The scheduler retains one serializable chronological trace of service and pass
invocations/returns, store entries/completions, runnable sets and selections, and
hint sends/deliveries. Store completions retain actual outcomes, declared
participants, applied runs and transition sequences. Cancelling a parked entry
removes it from future choices.
The manual owner registers child futures before spawning them and tracks polls,
pending states and outstanding wakes. The controller and clock sentinel remain
outside runnable accounting. Before each choice, an unchanged activity generation
across a current-thread driver turn confirms that deferred wakes and due timers
have also drained. This handshake follows the locked Tokio executor's driver/defer
ordering and is covered by deferred-wake and explicit-advance tests. Scheduled steps
settle at quiescence, and call-completion waiters use a notification.

Each store call also records its origin, the task whose work it does, separately
from its operation key, which is unchanged. A lane message captures the
submitting task before it is queued, and every store call made while serving
that command takes that origin; other calls take their own task. A lane command
without a submitter records no origin rather than counting as internal work.
Tasks spawned while a command is served use their own task as their origin and
do not inherit the command's read collector. Their commits are internal work;
the lane itself retains the submitter through the command's publication.

A write declares the runs it means to write; runs it only reads as guards are
left out. A publication's participants come from its prepared manifest, even
when a pre-apply fault stops it, and a reset declares only the successor it
creates. When a backend can't resolve those participants, `participants_known`
is false, never an empty set. Resolving them adds no scheduling point and
allocates no operation key.

A read's completion records the version of each run it returned, or that the run
was absent. In memory, reads of history, dedupe records and derived work record
the run's version under the lock they already hold; returned run and projection
images carry their own versions. No follow-up load is made, and the records
belong to the operation's scoped future, with no global state. A historical
projection image is told apart from a current read by its repository method.

Decisions made from the lane's cached run, duplicates the lane recognises
itself, and refusals made before any storage read leave their observation point
open for the checker. A duplicate answered by a dedupe lookup takes that
lookup's version. A successful no-op without a store read gets the admissible cuts
within its call's interval. A dedupe lookup also identifies the original request's
run and sequence, separately from the current read version.

Scheduling remains opt-in: existing fixture tests also invoke adapters directly
outside scoped execution and compare the uncontrolled overlap's identity order.
Those tests retain their original behavior. Scheduled overlaps assign task keys
from scenario positions and admit children in that order before store choices;
their launch order may be reversed without changing the trace. Generated
Property 1 tests vary examples, seeds, vectors and eager/standalone modes, rebuild
store hash maps in opposite insertion orders and compare complete observations,
including every stored run's history after successful or incomplete execution.
Separate generated properties permute broker alias sets, sticky-query maps,
worker-shutdown wake maps and discovery registries. Equal-deadline
user timers retain the store's `(fire_at, run_key, timer_id)` order, including its
known difference from Temporal's started-event order. Equal-deadline activity
timeouts retain activity-ID order, and scheduled stacks select the first branch
when multiple select branches are ready together.

`ReplayCase::schedule_bounds` optionally records `max_choices` (non-singleton
store decisions per execution) and `max_runs` (executions in an exploration).
Exhaustive exploration requires these explicit bounds and an empty input vector.
It traverses every observed choice-tree leaf once, without resource-independence
reductions. A bound or execution failure returns incomplete or the original
mechanical failure; only exhausting the tree establishes complete exploration.
Old scenario and replay text remains valid without bounds. Seeded priority
sampling chooses task priorities and distinct change points, then records the
ordinary explicit vector. Replaying that vector requires no sampler. Exploration
success is a mechanics result, not behavioural evidence.

Fault identities use `store:` or `hint:` followed by canonical JSON for the task
key and occurrence. These domains separate the independent counters. Store choices
are `serialization-conflict`, `timeout-before-apply`, `ambiguous-after-apply`, and
`late-landing`; hint choices are `deliver`, `delay`, and `drop`. Unkeyed hints retain
inline delivery and cannot be selected. Acquisition-only hints permit delay but
reject drop, since this fixture has no ownership-move step.

Late landing is restricted to `RunRepository::commit_transition` and
`commit_transition_for_bundle`. The wrapper owns the backend handle, transition
and fence, returns the ordinary timeout immediately, and retains the unpolled
attempt. DSQL's `do_commit_guarded` in `dsql/run_repository/commit.rs` checks the
expected sequence and lease in the writing transaction; memory's `commit_guarded`
in `memory/outbound.rs` checks them under one lock. The bundle methods additionally
check the home. Other methods cannot retain an attempt. Existing hooks refuse
retention by default. Selected attempts run through the stack's task owner;
unchosen attempts are disposed of and recorded at teardown.

Held attempts and delayed hints use reserved runnable roots followed by their
complete origin key. They share store-entry decisions, quiescence accounting,
exhaustive traversal and priority sampling. Completions record late applications
where they actually happen, separately from the earlier timeout.

Each fault count points to the trace positions proving its effects: pre-apply
refusal, reply loss, timeout with retention, eventual late result or cancellation,
and hint disposition or delivery. A choice naming an absent operation, or an
ambiguous fault whose backend never applied, fails as Incomplete. Teardown checks
claims even when a caller uses the fixture directly. Follow-up counts use explicit
request IDs for repeated store attempts; unambiguous repeated Start/Signal requests
record acknowledgement and intervening commits. Discovery counts record a named
Discovery pass reconstructing and announcing the same dropped work. Origins now
attribute each call; other rediscovery paths and discovery bounds remain unchecked.
Counts do not themselves establish public atomicity.
Generated Property 1 tests additionally vary all four store faults, hint policies,
seeds and overlapping schedules, replaying complete traces and counts.

Scheduled teardown now checks a commit-order witness derived only from the trace.
It retains call and pass intervals, actual write receipts, their causal owners,
read versions, unresolved observation cuts, fault uncertainty, and calls with
several write receipts. An origin names its public caller or an ancestor's caller,
then a pass, otherwise internal work. Setup RPCs reuse the construction task;
their invocation positions distinguish them, and the background tasks constructed
before them remain internal. Cancellation closes a dropped call or pass without
inventing a reply.

Ordinary public commits must fall inside the caller's invocation/return interval.
Only recorded late landings can commit after that return. Run sequences advance
by one in actual commit order (a materialized reset image begins at zero), and
request identities are unique within a run; equal optimistic versions alone do
not identify retries. Prepared publication tokens also identify repeated effects.
A current read must match the latest committed version or absence, including
after logical deletion. Projection images, retained outbound images, and visibility
projections are historical; the method classification is explicit in
[`witness/methods.rs`](src/cluster/witness/methods.rs). Unversioned observations
retain only the cuts inside their intervals; no mutation order is searched.

Pre-apply faults cannot have effects. Lost replies and late attempts retain both
caller-visible possibilities until a later read, dedupe receipt, late refusal or
cancellation resolves them. A successful call must have recovered each write that
returned an error; an attempt still held at return does not satisfy this rule.
Each authoritative commit must apply exactly its declared participants together.
Missing origins, unmatched records, undischarged held attempts and unknown
participants on potentially effective writes are typed `Witness` failures.
Unknown participants on certainly ineffective attempts are allowed. The original
trace and typed rejection remain available beside any execution failure.

Public transaction contracts come from the model's `atomicity` module. The checker
binds current, reset-base and created-run roles from requests and exact returned
run images, including setup calls. Multiple run-changing writes without a contract
fail closed with `Contract`. Preparation and auxiliary writes remain in
`multi_commit_calls`, with contract results beside it, but do not count as the
public effect. Replacement and reset require all their changes or none; OK requires
all. Completion by ID of a scheduled, unstarted activity binds its containing
run, fabricated start, completion and conditional workflow-task scheduling.
Test-only returned images add pending activity schedule/start identities, pending
workflow-task identity, and assigned plus buffered event counts; no extra read or
operation key is introduced. A split is admitted only when no other call or pass
observes or acts in its gap. Current reads pin observations; unversioned
observations keep only cuts outside that gap. The checker adds neither a choice
nor a store operation.

The deterministic contract tests mutate accepted reset traces and compare scheduled
replacement/reset and completion-by-ID histories. Completion-by-ID comparisons
cover a describe, a competing failure and a refused atomic write; a started-activity
control passes in ordinary CI. Failure and cancellation by ID refuse unstarted
activities with NotFound and no write. Completion and replacement comparisons pass
with one commit; replacement schedules pin adjacent describe and contender reads
on both sides of the pair. A replacement pair refused solely for transaction size
falls back to separate termination and creation commits, exposing a possible gap
before the successor is current. Child-start replacement uses a source-guarded pair with the same size exception;
it is covered by runtime and storage tests, outside these comparisons. Raw incompatible policy pairs are refused
before persistence on start, update-with-start and signal-with-start.

Property 9 runs 100 fixed generated cases with one to three overlaps of two to four
actions on one or two workflow IDs. It combines client calls, workflow/activity
polls and responses, reset, continuation, reads and passes with zero to two store
faults, including late landings. Each fault comes from an executed baseline; a
second intervention follows the first effect so it cannot invalidate that claim.
Counts point to the actual fault events. Open outcomes must include the actual
effect, and later current reads must resolve it. Ten trace mutations assert their
typed rejection and aggregate nonzero coverage. Full replay data accompanies a
failure; the fixed campaign does not mix shrink attempts into coverage counts.

Starts and signal-with-start draw all conflict and reuse policies, including
terminate-existing and legacy reuse on running workflows. Actual replacements and
refused policy pairs each have nonzero coverage. Pause rules and deployment
transitions remain excluded because a gated poll can write several runs without a
public contract. By-ID completion can overlap its activity poll or run without one, with
nonzero committed-fabrication coverage checked across the generated cases. Separate
comparisons verify both incompatible policy pairs before persistence.
Notification-discovery bounds, stale-decision revalidation and row-removal
authority remain Property 12 work.

The caller supplies a current-thread paused Tokio runtime. An owned runnable
sentinel prevents idle auto-advance; clock checks detect any movement outside an
Advance. A finite executor-poll watchdog can stop stuck infrastructure without
moving time. Separate runtimes provide independent clock domains when two fixtures
must advance independently in one process. Fixtures sharing a runtime share Tokio's
time domain and detect advances made outside their own steps.

Teardown calls cancel_and_join. A shutdown failure is attached to the original
failure without replacing its class, message or context. Drop and unwind
synchronously cancel; a retained observer must be joined afterward. All request
futures, overlap work and the sentinel share the stack's owner. Tests include
normal completion, invalid steps, unwind and drop with work pending. The
generated isolation property runs 100 cases.

`src/ledger/` owns evidence types, JSON loading, JUnit and mutation import, source
declaration checks, descriptor/catalog joins and stable Markdown rendering. The
normal test in `tests/ledger.rs` checks the
[ledger page](../../docs/conformance/behavioural-ledger.md). Only development
dependencies may reach this crate. It alone may have a normal dependency on the
independent model; no production dependency chain may reach either crate.
All dependency packages already exist in the workspace lockfile.

## Evidence and verdicts

`decision-evidence.json` is strict versioned JSON, one record per catalog key.
Counterparts, comparison test references, reachable RPC paths, intended verdicts,
reasons and correction commits are maintained by hand. Only the nested `run`
objects are written from execution. They contain per-test outcomes, the SHA-256 of
the JUnit bytes, and the SHA-256 of the complete typed rule serialized as compact
JSON. Rule hashing includes branch order, citations and model support, but ignores
JSON layout. Changing any rule fact makes prior evidence stale.

JUnit identity is the exact nextest library suite name (Cargo package) plus the
fully qualified testcase name. Integration-test binaries are not supported yet.
Unknown report tests are ignored, duplicate identities and reports matching no
comparison are errors. A partial report replaces every record: absent comparisons
become `missing`, so old successes cannot survive a partial run. Retries are disabled;
flaky or rerun outcomes are treated as errors. A JUnit failure records execution,
not its cause: diagnose infrastructure failures before assigning an ignored
difference. There is no inference of success from test registration.

`agrees` and `differed and fixed` require every named comparison to have passed.
`differs, ignored with reason` requires matching Rust ignore reasons and an
executed failure for every named ignored test. `not yet tested` claims no agreement.
Every other outcome renders `not yet tested` with an explanation. Source-only rules
retain their catalog label and reason. All current verdicts are provisional and
none constitutes calibrated scenario coverage. Reasons record branch gaps.

Check mode is read-only and the default. It rejects missing/unknown/duplicate
records, stale or absent rule digests, missing test declarations, ignore mismatches,
unknown RPC references, catalog/descriptor ownership drift and changed generated
blocks. It also requires the `behaviour-ledger` profile's `default-filter` to match
the sorted unique comparison names exactly, ignoring whitespace. A mismatch prints
the expected filter for replacement. Until `corpus/v1.31.0/` exists, it rejects
any catalog calibration claim, even one naming a non-empty case key. It needs no
local Temporal checkout.

```sh
CARGO_NET_OFFLINE=true cargo nextest run --locked -p tokeira-behaviour-harness -E 'test(=behavioural_ledger_matches_evidence)'
```

## Import a comparison run

Run from the repository root with the current catalog and implementations. Import
immediately without changing either: JUnit itself does not carry a catalog revision.
Keep the JUnit report if its digest must later be audited. No machine-local paths,
wall-clock times or production revision claims enter the generated page.

```sh
CARGO_NET_OFFLINE=true cargo nextest run --locked --profile behaviour-ledger --run-ignored all -p tokeira-runtime -p tokeira-edge -p tokeira-behaviour-harness
TOKEIRA_LEDGER_WRITE=1 TOKEIRA_LEDGER_JUNIT="target/nextest/behaviour-ledger/junit.xml" CARGO_NET_OFFLINE=true cargo nextest run --locked -p tokeira-behaviour-harness -E 'test(=behavioural_ledger_matches_evidence)'
CARGO_NET_OFFLINE=true cargo nextest run --locked -p tokeira-behaviour-harness -E 'test(=behavioural_ledger_matches_evidence)'
```

Nextest writes this report under its workspace-relative store directory,
`target/nextest`, independently of Cargo's compilation target directory.
A comparison run containing an intentional ignored difference exits nonzero.
Inspect its failures, then run import separately; do not connect the commands with
`&&`. Import uses `TOKEIRA_LEDGER_WRITE=1` exactly and an explicit
`TOKEIRA_LEDGER_JUNIT` path. It updates only nested run facts and generated blocks;
maintained facts keep their values and reference lists are sorted. After changing
a rule or comparison, rerun this profile and import the new report. When comparison
names change, update the profile filter to match the expected filter from check mode.
Notes outside `<!-- BEGIN GENERATED decisions -->`, `rpcs`, `areas`, and `mutations` marker pairs remain
unchanged. Check mode never refreshes evidence.

## Refresh the generated page

When only feature claims, descriptor metadata or rendering changes, refresh the
page from the existing evidence. Set `TOKEIRA_LEDGER_WRITE=1` and leave
`TOKEIRA_LEDGER_JUNIT` and `TOKEIRA_LEDGER_MUTATIONS` unset. This does not write `decision-evidence.json` or alter
its run facts. Rule digests and the comparison profile are still checked; stale
rules require the comparison run and import above.

```sh
TOKEIRA_LEDGER_WRITE=1 CARGO_NET_OFFLINE=true cargo nextest run --locked -p tokeira-behaviour-harness -E 'test(=behavioural_ledger_matches_evidence)'
CARGO_NET_OFFLINE=true cargo nextest run --locked -p tokeira-behaviour-harness -E 'test(=behavioural_ledger_matches_evidence)'
```

RPC rows derive every public descriptor method and join `FEATURE_MATRIX` with
`NEWER_VENDORED_WIRE_RPCS`. Decision reachability is maintained separately from
observed scenario calls. Scenarios, corpus, Tier 2, modes and evidence revisions
remain `none yet`; transition, sometimes, pair, DSQL and fault measures remain
`not yet measured`. Mutation sensitivity is a separate local measure. Model support counts
refer to rules, not branch citations. No aggregate coverage percentage is computed.

```sh
CARGO_NET_OFFLINE=true cargo nextest run --locked -p tokeira-behaviour-harness -p tokeira-behaviour-model
```

## Local mutation sensitivity

Run from the repository root, with cargo-mutants 27.1.0 and nextest installed.
Choose a new output directory outside the repository:

```sh
cargo run --locked -p tokeira-behaviour-harness --bin behaviour-mutations -- /path/to/mutation-output --jobs 2
```

`mutation-evidence.json` maintains each area's file/function scope, decision
ownership, exclusions and optional survivor notes. The runner derives filters from
that scope and checks the complete inventory before building. The function range
filter also excludes unrelated struct-field deletions that cargo-mutants 27.1.0's
name filter admits. It never uses in-place mutation. `mutants.toml` selects nextest,
the ledger's exact comparison profile, locked dependencies, no copied targets or
VCS metadata, and only tests in the mutated package. An unmutated baseline must
pass in every shard. The first failed comparison may end a mutant's test phase.

The default is 16 sequential shards, with isolated copies for each job. Use
`--shards N` to keep each part within roughly 30 minutes. Every copy uses its own
relative `target` directory, overriding an inherited absolute `CARGO_TARGET_DIR`
only for mutation subprocesses. Other builds retain the caller's environment.
Runs are offline. The Rust runner uses `df -Pk` to check for at least 12 GiB free on
the output and temporary-build filesystems before and during each
shard, and stops on low disk or infrastructure failure. Commands, raw outcomes,
logs, source snapshots, inventory, elapsed durations and free-disk measurements
stay in the chosen output directory. `--list-only` validates scope without builds.

Import completed shards together, explicitly and immediately. A stopped campaign
retains only completed shard paths in `run.json`; importing those keeps omitted
functions visibly unrun. Preserve the entire output directory for audit. Do not
edit its source snapshots or inventory between execution and import.

```sh
TOKEIRA_LEDGER_WRITE=1 TOKEIRA_LEDGER_MUTATIONS=/path/to/mutation-output CARGO_NET_OFFLINE=true cargo nextest run --locked -p tokeira-behaviour-harness -E 'test(=behavioural_ledger_matches_evidence)'
CARGO_NET_OFFLINE=true cargo nextest run --locked -p tokeira-behaviour-harness -E 'test(=behavioural_ledger_matches_evidence)'
```

Import replaces area run observations atomically; it does not change scope or
notes. Each imported outcomes file contributes its exact SHA-256 and tool version.
A mutant records file, qualified function, edit description, and the one-based
occurrence of a repeated description in the complete inventory. Coordinates are
used only to join raw run records, never as maintained note identity. Line movement
therefore preserves notes. Reordering identical edits within a function can change
which occurrence a note describes; reassess those notes after such edits.

Function fingerprints hash length-delimited Rust tokens in the signature,
attributes and body, excluding documentation and ordinary comments. Whitespace is
irrelevant; code changes make that function's observations stale. The importer
hashes the captured run source, not current source. A refresh can display stale
results and pass check mode without rerunning mutants. It never modifies evidence
or counts a stale/unrun mutant as caught. Missing source functions, invalid scope and
out-of-scope outcomes are errors. Partial imports cannot inherit old successes.

A caught outcome additionally requires a named comparison failure in the retained
nextest log; a missed outcome requires all named package comparisons to have
passed and the test phase to have exited successfully. Nextest's `LEAK` status
counts as a pass with lingering output handles, never as a caught-mutant failure.
A build failure is unviable, and a timeout is inconclusive. Survivors remain
listed as oracle gaps unless a note explains equivalence. Neither caught mutants
nor equivalent edits establish Temporal agreement or corpus calibration. Normal
workspace tests check data and rendering; mutation execution remains local.
