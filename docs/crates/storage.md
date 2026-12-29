# tokeira-storage

Semantic persistence contracts plus in-memory and feature-gated Aurora DSQL
implementations. Runtime code depends on repository traits rather than physical
tables or SQL statements.

## Where it sits

The crate is the persistence boundary of the authoritative runtime and storage
plane. It stores committed workflow history and CHASM node state, enforces
optimistic and ownership fences, and exposes ordered projection records.

## Core contracts

| Area | Representative contracts |
|---|---|
| Workflow authority | `RunRepository`, `CommitResult`, request deduplication, transition audit, run deletion and purge, reset successor materialization |
| Ownership | `LeaseRepository`, `ControlRepository`, `BundleLease`, `LeaseOutcome` |
| Derived work | Dispatchable workflow/activity tasks, durable backlog, timer and timeout sweep records |
| Projection feed | `ProjectionLog`, `ProjectionRecord`, a partition's `ProjectionPage`s in key order, deletes by `ProjectionImageKey` |
| CHASM | `ChasmNodeRepository`, atomic dirty-node batches, `ExpectedVersion`, archetype-keyed current-execution pointers, `CurrentExecution` scans |
| Worker control | Deployment, task-queue configuration, provenance, and Worker Compute repository contracts |
| Connections | `ConnectionDirector`, operation-class `DbClass`, admitted `DbPermit` values |

## Implementations

`InMemoryStore` implements the workflow repository, projection log, and bundle
leases for embedded use, examples, and tests. `InMemoryChasmNodeStore` and
`InMemoryWorkerComputeRepository` cover their corresponding contracts. These
stores are process-local implementations, not the concurrency reference for a
cluster.

With the `dsql` feature, the crate provides the production Aurora DSQL
foundation: migration and schema checks, IAM-authenticated connection
management, operation-class admission, `DsqlRunRepository`,
`DsqlProjectionLog`, `DsqlChasmNodeRepository`, and Worker Compute
persistence.

## Invariants

- All DSQL statements share one connection pool. When statements wait,
  the [connection director](../architecture/060-connection-management.md)
  chooses whose turn comes next.
- Each workflow commit checks the expected transition sequence. A node of a
  fleet also checks the owner of the shard and its epoch, a number that
  grows each time the shard changes hands. A process running alone holds
  an exclusive claim on the store instead.
- History, state, deduplication, audit, and the versioned projection record for a
  transition commit atomically.
- A run's state and each history batch begin with an envelope, a prefix
  that names the version of the layout. No value is read under another
  layout than its own. Readers accept the supported older versions. A
  newer, unknown version raises `UnknownStoredForm`, because a node of a
  newer release can read it. A value without an envelope is damaged, or
  older than the envelopes, and raises `BlobFormatError`.
- Every event stays readable by Tokeira 0.9.1. Extra details follow the
  last event of the batch, even after the upgrade finishes.
- An activity's input and header live only in its ActivityTaskScheduled event. The
  state keeps their positions as retired fields, written empty, and drops what an
  earlier release wrote there; dispatch rows write `input_data` empty and no read
  selects it; backlog entries keep the input's position, written empty.
  `read_history_event` reads one event with one lookup, which on DSQL returns only
  the batch that holds it.
- New state travels in an extension: optional tagged sections after the
  fields that 0.9.1 reads in order. A run with nothing to put there has no
  extension. 0.9.1 skips the extension and must still derive the same
  workflow and activity dispatch rows. It can't write the run once the
  shard has moved. Any release that can still write a run must be able to
  lose a section that it doesn't know. A malformed extension raises
  `StateExtensionError`. Snapshots of the in-memory store carry each run's
  extension too.
- Namespaces, standalone activities and worker deployments can be
  rewritten by any node. Their writers share the store's decision on
  [which forms they can use](../architecture/050-dsql-storage.md#shared-forms).
- Each commit accounts the run's persisted history size in the same transaction
  as the batch it appends (`RunHistoryStats`); readers consult that statistic and
  never re-read history to derive it.
- CHASM dirty-node batches apply all-or-nothing after every node precondition is
  checked; conflicts never force-overwrite newer state.
- The current-execution pointer is keyed by `(namespace_id, archetype_id,
  business_id)`, so a business id is independent per archetype. Creating an
  execution writes its nodes and its pointer in one transaction, conditional on
  the pointer captured during start-policy evaluation; any mismatch rolls the
  nodes back, leaving nothing to be found later.
- Projection records are ordered inputs to a rebuildable read model, not
  authoritative workflow state.
- Storage implements persistence mechanics; transition correctness remains in
  the kernel or CHASM substrate.

## The current-execution pointer, and moving onto it

`chasm_current_execution` holds one row for the latest run of each business id,
primary-keyed by namespace, archetype and business id, with an async index for scanning Running
pointers in that order. `scan_current_executions` pages over it, which is how the
runtime rebuilds pending effects and armed timers after a restart.

A run can lose its business id to a newer one while it still has effects pending, such
as a completion callback. The start that takes the id then writes a second row for the
older run, in the same transaction. That row stands under a namespace id that no
namespace has, so no lookup by business id meets it. The scan lists it with the run's own
key, and the runtime removes it with `forget_replaced_execution` once the run is closed
or gone. A deletion of the run removes it too.

`namespace_executions` lists what a namespace holds, page by page, from the root nodes.
The deletion of a namespace deletes what it finds there.

A bare business id resolves only through `chasm_current_execution`. A served
store needs the completion row in `chasm_backfill_marker` before startup.
If it is missing, start Tokeira 0.9.1 to finish the conversion first, and then
[take the releases one at a time](../operations/upgrades.md#what-this-page-covers).
The old `chasm_current_run` table stays in the schema for earlier releases.

## It does not own

The crate does not choose when to run transitions, execute broker delivery,
shape public API errors, or interpret visibility filters. The DSQL visibility
store lives in `tokeira-projection`, which owns projection semantics.

## Pointers

- [Crate root](../../crates/tokeira-storage/src/lib.rs)
- [Storage-specific contract](../../crates/tokeira-storage/AGENTS.md)
- [DSQL module](../../crates/tokeira-storage/src/dsql/mod.rs)
- [Runtime](runtime.md)
- [Projection](projection.md)
