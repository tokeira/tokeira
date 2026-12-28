# tokeira-engine

Embeddable Temporal-compatible engine facade and the shared service bootstrap
used by `tokeirad`.

## Where it sits

This cross-cutting composition crate connects the compatibility edge,
authoritative runtime and storage, projection, authentication, configuration,
and observability. It owns the assembled service graph, not the semantics of
the crates it wires together.

## Two shapes

`Engine::embedded()` starts an engine that binds nothing, with an in-memory
duplex endpoint, in-memory authoritative storage, runtime workers, and the
projection services. Optional in-memory snapshot policy restores and persists
the authoritative store across process restarts. A host may attach a TCP
listener afterwards with `Engine::listen`; it serves a clone of the same
routes the duplex endpoint dispatches into, so workers in other processes
reach the one engine.

`TokeiradHandle::start_in_memory` and `run_from_cli` use the same service graph
and attach listener transports. Depending on configuration, the daemon can add
gRPC, HTTP/JSON, gRPC-Web, and Nexus HTTP boundaries. Embedded and
listener-backed calls therefore reach the same edge handlers and runtime
semantics.

## Key surface

| Contract | Purpose |
|---|---|
| `Engine` | Owns a running in-process engine, startup report, logs, background work, and graceful shutdown |
| `TemporalEndpoint` | Cloneable raw-protobuf request endpoint with no socket or name resolution |
| `Engine::service_override` | Callback transport for the Temporal Rust SDK when the feature is enabled |
| `Engine::listen` / `EngineListener` | Optional host-attached TCP listener over the same services; bound address, stop, and drain |
| `EmbeddedEngineConfig` | Explicit in-memory, managed DSQL, or existing DSQL startup decision |
| `PreparedEngine` | A warm DSQL pool and a checked schema, ready for `take_over` or `close` |
| `EngineStartupReport` | Redacted storage, cluster, schema, and ownership admission evidence |
| `TokeiradHandle` | Listener-backed in-memory server handle used by integration hosts |
| `run_from_cli` | Production daemon bootstrap from the shared CLI/config contracts |
| `Engine::builder` / `EngineBuilder` | CHASM extension registration: `library`, `side_effect_executor`, `clock`, `build`, `prepare_successor` |
| `NodeBuilder` | A `tokeirad` node that also serves extension libraries: `library`, `side_effect_executor`, `run`, `run_from_cli` |
| `Engine::chasm::<C>` | Typed handle on a registered root component: start, update, read, and `reference` by business id |
| `Engine::chasm_visibility::<C>` | Read-only projected list/count for a registered root and namespace |
| `tokeira_engine::chasm` | Everything an extension library names — the component and task contracts, the `Component` derive, `NamespaceId` — so it depends on `tokeira-engine` alone |

## Registering a CHASM component

Behind the `chasm-extensions` feature, a host can register its own durable
component rather than only using the ones the engine ships. The surface is
deliberately small and explicitly unstable — it carries no semver promise.

`Engine::builder(config)` takes libraries, side-effect executors and an optional
clock, then `build()` starts the ordinary service stack. Everything is decided
before admission opens: built-in registration is sealed first, so an extension
cannot replace a built-in name or identity; a colliding component or task
identity fails the build; a duplicate executor task type fails the build; and
storage holding unknown archetypes, incompatible attribute declarations or
unserviceable outboxes is refused rather than served. Executors all register
before persisted effects are rebuilt.

An application can serve its components from `tokeirad` nodes instead, building
its own binary around `NodeBuilder` in place of `tokeirad`'s. The builder takes
the same libraries and executors; `run()` parses the command line and starts,
serves and drains exactly as `tokeirad` does, in memory or on DSQL, under
controller-managed placement too. The same checks run before admission, so every
node of a cluster registers the same libraries: a node refuses a store holding a
component it doesn't register. Rolling upgrades that change the libraries aren't
covered yet, so stop every node before starting a build whose libraries differ.

`Engine::chasm::<C>()` then returns a typed handle on a registered root
component, in the same process as the caller — no client, no workflow start, and
no queue between the caller and the decision. `reference(namespace_id,
business_id)` on that handle resolves the current run for a business id from the
authoritative current-run pointer, so a caller that did not perform the start, or
restarted since, reaches the execution again; the reference it returns is the one
the latest commit minted. The current run may already be closed, and `None`
means no run was started under that archetype or the current one was deleted.

An extension library is written against `tokeira_engine::chasm` alone. The
module re-exports the component contract and the bounds `Engine::chasm`
requires, the field and metadata types, task authoring and the executor
contract, the typed handle with its outcomes, the visibility query types, and
`NamespaceId`. That ID comes from the registered namespace's record, and every
execution key and visibility handle for the namespace carries it. The
`Component` derive is re-exported too; because its generated code names the substrate by absolute
path, a library reaching it through the engine declares
`#[chasm(fqn = "...", crate = "::tokeira_engine::chasm")]`. The module's
rustdoc states the wire encodings on the activity boundary: a staged
`StartActivityTask` carries protobuf-encoded `temporal.api.common.v1`
`Payloads`, `Header`, `RetryPolicy` and `SearchAttributes`, plus
`temporal.api.sdk.v1.UserMetadata`, and a `TaskOutcome` delivered for an
activity carries `Payloads` or a `temporal.api.failure.v1.Failure`. The engine's
own compile check (`tests/chasm_embedder.rs`) is the model: a root component
derived through the re-export, its library, one pure task, one side-effect task
with its executor, and the control-plane calls, with every internal crate
shadowed so a direct import cannot slip in.

`Engine::chasm_visibility::<C>(namespace_id)` returns a `ComponentVisibility`
handle over the same projection store the running engine writes, in memory or
DSQL. `list(ComponentQuery)` provides bounded keyset pagination and
`count(Some(predicate))` counts matching executions. For example, an extension
can filter `DesiredGeneration = 3 AND DeploymentStatus = 'Failed'` using its
declared typed attributes. The shared grammar also supports `ExecutionStatus`
as an archetype-defined keyword. Result summaries preserve that keyword and
open/closed lifecycle separately; a failed operation can leave its resource open.

The handle fixes namespace and archetype after query compilation. Continuations
are bound to that scope and the trimmed predicate; page size defaults to 100
and must be 1–1000. Invalid predicates, page sizes and continuations have named
errors. Cursors are not credentials: the embedding application authorizes its
namespace access before obtaining a handle. This in-process API does not run
Temporal transport interceptors, and workflow/activity RPCs retain their own
archetype isolation.

Visibility is a repairable, eventually consistent read model. Separate pages
and counts do not promise a frozen snapshot during concurrent changes. Use
the typed component handle for authoritative details and commands; never use
a projected row to admit a mutation. This surface adds no embedded in-memory
snapshot restart support.

`EngineBuilder::clock` sets the CHASM plane's nanosecond time source. It is the
plane's definitive clock: transitions, pure deadlines, delayed dispatch, callback
registration and sweeper passes all read it, which is what makes a simulated
clock usable in tests. Workflow time is unchanged, and two uses outside it are
sanctioned and named in the spec — a component long poll's transport deadline,
and the task-token provenance lifetime that storage enforces on the node's
clock. Without `EngineBuilder::clock`, the plane reads the node's clock (see
[tokeira-clock](clock.md)): the host's in production, or the one a harness
passes to `TokeiradHandle::start_in_memory_with_transport`.

## Replacing an embedded engine on DSQL

Prepare the new engine while the old one serves. Then shut down the old engine,
log an error that it reports, and take over. The engines may run in the same program or in
separate processes. Follow the [upgrade guide](../operations/upgrades.md#an-embedded-engine)
for the backup and the schedules to save before leaving 0.9.x.

```rust
async fn replace(
    old: old_engine::Engine,
    config: new_engine::EmbeddedEngineConfig,
) -> anyhow::Result<new_engine::Engine> {
    let prepared = new_engine::Engine::prepare_successor(config).await?;
    if let Err(error) = old.shutdown().await {
        // The old engine is gone all the same. Its claim may have to expire.
        tracing::warn!(%error, "the old engine didn't end cleanly");
    }
    let next = prepared.take_over().await?;
    // Connect clients to next.endpoint() or next.service_override().
    Ok(next)
}
```

**Call `take_over` also if the shutdown reports an error.** The old engine has ended
either way, and returning the error instead would leave the program without an engine.
The takeover may only have to wait longer, as described below. A shutdown also waits
for the purge of a run, or a batch reset that copies a history, if one is under way. If
that run or history is large, the shutdown may miss its 30 seconds.

Cargo builds the two releases of `tokeira-engine` under separate names, here
`old_engine` and `new_engine`. Each has its own types. An old `TemporalEndpoint`
continues to answer UNAVAILABLE after shutdown. Reconnect clients to the new
engine and attach any listener again. With custom CHASM libraries, register them
on the new release's builder and call `EngineBuilder::prepare_successor`.

**The claim in the store admits at most one engine.** An ordinary
`Engine::start_with_embedded_config` tries once and reports `OwnerLeaseHeld` if the
other engine holds the claim, whichever starts first on a compatible store.
`take_over` waits without a time limit. **Awaiting it before shutting down an
engine of 0.9.1 waits forever.** That release cannot be asked to hand over. The
wait has no end either if the old engine is of the same release, which is never
asked, or if its host doesn't listen for the request. Shut the old engine down first.
A prepared engine's `holder().await?` reports the current owner's id if there is
one. The answer reserves nothing. To withdraw, call `close().await?` or drop
the preparation to close the pool in the background.

**Preparing never creates a cluster.** The engine to replace has one. If the
descriptor file of a managed cluster is missing, or names no cluster yet,
`prepare_successor` returns `ManagedClusterMissing` with the file's path. For a new
store call `Engine::start_with_embedded_config`. That creates a cluster if the
descriptor file is missing, so check the path: a mistyped one makes a new and
empty cluster too.

For later upgrades a successor can ask an older holder that supports handover.
The host can await `old.handover_requested()` for the requester's id and then
call `old.shutdown()`. The request counts only after the old engine has tried
each shard once. Cancelling the wait and calling again is safe. The engine keeps
serving until its host acts and never takes the store back after shutdown.
If nobody follows, the host starts an engine again. An engine that has lost its claim
gets no more requests. Its endpoint's `is_shutdown` says so.

**The gap lasts from shutdown until the first shard answers.** Preparation
connects and warms the pool, checks the store and prepares missing schema
objects within `startup_timeout_ms`. It takes no ownership or shard lease and
leaves a served store's recorded migrations alone. Schema changes can briefly
delay calls to the old engine. An empty store follows normal initialization.
Shutdown of the DSQL engine has 30 seconds. This release ends waiting polls
immediately and allows other calls 5 seconds within that time. Log its error.
If a failed or interrupted shutdown left the claim held, it expires up to
60 seconds after the last renewal. The new owner then waits five more minutes.

After acquisition, `take_over` has a fresh `startup_timeout_ms` for building,
excluding that five-minute wait. If the build fails before recording, it ends
and gives up the claim. The host can start the previous release again. A
recording already in progress can outlast the budget by 30 seconds. If its
outcome is unknown, or the call fails because the claim is lost, check the log and
the store before choosing the release to restart. **Once recorded, 0.9.1 cannot
start again on that store.** Each release refuses a store marked with a newer data
version. A start or a preparation of this one then returns `SchemaIncompatible`, and
a takeover that is already prepared returns `NewerDataVersion`, also while it waits.

**A store that doesn't answer makes both the call and the gap longer.** Ending the
build and giving everything back come on top of the budget. They usually take a
moment, and nearly three minutes if the store has stopped answering. An unanswered
attempt to take the claim is repeated once, and then the call returns the error. In
both cases the claim may be left behind, and also if a statement is still running
after 30 seconds. It then has to expire, which takes up to 60 seconds, and the next
engine of either release waits five more minutes.

`take_over` returns after recording, before waiting for recovery. An ordinary
start waits for each shard to be tried once or for the remaining startup time
to run out. Recovery runs ten shards at a time and can take longer with more
open runs. A call for an unrecovered shard gets UNAVAILABLE and SDK clients
retry it. A failed shard is tried again every 5 seconds while the others serve.

Dropping the takeover future stops the wait. Keep the Tokio runtime alive
while cleanup finishes. A take or recording already sent can still commit.
The worker releases its claim or shuts down an engine that finished as the
host stopped waiting. A stop during the five-minute wait leaves the claim
to expire so the next engine must also wait for old writes.

**Budget for both engines.** In one process they share the open file limit,
metrics recorder and tracing subscriber. Both write into the same metric
series while active. Allow twice the usual database connections until the
old pool closes. For a managed cluster both engines read the same descriptor
file. There is no file lock to coordinate them.

## Contracts

- `Engine::embedded()` and `Engine::start_with_config()` are in-memory-storage
  entry points that bind nothing; every `Engine::start*` path binds nothing.
- `Engine::listen` is the only bind. It serves the engine's own routes, so
  authorization, namespaces, task queues, and storage ownership are shared with
  the in-process endpoint; a failed bind leaves the engine unchanged.
- `Engine::start_with_embedded_config()` is the explicit boundary for managed
  or existing Aurora DSQL storage; durable modes do not silently downgrade.
- A failed embedded start returns `EmbeddedEngineStartError`, which is
  non-exhaustive. It names an owner or schema-migration lease another process
  holds, with the holder and expiry; a migration the validate-only policy
  requires; an incompatible schema, such as that of a later release; a store that a
  later release writes to during the start or the wait; a claim that belongs to
  another cluster; a successor's descriptor file that is missing or names no cluster;
  an expired owner's quiescence that would outlast the startup budget; and a spent
  startup budget. Any other failure returns `Phase` and logs its outermost cause once
  at error level, redacted. If the claim couldn't be taken, the log also has the
  reason, without the database's own text.
- An embedded start on DSQL that fails, or whose budget is spent, before it
  records its release's migrations leaves the store open to the release before.
  The recording is its last step that can fail. It may outlast the budget by 30
  seconds, and if the store still hasn't answered by then, the log says that
  nobody knows whether the migrations are recorded.
- An ordinary start whose budget is spent doesn't give its claim on the cluster back,
  because one of its statements may still commit. The next start, also one of the
  release before, is refused for up to 60 seconds and then waits five minutes. So
  set `startup_timeout_ms` well above five minutes. With less, each new try fails
  as well and leaves another claim behind. The default is 15 minutes.
- After recording, an ordinary start returns as soon as each shard has been
  tried once, or when the budget is spent, and one warning names the shards that
  don't answer yet. They are tried again every 5 seconds. Until then a call for
  one gets UNAVAILABLE, and SDK clients try again. When every shard answers, the
  engine records that the upgrade is finished.
- Endpoint clones reject new calls once engine shutdown has begun, and attached
  listeners take no more connections. Calls that only wait, such as a worker's
  poll, are answered at once as at the end of their own time. Other open calls
  get 5 seconds; those that are left are dropped and reported as `RpcDrain`. A clone
  that the host keeps, also one inside an SDK client, keeps the engine's memory after
  shutdown, until it is dropped.
- A namespace deletion and a batch operation go on after the call that began them.
  They end with the engine too, once the write or call that they are making is
  done. The next engine on the store goes on with the deletion.
- Graceful shutdown then coordinates runtime tasks, leases, ownership, and
  connections, all within 30 seconds. Any configured final in-memory snapshot
  gets 30 more. One that isn't written by then is reported as `Snapshot` and called
  off, and the one before it stays in place. The same goes for a host that drops the
  engine or stops waiting for its shutdown. There is one exception: if the write had
  got as far as its last step, which renames the finished file, that rename can still
  replace the file later.
- Transport choice does not create a second implementation of workflow,
  schedule, standalone-activity, or visibility behaviour.
- `TokeiradHandle::start_in_memory_with_transport` starts a node on a store, a
  network and a clock that its caller supplies, as a simulation does. The caller
  chooses its `node_id` as well, and every id that the node draws follows from
  it. No two starts may have the same one: a `node_id` that is used again hands
  out the same run ids again, and on one store those runs collide.

## It does not own

The crate does not define public wire types, compatibility policy, state-machine
rules, repository semantics, or projection queries. Changes to those contracts
belong in their owning crates.

## Pointers

- [Crate root](../../crates/tokeira-engine/src/lib.rs)
- [Embedded Tokeira](../../README.md#embedded-tokeira)
- [Architecture overview](../architecture/000-overview.md)
- [Configuration](config.md)
- [Managed DSQL](managed-dsql.md)
