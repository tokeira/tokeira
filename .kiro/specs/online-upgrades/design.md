# Design Document

## Overview

A store moves to a new release while its processes are replaced. The new release's processes do the work; there is no
upgrade command. One rule makes it safe: **a shard moves to the new release once and never back.**

The parts, and what each one is for:

1. **A mark on the lease row** keeps every older node off a moved shard, whatever an old controller or a late node does.
2. **The controller** moves the shards, and starts only when enough new nodes are running to carry them.
3. **The schema grows early and its ledger rows come last.** Older nodes can restart until the first shard moves.
4. **New run data goes into sections that 0.9.1 skips.** Old nodes can still read a moved run, which they need for work
   between shards and for task discovery.
5. **Data that every node shares keeps its 0.9.1 form** until two facts in the store say that no old node is left.
6. **Visibility is rebuilt in the background** after the last shard has moved.
7. **A process running alone** can't use the first two parts. Its successor prepares beside it and waits for its claim.

A fleet keeps answering, except for each shard during its own move. A process running alone and an embedded engine have
a gap of about 1 to 3 minutes when they leave 0.9.x (Requirement 15).

What is stated here about 0.9.1 and about the campaign branch comes from reading the code, not from running an upgrade.
"Facts a Task Must Establish" lists what isn't proven yet and which task proves it.

## Dependencies and Non-Goals

**Needs:**

- **`controller-silent-node`**, so that a lost node's shards are offered again once their leases lapse, about 35 seconds
  after its last renewal. 0.9.1's controller never offers them.
- **`bundle-lease-fence`** and **`single-node-claim`**: the epoch fence, the claim and its waits.
- **`bounded-visibility-apply`**, whose recovery and ordered-word steps become the background pass.
- **1.32's durable schedules and batch operations**, so that schedules created on 1.32 survive its restarts.

**Non-goals:**

- **A way back after the first move.** Only a backup brings 0.9.x back.
- **Copying schedules or batch operations** from a 0.9.x process.
- **Removing the acquisition sweep.** `durable-deadlines-immediate-serving` does that. Until it lands, each move costs a
  sweep that grows with the shard's runs.
- **Upgrading from releases before 0.9.0.** Such a store goes to 0.9.1 first.
- **A new dependency, a kernel change, dynamic configuration or a system workflow.**

### Where this departs from the repository's rules

AGENTS.md §13 says that converting stored data is "an operator-run migration — plan, confirm, apply (§4) — never work
inside server start", and that "no upgrade stops it". This design departs in three places. That rule's text needs the
owner's decision before the work that relies on them merges:

| Departure | Why |
|---|---|
| A starting node adds tables and columns | It only adds, takes no time that grows with stored data, and writes nothing that an older release refuses |
| The visibility pass runs by itself, with no plan and confirmation | It runs behind live traffic, invents nothing, and no start waits for it. `repair`, which changes a run that the pass couldn't resolve, keeps plan and apply |
| A process running alone has a gap | 0.9.x can't hand over, and two processes can't share the store |

## Architecture

### A fleet's upgrade

```mermaid
sequenceDiagram
    participant Op as Operator
    participant C as 1.32 controllers
    participant O as Old nodes
    participant N as New nodes
    participant S as Store
    Op->>C: replace the controllers
    O->>C: reconnect, within 30 s
    Note over C,O: Placement as before. Run data hasn't changed
    Op->>N: start as many new nodes as old ones
    N->>S: prepare the migrations, not in the ledger
    N->>C: ask for the data version, then register
    C->>S: sightings: old and new nodes
    Note over N: Not ready until there are enough new nodes, then ready
    Note over C: 30 s later the move begins
    N->>S: record the ledger rows (point of no return)
    loop each shard, ten at once on each new node
        C->>O: give up this shard
        C->>N: take this shard
        N->>S: marked lease, new epoch, then the sweep
        C-->>O: new route
    end
    N-->>Op: every shard has moved, remove the old nodes
    Op->>O: stop
    C->>S: finished: all leases marked, no old node for 60 s
    N->>N: shared data takes its new forms, within 5 s
```

**Any order is safe. Controllers first is the order that keeps answering.** The lease rows hold the progress, so a
restart of any controller or node in the middle loses nothing.

### Why a shard can't go back

0.9.1 takes a lease when `owner IS NULL OR lease_expiry <= now`. A marked row always has an owner and an expiry in the
far future, so that test fails. Refresh, renewal and release each name an owner, and the owner of a marked lease is a
node of 1.32 with a random id. That leaves two ways round, and each is closed elsewhere:

- **An old controller** offers only shards without an owner. A marked shard always has one.
- **An old process running alone** reads each lease's owner and epoch when it starts, and releases the lease with them.
  It doesn't get that far: the ledger rows are recorded before the first mark, and it checks the ledger first and
  refuses.

An old fleet node that held the shard until a moment ago may still try to write. Its write names the epoch from before
the take, and the fence refuses it, as it does for any lost shard today.

### What old nodes meet during the move

| Path on an old node | With a moved run |
|---|---|
| A call with an ownership check | UNAVAILABLE, and the client retries |
| A call without one: activity options, pause and reset, replies by ID, workflow options | It reads the run, then ABORTED on the write. Nothing is written |
| A worker's reply to a workflow task, and task offers and starts between nodes | Forwarded to the owner, in messages that haven't changed |
| Workflow and activity task discovery | It reads the state, which it can decode, and offers the task |
| Accepting or sending work between shards | It works when the state and the one history batch can be read. Otherwise the work waits and is tried again |
| A history read, when the node has no route or an old one | INTERNAL if the page holds a new history form. The controller's open route stream keeps this to the first 30 seconds after the controllers are replaced |
| A scheduled start from its own memory | It fails and that occurrence is lost, as it is today for a workflow on another node's shard |

### A process running alone

```mermaid
sequenceDiagram
    participant P as Old process (0.9.x)
    participant X as Successor (1.32)
    participant S as Store
    X->>S: prepare the migrations, not in the ledger
    X->>X: warm up, listen, ready, answer UNAVAILABLE
    X->>S: try the claim every 250 ms
    Note over P: Told to stop. Closes its listener
    Note over P,X: The gap begins
    P->>P: wait for open requests, up to 60 s, then drain
    P->>S: release the claim
    X->>S: take the claim, record the ledger rows, take the leases
    loop each shard, ten at once
        X->>S: sweep
        Note over X: this shard answers
    end
```

The successor listens before the old process stops, because many platforms stop the old process only when the new one is
ready. Until its shards are recovered it answers UNAVAILABLE. A client that a load balancer sends to it early retries,
and reaches the old process or waits.

## Components and Interfaces

### 1. Data version (`crates/tokeira-types/src/data_version.rs`)

```rust
/// Raised by a release that stores something the release before it can't read,
/// or that adds a migration. 0.9.x has none, which every reader takes as 0.
pub const DATA_VERSION: DataVersion = DataVersion(1);
```

It isn't the release number, so patch releases that store nothing new can be mixed and taken back. `tokeira-types` is
already a dependency of the storage, runtime, controller and engine crates.

### 2. The marked lease (`crates/tokeira-storage/src/dsql/run_repository/leases.rs`)

Two nullable columns, `held_until` and `data_version`, join `shard_lease`. All of 1.32's statements write both, and
`lease_expiry` gets the constant `FAR_EXPIRY`, 1 January 2200. It is a real date and not `infinity`, because 0.9.1 reads
the column into its own time type.

```sql
-- Take: a free or lapsed lease, whoever wrote it, of this data version or an older one.
UPDATE shard_lease
SET owner = $2, epoch = epoch + 1, lease_expiry = $far, held_until = $3, data_version = $4, node_endpoint = $5
WHERE shard_id = $1
  AND COALESCE(data_version, 0) <= $4
  AND (owner IS NULL OR COALESCE(held_until, lease_expiry) <= $6)
RETURNING epoch;

-- Release: the owner stays, so that 0.9.1's `owner IS NULL` never matches.
UPDATE shard_lease
SET epoch = epoch + 1, held_until = $4
WHERE shard_id = $1 AND owner = $2 AND epoch = $3
RETURNING epoch;
```

- The first insert of a row, the refresh and the renewal write the same columns. Renewal changes only `held_until` and
  the endpoint.
- `BundleLease` gets `data_version` and one accessor for the expiry, `COALESCE(held_until, lease_expiry)`. Every reader
  of `lease_expiry` uses it, the placement read in `crates/tokeira-storage/src/dsql/run_repository/placement.rs`
  included.
- The in-memory repository follows the same rules.
- **The autoscaler's leader lease** (`ShardId(u32::MAX)`) covers no run and isn't marked, so either release's autoscaler
  can take it. "Every shard" below means the store's shard count, without this row.
- **The commit fence doesn't change.** It reads owner and epoch.

### 3. The schema: prepare early, record last (`crates/tokeira-storage/src/dsql/migration.rs`)

```rust
/// Applies the missing migrations of a served store and notes each in
/// `prepared_migration`. Never writes the ledger. Runs under the migration lease.
pub async fn prepare(&self) -> Result<Prepared>;

/// Copies the prepared rows to `schema_version`, with this release's
/// `schema_compatibility` row, in one transaction. A repeat writes nothing.
pub async fn record_prepared(&self) -> Result<Recorded>;
```

- **When they run.** `prepare` runs when a fleet node, a successor, or an embedded engine with
  `DsqlMigrationPolicy::Automatic` starts, and in `tkr schema setup`. `record_prepared` runs before the first marked
  take: a fleet node calls it when its controller first offers it a shard, and a process running alone calls it once it
  holds the claim. The take itself refuses to mark a lease while the ledger lacks one of its migrations, so no caller
  can skip the step.
- **What a start accepts.** The start check gets a third answer, "current except for prepared migrations". A migration
  that is in neither table is applied. One whose checksum differs is refused, as today.
- **An empty store** is created as today, ledger included. The same step inserts the `store_upgrade` row that says data
  version 1 is finished.
- **The controller may run before any node has prepared.** It reads the new columns and tables only once
  `prepared_migration` shows them. Until then it places shards on old nodes as 0.9.1's controller does.
- **DSQL permits one schema change in a transaction**, so preparing isn't atomic. Each statement can be repeated safely,
  and a restart carries on.

### 4. What the store says about the upgrade (`crates/tokeira-storage/src/upgrade_view.rs`)

One read gives every decision below its input. The decisions are pure functions, so the property tests run them without
a store.

```rust
pub struct UpgradeView {
    pub shards: u32,
    /// Shards whose lease carries at least this release's data version.
    pub moved: u32,
    /// Live nodes, from the sightings and from unexpired unmarked leases.
    pub old_nodes: u32,
    pub new_nodes: u32,
    pub old_node_heard: Option<Timestamp>,
    pub finished: bool,
}

pub enum MoveStage { WaitingForNodes, Settling { since: Timestamp }, Moving, AllMoved, Finished }

/// `before` is the stage and the count of old nodes at the previous read.
pub fn stage(view: &UpgradeView, before: &StageSeen, now: Timestamp) -> MoveStage;
```

- The **controller** reads it on each placement pass, and at least every 250 milliseconds while shards are moving.
- A **node** reads it every 5 seconds, from its start until the upgrade is finished. It takes its readiness, its metrics
  and the switch of the shared forms from it. After that nothing reads it.
- **`Settling` lasts 30 seconds,** so that load balancers have added the new nodes before their first shard answers
  there. It ends early when a live old node goes away, because the platform is then already stopping them.
- **An old node counts even if no new controller hears it,** as long as it holds a lease. So a forgotten 0.9.1
  controller can't make the move begin with too few new nodes.

### 5. The controller (`crates/tokeira-controller`)

**Sightings.** On registration, and every 10 seconds, a controller writes one `node_sighting` row for each connected
node: its id, its data version, 0 if it gave none, and the store's time. The same write deletes rows older than a day.

**Placement.** `compute_desired_placement` becomes a function of the leases, the connected nodes and the stage:

| Stage | Placement |
|---|---|
| `WaitingForNodes`, `Settling` | Free shards go to old nodes, as 0.9.1 places them. New nodes get none |
| `Moving` | Free shards go to new nodes. Each new node with places free is given the next shards, fewest first, and their old owners are asked to give them up |
| `AllMoved`, `Finished` | Free shards go to new nodes, as today |

- **Places free.** A node recovers ten shards at once (`SHARDS_RECOVERED_AT_ONCE`,
  `crates/tokeira-runtime/src/recovery.rs`). A shard counts against them from the offer until the node reports that it
  serves it. Today's heartbeat lists a shard as owned before it is recovered, so 1.32's nodes also report which of their
  shards serve.
- **Two controllers.** Each asks only its own connected nodes to give up shards or to take them. If both offer one
  shard, only one take succeeds, and the other node drops the offer.
- **The pass** runs again when a heartbeat reports that a shard was given up, and at most 250 milliseconds later in any
  case while shards move. Otherwise it keeps its 5 seconds.

**Routes.** `subscribe_routing` keeps the stream open. It sends the snapshot, then each change at once. For a shard
between owners it names the next owner. 0.9.1's client applies such updates already (`RoutingSnapshot::apply_delta`,
`crates/tokeira-types/src/routing.rs`), so its nodes learn each move without a change to them.

**Messages** (`proto/tokeira/internal/controller/v1/controller.proto`), all additions that 0.9.1 ignores:

- `rpc DescribeController(DescribeControllerRequest) returns (DescribeControllerResponse)`, with the controller's
  `data_version`. 0.9.1 answers UNIMPLEMENTED;
- `RuntimeRegistration.data_version`;
- `DesiredPlacementDirective.data_version`, the sending controller's;
- `RuntimeHeartbeat.serving_bundles`.

### 6. The membership client of a node (`crates/tokeira-runtime/src/membership.rs`)

Before it registers, the client calls `DescribeController`. An answer below its own data version, or none, means
"controllers first": it doesn't register, tries again with the same back-off as a lost connection, and reports not
ready.

The check and the registration may reach different controllers behind one address. So an acquire directive without a
data version, or with a lower one, is refused whole, and the client closes the connection and starts again.

### 7. Readiness and the operator's view (`crates/tokeira-engine/src/observability.rs`)

| State of the store | `/readyz` of a new node | Reason it gives |
|---|---|---|
| Only older controllers answer | 503 | `waiting for controllers of this release` |
| Fewer live new nodes than old | 503 | `waiting for nodes: 1 of 3 on this release` |
| Settling, or moving | 200 | `moving: 12 of 32 shards on this release` |
| Every shard moved | 200 | `every shard has moved; the older nodes can be removed` |
| Finished, or no upgrade | 200 | as today |

- Metrics: `tokeira_upgrade_shards`, `tokeira_upgrade_shards_moved` and `tokeira_upgrade_finished`.
- One log line each for preparing, the point of no return, every shard moved, and finished.
- **An old node's readiness doesn't change.** It stays ready with no shards, so removing the old nodes is a step for the
  operator or the platform, once every shard has moved.

**What a platform costs that stops old nodes as soon as new ones are ready.** A stopping 0.9.1 node closes its listener
and goes on obeying the controller while its open requests last, up to 60 seconds with waiting workers. The move goes on
in that time. A shard still on the node when it exits waits for its lease to lapse, 30 seconds after its last renewal,
and is then taken and swept. That is what a crashed node costs, and no more.

### 8. Run data that older nodes can read (`crates/tokeira-storage/src/codec.rs`)

At the tip a run's state gets the envelope `TKW5` or `TKW6` when it holds data that 0.9.1 doesn't know. Those envelopes
stop an older release from rewriting a run and dropping that data. Here an older node can never write a moved run, so
they aren't needed, and no release has written them.

- The envelope is always `TKW4`. What `TKW5` and `TKW6` carry moves to optional state sections with tags that 0.9.1
  doesn't know.
- Children keep 0.9.1's layout, as at the tip.
- Values that have no 0.9.1 form are held back until the upgrade is finished (component 9). After that no old node reads
  anything.
- A buffered event of a new kind makes 0.9.1 refuse the state. A run buffers events only while a worker holds its
  workflow task, so the run then has no task row for an old node to discover. Work that an old node sends to the run in
  that time waits.
- History keeps `TKH3` for what `TKH2` can't hold. Old nodes read the history of a moved run only through an old route,
  or for the one batch that holds an event sent between shards.

**The test** copies 0.9.1's types and decoders for state, history and namespaces into
`crates/tokeira-storage/src/previous_release/`, under `#[cfg(test)]`, and reads everything 1.32 writes with them.

### 9. Shared data (`SharedForms`)

```rust
/// Which forms of shared data this process may write. It goes from `Previous`
/// to `Current` once, when the store says that the upgrade is finished.
pub enum SharedForms { Previous, Current }
```

| Data | While `Previous` |
|---|---|
| Namespace documents | version 1, through the encoder that still exists |
| `DeprecateNamespace`, and an update to the deprecated state | UNAVAILABLE: a version 1 document can't hold the state |
| A standalone activity with a start delay | UNAVAILABLE: an old node would start it at once, because every node works on every standalone activity |
| `RemoveSearchAttributes` | UNAVAILABLE |
| A one-time versioning override | UNAVAILABLE |
| A workflow task failure with the cause that a worker reports | recorded with the cause that 0.9.1 records |
| Search attribute additions, worker deployments, Nexus endpoints, messages between nodes | as `Current`: 0.9.1 reads them |
| Schedules, batch operations and standalone activities that a client starts on 1.32 | to be settled by task 3.4. If 0.9.1's loops over all stored executions, or its start, can't pass over what 1.32 stores for them, the call waits like the ones above |

**Finished** is one row, `store_upgrade(data_version, finished_at)`, inserted if absent. A controller that has been
running for 60 seconds inserts it when both facts hold: every shard is marked, and `old_node_heard` is at least 60
seconds ago. The 60 seconds of its own are needed because old nodes take up to 30 seconds to reconnect to a new
controller. A process running alone inserts it when it holds the claim and every shard.

**What this can't see** is an old node that is cut off from every new controller and owns no shard, but still reaches
the store. It could start a delayed standalone activity early, or fail to list namespaces. It can't change a run. The
runbook has the operator check that no old process is left.

### 10. Answers that clients can retry (`crates/tokeira-edge`, `crates/tokeira-runtime`)

- **Ownership first.** `command_home` and the reads check that the node owns the shard before they load the run. The
  calls that have no such check today get one.
- **A form that isn't known** becomes a typed storage error, `UnknownStoredForm`, and the edge answers UNAVAILABLE.
  Corrupt bytes stay an internal error.
- **No route** in a fleet means UNAVAILABLE. A process running alone owns every shard and answers itself.

These help the upgrade after 1.32. In the upgrade to 1.32 the old nodes are 0.9.1's, and what they answer can't change.

### 11. Work between shards (`crates/tokeira-runtime/src/outbound/driver.rs`)

Nothing about delivery changes: the stored work, its retries and its receipts are today's. One addition: when a node
sees the stage become `AllMoved`, it makes every waiting item of its shards due, spread over 5 seconds. Without it an
item could wait out a retry interval of up to 64 seconds after nothing stands in its way.

### 12. Visibility (`crates/tokeira-projection/src/dsql_upgrade.rs`)

- The start check goes. The projector writes complete entries, ordered words included, from its first write. 0.9.1's
  queries don't read the word rows.
- While the marker is incomplete, the query compiler uses 0.9.1's Text matching. When it completes, each node switches
  within 5 seconds.
- **The pass waits until every shard is marked.** Until then an old node can own a partition of the projection and
  publish a run again without the words.
- The pass runs on the owner of shard 0. For each published run it recovers a missing Text value and writes the words,
  with the steps of the stopped upgrade, in the `Projection` connection class. It advances its position in the marker
  row by compare-and-swap. Before it writes, it checks the run's published version again, and leaves a newer one alone.
- A run whose value can't be recovered gets a row in `visibility_unresolved`. A later publication or a `repair` deletes
  it.
- Between the start of the move and the end of the pass, `IS NULL` on an empty Text attribute can answer differently on
  an old and a new node. Other answers are the same.

### 13. A process running alone (`crates/tokeira-engine/src/node_claim.rs`)

- **`[runtime] successor = true`**, or `Engine::prepare_successor` in an embedded host, says "wait for the process that
  holds the claim". Without it, a held claim refuses after the acquire window, as today. The setting is a fixed choice
  at start, not dynamic configuration.
- **Preparing** connects, checks and prepares the schema, warms the connections and binds the listener. It takes
  nothing.
- **Waiting** tries the claim every 250 milliseconds with one single-row statement, and logs the holder every 10
  seconds.
- **Taking over** takes the claim, records the ledger rows, takes the leases, recovers ten shards at once and admits
  each shard as it is recovered. It frees each lease by the owner and epoch that it reads, as today, because holding the
  claim shows that their owner has stopped. Then it takes the lease, marked. A claim that expired without a release
  keeps today's 5 minutes before anything is admitted. 0.9.1 writes to runs without checking its claim, so nothing
  shorter is safe.
- **The handover from 1.32 on.** The successor writes its id into `handover_requested_by` on the claim row. The holder
  sees it on its next renewal, ends its open polls with an empty answer, drains for at most 5 seconds and releases the
  claim. A process that is told to stop does the same, successor or not.

### 14. The conversions that go

The conversions for stores from before 0.7.0 go: the placement conversion, the CHASM pointer backfill and its fallback
read, the outbound cutover with its command, and the visibility attribute copy. The start check reads their four markers
instead, and refuses a store on which one is incomplete.

### 15. The upgrade after 1.32

The next release that changes stored data raises `DATA_VERSION` to 2 and follows the same path. The marks hold a number,
so 1.32's own take refuses a lease marked 2. Its nodes answer UNAVAILABLE where 0.9.1 answers INTERNAL, and hand over
when they run alone. A release that removes the acquisition sweep also needs a background conversion of older work rows,
because then no take rebuilds them. That conversion belongs to that release's spec.

## Data Models

| Object | Change | Written by |
|---|---|---|
| `shard_lease.held_until timestamptz`, `shard_lease.data_version integer` | nullable columns | every take, refresh, renewal and release of 1.32 |
| `prepared_migration(version integer primary key, name text, checksum text, prepared_at timestamptz)` | table | `prepare` |
| `node_sighting(node_id uuid primary key, data_version integer, heard_at timestamptz)` | table | controllers |
| `store_upgrade(data_version integer primary key, finished_at timestamptz)` | table | a controller, or a process running alone, once |
| `tokeira_control_lease.handover_requested_by text` | nullable column | a successor |
| `visibility_unresolved(namespace_id, workflow_id, run_id, published_version, reason)`, keyed by run | table | the visibility pass |

`prepare` creates `prepared_migration` itself, outside the numbered migrations, because nothing can be noted in it
before it exists. All the others are numbered after V136 and after any that the 1.32 lanes add first. None of them
builds an index over rows that exist. The position of the visibility pass uses its marker row.

## Feature Interactions

- **Autoscaling.** The operator stops the autoscaler before the upgrade and starts 1.32's after it, because the
  autoscaler picks nodes to remove without knowing the stage. If that is forgotten, a node that it removes in the middle
  costs what any stopped node costs.
- **Draining.** A new node that drains during the move gives its shards to other new nodes. An old one gives its shards
  to new nodes once the move has begun.
- **Continue-as-new, retries and resets** stay on the run's shard. A child on another shard is work between shards.
- **Standalone activities** run on whichever node reaches them first, old or new, and keep their 0.9.1 form until
  finished.
- **Schedules and batch operations.** 1.32 stores its own durably from the start. Those of 0.9.x stay in its processes
  until they stop. Creating the schedules on 1.32 before that would start each action twice.
- **Admission.** Preparing, the pass and the sweeps run in the connection classes they use today.
- **Embedded engine.** It is a process running alone. Its host makes the two calls of Requirement 15, and the gap is the
  time between the old engine's shutdown call and `take_over`'s first recovered shard.

## Correctness Properties

### Property 1: No statement of 0.9.1 takes a marked lease

*For any* sequence of 1.32's takes, refreshes, renewals and releases on a lease, with 0.9.1's insert, take, refresh,
renewal and release statements between them in any order and at any time, no 0.9.1 statement that names an owner other
than the marked lease's own changes a marked row. The row's data version never falls.

**Validates: Requirements 2.1, 2.2, 2.3, 2.6, 2.7, 2.8**

### Property 2: No commit from an old node lands on a moved run

*For any* interleaving of an old owner's commits with a 1.32 node's take of the same shard, every commit that succeeds
under the old epoch is before the take, and none is after it.

**Validates: Requirements 2.4, 2.5**

### Property 3: The ledger is complete before the first mark

*For any* number of nodes that prepare, record and take leases together, interrupted at any point, no lease is marked
while the ledger lacks a migration of that release. The ledger ends with the rows that one uninterrupted node writes.
0.9.1's own check accepts the store until the rows are recorded, and refuses it from then on.

**Validates: Requirements 3.1, 3.2, 3.3, 3.4, 4.3, 4.4**

### Property 4: Preparing the schema carries on where it stopped

*For any* interruption point and any number of processes, every migration is applied, each is noted once with its
checksum, and a store that was empty ends as one created by the release.

**Validates: Requirements 4.1, 4.2, 4.5, 4.9**

### Property 5: 0.9.1 reads every state that 1.32 writes before the upgrade is finished

*For any* run state that the kernel can reach with `SharedForms::Previous`, 0.9.1's decoder reads the stored bytes,
skips every section it doesn't know and returns the state without them. The one exception is a state with a buffered
event of a new kind, and such a state derives no workflow task row.

**Validates: Requirements 9.1, 9.2, 9.3**

### Property 6: Shared data keeps its older form until both facts hold

*For any* interleaving of takes, sightings, controller restarts and writes of shared data, no write of a new form, and
no accepted call from the list, comes before a time at which every shard was marked and no old node had been heard from
for 60 seconds. The finished record is written once and never withdrawn. 0.9.1's decoders read every shared value
written before it.

**Validates: Requirements 12.1, 12.2, 12.3, 12.4, 12.5, 12.6, 12.8**

### Property 7: Work between shards is late, and never lost or doubled

*For any* graph of runs, any order in which their shards move, and any choice of forms that an old node can't read,
every child start, child result, signal and cancel takes effect exactly once. Once both shards have moved, it does so
within 5 seconds.

**Validates: Requirements 10.1, 10.2, 10.3**

### Property 8: Shards move one way, whichever controllers run

*For any* number of controllers, each connected to any part of the nodes, and any order of registrations, losses,
restarts and lapsed leases, no new node is offered a shard before the move has begun, and no old node is offered one
after it. An old node is asked to give up a shard only for a new node with a place free. Every shard ends on a new node
if one stays alive.

**Validates: Requirements 5.1, 5.3, 5.4, 5.5, 5.6, 5.7, 5.8, 5.9**

### Property 9: A new node takes nothing from an older controller

*For any* mix of older and new controllers behind one address, and any reconnects among them, a new node takes a shard
only from a directive that carries its own data version or a higher one.

**Validates: Requirements 6.1, 6.2, 6.3, 6.4**

### Property 10: Routes always name someone during the move

*For any* order of moves, a route cache that applies the controller's stream with 0.9.1's rules holds, for every shard,
its owner or its next owner, and never a node that has given it up.

**Validates: Requirements 7.4, 7.5**

### Property 11: Readiness follows the stage

*For any* sequence of views of the store, a new node is not ready exactly while only older controllers answer, or while
there are fewer live new nodes than old and no lease is marked. Every answer during an upgrade names what is awaited.

**Validates: Requirements 7.1, 7.2, 7.6, 8.2**

### Property 12: Ownership is checked before the run is read

*For any* call that names a run, and any stored bytes, a fleet node that doesn't own the run's shard answers UNAVAILABLE
without reading the run. A node that meets a form it doesn't know answers UNAVAILABLE and writes nothing.

**Validates: Requirements 11.1, 11.2, 11.3, 11.4**

### Property 13: Text matches as 0.9.1 does until the pass is done

*For any* predicate compiled while the marker is incomplete, the matches equal those of 0.9.1's compiler on the same
rows, whichever release published them.

**Validates: Requirements 13.2, 13.3, 13.8**

### Property 14: The visibility pass converges without inventing

*For any* interleaving of publications, owner changes and crashes with the pass, every published run ends complete at
its published version or recorded as unresolved, and no value comes from anything but verified evidence. The marker
completes only after every run has been reached.

**Validates: Requirements 13.4, 13.5, 13.6, 13.7, 14.1, 14.2, 14.4**

### Property 15: One process admits work at a time

*For any* timing of a request, a stop, a kill, a renewal and an expiry, between a 0.9.1 process and a successor or
between two of 1.32's, no two processes admit work at one time. No commit of the earlier process lands after the later
one's first take.

**Validates: Requirements 15.2, 15.3, 15.5, 15.6, 15.7, 16.1, 16.2, 16.3**

### Property 16: A store that can't be upgraded is refused without a write

*For any* ledger, markers and finished records, a start goes on exactly when the store is empty, or its schema is at
least V136, all four markers are complete and the upgrade before this release's is finished. The number of reads doesn't
depend on the contents, and a refusal writes nothing.

**Validates: Requirements 1.3, 18.2, 18.3, 19.4**

### Property 17: A take leaves 1.32's work rows

*For any* run state that 0.9.1 can write, with the work rows that 0.9.1 derives from it, the acquisition sweep leaves
exactly the rows that 1.32 derives.

**Validates: Requirements 9.5, 9.6**

## Error Handling

| Condition | Internal handling | External effect |
|---|---|---|
| A new node reaches only older controllers | Doesn't register, asks again | Not ready: `waiting for controllers of this release` |
| Fewer new nodes than old | No shard moves | New nodes not ready, with both counts. Old nodes serve |
| An acquire directive without a data version | Refused whole, connection closed | None |
| A schema statement conflicts with live transactions | DSQL answers 40001. Both sides retry | A short burst of retries |
| Preparing is interrupted | The next process carries on | Not ready, or not started, until it is done |
| A prepared migration's checksum differs | Start refuses | Names the migration. The old release serves |
| The ledger can't be recorded | The take fails and is offered again | The shard waits if its old owner has already given it up |
| 0.9.x starts after the point of no return | Its own check refuses `FutureSchema` | It says that a later release migrated the store |
| The last new node is lost in the middle | Its shards stay marked and are offered to the next new node | Those shards answer nothing until one registers |
| An old node can't read what a delivery needs | The item stays and is retried | The effect is late |
| A call that shared data can't take yet | Refused before any write | UNAVAILABLE: the upgrade isn't finished |
| The visibility pass can't recover a value | The run is recorded as unresolved | That run misses Text matches until it changes or is repaired |
| A successor's old process never stops | It waits and says for whom | The old process keeps serving |
| The old process is killed | The claim expires after 60 seconds, then the 5 minutes run | The service is silent for about 6 to 8 minutes |
| A process running alone is started on a fleet's store | It takes every shard, as 0.9.x does | The fleet's nodes lose them. The runbook warns of it |
| A served store older than V136, or a marker incomplete | Start refuses, writing nothing | Says to upgrade through 0.9.1 first |

## Departures From Temporal v1.32.0

| Concern | Temporal v1.32.0 | Tokeira | Why |
|---|---|---|---|
| Schema change | A separate tool applies it (`tools/sql`), and servers accept a newer schema (`common/persistence/schema/version.go:9-31`) | The new servers add to the schema themselves, and the ledger is recorded at the first move | 0.9.1 refuses a newer ledger, and there is no command to forget |
| Old and new servers side by side | A server accepts a newer schema, so either release can own a shard | Shards move one way | 0.9.1 can't read all that 1.32 stores, and holding every form back would keep 1.32's features off |
| New forms of stored data | Switched on by dynamic config after a rollout (`common/dynamicconfig/constants.go:1888`) | Run data at once, shared data when the store shows that no old node is left | No dynamic config, and no step for the operator |
| Going back | An older server can run on the newer schema | Restore a backup, once the first shard has moved | Follows from moving one way |
| Moving visibility | Two stores, dual write and a read switch (`common/persistence/visibility/visibility_manager_dual.go`; `common/dynamicconfig/constants.go:60-73`) | One store, rebuilt in place behind a durable marker | Tokeira has one visibility store |
| One process with the store to itself | No such mode | A successor that waits for the claim, and a handover from 1.32 on | Two processes can't share it, so the gap is made short |

## Facts a Task Must Establish

This design relies on each of these. None is proven, and the task named here settles it before anything builds on it.

| What | Why it matters | Task |
|---|---|---|
| 0.9.1 reads `FAR_EXPIRY` without an error, in its placement read, its renewal loop and its start | A read that failed would stop the old nodes | 1.7 |
| 0.9.1's statements lose every race with a 1.32 take on DSQL | The one-way rule rests on it | 1.7 |
| A real 0.9.1 node follows moves over a route stream that stays open | Otherwise its routes are up to 30 seconds old | 2.8 |
| 0.9.1's serving nodes ride out schema changes on `shard_lease` and other busy tables | The schema grows beside them | 6.4 |
| How many migrations 1.32 adds and of what kind, and how long they take | A start waits for them | 6.4 |
| Every stored form that the 1.32 lanes have added is one that 0.9.1 reads or that this design holds back | A missed form stops old nodes' task discovery | 3.4 |
| 0.9.1's loops and its start pass over the schedules, batch operations and standalone activities that 1.32 stores | Every old node works through these, whoever owns the shards | 3.4 |
| 0.9.1 never writes the state behind the three differences in derived work rows | Otherwise a take could leave a wrong row | 3.5 |
| How long the visibility pass takes, and its effect on live traffic | It goes into the runbook | 7.7 |
| How long recovery takes on small stores | It is most of the gap of a process running alone | 8.7 |
| How a load balancer's timing fits the 30 seconds of settling, and what early stops of old nodes cost | Clients must reach the new nodes when the first shard moves | 10.3 |
| How the Java SDK treats INTERNAL on a history read | It goes into the runbook. Go's treats it as permanent and the Rust core retries it | 10.3 |

## Testing Strategy

- **Property-based tests** (`proptest`), each tagged `// Feature: online-upgrades, Property N`:
  - Properties 1 to 4 and 16 in `crates/tokeira-storage`, against a model of the lease rows and the ledger that runs
    0.9.1's statements as well as 1.32's;
  - Properties 5, 6 and 17 there and in `crates/tokeira-runtime`, over states that the kernel generates, with 0.9.1's
    copied decoders;
  - Properties 8 and 10 in `crates/tokeira-controller`, over the pure placement function;
  - Properties 7, 9, 11 and 15 in `crates/tokeira-runtime` and `crates/tokeira-engine`, with the in-memory store and a
    paused clock;
  - Property 12 in `crates/tokeira-edge`;
  - Properties 13 and 14 in `crates/tokeira-projection`.
- **Model check.** `spec/tla/31_one_way_lease.tla` models takes, renewals, releases, fenced writes and starts of both
  releases, with the ledger. Negative configurations show what breaks when a release clears the owner, when the expiry
  isn't far ahead, and when the mark comes before the ledger rows.
- **Live DSQL runs,** each on throwaway clusters that are deleted afterwards:
  - old and new lease statements racing (group 1);
  - schema changes beside serving `v0.9.1` nodes (group 6);
  - the visibility pass on 100,000 runs (group 7);
  - a handover from a `v0.9.1` process (group 8);
  - the whole upgrade of a fleet from `v0.9.1` (group 10).
- **Simulation.** A turmoil scenario runs two controllers, three old and three new nodes with lost and restarted ones,
  and checks Properties 2, 7 and 8 end to end.
- **The previous release's decoders** stay in the test suite. When a release is cut, its own are copied in, for the next
  upgrade (Requirement 19).

## Specs and Documentation This Changes

- **`docs/operations/upgrades.md`** (new). The steps for a fleet and for a process running alone. For each: what stops
  answering, for how long, whether that grows with stored data, what refuses and why, and measured times. It starts with
  what doesn't survive, 0.9.x's schedules and running batch operations, and with the way back.
- **`docs/operations/visibility-upgrade.md`:** the background pass, `status` and `repair`.
- **`docs/operations/outbound-recovery-cutover.md`:** removed.
- **`docs/architecture/035-placement-and-membership.md`, `037-dynamic-placement.md` and
  `090-failover-and-recovery.md`:** the data version, the one-way move and pushed routes.
- **`docs/architecture/050-dsql-storage.md`:** marked leases, prepared migrations and shared forms.
- **`crates/tokeira-storage/AGENTS.md`:** migrations only add, the ledger is recorded at the first move, and a new part
  of a run's state is a section.
- **AGENTS.md §13:** needs the owner's decision, as "Where this departs from the repository's rules" says. No task edits
  it.
- **Specs:**
  - `bundle-lease-fence` and `shard-placement-membership`: the mark, the data version and the one-way move;
  - `distributed-schema-startup-check` and `managed-embedded-dsql-schema-bootstrap`: listener nodes prepare, and the
    ledger comes later;
  - `single-node-claim` and `managed-embedded-dsql`: the successor and the handover;
  - `bounded-visibility-apply`: the stopped upgrade and the copy retire;
  - `outbound-dispatch-recovery`: its cutover retires;
  - `durable-deadlines-immediate-serving`: its conversion ships in a release after 1.32 and follows this path.
