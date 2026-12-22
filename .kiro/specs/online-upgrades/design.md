# Design Document

## Overview

A store moves to a new release while its processes are replaced. The new release's processes do the work; there is no
upgrade command. One rule makes it safe: **a shard moves to the new release once and never back.**

The parts, and what each one is for:

1. **A mark on the lease row** keeps every older node off a moved shard, whatever an old controller or a late node does.
   A mark on the two ownership claims keeps out an older process running alone.
2. **The controllers** move the shards, and start only when enough new nodes are running to carry them. A new node takes
   up to ten side by side, and an old node is asked for a shard only when a new node has a place for it. Nobody is asked
   while a shard is failing.
3. **The schema grows early and its ledger rows come last.** Older nodes can restart until the first shard moves.
4. **New run data goes into sections that 0.9.1 skips.** Old nodes can still read a moved run, which they need for work
   between shards and for task discovery.
5. **Data that every node shares keeps its 0.9.1 form** until two facts in the store say that no old node is left. Until
   then a few calls are refused with an answer that clients retry (Requirement 12.6).
6. **Visibility is rebuilt in the background** after the last shard has moved.
7. **A process running alone** has nobody to move its shards to. Its successor prepares beside it and waits for its
   claim.

A fleet keeps answering, except for each shard during its own move. A process running alone and an embedded engine have
a gap of about 1 to 3 minutes when they leave 0.9.x (Requirement 15).

What is stated here about 0.9.1 and about the campaign branch comes from reading the code, not from running an upgrade.
"Facts a Task Must Establish" lists what isn't proven yet and which task proves it.

## Dependencies and Non-Goals

**Needs:**

- **`controller-silent-node`**, so that a lost node's shards are offered again once their leases lapse, about 35 seconds
  after its last renewal. 0.9.1's controller never offers them. The first task of group 2 brings it into the 1.32 line.
- **`bundle-lease-fence`** and **`single-node-claim`**: the epoch fence, the claim and its waits.
- **`bounded-visibility-apply`**, whose recovery and ordered-word steps become the background pass.
- **1.32's durable schedules and batch operations**, so that schedules created on 1.32 survive its restarts. Each has
  SQL tables of its own. Batch operations take V137 and V138, and schedules the versions after V138.

**Non-goals:**

- **A way back after the first move.** Only a backup brings 0.9.x back.
- **Copying schedules or batch operations** from a 0.9.x process.
- **Removing the acquisition sweep.** `durable-deadlines-immediate-serving` does that. Until it lands, each move costs a
  sweep that grows with the shard's runs.
- **Upgrading from releases before 0.9.0.** Such a store goes to 0.9.1 first.
- **A new dependency, a kernel change, dynamic configuration or a system workflow.**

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
    O->>C: reconnect, within 30 s of the old controller's end
    Note over C,O: Placement as before. Run data hasn't changed
    Note over Op: The last older controller has ended
    Op->>N: start as many new nodes as old ones
    N->>S: prepare the migrations, not in the ledger
    N->>C: ask for the data version, then register
    C->>S: sightings: old and new nodes
    Note over N: Not ready until there are enough new nodes, then ready
    Note over C: 30 s later the move begins
    N->>S: record the ledger rows, mark both claims (point of no return)
    loop each shard, ten at once on each new node
        C->>O: give up this shard, once a new node has a place for it
        C->>S: that place is taken
        C->>N: take this shard
        N->>S: marked lease, new epoch, then the sweep
        C-->>O: new route
    end
    N-->>Op: every shard has moved, remove the old nodes
    Op->>O: stop
    C->>S: finished: all leases marked, no shard free or failing, no old node for 60 s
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
  No mark on the lease stops that. It has to hold its ownership claim first, so the claim is marked as well, in the
  transaction that records the ledger. The ledger alone isn't enough: such a process checks it once, then waits up to 80
  seconds for the claim, and doesn't look again.

The same transaction refuses to go on while another process holds either claim. So a fleet can't start its move beside a
process that runs alone and writes without a fence.

An old fleet node that held the shard until a moment ago may still try to write. Its write names the epoch from before
the take, and the fence refuses it, as it does for any lost shard today.

### What old nodes meet during the move

| Path on an old node | With a moved run |
|---|---|
| A call with an ownership check | UNAVAILABLE, and the client retries |
| A call without one: activity options, pause and reset, replies by ID, workflow options | It reads the run, then ABORTED on the write. Nothing is written |
| A worker's reply to a workflow task, and task offers and starts between nodes | Forwarded to the owner, in messages that haven't changed |
| Workflow and activity task discovery | It reads the state, which it can decode, and offers the task |
| Visibility lists, and publishing the entries of a partition it still owns | It reads the memo, whose metadata is text in the form that 0.9.1 gives it |
| A standalone activity that 1.32 has worked on | It reads the failure in the field it knows, and answers or calls back with all of it. Writing the activity back drops the fields it doesn't know |
| A worker deployment that 1.32 has written | It reads and rewrites it without loss, because 1.32 keeps to its form |
| Accepting or sending work between shards | It works when the state and the one history batch can be read. Otherwise the work waits and is tried again |
| A history read, when the node has no route or an old one | INTERNAL if the page holds a new history form. The controller's open route stream keeps this to 30 seconds after the node's controller has ended, and to a moment while the shard moves |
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
    X->>S: take the claim, record the ledger rows, mark both claims, take the leases
    loop each shard, ten at once
        X->>S: sweep
        Note over X: this shard answers
    end
```

The successor listens before the old process stops, because many platforms stop the old process only when the new one is
ready. Until its shards are recovered it answers UNAVAILABLE. So as soon as a load balancer counts it in, a share of the
calls fails and is retried, before the gap begins. On one host the two need ports of their own. Where there is only one
port, the operator stops the old process first, and the new one's start adds to the gap.

## Components and Interfaces

### 1. Data version (`crates/tokeira-types/src/data_version.rs`)

```rust
/// Raised by a release that stores something the release before it can't read,
/// or that adds a migration. 0.9.x has none, which every reader takes as 0.
pub const DATA_VERSION: DataVersion = DataVersion(1);
```

It isn't the release number, so patch releases that store nothing new can be mixed and taken back. `tokeira-types` is
already a dependency of the storage, runtime, controller and engine crates.

### 2. The marked lease and the marked claims

**The lease** (`crates/tokeira-storage/src/dsql/run_repository/leases.rs`).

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
-- $free is a constant, 1 January 1970: free now, by anybody's clock.
UPDATE shard_lease
SET epoch = epoch + 1, held_until = $free, node_endpoint = NULL
WHERE shard_id = $1 AND owner = $2 AND epoch = $3
RETURNING epoch;
```

- The first insert of a row, the refresh and the renewal write the same columns. Renewal changes only `held_until` and
  the endpoint.
- `BundleLease` gets `data_version` and one accessor for the expiry, `COALESCE(held_until, lease_expiry)`. Every reader
  of `lease_expiry` uses it, the placement read in `crates/tokeira-storage/src/dsql/run_repository/placement.rs`
  included.
- **"Free" is one more accessor:** no owner, or `held_until` equal to `$free`. Placement and routes ask it. Without it
  the controller would take a released row for an owned one, wait for it to stand unchanged for 30 seconds, and send
  clients to the node that has left, at every clean restart from 1.32 on.
- The in-memory repository follows the same rules.
- **The autoscaler's leader lease** (`ShardId(u32::MAX)`) covers no run and isn't marked, so either release's autoscaler
  can take it. "Every shard" below means the store's shard count, without this row.
- **The commit fence doesn't change.** It reads owner and epoch.

**The claims** (`crates/tokeira-storage/src/dsql/control_lease.rs`). `tokeira_control_lease` gets the same two nullable
columns, `held_until` and `data_version`.

- **Marking** is part of the transaction that records the ledger (component 3). It reads both rows, `tokeirad-owner` and
  `embedded-owner`, `FOR UPDATE`, and inserts one that is missing. Each row gets `expires_at = $far`. A row that nobody
  holds gets the owner name `released` and `held_until = $free`. The recording process's own row keeps its owner and
  puts its real expiry into `held_until`.
- **It refuses** while another process holds either row, and for 5 minutes after one has expired without a release,
  because a 0.9.1 process running alone writes without looking at its claim. The caller tries again.
- **A 0.9.1 process that takes the claim at the same moment** updates the same row, so DSQL lets one of the two commit.
  If 0.9.1 wins, the marking sees a held claim. If the marking wins, 0.9.1 finds a claim that is held until the year
  2200, and refuses after its window.
- **After the marks** every take, renewal and release of 1.32 keeps the marked form, and a take needs a data version at
  or below its own. A release sets `held_until` to `$free` and leaves an owner name, as with a lease. **Before them**
  1.32 writes the claim as 0.9.1 does, so that 1.32 can still be withdrawn.
- **Both rows count as one claim.** A process running alone takes its own row only while no other process holds either.
  In 0.9.1 a `tokeirad` and an embedded engine don't see each other's.
- **The store's identity.** `embedded-owner` holds the cluster's id and ARN, which a `tokeirad` doesn't know. If the
  marking has to insert that row, it leaves them empty, and the first embedded engine of 1.32 that takes the claim fills
  them in. 0.9.1's engine refuses such a row as another cluster's, which is a refusal too.

### 3. The schema: prepare early, record last (`crates/tokeira-storage/src/dsql/migration.rs`)

```rust
/// Applies the missing migrations of a served store and notes each in
/// `prepared_migration`. Never writes the ledger. Runs under the migration lease.
pub async fn prepare(&self) -> Result<Prepared>;

/// Copies the prepared rows to `schema_version`, with this release's
/// `schema_compatibility` row, and marks both ownership claims, in one
/// transaction. Fails with `ClaimHeld` while another process holds a claim.
/// A repeat writes nothing.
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

One read-only transaction gives every decision below its input, so the leases and the sightings in it are of the same
moment. The decisions are pure functions, so the property tests run them without
a store.

```rust
pub struct UpgradeView {
    pub shards: u32,
    /// Shards whose lease carries at least this release's data version.
    pub moved: u32,
    /// Live nodes, from the sightings and from unexpired unmarked leases.
    pub old_nodes: u32,
    pub new_nodes: u32,
    /// The places each new node has free, for nodes heard from in the last
    /// 10 seconds.
    pub places_free: BTreeMap<IncarnationId, u32>,
    /// Shards that haven't moved: owner, and whether a controller of this
    /// release hears that owner.
    pub waiting: Vec<WaitingShard>,
    /// Shards that nobody holds, moved or not: released, or lapsed by the
    /// store's time.
    pub free: Vec<ShardId>,
    /// Shards whose last take failed and which nobody has served since: every
    /// node that failed one, when, and its error.
    pub failing: Vec<FailingShard>,
    /// The holder of an ownership claim that the first mark has to wait for.
    pub claim: Option<ClaimHolder>,
    pub old_node_heard: Option<Timestamp>,
    pub finished: bool,
}

pub enum MoveStage { Waiting, Settling { since: Timestamp }, Moving, AllMoved, Finished }

/// `before` is the stage and the count of old nodes at the previous read.
pub fn stage(view: &UpgradeView, before: &StageSeen, now: Timestamp) -> MoveStage;
```

- The **controller** reads it on each placement pass, and at least every 250 milliseconds while shards are moving.
- A **node** reads it every 5 seconds, from its start until the upgrade is finished. It takes its readiness, its metrics
  and the switch of the shared forms from it. After that nothing reads it.
- **`Waiting`** lasts while there are fewer live new nodes than old, or while `claim` names somebody.
- **`Settling` lasts 30 seconds,** so that load balancers have added the new nodes before their first shard answers
  there. It ends early when a live old node goes away, because the platform is then already stopping them.
- **`before` is kept in memory,** so a controller that restarts counts its 30 seconds again, and two controllers can be
  in different stages for that long. The one that is behind may give a free shard back to an old node. That costs one
  more move and nothing else. Once a lease is marked, the rows decide alone.
- **`AllMoved` is about the marks alone.** Work between shards and the visibility pass wait for no more than that. What
  the operator is told, and `Finished`, also need `free` and `failing` to be empty.
- **A shard on an old node isn't failing,** whatever rows it has in `take_failure`. An older controller that is still
  running can place a shard there after a new node has failed it. Counted as failing, it would stop the move for good.
- **An old node counts even if no new controller hears it,** as long as it holds a lease. So a forgotten 0.9.1
  controller can't make the move begin with too few new nodes.

### 5. The controller (`crates/tokeira-controller`)

**Sightings.** A controller writes one `node_sighting` row for each connected node: its id, its data version, 0 if it
gave none, its places free, how its last take ended, and when it was last heard. It writes on registration and every 10
seconds, and with every heartbeat while shards move. A new node then sends a heartbeat at least every 5 seconds,
whatever `heartbeat_interval_ms` says. The same write deletes rows older than a day.

- **When a node was last heard** is the store's time less the age of the last heartbeat. So a controller that has
  stopped hearing a node can't make it look alive.
- **A late write loses.** A new node numbers its streams from its start, and the row keeps the number. A write from an
  earlier stream is dropped, and the time never goes back. So a node's previous controller can't undo what its present
  one has written. A 0.9.1 node gives no number, and for it only the time matters.

**Placement.** `compute_desired_placement` becomes a function of the leases, the sightings, the connected nodes and the
stage:

| Stage | Placement |
|---|---|
| `Waiting`, `Settling` | Free shards go to old nodes, as 0.9.1 places them. New nodes get none |
| `Moving` | Free shards go to new nodes. Each place that is still free after them is planned for the next shard, nodes with the fewest shards first, and that shard's old owner is asked to give it up |
| `AllMoved`, `Finished` | Free shards go to new nodes, as today. After a failed take, the rules under "When a take fails" come first |

- **Places free.** A node recovers ten shards at once (`SHARDS_RECOVERED_AT_ONCE`,
  `crates/tokeira-runtime/src/recovery.rs`). The controller that hears the node counts: ten, or one while the node's
  last take is a failed one, less the takes that the node lists as under way, less its own offers on this stream that no
  heartbeat has answered. A heartbeat answers an offer by naming the shard as being taken, or by naming the outcome. So
  one that the node sent before the offer arrived gives no place back. The node names the outcome of every offer, even
  of a shard that it has taken and lost again between two heartbeats, so each place comes back. The count is 0 until a
  stream's first heartbeat, from the moment the node drains or stops, and at once when its stream ends.
- **A place is taken before it is used.** The controller commits the lower count, and only then sends the offer. Every
  controller reads leases and sightings in one snapshot. So whoever sees that a shard has moved also sees that its place
  is gone, and asks for no shard on it.
- **What that costs.** One more commit of a single row before each batch of offers to a node, at most one for each
  shard. The shard is silent while it runs. In a live run, commits of whole runs, which write far more, took 70
  milliseconds at the median and 537 at the 95th percentile (`docs/readiness/outbound-recovery.md`). Task 10.3 records
  what this one takes.
- **Two controllers work from one plan.** The plan gives each free place a shard. It is computed from the snapshot
  alone, in a fixed order, so controllers that read the same rows get the same plan. Free shards come first, so a shard
  that was given up keeps its place. Failing ones come after the other free ones, so they can't hold those back. A shard
  whose old owner no 1.32 controller hears is left out, so it can't hold a place that nobody can fill. Each controller
  then does its own part. It asks the old nodes that it hears, and offers a free shard if it hears the planned owner. So
  a shard moves from an old node on one controller to a new node on the other.
- **When the rows differ for a moment,** both controllers may offer one shard. One take succeeds, and the other node
  says that its take was refused. If the controller of the planned owner has gone, the shard stays free, and after 2
  seconds any controller offers it to a new node of its own with a place free.
- **No shard is asked for while another waits.** A place counts only if its node was heard from in the last 10 seconds.
  And once a controller has seen any shard free for more than 2 seconds, by its own clock, it asks for no other until
  that one is taken. The same holds while any shard is failing.
- **What a loss costs.** Those rules make a shard wait only for its own move while no node and no controller is lost or
  stopped and no take fails. If a controller's host goes silent, the shards asked for just before, on places of its new
  nodes, have nobody to offer them. That is up to ten for each of those nodes. The nodes notice within 15 seconds
  (component 6), connect again about a second later, and get the shards from the controller that their address then
  leads to. If a new node is lost or stopped, up to ten shards that were given up for it wait for places on the others,
  about one sweep. A shard of a lost old node goes before those that still serve, so a shard asked for at that moment
  can wait as well.
- **An old node that no 1.32 controller hears** can't be asked. Its shards stay where they are and are served. After a
  minute without a move the new nodes name them (component 7). They move when the operator stops the older controller or
  that node.
- **The pass** runs again when a heartbeat reports that a shard was given up, and at most 250 milliseconds later in any
  case while shards move. Otherwise it keeps its 5 seconds. A released shard is offered on the next pass, because a
  released row counts as free (component 2). Reserving places is for the move only. At other times nobody is asked to
  give up a shard for another node, so there is nothing to reserve for.

**When a take fails.** Today that ends the node's stream, and a node without one gets no shards. Here the stream stays,
because other takes are running on that node, so placement has to know about the failure. The controller that hears the
node writes a `take_failure` row: the shard, the node, the time, and the error's first 200 characters. It does so in the
transaction that gives the place back, so nobody sees the place without the failure. And it can do so when the node
itself can't reach the store. Every controller reads the rows in the snapshot, so the plan stays one plan. These rules
hold in every stage:

- **Another node is next.** A failing shard goes to a node that has a place and hasn't failed it in the last 30 seconds.
  Without this the fixed order would choose the same node again and again. If every node with a place has failed it, the
  one that did so longest ago gets it, 5 seconds after the last failure at the earliest. So a shard that no node can
  recover is tried again for as long as it takes, one try at a time.
- **A node whose last take failed gets one shard at a time,** until a take of its own succeeds. So a node that can't
  recover anything has one shard for one try, and the same one again only while no other node has a place. The node says
  in every heartbeat how its last take ended, so another controller knows it too. If the node had recovered shards
  before, up to ten more may have been given up or taken for it. Those wait for places on the other nodes, once.
- **The first shard of a node goes alone.** While a new node's sighting shows no take yet, the plan asks for one shard
  for it. So if 1.32 can't recover the shards of this store at all, one shard for each new node goes silent, and not
  ten. That makes the move about one sweep longer. It holds only for shards that are asked for. One that is free already
  is silent anyway, so a node gets up to ten of those from its start.
- **No other shard is asked for while one is failing.** The rest stay on their old nodes and answer. A shard that one
  node can't recover delays the others by one more take. A shard that no node can recover stops the move, and the new
  nodes name it (component 7).
- **The rows go** when a node that holds the shard's lease says that it serves. A late word from an earlier owner
  deletes nothing. Rows older than a day go as well, so nodes that have left leave nothing behind.
- **A refusal is no failure.** Another node held the shard, or this one drains or stops. A take that a drain or a stop
  ends counts as refused.

**Routes.** `subscribe_routing` keeps the stream open. It sends the snapshot, then each change at once. For a shard
between owners it names the next owner, and `RefreshBundle` does the same. 0.9.1's client applies such updates already
(`RoutingSnapshot::apply_delta`, `crates/tokeira-types/src/routing.rs`), so its nodes learn each move without a change
to them.

- **Generations belong to a stream.** The client takes a change only if its base is the generation it holds, and drops
  the stream otherwise. So each stream numbers its own: the snapshot is 1 and each change adds one. A snapshot replaces
  whatever the client held, so a client that connects to another controller, or again to the same one, starts afresh.
- **A client may drop a route.** If it forwards a call to the next owner before that node has taken the shard, the
  answer is "not the owner", and 0.9.1's cache removes the route. The take advances the epoch, so the shard's entry has
  changed and is sent again. Until then the node has no route for the shard and treats its runs as its own.

**The end of a stream.** A 1.32 controller that stops ends each membership stream with the status UNAVAILABLE at once,
and then drains its other calls. It never ends one without an error. 0.9.1's client returns for good on a clean end, and
would then work on standalone activities unheard by anybody.

**Messages** (`proto/tokeira/internal/controller/v1/controller.proto`), all additions that 0.9.1 ignores:

- `rpc DescribeController(DescribeControllerRequest) returns (DescribeControllerResponse)`, with the controller's
  `data_version`. 0.9.1 answers UNIMPLEMENTED;
- `RuntimeRegistration.data_version`, and `RuntimeRegistration.stream`, the number of the stream since the node started;
- `DesiredPlacementDirective.data_version`, the sending controller's;
- `RuntimeHeartbeat.serving_bundles` and `taking_bundles`: the shards that answer, and those being taken. Today's
  `owned_bundles` lists a shard before it is recovered;
- `RuntimeHeartbeat.take_outcomes`: for each take that has ended since the last heartbeat, the shard and whether it
  serves, failed, with the error, or was refused;
- `RuntimeHeartbeat.last_take`: none yet, served or failed. A refusal doesn't change it.

### 6. The membership client of a node (`crates/tokeira-runtime/src/membership.rs`)

Before it registers, the client calls `DescribeController`. An answer below its own data version, or none, means
"controllers first": it doesn't register, tries again with the same back-off as a lost connection, and reports not
ready.

The check and the registration may reach different controllers behind one address. So an acquire directive without a
data version, or with a lower one, is refused whole, and the client closes the connection and starts again.

**Offers don't block the stream.** The controller frees shards one by one, so a node gets its ten in several directives.
The stream's loop hands each offered shard to a task of its own, up to ten at once, and goes on reading and sending
heartbeats. A shard that is already being taken isn't taken twice. So each shard is silent for its own take and sweep,
and the node stays live in the sightings while it sweeps.

- **Every take ends with an outcome,** and that ends its task and nothing else. The node names the shard and the outcome
  in a heartbeat at once, and the controller gives the place back and plans again.
- **A failed take releases the lease at once,** by its epoch. Today the node only forgets the shard and stops renewing,
  so the shard would wait 30 seconds for the lease to lapse before another node could try. It still does if the release
  can't be written. A sweep that fails once therefore costs the shard one more take and sweep.
- **Takes under way go on when the stream ends.** The lease is what makes them valid, and the stream has no part in
  that. The first heartbeat of the next stream lists them, with the outcomes that no stream has carried yet. Ending them
  would start up to ten sweeps again at each reconnect.
- **The wait before reconnecting** starts from its shortest after a stream on which a directive arrived. It doubles only
  while no stream works.
- **A stream that ends without an error** is reconnected like any other. `MembershipClient::run` returns only when the
  node stops.
- **A controller whose host has gone silent** is found by a ping, as the controller finds such a node: after 5 seconds
  without traffic, with 10 seconds for the answer. The node then connects again. The library's simple client has no such
  setting, so both the membership and the routing connection use its HTTP/2 connection builder
  (`Http2Connection::builder`), which is no new dependency.

**A drain or a stop during a take.** This is a rule of the node, in this release and every later one, whether or not
shards are moving. Without it a take that finishes after the drain would leave the node with a shard for which it
refuses starts and signals, and nobody would ask for the shard again.

1. The node reports itself as draining, for a stop as well, so no controller counts a place on it.
2. It refuses every offer that hasn't started, and every later one.
3. A take whose lease statement is on its way is awaited, because only its answer says whether the node owns the shard.
   A sweep under way is ended. Both are short, so a drain doesn't wait for a recovery.
4. It releases every shard that it owns, those included, each by its own epoch.
5. Only when no take is under way may it judge itself safe to terminate, or end its process.

**Old nodes keep 0.9.1's client.** They give shards up one after another, in the order asked, each with one short
statement.

### 7. Readiness and the operator's view (`crates/tokeira-engine/src/observability.rs`)

| State of the store | `/readyz` of a new node | Reason it gives |
|---|---|---|
| Only older controllers answer | 503 | `waiting for controllers of this release` |
| A process running alone holds its claim, and no shard has moved | 503 | `waiting for the process that holds tokeirad-owner to stop: <owner>` |
| Fewer live new nodes than old | 503 | `waiting for nodes: 1 of 3 on this release` |
| Settling, or moving | 200 | `moving: 12 of 32 shards on this release` |
| Moving, and no shard has moved for a minute | 200 | `stalled: 12 of 32 shards on this release; shards 3 and 7 stay on node <id>, which no controller of this release hears` |
| A shard free or failing for a minute, moved or not | 200 | `moving: 12 of 32 shards on this release; shard 7 answers nothing: node <id> failed to take it: <error>`, or `no take of it has failed` instead of the node and the error |
| Every shard moved, none free or failing | 200 | `every shard has moved; the older nodes can be removed` |
| Finished, or no upgrade | 200 | as today |

- Metrics: `tokeira_upgrade_shards`, `tokeira_upgrade_shards_moved` and `tokeira_upgrade_finished`.
- One log line each for preparing, the point of no return, a stalled move, a shard that answers nothing, every shard
  moved, and finished. Each node counts the minutes itself: from the last time it saw the number of moved shards grow,
  and from the first time it saw that shard free or failing.
- **While a shard is free or failing, the answer never says that every shard has moved,** within the first minute
  either. It goes on with the count, `32 of 32` if every lease is marked. If the move has stalled too, it names both:
  the shard that answers nothing first, then the shards that are left.
- A stalled move and a failing shard keep 200, because the new nodes hold shards that only they can answer for.
- A process running alone reports ready while it waits as a successor, and `handed over to <owner>` with 503 after it
  has handed over (component 13).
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
- **Payload metadata that isn't UTF-8.** 0.9.1 decodes each value as text and refuses the whole record otherwise. While
  the upgrade isn't finished, the positional part of the state holds the text that 0.9.1 itself makes of such a value
  (`payload_to_domain`, `crates/tokeira-proto/src/conversions/common.rs`), and a section holds the exact bytes with the
  payload's place in the state. 1.32 puts them back on load. The memo in a projection entry and in a visibility row gets
  the text only. A list shows that text for a run published in this time until the run is published again. A run that
  closed in this time isn't published again, so lists keep the text for it for good. `DescribeWorkflowExecution` on a
  1.32 node shows the exact bytes for both. History keeps the exact bytes, and a batch that holds such a value counts
  among the new history forms.
- A buffered event of a new kind makes 0.9.1 refuse the state. A run buffers events only while a worker holds its
  workflow task, so the run then has no task row for an old node to discover. Work that an old node sends to the run in
  that time waits.
- History keeps `TKH3` for what `TKH2` can't hold. Old nodes read the history of a moved run only through an old route,
  or for the one batch that holds an event sent between shards.
- **Successor intents in version 2** are new too, and 0.9.1 can't read them. It never meets one, because only the owner
  of the run's shard reads them, and that shard has moved.

**The test** copies 0.9.1's types, decoders and encoders for state, history, namespaces, standalone activities, worker
deployments, projection entries and visibility memos into `crates/tokeira-storage/src/previous_release/`, under
`#[cfg(test)]`. It reads everything 1.32 writes with them. For what an old node also writes back, it does that too, and
reads the result with 1.32.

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
| A one-time versioning override, or a pinned one with a behaviour that 1.32 doesn't recognise, in any call that sets one | UNAVAILABLE: 0.9.1 refuses the run's whole state |
| `SetWorkerDeploymentCurrentVersion` and `SetWorkerDeploymentRampingVersion`, when a task queue would keep a route that the deployment's own fields don't give | UNAVAILABLE. Example: a ramp to unversioned workers moves to a build that doesn't serve every queue of the current version. Where all versions serve the same queues, both calls work |
| `CreateWorkerDeploymentVersion`, `UpdateWorkerDeploymentVersionMetadata` and `UpdateWorkerDeploymentVersionComputeConfig`, with payload metadata that isn't UTF-8 | UNAVAILABLE: 0.9.1 couldn't list the namespace's deployments |
| Any other write of a worker deployment, a worker's poll included | without the suffix that 0.9.1 drops. A queue's route comes from the deployment's fields, and the conflict token changes with every write, both as in 0.9.1 |
| `ValidateWorkerDeploymentVersionComputeConfig` without changes | UNAVAILABLE: it stores the result of its check before it answers |
| Compute controllers | format 1. The regular check of their providers waits |
| The failure of a standalone activity that closes | in tag 45, and in tag 24 as well, which 0.9.1 reads |
| A workflow task failure with the cause that a worker reports | recorded with the cause that 0.9.1 records |
| Search attribute additions, Nexus endpoints, messages between nodes | as `Current`: 0.9.1 reads them. An endpoint's description is kept as the protobuf bytes of its payload in both releases, so its metadata may hold any bytes |
| Schedules and batch operations that a client starts on 1.32 | as `Current`: in tables that 0.9.1 never reads. If 1.32 is withdrawn before the point of no return, 0.9.1 doesn't see them |

**What an old node drops from a standalone activity** when it writes it back, tags 41 to 47, and what 1.32 then answers:

| Dropped | After that |
|---|---|
| The failure (45) | the same outcome, from tag 24. For an attempt that is being retried, the message alone |
| The retry state (44) | none, as for an activity that 0.9.1 closed |
| The SDK's name and version (42, 43) | none until the next pickup |
| The heartbeat count (46) | it starts again from zero |
| The links of its start requests (47) | gone. A repeated start request attaches its links again, once |
| The start delay (41) | never set in this time |

**Finished** is one row, `store_upgrade(data_version, finished_at)`, inserted if absent. A controller that has been
running for 180 seconds inserts it when both facts hold: every shard is marked with none free or failing, and
`old_node_heard` is at least 60 seconds ago. The 180 seconds cover the time in which an old node may still be on its way
to a new controller. A 0.9.x controller doesn't end its node streams when it is told to stop, so the platform kills it
after its stop timeout, which the runbook keeps at 120 seconds or less. Its nodes then take up to 30 seconds to connect
again. A 1.32 controller ends its streams at once, so later restarts fit in the 60 seconds. The 180 seconds count from
the judging controller's own start, so the runbook has the operator start the new nodes only when the last older
controller has ended. A process running alone inserts the row when it holds the claim and every shard answers.

**A failing shard holds `Finished` back,** though no old node could touch it. The operator would otherwise read that the
upgrade is over while a shard answers nothing. The price is that the calls of Requirement 12.6 stay refused until it is
repaired. A release that repairs it can start on the store, because it has the same data version (Requirement 19.4).

**What this can't see** is an old node that is cut off from every new controller and owns no shard, but still reaches
the store. It could start a delayed standalone activity early, or fail to list namespaces. It can't change a run. A stop
timeout of more than 120 seconds can lead there: an old node without shards stays with an older controller that outlives
the others by a minute. While an old node owns a shard, no stop timeout can finish the upgrade early, because that lease
isn't marked. The runbook says so, and has the operator check that no old process is left.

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
- **Taking over** takes the claim, records the ledger rows with the marks on both claims, takes the leases, recovers ten
  shards at once and admits each shard as it is recovered. It frees each lease by the owner and epoch that it reads, as
  today, because holding the claim shows that their owner has stopped. Then it takes the lease, marked. If the ledger
  can't be recorded, because the other claim is held, the successor releases its own and waits again. A claim that
  expired without a release keeps today's 5 minutes before the ledger is recorded or anything is admitted. 0.9.1 writes
  to runs without checking its claim, so nothing shorter is safe.

**The handover from 1.32 on.** The claim row gets three more nullable columns: the holder's release, and the id and time
of a request.

- **Who asks.** A successor that finds, at its start, a holder of 1.32 or later whose release is older than its own. It
  writes its id and the store's time, and writes the time again every 5 seconds while it waits. It asks that holder and
  nobody else.
- **Who listens.** The holder reads the request with its renewal, every 20 seconds. It ignores one that is more than 15
  seconds old, whose writer has gone, and any that comes before its own recovery is over.
- **What it does.** It ends its open polls with an empty answer, drains for at most 5 seconds, closes its listener and
  releases the claim. A process that is told to stop does the same, request or not, and then exits.
- **Afterwards** the old process stays up, not ready and idle, so that a supervisor has nothing to restart. It watches
  the claim for 10 seconds. If nobody takes it, the successor has died or is slow. The process then takes the claim back
  under the same owner id, opens its listener again and recovers its shards, by the same path as a successor. The id has
  to be the same, because a successor asks only the holder that it found, and 0.9.1's code makes a new id for each take
  (`new_owner_id`, `crates/tokeira-engine/src/node_claim.rs`).
- **Once a successor has taken the claim,** the old process stays idle for good. It doesn't step in if the successor
  stops an hour later. The runbook says so.
- **A take clears the request** in the same write.

| What goes wrong | What the rules make of it |
|---|---|
| Two successors are started for one upgrade | One takes the claim. The other didn't start under that holder, and waits without asking |
| A supervisor or a reboot starts the old process again | It finds a holder of a newer release, and waits without asking |
| The successor dies after it has asked | Its request grows old and is ignored. If the holder had already released, it takes the claim back after 10 seconds |
| The successor needs more than 10 seconds to take the claim | The old process takes it back. The successor asks again within 5 seconds, and the old process hands over once more when its recovery is over. That costs one gap more than planned: the drain, 10 seconds and a recovery |
| Two processes of the same release | Neither asks. Telling the old one to stop gives the same short gap |

### 14. The conversions that go

The conversions for stores from before 0.7.0 go: the placement conversion, the CHASM pointer backfill and its fallback
read, the outbound cutover with its command, and the visibility attribute copy. The start check reads their four markers
instead, and refuses a store on which one is incomplete.

### 15. The upgrade after 1.32

The next release that changes stored data raises `DATA_VERSION` to 2 and follows the same path. The marks hold a number,
so 1.32's own take refuses a lease or a claim marked 2, and a 1.32 process that was already waiting for the claim
refuses then. Its nodes answer UNAVAILABLE where 0.9.1 answers INTERNAL, and hand over when they run alone. A release
that removes the acquisition sweep also needs a background conversion of older work rows, because then no take rebuilds
them. That conversion belongs to that release's spec.

## Data Models

| Object | Change | Written by |
|---|---|---|
| `shard_lease.held_until timestamptz`, `shard_lease.data_version integer` | nullable columns | every take, refresh, renewal and release of 1.32 |
| `prepared_migration(version integer primary key, name text, checksum text, prepared_at timestamptz)` | table | `prepare` |
| `node_sighting(node_id uuid primary key, data_version integer, stream bigint, places_free integer, last_take text, heard_at timestamptz)` | table | controllers |
| `take_failure(shard_id integer, node_id uuid, failed_at timestamptz, error text)`, keyed by shard and node | table | the controller that hears the node. Deleted when the shard serves |
| `store_upgrade(data_version integer primary key, finished_at timestamptz)` | table | a controller, or a process running alone, once |
| `tokeira_control_lease.held_until timestamptz`, `tokeira_control_lease.data_version integer` | nullable columns | the transaction that records the ledger, then every take, renewal and release of 1.32 |
| `tokeira_control_lease.holder_release text` | nullable column | a process that takes the claim |
| `tokeira_control_lease.handover_requested_by text`, `tokeira_control_lease.handover_requested_at timestamptz` | nullable columns | a successor. A take clears them |
| `visibility_unresolved(namespace_id, workflow_id, run_id, published_version, reason)`, keyed by run | table | the visibility pass |

`prepare` creates `prepared_migration` itself, outside the numbered migrations, because nothing can be noted in it
before it exists. All the others are numbered after V136 and after any that the 1.32 lanes add first. None of them
builds an index over rows that exist. The position of the visibility pass uses its marker row.

## Feature Interactions

- **Autoscaling.** The operator stops the autoscaler before the upgrade and starts 1.32's after it, because the
  autoscaler picks nodes to remove without knowing the stage. If that is forgotten, a node that it removes in the middle
  costs what any stopped node costs.
- **Draining.** A new node that drains gives its shards to other new nodes, each on the controller's next pass, those of
  its takes under way included (component 6). From then on it has no place for another. An old one gives its shards to
  new nodes once the move has begun.
- **DSQL connections.** Up to twice the nodes run during the move. Both releases keep their connection counts in the
  same DynamoDB table, and 1.32's may not count 0.9.1's. Tasks 6.4 and 10.3 record how many are open.
- **Continue-as-new, retries and resets** stay on the run's shard. A child on another shard is work between shards.
- **Standalone activities** run on whichever node reaches them first, old or new. A closing failure is stored where both
  releases read it until the upgrade is finished (component 9).
- **Schedules and batch operations.** 1.32 stores its own durably from the start, in tables that 0.9.1 never reads, so
  they can't stop a start of 0.9.1. Those of 0.9.x stay in its processes until they stop. Creating the schedules on 1.32
  before that would start each action twice.
- **Admission.** Preparing, the pass and the sweeps run in the connection classes they use today.
- **Embedded engine.** It is a process running alone. Its host makes the two calls of Requirement 15, and the gap is the
  time between the old engine's shutdown call and `take_over`'s first recovered shard.

## Correctness Properties

### Property 1: No statement of 0.9.1 takes a marked lease or a marked claim

*For any* sequence of 1.32's takes, refreshes, renewals and releases on a lease, with 0.9.1's insert, take, refresh,
renewal and release statements between them in any order and at any time, no 0.9.1 statement that names an owner other
than the marked lease's own changes a marked row. The same holds for a marked ownership claim and 0.9.1's claim
statements. The data version of neither falls. A lease or a claim that 1.32 has released can be taken by 1.32 at once,
whatever the clocks of the two processes say.

**Validates: Requirements 2.1, 2.2, 2.3, 2.6, 2.7, 2.8, 2.9, 2.10**

### Property 2: No commit from an old node lands on a moved run

*For any* interleaving of an old owner's commits with a 1.32 node's take of the same shard, every commit that succeeds
under the old epoch is before the take, and none is after it.

**Validates: Requirements 2.4, 2.5**

### Property 3: The ledger is complete before the first mark

*For any* number of nodes that prepare, record and take leases together, interrupted at any point, no lease is marked
while the ledger lacks a migration of that release. The ledger ends with the rows that one uninterrupted node writes,
and they appear together with the marks on both ownership claims. That never happens while another process holds either
claim, or within 5 minutes after one expired without a release. 0.9.1's own check accepts the store until the rows are
recorded, and refuses it from then on.

**Validates: Requirements 2.9, 2.11, 3.1, 3.2, 3.3, 3.4, 4.3, 4.4**

### Property 4: Preparing the schema carries on where it stopped

*For any* interruption point and any number of processes, every migration is applied, each is noted once with its
checksum, and a store that was empty ends as one created by the release.

**Validates: Requirements 4.1, 4.2, 4.5, 4.9**

### Property 5: 0.9.1 reads every state that 1.32 writes before the upgrade is finished

*For any* run state that the kernel can reach with `SharedForms::Previous`, payload metadata of any bytes included,
0.9.1's decoder reads the stored bytes, skips every section it doesn't know and returns the state without them. 1.32
reads the exact metadata back. 0.9.1 also reads the projection entry and the visibility memo of every such state. The
one state that it refuses is one with a buffered event of a new kind, and such a state derives no workflow task row.

**Validates: Requirements 9.1, 9.2, 9.3, 9.7**

### Property 6: Shared data keeps its older form until both facts hold

*For any* interleaving of takes, sightings, controller restarts and writes of shared data, no write of a new form, and
no accepted call from the list, comes before a time at which every shard was marked, none was free or failing, and no
old node had been heard from for 60 seconds. The finished record is written once and never withdrawn. 0.9.1's decoders
read every shared value written before it. When 0.9.1 writes such a value back, 1.32 reads the same worker deployment
and the same outcome of a closed standalone activity as before.

**Validates: Requirements 12.1, 12.2, 12.3, 12.4, 12.5, 12.6, 12.8, 12.10, 12.11**

### Property 7: Work between shards is late, and never lost or doubled

*For any* graph of runs, any order in which their shards move, and any choice of forms that an old node can't read,
every child start, child result, signal and cancel takes effect exactly once. Once both shards have moved, it does so
within 5 seconds.

**Validates: Requirements 10.1, 10.2, 10.3**

### Property 8: Shards move one way, whichever controllers run

*For any* number of controllers, each connected to any part of the nodes, and any order of registrations, heartbeats,
losses, restarts, failed takes and lapsed leases, no new node is offered a shard before the move has begun, and none
while a process running alone holds its claim. No old node is offered a shard once a lease is marked. An old node is
asked to give up a shard only for a new node with a place free. While no node and no controller is lost, drained or
stopped and no take fails, every shard that is given up finds its place still free. No node ever has more than ten
offers and takes. No write from an earlier stream changes a row. Every shard whose owner some controller hears, or whose
lease lapses, ends on a new node if one stays alive and can recover it, and none is failing for good.

In every stage, no shard is offered to a node that failed it in the last 30 seconds while another node has a place and
hasn't. A node whose last take failed gets no second shard beside the first. No old node is asked for a shard while one
is failing, nor for a second shard for a node that has recovered none. The named cases are:

- every old node is on one controller and every new node on another, and the new node has one place left. Its take
  commits before, between and after the two controllers' passes, and a heartbeat crosses the offer on its way;
- the host of the controller that hears all the new nodes goes silent in the middle. No more than ten shards for each of
  them are free, no other is asked for once one has been free for 2 seconds, and all of them move after the nodes have
  connected to the other controller;
- every take fails on one node, from its start or after ten that succeeded. After the first failure the node has one
  shard at a time, and gets the same one again only while no other node has a place. Every shard ends on another node;
- the take of one shard fails on every node, before the mark or after it. No other shard is asked for, all the others
  answer, and the shard is offered again until a take succeeds. Then the move goes on by itself;
- a new node fails a shard, and an older controller places it on an old node. The move goes on.

**Validates: Requirements 5.1, 5.2, 5.3, 5.4, 5.5, 5.6, 5.7, 5.8, 5.9, 5.14, 5.16, 5.17, 5.18**

### Property 9: A new node takes nothing from an older controller

*For any* mix of older and new controllers behind one address, and any reconnects among them, a new node takes a shard
only from a directive that carries its own data version or a higher one.

**Validates: Requirements 6.1, 6.2, 6.3, 6.4**

### Property 10: Routes always name someone during the move

*For any* order of moves, reconnects between controllers, and calls that are refused as "not the owner", a route cache
that follows 0.9.1's rules accepts every change on every stream. For every shard it holds the owner or the next owner,
and never a node that has given the shard up. It holds no route only from a refused call until that shard is taken.

**Validates: Requirements 7.4, 7.5**

### Property 11: Readiness follows the stage

*For any* sequence of views of the store, a new node is not ready exactly while only older controllers answer, or while
no lease is marked and there are fewer live new nodes than old or a process running alone holds its claim. Every answer
during an upgrade names what is awaited. When no shard has moved for a minute and some are left, it names those shards,
their owners, and which of the owners no controller of the new release hears. When a shard has been free or failing for
a minute, marked or not, it names the shard, the last node that failed it and the error. No answer says that every shard
has moved while one is free or failing.

**Validates: Requirements 7.1, 7.2, 7.6, 8.2, 8.4, 8.5, 8.6**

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

*For any* timing of requests, stops, kills, restarts, renewals and expiries among any number of processes, of 0.9.1 and
of releases from 1.32 on, no two processes admit work at one time. No commit of an earlier process lands after a later
one's first take. Once the ledger is recorded, no 0.9.1 process admits work, whenever it passed its schema check. A
process of 1.32 or later gives up the claim only when it is told to stop, or on a request that a newer release has
refreshed within 15 seconds. When processes stop being started, killed and stopped, and one is left that holds the
claim, waits as a successor, or gave the claim up on a request that nobody followed, one of them serves. The named cases
are:

- a 0.9.1 process is waiting for the claim while the successor takes it, records the ledger, and releases the claim;
- a supervisor starts the old process again after a handover, and two successors are started for one upgrade;
- a successor dies after it has asked, before and after the holder has released;
- a successor is too slow to take the claim within 10 seconds, and asks the same process again.

**Validates: Requirements 2.10, 2.12, 15.2, 15.3, 15.5, 15.6, 15.7, 16.1, 16.2, 16.3, 16.4, 16.5, 16.6**

### Property 16: A store that can't be upgraded is refused without a write

*For any* ledger, markers and finished records, a start goes on exactly when the store is empty, or its schema is at
least V136, all four markers are complete and the upgrade before this release's is finished. The number of reads doesn't
depend on the contents, and a refusal writes nothing.

**Validates: Requirements 1.3, 18.2, 18.3, 19.4**

### Property 17: A take leaves 1.32's work rows

*For any* run state that 0.9.1 can write, with the work rows that 0.9.1 derives from it, the acquisition sweep leaves
exactly the rows that 1.32 derives.

**Validates: Requirements 9.5, 9.6**

### Property 18: A node takes its shards side by side

*For any* sequence of directives, sweep lengths, refused and failed takes, drains, stops and stream ends, a node begins
every offered take while fewer than ten are going, whatever the others are doing, and never two for one shard.
Heartbeats leave on time. A refused or failed take ends neither the stream nor another take. The node names the outcome
of every offer that reached it, also when it has lost the shard since or the stream has ended meanwhile. A failed take
leaves no lease that the node could still release. A stream's end ends no take. After every end of a stream that isn't
the node's own stop, with an error, without one or by silence, the node connects again, after its shortest wait if the
stream had worked. Once a drain or a stop has begun, wherever each take is, no take begins, and the node owns no shard
when it reports itself safe to terminate or ends.

**Validates: Requirements 5.10, 5.11, 5.12, 5.15**

## Error Handling

| Condition | Internal handling | External effect |
|---|---|---|
| A new node reaches only older controllers | Doesn't register, asks again | Not ready: `waiting for controllers of this release` |
| Fewer new nodes than old | No shard moves | New nodes not ready, with both counts. Old nodes serve |
| A process running alone still holds its claim when a fleet starts | No shard moves, and the ledger isn't recorded | New nodes not ready, naming that process. It serves |
| No 1.32 controller hears the owner of the shards that are left | Those shards don't move | They are served by their old node. After a minute, `stalled`, with the shards and the node |
| A take fails on one new node | The node releases the lease and names the error. The shard goes to another node, and this one gets one shard at a time until a take succeeds | The shard is silent for one more take and sweep, and for 30 seconds more if the lease couldn't be released |
| A take fails on every new node | The shard is tried again, at most every 5 seconds. No other is asked for, and the upgrade isn't finished | That shard answers nothing. After a minute `/readyz` and the log name it, the last node and the error. The others are served where they are, and the calls that wait for the end of the upgrade stay refused |
| Another node took an offered shard first | The offer is dropped, and the place is given back when the node says so | None |
| A 1.32 controller is lost without closing its connections | Its nodes' pings go unanswered, and they connect to another one. Its places count for 10 seconds at most, and nobody asks for another shard while one waits | Up to ten shards for each of its new nodes may have been given up already. They answer nothing for about 15 to 20 seconds, and then for their own move. Any other shard keeps answering |
| A new node is lost or stopped during the move | Its places are gone at once, or after 10 seconds if its host went silent. Its shards are offered to the others | Up to ten shards wait for a place, about one sweep. If it was lost, those that it had taken wait for their leases to lapse first |
| A node drains or stops during a take | The take is ended and the shard released | The shard is offered again within 250 milliseconds in a move, and on the next pass otherwise |
| A controller's host is lost while a 0.9.1 node is connected to it | 0.9.1 sends no ping. It keeps its old routes until it is stopped, and its membership until its TCP connection fails, about 15 minutes with Linux defaults (not measured) | Calls that it forwards by an old route are refused, and clients retry on other nodes. It serves its own shards, but they don't move, and the new nodes name it as `stalled`. Stopping that node moves them on, at the cost of an early stop |
| An acquire directive without a data version | Refused whole, connection closed | None |
| A schema statement conflicts with live transactions | DSQL answers 40001. Both sides retry | A short burst of retries |
| Preparing is interrupted | The next process carries on | Not ready, or not started, until it is done |
| A prepared migration's checksum differs | Start refuses | Names the migration. The old release serves |
| The ledger can't be recorded | The take fails, as in the rows above | Up to one shard for each new node waits, because no node has recovered one yet |
| 0.9.x starts after the point of no return | Its own check refuses `FutureSchema` | It says that a later release migrated the store |
| A 0.9.x process running alone was waiting for its claim at that point | The marked claim is busy for ever | It refuses after at most 80 seconds and names the holder. An embedded engine refuses at once |
| The last new node is lost in the middle | Its shards stay marked and are offered to the next new node | Those shards answer nothing until one registers |
| An old node can't read what a delivery needs | The item stays and is retried | The effect is late |
| A call that shared data can't take yet | Refused before any write | UNAVAILABLE: the upgrade isn't finished |
| The visibility pass can't recover a value | The run is recorded as unresolved | That run misses Text matches until it changes or is repaired |
| A successor's old process never stops | It waits and says for whom | The old process keeps serving |
| The old process is killed | The claim expires after 60 seconds, then the 5 minutes run | The service is silent for about 6 to 8 minutes |
| A successor dies after asking for a handover | The holder ignores the request once it is 15 seconds old, or takes the claim back 10 seconds after its release | None, or a gap of those 10 seconds, the drain and a recovery |
| A 1.32 process running alone is started on a fleet's store | It takes every shard, as 0.9.x does | The fleet's nodes lose them. The runbook warns of it |
| A 0.9.x process running alone is started on a fleet's store | Before the first move it does the same, as today. After it, it refuses | As the row says |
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
| 0.9.1 reads `FAR_EXPIRY` without an error, in its placement read, its renewal loop, its start and its claim | A read that failed would stop the old nodes | 1.8 |
| 0.9.1's statements lose every race with a 1.32 take on DSQL, and its claim code with the transaction that marks the claims | The one-way rule rests on it | 1.8 |
| A real 0.9.1 node follows moves over a route stream that stays open, and connects again when a 1.32 controller stops | Otherwise its routes are up to 30 seconds old, or nobody hears it again | 2.10 |
| 0.9.1's serving nodes ride out schema changes on `shard_lease` and other busy tables, and give up no shard. 0.9.1 gives one up after more than three failed renewals in a row, one a second | The schema grows beside them | 6.4 |
| How many migrations 1.32 adds and of what kind, and how long they take | A start waits for them | 6.4 |
| How many DSQL connections both releases hold together, and whether 1.32's count in DynamoDB includes 0.9.1's | Up to twice the nodes run, and the cluster has a limit | 6.4, 10.3 |
| Every stored form that the 1.32 lanes have added is one that 0.9.1 reads or that this design holds back | A missed form stops old nodes' task discovery | 3.4 |
| 0.9.1 never writes the state behind the three differences in derived work rows | Otherwise a take could leave a wrong row | 3.5 |
| How long the visibility pass takes, and its effect on live traffic | It goes into the runbook | 7.7 |
| How long recovery takes on small stores | It is most of the gap of a process running alone | 8.8 |
| How a load balancer's timing fits the 30 seconds of settling, and what early stops of old nodes cost | Clients must reach the new nodes when the first shard moves | 10.3 |
| How long the commit that takes a place adds to a shard's silence | It is paid once for each batch of offers to a node | 10.3 |
| How the Java SDK treats INTERNAL on a history read | It goes into the runbook. Go's treats it as permanent and the Rust core retries it | 10.3 |

## Testing Strategy

- **Property-based tests** (`proptest`), each tagged `// Feature: online-upgrades, Property N`:
  - Properties 1 to 4 and 16 in `crates/tokeira-storage`, against a model of the lease rows, the claims and the ledger
    that runs 0.9.1's statements as well as 1.32's;
  - Properties 5, 6 and 17 there and in `crates/tokeira-runtime`, over states that the kernel generates, with 0.9.1's
    copied decoders and encoders;
  - Properties 8 and 10 in `crates/tokeira-controller`, over the pure placement function and a model of the rows,
    streams and passes of several controllers;
  - Properties 7, 9, 11, 15 and 18 in `crates/tokeira-runtime` and `crates/tokeira-engine`, with the in-memory store and
    a paused clock;
  - Property 12 in `crates/tokeira-edge`;
  - Properties 13 and 14 in `crates/tokeira-projection`.
- **Model check.** `spec/tla/31_one_way_lease.tla` models takes, renewals, releases, fenced writes and starts of both
  releases, with the ledger and the ownership claims. A start is two steps, the schema check and the claim, so that a
  0.9.1 process can wait between them. Negative configurations show what breaks when a release clears the owner, when
  the expiry isn't far ahead, when the mark comes before the ledger rows, when the claims aren't marked, and when a
  fleet marks beside a held claim.
- **Live DSQL runs,** each on throwaway clusters that are deleted afterwards:
  - old and new lease and claim statements racing (group 1);
  - schema changes beside serving `v0.9.1` nodes (group 6);
  - the visibility pass on 100,000 runs (group 7);
  - a handover from a `v0.9.1` process (group 8);
  - the whole upgrade of a fleet from `v0.9.1` (group 10).
- **Simulation.** A turmoil scenario runs two controllers, three old and three new nodes with lost and restarted ones,
  hosts that go silent without closing a connection, drains during a take, and takes that fail on one node or on all. It
  checks Properties 2, 7, 8 and 18 end to end.
- **The previous release's decoders** stay in the test suite. When a release is cut, its own are copied in, for the next
  upgrade (Requirement 19).

## Specs and Documentation This Changes

- **`docs/operations/upgrades.md`** (new). The steps for a fleet and for a process running alone. For each: what stops
  answering, for how long, whether that grows with stored data, what refuses and why, and measured times. It starts with
  what doesn't survive, 0.9.x's schedules and running batch operations, and with the way back. It lists the calls that
  are refused until the upgrade is finished. It gives the longest stop timeout for the older controllers and what a
  longer one can cost, and has the operator start the new nodes when the last of them has ended. It says what to do when
  the new nodes name a shard that answers nothing: keep the old nodes, and repair what the error names. It says that a
  process that has handed over doesn't step in again, and that lists keep 0.9.1's text for a memo of a run that closed
  in between.
- **`docs/operations/visibility-upgrade.md`:** the background pass, `status` and `repair`.
- **`docs/operations/outbound-recovery-cutover.md`:** removed.
- **`docs/architecture/035-placement-and-membership.md`, `037-dynamic-placement.md` and
  `090-failover-and-recovery.md`:** the data version, the one-way move and pushed routes.
- **`docs/architecture/050-dsql-storage.md`:** marked leases, prepared migrations and shared forms.
- **`crates/tokeira-storage/AGENTS.md`:** migrations only add, the ledger is recorded at the first move, and a new part
  of a run's state is a section. Its sentence "only version 2 is written", about namespace documents, becomes: version 1
  until the store's upgrade is finished, and version 2 from then on.
- **Specs:**
  - `bundle-lease-fence` and `shard-placement-membership`: the mark, the data version, the one-way move, offers taken
    side by side, what follows a failed take, a drain or a stop during a take, and the end of a stream;
  - `controller-silent-node`: a released row counts as free, a controller that stops ends its node streams, and a node
    pings its controller;
  - `distributed-schema-startup-check` and `managed-embedded-dsql-schema-bootstrap`: listener nodes prepare, and the
    ledger comes later;
  - `single-node-claim` and `managed-embedded-dsql`: the marked claims, both of them read as one, the successor and the
    handover;
  - `bounded-visibility-apply`: the stopped upgrade and the copy retire;
  - `outbound-dispatch-recovery`: its cutover retires;
  - `durable-deadlines-immediate-serving`: its conversion ships in a release after 1.32 and follows this path.
