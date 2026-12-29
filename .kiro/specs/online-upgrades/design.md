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
3. **The schema grows early and its ledger rows come late,** just before the first shard is given up. Older nodes can
   restart until then.
4. **New run data goes where 0.9.1 doesn't look:** into sections of a state that it skips, and behind the last event of a
   history batch. Old nodes can still read a moved run. They need that for work between shards, for task discovery and to
   answer polls.
5. **Data that every node shares keeps its 0.9.1 form** until the store shows that no old node is left. Until then a few
   calls are refused with an answer that clients retry (Requirement 12.6).
6. **Visibility is rebuilt in the background** once the upgrade is finished.
7. **A process running alone** has nobody to move its shards to. Its successor prepares beside it and waits for its
   claim.

A fleet keeps answering, except for each shard during its own move. A process running alone and an embedded engine have
a gap of about 1 to 3 minutes when they leave 0.9.x (Requirement 15).

The comparison of 0.9.1 with 1.32 comes from the source. The evidence table distinguishes source checks from
behaviour that needs a live upgrade.

## Dependencies and Non-Goals

**Needs:**

- **`controller-silent-node`**, so that a lost node's shards are offered again once their leases lapse, about 35 seconds
  after its last renewal. 0.9.1's controller never offers them. The 1.32 controller offers them.
- **`bundle-lease-fence`** and **`single-node-claim`**: the epoch fence, the claim and its waits.
- **`bounded-visibility-apply`**, whose recovery and ordered-word steps become the background pass.
- **1.32's durable schedules and batch operations**, so that schedules created on 1.32 survive its restarts. Each has
  SQL tables of its own in V137 through V143.

**Non-goals:**

- **A way back once the migrations are recorded.** Only a backup brings 0.9.x back.
- **Copying schedules or batch operations** from a 0.9.x process.
- **Removing the acquisition sweep.** `durable-deadlines-immediate-serving` does that. Until it lands, each move costs a
  sweep that grows with the shard's runs.
- **Upgrading from releases before 0.9.0.** Such a store goes to 0.9.1 first.
- **A new dependency, dynamic configuration or a system workflow.**
- **A kernel that knows of upgrades.** It gets what Requirement 22.2 lists and nothing more: four corrections, and
  `HistoryEventKind::continued_run`, which only reads an event.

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
    Note over N: 30 s later a new node records, then the move begins
    N->>S: record the ledger rows, mark both claims (point of no return)
    loop each shard, ten at once on each new node
        C->>O: give up this shard, once a new node has a place for it
        C->>S: that place is taken
        C->>N: take this shard
        N->>S: marked lease, new epoch, then the sweep
        C-->>O: new route
    end
    N-->>Op: no shard can go back, the old nodes can be removed
    Op->>O: stop
    C->>S: finished: all leases marked, every shard served for 60 s, no old node for 2 min
    N->>N: shared data takes its new forms, within 5 s
    N->>S: the visibility pass starts, in the background
```

**Any order is safe. Controllers first is the order that keeps answering.** The lease rows hold the progress, so a
restart of any controller or node in the middle loses nothing.

### Why a shard can't go back

0.9.1 takes a lease when `owner IS NULL OR lease_expiry <= now`. A marked row always has an owner and an expiry in the
far future, so that test fails. Refresh, renewal and release each name an owner, and the owner of a marked lease is never
a 0.9.1 process. While somebody holds the lease, it is a node of 1.32 with a random id. Once the lease is released, it is
the all-zero id, which no process has. That leaves two ways round, and each is closed elsewhere:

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
| A client's start, or a worker's poll, that reaches the wrong node | UNAVAILABLE, and the client retries. It isn't forwarded |
| A worker's reply to a workflow task, and task offers and starts between nodes | Forwarded to the owner, in messages that haven't changed |
| Answering a poll, as the home of a task queue, with a task of a moved run | The run's owner starts the task, and the old node reads the history, which it can decode |
| Workflow and activity task discovery | It reads the state, which it can decode, and offers the task only for a row that it derives from it itself. It passes over any other without a word. So what it reads makes it derive 1.32's row (component 8) |
| Visibility lists, and publishing the entries of a partition it still owns | It reads the memo, whose metadata is text in the form that 0.9.1 gives it |
| A standalone activity that 1.32 has worked on | It reads the failure in the field it knows, and answers or calls back with all of it. Writing the activity back drops the fields it doesn't know |
| A worker deployment that 1.32 has written | It reads and rewrites it without loss, because 1.32 keeps to its form |
| Accepting or sending work between shards | It works, except for work that the node would do with a loss that stays, such as a child start with a version override. That work it declines, and it waits until the shard has moved (component 11) |
| A history read, when the node has no route or an old one | It answers from the store, with each event in 0.9.1's form. What that form can't hold is missing there (component 8). The controller's open route stream keeps this to 30 seconds after the node's controller has ended, and to a moment while the shard moves. If that controller's host is lost, it lasts until the node is stopped |
| A scheduled start from its own memory | It fails and that occurrence is lost, as it is today for a workflow on another node's shard |

### A process running alone

```mermaid
sequenceDiagram
    participant P as Old process (0.9.x)
    participant X as Successor (1.32)
    participant S as Store
    X->>S: prepare the migrations, not in the ledger
    X->>X: warm up, listen, ready, answer UNAVAILABLE to every call
    X->>S: look at both claims every 250 ms
    Note over P: Told to stop. Closes its listener
    Note over P,X: The gap begins
    P->>P: wait for open requests, up to 60 s, then drain
    P->>S: release the claim
    X->>S: take the claim
    X->>X: build the services
    X->>S: record the ledger rows, mark both claims (point of no return)
    loop each shard, ten at once
        X->>S: marked lease, new epoch, then the sweep
        Note over X: this shard answers
    end
    X->>S: finished, once every shard answers
```

The successor listens before the old process stops, because many platforms stop the old process only when the new one is
ready. Until its shards are recovered it answers UNAVAILABLE. So as soon as a load balancer counts it in, a share of the
calls fails and is retried, before the gap begins. On one host the two need ports of their own, for gRPC and for the
metrics. Where there is only one port, the operator stops the old process first, and the new one's start adds to the gap.
Both can name the same callback address, because the successor binds it only when it has the claim.

## Components and Interfaces

### 1. Data version (`crates/tokeira-types/src/data_version.rs`)

```rust
/// Raised by a release that stores something the release before it can't read,
/// or that adds a migration. 0.9.x has none, which every reader takes as 0.
pub const DATA_VERSION: DataVersion = DataVersion(1);
```

It isn't the release number, so patch releases that store nothing new can be mixed and taken back. `tokeira-types` is
already a dependency of the storage, runtime, controller and engine crates.

A release that raises the number always brings a migration. The last migration in the ledger is how every process sees
that the release's migrations are recorded. Without one, nothing would tell the store from that of the release before.

### 2. The marked lease and the marked claims

**The lease** (`crates/tokeira-storage/src/dsql/run_repository/leases.rs`).

Two nullable columns, `held_until` and `data_version`, join `shard_lease`. Every take, refresh and release of 1.32 writes
both, and `lease_expiry` gets the constant `FAR_EXPIRY`, 1 January 2200. It is a real date and not `infinity`, because
0.9.1 reads the column into its own time type.

```sql
-- Take: a free or lapsed lease, whoever wrote it, of this data version or an older one.
UPDATE shard_lease
SET owner = $2, epoch = epoch + 1, lease_expiry = $far, held_until = $3, data_version = $4, node_endpoint = $5
WHERE shard_id = $1
  AND COALESCE(data_version, 0) <= $4
  AND (owner IS NULL OR COALESCE(held_until, lease_expiry) <= $6)
RETURNING epoch;

-- Release: the whole mark, on an unmarked row too. An owner stays in the row, so that
-- 0.9.1's `owner IS NULL` never matches. $nobody is the all-zero id.
-- $free is a constant, 1 January 1970: free now, by anybody's clock.
UPDATE shard_lease
SET owner = $nobody, epoch = epoch + 1, lease_expiry = $far, held_until = $free,
    data_version = CASE WHEN COALESCE(data_version, 0) < $4 THEN $4 ELSE data_version END,
    node_endpoint = NULL
WHERE shard_id = $1 AND owner = $2 AND epoch = $3
RETURNING epoch;
```

- The first insert of a row and the refresh write the same columns as the take. The renewal changes only `held_until` and
  the endpoint.
- **A released lease belongs to the all-zero id.** A process running alone leaves another owner's live lease in place
  and retries after five seconds. Only 0.9.1 frees leases under the names it reads at startup.
  Its refresh looks at the owner and at an expiry that hasn't passed.
  With its own name still in the row, that 0.9.1 node would get the shard back. The name has to be a UUID, because
  0.9.1's edge reads the owner as one.
- **A release writes the far expiry and the data version as well.** A freed row of 0.9.1 would otherwise keep an expiry
  that passes, and a 0.9.1 node could take it.
- `BundleLease` gets `data_version`, and `lease_until` for the expiry, which the repository computes as
  `COALESCE(held_until, lease_expiry)`. Every reader of `lease_expiry` uses it, the placement read in
  `crates/tokeira-storage/src/dsql/run_repository/placement.rs` included.
- **"Free" is `is_free()`:** no owner, or `held_until` equal to `$free`. Placement and routes ask it. Without it the
  controller would take a released row for an owned one, wait for it to stand unchanged for 30 seconds, and send clients
  to the node that has left, at every clean restart from 1.32 on.
- The in-memory repository follows the same rules. Its snapshot leaves the data version and the far expiry out, so its
  bytes don't change. A missing version counts as 0, and a lease without an owner as free.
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
  or below its own. A release sets `held_until` to `$free` and the owner name to `released`. **Before them** 1.32 writes
  the claim as 0.9.1 does, so that 1.32 can still be withdrawn.
- **Only the marking writes a claim's data version.** A process takes its claim before it records. If the take already
  raised the version and the process then stopped, the claim would refuse the release before it, which can still read
  everything in the store. In the upgrade to 1.32 that has no effect, because 0.9.1 doesn't look at the version. In the
  upgrade after it the way back would be closed too early.
- **The row decides which form is written, inside the statement.** The renewal is a task of its own, and the marking can
  come between two renewals. A form that the task remembered would bring back an expiry that passes.
- **Both rows count as one claim.** A process running alone takes its own row only while no other process holds either.
  In 0.9.1 a `tokeirad` and an embedded engine don't see each other's. The take is one transaction that reads both rows
  `FOR UPDATE`. Before the marks it doesn't insert a missing row of the other kind: an `embedded-owner` row without a
  cluster's id would stop 0.9.1's embedded engine after a withdrawal.
- **The 5 minutes after an expiry hold for either row.** A process that takes its own row waits them out if the other one
  expired without a release as well. A process that stops during that wait doesn't release its claim, but lets it expire.
  A release would tell the next process that nobody can be writing any more, while the 0.9.1 process before it still may.
- **A store that 1.32 has created keeps unmarked claims** until the next upgrade records its migrations. Its ledger is
  complete from the start, so `record_prepared` writes nothing there, and 0.9.1 is refused by the ledger.
- **The store's identity.** `embedded-owner` holds the cluster's id and ARN, which a `tokeirad` doesn't know. If the
  marking has to insert that row, it leaves them empty, and the first embedded engine of 1.32 that takes the claim fills
  them in. 0.9.1's engine refuses such a row as another cluster's, which is a refusal too.
- **A backup restored into a new cluster** still names the old one, so an embedded engine of either release refuses the
  store. That check stays, because it keeps an engine off a store that isn't its own. The operator deletes the rows
  `embedded-owner` and `schema-migration` after the restore and before anything starts, and never while a process uses
  the store: without `embedded-owner` two engines could write to the same runs. An engine inserts a missing row again.
  Nothing else in the store names the cluster. A `tokeirad` isn't refused. If the backup was taken while one held its
  claim, the first one on the restored store waits the 5 minutes.
- **A backup of a fleet names a node for every shard.** A 0.9.1 node has a new ID at each start and doesn't release its
  leases at an ordinary stop, and 0.9.1's controller offers no shard whose row has an owner, however long ago the lease
  ended (`compute_desired_placement`, `crates/tokeira-controller/src/placement.rs @ v0.9.1`). So a 0.9.1 fleet on the
  restored store would start, be ready and serve no shard. After the restore and before anything starts, the operator
  sets the owner and the endpoint to NULL and advances the epoch, as `RELEASE_LEASE` does, in every row whose lease has
  expired. On a restored store that is every row with an owner. On the wrong store the condition spares the nodes of a
  fleet, which renew every second. It doesn't spare a 0.9.1 process running alone, which takes its leases once and never
  renews them (`recover_self_assigned_shard`, `crates/tokeira-runtime/src/runtime/membership.rs @ v0.9.1`), so the
  statement is never run while a process uses the store. The autoscaler's lease in the same table may be released with
  the others, because it takes a free lease by itself. A 0.9.1 process running alone releases every lease when it
  starts, and a 1.32 controller offers a lease that has lapsed, so neither needs this. Before the recording the same
  holds for a single 0.9.1 node that stops once the older controllers are back: the operator releases the leases of that
  node, with the same condition.

### 3. The schema: prepare early, record last (`crates/tokeira-storage/src/dsql/migration.rs`)

```rust
/// Applies the missing migrations of a served store and notes each in
/// `prepared_migration`. Never writes the ledger. Runs under a lease of its
/// own, `schema-prepare`.
pub async fn prepare(&self, connection: &mut PgConnection) -> Result<Prepared>;

/// Copies the prepared rows to `schema_version`, with this release's
/// `schema_compatibility` row, and marks both ownership claims, in one
/// transaction. A process running alone passes its own claim. Fails with
/// `ClaimHeld` while another process holds a claim, and with `Fenced` if the
/// caller has lost its own. A repeat writes nothing.
pub async fn record_prepared(
    &self,
    connection: &mut PgConnection,
    own: Option<&OwnershipClaim>,
) -> Result<Recorded>;
```

- **When they run.** `prepare` runs when a fleet node, a successor, a process running alone or an embedded engine starts,
  unless its migration policy says to validate only, and in `tkr schema setup`. `record_prepared` runs before the first
  marked take. While old nodes are left, a new node calls it in the stage `Recording` (component 4), before any old node
  is asked for a shard, so no shard waits for it. If no old node is left, the first take calls it. A process running
  alone calls it just before it takes its leases, and not when it gets the claim, so a start that fails in between leaves
  the way back open.
- **Every caller goes through one method of the lease repository,** `prepare_to_take`. The take itself refuses to mark a
  lease while the ledger lacks one of its migrations, so no caller can skip the step.
- **One process prepares at a time, and any number may record.** Preparing holds the row `schema-prepare` of the claims'
  table. It can't use the row `schema-migration`, which holds the cluster's id and ARN when an embedded engine made it: a
  `tokeirad` and `tkr` know neither. The new row carries one constant for both. Recording needs no lease. Two recorders
  write the same rows, so DSQL lets one commit, and the other finds the work done.
- **Independent indexes build together.** Each table or column addition commits before the next statement. Each
  asynchronous index starts in migration order. A step that needs an earlier index waits for its validation first.
  For example, adding a second index on a new table needs the table, whereas dropping the first index needs its build
  to finish. The test over the embedded migrations checks that no statement passed over a wait names an earlier index.
  Online preparation checks all builds before it notes the submitted steps in order under the lease. Until that is done
  a new node offers no places. Older nodes keep serving through the builds. A process starting alone on one port
  cannot answer until preparation and startup finish. Independent builds on empty tables add the time of the slowest
  build when they fit together. That wait does not grow with the store.
- **At most five builds are outstanding per runner.** On a database refusal of an index statement, the runner
  waits for one of its own builds, then repeats only that statement. With none left it returns the error. Before a
  sixth submission it waits for the first build. Online preparation renews the six-minute lease before each such
  wait and before waiting for the remaining set. Each wait has five minutes, including validation. When the set's
  time runs out, the error names the index still being checked, even if others took part of the five minutes.
  In a full set, at most five
  separate waits and one final wait can cover a submission and its completion, at most 30 minutes in all.
  Each wait consumes at least one build, so the three indexes in V137 through V155 take at most 15 minutes of
  waits in one preparation attempt. Submission, lease calls and a new attempt are separate. Expiry fences the notes.
  Serving nodes keep answering. A process starting alone waits for preparation, independent of stored row count.
- **A repeat checks the catalog.** If creation finds the index already there, the runner checks its definition and
  validity, looking up an unfinished job by name if needed. An invalid index, a failed or cancelled job or an unanswered
  wait stops preparation. The next holder can repeat the additions. The plain runner that creates a store waits before
  publishing each batch in order, so every ledger prefix still has its valid indexes. It overlaps only statements
  identical to the embedded additions. The fenced creation path checks one build at a time. A step that writes data or drops an object waits for the preceding batch.
- **Each attempt to record has a limit,** because a connection to DSQL can fall silent, and a statement then has no end
  of its own. A node of a fleet gives an attempt 5 seconds and tries again after its next look at the store. A process
  running alone gives it 30 seconds and tries again on another connection. It also tries again, after one second, when
  the attempt failed with anything but a refusal, because its commit may have gone through all the same. It goes on as
  long as it holds its claim, which a store that stays away ends within 40 seconds. In an embedded engine the host's
  time limit ends it as well (component 13). An attempt that was given up may still commit. The next one then finds the
  work done.
- **A start that is told to stop while it prepares** checks and notes the submitted steps and releases `schema-prepare`,
  within 30 seconds. It doesn't drop the step, because DSQL would go on with the statement while the next process repeats
  it. After the 30 seconds it ends all the same, and that lease expires within six minutes. Its release has a limit of 5
  seconds.
- **A lost connection doesn't say how far the work got.** So a start looks at the schema again on another connection: a
  `tokeirad` up to ten times in a row, an embedded engine once. All attempts of one start hold `schema-prepare` under
  one owner, so the next attempt has the lease again at once.
- **A start waits for the connection over which it looks.** An embedded engine goes on asking until its start's own
  deadline. A `tokeirad` waits up to 80 seconds each time, as long as one that runs alone tries for its claim in the next
  step. After the first second its log says what it waits for, and a stop ends the wait at once. If no connection comes,
  it ends with an error, about 110 seconds after it began, because its pool has had 30 seconds before. It answers nothing
  in that time. The other nodes of a fleet do, and so does the process that a successor is to replace. A process that
  runs alone leaves its service silent until it has a connection.
- **`validate_only`,** for a `tokeirad` as for an embedded engine, prepares nothing. The process starts on a prepared
  store, and refuses one that lacks a migration. The refusal names both ways on: the policy `automatic`, or `tkr schema
  setup`. In a rollout it stops the first new node.
- **What a start accepts.** The start check gets a third answer, "current except for prepared migrations". A migration
  that is in neither table is applied. One whose checksum differs is refused, as today. So is a served store whose schema
  is older than V136.
- **An empty store** is created as today, ledger included. The transaction that creates it also inserts the
  `store_upgrade` row that says data version 1 is finished, and marks every older conversion and the visibility rebuild
  complete, with the store's own shard count.
- **The controller may run before any node has prepared.** It asks the catalog whether the new columns and the last of
  its new tables, `take_failure`, are there, and remembers only a yes. `prepared_migration` can't tell it, because a store
  that 1.32 created has no such table. Until the answer is yes, it reads the original claim columns and places
  shards on old nodes only when the claims are clear.
- **DSQL permits one schema change in a transaction**, so preparing isn't atomic. Each statement can be repeated safely,
  and a restart carries on. A statement that meets another change of the catalog is repeated as well
  (`migration-runner-occ-retry`).
- **What clients of the old nodes notice.** Some of their calls are held up for a moment while the tables and columns
  are added. Beside three nodes under load these were about 190 calls, and their longest attempt took 0.2 seconds. DSQL
  can also fail a transaction because the schema has changed under it (OC001), so a few calls may be answered INTERNAL.
  In that measurement ten were, all within a tenth of a second.
- **How long it takes depends on the index builds.** Preparing took 9.5 seconds on an empty store, and 39 seconds on that
  busy one with 119,000 runs. There the first of the three builds took 29 seconds, on a new, empty table. No stored row
  is read or converted, so the number of runs doesn't decide the time.

### 4. What the store says about the upgrade (`crates/tokeira-storage/src/upgrade_view.rs`)

One read-only transaction gives every decision below its input, so the leases and the sightings in it are of the same
moment. The decisions are pure functions, so the property tests run them without a store.

```rust
pub struct UpgradeView {
    pub shards: u32,
    /// Shards whose lease carries at least this release's data version.
    pub moved: u32,
    /// Live nodes, from the sightings and from unexpired unmarked leases.
    pub old_nodes: u32,
    pub new_nodes: u32,
    /// The places each new node has free, by the UUID in its id, for nodes
    /// heard from in the last 10 seconds.
    pub places_free: BTreeMap<Uuid, u32>,
    /// Shards that haven't moved: owner, and whether a controller of this
    /// release hears that owner.
    pub waiting: Vec<WaitingShard>,
    /// Shards that nobody holds, moved or not: released, or lapsed by the
    /// store's time.
    pub free: Vec<ShardId>,
    /// Shards whose last take failed and which nobody has served since: every
    /// node that failed one, when, and its error.
    pub failing: Vec<FailingShard>,
    /// Shards whose lease a live new node holds while its sighting still lists
    /// them among its open offers.
    pub recovering: BTreeMap<ShardId, IncarnationId>,
    /// The holder of an ownership claim that the recording has to wait for.
    pub claim: Option<ClaimHolder>,
    /// The last contact with an old node in the last 5 minutes.
    pub old_node_heard: Option<Timestamp>,
    /// The last contact with an old node whose row is still open. For the
    /// finish only.
    open_old_node_heard: Option<Timestamp>,
    /// This release's migrations are in the ledger.
    pub recorded: bool,
    pub finished: bool,
}

pub enum MoveStage {
    Waiting,
    Settling { since: Timestamp },
    Recording,
    Moving,
    AllMoved,
    Finished,
}

/// `before` is the stage and the count of old nodes at the previous read.
pub fn stage(view: &UpgradeView, before: &StageSeen, now: Timestamp) -> MoveStage;
```

- The **controller** reads it on each placement pass: every 5 seconds, and every 250 milliseconds while there is
  something to place before the finish (component 5, "The pass"). After the finish it goes on every 5 seconds, because
  every pass places by it.
- A **node** reads it every 5 seconds from its start, and every 2 seconds from the recording until the upgrade is
  finished. The recording comes before the first move, so the first shards are noticed as fast as the others. It gives
  each read up after the same time, 5 seconds before the recording and 2 after it. So a node learns of the finish at
  most 4 seconds after it, as long as the store answers in time, and Requirement 12.9 allows 5. After a read that failed
  or took longer, the next one gets 5 seconds, until the store is as fast again. Otherwise a store that needs 3 seconds
  for each answer would keep the node from ever learning of the finish. The node takes its readiness, its metrics, the
  release of waiting work (component 11) and the switch of the shared forms from the view. Once a read has shown the
  finish, the node reads only the two claims every 5 seconds for its log and readiness, with 5 seconds for the answer.
- **The read that shows the finish switches the shared forms first,** and only then gives the view to the rest of the
  node. So whoever learns from the node that the upgrade is finished finds that the calls work that had to wait for it.
  A read that fails changes nothing.
- **`Waiting`** lasts while there are fewer live new nodes than old, while no new node is live at all, or while `claim`
  names somebody. After the recording it can come back as long as no lease is marked, for example when a new node is lost.
  The old nodes then keep every shard, and get the free ones by the shard's number, each node one at a time and each
  shard once, because 0.9.1 recovers a shard that it serves already again when it is offered again, and the shard
  answers nothing meanwhile.
- **`Settling` lasts 30 seconds,** so that load balancers have added the new nodes before their first shard answers
  there. It ends early when a live old node goes away, because the platform is then already stopping them.
- **`Recording`** follows, until the ledger shows this release's migrations. Every new node works the stage out for itself
  and calls `prepare_to_take`, provided that a controller of this release has just heard it and hasn't told it to drain.
  One of them records. The controllers place shards as before, so the old nodes go on serving all of them, and get every
  free one while the claims are clear. If it fails, each node tries again at its next look.
- **`Moving`** begins with the recording. With no old node live it begins at once, because nobody serves meanwhile, and
  the first take records.
- **The recording can't be undone, but it doesn't permit a shard to move.** With the migrations recorded and no lease
  marked, the counts and `claim` are checked on every pass. If they allow the move, it begins without another 30
  seconds, also after a controller has restarted. From the first mark on the counts no longer decide placement.
  A claim still stops offers without sending the controller back to placing shards on old nodes.
- **`before` is kept in memory,** so until the recording a controller that restarts counts its 30 seconds again, and two
  controllers can be in different stages for that long. The one that is behind may give a free shard back to an old node.
  That costs one more move and nothing else. The recording comes no later for it, because the nodes count for
  themselves. Once a lease is marked, the rows decide alone.
- **`AllMoved` is about the marks alone.** Work between shards waits for its receiving shard's mark, and the visibility
  pass for the finish. "The old nodes can be removed", and `Finished`, also need `free`, `failing` and `recovering` to be
  empty.
- **A mark, a lease and service are three things.** A mark says that no old node can take the shard back, and nothing
  undoes it. `free` says that nobody has the shard's lease now, because it was released or has expired. Neither says
  that a shard answers: a node that has just failed still has leases, and the view shows its shards as served until those
  expire, 30 seconds after the last renewal. So the texts for the operator speak of marks and leases, and never promise
  that every shard answers (component 7).
- **`recovering` says what a mark can't.** The lease comes before the recovery, so a marked shard with a live owner may
  still answer nothing. Only the holder's own open offer shows that. An open offer of another node, or of one that is no
  longer live, doesn't count. `moved` counts such a shard all the same.
- **`claim` follows the rule by which the marking refuses** (component 2), by the same code: a holder until its claim
  expires, and for 5 minutes after that. The claim of a newer release doesn't count.
- **A later release may write rows that this one can't read in full.** A field that is missing or makes no sense counts as
  its most careful value: no place free, for example, or an old node's stream that is still open. No field fails the
  whole read. Offers and a last take that can't be read are logged, once for each node.
- **A shard on an old node isn't failing,** whatever rows it has in `take_failure`. An older controller that is still
  running can place a shard there after a new node has failed it. Counted as failing, it would stop the move for good.
- **An old node counts even if no new controller hears it,** as long as it holds a lease. So a forgotten 0.9.1
  controller can't make the move begin with too few new nodes.

### 5. The controller (`crates/tokeira-controller`)

**Sightings.** A controller writes one `node_sighting` row for each connected node: its id, its data version, 0 if it
gave none, its address, its places free, the offers and takes whose outcome it still owes, how its last take ended, since
when it has been heard, when it was last heard, and whether its stream is open. It
writes on registration, then every 10 seconds, whenever one of these changes, and when the stream ends. In the stages
`Recording` and `Moving`, and in every stage while a shard is failing, each heartbeat brings a write as well, and
heartbeats that come close together can share one. Otherwise the row of an idle node would be too old for its places to
count, and a retry would come late. A new node sends a heartbeat at least every 5 seconds at all times, whatever
`heartbeat_interval_ms` says, because it can't know whether shards move. Rows older than a day are deleted after the
write of every 10 seconds, all in one transaction of their own, which has room for 3,000 rows. Two controllers that
delete the same rows conflict, and no reservation may fail for that.

- **The address** gives the route to a shard's next owner that holds no shard yet, and so has no lease that names it.
- **The offers** keep the plan from giving a shard a second place. Until a take has committed, the lease row still says
  that the shard is free, and another controller would plan one for it at once.
- **"Heard since"** puts the old nodes into a fixed order: the one that has been here longest is asked first, then by
  the node's id, and each node's shards by their number. An old node that turns up late joins at the end, so it can't
  take the last place from a shard that has just been given up. The time survives a reconnect, until the node has been
  silent for more than 30 seconds. A row that lacks it gets the store's time with the next write, once.
- **When a node was last heard** is the store's time less the age of the last heartbeat. The age includes the time for
  which the write had to wait for an earlier one of the same stream. So a controller that has stopped hearing a node, or
  whose store is slow, can't make it look alive. A node counts as live for 30 seconds after that, and its places count
  for 10. The view reads the rows of the last 5 minutes, because the finish asks when an old node was last heard, and an
  old node's open row for 20 minutes.
- **The row of every node is open or closed,** also that of a node of this release, because it is an old node in the next
  upgrade. The controller that hears the node writes the row as open. It closes the row in two cases only: the node's
  side has ended the stream, or this controller has itself heard nothing from an old node for 2 minutes. A controller
  that stops, or that ends the stream for a reason of its own, leaves the row open, because the node now looks for
  another controller. A row without the flag counts as open. The finish goes by the flag (component 9), and nothing else
  does.
- **For an old node the later contact decides,** because 0.9.1 doesn't number its streams. The one statement that writes
  the row sees to it. A "closed" whose contact is earlier than the row's is refused, so it can't hide a stream that
  another controller has accepted since. An "open" whose contact is earlier leaves the flag as it is, so a slow refresh
  can't open again what a later contact has closed. The later contact stays in the row in every case.
- **Contacts up to 500 milliseconds apart count as the same one,** the 500 included, and then the last write decides.
  DSQL fixes a transaction's time when it begins, and the controller works out the age of the heartbeat after that. So
  two writes about one heartbeat give slightly different times. Without the allowance a node's own "closed" could be
  refused, and the finish would come 18 minutes later. It has to be shorter than a node takes to connect again. 0.9.1
  waits at least a second by default (`default_reconnect_base_delay_ms` in `crates/tokeira-config/src/lib.rs @ v0.9.1`).
  With `reconnect_base_delay_ms` at 500 or less on the old nodes, a late "closed" could win against a new stream, until
  the next write about that stream.
- **The last "closed" of an old node's stream is tried once more** if it fails, after one second and with the same
  contact, because no refresh follows it. A new node's isn't tried again: nothing waits for its row in this upgrade. In
  the next one that row is an old node's. If it has stayed open, it can hold the finish back until 20 minutes after its
  last contact, once. If the row already has a later contact, that is an answer and no failure.
- **An old node's stream is accepted only once its open row is written.** The write comes before the first directive and
  gets the 5 seconds of any call to the store. If it fails, the controller answers UNAVAILABLE. Otherwise an old node
  could leave a controller that writes "closed" and go on with one that can't write. Its row would then say for as long
  as that lasts that the node has gone, and a third controller would record the end of the upgrade. The node keeps its
  shards, serves on and tries again. The write counts as done also when the rule about the later contact keeps the row
  closed. The next write about the stream then opens it, within 10 seconds if the store answers.
- **Before the upgrade's tables exist** there is nothing to write, and the stream is accepted as it comes, provided that
  the store has answered that they don't exist. Its first row follows with the next refresh after they are there. Until
  then no other controller can know of the node. A minute of failed reads of the upgrade or a minute of failed writes
  for that node ends the stream with UNAVAILABLE. A successful read cannot make a missing row visible to a controller
  that sees every shard served for that minute. Once the row is written, the next rule holds instead.
- **A controller that can't write for an old node** for five minutes ends that node's stream, with UNAVAILABLE. The node
  keeps its shards and connects again, perhaps to a controller that can write. It must be an error: after a clean end a
  0.9.1 node never registers again (`run_stream` in `crates/tokeira-runtime/src/membership.rs @ v0.9.1`).
- **A late write loses.** A new node numbers its streams from its start, and the row keeps the number. A write from an
  earlier stream is dropped, and the time never goes back. So a node's previous controller can't undo what its present
  one has written. For a 0.9.1 node, which gives no number, the rule about contacts above holds. The writes of one
  stream follow one another, never side by side: heartbeats, reservations and the last write, which takes all places
  away. The controller orders those writes because the statement accepts any write of the same stream. On the
  controller itself a later stream of a node ends the earlier one.
- **A closing write keeps its own time limits.** Once the stream ends, its deadline no longer applies. A departure
  just before the deadline can still close the row and avoid the 20-minute wait.
- **A lost answer does no harm.** Each write carries the whole row as it is now, and no difference. If a commit's answer
  is lost, the offer isn't sent, and the next write puts the row right, whether the first one committed or not.
- **A slow store or node holds up nobody else.** Each call to the store is given up after 5 seconds. If a node's channel
  is full, its offers wait for a later pass, and the other nodes get theirs.
- **A snapshot older than the last one is dropped.** A registration and a pass read the store independently, and their
  answers can arrive in either order. A controller therefore ignores a snapshot whose store time is before that of the
  last one it used. Otherwise it could offer a shard to an old node by a view from before the recording. If a
  registration has used a newer snapshot meanwhile, the pass that drops its own runs again at once, because the
  registration placed shards on its own node only.

**Placement.** The first matching row decides. A process running alone renews only its claim. After 30 seconds
its shard leases can look abandoned while it still serves. The controller checks the claim even on a finished store,
before reserving a place and again before sending the offer.

| Stage | Placement |
|---|---|
| Either claim blocks placement, in any stage | No controller asks for, reserves or offers a shard. Fleet nodes keep renewing and serving the shards they hold |
| `Waiting`, `Settling`, `Recording` | Free shards go to old nodes, one at a time for each node, as Requirement 5.4 says. New nodes get none |
| `Moving` | Free shards go to new nodes. Each place that is still free after them is planned for the next shard, nodes with the fewest shards first, and that shard's old owner is asked to give it up |
| `AllMoved`, `Finished` | Each controller offers a free shard to the new node of its own that has a place free and the fewest shards, the lowest id among equals. After a failed take, the rules under "When a take fails" come first |

A fleet replacing a process that crashed waits up to 60 seconds for its claim to expire and then 5 minutes for
its last writes. An orderly release costs none of that wait. The wait is independent of the number of stored runs.

A node may queue an offer behind other recoveries for longer than a lease. Before replacing a lease it reads
both claims in the same transaction, without locking them, and declines the take if either blocks placement.

An offer reserved just before the claim can still reach a fleet node, and if that node takes the lease first,
the process running alone retries until the node releases it or the lease expires. If the process running alone
takes the lease first, the node loses the take and gets no further offer while the claim blocks placement.

- **Places free.** A node recovers ten shards at once (`SHARDS_RECOVERED_AT_ONCE` in `tokeira-types`,
  `src/routing.rs`). The controller that hears the node counts: ten, or one while the node's last take is a failed one,
  less every shard that it has offered on this stream or that the node lists as being taken. A shard that is both counts
  once. Only the outcome gives its place back. A heartbeat that names the shard as being taken doesn't, and nor does one
  that doesn't name it at all, because the node may have sent it before the offer arrived. The node names the outcome of
  every offer, even of a shard that it has taken and lost again between two heartbeats, so each place comes back.
- **One heartbeat can name both** an outcome and a new take of the same shard, after a reconnect for example. The
  controller reads the outcomes first, so the new take still holds a place. The takes that a stream's first heartbeat
  lists, begun on an earlier stream, hold places as well.
- **The count is 0** until a stream's first heartbeat, from the moment the node drains or stops, and at once when its
  stream ends. Placement leaves out a node that reports a drain, in every stage.
- **A place is taken before it is used.** The controller commits the lower count, and only then sends the offer. Every
  controller reads leases and sightings in one snapshot. So whoever sees that a shard has moved also sees that its place
  is gone, and asks for no shard on it. A reservation gets 2 seconds in all, the wait for an earlier write of the same
  node included. Running out of time counts as a lost answer. A node whose write is under way is left out when a
  controller picks one of its own, and one whose last offer couldn't be sent comes after the others for 5 seconds.
- **What that costs.** One more commit of a single row before each batch of offers to a node, at most one for each
  shard. The shard is silent while it runs. A whole handover takes six statements in three commits. They cover the old
  node's release, the reservation and four statements to take the lease, including the read of both claims.
  In a live run, commits of whole runs, which write far more, took 70 milliseconds at the median and 537 at the
  95th percentile (`docs/readiness/outbound-recovery.md`).
- **An offer without an answer** holds its shard back for 5 seconds in the plan and on the controller that made it, and
  its place until the node answers or its stream ends. Another controller goes by the plan for 2 seconds. After that it
  can offer the shard to a node of its own, if the shard is still free. The offer may be in the row or on a stream of
  the controller's own. The time is kept by node and shard. A node that hangs and connects again every few seconds would
  otherwise hold the shard for good. After the 5 seconds any other node with a place may get the shard, and an old node
  that serves it may be asked for it. This is safe at any length, because the lease statement lets only one take commit.
  If the first take has committed after all, the row names that node, and the shard is free only when that lease lapses.
  The open offers of a node that hasn't been heard for 10 seconds don't count in the plan, and neither do its places.
- **The owner of a lapsed lease comes last.** It may be hung, so every other node goes before it that has a place and
  owes no outcome for the shard. A node that the controller has seen fail this shard twice since it last answered comes
  after that owner, but only until the owner has failed it as well. From then on the node whose last failure is oldest
  goes next, whichever it is. So the shard gets back to its last owner when no other node can take it, and a node that
  failed twice and works again isn't passed over for good because of an owner that never works.
- **Two controllers work from one plan.** The plan gives each free place a shard. It is computed from the snapshot in a
  fixed order, so controllers that read the same rows get the same plan. Free shards come first, so a shard that was
  given up keeps its place. Failing ones come after the other free ones, so they can't hold those back. A shard whose
  old owner no 1.32 controller hears is left out, so it can't hold a place that nobody can fill. Each controller then
  does its own part. It asks the old nodes that it hears, and offers a free shard if it hears the planned owner. So a
  shard moves from an old node on one controller to a new node on the other.
- **Some things each controller judges by its own clock,** so for a moment the plans can differ: that a lease has
  lapsed, that a shard has been free for 2 seconds, that an offer has gone unanswered for 5 seconds, and that the 30
  seconds of settling are over. How often it has seen a node fail a shard is its own count as well. A lease has lapsed
  when the controller has seen its row unchanged for 30 seconds, as `controller-silent-node` says. A time in the row that
  has passed isn't enough, because its owner may be renewing it now. The view's `free` does count such a lease, for the
  readiness answer only.
- **When the rows differ for a moment,** both controllers may offer one shard. One take succeeds, and the other node
  says that its take was refused. If the controller of the planned owner has gone, the shard stays free, and after 2
  seconds any controller offers it to a new node of its own with a place free. It doesn't do so for a failing shard,
  which keeps to the rules under "When a take fails", nor for one that an offer of its own without an answer still holds
  back. An offer of another controller doesn't hold it back then. If that node needs more than 2 seconds to take the
  lease, two nodes have a place reserved for one shard, and one of them is refused. A place that was reserved for an
  offer that never went out doesn't hold the shard back on the controller that reserved it.
- **No shard is asked for while another waits.** A place counts only if its node was heard from in the last 10 seconds.
  And once a controller has seen any shard free for more than 2 seconds, by its own clock, it asks for no other until
  that one is taken. The same holds while any shard is failing.
- **An ask is repeated.** The release that an old node tries can lose against its own renewal. The controller asks again
  after 5 seconds on the same stream, and at once on a new one.
- **What a loss costs.** Those rules make a shard wait only for its own move while no node and no controller is lost or
  stopped, no take fails and the store answers the controllers' looks in time. If a controller's host goes silent, the
  shards asked for just before, on places of its new nodes, have nobody to offer them. That is up to ten for each of
  those nodes. The nodes notice within 15 seconds (component 6), connect again about a second later, and get the shards
  from the controller that their address then leads to. If a new node is lost or stopped, up to ten shards that were
  given up for it wait for places on the others, about one sweep. A shard of a lost old node goes before those that
  still serve, so a shard asked for at that moment can wait as well.
- **An old node that no 1.32 controller hears** can't be asked. Its shards stay where they are and are served. After a
  minute without a move the new nodes name them (component 7). They move when the operator stops the older controller or
  that node.
- **A 0.9.1 controller that still runs can take a shard back.** If an old node has given up a shard that isn't marked
  yet, such a controller may offer it to an old node of its own before the new node's take. That node serves it, so it
  doesn't count as failing. No 1.32 controller hears the node, so the shard stays there until the 0.9.1 controller stops
  or the node connects to another one. Then it is asked for again. A marked shard can't go back, because its released
  row still names an owner, and 0.9.1's controller leaves such a row alone.
- **The pass** runs again when a heartbeat reports that a shard was given up, or gives a place back while a shard is
  free. A place that a failed take gives back is different: during an upgrade the pass starts only when the failure is in
  the store, so that it sees the failure and picks another node. At other times the next regular pass tries again.
  Otherwise a shard that fails at once would be tried without a pause. A pass also runs when the 5 seconds after a
  shard's last failure are over, and when a node's stream ends, because a node that stops gives up its shards just
  before that. While passes run every 250 milliseconds anyway, the next one is enough for that. With several controllers
  only the one that held the stream looks so soon. The nodes of the others get those shards at their own controllers'
  next regular pass, up to 5 seconds later. A released shard is offered on the next pass, because a released row counts
  as free, though it names an owner (component 2). The stage is checked once more when an offer is put on a node's
  stream, because it can change while the pass waits for a slow one.
- **Its pace.** The normal interval is 5 seconds (`placement_interval_secs`). Until the upgrade is finished, a controller
  runs a pass every 250 milliseconds while there is work: the plan asks for a shard, or a shard is free, failing or on
  its way. That holds before `Moving` too. It goes on for two normal intervals after the last work. Otherwise it keeps
  the normal interval, so an upgrade that waits for one old node costs little: a pass reads the store with six SELECTs in
  one transaction, and with five once the upgrade is finished. Then the pace is never fast again. Reads that keep failing
  are logged once in each normal interval.
- **The first ask waits for the other controllers.** Another controller may still be on its normal interval. If this one
  asked at once, the shard could be given up up to 5 seconds before the controller of its next owner looks. So a
  controller asks only when it has seen work for one normal interval and one second. A pause in the work that is shorter
  than a normal interval doesn't start this time again. So the first shard is asked for up to 11 seconds after the
  recording: up to 5 until the next pass, and then these 6. The old nodes serve meanwhile. A free shard waits for none
  of this. The rule relies on all controllers having the same normal interval.
- **A look that finds no work starts this time again,** if the last work was seen one normal interval ago or longer.
  Another controller can have missed that work, because a shard that is free for half a second falls between two of its
  normal passes. It then still looks only once in each normal interval. On a slow store a node's row can be older than 10
  seconds at some looks. Its places then don't count, so such a look can find no work, and the 6 seconds begin again. The
  old nodes serve meanwhile.
- **A look that fails says nothing about the work.** On a slow store two good looks of a controller can be more than 5
  seconds apart. If every such gap started the time again, that controller would never ask for a shard, and the move
  would stand still while the old nodes go on serving. So a gap without a good look starts it again only when it lasts
  250 milliseconds more than two normal intervals, and 10.25 seconds at least. That is the wait before a look, a read
  that is given up after 5 seconds, and one that takes almost as long. A shorter interval doesn't make it shorter.
- **What a slow store costs.** Two good looks may then be about 10 seconds apart while shards move. A shard that was
  given up waits for the next good look of the controller that hears its next owner, so for about 10 seconds at most
  instead of 250 milliseconds. If that controller is gone, another one offers the shard once it has seen it free for 2
  seconds. That takes two good looks or three, so about 20 seconds at most. Both times hold if the reservation after
  that look commits within its 2 seconds, which include the wait for an earlier write of the same node. If it doesn't,
  no offer goes out, and the next look tries again. So the shard answers nothing until a reservation commits in time,
  however long the store's writes stay that slow. If a controller's good looks are further apart than those 10 seconds,
  it asks for no other shard, and one that was given up before waits until a look succeeds. All these waits come on top
  of the shard's own move, and none grows with the data.
- **The routing generation** that 0.9.1's controllers count in the store is advanced after the placement, at most every 5
  seconds. If that fails, the controller logs it and the placement stands.
- **Reserving places is for the move only.** At other times nobody is asked to give up a shard for another node, so there
  is nothing to reserve for.

**When a take fails.** Today that ends the node's stream, and a node without one gets no shards. Here the stream stays,
because other takes are running on that node, so placement has to know about the failure. The controller that hears the
node writes a `take_failure` row: the shard, the node, the time, and the error's first 200 characters without NUL, which
DSQL refuses. It does so in the transaction that gives the place back, so nobody sees the place without the failure. And
it can do so when the node itself can't reach the store. The failure is written even if the node has a later stream by
now and the rest of the write is dropped, because it did happen. Every controller reads the rows in the snapshot, so the
plan stays one plan. These rules hold in every stage:

- **Another node is next.** A failing shard goes to a node that has a place and hasn't failed it, the one with the fewest
  shards first. Without this the fixed order would choose the same node again and again. If every node with a place has
  failed it, the one whose last failure is oldest gets it, 5 seconds after the last failure on any node at the earliest,
  one that has left included. So a shard that no node can recover is tried again for as long as it takes, one try at a
  time.
- **If no offer reaches a failing shard for 30 seconds,** each controller can offer it to a node of its own.
  A new failure or a pending offer starts the wait over. A controller whose best candidate has failed the shard
  waits 5 seconds longer, so that another controller can offer it to an untried node first. If only failed nodes
  are available, the shard can stay silent for those extra 5 seconds. Neither wait grows with the number of runs.
- **A failure counts until the shard serves,** however old it is. A try can take minutes. If a failure counted for a
  fixed time only, two nodes with few shards could fail in turn, each time after the other's failure had run out, and a
  third node with more shards would never get its try.
- **Healthy shards come first, in every stage.** A pass gives places to the free shards that aren't failing, and then
  to the failing ones. So a shard that no node can recover never holds back one that would answer.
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
  deletes nothing. The delete is one transaction for the shard, which has room for 3,000 rows. It is repeated as long as
  the view still shows a failure of a shard that serves, because another controller may write one at the same moment.
  Rows aren't deleted for their age: a shard can fail for longer than a day.
- **A refusal is no failure.** Another node held the shard, perhaps because it has just won the race for it, or this one
  drains or stops. A take that a drain or a stop ends counts as refused. The shard is offered again on the next regular
  pass. A pass that a returned place starts leaves it out and offers other shards. Otherwise two refused shards could
  take turns without a pause. While one waits for this, no old node is asked for another shard.

**Routes.** `subscribe_routing` keeps the stream open. It sends the snapshot, then one difference for each change of the
table. A reader that is slow gets one difference for all that it has missed. For a shard between owners the table names
the next owner, and `RefreshBundle` makes the same choice. 0.9.1's client applies such updates already
(`RoutingSnapshot::apply_delta`, `crates/tokeira-types/src/routing.rs`), so its nodes learn each move without a change
to them.

- **"At once" means with the pass that sees the change.** While shards move, that is within 250 milliseconds. If the new
  owner reports to this controller, its heartbeat starts the pass. Otherwise it is within one normal interval. A read
  that is slow or fails comes on top. The same node with a higher epoch is a change as well. A shard without a lease row
  has the epoch 0.
- **Who is named next:** the node whose row shows a recent offer of the shard, then the one that the plan gives it to,
  then one that this controller has just offered it to, then the one named last if it is still live, then the live new
  node with the fewest shards. Before the move an old node can be named. If nobody can be named, the last route stays.
  Two controllers can name different nodes until the take.
- **Generations belong to a stream.** The client takes a change only if its base is the generation it holds, and drops
  the stream otherwise. So each stream numbers its own: the snapshot is 1 and each change adds one. A snapshot replaces
  whatever the client held, so a client that connects to another controller, or again to the same one, starts afresh.
- **A client may drop a route.** If it forwards a call to the next owner before that node has taken the shard, the
  answer is "not the owner", and 0.9.1's cache removes the route. The take advances the epoch, so the shard's entry has
  changed and is sent again. Until then the node has no route for the shard and treats its runs as its own. On a new node
  a change from the stream and a route that a call has just fetched both take effect, whichever comes first.
- **A controller that can't read the store ends its routing streams.** Otherwise its nodes would follow their old routes
  while another controller moves shards. It does so with UNAVAILABLE when its last good read ended longer ago than three
  times the normal interval, or three times 5 seconds if the interval is shorter, and one store timeout of 5 seconds. By
  default that is 20 seconds. So two passes that fail in a row end no stream: the third still has its 5 seconds to read.
  A pass that finds nothing new counts as well. A new subscriber waits up to 5 seconds for a table that is young enough,
  and then gets UNAVAILABLE too.
- **The node keeps its routes and tries again:** after one second if the stream had worked. If it brought no table, the
  wait grows to 5 seconds at most, because the shards change nodes just when a store that was down answers again. It
  grows to 30 seconds only for streams that close after one table, as a 0.9.1 controller's do. So the node soon finds a
  controller that can read, if there is one. A node that starts waits 10 seconds for its first table, and asks again
  within them if it is refused. If the store itself is down, the nodes keep their last routes.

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
"controllers first": it doesn't register and tries again with the same back-off as a lost connection. What the node then
reports is in component 7.

The check and the registration may reach different controllers behind one address. So a placement without a data version,
or with a lower one, is refused whole, and the client closes the connection and starts again. That holds for an empty
placement too. An older controller sends one at once, and it counts every connected node as one of its own. Each free
shard that it planned for this node would wait for the refusal. An order to drain is obeyed whatever its version,
because it takes nothing.

**Offers don't block the stream.** The controller frees shards one by one, so a node gets its ten in several directives.
The stream's loop hands each offered shard to a task of its own, up to ten at once, and goes on reading and sending
heartbeats. A shard that is already being taken isn't taken twice. So each shard is silent for its own take and sweep,
and the node stays live in the sightings while it sweeps.

- **Every take ends with an outcome,** and that ends its task and nothing else. The node names the shard and the outcome
  in a heartbeat at once, and the controller gives the place back and plans again. A second offer of a shard whose take
  is still under way isn't refused by itself. The one outcome of that take answers it.
- **An outcome counts as carried once it is queued,** so it can be lost with its connection. The controller therefore
  goes by `serving_bundles`, `last_take` and the leases, which every heartbeat or pass repeats.
- **A store that doesn't answer ends a take.** A connection to DSQL can fall silent, and a statement then has no end of
  its own. A take waits 4 seconds for each of its two answers, the one that the migrations are recorded and the one with
  the lease. The wait for a connection is part of the 4 seconds. The controller gives an offer 5 seconds, so the next
  offer begins a new take and doesn't fall into the old one. Each answer that the recovery waits for has 30 seconds,
  including the wait for earlier writes to the shard on this node. The wait for a connection doesn't count, because a
  recovery that gave up its place in the line would begin again and queue behind the others. A list only reads, so one
  that gets no answer is asked for once more, over another connection. A repair that gets none ends the recovery. Up to
  99 others can be under way then, and each ends as soon as it can. One that waits for a connection leaves the line at
  once, and the callers behind it move up. One that has a connection finishes its call, which may be in the middle of a
  transaction. None starts another call. A whole recovery has no limit, because it grows with the shard. Without these
  limits the node would go on renewing the lease of a shard that never answers.
- **How long a shard stays silent before the node gives it up,** from the moment at which the answers stop:

  | What doesn't answer | How long |
  | --- | --- |
  | One connection, under a list | 30 seconds, and then the recovery goes on. The second list may first have to wait for a connection |
  | One connection, under a repair | 30 seconds, and up to 30 more for the repairs that have a connection. How long the line is makes no difference |
  | The store, while the renewals still get through | 60 seconds at most, after a list as after a repair. For a list, the wait for the second connection comes on top |
  | The store altogether | At the latest until the shard's lease runs out, 30 seconds after its last renewal. In a process that runs alone, at the latest until it loses its claim, 40 seconds after that was last confirmed and so 20 to 40 seconds after the silence began |
  | Nothing is silent, but every connection is in use | The recovery goes on, as slowly as its turns in the line come. If no connection frees at all, the renewals wait as well, and it ends with the lease or the claim |

  None of these limits grows with the stored data. A shard that was given up is taken again, by this node or another, and
  its recovery begins anew. That does grow with the shard. The other shards answer meanwhile, as far as the store does.
- **A lost race for a shard is no failure.** Two nodes can ask for one lease at the same moment, and DSQL then refuses
  one of the transactions when it commits. That node repeats the whole transaction, with a new snapshot, up to three
  times and within the same 4 seconds. It then finds the winner's lease and reports a refusal. So no failed take is
  recorded, and the node still gets up to ten shards. A transaction that loses every attempt is a failed take.
- **A statement that nobody waits for may still commit.** Then the row names this node, which doesn't know it. Nobody
  renews the lease, so it lapses, or the node's next take of the shard refreshes it.
- **A failed take releases the lease at once,** by its epoch. It tries up to three times and waits 1, 2 and 4 seconds for
  the answer. Without the release the shard would wait 30 seconds for the lease to lapse before another node could try.
  It still does if the release can't be written. The take is reported as failed all the same, and the lease row names the
  node until the lease lapses. A sweep that fails once therefore costs the shard one more take and sweep.
- **A renewal has a limit as well.** It waits for a connection as long as the lease lasts, because one that gave up its
  place in the line would only queue again behind the others. Once it has the connection, the store has 4 seconds to
  answer. Without an answer the node doesn't use that connection again and asks once more, until the lease has run out by
  the node's own clock. Such a silence isn't counted among the failed renewals that end a lease early. When the lease has
  run out, the node ends its work on the shard.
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
2. It refuses every offer that hasn't started, and every later one, except a second offer of a shard whose take is still
   under way.
3. A take whose lease statement is on its way is awaited, because only its answer says whether the node owns the shard.
   A sweep under way is ended. Both are short, so a drain doesn't wait for a recovery.
4. It releases every shard that it owns, those included, each by its own epoch, and up to ten at once. One release that
   hangs doesn't hold up the others. Outside a drain or a stop it gives shards up in the order in which it was asked.
5. Only when no take is under way may it judge itself safe to terminate, or end its process.

A stop waits for all this for at most one lease duration, 30 seconds. A lease that is still held then lapses by itself.

**Old nodes keep 0.9.1's client.** They give shards up one after another, in the order asked, each with one short
statement.

### 7. Readiness and the operator's view (`crates/tokeira-engine/src/observability.rs`)

The first row that fits decides:

| What the node knows | `/readyz` of a new node | Reason it gives |
|---|---|---|
| It has got the signal to stop, or stops by itself | 503 | `this node is stopping` |
| A process running alone holds either claim, in any stage | 503 until the migrations are recorded, then 200 | `waiting for the process that holds tokeirad-owner to stop: <owner>`, with the actual claim name |
| A claim expired without a release and its last writes can still commit | The same | `waiting until <time>: <owner> ended without releasing embedded-owner`, with the actual claim name |
| Only older controllers answer, and the node serves no shard. It doesn't know that the migrations are recorded | 503 | `waiting for controllers of this release` |
| The same, and it knows that they are recorded | 200 | `controllers of an older release answer and give this node no shard; replace them with controllers of this release` |
| Finished, or no upgrade | 200 | as today |
| It hasn't read the store yet, or the new tables aren't there. It doesn't know that the migrations are recorded | 503 | `waiting for the first look at the upgrade` |
| It hasn't read the store yet, and it knows that the migrations are recorded | 200 | `the upgrade can't be read from the store yet` |
| Fewer live new nodes than old, or none, and no shard has moved | 503 until the migrations are recorded, then 200 | `waiting for nodes: 1 of 3 on this release` |
| A shard free, failing or under recovery for a minute, moved or not | 200 | `moving: 12 of 32 shards on this release; shard 7 answers nothing: ` and the cause: `node <id> is recovering it`, `node <id> failed to take it: <error>` or `no take of it has failed`. If every lease is marked and one is free, it begins as in the row for that |
| This node's last try to record the migrations failed, and they still aren't recorded | 200 | `moving: 0 of 32 shards on this release; its migrations can't be recorded: <error>` |
| Some shards haven't moved, and none has for a minute since the recording | 200 | `stalled: 12 of 32 shards on this release; shards 3 and 7 stay on node <id>, which no controller of this release hears` |
| Every lease marked, and some free | 200 | `no shard can go back to an older node; 2 shards have no live owner` |
| Settling, recording, or moving. Also when every lease is marked and a shard is failing or under recovery, but none is free | 200 | `moving: 12 of 32 shards on this release`, in the second case `32 of 32` |
| Every lease marked, and none free, failing or under recovery. No old node is live, and only an old node's open row holds the finish back | 200 | `no shard can go back to an older node; the older nodes can be removed. The upgrade waits for an older node whose controller has not confirmed its departure, last heard 240 s ago` |
| Every lease marked, and none free, failing or under recovery | 200 | `no shard can go back to an older node; the older nodes can be removed` |

- **The node logs the same wait**, naming the holder and saying `this node keeps its shards and takes no new ones`.
  The readiness answer includes those words once the node knows of the recording.
- **Once the migrations are recorded, a node stays ready,** whatever the counts or a claim say, also when controllers of
  the older release are put back, and also when it serves no shard. Many platforms take a release back when its nodes
  turn "not ready". Before the recording that is right, and 0.9.1 carries on. After it 0.9.1 can't start, so the
  platform would remove the only nodes that can. The answers for the counts and for a claim then have an ending of their
  own: `; older releases can no longer start on this store`.
- **How a node knows of the recording:** its start found the migrations in the ledger, a later read of the store did, or
  the node has served a shard, because no shard moves before the recording. It never forgets it again.
- **The one exception.** A node that started before the recording, has served no shard, and hasn't been able to read the
  store since, can't know of the recording and may answer 503.
- **A stopping node answers 503 from the signal on,** so that a load balancer sends it nothing new while it gives up its
  shards and its open calls end. A node that stops by itself, for example because its controller's placement
  configuration doesn't match its own, answers so from the moment it begins.
- **Older controllers are named after the upgrade as well.** If somebody puts them back when it is finished, a node
  without a shard says so again, because such controllers give it none.
- **Only the text of an error is redacted,** not the whole answer. An error that holds a word like "token" must not hide
  the number of the shard.
- Metrics: `tokeira_store_upgrade_shard_count`, `tokeira_store_upgrade_moved_shard_count` and
  `tokeira_store_upgrade_is_finished`.
- One log line each for preparing, the point of no return, a stalled move, a shard that answers nothing, the old nodes
  that can be removed, and finished. When every lease is marked, a node also logs how many shards have no live owner,
  once for each change of that number, and again after it has logged that a shard answers nothing. Each node counts the
  minutes itself: from the last time it saw the number of moved shards grow, and from the first time it saw that shard
  free, failing or under recovery. A change among these three doesn't start the minute again, because the shard answers
  nothing all the while.
- **While a shard is free, failing or under recovery, no answer says that the old nodes can be removed,** within the
  first minute either. With every lease marked, the answer counts the free shards, those among them that have failed
  included. If none is free, but one is under recovery or failing, the answer goes on with the count of moved shards,
  `32 of 32`. If the move has stalled too, it names both: the shard that answers nothing first, then the shards that
  are left.
- **"Can be removed" is about the old nodes, and no promise that every shard answers.** Removing them takes no shard out
  of service, because none can go back to one. A new node that fails after that text still has its leases for up to 30
  seconds. Then the answer changes to the count of shards without a live owner.
- **A controller logs that text 10 seconds after the last gap,** two of its normal passes. For a moment after a node has
  connected again, its row lists no takes yet, and a shard that it is recovering looks served. A node goes by its last
  read, so its answer can be ahead for that moment.
- **An old node whose controller hasn't said that it is gone** can hold the finish back for up to 20 minutes (component
  9). The answer then says that, and how long ago the last such node was heard. The node logs the wait once,
  even if it has already said the old nodes can be removed. If an old node is heard again and falls silent again,
  the node logs the new wait once. The increasing age alone causes no log entry.
  Neither names the node. The answer goes by the row that holds the finish back, also when another old node has left
  since. While an old node is live, the answer doesn't say it, because removing that node is the operator's next step and
  nobody can have confirmed its departure yet.
- A stalled move and a failing shard keep 200, because the new nodes hold shards that only they can answer for.
- **A process running alone** has a table of its own (component 13).
- **An old node's readiness doesn't change.** It stays ready with no shards, so removing the old nodes is a step for the
  operator or the platform, once the new nodes say that they can be removed.

**What a platform costs that stops old nodes as soon as new ones are ready.** A stopping 0.9.1 node closes its listener
and goes on obeying the controller while its open requests last, up to 60 seconds with waiting workers. The move goes on
in that time. A shard still on the node when it exits waits for its lease to lapse, 30 seconds after its last renewal,
and is then taken and swept. That is what a crashed node costs, and no more.

### 8. Run data that older nodes can read (`crates/tokeira-storage/src/codec.rs`)

At the tip a run's state gets the envelope `TKW5` or `TKW6` when it holds data that 0.9.1 doesn't know. Those envelopes
stop an older release from rewriting a run and dropping that data. Here an older node can never write a moved run, so
they aren't needed, and no release has written them.

- The envelope is always `TKW4`. What `TKW5` and `TKW6` carry moves to optional state sections with tags that 0.9.1
  doesn't know. A store that a development build has filled with those two is created again: a run in one of them is
  damaged data to 1.32 (component 10).
- **Which state may be in a section.** A release that can still write a run must be able to lose one: it skips a section
  that it doesn't know, and drops it when it writes the run back. 0.9.1 can't write a run that 1.32 has written, because
  a moved shard never goes back. So the sections that 1.32 adds may hold what 1.32 can't do without. For a release that
  can still write, the rule stays.
- **Both releases derive the same workflow and activity rows.** A state that 0.9.1 can decode isn't enough. An activity that
  follows its run's build is the common case, because the Go SDK asks for it by default. Stored with an empty build,
  0.9.1 derives another row than 1.32, and its discovery skips the activity without a word. So the state that 0.9.1 reads
  names the build of 1.32's row. An activity's own build and a run's legacy build are in section 24.
- **The new sections of a state:** 17 has the inherited build and the builds that activities were assigned or offered on,
  18 the pending children at close, 19 the younger children of each workflow ID, 20 the overrides that 0.9.1 lacks, 21 a
  cause kept by number, 22 the exact metadata of payloads, 23 overrides as in 20 in buffered events, 24 the own builds,
  and 25 everything else that a buffered event's older form can't hold. A projection entry and a visibility memo use 22
  too. Two more belong to a history batch: 26 says which timeouts are zero, and 27 has what 25 has, for the batch's
  events. No number is used twice, whatever the record.
- **A younger child can wait for an old receiver.** This is the only difference in derived work that a user can
  see. For example, a parent has two pending starts for workflow ID `orders`, initiated by events 7 and 12.
  In an open run 1.32 derives a start for each unstarted child, keyed by its initiating event, with the child's
  namespace and workflow ID and due at the parent's start. The positional fields keep the oldest pending child
  of each ID. Section 19 keeps the others. So 0.9.1 derives only the start for event 7. Neither release derives
  a start for a child that has started.

  0.9.1 itself rejects a second child while that ID is pending
  (`crates/tokeira-kernel/src/kernel.rs:6295-6297 @ v0.9.1`). No start it could accept is delayed by keeping
  the older child visible. Hiding that child instead could lose its result
  (`crates/tokeira-runtime/src/publisher/outbound/close.rs:269-279 @ v0.9.1`). An old receiver checks the
  initiating event against the parent's derived rows before starting or replacing a child
  (`crates/tokeira-runtime/src/publisher/outbound/delivery.rs:109-147 @ v0.9.1`). It cannot act on event 12
  in place of event 7. The sender keeps event 12 pending and retries it.

  Once the older child starts, the workflow ID reuse policy can settle the younger request. For example,
  a running child can cause `WORKFLOW_ALREADY_EXISTS`. Starting the older child alone leaves it in the
  parent's pending children. If the younger start still needs delivery, it waits until it is the oldest
  pending child with that ID or the receiving shard moves to 1.32. The sender verifies the chosen run
  before confirming a start, so retrying cannot start it twice
  (`crates/tokeira-runtime/src/publisher/outbound/child.rs:344-367,400-450`). The delay ends by the
  end of the upgrade and does not hold up other work.
- **Only a stop of Nexus delivery changes the work rows for an attempt.** For an open run, 0.9.1 derives a start
  if the operation has not started, due at its next attempt or its schedule time. For a cancellation that is
  scheduled or backing off it derives a cancel, due at the next attempt, the request time or the schedule time,
  in that order. Each row names the schedule event and its own attempt count. Only the cancel names the request
  event. A stopped delivery has neither row on 1.32. The time of an attempt alone changes no row.
  The old node cannot send this work. It scans only its active shards and checks ownership before delivery
  (`crates/tokeira-runtime/src/outbound/driver.rs:259-276,667-673` and
  `crates/tokeira-runtime/src/publisher/outbound.rs:123-139 @ v0.9.1`). The source shard has moved and cannot
  go back. The operation can still time out or receive a callback. No stopped delivery resumes at the finish.
  All other operation rows match, including their targets and due times.
- **A value in a run's state that has no 0.9.1 form** is stored as the nearest form that routes in the same way, with the
  exact value in a section: a one-time override as a pinned one; a pinned override with an unrecognised behaviour as the
  version that the run is pinned to, or as none; a reported cause as `WorkflowWorkerUnhandledFailure`. A child's start
  seed with a one-time override stays out of the outbound section, so that an old node waits instead of pinning the child
  for good.
- **An execution or run timeout of zero, which means none,** stays in the events of a start, of a child's start and of a
  continue-as-new, where v1.32.0 keeps it (`service/history/api/command_attr_validator.go:443,551 @ v1.32.0`). 0.9.1
  takes a stored zero for a deadline that has passed. When it owns a child's shard, it reads the child's limits from the
  parent's event, and would end the child as soon as it starts. So the event holds no timeout, and section 26 after the
  batch's last event says where a zero was. Nothing else needs this. A run's state holds no zero, a workflow task's
  timeout is always positive, and for activities and Nexus operations both releases take a zero for none.
- **The rule that makes a substitute is part of the stored form.** On load 1.32 makes the substitute again from the exact
  value. It refuses a run whose positional part holds another one, or whose section doesn't fit the state beside it, and
  a batch whose section doesn't fit its events. So a later release that changes such a rule has a new form, and has to
  go on reading the old one.
- **Payload metadata that isn't UTF-8.** 0.9.1 decodes each value as text and refuses the whole record otherwise. The
  positional part of the state holds the text that 0.9.1 itself makes of such a value (`payload_to_domain`,
  `crates/tokeira-proto/src/conversions/common.rs`), and section 22 holds the exact bytes with the value's place in the
  stored state. 1.32 puts them back on load. The values are found while the record is encoded, wherever a payload is in
  it, because a list of the places would miss the next field that gets one. The memo in a projection entry and in a
  visibility row gets the text, with the exact bytes after it, where 0.9.1 doesn't look. So a list loses them only for a
  run that an old node published. It shows the text until the run is published again. A run that has closed isn't
  published again, so lists keep the text for it for good. `DescribeWorkflowExecution` on a 1.32 node shows the exact
  bytes for both.
- **History keeps `TKH2`.** Each event is stored in the form that 0.9.1 gives it, and what that form can't hold follows
  the last event, where 0.9.1 doesn't look. That includes the summary and the details that a worker gives a command. An
  old node needs this: the home of a task queue reads a moved run's history to answer a poll. Only what differs goes
  there, so no large input is stored twice. A batch that 0.9.1 could have written keeps its bytes. So 0.9.1 refuses no
  history batch that 1.32 writes.
- **An event of a kind that 0.9.1 doesn't have** has one in its place that 0.9.1's clients treat in the same way. A
  cancelled Nexus operation reads as a failed one with the same failure, because 0.9.1's own cancelled event has no room
  for it. Callbacks attached to an update read as an options event that changes nothing.
- **A buffered event in a state** is split by the same rules as one in history, so 0.9.1 reads the same event in both
  places. What its older form can't hold is in section 25, and an override in section 23. Only the run's owner uses these
  events, and that is never an old node. So 0.9.1 refuses no state that 1.32 writes.
- **A worker that polls through an old node** sees the history as 0.9.1 would have written it. An accepted update lacks
  its header, for example, and a cancel request the reason that the sender gave. Replay through an old node must succeed
  without either value.
- **Successor intents in version 2** are new too, and 0.9.1 can't read them. It never meets one, because only the owner
  of the run's shard reads them, and that shard has moved.

**The tests** keep 0.9.1's readers for state, history, namespaces, worker deployments, compute controllers,
projection entries and visibility memos in `crates/tokeira-storage/src/previous_release/`. The standalone
activity messages are in `crates/tokeira-chasm-activity/src/previous_release.rs`. For values an old node
writes back, the tests read its output with 1.32. The runtime takes a shard seeded by the same encoders
through `test-support`.

#### Stored layouts and sections

The table gives the reading by 0.9.1 and the permitted write time for each listed layout and section. For example, an old owner
reads a deployment without its queue routes. A new owner adds those routes only after the upgrade finishes.
Paths start in `crates/tokeira-storage/src`. A shared envelope may carry later sections, which have their own rows.
A snapshot belongs to one process. The old reader accepts version 8 and checks its section tags. It rejects
versions 9 and 10 before reading any section. The snapshot section rows describe version 8.

| Declaration | What 0.9.1 does | Written before the finish |
|---|---|---|
| `tokeira-kernel OUTBOUND_STATE_VERSION = 1` | Reads the outbound state | Yes |
| `lease.rs FAR_EXPIRY (Unix seconds) = 7258118400` | Sees an unexpired lease or claim | From recording for claims and from the first take for shards |
| `lease.rs FREE_SINCE (Unix seconds) = 0` | Never reads the real expiry | On release of a marked row and when marking a free claim |
| `lease.rs RELEASED_OWNER = 00000000-0000-0000-0000-000000000000` | Reads a UUID that belongs to no node | On release of a shard |
| `dsql/control_lease/ownership.rs RELEASED = "released"` | Sees a claim with an owner | When a marked claim is free |
| `dsql/migration/online.rs PREPARE_IDENTITY = "schema-prepare"` | Never asks for this claim | During preparation |
| `codec/zero_limits.rs EXECUTION = 1` | Sees no execution limit and skips the mask | For a zero execution timeout |
| `codec/zero_limits.rs RUN = 2` | Sees no run limit and skips the mask | For a zero run timeout |
| `chasm.rs REPLACED_RUNS_NAMESPACE = Uuid::max()` | Finds no execution in that namespace | When a standalone activity loses its ID with callbacks pending |
| `schedule.rs SCHEDULE_WAKE_BUCKETS = 16` | Never reads the wake index | For scheduled work |
| `dsql/ledger/store.rs KEY = "pk"` | Uses the same partition key | Yes |
| `dsql/ledger/store.rs RATE_KEY_PREFIX = "dsql_connect_gcra#"` | Shares the arrival time | Yes |
| `dsql/ledger/store.rs COUNT_KEY_PREFIX = "dsql_connect_count#"` | Never reads the count | Yes |
| `dsql/ledger/store.rs SHARD_KEY_PREFIX = "dsql_connect_nodes#"` | Never reads the allocations | Yes |
| `dsql/ledger/store.rs ENTRY_PREFIX = "n_"` | Never adds its own entry | Yes |
| `dsql/ledger/policy/count.rs NODE_SHARDS = 64` | Never reads these partitions | Yes |
| `tokeira-types DATA_VERSION = 2` | Ignores the added lease columns and never reads the finish | Yes |
| `api.rs QUEUE_ROUTING_VERSION = 1` | Skips the suffix and loses it on a write | No |
| `batch_operation.rs REQUEST_VERSION = 1` | Never opens the table | Yes |
| `batch_operation.rs RECORD_VERSION = 1` | Never opens the table | Yes |
| `codec.rs DEVELOPMENT_ENVELOPES = [0x544B_5735, 0x544B_5736]` | Refuses it | No |
| `codec.rs WORKFLOW_STATE_ENVELOPE_VERSION = 0x544B_5734` | Reads it | Yes |
| `codec.rs PRE_ACTIVITY_RECEIPT_WORKFLOW_STATE_ENVELOPE_VERSION = 0x544B_5733` | Reads it | No, read only |
| `codec.rs PREVIOUS_WORKFLOW_STATE_ENVELOPE_VERSION = 0x544B_5753` | Reads it | No, read only |
| `codec.rs PRE_OUTBOUND_WORKFLOW_STATE_ENVELOPE_VERSION = 0x544B_5732` | Reads it | No, read only |
| `codec.rs HISTORY_BATCH_V3 = 0x544B_4833` | Refuses it | No |
| `codec.rs HISTORY_BATCH_ENVELOPE_VERSION = 0x544B_4832` | Reads it | Yes |
| `codec.rs PREVIOUS_HISTORY_BATCH_ENVELOPE_VERSION = 0x544B_4842` | Reads it | No, read only |
| `codec.rs WORKFLOW_STATE_EXTENSION_MAGIC = 0x544B_5758` | Reads it | Yes |
| `codec.rs ACTIVITY_HEARTBEAT_SECTION = 1` | Reads it | Yes |
| `codec.rs SIGNAL_COUNT_SECTION = 2` | Reads it | Yes |
| `codec.rs USED_WORKER_DEPLOYMENT_VERSIONS_SECTION = 3` | Reads it | Yes |
| `codec.rs HISTORY_ADMITTED_UPDATES_SECTION = 4` | Reads it | Yes |
| `codec.rs COMPLETED_UPDATES_SECTION = 5` | Reads it | Yes |
| `codec.rs OUTBOUND_STATE_SECTION = 6` | Reads it | Yes |
| `codec.rs ACTIVITY_START_RECEIPTS_SECTION = 7` | Reads it | Yes |
| `codec.rs WORKFLOW_TASK_ORIGINAL_SCHEDULE_SECTION = 8` | Reads it | Yes |
| `codec.rs ACTIVITY_PAUSE_IDS_SECTION = 9` | Skips the section and reads the positional fields | Yes |
| `codec.rs HELD_UPDATE_CALLBACKS_SECTION = 10` | Skips the section and reads the positional fields | Yes |
| `codec.rs NEXUS_ATTEMPTS_SECTION = 11` | Skips the section and reads the positional fields | Yes |
| `codec.rs UNVERSIONED_TRANSITION_SECTION = 12` | Skips the section and reads the positional fields | Yes |
| `codec.rs TARGET_REVISIONS_SECTION = 13` | Skips the section and reads the positional fields | Yes |
| `codec.rs WORKER_OBSERVATIONS_SECTION = 14` | Skips the section and reads the positional fields | Yes |
| `codec.rs WORKFLOW_TASK_BUILD_SECTION = 15` | Skips the section and reads the positional fields | Yes |
| `codec.rs ACTIVITY_RETRY_EXPIRATIONS_SECTION = 16` | Skips the section and reads the positional fields | Yes |
| `codec.rs BUILDS_SECTION = 17` | Skips the section and reads the positional fields | Yes |
| `codec.rs CHILDREN_AT_CLOSE_SECTION = 18` | Skips the section and reads the positional fields | Yes |
| `codec.rs YOUNGER_CHILDREN_SECTION = 19` | Skips the section and reads the positional fields | Yes |
| `codec.rs VERSIONING_OVERRIDES_SECTION = 20` | Skips the section and reads the positional fields | Yes |
| `codec.rs REPORTED_CAUSE_SECTION = 21` | Skips the section and reads the positional fields | Yes |
| `codec.rs EXACT_METADATA_SECTION = 22` | Skips the section and reads the positional fields | Yes |
| `codec.rs BUFFERED_OVERRIDES_SECTION = 23` | Skips the section and reads the positional fields | Yes |
| `codec.rs OWN_BUILDS_SECTION = 24` | Skips the section and reads the positional fields | Yes |
| `codec.rs BUFFERED_EVENT_DETAILS_SECTION = 25` | Skips the section and reads the positional fields | Yes |
| `codec.rs ZERO_LIMITS_SECTION = 26` | Skips the section and reads the positional fields | Yes |
| `codec.rs EVENT_DETAILS_SECTION = 27` | Skips the section and reads the positional fields | Yes |
| `codec.rs BACKLOG_ENVELOPE_VERSION = 0x544B_4251` | Reads it | Yes |
| `dsql/codec.rs TASK_QUEUE_CONFIG_DOCUMENT_VERSION = 1` | Reads it | Yes |
| `dsql/codec.rs DEPLOYMENT_TOKEN_VERSION = 2` | Skips the suffix and loses it on a write | No |
| `dsql/run_repository/outbound_upgrade_parts.rs MAGIC = b"TKUP\x01"` | Joins the parts in its snapshot | No, read only |
| `memory.rs SNAPSHOT_V8 = 8` | Reads the snapshot | Only in a private snapshot |
| `memory.rs SNAPSHOT_V9 = 9` | Refuses the snapshot | Only in a private snapshot |
| `memory.rs SNAPSHOT_FORMAT_VERSION = 10` | Refuses the containing snapshot, which belongs to one process | Only in a private snapshot |
| `memory.rs SNAPSHOT_EXTENSION_MAGIC = 0x544B_5358` | Reads it | Only in a private snapshot |
| `memory.rs RUN_STATE_EXTENSION_SECTION = 1` | Reads it | Only in a private snapshot |
| `memory.rs BULK_WRITE_SECTION = 2` | Reads it | Only in a private snapshot |
| `memory.rs PLACEMENT_SECTION = 3` | Reads it | No, read only |
| `memory.rs NAMESPACE_SECTION = 4` | Reads it | No, read only |
| `memory.rs NAMESPACE_DOCUMENT_SECTION = 5` | Skips this section | Only in a private snapshot |
| `memory.rs QUEUE_ROUTING_SECTION = 6` | Skips this section | Only in a private snapshot |
| `memory.rs DEPLOYMENT_TOKEN_SECTION = 7` | Skips this section | Only in a private snapshot |
| `memory.rs NEXUS_ENDPOINT_SECTION = 8` | Skips this section | Only in a private snapshot |
| `memory.rs NEXUS_ENDPOINT_VERSION = 1` | Skips the section that begins with it | Only in a private snapshot |
| `namespace.rs NAMESPACE_DOCUMENT_VERSION = 2` | Refuses it | No |
| `namespace.rs PREVIOUS_NAMESPACE_DOCUMENT_VERSION = 1` | Reads it | Yes |
| `outbound/intent_codec.rs VERSION = 2` | Refuses a successor recipe, which only its new owner reads | Yes |
| `outbound/preparation.rs MANIFEST_VERSION = 1` | Reads it | Yes |
| `schedule/values.rs VALUE_LAYOUT = 1` | Never opens the table | Yes |
| `schedule.rs PLAIN_LAYOUT = 1` | Never opens the table | Yes |
| `schedule.rs DESCRIBED_LAYOUT = 2` | Never opens the table | Yes |
| `schedule.rs LISTING_LAYOUT = 1` | Never opens the table | Yes |
| `worker_compute.rs WORKER_COMPUTE_RECORD_FORMAT_VERSION = 2` | Reads the prefix and drops the provider check on a write | Yes |

#### Details after events

All these details may be written before the finish. The older reader stops at the last event and skips the details.
A buffered event has the same substitute as the event in history.

| Detail | What 0.9.1 sees |
|---|---|
| `GroupMarkers` | The event without its markers |
| `UserMetadata` | No command summary or details |
| `ExactMetadata` | Text with replacement characters |
| `Start` | The earlier start without the inherited build, source stamp or expiration |
| `Versioning` | A pin for a newer override, without notification revisions |
| `WorkflowTaskStart` | The start without a target revision, worker version or redirect count |
| `ScheduledOnRunBuild` | The earlier activity schedule |
| `ActivityStart` | The start without a worker version or redirect count |
| `InheritBuildId` | No inheritance flag |
| `ChildOverride` | No child override |
| `External` | The signal or cancel without the child check or a supplied reason |
| `NexusCanceled` | Failure with the same error |
| `UpdateAccepted` | The earlier acceptance without the full request |
| `UpdateAdmitted` | The earlier admission without the full request or its origin |
| `UpdateCompleted` | Completion without the identity |
| `EmptyOutcome` | Success without payloads |
| `UpdateCallbacks` | An options event that changes nothing |
| `OptionsOverride` | A pin to the named version |
| `ReportedCause` | Workflow worker unhandled failure |

#### Schema additions after V136

The previous release names the columns it reads and writes. It never opens the new tables. The schema runner
also writes `prepared_migration` (version, name, checksum, prepared_at) during preparation. The older runner
never reads it. The indexes below can be built before the finish on new tables that 0.9.1 never queries.

| Migration and stored names | What 0.9.1 does | Written before the finish |
|---|---|---|
| `V137 tokeira_batch_operation (namespace_id, job_key, job_id, incarnation, version, state, lease_owner, lease_epoch, lease_expires_at, request_data, request_parts, record_data, updated_at)` | Never opens it | Yes |
| `V138 tokeira_batch_operation_part (incarnation, value_kind, part_no, data)` | Never opens it | Yes |
| `V139 idx_batch_operation_running` | Never queries its table | Yes |
| `V140 tokeira_schedule (namespace_id, schedule_id, schedule_key, version, conflict_token, wake_bucket, wake_at, lease_owner, lease_expires_at, lease_epoch, asked_node, asked_at, record_data, inbox_data, list_data, updated_at)` | Never opens it | Yes |
| `V141 idx_schedule_wake` | Never queries its table | Yes |
| `V142 tokeira_schedule_value (schedule_key, value_id, part_no, data)` | Never opens it | Yes |
| `V143 idx_schedule_asked` | Never queries its table | Yes |
| `V144 store_upgrade (data_version, finished_at)` | Never reads the finish | The finish itself records the time |
| `V145 shard_lease.held_until` | Ignores this column and uses the original expiry and owner | Yes, when marked |
| `V146 shard_lease.data_version` | Ignores this column and uses the original expiry and owner | Yes, when marked |
| `V147 tokeira_control_lease.held_until` | Ignores this column and uses the original expiry and owner | Yes, when marked |
| `V148 tokeira_control_lease.data_version` | Ignores this column and uses the original expiry and owner | Yes, when marked |
| `V149 node_sighting (node_id, data_version, stream, stream_open, endpoint, places_free, offers, last_take, heard_since, heard_at)` | Never opens it | Yes |
| `V150 take_failure (shard_id, node_id, failed_at, error)` | Never opens it | Yes |
| `V151 visibility_unresolved (namespace_id, run_key, archetype_id, workflow_id, run_id, authority_epoch, source_transition_seq, reason)` | Never reads the pass results | No, the pass follows the finish |
| `V152 tokeira_control_lease.holder_release` | Ignores the handover fields | Yes |
| `V153 tokeira_control_lease.handover_requested_by` | Ignores the handover fields | Yes |
| `V154 tokeira_control_lease.handover_requested_at` | Ignores the handover fields | Yes |
| `V155 nexus_endpoint (endpoint_id, name, version, description, target_url, target_namespace_id, target_namespace_name, target_task_queue, created_time_unix_nanos, last_modified_time_unix_nanos)` | Never opens it | Yes |
| `V156 fast_path_log (log, logs, format, owner, first_segment, running, running_bytes)` | Never opens it, nor does 0.10.0 | Yes |
| `V157 fast_path_segment (log, segment, begins, body)` | Never opens it, nor does 0.10.0 | Yes |
| `V158 fast_path_active_run (run_key, log, namespace_id, due_at, version, parts, body)` | Never opens it, nor does 0.10.0 | Yes |
| `V159 idx_fast_path_active_run_due` | Never queries its table, nor does 0.10.0 | Yes |
| `V160 idx_fast_path_active_run_namespace` | Never queries its table, nor does 0.10.0 | Yes |
| `V161 fast_path_finished_run (run_key, log, namespace_id, delete_at, version, parts, body)` | Never opens it, nor does 0.10.0 | Yes |
| `V162 idx_fast_path_finished_run_delete` | Never queries its table, nor does 0.10.0 | Yes |
| `V163 idx_fast_path_finished_run_namespace` | Never queries its table, nor does 0.10.0 | Yes |
| `V164 fast_path_run_part (run_key, part, version, body)` | Never opens it, nor does 0.10.0 | Yes |
| `V165 fast_path_last_run (id_hash, run_key, body)` | Never opens it, nor does 0.10.0 | Yes |

A batch job or schedule that a client creates through a new node survives its restart on DSQL. The older
node answers from its own memory and can accept another with the same ID. The new node reads the stored job
or schedule again and the two can run independently. A Nexus endpoint that a client creates through a new
node survives its restart too. The older node knows only the endpoints in its own memory, so the two can
have different endpoints of one name.

#### Values inside records and messages between nodes

Some changes have no version number of their own. For example, a workflow task token can name its workflow
and run. An older node reads the token and ignores those names. Neither node needs a conversion at start.

| Value | What 0.9.1 reads or writes | What a new node does while both releases serve |
|---|---|---|
| Workflow task token, JSON | Reads the namespace and the fields of the task. Ignores `workflow_id` and `run_id` | Adds both names and accepts a token without them (`tokeira-edge/src/task_token.rs`) |
| Workflow task start between nodes | Reads the started task as JSON, including its own task token. Reads queries and update messages separately as a protobuf poll response. It converts query payload metadata to text | Keeps both layouts. The extra names in the token sent to a worker are outside the token in this reply |
| Activity task start between nodes | Reads the protobuf reply, including the retry policy. An old execution owner refuses to start a polled activity whose backoff coefficient is infinite or NaN, even though it reads the stored policy | Keeps the coefficient as a double. A new owner can start the activity even when the queue is on an old node |
| Routing snapshots, changes and single-shard refreshes | Reads the owner, epoch and endpoint. It can forget an owner after a refused call | Sends the same fields. Taking the shard changes its epoch, so the stream sends its owner again |
| Nexus callback token, JSON inside `d` | Reads the operation and run key. Ignores `namespace_id` and `workflow_id` | Adds the pair. Without it, a successful result with binary metadata waits for the finish |
| Nexus failure or cancellation, JSON | Requires `message` and `failure`, ignores other members and reads payload metadata as text. Refuses v1.32.0's `nexus.Failure` alone. Records a failure's cause but only the fact of a cancellation (`crates/tokeira-edge/src/nexus_callback.rs:128-166 @ v0.9.1`) | Uses the forms below, subject to the body limit in the [Nexus design](../v132-nexus/design.md). Writes text for UTF-8 metadata and accepts byte arrays too. The failure payloads that the server makes use text (`tokeira-runtime/src/nexus.rs`) |
| `nexus_endpoint.rs EMPTY_DESCRIPTION = [12, 00]` | Never reads the endpoint table, even after a withdrawal | An absent description takes no bytes. An empty one sets the payload's data field to zero bytes, preserving presence (`proto/upstream/temporal/api/common/v1/message.proto:33-35`, `service/frontend/nexus_endpoint_client.go:230-240,464-470 @ v1.32.0`) |
| Standalone activity, protobuf | Reads the outcome in field 24 and drops fields 41 through 47 on a write | Keeps the outcome in 24. The table below gives the effect of losing each added field |
| CHASM node metadata, component references and pending tasks | Reads and rewrites the same node metadata and task bytes | Keeps the activity additions in the root's protobuf data. A callback still names its own run after another run takes the activity ID |
| Row of a standalone activity that lost its ID with callbacks pending, in `chasm_current_execution` under the namespace `ffffffff-ffff-ffff-ffff-ffffffffffff` | Its scan finds no execution under that key and goes on. It never writes or removes one, and counts it for its own archetype at a start | Writes the row in the start that takes the ID, sends the callbacks, and removes the row (`tokeira-storage/src/chasm.rs`) |
| Projection image and visibility memo | Reads the text form of metadata. Publishing it again keeps that text | Keeps the exact bytes in run data. Lists can still show the text |
| Visibility attributes and words | Reads its attribute index and publishes without ordered words | Writes both indexes. The pass waits for the finish so that an old writer cannot undo it |
| Parts of a state, history batch, principal list or intent | Joins the first value and its numbered parts in one snapshot. Refuses a wrong count, length or order | Keeps the same division at 983,040 bytes. A normal state write replaces a `TKUP` pointer with a whole or split value |
| Parent close, child result, child release and batches of these obligations | Reads version 1, checks the kind and refuses trailing bytes | Keeps version 1 for these obligations. Only a successor needs the longer start policy in version 2 |
| History principals, timers, task priorities and backlog entries | Reads the same fields. A rewrite discards any retired activity input in the backlog | Keeps the input in the scheduled event. A principal still occupies the same position as its event |
| Workflow rules, task queue configuration and worker task provenance | Reads and rewrites the same records. A configuration needs version 1 and a positive revision | Keeps these layouts, including the task queue kind and the worker's recorded origin |
| Worker compute actions | Reads the stored request as `InvokeWorkerRequest` and keeps the bytes when it retries the action | Keeps the request separate from the controller record. Losing a provider check does not lose an invocation |
| Controller registration, heartbeat and placement | Sends no version or stream number and no reports of takes. Ignores the placement's version | Reads the missing version as zero. A node asks `DescribeController` before joining and waits if the method is unknown. It ignores a connection budget because it manages connections itself |
| Outbound delivery phases 7 through 11 | Cannot perform a system Nexus call or a delivery that needs the exact form | Phase 7 carries `system_call_id` on the request and can return `system_failure` with the code, message and scope of exhaustion. Phases 8 through 11 distinguish exact child starts, replacements, external deliveries and child results. Component 11 gives the retry rules |
| `FindPolledBuilds` and `ReadVersionQueues` | Has neither method | Counts the queues of a home that cannot answer as unanswered and uses only the statistics it receives |
| `ReleaseStickyQueue` and `FollowRouting` | Has neither method | Accepts an unknown method as the end of the notice |
| `ApplyBatchTarget` and `SendScheduleAction` | Has neither method and cannot read either job from the store | An unknown method leaves the batch target waiting or the schedule call without an answer. The tables above keep the work |
| `DispatchQueryTask` | Does not serve the call | The owner skips an older sticky home immediately and retries an older normal home each second within the caller's deadline. An older owner offers the query locally |
| `x-tokeira-query-refusal` | Never sends this metadata. The method is unknown | A home sends `matching` for a matching error, `missing-run` for a deleted run and `1` for other execution errors. The owner removes the header before replying. Both query and Nexus dispatch use protocol version 1 |
| `x-tokeira-nexus-reply-forwarded` | Ignores the header and handles the reply locally | The value `1` prevents a second hop if the shard moves again |
| `x-tokeira-worker-registry-forwarded` | Ignores the header | The value `1` prevents another hop between registry owners |
| `DispatchNexusTask` and `CompleteNexusOperation` | Has neither method | An old queue home cannot take the task. A failed call to the owner cannot confirm a completion |

#### Additional fields of copied records

The comparison follows the names and order of fields in the copied records. For example, the activity
record gains three fields. The writer keeps the old positional layout and carries the additions separately.

| Record and added fields | What 0.9.1 reads |
|---|---|
| `ActivityState kept_retry_expiration worker_versioning pause_request_id` | Reads the old activity fields and skips the retry expiration, worker observation and pause request sections |
| `PendingNexusOperation delivery_stopped last_attempt_complete_time` | Reads the operation without its later attempt details |
| `PendingWorkflowTask target_revision_number` | Reads the task without the target revision |
| `StoredWorkerDeployment queue_routing public_conflict_token` | Reads the deployment prefix. Only a finished store can have the routing and token suffix |
| `WorkerComputeControllerRecord provider_check` | Reads the prefix and drops the provider check on a write |
| `WorkflowState inherited_build_id workflow_task_build workflow_task_redirect_counter closed_children_for_describe held_update_callbacks` | Reads the original workflow fields and skips the added sections for builds, closed children and callbacks |
| `WorkflowVersioningInfo last_notified_revision declined_revision` | Reads the version without notification revisions |

#### JSON fields

A populated token exercises optional fields too. For example, a workflow task includes both names.

| Value and keys in sorted order | What 0.9.1 reads |
|---|---|
| `WorkflowTask attempt logical_seq namespace_id run_id run_key shard_epoch started_event_id workflow_id` | Ignores the workflow and run names |
| `ActivityTask activity_id attempt namespace_id run_key schedule_event_id shard_epoch` | Reads every field |
| `Callback d v` | Reads the version and the encoded document |
| `Callback.d endpoint namespace_id operation operation_id originator_run_key request_id scheduled_event_id service workflow_id` | Ignores the namespace and workflow names |
| `Failure failure message` | Reads the message and payload |
| `Failure.failure data external_payloads metadata` | Reads metadata as text |
| `MixedFailure cause details failure message metadata stackTrace` | Reads the same two members as in `Failure`. A callback to an HTTP address can reach either release |
| `NexusFailure cause details message metadata stackTrace` | Rejects the body without `failure`. A workflow callback to this cluster that fits only in this form waits for the finish |
| `NexusFailure.metadata type` | Ignores the type of the newer failure |

The examples include a cause and stack trace. Absent values can leave those members out
(`common/nexus/failure.go:109-184 @ v1.32.0`). A small failure sent to `temporal://system` during the
upgrade uses `Failure` alone. A small one sent elsewhere uses `MixedFailure`. After the finish both
addresses get `NexusFailure`. When only the old form fits, the system address can still use it.

#### Completion headers

The example includes a link and both times (`common/nexus/nexusrpc/completion.go:113-182 @ v1.32.0`).

| Headers on a failed completion | What 0.9.1 reads |
|---|---|
| `CompletionHeaders content-type nexus-link nexus-operation-close-time nexus-operation-start-time nexus-operation-state nexus-operation-token temporal-callback-token user-agent` | Uses the content type, state and tokens. The link, times and user agent have no effect on the outcome |

#### Internal protobuf additions

The comparison uses the internal descriptors of 0.9.1. For example, an older controller ignores a
registration's version and stream. Each line names the added fields, enum values or methods of one type.
An empty message has just its name. The table above gives the caller's action for an unknown method.

| Declaration and additions | What 0.9.1 does |
|---|---|
| `controller.v1.DescribeControllerRequest` | Does not exchange this type |
| `controller.v1.DescribeControllerResponse data_version=1` | Does not exchange this type |
| `controller.v1.DesiredPlacementDirective data_version=3` | Ignores the version |
| `controller.v1.LastTake LAST_TAKE_FAILED=3 LAST_TAKE_NONE=1 LAST_TAKE_SERVED=2 LAST_TAKE_UNSPECIFIED=0` | Does not exchange this type |
| `controller.v1.PlacementController DescribeController` | Does not implement the version query |
| `controller.v1.RuntimeHeartbeat last_take=13 serving_bundles=10 take_outcomes=12 taking_bundles=11` | Ignores the reports of takes and serving bundles |
| `controller.v1.RuntimeRegistration data_version=7 stream=8` | Ignores version and stream |
| `controller.v1.TakeOutcome bundle_id=1 error=3 result=2` | Does not exchange this type |
| `controller.v1.TakeResult TAKE_RESULT_FAILED=2 TAKE_RESULT_REFUSED=3 TAKE_RESULT_SERVES=1 TAKE_RESULT_UNSPECIFIED=0` | Does not exchange this type |
| `runtime.v1.ApplyBatchTargetRequest incarnation=3 job_id=2 lease_epoch=4 namespace_id=1 run_id=6 workflow_id=5` | Does not exchange this type |
| `runtime.v1.ApplyBatchTargetResponse outcome=1 refusal=2` | Does not exchange this type |
| `runtime.v1.BatchDelivery ApplyBatchTarget` | Does not implement the added methods |
| `runtime.v1.BatchTargetOutcome BATCH_TARGET_OUTCOME_APPLIED=1 BATCH_TARGET_OUTCOME_NOT_OWNER=3 BATCH_TARGET_OUTCOME_NOT_WORKED=4 BATCH_TARGET_OUTCOME_REFUSED=2 BATCH_TARGET_OUTCOME_UNSPECIFIED=0` | Does not exchange this type |
| `runtime.v1.BatchTargetRefusal code=1 message=2 node_overloaded=3` | Does not exchange this type |
| `runtime.v1.CompleteNexusOperationRequest body=9 caller_run_key=1 content_headers=8 namespace_id=4 operation_id=2 operation_state=7 operation_token=6 scheduled_event_id=3 start_links=10 start_time=11 workflow_id=5` | Does not exchange this type |
| `runtime.v1.CompleteNexusOperationRequest.ContentHeadersEntry key=1 value=2` | Does not exchange this type |
| `runtime.v1.CompleteNexusOperationResponse detail=2 outcome=1` | Does not exchange this type |
| `runtime.v1.DispatchNexusTaskRequest bundle_id=4 counted_as=8 epoch=5 namespace_id=2 protocol_version=1 remaining=6 request=7 task_queue=3` | Does not exchange this type |
| `runtime.v1.DispatchNexusTaskResponse completed=1 failed=2 unanswered=3` | Does not exchange this type |
| `runtime.v1.DispatchQueryTaskRequest barrier=8 bundle_id=4 epoch=5 namespace_id=2 protocol_version=1 query_args=11 query_type=10 remaining=6 run_key=7 sticky=9 task_queue=3` | Does not exchange this type |
| `runtime.v1.DispatchQueryTaskResponse answer=1 drained_build=5 failed=2 retry=4 sticky_unavailable=3` | Does not exchange this type |
| `runtime.v1.FindPolledBuildsRequest activity_task_queues=5 build_ids=3 deployment_name=2 namespace_id=1 nexus_task_queues=6 workflow_task_queues=4` | Does not exchange this type |
| `runtime.v1.FindPolledBuildsResponse polled=1` | Does not exchange this type |
| `runtime.v1.FollowRoutingRequest namespace_id=1` | Does not exchange this type |
| `runtime.v1.FollowRoutingResponse` | Does not exchange this type |
| `runtime.v1.NexusCompletionDelivery CompleteNexusOperation` | Does not implement the added methods |
| `runtime.v1.NexusCompletionOutcome NEXUS_COMPLETION_OUTCOME_BAD_REQUEST=3 NEXUS_COMPLETION_OUTCOME_NOT_FOUND=2 NEXUS_COMPLETION_OUTCOME_RECORDED=1 NEXUS_COMPLETION_OUTCOME_UNSPECIFIED=0` | Does not exchange this type |
| `runtime.v1.NexusTaskDispatch DispatchNexusTask` | Does not implement the added methods |
| `runtime.v1.NexusTaskFailure error=1 failure=2` | Does not exchange this type |
| `runtime.v1.NexusTaskUnanswered NEXUS_TASK_UNANSWERED_MOVED=3 NEXUS_TASK_UNANSWERED_NOT_HOME=2 NEXUS_TASK_UNANSWERED_TIMED_OUT=1 NEXUS_TASK_UNANSWERED_UNSPECIFIED=0` | Does not exchange this type |
| `runtime.v1.OutboundDeliveryPhase OUTBOUND_DELIVERY_PHASE_CHILD_REPLACE_EXACT=9 OUTBOUND_DELIVERY_PHASE_CHILD_RESULT_EXACT=11 OUTBOUND_DELIVERY_PHASE_CHILD_START_EXACT=8 OUTBOUND_DELIVERY_PHASE_EXTERNAL_EXACT=10 OUTBOUND_DELIVERY_PHASE_SYSTEM_NEXUS=7` | Cannot perform these deliveries |
| `runtime.v1.OutboundDeliveryRequest system_call_id=11` | Ignores the system call ID |
| `runtime.v1.OutboundDeliveryResponse system_failure=6` | Sends no system failure |
| `runtime.v1.PriorityBand count=2 oldest_age=3 priority_key=1 tasks_add_rate=4 tasks_dispatch_rate=5` | Does not exchange this type |
| `runtime.v1.QueryTaskDispatch DispatchQueryTask` | Does not implement the added methods |
| `runtime.v1.QueryTaskFailure failure=2 message=1` | Does not exchange this type |
| `runtime.v1.ReadVersionQueuesRequest activity_task_queues=5 build_id=3 deployment_name=2 namespace_id=1 nexus_task_queues=6 workflow_task_queues=4` | Does not exchange this type |
| `runtime.v1.ReadVersionQueuesResponse queues=1` | Does not exchange this type |
| `runtime.v1.ReleaseStickyQueueRequest namespace_id=1 task_queue=2 worker_identity=3` | Does not exchange this type |
| `runtime.v1.ReleaseStickyQueueResponse` | Does not exchange this type |
| `runtime.v1.ScheduleActionOutcome SCHEDULE_ACTION_OUTCOME_DONE=1 SCHEDULE_ACTION_OUTCOME_GONE=4 SCHEDULE_ACTION_OUTCOME_REFUSED=2 SCHEDULE_ACTION_OUTCOME_RETRY=3 SCHEDULE_ACTION_OUTCOME_UNSPECIFIED=0` | Does not exchange this type |
| `runtime.v1.ScheduleDelivery SendScheduleAction` | Does not implement the added methods |
| `runtime.v1.SendScheduleActionRequest home=5 namespace_id=1 request_id=4 schedule_id=2 schedule_key=3 target_run_id=6` | Does not exchange this type |
| `runtime.v1.SendScheduleActionResponse outcome=1 reason=3 run_id=2` | Does not exchange this type |
| `runtime.v1.SystemNexusFailure code=1 message=2 system_resource_exhausted=3` | Does not exchange this type |
| `runtime.v1.TaskQueueMemory bands=1 rate_limiting_active=2` | Does not exchange this type |
| `runtime.v1.VersionQueueMemory unversioned=1 version=2` | Does not exchange this type |
| `runtime.v1.WorkflowTaskDispatch FindPolledBuilds FollowRouting ReadVersionQueues ReleaseStickyQueue` | Does not implement the added methods |

#### Connection counts and pacing

**The connection limit uses one DynamoDB table.** Its partition key is `pk`. A node of 0.9.1 updates only
`tat_us` and `ttl_epoch` on its endpoint's item (`crates/tokeira-storage/src/dsql/distributed_bucket.rs:490-524`
at `v0.9.1`). Those updates leave every other attribute in place. Both releases use the configured
`rate_limiter_table`. Neither uses `conn_lease_table`. An embedded engine keeps its counts in memory.

| Key in that table | What 0.9.1 does | What the new release keeps |
|---|---|---|
| `dsql_connect_gcra#{endpoint}` | Advances the arrival time and extends the item's life | The same two numbers, the rate, burst step, pauses, probe and waiting lines |
| `dsql_connect_count#{endpoint}` | Never reads or updates it | Limit and source, ceiling, unallocated connections, refusals and demand |
| `dsql_connect_nodes#{endpoint}#{shard}` | Never registers its connections | Each of 64 items holds entries named `n_<id>` with allocation, usage and expiry (`a,h,u,w,p,m,x`) |

The shared arrival time paces new connections. The count excludes connections of 0.9.1. Allow for those
separately when both fleets run. A refusal can delay a new connection even if the count shows room.

### 9. Shared data (`SharedForms`)

```rust
/// Which forms of shared data this process may write. A process reads it from
/// `store_upgrade` when it starts. It goes from `Previous` to `Current` once,
/// when the store says that the upgrade is finished.
pub enum SharedForms { Previous, Current }
```

A store that 1.32 created is `Current` from its first start, and so is the in-memory store. A start that can't read the
row fails. One that finds no table `store_upgrade` asks again on up to three other connections, because a connection can
be behind a change of the schema. If the table is still missing, the process keeps the older forms and logs it. A later
read that fails keeps the last answer. `Previous` is always safe. In a fleet the node's look at the view (component 4)
carries the finish to every writer. All the writers of a process share one answer, so they switch together.

| Data | While `Previous` |
|---|---|
| Namespace documents | Version 1. A writer that has yet to see the finish can also find a version 2 document. If it leaves the state and deletion unchanged and version 1 cannot express them, it keeps version 2 |
| `DeprecateNamespace`, and an update to the deprecated or the deleted state | UNAVAILABLE: a version 1 document can't hold the first, and a 0.9.1 process that starts would take the second for an unfinished deletion and delete every run. `DeleteNamespace` works |
| A standalone activity with a start delay | UNAVAILABLE: every node works on every standalone activity, and an old one counts the schedule-to-close timeout from the request, so it would time the activity out early. It also drops the delay when it writes |
| `RemoveSearchAttributes` | UNAVAILABLE: an old node keeps the attribute in memory, and couldn't publish a run that carries it until its partition has moved. A call that names only attributes that don't exist succeeds and changes nothing |
| `SetWorkerDeploymentRampingVersion`, from unversioned workers to a build that doesn't serve every queue of the current version | UNAVAILABLE: such a queue keeps its share for unversioned workers, and the fields can't hold that. To end the ramp first and then start the new one works. `SetWorkerDeploymentCurrentVersion` always works |
| `CreateWorkerDeploymentVersion`, `UpdateWorkerDeploymentVersionMetadata` and `UpdateWorkerDeploymentVersionComputeConfig`, with payload metadata that isn't UTF-8 | UNAVAILABLE: 0.9.1 couldn't list the namespace's deployments |
| Any other write of a worker deployment, a worker's poll included | without the suffix that 0.9.1 drops, which holds the per-queue routes and the public conflict token. A queue's route comes from the deployment's fields, by 1.32's rule for choosing among them. The conflict token is the number of the deployment's last write, so it changes with every write, as in 0.9.1 |
| The failure of a standalone activity that closes | as `Current`: in tag 24, which 0.9.1 reads, and in tag 45 only when the last attempt's failure is another one than the outcome. There is one form for all time, because a second one would gain nothing |
| A standalone activity's ID that is used again while the closed one has callbacks pending | as `Current`: the closed one gets a row that 0.9.1 passes over. An old node may still send those of its callbacks that it already knew; all others come only from nodes of 1.32. If 1.32 is withdrawn, the 0.9.1 processes that start then don't know them, and they wait until it is back. On an old node the ID stays taken: such a start is refused, or gets the closed activity with `USE_EXISTING` |
| Compute controllers | as `Current`: 0.9.1 reads them, and drops only the result of the last check, which 1.32 then repeats |
| Search attribute additions | as `Current`: 0.9.1 reads them |
| Nexus endpoints | as `Current`: in a table that 0.9.1 never reads. It knows only those in its own memory (component 11) |
| Schedules and batch operations that a client starts on 1.32 | as `Current`: in tables that 0.9.1 never reads. An old node answers a call about one with NOT_FOUND, and leaves it out of its lists. It accepts a new one with the same ID, and then both run. If 1.32 is withdrawn before the point of no return, 0.9.1 doesn't see them |

- **A refusal comes last,** after every other check of the call and right before the write. So a call that is wrong for
  another reason gets that answer, as v1.32.0 gives it.
- **A worker deployment gets its suffix once.** The first write after the finish adds the routes and the public token. A
  deployment that has them keeps them, whichever node of 1.32 writes it.

**What an old node drops from a standalone activity** when it writes it back, tags 41 to 47, and what 1.32 then answers:

| Dropped field and tag | What 1.32 sees after the write |
|---|---|
| `attempt_failure_payload=45` | the same outcome, from tag 24. If the time for all attempts ran out, `last_failure` is then that outcome too. For an attempt that is being retried, the message alone |
| `retry_state=44` | none, as for an activity that 0.9.1 closed |
| `sdk_name=42` | no SDK name until the next pickup |
| `sdk_version=43` | no SDK version until the next pickup |
| `total_heartbeat_count=46` | it starts again from zero |
| `request_links=47` | gone. A repeated start request attaches its links again, once |
| `start_delay_nanos=41` | never set in this time |

**Finished** is a time, `store_upgrade.finished_at`, in one row for each data version. A row without a time says that the
upgrade is open, so the row alone proves nothing. The write inserts the row, or fills in a time that is still missing,
guarded by the data version and by the time being missing. The first writer wins, and nothing ever clears the time. A
controller that has been running for 180 seconds writes it when all of these hold:

- **Every shard is marked, and each of its passes in the last 60 seconds found every shard served:** none free, failing
  or under recovery. One pass isn't enough. For a moment after a node has connected again its row lists no takes, and a
  shard that it is recovering looks served. A pass that can't read the store starts the 60 seconds again. A take counts
  as long as the last contact in its node's row is at most 30 seconds old. So if the controller that hears the node
  can't write to the store for longer than that, another controller can take a shard under a long recovery for served.
  By then no old node is left that could read a new form.
- **No old node is left.** The controller hears none itself, and hasn't for 2 minutes. In the snapshot the last contact in
  an old node's closed row is at least 2 minutes old, and in an open one at least 20 minutes (component 5).
- **`claim` names nobody.** A 0.9.1 process running alone has no controller that could see it, so its claim is the only
  sign of it. The five minutes after an expired claim count as held, because its last transactions may still be under
  way. The claim of a newer release holds nothing back.

**Why 2 minutes for a closed row.** A controller can't tell a cut connection from a node that has left: both end the
stream from the node's side. After a cut the node connects again, but 0.9.1's wait before each attempt only grows, to 30
seconds, and never goes back. One attempt that fails makes about 65 seconds of silence, and two make about 95. The 2
minutes cover both. That makes the finish about a minute later than the served shards alone would need, once.

**Why an open row counts for longer.** If the controller that hears an old node can't write to the store, the row grows
old although the node works on. No other controller can know that. The 20 minutes are more than the 15 that the loss of a
controller's host can take. If a controller stops or is lost together with an old node, the row stays open, and the finish
comes up to 20 minutes later, once.

**Why 180 seconds.** They cover the time in which an old node may still be on its way to a new controller. A 0.9.x
controller doesn't end its node streams when it is told to stop, so the platform kills it after its stop timeout, which
the runbook keeps at 120 seconds or less. Its nodes then take up to 30 seconds to connect again, if their
`reconnect_max_delay_ms` is at most its default of 30,000. The 180 seconds count from the judging controller's own start,
so the runbook has the operator start the new nodes only when the last older controller has ended.

**The times side by side.** Each stands in one place of the code, and a later change of one has to keep the reasons for
the others:

| Time | What it is for |
|---|---|
| 60 seconds of service | One pass can take a shard under recovery for a served one |
| 60 seconds of failed reads or 60 seconds of failed writes | The controller ends an old node's stream that has no row yet. No longer than the minute of service, because another controller can see that minute in full while this one reads nothing (component 5) |
| 2 minutes of silence | An old node's closed row, and the judging controller's own connections: two attempts to connect that fail |
| 180 seconds since the start | A new controller lets the old ones' nodes find their way first |
| 5 minutes of failed writes | The controller ends an old node's stream that has a row |
| 20 minutes | An open row whose controller says nothing: more than the 5 minutes of failed writes, and more than the 15 that the loss of a controller's host can take |

**A process running alone** makes the same write when it holds the claim, every shard is marked and every shard answers.
It can't use the controller's rule, because its own claim would hold the finish back for good.

**While a task queue's home is old, it chooses the version for a waiting task, by 0.9.1's rule.** 0.9.1 takes the first
deployment by name that knows the queue, and 1.32 only one whose build serves it. If the run's owner would choose another
version than the home offers, the task waits until the queue's home or the run's shard has moved.

**A failing shard holds `Finished` back,** though no old node could touch it, and so does one that is being recovered. The
operator would otherwise read that the upgrade is over while a shard answers nothing. The price is that the calls of
Requirement 12.6 stay refused until it is repaired. A release that repairs it can start on the store, because it has the
same data version (Requirement 19.4).

**What this can't see** is an old node that owns no shard and still reaches the store, while no controller has accepted
its stream again for 2 minutes after the last one closed, or has been able to write about it for 20 minutes. It could
time out a delayed standalone activity early, or fail to list namespaces. It can't change a run. A stop timeout of more
than 120 seconds can lead there: an old node without shards stays with an older controller that outlives the others, and
no 1.32 controller has ever heard it. While an old node owns a shard, no stop timeout can finish the upgrade early,
because that lease isn't marked. The runbook says so, and has the operator check that no old process is left.

### 10. Answers that clients can retry (`crates/tokeira-edge`, `crates/tokeira-runtime`)

- **Ownership first.** `command_home` and the reads check that the node owns the shard before they load the run. The
  calls that have no such check today get one. A call that names a workflow ID is decided from the ID. One that brings a
  task token needs the run's shard, so it reads the run's identity and nothing else.
- **What it answers.** UNAVAILABLE, with the text that v1.32.0 gives for a shard that another host owns. A shard that is
  lost after the check, or whose lease refuses the commit, gives the same answer.
- **A form that isn't known** becomes a typed storage error, `UnknownStoredForm`, and the edge answers UNAVAILABLE.
  This includes a later publication header or prepared-state envelope and an unknown worker deployment suffix.
  A suffix can change a queue's routing and the conflict token. A single read, replacement or deletion refuses
  a deployment with an unknown suffix. Counting needs only names. Both a public list and a routing refresh keep
  its readable fields, including queue membership. Omitting it would send tasks to unversioned workers.
  A public list keeps that reading if drainage or its reread meets the later suffix. A warning names the namespace
  and deployment once per observed suffix and write. Other deployments remain available, even on a new node
  without a cached listing. This can change the split on a queue. For example, if a 20% unversioned ramp
  moves to a build that doesn't poll that queue, the suffix can keep 20% unversioned there while the prefix
  sends everything to the current build. Only builds whose workers polled the queue can receive its tasks.
  A later release must wait for the finish before writing a suffix that changes routing.
  A Nexus endpoint without a target that this release knows is refused as well: by a read, a list that comes to it, an
  update and a deletion (Requirement 17 of `.kiro/specs/v132-nexus/`).
- **Damaged history or execution state gives UNAVAILABLE with `internal history service error`.** The same
  answer covers a malformed extension, a missing part, a standalone activity and the development envelopes
  `TKW5` and `TKW6`. A client can repeat the call until its own deadline expires. Repetition cannot repair the
  record. The operator gets the cause in the error log. In v1.32.0 a history decode failure becomes DATA_LOSS
  and the frontend gives this answer (`common/persistence/serialization/serializer.go:226-240`,
  `common/rpc/interceptor/service_error_interceptor.go:47-52` and
  `common/rpc/interceptor/frontend_service_error.go:43-44 @ v1.32.0`). A damaged worker deployment record,
  including a malformed known suffix in a list, gives INTERNAL. Its storage format has no corresponding
  history service read in v1.32.0.
- **A damaged namespace document gives DATA_LOSS.** A strong `DescribeNamespace` reads the document in the
  frontend. Its decoder error reaches the outer interceptor after the history error mask has run
  (`service/frontend/namespace_handler.go:325-337`, `common/persistence/metadata_manager.go:69-77,150-154`,
  `common/persistence/serialization/serializer.go:411-414`, `service/frontend/fx.go:285-291` and
  `common/rpc/interceptor/service_error_interceptor.go:47-52 @ v1.32.0`). Only the log carries the lookup context.
- **One unreadable run costs only its own work.** A shard can serve and the upgrade can finish even if the first
  run in a page has a damaged state or a pointer in a later form. Recovery, discovery, dispatch and queue statistics
  advance past it. A repair that cannot decode the run leaves other repairs running. A part or a page of the state
  that is missing or altered is damage too, because no repeat can bring it. A reader takes the run's row and all of
  the state in one snapshot. A commit writes both in one transaction. A reset and a prepared run write the parts of the
  state in earlier transactions, and the run's row last. 0.9.1 stored the pages of a converted run
  before the pointer to them (`stage_outbound_upgrade` and `do_commit_outbound_upgrade_page` in
  `crates/tokeira-storage/src/dsql/run_repository/outbound_upgrade.rs @ v0.9.1`), and a purge deletes the row before
  them. A state that contradicts its row, for example one that names another run, is damage as well. The decoder itself
  refuses a state that names another run, so a direct call can't write that run's rows either. An exhausted
  database retry or a lost lease still ends the take.
  The log names a damaged run and which of its data can't be read, and suggests checking a backup. A later form calls
  for a newer reader. Task discovery meets the run again at least once a second while a poll waits, so it logs a run
  once in each acquisition of the queue's shard and then only at debug level. The counter of skipped rows has every
  time. Sticky recovery, and the sampler of worker compute with the pages of shard recovery, go over a shard's runs
  again and again too. They log a run once in a process.
  A skipped run can hide backlog from the check before a change of current or ramping version.
  After the finish the visibility pass records a run whose Text it cannot restore in `visibility_unresolved`.
  For example, a damaged envelope gives `undecodable_state` and a later one gives `unsupported_state_envelope`.
  The pass can finish with either finding. The log also identifies damaged runs that need no Text repair.
- **One unreadable row stops no scan.** Each shard's owner scans the shard's outbound operations of each kind, its close
  intents and its published runs, and starts over at the end. A row that can't be decoded is left out, and the page
  is filled from the rows behind it. So a page is short only at the end of a scan, and the work of the other runs goes
  on. The number of reads for a page grows only with the unreadable rows in its way, of which each further read passes
  over up to a hundred. A page of waiting workflow tasks leaves such a row out too, and its reader goes on behind it.
  The rows stay, and a later round finds a row that was repaired. The scans go on forever, so each logs a run once in a
  process and then only at debug level.
- **Runs of a later release hide no damage in the log.** A list of what was logged has room for 1,000 reports of
  damaged runs, and for 1,000 others of runs that need a newer release. An older node of a fleet can meet any number
  of those. Task discovery has a list for each acquisition, sticky recovery one for the process, and the scans and
  shard recovery share one. A run takes a place in it for each operation that logs it.
- **A version is not drained while a run can't be read.** The drainage check reads every run of the namespace, and
  only a run's state says whether it is open and pinned to the version. So a run that can't be read counts as one that
  is, and so does a run whose state names another namespace than its row. The version stays DRAINING, and the call that
  made the check goes on. The check ends at the first such run and logs it. The next one is due three minutes later by
  default. An operator can delete such a version with `skip_drainage`. Two nodes can check a version at the same time,
  and the run can be repaired in between. So an answer is stored only while the version is still DRAINING, and a late
  one never turns DRAINED back. v1.32.0 also looks again. It counts pinned workflows in visibility, logs a
  check that fails and leaves the version as it is (`refreshDrainageInfo` in
  `service/worker/workerdeployment/version_workflow.go:1084-1157 @ v1.32.0`). There the time of the last check moves
  only after a check that worked, so the next one doesn't wait for the interval. Here it moves on, because a repeat
  before the repair would read the whole namespace again for the same answer. A failed database call still fails the
  call that made the check.
- **No route** in a fleet means UNAVAILABLE. A process running alone answers for each shard it has recovered.
  It leaves a live fleet lease in place and answers UNAVAILABLE for that shard while it waits.
- **A conflict in DSQL is repeated.** DSQL can refuse any statement with SQLSTATE 40001, a plain read included, for
  example the next one on each open connection after a change of the schema. A commit, a deletion and each step of a
  reset then start again. Nothing is written yet, so that is safe. A read that a call waits for is repeated on the same
  connection, which knows the new schema after its refusal, and is tried five times in all. A background scan leaves the
  repeat to its next pass. A list or count that compares Text checks the marker on the query connection before the
  query snapshot. For example, two refusals of the marker leave three tries for the query.
- **A worker deployment call whose read or write was refused on every try gets RESOURCE_EXHAUSTED,** with the text that v1.32.0
  gives for any failure that can pass: `too many requests issued to Worker Deployment '<name>'. Please try again later`
  (`service/worker/workerdeployment/client.go:1646-1664 @ v1.32.0`). It counts conflicts of its database among them
  (`service/worker/workerdeployment/util.go:371-374 @ v1.32.0`, `service/history/api/retry_util.go:12-18 @ v1.32.0`).
  Here a change of the schema can refuse a read of an idle deployment as well, so the node's log has the cause. Any other
  call that reads a deployment, for example a start that pins a version, gets UNAVAILABLE. A call that needs a deployment's
  full record gets UNAVAILABLE for a later suffix. Lists and routing keep the prefix as described above.
  Compute configuration validation answers UNAVAILABLE if it cannot read the deployment. A caller can retry the
  same configuration because the node could not check it.
- **A call that lost every try** gets UNAVAILABLE, with the text `other changes to the store came first, please
  retry`. Nothing was written, so it is safe to send the call again. v1.32.0 answers a failed write condition with
  UNAVAILABLE as well (`service/history/handler.go:2291-2294 @ v1.32.0`). The answer names no run, and the node's log
  has the error.
- **A reply to a task that was running when its shard moved is accepted,** as v1.32.0 accepts it. Example: a worker
  picks up an activity on an old node, the shard moves, and the worker's result reaches the new owner. The task's token
  names the epoch from before the move, and that alone is no reason to refuse it. The write is still fenced by the
  present owner and epoch.
- **A worker's reply that reaches another node is passed on** to the shard's owner, once, when the node has a route to
  it. That goes for workflow tasks, and for activities by token and by ID. A 0.9.1 owner takes it like a reply that the
  worker has sent it itself. Without a route the worker gets UNAVAILABLE and sends the reply again.

These help the upgrade after 1.32. In the upgrade to 1.32 the old nodes are 0.9.1's, and what they answer can't change.

### 11. Work between shards (`crates/tokeira-runtime/src/outbound/driver.rs`)

The stored work, its retries and its receipts are today's. Three things are added.

**Waiting work goes out when its receiving shard has moved.** When a node sees in the view that a shard has a new owner,
it makes due every item of its own shards that waited for that shard, spread over 1 second. It doesn't wait for the last
shard of the store, which can come much later. The sending shard needs nothing, because its new owner has no retry delays
in its memory and tries everything at once. Without this an item could wait out a retry interval of up to 64 seconds
after nothing stands in its way.

- **A shard has moved when a node of this release owns it,** not when its old owner has let go. In between nobody could
  take the work.
- **How soon.** A look begins 2 seconds after the last one, and the store has 2 seconds to answer it. With the second of
  the spread, work is due at most 5 seconds after the move. With a store that needs 5 seconds for each look it can be
  11. The node then still reads the work from the store, and tries a limited number of pieces at once. So 5 seconds is
  the usual time for the first try, and no promise.
- **The work counts from zero failures again.** A shard that has only just moved may still be recovering and refuse it.
  The waits then double from 2 seconds on, so the work takes effect with the first try that the shard answers, and waits
  about as long again as the recovery took. An attempt that was under way during the move has met the old owner, so its
  failure doesn't count either.
- **Work that never waited for a shard keeps its delay.** So does work behind a circuit breaker.
- **Work goes on waiting for the shard that an earlier attempt named,** even if its last failure had another cause, such
  as an error of this node's own store. That failure says nothing about the shard and may even hide its refusal. The
  failures count on, so without this the work could sit out a delay of up to 64 seconds after the move.

**An old receiver declines work that it would do with a loss that stays.** It can read the sender's event, but not what
follows it, so it would act on the substitute for good: start a child without its version override, or put text in the
place of binary metadata. Four new phase numbers mark such work: a child's start, a child's replacement, a signal or
cancel, and a child's result, each "exact". 0.9.1 refuses a phase that it doesn't know before it reads or writes
anything, so the work stays stored and is tried again. A sender uses them only when another node owns the shard and
something would be lost.

- **A child's start and its replacement** are exact when the child has a version override of its own, takes over the
  build that its parent was assigned, or gets a payload with metadata that isn't UTF-8.
- **A signal and a child's result** are exact when a payload in them has such metadata. The target would keep the altered
  text for good and could never decode the payload. For a result that means one of a child that completed, failed or was
  cancelled. The details of a termination go to no parent.
- **A signal or cancel for children only** doesn't have to wait for its check. All that 0.9.1 lacks is the check that the
  target is a child of the sender. A run gets its parent at its start and keeps it, so the sender can make that check
  itself, and then sends the work under the old number. It checks in the receiver's order: a target that has closed,
  then the limit on signals, then the parent. If it can't load the target, it sends nothing and tries again. A signal
  that passes the check and has metadata that isn't UTF-8 still waits.
- **What is only shown isn't worth a wait.** For a cancel request from another run, 0.9.1 records a text of its own,
  "cancel requested by external workflow" with the sender's ID, in the place of the reason that the sender gave. A child
  that it starts lacks `source_version_stamp` in its start event, and the summary and details that its parent gave it.
  The upgrade documentation says so.
- **A system Nexus call** that an old node has refused can wait longer, up to about an hour, also after its shard has
  moved, because the time of its next try is stored.

**The result of a Nexus operation is held back, because 0.9.1 can't decline it.** A workflow that handled an operation
posts its result to the caller's address. A 0.9.1 node there turns metadata that isn't UTF-8 into text, stores that and
answers with success. The caller could then never decode the result, and nobody would send it again. So the new node that
owns the handler's workflow doesn't send a successful result with such metadata yet.

- **How long.** Until the caller's shard has moved. The first pass after this node has seen the move sends it, about a
  second later. A callback that 0.9.1 gave out doesn't name the caller's workflow, so its result waits until the upgrade
  is finished.
- **A failure or cancellation that 0.9.1 can't read waits too.** From about 420 KB on it can be too large for a body with
  the form of 0.9.1 in it, but not for one in the form of v1.32.0 alone ([Nexus design](../v132-nexus/design.md)). Any
  old node behind the address would refuse that one for good, so it waits until the upgrade is finished.
- **What goes at once.** Results whose metadata is UTF-8, all other failures, which 0.9.1 keeps as they are, all other
  cancellations, and every callback that this cluster didn't give out. If the store can't say whether it did, nothing is
  sent, and the next pass asks again. The namespace `default` has the same id in every cluster, so a callback into
  another cluster's `default` can wait without need. A process running alone holds nothing back, because no old node
  serves beside it.
- **The reason of a cancellation is lost at an old node.** 0.9.1 reads it, checks it and records only that the operation
  was cancelled (`crates/tokeira-kernel/src/kernel.rs:3217-3231`, `crates/tokeira-edge/src/nexus_callback.rs:128-166
  @ v0.9.1`). It does so with every cancellation, also before an upgrade. v1.32.0 keeps it as the event's cause
  (`components/nexusoperations/completion.go:90-114 @ v1.32.0`), and so does a node of this release. Such a
  cancellation goes at once all the same, because waiting could cost the operation its deadline. The upgrade
  documentation says so.
- **The address of a callback that 0.9.1 gave out is literal:** the host of its `system_callback_url`, the port on which
  it listened, and `/nexus/callback`. This release sends to it as it stands. A callback that this release gives a worker
  says `temporal://system`, and the sending node puts its own address in. So the old address has to lead to a new node
  until those operations have ended. Any node passes a completion on to the owner of the caller's shard. A refused
  connection counts as an attempt, and the next one comes after a second at first and at last after an hour. In the
  measured upgrade two results had been waiting like that, and both arrived at the first attempt after the address
  answered. The upgrade documentation says so.
- **Waiting is no attempt.** It counts neither against the callback nor against the circuit breaker of its address. It
  costs one look at the unmoved shards in each pass, and no read of the store.
- **What an operator sees.** Describing the handler's workflow shows the callback as blocked, without a time for the next
  attempt, and with this reason:
  `The callback waits for the upgrade, because an older node would alter or refuse it.`
  Only the node that serves the workflow knows of the wait, because nothing about it is stored. A node that starts during
  the move takes every shard for unmoved until its first look at the store.
- **What the wait can cost.** The operation's own timeouts go on. If one passes first, the operation times out although
  its work is done. The upgrade documentation says so.
- **The callback of a standalone activity isn't held back.** An old node looks for waiting ones itself every 30 seconds
  and sends them, whatever a new node does. The receiver then keeps the altered metadata, and an old node refuses a
  failure that it can't read. This needs `policy.compatibility.enable_standalone_activity_callbacks`, which is off by
  default, and the upgrade documentation says so.

**A Nexus operation waits for an endpoint that only 0.9.x knew** (Requirement 23). 0.9.x kept the endpoints in memory, so
they are missing on every new node until an operator has created them again. v1.32.0 fails an operation without an
endpoint for good, and here that would fail every operation that is due when its shard moves.

- **Which ones wait.** Those that were scheduled before `min(store_upgrade.finished_at)`, and all as long as no upgrade
  is finished. The first finish counts, not the last: from then on every endpoint is stored, so a later upgrade changes
  nothing. A store that 1.32 has created has that time from its creation. In a store in memory nothing waits, also when it
  was restored from a snapshot of 0.9.1. Nothing new is stored, because the operation carries the time it was scheduled.
- **When the store is asked.** Only when an operation has met a missing endpoint and the node doesn't know the time yet.
  Once there is one, the node keeps it. An error fails the attempt without a write, like one of the endpoint table.
  Until then, an operation that was scheduled since the node last asked makes one look of its own before it waits.
- **How they wait.** As behind an open circuit breaker, which is what holds them (`circuit_breaker.rs`). The missing name
  has an entry beside the endpoints' own, which opens after one look for 30 seconds. After that one of the waiting
  operations looks again. If it finds the endpoint, all of them are due. The look isn't a call, so the breaker of the
  endpoint itself doesn't count it.
- **What it costs.** One statement in 30 seconds for each name on each node, and no commit. 10,000 operations that made
  counted attempts instead would write some hundreds of times a second only to wait, and their growing backoff would hold
  them back after the endpoint is there. An operation that was already backing off writes the one commit that makes it
  due, and then it waits. A node remembers up to 4,096 waiting operations. Each one beyond that costs a read of its run in
  30 seconds.
- **An endpoint with another name now** is found by the ID in the operation's event, so its operations don't wait
  (`v132-nexus` Requirement 17.11). Only events that a node of 1.32 wrote have the ID. For this a node also reads the
  scheduled event of each operation that begins to wait, and each time it reads the run of one that it doesn't remember.
- **After a move** the next node learns by itself which endpoints are missing, with one read of each waiting run.
- **The clocks.** The time of an operation is from the clock of a node, and the finish from DSQL's. In a fleet the last
  operation of 0.9.x is minutes older than the finish. For a process running alone the two can be seconds apart, so its
  host's clock has to be right to within that.
- **An endpoint that an operator deletes later** also leaves the operations from before the finish waiting, and not
  failed. They end by their own timeouts, or once an endpoint has that name again.
- **Workflow tasks don't wait.** One that schedules an operation at a missing endpoint fails and is tried again, as at
  v1.32.0, so the workflow goes on once the endpoint is there.

### 12. Visibility (`crates/tokeira-projection/src/dsql_visibility_pass.rs`)

- The start check goes. The projector writes complete entries, ordered words included, from its first write. 0.9.1's
  queries don't read the ordered words.
- While the marker is incomplete, the query compiler uses 0.9.1's Text matching: a literal of exactly one ASCII word
  finds the runs with that word, and any other literal finds nothing. One query uses one rule for all its comparisons.
- **How a node switches.** It reads the marker again only for a query that compares Text, and only if its last read began
  2 seconds ago or more. The query waits for that read and goes by it. So the first such query on each node, more than 2
  seconds after the end, has the new matching. Once a node has seen the marker complete, it never reads it again.
- **The pass waits until the upgrade is finished,** and not only until every shard has moved. An old node with a shard can
  own a partition of the projection and publish a run again without the words. An old node without one still works on
  standalone activities, which have no shard, and publishes them without the words. The pass goes over the runs once, so
  it would never come back to an activity that was published behind it. Waiting costs time only: until the pass is done,
  Text matches as in 0.9.1.
- **Who runs it.** Every process waits for the recorded finish, and then runs the pass for as long as it holds shard 0.
  When the shard leaves, the pass stops, and the next owner goes on from the stored position. A pass that fails is
  started again after one second, then after twice as long each time, up to a minute. No call, start, drain or release
  waits for the pass.
- **It starts only if the copy of the older attribute index is recorded as complete.** The start check (component 14)
  refuses other stores already. If the pass meets one all the same, it writes nothing, logs one warning that says what
  to do, and doesn't try again.
- It goes over the published runs in key order, 256 at a time. For each it recovers a missing Text value and writes the
  words. A value comes from the run's state, from its newest entry that waits to be published, from a standalone
  activity's root, or from the value that is stored. A run that is being worked on often has a state newer than what is
  published. The pass then publishes the newest entry, which is complete.
- **A write never undoes a publication.** Each write locks the run's published row and does nothing if that has moved,
  because a newer publication is complete already. So the pass can run beside the projector, and beside a second pass
  when shard 0 changes its owner. The published version is a pair, the epoch and the transition, and one key covers
  workflows and standalone activities, so the check names the archetype as well.
- **Its position** is in the marker row and advances by compare-and-swap when every run of a page is done. A pass that
  was interrupted repeats at most one page, which does no harm. A position that can't be read starts the pass over.
- **What it takes from the pool.** All its reads go through the `Projection` connection class, those of a run's state
  and history included. Client lists and counts use `Read`. Both classes share one pool. The pass works on at
  most eight runs at once, and on no more than one for every four connections that the pool holds, but at least one. It
  begins no run while an operation waits for a connection. After a second of that it begins one all the same, because it
  would otherwise never end on a node that is always busy.
- **A call that fails is no finding.** It is repeated after one second, then after twice as long each time, up to 30
  seconds. Only if five looks at a run have failed and the store has then answered five other calls does the pass look
  once more and record the run as `read_failed`. Before it ends it looks again at every run with that reason, because
  nothing else returns to a run that has closed.
- **A run whose value can't be recovered** gets a row in `visibility_unresolved`, with a reason from a fixed list. A
  damaged registration of an attribute is such a reason for the runs that carry the attribute, and doesn't stop the
  pass. A later publication or a `repair` deletes the row. A repair does what the pass does for the runs that it is
  given, once their data is back, and can't set a value.
- A store that 1.32 created has a complete marker from the start, so no pass runs there.
- Between the start of the move and the end of the pass, `IS NULL` on an empty Text attribute can answer differently on
  an old and a new node. Other answers are the same.

### 13. A process running alone (`crates/tokeira-engine/src/node_claim.rs`)

- **`[runtime] successor = true`**, or `Engine::prepare_successor` in an embedded host, says "wait for the process that
  holds the claim". Without it, a held claim refuses after the acquire window, as today. `[runtime]` is a section of its
  own at the top level. The setting is a fixed choice at start, not dynamic configuration. It is refused together with a
  placement controller, with in-memory storage, and in an embedded engine's configuration.
- **Preparing** connects, checks and prepares the schema, warms the connections and opens the listener. It takes
  neither a claim nor a shard. On a served store it holds no more than the row that keeps two schema preparations apart.
  If the old process has the address, the start ends here. So two processes on one host need gRPC and metrics
  addresses of their own.
- **`Engine::prepare_successor` opens no listener and never creates a cluster.** The host has the clients and connects
  them again after the takeover. The engine to replace has a cluster, so a managed cluster's descriptor that is missing
  or names no cluster yet is an error that names the file. Otherwise a mistyped path would put a new and empty store in
  the place of the one that is served.
- **The listener answers with a small stand-in.** Every call to one of Tokeira's gRPC services gets UNAVAILABLE, one
  that names no shard included. A gRPC service that Tokeira doesn't have gets UNIMPLEMENTED, as from the real server,
  because load balancers probe with such a call and compare the status. An HTTP request gets 503. Only the question that
  a browser asks before a gRPC-web call (a CORS preflight) is answered as the server answers it. With a 503 there the
  browser would never send the call, and the page would see no status at all. The real services
  can't be built yet. Building them writes, and what they read can still change under the old process. The stand-in ends
  each client's connection after 3 seconds. A client repeats a call on the connection that it has, and the next one can
  lead to the old process.
- **A successor is ready as soon as its stand-in listens,** before its first look at the claims, and nothing that it
  waits for later makes it "not ready". So a process that keeps the setting is ready at each start before its shards
  answer. The documentation of the setting says so.
- **Waiting** looks at both claim rows every 250 milliseconds with one statement and no lock, and logs the holder every
  10 seconds. A look decides nothing. When both rows are free or expired, the successor tries to take its own, in one
  transaction over both rows. Only three things end the wait: a stop, a store to which a later release has written, and
  a store that belongs to another cluster. After any other error of the store it looks again. A look that gets no answer
  within 5 seconds, the wait for a connection included, is such an error. For an embedded successor a fourth thing ends
  the wait: a take that fails twice in a row.
- **An embedded successor returns to its host** when the take has failed twice, when it loses its claim and when its
  build fails. The host can start the earlier release again, which a `tokeirad` can't. The second take comes at once and
  is for the case that only the first one's answer was lost: the claim is then this engine's, and nobody else could have
  it for six minutes. The one error after which an embedded successor waits again is a server's claim that the recording
  finds, and only once the store has confirmed that this engine's own claim is released.
- **A process that is told to stop after a take without an answer** takes the claim once more and gives it back, so that
  the next process doesn't wait those six minutes. That holds for an embedded engine that takes over and for each
  `tokeirad`, a successor or not, also if the stop comes during a later look. The further take has 10 seconds. It isn't
  made if no commit was sent, or if the last take without an answer had found an expired claim. It would then begin the
  five minutes below again. The claim couldn't be given back during them, and the next process would only wait longer.
- **A `tokeirad` that loses its claim or the store before it serves waits again.** The operator has stopped the old
  process on its word, and if it ended as well, nothing would serve once the store is back. It ends its build, gives the
  claim back and goes on as before, with 250 milliseconds between two turns. The build's tasks have to end first,
  because the next build uses the same connections. If they don't within 30 seconds, the process ends with an error. An
  error that the next build would meet again ends the start too, for example a callback port that another program uses,
  and so does an error of an unknown kind. The claim is released first.
- **What the log says of a store that fails.** A new error is logged at once, and one that lasts again once a minute.
  What ended a build is logged before the build is taken down, because with a silent store that can take more than a
  minute.
- **A hold of its own that ended without a release** is waited out like that of any other process, 5 minutes after its
  expiry. A take that got no answer is no such hold: nothing ran under it, so the successor takes that claim again at
  once. The process remembers its hold until the store has confirmed the release, or until a look finds the same claim
  with somebody else. So `/readyz` doesn't put the wait down to the process before it.
- **Taking over,** for a successor and for any other process running alone:
  1. it takes the claim. After one that expired without a release it waits today's 5 minutes before it records or admits
     anything. 0.9.1 writes to runs without checking its claim, so nothing shorter is safe;
  2. it builds its services. All that can fail in the process itself comes here, with the one exception below;
  3. it records the ledger rows with the marks on both claims. If the other claim is held, a successor ends what it has
     built, releases its own claim and waits again. Any other process ends with an error;
  4. it accepts calls. A successor's server takes over the listening socket of the stand-in, which never closes in
     between, so no connection is refused. Other processes listen only now;
  5. it takes and recovers ten shards at once, and answers for each as soon as it is recovered. The claim tells it
     nothing about a fleet node. It leaves another owner's lease in place and tries again every 5 seconds until the
     store grants it a marked lease. A renewal keeps the epoch, so even a release by owner and epoch could evict a
     live node. A process of this release that ran alone leaves none that would make it wait: it never renews a lease,
     so 30 seconds after its last take all have expired, and one that stops sooner in order gives them back before its
     claim. If its stop has no time left for that, or the store doesn't answer in it, those shards wait for up to 35
     seconds: 30 for the lease to expire and 5 until the next try. The `tokeirad` of 0.9.1 takes its shards with the same
     30 seconds and never gives them back (`crates/tokeira-engine/src/lib.rs @ v0.9.1`), only its embedded engine does.
     It has taken them all before it listens. Replaced within 30 seconds of that, it leaves the last ones silent for up
     to 35 seconds too. After a crash the five minutes of step 1 are longer than any lease.
- **An address that is only reserved can still be lost.** A process has its addresses from step 2 on and listens on them
  after the recording: the one for Nexus callbacks, and without the setting the gRPC address too. On Linux a third
  process that sets `SO_REUSEADDR`, as most servers do, can listen there in between. The start then fails after the
  recording. The process has to be started again, and an earlier release can't take its place.
- **The address for Nexus callbacks can be the old process's.** 0.9.1 may close it a moment after it has released its
  claim. So a successor tries for 5 seconds to get it.
- **A shard whose take or recovery fails** is tried again every 5 seconds. The others answer meanwhile. If the leases
  can't be read at all, that is tried again every 5 seconds as well. A lease statement that fails is first made again at
  once, up to three times in all within the take's 4 seconds, because DSQL refuses the next statement of each open
  connection after a change of the schema. Without that, every shard that met such a refusal would be silent for 5
  seconds.
- **Work that writes in the background** starts after the recording. What needs every shard, such as the schedules, waits
  until each shard has been tried once.
- **A `tokeirad` that is told to stop during its start** ends the start and exits with success. Where nothing of its own
  can be under way in the store, it ends at once. The statement that takes the claim and the one that records are never
  cut short, because an answer that nobody waits for may still be a commit. Each has a limit of its own, 30 seconds for
  the recording (component 3). Then the process gives the claim back. During the five minutes after an expired claim it
  leaves the claim to expire (component 2). Then it closes its store, and it ends within 5 seconds of that, whatever
  else still runs. With a store that doesn't answer, giving the claim back can take 80 seconds: 10 for a renewal of the
  claim that is under way or for the further take above, 30 for the statements under way and 40 for the release. The
  upgrade documentation says to allow at least 100 for the whole stop.
- **An embedded engine doesn't fail its start after the recording,** because the way back is closed by then. Only the
  loss of its claim still ends the start, since another process serves the store then. An ordinary start returns when
  each shard has been tried once, or at its time limit. `take_over` returns right after the recording. A call for a shard
  that isn't recovered gets UNAVAILABLE in both cases.
- **The host's time limit doesn't cut the recording short.** The recording doesn't begin after the limit, but one that
  has begun may go on for 30 seconds more, which is one whole attempt. If the store still hasn't said whether it is
  done, the start fails, and the log says that nobody knows. A start that runs out of time before the recording leaves
  the store open to the release before. An ordinary start then leaves its claim to expire.
- **`take_over` has the same limit, but it begins only when nothing of the last owner can commit any more.** The wait for
  that owner and the five minutes after an expired claim don't count. A build that runs out of time is ended in order,
  and the claim is given back. That comes on top of the limit and takes nearly three minutes at most: 30 seconds for a
  recording that is under way, up to 80 for the claim, as above, 30 for the build's tasks and 30 for the connections.
- **The end of the upgrade** is recorded by the process itself, a `tokeirad` or an embedded engine, when every shard
  answers (component 9). If that fails, it tries again every 5 seconds.

`/healthz` answers 200 from the start. The first row that fits gives `/readyz`:

| What the process knows | `/readyz` | Reason it gives |
|---|---|---|
| It has handed over | 503 | `handed over to <owner>` |
| A successor that can't reach the store | 200 | `the store can't be reached; trying again: <error>`. It says so until the store has answered. An error that could hold a secret isn't shown |
| A successor that is prepared and waits | 200 | `waiting for the process that holds tokeirad-owner to stop: <owner>` |
| Any other process that waits for a held claim | 503 | the same |
| It waits after a claim that expired without a release | 200 for a successor, 503 otherwise | `waiting until <time>: the process that held tokeirad-owner ended without releasing it` |
| The same, and the holder was this process itself, a successor | 200 | `waiting until <time>: this process's own last hold on tokeirad-owner ended without a release`. The text names no process to stop, because that would be this one |
| A successor that hasn't looked at the claims yet, or that holds its claim and hasn't recorded yet | 200 | `taking shards: 0 of 32 answer` |
| Not every shard has been tried once | 200 for a successor, 503 otherwise | `taking shards: 12 of 32 answer` |
| Each was tried, and one has failed for a minute | 200 | `31 of 32 shards answer; shard 7 answers nothing: <error>` |
| Each was tried, and one isn't recovered yet | 200 | `31 of 32 shards answer` |
| Every shard answers | 200 | as today |

**The handover from 1.32 on.** The claim row gets three more nullable columns: the holder's release, and the id and time
of a request. The holder's release is Tokeira's release number. A take writes it and a release clears it. 0.9.1 doesn't
know the column. So if a hold of 1.32 ended without a release and 0.9.1 took the claim since, the row still names 1.32. A
successor of a later release then asks somebody who doesn't listen, and waits as it would without asking.

- **Who asks.** A successor whose first successful look at the claims finds a holder of 1.32 or later with an older
  release than its own. It first looks when it is prepared and its stand-in listens. A holder that stopped earlier would
  leave a gap that lasts until the successor is ready.
- **Whom it asks.** That holder, known by its claim and owner id, and nobody else. It chooses again, in the same way,
  each time it goes back to waiting, for example after it has lost a hold of its own.
- **How it asks.** It writes its id and the store's time, and writes the time again every 5 seconds while it waits. The
  write changes nothing unless that owner still holds that claim by the store's clock. A request without an answer is
  given up when the next one is due, so no more than one is ever under way.
- **Who listens.** The holder reads the request with its renewal, every 20 seconds. It ignores one that is more than 15
  seconds old, whose writer has gone, and any that comes before its own recovery is over, which means before it has tried
  each shard once. It doesn't wait until every shard answers. A shard that fails for good would otherwise block every
  later upgrade, perhaps the one that repairs it.
- **What it does.** It closes its listener, ends its open polls with an empty answer, and gives other open calls 5
  seconds. In the same 5 seconds it gives up the leases of its schedules and batch operations, and begins nothing more
  for them, so that the next process doesn't have to wait until those leases lapse. A stop without open calls can take
  those 5 seconds too, if a batch's attempt is slow or the store doesn't answer, and nobody serves meanwhile. That
  doesn't grow with the store. It takes no further shard either. With one read, made while the calls end, it finds the
  leases of its shards that haven't expired, and it gives them back with what is left of the 5 seconds. A process whose
  last take is more than 30 seconds ago has none, so the read is all that this costs it. If there is no time left or the
  store doesn't answer in it, one warning says so and the stop goes on. A process that has lost its claim leaves its
  leases alone. Then it closes the gate to the store, gives the statements that the store is still working on up to 30
  seconds, and releases the claim. Only after that does it cancel the rest of its background work and drop the calls
  that are left, with UNAVAILABLE. A task that is cancelled in the middle of a commit could otherwise still land it
  beside the next process. What works schedules and batches can end earlier, because each of its own writes names the
  lease or the version that it was decided on. A process that is told to stop does the same, request or not, and then
  exits. A fleet's node stops in the same order. It begins to give up its shards when its listener closes, and has given
  them up before its background work ends.
- **Calls that arrive on an open connection meanwhile.** A poll gets UNAVAILABLE, and so does an update that would wait
  for its worker, also one that starts its workflow. An empty answer would make the caller ask the same process again
  at once. UNAVAILABLE lets it wait and find the next one. Nothing is started by a call that is refused.
- **A release that fails is repeated,** at once if another transaction came first, and every 250 milliseconds otherwise.
  Each try has 10 seconds. Once the gate is closed and empty, the process can use the 20 seconds reserved for
  closing it. It tries until the latest confirmed hold runs out by its own clock, for at most 40 seconds from the
  first try. Renewals can extend the hold but cannot delay the stop beyond that limit. After a try without an
  answer, a row that is no longer its own counts as released. After a conflict it doesn't, because a conflict
  commits nothing. A connection that didn't answer isn't used again.
- **If the claim can't be released,** the process ends with an error and leaves the claim to expire. An idle process
  would only hide that the next one has to wait.
- **The last snapshot** of an in-memory store gets 30 seconds, the end of a periodic one that is still being written
  included. Without it the process ends with an error, and the snapshot before it stays whole.
- **Afterwards** the old process stays up, not ready and idle, so that a supervisor has nothing to restart. It watches
  both claims for 10 seconds. The transaction that releases the claim saves both counters. A missing row counts as
  zero because an insert alone takes nothing. The transaction that takes it back checks both counters under the
  same locks as a take. If either has advanced, even if the new holder has already left, the old process logs that
  another process took over and stays idle. Otherwise it takes the claim back under the same owner id, opens
  its listener again and recovers its shards by the same path as a successor. The id has to be the same, because
  a successor asks only the holder that it found, and 0.9.1's code makes a new id for each take
  (`new_owner_id`, `crates/tokeira-engine/src/node_claim.rs`).
- **Its own takes never end its return.** A take that is answered saves both counters too. So a process that took the
  claim back and lost it again before it served can take it back once more, unless another process has had it since. The
  counters of the take don't replace those of the release. Until the recording, an embedded engine of 0.9.1 can take and
  release its own claim beside a server, and that engine is no successor.
- **Once a successor has taken the claim,** the old process stays idle for good. It doesn't step in if the successor
  stops an hour later. The runbook says so.
- **A take clears the request** in the same write, also when a process takes its own claim back. So a new hold never sees
  a request that was meant for the one before it.
- **An embedded engine doesn't stop by itself,** because its host has the clients. `Engine::handover_requested` tells the
  host about a request that would count for a server too. The host then calls `shutdown`. The engine takes nothing back
  afterwards. If no successor follows, the host starts an engine again.

| What goes wrong | What the rules make of it |
|---|---|
| Two successors are started for one upgrade | One takes the claim. The other may ask only the holder that it found first, so it waits without asking |
| A supervisor or a reboot starts the old process again | If the newer release has added migrations, it refuses the store. Otherwise it finds a holder of a newer release and asks nobody. With `successor = true` it waits for as long as that one holds the claim. Without it, it looks for 80 seconds and then refuses to start, with the holder's name (Requirement 15.6). In each case the holder goes on serving |
| The successor dies after it has asked | Its request grows old and is ignored. If the holder already released and neither claim changed hands, it takes the claim back after 10 seconds |
| The successor needs more than 10 seconds to take the claim | The old process takes it back. The successor asks again within 5 seconds, and the old process hands over once more when its recovery is over. That costs one gap more than planned: the drain, 10 seconds and a recovery |
| Two processes of the same release | Neither asks. Telling the old one to stop gives the same short gap |

### 14. The conversions that go

The conversions for stores from before 0.7.0 go: the placement conversion, the CHASM pointer backfill and its fallback
read, the outbound cutover with its command, and the visibility attribute copy. A check at the start takes their place.
It comes before the schema is prepared and before a claim or a lease is taken.

- **An empty store can start.** A served store needs a schema of at least V136, four complete markers and a
  finished upgrade to the preceding data version. 1.32 has no earlier data upgrade to check.
- **The shard count has to match** as soon as the placement marker is complete, on an empty store too. That marker
  records the count by which runs are routed, and the creation of a store writes it before the first shard lease exists.
- **An empty store can lack the markers.** Its creation may have been cut short, and the start goes on with it.
  For example, the autoscaler can take its leader lease before the last migration. Only a row for a shard counts
  as evidence of service, even when that row has no owner or the lease has expired.
- **It reads the same number of rows for any contents.** What it reads depends only on the schema version and on the
  release's data version: nothing below V2, which has no lease table, whether there is a shard row below V136, and five
  single rows from V136 on. There a release with data version 2 or higher reads one row more, the end of the upgrade
  before its own. All of it is one read-only transaction.
- **A refusal writes nothing.** For an older schema or an incomplete marker it says to upgrade the store through 0.9.1
  first, and names the marker. 1.32 can start after that. A release with data version 2 also says that 0.10.0, which
  is 1.32, then has to serve the store until that upgrade is finished. If a store has runs but no outbound recovery
  marker, its writers must stop for the 0.9.1 outbound recovery plan and apply before 0.9.1 can start. The time grows
  with the number of runs. So where several markers are incomplete, it names outbound recovery first. On a fleet as
  well as a process running alone, 0.9.1 copies visibility attributes at start and then checks outbound recovery before
  placement. Placement requires every writer to stop and every live shard lease to expire, including the autoscaler's.
  The store stays out of service for that work, which grows with the runs and timers. The visibility copy
  serializes its pages on its progress row and delays each starting node until the copy is complete
  (`crates/tokeira-engine/src/lib.rs:3491,3903`, `crates/tokeira-storage/src/placement_upgrade.rs:113-121`,
  `crates/tokeira-storage/src/dsql/run_repository/placement.rs:179-198` and
  `crates/tokeira-projection/src/dsql_attributes.rs:1053-1074 @ v0.9.1`).
  For the shard count it names both counts and the setting.
- **Releases that raise the data version are taken one at a time.** 1.32 takes a store of 0.9.x directly. A release with
  data version 2 refuses such a store, because the upgrade to data version 1 isn't finished there. The refusal names
  that upgrade, and says to let 0.10.0 serve the store until it is finished. It says the same when 0.10.0 has begun the
  upgrade and isn't done.
- **A snapshot of the in-memory store** with an unfinished conversion is refused as well, and the refusal names 0.9.1
  alone. A snapshot has no record of upgrades, so a release with data version 2 loads one that 0.9.1 has converted.
  A physical timer section without placement progress is valid. For example, a reset can write the timers before
  publishing the new run. A timer whose run exists must be on that run's shard.

### 15. The upgrade after 1.32

The next release that changes stored data raises `DATA_VERSION` to 2 and follows the same path. The marks hold a number,
so 1.32's own take refuses a lease or a claim marked 2, and a 1.32 process that was already waiting for the claim
refuses then. Its nodes answer UNAVAILABLE where 0.9.1 answers INTERNAL, and hand over when they run alone. A release
that removes the acquisition sweep also needs a background conversion of older work rows, because then no take rebuilds
them. That conversion belongs to that release's spec.

## Data Models

| Object | Change | Written by |
|---|---|---|
| `shard_lease.held_until timestamptz`, `shard_lease.data_version integer` | nullable columns | every take, refresh and release of 1.32. A renewal writes only the first |
| `prepared_migration(version integer primary key, name text, checksum text, prepared_at timestamptz)` | table | `prepare` |
| `node_sighting(node_id uuid primary key, data_version integer, stream bigint, stream_open boolean, endpoint text, places_free integer, offers text, last_take text, heard_since timestamptz, heard_at timestamptz)` | table. `offers` lists shard numbers, `last_take` is `none`, `served` or `failed`. `stream_open` is written for every node and says whether its stream is open. A row without it counts as open. The finish asks for it only in the rows of old nodes | controllers |
| `take_failure(shard_id integer, node_id uuid, failed_at timestamptz, error text)`, keyed by shard and node | table | the controller that hears the node. Deleted when the shard serves |
| `store_upgrade(data_version integer primary key, finished_at timestamptz)` | table. The upgrade is finished when the time is set | the creation of a store; otherwise a controller, or a process running alone, once |
| `tokeira_control_lease.held_until timestamptz` | nullable column | the transaction that records the ledger, then every take, renewal and release of 1.32 |
| `tokeira_control_lease.data_version integer` | nullable column. A row without it isn't marked | only the transaction that records the ledger. On a marked row a take, a renewal and a release leave it and the older `expires_at` as they are |
| `tokeira_control_lease.holder_release text` | nullable column | a process of 1.32 or later that takes the claim. Its release clears it |
| `tokeira_control_lease.handover_requested_by text`, `tokeira_control_lease.handover_requested_at timestamptz` | nullable columns | a successor. A take clears them, and a release leaves them |
| `visibility_unresolved(namespace_id, run_key, archetype_id, workflow_id, run_id, authority_epoch, source_transition_seq, reason)`, keyed by namespace and run key | table | the visibility pass |

`prepare` creates `prepared_migration` itself, outside the numbered migrations, because nothing can be noted in it
before it exists. V137 through V143 add schedules and batches. The upgrade migrations start at V144.
None builds an index over existing rows. The claims' two columns for
the mark come with those of the lease, and the three for a handover have migrations of their own. The position of the
visibility pass uses its marker row. The lease under which `prepare` runs is a row of `tokeira_control_lease`,
`schema-prepare`.

## Feature Interactions

- **Autoscaling.** The operator stops the autoscaler before the upgrade and starts 1.32's after it, because the
  autoscaler picks nodes to remove without knowing the stage. If that is forgotten, a node that it removes in the middle
  costs what any stopped node costs.
- **Draining.** A new node that drains gives its shards to other new nodes, each on the controller's next pass, those of
  its takes under way included (component 6). From then on it has no place for another. An old one gives its shards to
  new nodes once the move has begun.
- **DSQL connections.** Up to twice the nodes run during the move. Both releases share the arrival time in DynamoDB.
  Only 1.32 reports its connection count there. The cluster limit applies to the sum of both releases' connections.
- **Continue-as-new, retries and resets** stay on the run's shard. A child on another shard is work between shards.
- **Standalone activities** run on whichever node reaches them first, old or new. A closing failure is always stored
  where both releases read it, during the upgrade and after it (component 9).
- **Schedules and batch operations.** 1.32 stores its own durably from the start, in tables that 0.9.1 never reads, so
  they can't stop a start of 0.9.1. Those of 0.9.x stay in its processes until they stop. Creating the schedules on 1.32
  before that would start each action twice. A batch operation started twice, once on each release, runs twice too.
- **Nexus endpoints.** Creating them on 1.32 while old nodes run does no harm, because an old node uses only its own.
  Every new node has one at once, also a node that starts later (`v132-nexus`).
- **Admission.** Preparing, the pass and the sweeps run in the connection classes they use today.
- **Embedded engine.** It is a process running alone. Its host makes the two calls of Requirement 15, and the gap is the
  time between the old engine's shutdown call and `take_over`'s first recovered shard.

## Correctness Properties

### Property 1: No statement of 0.9.1 takes a marked lease or a marked claim

*For any* sequence of 1.32's takes, refreshes, renewals and releases on a lease, with 0.9.1's insert, take, refresh,
renewal and release statements between them in any order and at any time, no 0.9.1 statement that names an owner other
than the marked lease's own changes a marked row. The same holds for a marked ownership claim and 0.9.1's claim
statements. The data version of neither falls. A lease or a claim that 1.32 has released can be taken at once by any
process that can read its data version, whatever the clocks of the two processes say.

**Validates: Requirements 2.1, 2.2, 2.3, 2.6, 2.7, 2.8, 2.9, 2.10**

### Property 2: No commit from an old node lands on a moved run

*For any* interleaving of an old owner's commits with a 1.32 node's take of the same shard, every commit that succeeds
under the old epoch is before the take, and none is after it.

**Validates: Requirements 2.4, 2.5**

### Property 3: The ledger is complete before the first mark

*For any* number of nodes that prepare, record and take leases together, interrupted at any point, no lease is marked
while the ledger lacks a migration of that release. The ledger ends with the rows that one uninterrupted node writes,
and they appear together with the marks on both ownership claims. That never happens while another process holds either
claim, or within 5 minutes after one expired without a release. While a live old node is left, they appear before any old
node is asked for a shard. 0.9.1's own check accepts the store until the rows are recorded, and refuses it from then on.

**Validates: Requirements 2.9, 2.11, 3.1, 3.2, 3.3, 3.4, 4.3, 4.4**

### Property 4: Preparing the schema carries on where it stopped

*For any* interruption point and any number of processes, every migration is applied, each is noted once with its
checksum, and a store that was empty ends as one created by the release.

**Validates: Requirements 4.1, 4.2, 4.5, 4.9**

### Property 5: 0.9.1 reads every state that 1.32 writes before the upgrade is finished

*For any* run state that the kernel can reach with `SharedForms::Previous`, payload metadata of any bytes included,
0.9.1's decoder reads the stored bytes, skips every section it doesn't know and returns the state without them. From
that state it derives the same workflow and activity rows. The comparison checks each operation, including the
exact child and Nexus rows described above. A missing child start must stay pending at the sender. 1.32 reads the
exact values back. 0.9.1 also reads every history batch of the run, its projection entry and its visibility memo.
In no event does it find an execution or run timeout of zero, and 1.32 reads each zero back.

**Validates: Requirements 9.1, 9.2, 9.3, 9.7, 9.8**

### Property 6: Shared data keeps its older form until the upgrade is finished

*For any* interleaving of takes, sightings, controller restarts and writes of shared data, no write of a new form, and
no accepted call from the list, comes before a time at which these held by the rows of the store: every shard was marked
and had been served for 60 seconds, no old node had been heard for 2 minutes, or for 20 if its row was open, and no
process running alone held its claim. The controller that wrote the finish had itself heard no old node for 2 minutes.
For the upgrade of a process running alone, it is a time at which that process held the claim and every shard answered.
The finished time is written once and never withdrawn, also if a row without a time was there before. 0.9.1's decoders
read every shared value written before it. When 0.9.1 writes such a value back, 1.32 reads the same worker deployment
and the same outcome of a closed standalone activity as before. The named cases are:

- one of two controllers hears an old node and can't write to the store for less than 20 minutes. The other one doesn't
  finish the upgrade;
- a controller stops, or an old node's connection is cut, and the node registers again after 65 or after 95 seconds;
- an old node leaves a controller that writes "closed", and registers with one that can read the store and not write to
  it. That one accepts the stream only when it can write;
- a controller accepts an old node before the upgrade's tables exist. It ends the stream after a minute of failed
  reads or a minute of failed writes, unless the node's row is written;
- the last "closed" of a stream fails once, or comes with a contact that is up to 500 milliseconds earlier than the
  row's. The row is closed all the same;
- the stream of a new node ends while the node recovers a shard, and passes run before its new registration, after it and
  after its first heartbeat;
- a controller stops or is lost together with its old node. The finish comes 20 minutes after that node's last contact.

**Validates: Requirements 12.1, 12.2, 12.3, 12.4, 12.5, 12.6, 12.8, 12.10, 12.11, 12.12**

### Property 7: Work between shards is late, and never lost or doubled

*For any* graph of runs, any order in which their shards move, and any choice of forms that an old node can't read or
declines, every child start, child result, signal and cancel takes effect exactly once. Once both shards have moved, it
is due within 5 seconds if the store answers each look within 2, also when its last failure had another cause than the
receiving shard, and takes effect with the first try that this shard answers. The one exception is the release of a child
that an operator has terminated before it was released: once the parent has recorded that end, it owes no release any
more, and the shard refuses the try as obsolete.

**Validates: Requirements 10.1, 10.2, 10.3**

### Property 8: Shards move one way, whichever controllers run

*For any* number of controllers, each connected to any part of the nodes, and any order of registrations, heartbeats,
losses, restarts, failed takes and lapsed leases, no new node is offered a shard before the move has begun, and as long
as no lease is marked, none while the snapshot shows fewer live new nodes than old ones or no live new node. In every
stage, a blocking claim permits no reservation or offer to any node. A lost node counts as live for up to 30 seconds
after it was last heard. No old node is offered a shard once a lease is marked. An old node is asked to give up a
shard only once the migrations are recorded, and only for a new node with a place free. While no node and no controller
is lost, drained or stopped, no take fails and each has its lease within 2 seconds, every shard that is given up finds
its place still free. No node ever has more than ten offers and takes. No write from an earlier stream changes a row.
Every shard whose owner some controller hears, or whose lease lapses, ends on a new node if the claims stay clear, one
stays alive and can recover it, and none is failing for good. If a take never answers, that needs a second node with a
place free that doesn't owe the outcome of an offer of the same shard.

In every stage, the shared plan prefers a node with a place that hasn't failed the shard since a node last served it.
After 30 seconds free with no pending offer or new failure, each controller can try its own nodes in the same order.
A controller with only failed candidates waits until 35 seconds. The last owner of a lapsed lease gets the shard only
when no other node has a place or each has failed it twice. Once that owner has failed too, the usual order applies.
A node whose last take failed gets no second shard beside the first. No old node is asked for a shard while one is
failing, nor for a second shard for a node that has recovered none. The named cases are:

- one controller can reach only nodes that have failed a shard. Another can reach a node that hasn't. A failure and
  then an offer each restart the wait. The untried node gets the first 5 seconds after the wait;
- every old node is on one controller and every new node on another, and the new node has one place left. Its take
  commits before, between and after the two controllers' passes, and a heartbeat crosses the offer on its way;
- the host of the controller that hears all the new nodes goes silent in the middle. No more than ten shards for each of
  them are free, no other is asked for once one has been free for 2 seconds, and all of them move after the nodes have
  connected to the other controller;
- every take fails on one node, from its start or after ten that succeeded. After the first failure the node has one
  shard at a time, and gets the same one again only while no other node has a place. Every shard ends on another node;
- the take of one shard fails on every node, before the mark or after it. No other shard is asked for, all the others
  answer, and the shard is offered again until a take succeeds. Then the move goes on by itself;
- two nodes with few shards each need minutes to fail a shard, and a third node with more shards can take it. The third
  gets its try after the two;
- a new node fails a shard, and an older controller places it on an old node. The move goes on;
- a node never says how a take ended. After 5 seconds, or after 2 from another controller, another node gets the shard,
  also when the first one connects again every few seconds, and the first one's place stays taken;
- the lease of a shard lapses, and no node but its last owner can take it. That node gets it back.

**Validates: Requirements 5.1, 5.2, 5.3, 5.4, 5.5, 5.6, 5.7, 5.8, 5.9, 5.14, 5.16, 5.17, 5.18**

### Property 9: A new node takes nothing from an older controller

*For any* mix of older and new controllers behind one address, and any reconnects among them, a new node takes a shard
only from a directive that carries its own data version or a higher one. It leaves a controller whose placement carries
less, also when that placement offers nothing.

**Validates: Requirements 6.1, 6.2, 6.3, 6.4**

### Property 10: Routes always name someone during the move

*For any* order of moves, reconnects between controllers, and calls that are refused as "not the owner", a route cache
that follows 0.9.1's rules accepts every change on every stream. For each shard the controller sends the owner or the
next owner. If it can name neither, it keeps the last route. A refused call can leave the cache without that route
until the take changes the epoch. A controller whose last good read is too old ends its routing streams. The limit
is three normal placement intervals of at least 5 seconds each, plus 5 seconds for the read. For example, with a
10-second interval the limit is 35 seconds. Nodes keep their routes while reconnecting and get a fresh table from a
controller that can read the store.

**Validates: Requirements 7.4, 7.5, 7.8**

### Property 11: Readiness follows the stage

*For any* sequence of views of the store and of controllers that answer, a new node of a fleet is not ready exactly in
these cases: it has got the signal to stop; or it doesn't know that the migrations are recorded, and only older
controllers answer, it hasn't read the store yet, there are fewer live new nodes than old, or a process running alone
holds its claim. A node knows of the recording from its start, from a read or from a shard that it has served, and never
forgets it. So once it knows, no loss of a node, no claim and no older controller makes it "not ready" again, whether or
not it serves a shard. A node that started before the recording, has served no shard, and hasn't been able to read the
store since, can't know of the recording and may answer 503. Every answer during an upgrade names what is awaited. When
the migrations are recorded, no shard has moved for a minute and some are left, it names those shards, their owners, and
which of the owners no controller of the new release hears. When a shard has been free, failing or under recovery for a
minute, marked or not, it names the shard, with the node that recovers it or with the last node that failed it and the
error. Going from one of the three to another doesn't start the minute again. No answer says that the old nodes can be
removed while a shard is unmarked, free, failing or under recovery. When every lease is marked and some are free or have
expired, the answer says that no shard can go back and how many have no live owner. No answer says that every shard
answers.

**Validates: Requirements 6.2, 7.1, 7.2, 7.6, 7.7, 8.2, 8.4, 8.5, 8.6**

### Property 12: Ownership is checked before the run is read

*For any* call that names a run, and any stored bytes, a fleet node that doesn't own the run's shard answers UNAVAILABLE
without reading the run's state, or passes a worker's reply on to the owner without reading it. A node that meets a
form it doesn't know or damaged run state answers UNAVAILABLE and writes nothing. In a recovery, a discovery pass,
a dispatch or a count, either kind of unreadable run leaves the other runs available, also when a part or a page of
its state is missing or altered, or when a row of its waiting work can't be decoded. A failed database call says
nothing of the run and fails the take.

**Validates: Requirements 11.1, 11.2, 11.3, 11.4, 11.6**

### Property 13: Text matches as 0.9.1 does until the pass is done

*For any* predicate compiled while the marker is incomplete, the matches equal those of 0.9.1's compiler on the same
rows, whichever release published them.

**Validates: Requirements 13.2, 13.3, 13.8**

### Property 14: The visibility pass converges without inventing

*For any* interleaving of publications, owner changes and crashes with the pass, every published run ends complete at
its published version or recorded as unresolved, and no value comes from anything but verified evidence. That includes a
standalone activity that an old node published after the last shard had moved. The marker completes only after every run
has been reached.

**Validates: Requirements 13.4, 13.5, 13.6, 13.7, 14.1, 14.2, 14.4**

### Property 15: One process admits work at a time

*For any* timing of requests, stops, kills, restarts, renewals and expiries among any number of processes, of 0.9.1 and
of releases from 1.32 on, no two processes running alone admit work at one time. A process running alone leaves each
live fleet lease to its owner. No commit of an earlier standalone process lands after a later one's first take.
Once the ledger is recorded, no 0.9.1 process admits work, whenever it passed its schema check. A
process of 1.32 or later gives up the claim only when it is told to stop, when its start fails, or on a request that a
newer release has refreshed within 15 seconds. A successor's start also counts as failed when it loses the store before
it serves, or finds the other claim held as it records the ledger, and it then waits again. When processes stop being
started, killed and stopped, and one is left that holds the claim, waits as a successor, or gave the claim up on a
request that nobody followed, one of them serves. The named cases are:

- a 0.9.1 process is waiting for the claim while the successor takes it, records the ledger, and releases the claim;
- a supervisor starts the old process again after a handover, and two successors are started for one upgrade;
- a successor dies after it has asked, before and after the holder has released;
- a successor takes and releases either claim between two looks, and the old process stays idle;
- a successor is too slow to take the claim within 10 seconds, and asks the same process again;
- a process is told to stop at each step of its start, the five minutes after an expired claim included;
- a successor loses the store or its claim at any point before it serves, and the store comes back.

**Validates: Requirements 2.10, 2.12, 15.2, 15.3, 15.5, 15.6, 15.7, 15.11, 16.1, 16.2, 16.3, 16.4, 16.5, 16.6**

### Property 16: A store that can't be upgraded is refused without a write

*For any* schema version, leases, markers, shard counts and finished records, this check lets a start go on exactly when
both of these hold. The store has no shard row, or its schema is at least V136, all four markers are complete and the
upgrade before this release's is finished. And the schema is below V136, or the placement marker isn't complete, or the
shard count that it records is the one that the process is configured with. So an empty store can go on without any of
the markers, and an empty store with a completed placement has to match its count too. The number of reads depends only
on the schema version and the release's data version, and a refusal writes nothing. The other checks of a start stay as
they are.

**Validates: Requirements 1.3, 18.2, 18.3, 19.4**

### Property 17: A take leaves 1.32's work rows

*For any* run state that 0.9.1 can write, with the work rows that 0.9.1 derives from it, the acquisition sweep leaves
exactly the rows that 1.32 derives.

**Validates: Requirements 9.5, 9.6**

### Property 18: A node takes its shards side by side

*For any* sequence of directives, sweep lengths, refused and failed takes, drains, stops and stream ends, a node begins
every offered take while fewer than ten are going, whatever the others are doing, and never two for one shard.
Heartbeats leave on time. A refused or failed take ends neither the stream nor another take. The node names the outcome
of every offer that reached it, also when it has lost the shard since or the stream has ended meanwhile, and also when
the store never answers. A failed take leaves no lease that the node could still release. A stream's end ends no take.
After every end of a stream that isn't the node's own stop, with an error, without one or by silence, the node connects
again, after its shortest wait if the stream had worked. Once a drain or a stop has begun, wherever each take is, no take
begins, and the node owns no shard when it reports itself safe to terminate or ends.

**Validates: Requirements 5.10, 5.11, 5.12, 5.15**

### Property 19: An operation of the release before waits for its endpoint without a write

*For any* number of starts and cancellations that were scheduled before the first finish of an upgrade and whose endpoint
is missing, and any moves of their shards, the wait adds no attempt or write until the endpoint exists or an operation's
own timeout ends it. If an earlier failure put the operation on pause, one write makes it due when the pause ends.
No node looks for one name twice within 30 seconds, but for the first look of an operation that was
scheduled since the node last asked for the finish. Once the endpoint exists, every one of them is called. One that was
scheduled later, or in a store that 1.32 has created, fails with the first look.

**Validates: Requirements 23.1, 23.2, 23.4, 23.5**

## Error Handling

| Condition | Internal handling | External effect |
|---|---|---|
| A new node reaches only older controllers, before the migrations are recorded | Doesn't register, asks again | Not ready: `waiting for controllers of this release`. Old nodes serve |
| The older controllers are put back after the recording | New nodes don't register with them and ask again. They keep the shards that they have | New nodes stay ready. Those without a shard name the controllers. If a node with shards is stopped or lost, its shards answer nothing until the controllers are replaced |
| A node started before the recording and hasn't been able to read the store since | It goes on reading every few seconds | It may answer 503 as long as it has served no shard. Its log says why the reads fail |
| Fewer new nodes than old, before the migrations are recorded | No shard moves, and the ledger isn't recorded | New nodes not ready, with both counts. Old nodes serve |
| Fewer new nodes than old, after the recording and before the first mark | No shard moves until there are enough again. A node counts for 30 seconds after its last heartbeat, and the first shard is asked for within 11 seconds of the recording. So a new node that is lost right after the recording doesn't stop the move | New nodes ready, with both counts. Old nodes serve. If the move has begun, every shard ends on the new nodes that are left |
| A process running alone holds a claim beside a fleet | No new offers or reservations. A fleet node keeps serving what it holds | Nodes name the holder and stay ready if they know of the recording. A crash costs up to 60 seconds and 5 minutes more. An orderly release costs none of that wait |
| No 1.32 controller hears the owner of the shards that are left | Those shards don't move | They are served by their old node. After a minute, `stalled`, with the shards and the node |
| A take fails on one new node | The node releases the lease and names the error. The shard goes to another node, and this one gets one shard at a time until a take succeeds | The shard is silent for one more take and sweep, and for 30 seconds more if the lease couldn't be released |
| A take fails on every new node | The shard is tried again, at most every 5 seconds. No other is asked for, and the upgrade isn't finished | That shard answers nothing. After a minute `/readyz` and the log name it, the last node and the error. The others are served where they are, and the calls that wait for the end of the upgrade stay refused |
| Another node took an offered shard first | The offer is dropped, and the place is given back when the node says so | None |
| A node never says how a take ended | After 5 seconds another node may get the shard, or after 2 one of another controller. The place stays taken | If the take hasn't committed, the shard is silent for about 5 seconds more. If it has, until that lease lapses |
| The store doesn't answer a statement of a take for 4 seconds, or one of a recovery for 30 | The take fails and the lease is released. Then the rules for a failed take hold | As above. A shard that one node recovers for longer than a minute is named with that node |
| A controller can't read the store, and another one can | 20 seconds after its last good read it ends its routing streams and refuses new ones. It places nothing meanwhile | Its nodes keep their routes until they have reached the other controller. Calls by an old route are refused, and clients retry |
| No controller can read the store | The same, on each | The nodes keep their last routes, and serve what the store lets them |
| A controller hears an old node and can't write to the store | The node's row stays open, and the upgrade can't finish for 20 minutes. After five minutes of failed writes the controller ends the node's stream. It accepts no new stream of an old node until it can write | The calls that wait for the end of the upgrade stay refused. The node keeps its shards |
| A controller accepted an old node before the upgrade's tables existed and still has no row for it | After a minute of failed reads or a minute of failed writes it ends the node's stream, unless the node's row is written by then | The node keeps its shards and serves. It connects again after its next wait, of up to 30 seconds |
| The last "closed" of an old node's stream can't be written | It is tried once more after a second. If that fails too, the row stays open | The finish can come up to 20 minutes after the node's last contact |
| A 1.32 controller is lost without closing its connections | Its nodes' pings go unanswered, and they connect to another one. Its places count for 10 seconds at most, and nobody asks for another shard while one waits | Up to ten shards for each of its new nodes may have been given up already. They answer nothing for about 15 to 20 seconds, and then for their own move. Any other shard keeps answering |
| A new node is lost or stopped during the move | Its places are gone at once, or after 10 seconds if its host went silent. Its shards are offered to the others | Up to ten shards wait for a place, about one sweep. If it was lost, those that it had taken wait for their leases to lapse first |
| A node drains or stops during a take | The take is ended and the shard released | During a move the controller looks every 250 milliseconds. Otherwise it looks on its next ordinary pass. An offer also takes the read and the commit of the reservation |
| A controller's host is lost while a 0.9.1 node is connected to it | 0.9.1 sends no ping. Its heartbeats go unanswered, so its membership stream fails when TCP gives up, after about 15 minutes with Linux defaults (not measured). The node then registers with another controller. On the routing stream it only reads, so that one never fails, and the node keeps its old routes until it is stopped | Until it has registered again, it serves its own shards, but they don't move, and the new nodes name it as `stalled`. Stopping it moves them on, at the cost of an early stop. Once it has registered, its shards move and the move ends. But shards that have moved since the loss stay out of reach by this node's routes until it is stopped. It refuses calls for them, and clients retry on other nodes |
| A placement without a data version, or with a lower one than the node's, an empty one included | Refused whole, connection closed | None |
| A schema statement conflicts with live transactions | DSQL answers 40001. Both sides retry | A short burst of retries |
| Preparing is interrupted | The next process carries on | Not ready, or not started, until it is done |
| A prepared migration's checksum differs | Start refuses | Names the migration. The old release serves |
| The ledger can't be recorded | The node tries again at its next look at the store, and `/readyz` gives the error | None while old nodes are left, because they still have every shard. Otherwise the free shards wait |
| A process running alone has lost its claim when it records | The transaction fails as fenced and writes nothing. A successor waits for the claim again. Any other process ends | Whoever holds the claim now serves |
| A process running alone gets no answer when it records, or an error that doesn't say whether it is done | It gives an attempt up after 30 seconds, and tries again on another connection as long as it holds its claim. An attempt that commits after all is found done | The gap is longer by that time |
| A successor loses the store or its claim before it serves | It ends its build, gives the claim back and waits for it again. While the store is away, `/readyz` gives its error. If the hold ended without a release, it waits out the expiry and the 5 minutes, and `/readyz` says that this was its own hold | Nothing serves until the store is back, and for up to 6 minutes more if the hold was lost |
| 0.9.x starts after the point of no return | Its own check refuses `FutureSchema` | It says that a later release migrated the store |
| A 0.9.x process running alone was waiting for its claim at that point | The marked claim is busy for ever | It refuses after at most 80 seconds and names the holder. An embedded engine refuses at once |
| The last new node is lost in the middle | Its shards stay marked and are offered to the next new node. So are up to ten more that old nodes had given up for it and that it hadn't taken yet, because no old node gets a shard after the first mark | All those shards answer nothing until a new node registers, also while old nodes live. The others are served where they are |
| An old node can't read what a delivery needs, or would do it with a loss that stays | The item stays and is retried, at once when the receiving shard has moved | The effect is late |
| A Nexus operation from before the finish finds no endpoint | It is held back, and one operation looks again every 30 seconds | Shown as blocked: `endpoint not registered`. It goes on once an operator has created the endpoint |
| The store doesn't answer such a look | The others wait on, and the next look comes after 30 seconds | None |
| A call that shared data can't take yet | Refused before any write | UNAVAILABLE: the upgrade isn't finished |
| Damage prevents decoding a namespace document | The frontend logs the cause | DATA_LOSS for a read of the document |
| A run's stored state is damaged or its form isn't known to the node | A call for it is refused. Recovery, discovery, dispatch and counts pass over it | UNAVAILABLE for that run. The others go on |
| A call loses every try to other writes or to a change of the schema | Nothing is written | UNAVAILABLE. The caller sends it again |
| The visibility pass can't recover a value | The run is recorded as unresolved | That run misses Text matches until it changes or is repaired |
| The visibility pass can't reach the store, or some of its calls fail | It repeats each call, at last every 30 seconds, and blames no run while the store fails other calls too | Text matches as in 0.9.1 for longer |
| A successor's old process never stops | It waits and says for whom | The old process keeps serving |
| The old process is killed | The claim expires after 60 seconds, then the 5 minutes run | The service is silent for about 6 to 8 minutes |
| A `tokeirad` running alone is told to stop during its start | It ends the start and gives the claim back when nothing of its own can still commit. During the 5 minutes, and with a store that doesn't answer, it leaves the claim to expire | The next process can take the claim at once, or waits for the expiry and the 5 minutes |
| A successor dies after asking for a handover | The holder ignores a request older than 15 seconds. After release it takes the claim back in 10 seconds only if neither claim changed hands | No gap before release. A return costs the drain, 10 seconds and a recovery. If another process took either claim and left, start a new process |
| A process of 1.32 or later can't release its claim, at a handover or a stop | It retries until the claim runs out or 40 seconds pass, then ends with an error | The next process waits for the expiry and the 5 minutes |
| A call is still at work 5 seconds after a stop began | Its next statement is refused, and the call is dropped once the claim is released | UNAVAILABLE. The caller sends it again and finds the next process |
| A shard fails on a process running alone | It is tried again every 5 seconds | That shard answers UNAVAILABLE, and `/readyz` names it after a minute. The others answer |
| A 1.32 process running alone starts on a fleet's store | It tries each shard and leaves live leases in place | The fleet keeps serving its shards. The process retries those shards every 5 seconds |
| A 0.9.x process running alone starts on a fleet's store | Before the recording it takes every shard. After the recording it refuses to start | Before the recording the fleet can lose its shards |
| A served store older than V136, or a marker incomplete | Start refuses, writing nothing | Says to upgrade through 0.9.1 first. A release with data version 2 names 0.10.0 after it |

## Departures From Temporal v1.32.0

| Concern | Temporal v1.32.0 | Tokeira | Why |
|---|---|---|---|
| A damaged run | A decode failure is terminal for its task. It is dropped or sent to the dead letter queue (`common/persistence/serialization/serializer.go:370-372`, `service/history/queues/executable.go:522-530,597-610 @ v1.32.0`) | Skip the run and retain its work rows | Only the stored run can say whether the work is due. A start must load it, so no task can start from an unreadable run. Recovery can rebuild the work after repair |
| Compute configuration validation when the store fails | INVALID_ARGUMENT (`service/worker/workerdeployment/client.go:2148-2160 @ v1.32.0`) | UNAVAILABLE | The caller can repeat the request without changing a configuration that could not be checked |
| Schema change | A separate tool applies it (`tools/sql`), and servers accept a newer schema (`common/persistence/schema/version.go:9-31`) | The new servers add to the schema themselves, and the ledger is recorded just before the first move | 0.9.1 refuses a newer ledger, and there is no command to forget |
| Old and new servers side by side | A server accepts a newer schema, so either release can own a shard | Shards move one way | 0.9.1 can't read all that 1.32 stores, and holding every form back would keep 1.32's features off |
| New forms of stored data | Switched on by dynamic config after a rollout (`common/dynamicconfig/constants.go:1888`) | Run data at once, shared data when the store shows that no old node is left | No dynamic config, and no step for the operator |
| Going back | An older server can run on the newer schema | Restore a backup, once the migrations are recorded | Follows from moving one way |
| Moving visibility | Two stores, dual write and a read switch (`common/persistence/visibility/visibility_manager_dual.go`; `common/dynamicconfig/constants.go:60-73`) | One store, rebuilt in place behind a durable marker | Tokeira has one visibility store |
| A Nexus operation without its endpoint | Fails for good (`components/nexusoperations/executors.go:174-191, 694-712`) | One from before the first finish waits. Later ones, and all in a new store, fail for good | 0.9.x kept the endpoints in memory, so nobody can bring them over in time |
| One process with the store to itself | No such mode | A successor that waits for the claim, and a handover from 1.32 on | Two processes can't share it, so the gap is made short |

After the upgrade, only the rows on a damaged run, on the configuration check and on a missing endpoint show in an answer
of the public API. The others are about how a release is rolled out.

## Evidence for the upgrade

Every row needs a recorded result before release. For example, the lease races need the outcome in both
commit orders on a disposable DSQL cluster.

"The measured upgrade" in the table is one of a fleet: three nodes of 0.9.1, 32 shards and about 119,000 runs, of which
about 25,000 were open. Clients and workers were at work all the time.

"The restored store" is a backup of that store from before its upgrade, brought back as a new cluster. "The small store"
is another fleet of three nodes of 0.9.1, with 12 shards, about 2,000 runs and two new runs a second.

| What | Why it matters | Evidence |
|---|---|---|
| 0.9.1 reads `FAR_EXPIRY` without an error, in its placement read, its renewal loop, its start and its claim | A read that failed would stop the old nodes | In the measured upgrade three old nodes ran for a minute beside marked leases and went on serving the shards they still had. Live test with the programs of 0.9.1 (`crates/tokeira-engine/tests/live_schema_beside_previous_release.rs`): a node started again beside marked leases read them, took the shards that were free and no marked one, and its routes stayed right. A `tokeirad` without a controller found its claim marked, waited for it and then refused to start, on a store that still had the schema of 0.9.1. Another one already waited for a held claim when the migrations were recorded. It went on looking and then refused with the holder's name, without taking anything (`previous_listener_waiting_at_recording_refuses_the_mark`) |
| 0.9.1's statements lose every race with a 1.32 take on DSQL, and its claim code with the transaction that marks the claims | The one-way rule rests on it | Live tests on DSQL. Each of 0.9.1's five lease statements ran against each of this release's five, from every kind of row and in both commit orders. Where both would have written, the second commit was refused with a serialization failure (`dsql_all_statement_pairs_in_both_commit_orders`). 100 generated sequences of both releases' statements left what the model says (`dsql_mixed_lease_statements_match_the_model`). 0.9.1's insert, take, renewal and release of a claim ran in both orders against the transaction that records the migrations and marks the claims. The two never both committed, and a claim that 0.9.1 held stopped the recording (`dsql_recording_races_claim_writers_in_both_orders`) |
| A real 0.9.1 node follows moves over a route stream that stays open, and connects again when a 1.32 controller stops | Otherwise its routes are up to 30 seconds old, or nobody hears it again | Running 0.9.1's own clients against this controller (`crates/tokeira-engine/tests/previous_release_clients.rs`). Each move reaches every old node within one pass. The node registers again after every way in which this controller ends its stream. When its controller stops, it is unheard for about 35 seconds if its first try finds the next one, and 30 more for each try that finds nobody. Its routing stream never shows it that a controller's host has gone silent. Its membership stream does so only when TCP gives up. Live test with three nodes of 0.9.1 and this release's controller (`previous_nodes_follow_this_releases_controller`): when one node was killed, the others owned each of its shards within a minute. When the controller was started again, it heard every remaining node within 70 seconds, and no shard moved |
| 0.9.1's serving nodes ride out schema changes on `shard_lease` and other busy tables, and give up no shard. 0.9.1 gives one up after more than three failed renewals in a row, one a second | The schema grows beside them | Measured: three nodes took all 19 migrations under load and gave up no shard. 186 calls were held up, none of whose attempts took longer than 0.2 seconds. No shard was silent for more than 0.6 seconds. Ten calls were answered INTERNAL, all within a tenth of a second |
| How many migrations 1.32 adds and of what kind, and how long they take | A start waits for them | 19, V137 to V155: nine tables, seven nullable columns and three indexes. Measured: 9.5 seconds through V154 on an empty store, and 39 seconds in the measured upgrade. 29 of these were the wait for the first index, which is on an empty table |
| New nodes that wait for the others change nothing for 0.9.1, and it goes on after they have gone | Until the recording, the way back is to stop them | Measured: first one and then two new nodes stood beside three old ones for two minutes. They answered `not_ready` and named how many nodes they had seen, moved no shard and stopped within 0.1 seconds. 0.9.1 then started 435 more runs on the prepared store, and all of them finished. On the restored store three new nodes waited for two minutes with no other controller than one of 0.9.1, and three more for two minutes beside a process of 0.9.1 that ran alone. Each named what it waited for. They changed no row that 0.9.1 reads, and it finished all the runs that started meanwhile. On the small store nothing was recorded in a minute with one of three new nodes, nor in one with two. With the third the migrations were recorded, but no shard moved, because the old nodes were connected to a controller of 0.9.1 only. Every shard was served, and the new nodes named the old ones in `/readyz` |
| How many DSQL connections both releases hold together | Up to twice the nodes run, and the cluster has a limit | Measured: 9,146 at most at one moment, where a cluster allows 10,000 by default. Each process of 0.9.1 held the 50 of its pool, three nodes 150 together. The processes of this release shared about 9,000, nine tenths of that limit. The count in DynamoDB excludes connections of 0.9.1, so about 1,000 are left for those |
| Every stored form that 1.32 adds is one that 0.9.1 reads, one that has a substitute which 0.9.1 reads, or one that this design holds back. That includes an override in a buffered event, and one in the versioning data of a start or a continue-as-new event, which no envelope shows | A missed form stops old nodes' task discovery, or the poll that needs the history | The inventory in `crates/tokeira-storage/src/previous_release/tests/inventory.rs` checks the named fields of copied records, stored layouts, event details and migrations against the tables above. The edge compares the internal descriptors, standalone activity tags and keys of populated JSON tokens and callbacks with the lists above |
| 0.9.1 never writes the state behind the three differences in derived work rows: a build without a deployment, an operation whose delivery has stopped, and two pending children with one workflow ID | Otherwise a take could leave a wrong row | Source check of `v0.9.1`. It sets a run's deployment and build together or not at all (`start_versioning`, `crates/tokeira-edge/src/translate/to_internal.rs`), and an activity copies the pair. It has no mark for a stopped delivery. It refuses a second child with the same ID (`DuplicateChildWorkflowId`, `crates/tokeira-kernel/src/kernel.rs`) |
| No SDK's replay depends on what 0.9.1's form of an event leaves out | A worker that polls through an old node sees that form | Measured with Go's SDK 1.44.0 while the small store's shards moved: it replayed the history of one long workflow as an old node gave it, 222 events, and later as a new node gave it, 392 events. No call was answered INTERNAL, so the run doesn't show what the SDK does then. Its calls went through a balancer to old and new nodes alike, and most attempts met a node without the shard or the queue. So many calls ran out of the SDK's 10 seconds: 172 of 949 signals, 192 of 949 starts, and all but a few queries. Of 757 short workflows, 561 weren't done when the check ended, more than three minutes after the last start. Other SDKs weren't tried |
| Work between runs is neither lost nor done twice while the shards move | Property 7, with a real 0.9.1 at one end | Measured: 5,536 signals, cancellations, child starts and child results, most of them between two shards, sent before, during and after the move. Each arrived once, and none was more than 10.5 seconds late. No answer was seen to be lost between the two steps, so that case rests on the tests |
| Nexus operations that wait at the move go on after it | 0.9.x's endpoints are gone, and its callbacks name an address | Measured: ten of ten completed. One had no endpoint, waited, and went on 20 seconds after the endpoint was made. Two whose results had nobody to receive them at the old callback address ended at the first attempt after it answered again |
| Runs of 0.9.1 read the same after the upgrade | Requirement 21.4 | Measured: the histories and descriptions of 2,796 runs of every kind, read at 0.9.1 before and at this release after. No event was missing or added. Four things read differently, all as v1.32.0 writes them: an empty memo and empty search attributes are left out, a run timeout of zero is written as `0s`, a scheduled Nexus operation shows its request ID, and the description of a finished child names the first run of its chain. On the restored store, after a process running alone had been replaced, had handed over and had been killed, the same questions found every run again. One search had 858 more results than before, because 0.9.1 hadn't indexed them yet when it was asked |
| The public API behaves alike on an upgraded store and on an empty one | A difference would come from what 0.9.1 left in the store | Measured: 26 of Temporal's functional suites on the restored store after its upgrade and on an empty one, 32 shards each. 21 of them passed whole on both. In the other five, seven tests failed. Three fail on both stores: one that fills a query buffer, one about a parent's close policy after a continue-as-new, and one that deletes a namespace with 100 workflows and waits 20 seconds for it. A cron child and three signals to another workflow ran out of the tests' time on one store or the other. Each of the four was run once more on both. One signal then failed on both, and one passed on both. The signal without a run ID failed again on the upgraded store only, and the cron child, which had failed on the empty store, on the upgraded one |
| A backup from before the upgrade serves 0.9.1 again | It is the only way back once a shard has moved | Measured on the restored store. As it was restored, three nodes of 0.9.1 served none of the 32 shards in a minute, because each lease still named a node of the old cluster. After the guide's statement had freed them, each shard had a node 26 seconds after the last of three nodes had started, and six runs that had waited in the backup went on. An embedded engine of 0.9.1 refused the store until the guide's statement had deleted its two claims, and then served |
| The end of the upgrade follows the last old node by itself | Shared data keeps its older form until then | Measured: recorded 122 seconds after the last of three old nodes had stopped. In a live test an embedded engine alone recorded it within a minute of its start (`an_embedded_engine_finishes_the_upgrade`) |
| How long the visibility pass takes, and its effect on live traffic | It goes into the runbook | Measured: 408 seconds for 119,400 runs, under load, none of them unresolved. A live test shows that it begins only after the end of the upgrade, and that Text matches as 0.9.1 does until it is complete (`live_visibility_pass_starts_after_the_finish`). A load of five new runs a second had the same answer times with the upgrade and the whole pass in it as in ten minutes after them. At the median a start took 185 and then 187 milliseconds, a signal 182 and 169, and the end of a workflow task 38 and 37 |
| What the visibility pass costs | It comes on top of the load, once for each store | Measured: about 0.24 DPUs a run, 0.14 of them for writes. That is what DSQL counted during the pass over 119,400 runs, less what it counted in an equally long time after it, under the same load |
| How long the gap of a process running alone is | The whole service is silent for it | Measured on a small store (20 finished runs and an open one, 32 shards), where a successor replaced a real 0.9.1 process without waiting workers. From the moment at which that process was told to stop, it had ended after 0.2 seconds, and the successor had the claim after 0.5. The first shard took a start after 4.5 seconds and the last after 5.6. Building the services took 1.45 seconds, the write of the migrations 1.19, and the recovery of the 32 shards 1.7. The old process had served for more than half a minute, so its leases had lapsed. The successor was built without optimization and didn't run beside its database (`previous_listeners_that_wait_beside_a_takeover_never_get_anything`). On the restored store, with waiting workers and under load, each shard was silent for 60.9 to 61.4 seconds. For 60.1 of them the old process waited for its open polls to end. The successor noticed 0.25 seconds later, built its services in 0.21 and wrote the migrations in 0.13. The first shard answered 0.38 seconds after that and the last 0.96. After a kill of a process with this release's code the next one had every shard after 5 minutes and 47 seconds: the claim ran out, the five minutes passed, and the last shard answered 1 second later. For a killed process of 0.9.1 this wasn't followed to its end. After four minutes the next one still waited, and named the time at which the five minutes would be over |
| How a load balancer's timing fits the 30 seconds of settling, and what early stops of old nodes cost | Clients must reach the new nodes when the first shard moves | Measured with an HTTP balancer: it had every new node 36 seconds before the first shard moved, which was 50 seconds after the start of the new controller. All 32 shards had moved 62 seconds later. When the three old nodes stopped, no open call was cut, but 27 calls that began before the balancer noticed were refused, and four more when a new node was started again. A shard of an old node that ended before the move waited 33 to 109 seconds for its next node. One waited 380 seconds, because 0.9.1's controller repeats an offer every five seconds, and a 0.9.1 node recovers the shard again for each. A controller of this release offers one shard at a time to such a node. On the small store, after the recording: an old node that was stopped with five shards took 59 seconds to end, because it waited for open polls, and new nodes had the shards 33 seconds later. They were silent for up to 92.7 seconds. The four shards of one that was killed had new nodes after 32 seconds. Its supervisor started it 52 times, and the schema refused each start. No other shard was silent for more than 5 seconds. When the 0.9.1 controller was killed and one of this release took its address, the last old node registered there, and its three shards moved within 8 seconds |
| How long the commit that takes a place adds to a shard's silence | It is paid once for each batch of offers to a node | Not measured by itself. It is part of the time for which each shard was silent in the measured upgrade: 1.0 second at least, 2.0 at the median and 2.3 at most |
| How the Java SDK treats an INTERNAL answer, which an old node can give while the schema is prepared | It goes into the runbook. Go's treats it as permanent and the Rust core retries it | Source check of the Java SDK 1.22.0, 1.40.0 and 1.41.1 (`GrpcRetryerUtils`). It does as Go's: INTERNAL is permanent when the server announces `internal_error_differentiation`, as 0.9.1 and 1.32 do |
| A real 0.9.1 node answers every history read of a moved run | 0.9.1's copied decoders read each stored batch, but the tests don't run its statements | In the measured upgrade old nodes were asked for the histories of six runs again and again. They answered until the shard moved, and named the new node from then on, so none was seen to read what this release had written. On the small store an old node was asked for eight histories, and went on answering for up to 13.5 seconds after the move. Six of its answers held events that this release had written, 2 to 11 of them. They differed from a new node's in three things only, as v1.32.0 writes them: an empty memo and empty search attributes are left out, and a run timeout of zero is written as `0s`. After that it named the new node |
| One process at a time has the store, whether it is a `tokeirad` without a controller or an embedded engine | Two would write to the same shards | Live tests on DSQL. A take of either kind against one of the other kind, in both orders of commit: the second commit was refused with a serialization failure, and its next try found the claim held (`dsql_different_kinds_of_take_conflict_in_both_commit_orders`). A successor that found the claim of an embedded engine held gave its own back, and served when that one was free (`a_successor_waits_for_an_embedded_engine_too`). A successor replaced a real 0.9.1 process while two more of them waited for the same store. The two were halted until the successor had the claim, because whoever looks first after a release gets it. Then they went on and got nothing: one gave up after its 80 seconds, and one was stopped while it waited. A third, started after the recording, refused the schema. 68 workflows finished on the successor meanwhile (`previous_listeners_that_wait_beside_a_takeover_never_get_anything`) |
| A process running alone that stops leaves nothing that the next one has to wait for | It is part of the gap | Live tests on DSQL (`crates/tokeira-engine/src/single_node_claim_live_tests.rs`), with a store without runs. With ten waiting workers the claim was free within 2 seconds of the stop. A successor noticed within a second that the claim was free, and had it within 3 seconds of the stop. The next process got every shard at its first try, also when the one before it had run for less than 30 seconds. A client that connected anew for each call was never refused a connection |
| A process hands the store over to a later release, and takes it back if nobody comes | Upgrades after this one use it | Live tests on DSQL. Two processes of this release that announced different ones: the later one got the store, and the earlier one stayed idle (`a_server_hands_over_to_a_later_release`). When the later one ended before it had taken the claim, the earlier one served again with every shard within 80 seconds, after a call that had used up its 5 seconds (`a_dead_successor_is_replaced_by_the_old_process`). When the earlier one had ended after its handover and was started again, it gave up after 80 seconds with the later one's name. One more of the earlier release, a successor, went on waiting and asked nobody. The later one kept its claim and every shard, and took four starts a second all the while (`an_old_process_started_again_leaves_its_successor_alone`). An embedded engine was replaced by another one in the order that the guide gives, and after a request to hand over, and the same workflow answered at the new one (`crates/tokeira-engine/tests/live_embedded_successor.rs`) |
| An expired claim keeps its five minutes, for a successor too | A write of the process before may still be on its way | Live tests on DSQL with a `tokeirad` and with an embedded engine (`an_expired_claim_keeps_its_five_minutes`, `embedded_expired_takeover_renews_through_quiescence_and_serving`) |
| A start that is stopped frees what it held | The next process would otherwise wait for minutes | Live tests on DSQL: stopped during the preparation, during the wait for the claim, and with the claim before the recording. The next process went on at once, and the store was still open to 0.9.1 (`crates/tokeira-engine/src/single_node_claim_live_tests.rs`) |

## Testing Strategy

- **Property-based tests** (`proptest`), each tagged `// Feature: online-upgrades, Property N`:
  - Properties 1 to 4 and 16 in `crates/tokeira-storage`, against a model of the lease rows, the claims and the ledger
    that runs 0.9.1's statements as well as 1.32's;
  - Properties 5, 6 and 17 there and in `crates/tokeira-runtime`, over states that the kernel generates, with 0.9.1's
    copied decoders and encoders;
  - Properties 8 and 10 in `crates/tokeira-controller`, over the pure placement function and a model of the rows,
    streams and passes of several controllers;
  - the finish of Property 6 there as well. Its model holds which old processes really run, and controllers whose writes
    fail for a while. A model that used the controller's own rule could find no fault in it;
  - Properties 7, 9, 11, 15 and 18 in `crates/tokeira-runtime` and `crates/tokeira-engine`, with the in-memory store and
    a paused clock;
  - Property 12 in `crates/tokeira-edge`;
  - Properties 13 and 14 in `crates/tokeira-projection`.
- **Property 19** has fixed cases and no generator: a thousand operations over ten minutes, a move, each side of the
  finish, a store that doesn't answer, and a process running alone.
- **Model check.** `spec/tla/31_one_way_lease.tla` models takes, renewals, releases, fenced writes and starts of both
  releases, with the ledger and the ownership claims. A start is two steps, the schema check and the claim, so that a
  0.9.1 process can wait between them. Nine negative configurations show what breaks when a release clears the owner,
  when the expiry isn't far ahead, when the mark comes before the ledger rows, when the claims aren't marked, when a
  fleet marks beside a held claim, when nobody waits after an expired claim, when a claim is renewed in the old form after
  the marks, when a lease of 0.9.1 is freed under its owner's name, and when a claim taken over from an expired one is
  released before its five minutes are over. A tenth belongs to the upgrade after this one, in which a release takes a
  free lease of a higher version than its own.
- **Live DSQL runs,** each on throwaway clusters that are deleted afterwards:
  - old and new lease and claim statements racing;
  - schema changes beside serving `v0.9.1` nodes;
  - the visibility pass on 100,000 runs;
  - a handover from a `v0.9.1` process;
  - the whole upgrade of a fleet from `v0.9.1`.
- **Simulation** (`tools/simulation/turmoil`). A turmoil scenario runs two controllers, three old and three new nodes
  with lost and restarted ones, hosts that go silent without closing a connection, drains during a take, takes that fail
  on one node or on all, and times in which every recovery is slow. It checks Properties 2, 7, 8 and 18 end to end, and
  that the end of the upgrade isn't recorded while an old node runs. The rules are judged on every tick and every
  message.
  - **Each rule has to be able to fail.** Some runs have a defect put into them, such as a controller that ignores how
    many places a node has, or one that counts a take as done while it lasts. A rule has to name the defect.
  - **A failing seed has to replay.** Four processes with one seed have to agree on every step. No seed decides the pace
    of a real thread, so a simulated host that gives work to one ends the run.
  - **What it leaves out.** An old node is 0.9.1's own membership and routing client over 0.9.1's lease statements,
    without a server. No process runs alone, no visibility pass runs, and the store never fails as a whole.
- **The previous release's decoders** stay in the test suite. When a release is cut, its own are copied in, for the next
  upgrade (Requirement 19).

## Specs and Documentation This Changes

- **`docs/operations/upgrades.md`** (new). The steps for a fleet and for a process running alone. For each: what stops
  answering, for how long, whether that grows with stored data, what refuses and why, and measured times. It starts with
  what doesn't survive, 0.9.x's schedules, running batch operations and Nexus endpoints, and with the way back. It lists
  the calls that are refused until the upgrade is finished. It gives the longest stop timeout for the older controllers, the highest
  `reconnect_max_delay_ms` for the old nodes and what more can cost, and has the operator start the new nodes when the
  last of those controllers has ended. It says what to do when the new nodes name a shard that answers nothing: keep the
  old nodes, and repair what the error names. It says that a process that has handed over doesn't step in again, and that
  lists keep 0.9.1's text for a memo that an old node published for a run that has closed. It says that an old node
  records a text of its own in the place of the reason that a workflow gives for cancelling another one, that a child
  started there lacks its summary and details, and what an old node shows of a moved run's history. It gives the
  statement that an embedded engine needs before it starts on a backup in a new cluster, the one that a fleet of 0.9.x
  needs there, and the one that frees the shards of a single 0.9.x node that has stopped. It says how repeated offers of
  0.9.x's controllers can keep such shards silent for minutes, and when the next node may be stopped. It says that the
  callback address of 0.9.x must lead to a new node until the operations that were given it have ended, that no namespace
  is deleted before the last old node has gone, that an old node loses the reason of a cancelled Nexus operation, which
  calls are refused or answered INTERNAL at a stop, a move and a change of the schema, and which fields of older runs read
  differently afterwards. And it says that clients and workers must reach the fleet through an address that spreads their
  calls over all nodes, because a node refuses a start or a poll that belongs to another one.
- **`docs/readiness/configuration.md`:** the callback address has to last as long as the operations that were given it.
- **`docs/provisioning/deployment-configuration.md` and `docs/platforms/observability.md`:** the successor setting, both
  claims read as one, when a process running alone accepts calls, and the readiness answers.
- **`docs/operations/visibility-upgrade.md`:** the background pass, `status` and `repair`.
- **`docs/operations/outbound-recovery-cutover.md`:** removed.
- **`docs/architecture/035-placement-and-membership.md`, `037-dynamic-placement.md` and
  `090-failover-and-recovery.md`:** the data version, the one-way move and pushed routes.
- **`docs/architecture/050-dsql-storage.md`:** marked leases, prepared migrations and shared forms.
- **`crates/tokeira-storage/AGENTS.md`:** migrations only add, the ledger is recorded before the first move, a new part of
  a run's state is a section, and what an event's older form can't hold follows the batch. Its sentence "only version 2
  is written", about namespace documents, becomes: version 1 until the store's upgrade is finished, and version 2 from
  then on.
- **Specs:**
  - `bundle-lease-fence` and `shard-placement-membership`: the mark, the data version, the one-way move, offers taken
    side by side, what follows a failed take, a drain or a stop during a take, and the end of a stream;
  - `controller-silent-node`: a released row counts as free, the stage and a free place decide who is offered a free or
    lapsed shard and when, an offer holds its shard back for 5 seconds only, a lapsed owner is tried when no other node
    can take the shard, a controller that stops ends its node streams, and a node pings its controller;
  - `v132-child-workflow-ids`: what had an envelope of its own is in state sections, and a repeated workflow ID is
    accepted as soon as the parent's shard has moved;
  - `v132-worker-deployments`: what had an envelope of its own is in state sections, and the suffix of a deployment
    waits until the upgrade is finished;
  - `v132-batch-operations-and-workers`: a poll's worker heartbeat goes to an old owner as `RecordWorkerHeartbeat`, and
    an old node never reads a batch of 1.32;
  - `v132-gated-surfaces`, `v132-lifecycle-fidelity` and `v132-standalone-activities`: what 0.9.1 reads of the forms
    they store;
  - `distributed-schema-startup-check` and `managed-embedded-dsql-schema-bootstrap`: listener nodes prepare, and the
    ledger comes later;
  - `single-node-claim` and `managed-embedded-dsql`: the marked claims, both of them read as one, the successor and the
    handover. For an embedded engine also the order of its stop, and a start that doesn't fail for a shard;
  - `runtime-sweeper-recovery`: a shard whose take or recovery fails at a start or in a move is tried again, and the
    others carry on. A worker's reply is decided by the run's stored state and not by the epoch in its token, and a node
    without the shard passes it on;
  - `bounded-visibility-apply`: the stopped upgrade and the copy retire;
  - `outbound-dispatch-recovery`: its cutover retires;
  - `workflow-dispatch`: its placement conversion retires;
  - `chasm-extension-archetypes`: the copy of the old pointers and the read of their table retire;
  - `durable-deadlines-immediate-serving`: its conversion ships in a release after 1.32 and follows this path;
  - `migration-runner-occ-retry`: a schema statement is also repeated when it meets another change of the catalog;
  - `runtime-activity-pump`, `workflow-dispatch` and `commit-fencing-correctness`: a reply to a task that was running when
    its shard moved is accepted.
