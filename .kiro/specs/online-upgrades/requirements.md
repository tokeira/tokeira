# Requirements Document

## Introduction

This spec says how a store moves from one Tokeira release to the next. The new release does the work itself, inside its
running processes. The operator deploys it and runs no upgrade command.

- **A fleet keeps answering.** Each shard moves once from an old node to a new one, and is silent only for its own move.
  The operator replaces the controllers first, starts all the new nodes beside the old ones, and removes the old nodes
  when the new release says that they can be removed.
- **A process running alone, or an embedded engine, doesn't keep answering.** Only one process may use the store, so
  there is a gap between the old one and the new one. From 0.9.x it is about 1 to 3 minutes. An unmodified 0.9.x process
  can't be asked to hand over.
- **Going back needs a backup** from the moment the new release records its migrations. In a fleet that is shortly before
  the first shard moves.
- **Schedules and running batch operations end with the 0.9.x process that holds them.** 0.9.x keeps both only in
  memory.
- **Nexus operations wait for an endpoint that only a 0.9.x process knew.** An operator creates it again, at any time.

One idea carries the design: **shards move one way.** Once a node of the new release has held a shard, no node of an
older release can take it. So the new release can write run data in its new forms at once, because no older node will
ever write to that run again. Only data that every node shares has to wait until no old node is left.

Scope:

- the marks on leases and ownership claims that make the move one way, and the controller that moves the shards;
- schema additions made while the older release serves;
- run data that older nodes can still read, and answers that clients can retry while releases are mixed;
- shared data, held in its older form until the upgrade is finished;
- the background visibility pass;
- the gap, and the handover, of a process running alone or an embedded engine;
- retiring the conversions that exist only for stores from before 0.7.0.

Out of scope:

- how a shard is taken over, which `durable-deadlines-immediate-serving` changes. Until then each move pays today's
  acquisition sweep;
- offering a lost node's shards again, which the `controller-silent-node` spec owns. This work brings it into the 1.32
  line first;
- what 1.32 does once it serves. That is Temporal v1.32.0 behaviour, owned by the 1.32 work.

Temporal v1.32.0 is the behavioural reference (AGENTS.md §8). History stays the authority (AGENTS.md §3). The kernel
stays pure (AGENTS.md §2) and changes only as Requirement 22.2 says. No system workflow is involved: every record here is
a durable row, in the style of `crates/tokeira-runtime/src/deployment_registry.rs`.

## Glossary

- **Store**: one DSQL database that a Tokeira deployment serves.
- **Served store**: a store with at least one row for a shard in `shard_lease`, even after release or expiry.
- **Empty store**: a store with no row for a shard. For example, a store with only the autoscaler's leader lease is empty.
- **0.9.x**: releases 0.9.0 and 0.9.1. Both use schema version V136.
- **1.32**: Tokeira release 0.10.0, which brings Temporal v1.32.0 compatibility.
- **Data version**: a number that a release raises when it adds a migration, or stores something that the release before
  it can't read. 0.9.x has none, which counts as 0. 1.32's is 1.
- **Old node, new node**: during an upgrade, a node whose data version is below the highest one deployed, and a node at
  that version. In the upgrade to 1.32 they are 0.9.x nodes and 1.32 nodes.
- **Live node**: a node that a controller of the new release heard from in the last 30 seconds, or an old node that
  holds an unmarked lease that hasn't expired. The second part finds old nodes that only an older controller hears.
  "A controller hears a node" means the first part.
- **Fleet node**: a `tokeirad` that takes its shards from the placement controller.
- **Process running alone**: a `tokeirad` without a controller, or an embedded engine. It tries to take each shard.
- **Shard**: an execution home, which holds runs. A store on DSQL has 32 by default.
- **Lease**: a shard's row in `shard_lease`: owner, epoch and expiry. A fleet node's writes to a run fail once the epoch
  has moved (`bundle-lease-fence`). The autoscaler holds one lease of its own to elect a leader, which covers no run.
- **Marked lease**: a lease that records the data version of the node that took it, in a way that 0.9.x can't undo.
- **Places free**: how many more shards a new node can recover now, out of the ten that it recovers at once, or out of
  one while its last take is a failed one. A place is taken from the moment a shard is about to be offered until the
  node names the outcome of that offer.
- **Failing shard**: a shard, marked or not, whose last take failed and which no node, old or new, has served since. A
  take fails when the node can't get the lease or can't finish the recovery. A take that is refused because another node
  holds the shard, or that a drain or a stop refuses or ends, hasn't failed.
- **Shard under recovery**: a shard whose lease a live new node holds while that node still owes the outcome of its take.
  The lease comes before the recovery, so such a shard answers nothing yet.
- **Moved shard, moved run**: a shard whose lease is marked, and a run on it.
- **The move**: the time from the first marked lease to the last.
- **Schema ledger**: the `schema_version` and `schema_compatibility` rows that every release checks when it starts.
- **Prepared migration**: one whose table, column or index exists, and which the ledger doesn't show yet.
- **Recorded**: said of a release's migrations when the ledger shows all of them. One transaction records them, and marks
  both ownership claims.
- **State section**: an optional, tagged part of a run's stored state. A reader skips a tag it doesn't know.
- **Refusing envelope**: a version tag on stored bytes that makes an older release refuse all of them.
- **Finished**: said of a fleet's upgrade when every shard has moved and has been served for 60 seconds without a break,
  which means that none was free, failing or under recovery; no old node has been heard from for 2 minutes; and no
  process running alone holds its claim. Requirement 12.2 says when an old node counts as heard for longer, and
  Requirement 12.3 when the upgrade of a process running alone is finished.
- **Ownership claim**: the row of `tokeira_control_lease` that a process running alone holds: `tokeirad-owner` for a
  `tokeirad`, `embedded-owner` for an embedded engine (`single-node-claim`, `managed-embedded-dsql`).
- **Marked claim**: an ownership claim in a form that 0.9.x reads as held by another process, always.
- **Successor**: a process started beside a process running alone, to take its place.
- **Unresolved run**: a run whose Text value the visibility pass can't recover from verified evidence.

## Target State

What stops answering when a **fleet** is upgraded in the documented order:

| Step | What stops answering | For how long | Grows with stored data |
|---|---|---|---|
| Replacing the controllers | Nothing | — | — |
| Starting the new nodes, the first of which adds tables, columns and indexes | No shard for long. While they are added, some calls to the old nodes are held up for a moment, and a few may be answered INTERNAL | On a store with 119,000 runs, under load, about 190 calls were held up. Their longest attempt took 0.2 seconds, and no shard was silent for more than 0.6 seconds. Ten calls were answered INTERNAL, all within a tenth of a second | No |
| Moving the shards | Each shard, for its own move. A few calls that an old node has in hand when it gives a shard up can be answered INTERNAL, which not every client repeats. On the store of the row above these were seven | Release, at most 250 milliseconds until the pass that offers it, one commit that reserves its place, take, and today's acquisition sweep. On that store, with about 25,000 open runs, each of 32 shards was silent for 1.0 to 2.3 seconds, typically 2.0, and the whole move took 62 seconds. The first shard had moved 50 seconds after the new controller started. The sweep took about 24 seconds a shard with 4,700 open runs each | Yes, until `durable-deadlines-immediate-serving` removes the sweep |
| Removing the old nodes after the move | Nothing, if each is taken out of the load balancer before it is stopped. Otherwise calls that begin after it has closed its port, and before the balancer notices, are refused. If the balancer tries no other node, they get its own answer, HTTP status 502. Open calls aren't cut | A moment for each node. When three were stopped at once, 27 calls were refused | No |
| The visibility pass | Nothing. Text queries match as 0.9.1 does until it ends | Just under seven minutes for 119,000 runs, under load | The pass's length, never an answer |

The new nodes aren't ready until the schema is prepared. That took 39 seconds on that store and 9.5 seconds on an empty
one. Its time is mostly that of DSQL's builds of three indexes. They are on new, empty tables, and no stored row is read
or converted. So it depends on how soon DSQL builds them, and not on the stored data.

While both fleets stand behind the load balancer, tasks can wait longer. Only the node that hosts a task queue gives out
its tasks, and a worker's poll reaches it less often among twice the nodes. Under load a task can wait for more than a
minute, and if few workers poll, the first task of a new workflow typically waits for up to one. None is lost, and the
wait ends soon after the old nodes have left the balancer. 0.9.1 behaves the same with as many nodes.

The callback address that a 0.9.x node gave out for the result of a Nexus operation stays that of the operation. No
release can change it, so it has to lead to a new node once the old ones have gone. If nobody listens there, the result
is tried again, after a second at first and at last once an hour, and its caller waits.

Outside the documented order:

| What happens | Effect |
|---|---|
| New nodes are started before the controllers are replaced | They take no shard and report not ready. The old nodes keep serving |
| New nodes replace old ones one at a time | The first new node reports not ready, because there are fewer new nodes than old. The rollout halts and the old nodes keep serving |
| New nodes are started while a process running alone serves the store | They take no shard, report not ready and name that process. It keeps serving |
| An old node stays connected to a controller of the older release | Its shards don't move, and it goes on serving them. After a minute the new nodes name the shards and the node |
| An old node is stopped before its shards have moved | Its shards wait as they do after a crash: until its leases lapse, 30 seconds after its last renewal, then a take and a sweep. If the move hasn't begun, the other old nodes take them, each node one shard after another, so the last one waits for the sweeps of those before it. Measured with three old nodes under load: 33 to 109 seconds until each shard answered again |
| One new node can't recover shards, for example because its host can't reach DSQL | It gets one shard at a time. Each that fails goes to another new node, so that shard is silent for one failed try more, and for 30 seconds more if the node can't release the lease. If the node worked before it began to fail, up to ten shards that were given up or taken for it wait like that once |
| No new node can recover a certain shard | That shard answers nothing until its data or the release is repaired. No other shard is asked for, so the rest stay where they are and are served. After a minute the new nodes name the shard, the last node that tried and the error. If 1.32 can't recover any shard of the store, that is one shard for each new node |
| A new node is lost or stopped during the move | Up to ten shards that were given up or taken for it wait for places on the other new nodes, about one more sweep. If it was lost, those that it had taken wait for its leases to lapse first |
| A 1.32 controller's host is lost during the move | Up to ten shards for each new node connected to it may have been given up already. They wait until those nodes have noticed and connected to another controller, about 15 to 20 seconds if the controllers' address leads to one by then, and then for their own move. No other shard is asked for in that time |
| A 1.32 controller's host is lost while an old node is connected to it | That node goes on serving its shards, but they don't move until its connection fails, about 15 minutes (not measured), or it is stopped. Until it is stopped, it refuses nearly every call for a shard that has moved since the loss, also after the move has ended. Clients retry on other nodes |
| The last new node is lost during the move | The shards that have moved wait for another new node. Old nodes can never take them |
| A 0.9.x process running alone is started, or is waiting, once 1.32's migrations are recorded | It refuses. A `tokeirad` that was already waiting for its claim does so after at most 80 seconds |

While no node and no controller is lost or stopped and the store answers in time, a shard is silent for its own move
only. A new node recovers one shard first, and then up to ten side by side. An old node is asked for a shard only when a
new node has a place for it. Until then the shard stays where it is and is served. A loss, a stop or a failed take in the
middle can make shards wait as the table says. The first shard of each node goes alone, which makes the move about one
sweep longer and no shard more silent.

While the store is slow or fails some of a controller's reads, a shard that was given up can wait about 10 seconds more,
or about 20 if its next owner's controller is gone. That holds if the write that reserves its place then commits within
2 seconds. Otherwise the shard answers nothing until such a write does. If a controller's successful looks are more than
about 10 seconds apart, it asks for no other shard, and one that was given up before waits until a look succeeds. None
of these waits grows with the data.

Until the upgrade is finished, 1.32 also refuses a few calls with an answer that clients retry (Requirement 12.6). A
fleet's upgrade is finished about two minutes after its last old node has gone, so old nodes that are left running keep
those calls refused. If the controller that heard that node is lost with it, or stops together with it, nobody records
that the node has gone, and the finish comes up to 20 minutes later. For a process running alone the upgrade is finished
once every shard answers.

Nothing refuses to delete a namespace meanwhile, but the documentation advises to wait until the last old node has gone.
An old node that works on a deletion removes the namespace after the delay that it saw first, even if a later request
asked for a longer one, and it leaves behind what another node started in between.

Nexus operations whose endpoint only a 0.9.x process knew wait until an operator has created it again (Requirement 23).
Nothing else waits for them, and each node makes one read in 30 seconds for each missing endpoint, however many
operations need it.

What stops answering when a **process running alone** is upgraded from 0.9.x is the whole service, for the sum of:

| Part | How long | Grows with stored data |
|---|---|---|
| The old process waits for its open requests, worker polls included | Up to 60 seconds. Near zero with no waiting worker | No |
| Its drain, before it releases its claim | Usually a few seconds, 30 at most | No |
| The new process sees the release and takes the claim | It checks every 250 milliseconds when the store answers promptly. A check can take up to 5 seconds. The take needs another transaction | No |
| It builds its services and records the migrations | 2.64 seconds on a store with 21 runs: 1.45 for the services and 1.19 for the write. A large store isn't measured | With the number of standalone activities, because the start reads each activity ID once. Not with the number of workflow runs |
| The acquisition sweep, until each shard answers | 77 seconds for 32 shards with 151,000 runs to check. Each shard answers as soon as its own sweep is over, so the first ones answer much earlier. With 21 runs, one of them open, the first shard took a start 0.7 seconds after the write and the last of 32 after 1.7 | Yes, as above |

That is about 1 to 3 minutes. On that small store the whole gap was 5.6 seconds until the last shard took a start, and
4.5 until the first one did. There a real 0.9.1 process had served for more than half a minute, no worker waited, and
the new process was built without optimization and didn't run beside its database. The gap with waiting workers, on a
large store and after a kill isn't measured. If the old process is killed or crashes before it releases its claim, the
parts are 60 seconds until the claim expires, a fixed wait of 5 minutes, and the sweep: about 6 to 8 minutes. An
embedded engine has the same gap when its host is replaced.

Three things come before that gap. While the successor adds the tables and columns, some calls to the old process are
held up for a moment, as in a fleet. Behind a load balancer, a successor that is ready gets a share of the calls
while the old process still serves, and answers UNAVAILABLE, so those calls are retried and take longer. And on one host
the two processes need ports of their own, for gRPC and for the metrics. Where there is only one port, the old process
has to stop first, and the start of the new one adds to the gap. Unless `tkr schema setup` has run before, so does the
time that the schema takes.

**The point of no return** is the write that records 1.32's migrations in the ledger and marks both ownership claims,
just before the first marked lease. While old nodes are left, that is before the first shard is given up, so no shard
waits for this write. Before it, removing 1.32 is enough and 0.9.x carries on. After it, no 0.9.x process can start
serving, and going back means restoring a backup and losing what was written since. 0.9.x nodes that are already running
go on serving the shards that they hold.

## Evidence From Current Code

Tokeira paths are at tag `v0.9.1`, or at `0633c979` where they say "at the tip".
All of it comes from reading code, except the times, which come from live runs.

**Leases and placement**

- **Take, renew and release.** 0.9.1 takes a lease that has no owner or whose `lease_expiry` has passed, and advances
  the epoch. It refreshes, renews and releases a lease only by its own owner name (`TAKE_OVER_LEASE`, `REFRESH_LEASE`,
  `RENEW_LEASE`, `RELEASE_LEASE`, `crates/tokeira-storage/src/dsql/run_repository/leases.rs`). A node's owner name is a
  random id made at each start.
- **A process running alone releases every lease when it starts,** whoever holds it, by reading each owner and epoch
  first (`self_assign_dsql_shards`, `crates/tokeira-engine/src/lib.rs`). So a mark on the lease alone doesn't stop such
  a process. Its ownership claim has to.
- **The controller offers only shards without an owner,** and spreads them over every node that has registered, whatever
  its release (`compute_desired_placement`, `crates/tokeira-controller/src/placement.rs`). It never asks a node to give
  a shard up, although nodes obey such a request (`apply_desired_placement`,
  `crates/tokeira-runtime/src/membership.rs`).
- **Controllers run side by side, and each knows only the nodes connected to it** (`LiveMembership`,
  `crates/tokeira-controller/src/membership.rs`; `shard-placement-membership` requirement 1.1).
- **A node reports its release when it registers,** in `RuntimeRegistration.version`, and nothing uses it. No message
  tells a node which release its controller runs (`proto/tokeira/internal/controller/v1/controller.proto`).
- **A node reads its next message only when the last one is done.** Its stream loop waits for every take and sweep of a
  directive, and sends no heartbeat meanwhile. A refused take ends the stream, and the wait before the next one doubles
  up to 30 seconds and never starts again. A node gives shards up one after another (`run_stream`,
  `apply_desired_placement`, `crates/tokeira-runtime/src/membership.rs`; the same loop at the tip and at `a721223f`).
- **A node whose stream ends without an error never connects again** (`MembershipClient::run`, same file; the same at
  the tip and at `a721223f`). Today's controller never ends one that way. It waits for open streams when it stops
  (`serve_with_graceful_shutdown`, `apps/tokeira-controller/src/main.rs`), and they never end, so it runs until the
  platform kills it and the node sees a broken connection.
- **A node doesn't notice a controller whose host has gone silent.** It connects without a ping
  (`HttpClient::plaintext`, `crates/tokeira-runtime/src/membership.rs` and `crates/tokeira-edge/src/routing_cache.rs`;
  the same at the tip), and only the controller pings, from `a721223f` on (`MEMBERSHIP_KEEPALIVE_INTERVAL`,
  `apps/tokeira-controller/src/main.rs`). A 0.9.1 node opens a new routing stream every 1 to 30 seconds, because its
  controller ends each one. On a stream that stays open it only reads, so it would wait there until it is stopped. Its
  membership stream carries its heartbeats, so that one fails when TCP gives them up.
- **A drain releases the shards that the node owns at that moment** (`apply_drain`,
  `crates/tokeira-runtime/src/membership.rs`), and a take doesn't look at it. That is safe today because the loop
  handles one directive after the other. A draining node refuses starts, signals and the like for the shards it has
  (`crates/tokeira-runtime/src/runtime/commit.rs`), and nothing asks it for a shard again.
- **A failed take costs a node its place in the fleet.** It ends the node's stream (`apply_desired_placement`,
  `crates/tokeira-runtime/src/membership.rs`), and the controller stops offering shards to a node without one. If the
  stream stayed, the same node would be picked again: placement takes the shard's number modulo the number of nodes
  (`compute_desired_placement`, `crates/tokeira-controller/src/placement.rs` at `a721223f`).
- **A failed recovery doesn't release the lease.** The node forgets the shard and stops renewing (`AcquisitionCleanup`,
  `crates/tokeira-runtime/src/runtime/membership.rs`), so the shard waits 30 seconds for the lease to lapse.
- **With `controller-silent-node`, a lease row with an owner counts as owned** until it has stood unchanged for 30
  seconds, whatever its expiry says (`LapseWatch`, `crates/tokeira-controller/src/placement.rs` at `a721223f`).
- **Writes to a run are fenced.** Each reads its lease row `FOR KEY SHARE` and checks owner and epoch (`FENCE_READ`,
  `crates/tokeira-storage/src/dsql/run_repository/mod.rs`). A process running alone writes without a fence.

**Which node a client reaches**

- **A call isn't forwarded to the right node, except a worker's reply to a workflow task.** A node that doesn't own the
  run's shard, or the task queue's home, answers UNAVAILABLE (`ensure_local`, `crates/tokeira-edge/src/routing.rs`). That
  goes for a client's start and for a worker's poll as well (`start_workflow_execution`, `poll_workflow_task_queue`,
  `poll_activity_task_queue`, `crates/tokeira-edge/src/workflow_service.rs`; the same at the tip). Only when the home has
  matched a task does it ask the run's owner to start it (`crates/tokeira-edge/src/grpc/workflow_dispatch.rs`). So the
  client reaches the owner only when a retry arrives there, and an owner that gets no client traffic leaves its shards
  unanswered.
- **Readiness means "listening".** `/readyz` turns ready when the gRPC listener is bound, whatever the node owns
  (`TokeiradReadiness::mark_started`, `crates/tokeira-engine/src/observability.rs`). Nothing in 1.32's code changes that
  yet.
- **Routes can be 30 seconds old.** The controller sends one snapshot and ends the stream, and the node reconnects after
  1 to 30 seconds (`subscribe_routing`, `crates/tokeira-controller/src/connect_service.rs`;
  `crates/tokeira-edge/src/routing_cache.rs`). With no route, a node treats the run as its own (`route_workflow`,
  `crates/tokeira-edge/src/routing.rs`; the same at the tip). A node that is told "not the owner" drops that shard's
  route (`invalidate_bundle`, `crates/tokeira-edge/src/routing_cache.rs`).
- **Some calls make no ownership check,** for example activity options, pause and reset, activity replies by ID, and
  workflow options (`crates/tokeira-edge/src/workflow_service.rs`).
- **A write loads the run before it checks ownership** (`command_home`, `crates/tokeira-runtime/src/runtime/commit.rs`).
  If the run can be read, the answer is ABORTED, which clients retry. If it can't, the answer is INTERNAL, which some
  clients treat as permanent. Nothing is written in either case.

**What 0.9.1 can read**

- **State.** It reads the `TKW4` envelope and earlier, and skips a state section whose tag it doesn't know
  (`apply_state_extension`, `crates/tokeira-storage/src/codec.rs`). At the tip every close writes `TKW6`, and some open
  runs write `TKW5` or `TKW6` (`HotState`, same file). Both are refusing envelopes, and no release has written either.
- **Payload metadata.** It decodes each value as text, so one value that isn't UTF-8 makes it refuse the whole record.
  At the tip a value is kept as bytes (`crates/tokeira-types/src/payload.rs`). Payloads sit in a run's state (memo,
  heartbeat details, last failure, last result, signal input), in a projection entry and a visibility row (the memo),
  and in a worker deployment (version metadata, compute configuration). One such projection entry stops its partition,
  and one such row fails the whole list (`decode_projection_rows`, `crates/tokeira-storage/src/dsql/projection_log.rs`;
  `row_to_execution`, `crates/tokeira-projection/src/dsql_store.rs`). 0.9.1 itself replaces such bytes with replacement
  characters when it accepts the payload (`payload_to_domain`, `crates/tokeira-proto/src/conversions/common.rs`).
- **Versioning overrides.** It refuses a state that holds one of the two kinds the tip adds: one-time, and pinned with a
  behaviour the server doesn't recognise (`VersioningOverride`, `crates/tokeira-kernel/src/state.rs` at the tip). A
  buffered event in the state can hold one too. So can the versioning data of a start or a continue-as-new event, and
  then it refuses the history batch, although its envelope is `TKH2`.
- **Children.** It knows one pending child for a workflow ID. The tip can hold two, and 0.9.1 then sees only the younger
  one and drops the older one's result as obsolete (`deliver_child_result`,
  `crates/tokeira-runtime/src/publisher/outbound/close.rs`).
- **History.** It reads `TKH2` and earlier, and ignores bytes after a batch's last event (`decode_history_events`,
  `crates/tokeira-storage/src/codec.rs`). At the tip, a run whose worker sends its version, as the Go SDK's does, has
  `TKH3` batches.
- **An old node reads a moved run's history to answer a poll.** The home of a task queue starts the task at the run's
  owner, and then reads the history itself (`poll_response`, `crates/tokeira-edge/src/translate/from_internal.rs`). A
  batch that it can't read fails the poll after the task has started. The task times out, and the same follows again.
- **It can read a state and still derive another work row.** An activity that follows its run's build is stored at the
  tip with an empty build. 1.32 derives its row without a build, and 0.9.1 with an empty one. 0.9.1's activity discovery
  then skips the row without a word.
- **Workflow task discovery stops at a run it can't read.** The error ends the page, and the next pass starts again at
  the head of the queue (`run_slice`, `crates/tokeira-runtime/src/discovery.rs`). Activity discovery skips only that run
  (`crates/tokeira-runtime/src/activity_discovery.rs`).
- **Work between shards.** The receiver reads the sender's state and one history batch. The sender reads the target's
  state. A failure is retried after 2, 4 and up to 64 seconds, and never given up
  (`crates/tokeira-runtime/src/outbound/driver.rs`).
- **Namespaces.** It reads document version 1 only, and one version 2 row fails the whole listing. At the tip every
  create or update writes version 2, and the version 1 encoder still exists (`crates/tokeira-storage/src/namespace.rs`).
  A 0.9.1 process that starts takes a namespace that `UpdateNamespace` has set to deleted for an unfinished deletion, and
  deletes its runs (`resume_namespace_deletions`, `crates/tokeira-edge/src/operator_service.rs`).
- **Standalone activities have no shard.** Every node works on all of them, publishes them and writes them back
  (`crates/tokeira-runtime/src/chasm/rebuild.rs`, `crates/tokeira-runtime/src/chasm/engine.rs`,
  `crates/tokeira-runtime/src/chasm/visibility_adapter.rs`). The tip writes a
  failure to a new field, tag 45, and clears the one that 0.9.1 reads, tag 24. 0.9.1 then answers with the message
  alone, and drops every field it doesn't know, tags 41 to 47, when it writes the activity back
  (`crates/tokeira-chasm-activity/src/state.rs` and `statemachine.rs`, both releases).
- **Worker deployments.** It reads one that the tip wrote, and drops the suffix with per-queue routes and the public
  conflict token when it writes the deployment back. It does the same to the last provider check of a compute controller
  (`crates/tokeira-storage/src/dsql/codec.rs`, both releases). 1.32 then repeats that check, so nothing else is lost.
- **The two releases don't choose alike from one deployment.** 0.9.1 takes the first deployment by name that knows the
  queue, and doesn't check that the chosen build serves it (`workflow_task_routing_config`,
  `crates/tokeira-runtime/src/deployment_registry.rs`). The tip counts only a build that serves the queue
  (`queue_routing`).
- **Schedules and batch operations.** 1.32 stores them in SQL tables of their own, which 0.9.1 never reads, so they
  can't stop its start. A 0.9.1 node answers from its own memory (`crates/tokeira-runtime/src/batch.rs`,
  `crates/tokeira-runtime/src/schedule.rs`). To a call that names one of 1.32's it answers NOT_FOUND, and its lists
  leave them out. It accepts a batch with the job ID, or a schedule with the ID, of one that 1.32 has, and runs it too.

**The schema**

- **0.9.1 looks only at the ledger.** It refuses a ledger row above V136 as `FutureSchema`, and doesn't look at the
  tables (`assess_schema_compatibility`, `crates/tokeira-storage/src/dsql/schema_compatibility.rs`). It checks once,
  when it starts. The controller and the autoscaler check nothing.
- **A migration and its ledger row are separate writes** (`crates/tokeira-storage/src/dsql/migration.rs`). One process
  migrates at a time, under a lease of its own.
- **The plain runner took 313 seconds to create the schema through V136** on an empty DSQL store.
  Preparing that store through V154 took 9.5 seconds. The three index builds overlapped and took 5 to 6 seconds
  each. Each other preparation step took 0.11 to 0.17 seconds
  (`time_preparation_from_the_previous_schema`, `crates/tokeira-storage/tests/dsql_prepare.rs`).
- **Beside three nodes of 0.9.1 under load, preparing a store with 119,000 runs through V155 took 39 seconds.** The wait
  for the first index took 29 of them, although its table was new and empty. All 19 migrations were noted within the
  last 0.4 seconds.

**A process running alone**

- **How 0.9.1 stops.** It closes its listener, waits for open requests, cancels its background work, drains and releases
  its claim (`crates/tokeira-engine/src/lib.rs`). A worker poll lasts up to 60 seconds
  (`crates/tokeira-edge/src/long_poll.rs`). A stopping fleet node still obeys its controller until its open requests
  end.
- **How the claim changes hands.** It lasts 60 seconds. A new `tokeirad` tries every 5 seconds for 80 seconds, then
  refuses. An embedded engine tries once and refuses. Whoever takes a claim that expired waits 5 minutes before it
  admits work (`EXPIRED_TAKEOVER_QUIESCENCE`, `crates/tokeira-storage/src/dsql/control_lease.rs`;
  `crates/tokeira-engine/src/node_claim.rs`; `acquire_embedded_ownership`, `crates/tokeira-engine/src/lib.rs`).
- **The ledger is checked before the claim, and not again.** So a `tokeirad` that is waiting for the claim when the
  ledger changes would still take a claim that is released to it, then every lease, and serve
  (`check_distributed_schema` and `take_node_claim`, `crates/tokeira-engine/src/lib.rs`).
- **A held claim** is a row with an owner whose `expires_at` hasn't passed (`acquisition_outcome`,
  `crates/tokeira-storage/src/dsql/control_lease.rs`). A fleet doesn't look at it. A process running alone doesn't renew
  its leases, so 30 seconds after its start they look abandoned, although it goes on writing.

**Everything else this spec relies on**

- **Every take repairs the shard's work rows.** The sweep rewrites the rows of runs with work and walks both dispatch
  indexes before the shard answers (`sweep_shard_inner`, `crates/tokeira-runtime/src/recovery.rs`).
- **On 0.9.1, schedules and batch operations live in the memory of one node** (`ScheduleStore`,
  `crates/tokeira-runtime/src/schedule.rs`; `BatchOperationStore`, `crates/tokeira-runtime/src/batch.rs`). A node
  answers schedule calls from its own memory. A scheduled start whose workflow belongs to another node's shard is
  recorded as failed and isn't tried again (`trigger_schedule_action`, `crates/tokeira-runtime/src/schedule.rs`).
- **1.32 refuses to start before a visibility upgrade** at the tip (`ensure_visibility_upgraded`,
  `crates/tokeira-engine/src/lib.rs`), and 0.9.1's Text matching is gone.
- **Old conversions leave markers.** They are single rows: `workflow_placement_upgrade` (V081),
  `outbound_recovery_upgrade` (V110), `chasm_backfill_marker` (V071) and `execution_visibility_attr_copy` (V091).

The behaviour this follows, from Temporal v1.32.0:

- **A newer schema is accepted:** "we only make backwards compatible schema changes"
  (`common/persistence/schema/version.go:9-31 @ v1.32.0`, called from
  `common/persistence/sql/sqlplugin/postgresql/db.go:118`).
- **Old record forms convert on read** and are written through on the next persist
  (`service/history/workflow/mutable_state_impl.go:519-533 @ v1.32.0`).
- **New persistence behaviour is switched on after a rollout,** by dynamic config: for example
  `history.enableTransitionHistory` (`common/dynamicconfig/constants.go:1888 @ v1.32.0`). Tokeira departs: durable rows
  replace dynamic config.

## Requirements

### Requirement 1: The new release upgrades the store itself

**User Story:** As an operator, I want to upgrade by deploying the new release, so that there is no upgrade command to
learn, to run in the right order or to forget.

#### Acceptance Criteria

1. THE upgrade from 0.9.x to 1.32 SHALL be done by 1.32's running processes, and SHALL NOT need an upgrade command.
2. WHILE a fleet is upgraded in the documented order, THE fleet SHALL keep an owner answering for each shard
   within the gaps in the Target State. A single call can fail. For example, an old node can answer INTERNAL to
   a start while a new node prepares the store. One measurement gives 7 such answers in about 90 starts.
   With the default policies, repeating the start with the same workflow ID avoids a second run if the request
   ID is the same or the first run is still open (`service/history/api/startworkflow/api.go:338-359 @ v1.32.0`).
3. IF a served store's schema is older than V136, THEN THE 1.32 process SHALL refuse to start, say that the store must
   be upgraded to 0.9.1 first, and write nothing. For a release with a higher data version, Requirement 19.6 holds.
4. THE upgrade documentation SHALL say for each step what stops answering, for how long, and whether that grows with
   stored data. WHERE it says that a fleet keeps answering, THE documentation SHALL also say that a process running
   alone and an embedded engine don't.

### Requirement 2: A marked lease never goes back

**User Story:** As a Tokeira developer, I want the lease row itself to keep older nodes off a moved shard, so that no
older controller, no restart and no late node can undo a move.

#### Acceptance Criteria

1. WHEN a node of 1.32 or later takes a shard's lease, THE node SHALL record its data version in the row, keep the real
   expiry in a column that 0.9.x doesn't read, and leave in `lease_expiry` a time that 0.9.x never sees pass.
2. WHEN that node renews the lease, THE node SHALL move the real expiry and write its address again. IT SHALL leave the
   owner, the epoch, the data version and `lease_expiry` as they are.
3. WHEN a node of 1.32 or later releases a lease, marked or not, THE node SHALL write the whole mark: an owner name that
   no process has, no endpoint, a time in `lease_expiry` that 0.9.x never sees pass, at least its own data version, and
   one fixed past date as the real expiry. EVERY reader of 1.32 SHALL take that date to mean that the lease is free now,
   so that no clock and no waiting is involved.
4. THE node SHALL take a lease only if the lease's data version is at or below its own, and the lease has no owner or
   its expiry has passed. For a marked lease that is the real expiry.
5. EVERY take SHALL advance the epoch, except an owner's own refresh of a lease that hasn't expired. Every write of a
   fleet node to a run SHALL CONTINUE TO be fenced by owner and epoch.
6. WHILE a lease is marked, no 0.9.x process SHALL change the row. The row itself SHALL refuse every take of 0.9.x, and
   every refresh, renewal and release under the name of a 0.9.x process. Criterion 10 SHALL keep out the one 0.9.x
   process that releases leases under the owner names it reads: one running alone.
7. THE data version of a lease SHALL never fall.
8. THE autoscaler's leader lease SHALL NOT be marked.
9. WHEN 1.32 records its migrations in the ledger of a store from 0.9.x, THE same transaction SHALL mark both ownership
   claims, `tokeirad-owner` and `embedded-owner`: an owner name that is never cleared again, an `expires_at` that 0.9.x
   never sees pass, and the real expiry and the data version in columns that 0.9.x doesn't read. On a store that 1.32
   has created, both SHALL stay unmarked until the next upgrade, because its ledger keeps 0.9.x out from the start.
10. WHILE a claim is marked, no 0.9.x process SHALL take it, and a process that passed its schema check before the
    ledger changed SHALL be refused like any other. A process of 1.32 or later SHALL take it only if its data version is
    at or below the process's own.
11. WHILE another process holds either ownership claim, and for 5 minutes after either has expired without a release,
    1.32 SHALL NOT record the ledger, and so SHALL take no marked lease.
12. THE 1.32 release SHALL treat the two ownership claims as one: a process running alone SHALL take its own only while
    no other process holds either. IF the one that it doesn't take expired without a release less than 5 minutes ago, THEN
    THE process SHALL wait as Requirement 15.7 says.

### Requirement 3: The point of no return is one recorded moment

**User Story:** As an operator, I want to know exactly when going back stops being simple, so that I can still withdraw
the release before it and have a backup ready after it.

#### Acceptance Criteria

1. UNTIL 1.32's migrations are recorded in the ledger, THE store SHALL hold nothing that stops 0.9.x, and 0.9.x SHALL
   start and serve on it. An ownership claim that 1.32 takes and releases before then SHALL keep the form of 0.9.x.
2. BEFORE any node takes a marked lease on a store from 0.9.x, THE node SHALL make sure that every migration of its
   release is recorded in the ledger. WHILE a live old node is left, a new node SHALL record them before any old node is
   asked for a shard, so that no shard waits for that write.
3. WHEN those rows are recorded, 0.9.x SHALL refuse to start. Its own check does this for any migration above V136, and
   the marked claims do it for a process running alone that had already passed the check.
4. WHEN several nodes record those rows at once, or one is interrupted, THE ledger SHALL end with the same rows as if
   one node had recorded them.
5. WHEN a process is about to record them, THE process SHALL log that from now on going back means restoring a backup.
   WHEN a process running alone receives confirmation of that commit, THE process SHALL log that it recorded the migrations.
6. THE release notes and THE upgrade documentation SHALL say when that point is passed, that a backup must exist before
   it, and that writes made after the backup are lost by a restore. THE upgrade documentation SHALL also say which two
   rows to delete when a backup is restored into a new cluster, because an embedded engine of either release refuses a
   store whose claims name another cluster. It SHALL also say how to free the shards that rows still give to a node that
   has stopped, for a fleet of 0.9.x on a restored store and for one that goes back before that point, because the
   controllers of 0.9.x give out no shard whose row names a node. The statements for that SHALL change only rows whose
   lease has expired.

### Requirement 4: The schema grows while the older release serves

**User Story:** As an operator, I want the new release to add its tables and columns while the old one serves, so that a
schema change holds some of my clients' calls up for a moment only, and adds nothing to the time that a shard or a
process is silent when it changes hands.

#### Acceptance Criteria

1. WHEN a 1.32 node or process starts on a served store at V136, THE process SHALL prepare the migrations that are
   missing, before it takes a claim or a lease or registers with a controller. Criterion 8 gives the one exception.
2. EVERY prepared migration SHALL only add: a table, a nullable column, or an index.
3. THE process SHALL record a prepared migration in a table of its own, and SHALL NOT record it in the ledger.
4. WHILE migrations are prepared and not in the ledger, 0.9.x SHALL start and serve.
5. WHEN several processes start together, THE store SHALL let one prepare at a time. WHEN one is interrupted, THE next
   SHALL continue from the first migration that is missing.
6. A release SHALL NOT build an index over a table that can already hold rows, unless nothing in that release needs the
   index before it is built.
7. WHEN `tkr schema setup` runs on a served store from an older release, THE command SHALL prepare the migrations and
   leave the ledger as it is, and say that a new node records them before the first shard moves.
8. WHERE a `tokeirad` is configured with `migration_policy = "validate_only"`, or an embedded engine with
   `DsqlMigrationPolicy::ValidateOnly`, THE process SHALL prepare nothing. IT SHALL start on a store on which every
   migration of its release is prepared or recorded. IT SHALL refuse a store that lacks one, and write nothing. For a
   served store it SHALL name both ways on: `tkr schema setup`, or a start that may prepare. For an embedded engine that
   is the policy `automatic`. For a `tokeirad` it is that policy or none, so its error says to remove the setting.
9. WHEN a store is empty, THE schema SHALL CONTINUE TO be created as today, ledger rows included. THE same transaction
   SHALL record the upgrade as finished, and the older conversions and the visibility rebuild as complete.
10. THE 1.32 release SHALL NOT drop a table, a column or an index. A later release SHALL drop one only after its own
    upgrade is finished.
11. WHEN several indexes can build independently, THE process SHALL submit them in migration order without waiting for
    each to finish, up to the available job slots and its own bound. BEFORE preparing a step that needs an index,
    THE process SHALL check that the index is valid.
12. WHILE an index is still building or invalid, THE process SHALL NOT report places, finish preparation or publish
    that migration or any later one in the ledger. For example, if the second of three builds fails, the store keeps
    its previous ledger and the older fleet continues to serve.

### Requirement 5: Shards move one way, side by side

**User Story:** As an operator, I want the controllers to move every shard to the new nodes in one sweep, several at a
time, so that releases are mixed for minutes, no new node is left to carry the whole load, and no shard waits behind
another.

#### Acceptance Criteria

1. WHEN a node of 1.32 or later registers, THE node SHALL report its data version. A node that reports none SHALL count
   as an old node.
2. THE controller SHALL record in the store each node that is connected to it, with its data version, its address, its
   places free, the offers and takes whose outcome it still owes, and two times by the store's clock: since when it has
   been heard from without a gap, and when it was last heard from. WHILE a new node is to record the migrations, WHILE
   shards move, and WHILE any shard is failing, THE controller SHALL do so with each heartbeat. Heartbeats that arrive
   while a record is being written MAY share the next one. A node of 1.32 or later SHALL send a heartbeat at least every
   5 seconds at all times. A record from an earlier stream of a node SHALL NOT replace one from a later stream. An old
   node gives its streams no number. For it, a record that a stream has ended SHALL NOT replace the record of a later
   contact, and a record of an earlier contact SHALL NOT open again what a later one has closed. Contacts of an old node
   that lie at most 500 milliseconds apart SHALL count as one, and between them the record that is written last SHALL
   decide, because two records of one heartbeat can differ by that much. The records of one stream SHALL take effect in
   the order in which THE controller made them, also when two of them carry the same time. The time at which a node was
   last heard from SHALL never go back.
3. EVERY controller SHALL take its decisions about the move from those rows and the lease rows, read in one snapshot, so
   that controllers running side by side decide alike.
4. WHILE the store shows an ownership claim that Requirement 2.11 waits for, THE controller SHALL neither reserve nor
   offer any shard in any stage. Otherwise, WHILE no lease is marked and there are fewer live new nodes than live old
   nodes or no live new node at all, THE controller SHALL offer no shard to a new node, and SHALL offer free shards to
   the old nodes by the shard's number among the old nodes that hold a lease or are connected to it, one shard at a time
   for each node. A node SHALL get the next one when the store names an owner for the last and the node was heard from
   within one heartbeat interval. A node with none of its own left SHALL take another's, and one that belongs to a node
   of another controller only when it has been free for 2 seconds. A shard whose lease has lapsed SHALL go to another old
   node than its last owner, if there is one. A shard on offer to an old node SHALL go to no other node until this one
   has been silent for three heartbeat intervals, its stream has ended, or it has sent two heartbeats since the offer. A
   shard on offer to a new node SHALL wait for the outcome, or until the 5 seconds of criterion 14 are over.
5. WHEN none of these has been so for 30 seconds, or a live old node is lost in that time, a new node that a controller
   of the new release has just heard SHALL record 1.32's migrations. Until they are recorded, THE controller SHALL go on
   placing shards on the old nodes whenever both claims are clear. WHEN the migrations are recorded and criterion 4
   doesn't apply, THE controller SHALL begin the move without another 30 seconds. WHERE no old node is live and
   criterion 4 doesn't apply, THE controller SHALL begin the move at once, and the first take SHALL record them.
6. WHEN the move has begun, THE controller SHALL offer shards to new nodes only, until every shard has moved. Once a
   lease is marked, THE controller SHALL NOT go back. Before that, criterion 4 SHALL decide on every pass, also when the
   migrations are recorded: the recording can't be undone, but it doesn't permit a shard to move.
7. THE controller SHALL ask each old node that it hears to give up a shard only when the shard's next owner has a place
   free, whichever controller hears that next owner. Only the places of a node that was heard from in the last 10
   seconds SHALL count. FOR a new node that hasn't recovered a shard since it started, THE controller SHALL ask for one
   shard at a time. WHILE any shard is failing, or has been free for more than 2 seconds, THE controller SHALL ask for
   no other. BEFORE it asks for a shard, THE controller SHALL have seen work for one normal placement interval and one
   second, so that every other controller has begun to look every 250 milliseconds. WHEN a look finds no work, one normal
   interval or longer after THE controller last saw some, it SHALL count that time again, because another controller can
   have missed that work. A gap without a successful look SHALL do the same only when it lasts 250 milliseconds more than
   two normal intervals, and 10.25 seconds at least, so that a controller asks as well while the store is slow. A shard
   that is free already SHALL NOT wait for that time.
8. WHEN a shard is given up or its lease lapses during the move, THE controller that hears its next owner SHALL offer it
   to that node. THE controller SHALL look for such shards every 250 milliseconds. The offer follows once that look has
   its answer and the record of criterion 14 is committed, so it takes the time of those two more. A node whose earlier
   record is still being written gets its next offer after it. IF the shard is still free after 2 seconds and isn't
   failing, THEN every controller SHALL offer it to a new node of its own with a place free, unless criterion 14 holds
   the shard back for an offer of its own. An offer that another controller has made doesn't hold it back then. Both
   nodes then have a place reserved, and one take gets the lease. At any other time, THE controller SHALL offer a shard
   that was given up on its next pass. When a take has failed, criteria 17 and 18 come before this.
9. IF an old node is stopped or lost while it owns shards, THEN THE controller SHALL offer them once their leases have
   lapsed, as `controller-silent-node` requires for any lost node: to new nodes if the move has begun, and until then to
   the old nodes that are left, as criteria 4 and 5 say.
10. WHEN a node of 1.32 or later is offered shards, in an upgrade or at any other time, THE node SHALL take and recover
    up to ten side by side, none waiting for another's recovery, and SHALL go on reading its stream and sending
    heartbeats. WHEN the node is told to drain or to stop, THE node SHALL say so in its heartbeats, refuse every offer
    that hasn't started and every later one, end or await the takes under way, and release every shard that they took.
    THE node SHALL NOT report that it is safe to terminate while a take is under way.
11. WHEN a take ends, THE node SHALL name the shard and the outcome in a heartbeat at once: it serves, it failed and
    with what error, or it was refused. THE node SHALL do so for every offer, even if it has lost the shard again since,
    and SHALL keep its stream. IF a take fails after the node got the lease, THEN THE node SHALL release the lease at
    once. IF the store leaves a statement of a take unanswered for 4 seconds, or a repair of a recovery for 30 seconds,
    or an earlier write to the shard on the same node doesn't end in 30 seconds, THEN THE take SHALL fail. IF the store
    leaves a list that the recovery reads unanswered for 30 seconds, THEN THE node SHALL ask for it once more over
    another connection, and THE take SHALL fail if that has no answer in 30 seconds either. The time that a call of the
    recovery waits for a connection SHALL NOT count. WHEN a repair has failed the recovery, THE node SHALL start no
    further call of the other repairs, SHALL take those that wait for a connection out of the line at once, and SHALL
    wait only for those that have one, 30 seconds at most, before it gives the shard up. IF another
    transaction wins the race for the shard's lease, THEN THE node SHALL repeat its own up to three times within those 4
    seconds, and a take that then finds another node's lease SHALL count as refused and not as failed. A recovery as a
    whole SHALL have no limit, because it grows with the shard.
12. WHEN a node's stream ends for any reason but the node's own stop, with an error or without one, THE 1.32 node SHALL
    connect again. THE wait before that SHALL start from its shortest after a stream that worked. Takes under way SHALL
    go on meanwhile, and their outcomes SHALL be named on the next stream.
13. THE 1.32 controller SHALL end a node's stream only with an error status, when it stops as well, because a 0.9.1 node
    that sees a stream end without one never connects again.
14. BEFORE a controller offers a shard during the move, THE controller SHALL commit that the place is taken. It SHALL
    give the place back only when the node names the outcome of the offer, and never because one heartbeat doesn't name
    the shard. WHILE a node has owed the outcome of an offer for less than 5 seconds, THE controller SHALL offer that
    shard to no other node, except as criterion 8 says for an offer of another controller. After that it SHALL offer
    the shard to another node with a place free, if the shard is still free or its lease has lapsed, and SHALL NOT offer
    it again to the node that owes the outcome. Each controller SHALL count the 5 seconds by its own clock, for each
    node and shard, from when it first saw the offer. A new stream SHALL NOT start them again. WHEN a node's stream
    ends, or the node says that it drains or stops, THE controller SHALL record that the node has no place, at once.
15. WHILE a node of 1.32 or later is connected to a controller, THE node SHALL ping the membership connection and the
    routing connection after 5 seconds without traffic, and SHALL take 10 seconds without an answer as the end of the
    stream.
16. WHEN a take fails, in an upgrade or at any other time, THE controller that hears the node SHALL record the failure
    in the store, with the node, the time and the error, in the transaction that gives the place back. WHEN the shard
    serves, THE controller SHALL delete its failures, in one transaction for the shard.
17. WHILE a shard is failing, THE controllers SHALL offer it to a node that has a place free and hasn't failed it since a
    node last served it, however long ago the others failed it. IF every node with a place free has failed it, THEN THE
    controllers SHALL offer it to the one whose last failure of it is oldest, and not before 5 seconds have passed since
    its last failure on any node. WHEN those 5 seconds are over, THE controllers SHALL look again at once, and SHALL NOT
    wait for their next regular pass. The last owner of a lapsed lease may be hung. Until it has failed the shard itself,
    THE controllers SHALL offer it the shard only when no other node has a place free, or each of those has failed the
    shard twice. IF a controller sees the failing shard free for 30 seconds without a pending offer or a new failure,
    THEN it SHALL try its own nodes in the same order. IF its best candidate has already failed the shard, THEN it
    SHALL wait 5 seconds longer to give an untried node on another controller the first chance.
18. WHILE a node's last take is a failed one, THE controllers SHALL give that node one shard at a time, in an upgrade or
    at any other time, and other free shards to the other nodes.

### Requirement 6: A new node takes nothing from an older controller

**User Story:** As an operator, I want a new node to wait for the new controllers, so that starting things in the wrong
order can't pass the point of no return.

#### Acceptance Criteria

1. BEFORE a node of 1.32 or later registers, THE node SHALL ask the controller for its data version.
2. IF the controller doesn't know the question, as one of 0.9.x doesn't, or answers with a version below the node's, THEN
   THE node SHALL NOT register and SHALL take no shard. WHILE it serves no shard, it SHALL give the reason that the
   controllers must be replaced, unless a claim holds placement back. For either reason it SHALL answer
   "not ready" as long as it doesn't know that 1.32's migrations are recorded, and "ready" from then on
   (Requirement 7.2). IF the controller can't be reached, or gives no answer within 5 seconds,
   THEN THE node SHALL take no shard from it either, but SHALL keep the reason that it gave before, because nothing shows
   that this controller is an older one.
3. WHILE that lasts, THE node SHALL keep asking.
4. IF a controller sends the node a placement without a data version, or with one below the node's, THEN THE node SHALL
   refuse the whole placement and close the connection, also when the placement offers nothing. THE node SHALL obey an
   order to drain from any controller.

### Requirement 7: Clients can reach a shard as soon as it has moved

**User Story:** As a client of a fleet, I want my calls to reach the new owner of a shard, so that a move costs me a few
retries and not the length of the rollout.

#### Acceptance Criteria

1. WHILE 1.32's migrations aren't recorded in the ledger, and the store shows fewer live new nodes than live old nodes or
   an ownership claim that Requirement 2.11 waits for, THE new nodes SHALL report not ready, and give both counts or the
   claim's holder as the reason. Without a live old node, one new node is needed, and the count says so. A claim comes
   first because replacing the controllers cannot free the store. Older controllers (Requirement 6.2) and a node
   awaiting its first look at the upgrade come before the counts.
2. WHEN neither is so, or the migrations are recorded, THE new nodes SHALL report ready, so that a load balancer sends
   them clients before the first shard moves. Once the migrations are recorded, a new node SHALL stay ready whatever the
   counts or a claim say, also when controllers of the older release are put back, and also when it serves no shard. A
   platform that sees new nodes turn not ready may roll back to 0.9.x, and 0.9.x can't start any more. A node that
   started before the recording, has served no shard, and hasn't been able to read the store since, can't know of the
   recording and may answer 503.
3. THE upgrade documentation SHALL say that the old nodes must stay until the new release reports that they can be
   removed, that up to twice the nodes run in that time, and what a platform that removes them earlier costs.
4. WHEN a shard's owner changes, THE controller SHALL send the change on every open routing stream at once.
5. WHILE a shard is between owners, THE controller SHALL name its next owner in the routes, so that an old node answers
   UNAVAILABLE and doesn't treat the shard's runs as its own. IF nobody can be named, THEN THE controller SHALL keep the
   last route. WHEN the next owner has taken the shard, THE controller SHALL send its route again, because a node that
   asked too early has dropped it.
6. WHILE no upgrade is under way, THE node's readiness SHALL CONTINUE TO mean what it means today.
7. WHEN a node gets the signal to stop, or begins to stop by itself, in an upgrade or at any other time, THE node SHALL
   report not ready from then on and say that it is stopping.
8. IF a controller's last successful read of the store ended more than 20 seconds ago, or more than three normal
   placement intervals and 5 seconds ago where an interval is longer than 5 seconds, THEN THE controller SHALL end its
   routing streams with UNAVAILABLE and refuse new ones until it can read again, so that no node follows its old routes
   while another controller moves shards. THE nodes SHALL keep their last routes and connect again. WHEN a routing stream
   of a 1.32 node ends before it has brought any routes, THE node SHALL wait at most 5 seconds before it tries again.

### Requirement 8: The operator sees where the upgrade stands

**User Story:** As an operator, I want the new release to tell me what it is waiting for and how far it has got, so that
I know when to act without running a command.

#### Acceptance Criteria

1. THE nodes and THE controller SHALL export as metrics the number of shards, the number of shards that have moved, and
   whether the upgrade is finished.
2. WHILE an upgrade is under way, THE readiness answer SHALL say what is awaited: the node's first look at the upgrade,
   new controllers, more new nodes, the end of a process running alone, or the shards that haven't moved. WHILE the
   migrations can't be recorded, it SHALL give the error. Several things that this criterion and criteria 4 to 6 name can
   be so at once. THE answer SHALL name the first reason that applies. In order these are a stop, a claim that
   blocks placement, older controllers, the wait for the first look, too few new nodes, a shard silent for a minute
   together with what is left of a move that stands still, a move that stands still, the error of the recording,
   and how far the move has got. THE log SHALL have each of the things that criteria 3 to 6 name, and that error,
   also while the answer gives another.
3. THE process SHALL log when it prepares the schema, when it is about to pass the point of no return, when the old nodes
   can be removed, and when the upgrade is finished. Each new node of a fleet SHALL also log once it has seen that the
   point is passed.
4. WHEN every lease is marked and the store shows no shard as free, failing or under recovery, THE readiness answer and
   THE log SHALL say that no shard can go back to an older node and that the old nodes can be removed. WHILE the store
   shows one as free, failing or under recovery, neither SHALL say that they can be removed. WHEN every lease is marked
   and some are free or have expired, both SHALL say that no shard can go back, and how many shards have no live owner.
   THE upgrade documentation SHALL say that "can be removed" doesn't promise an answer from every shard, because a node
   can fail before its leases expire. WHILE no old node is live and an open row holds the finish back, THE answer SHALL
   also say that the controller hasn't confirmed the departure and how long ago it heard the node. THE node SHALL log
   this once each time the wait begins, including after the old node is heard again and falls silent again.
5. WHEN the migrations are recorded, and no shard has moved for a minute while some haven't, THE readiness answer and a
   log line SHALL name the shards left and their owners, and say of each owner whether a controller of the new release
   hears it. WHILE Requirement 5.4 holds every shard back, that minute doesn't run, and the answer says what is awaited.
6. WHEN a shard, moved or not, has been free, failing or under recovery for a minute without a break, and the upgrade
   isn't finished, THE readiness answer and a log line SHALL name it, with the node that is recovering it, or with the
   last node whose take of it failed and the error, or say that no take of it has failed. A change among these three
   SHALL NOT start the minute again.

### Requirement 9: Old nodes can read moved runs

**User Story:** As a Tokeira developer, I want an old node to be able to read a moved run's state, so that work between
shards and task discovery go on while releases are mixed.

#### Acceptance Criteria

1. THE 1.32 release SHALL store every new part of a run's state in optional state sections, and SHALL NOT write a
   refusing envelope for state.
2. WHEN 0.9.1's decoder reads a state that 1.32 wrote before the upgrade was finished, THE decoder SHALL return the
   state without the new sections, and 0.9.1 SHALL derive the same work rows as 1.32 with only the two exceptions
   below. Each value that has no 0.9.1 form SHALL have a substitute that 0.9.1 reads, with the exact value in a
   section, so that 0.9.1 refuses no state.
   - **Only a younger child may be visibly delayed.** For example, two children with workflow ID `orders` await
     a start. An old receiver sees only the oldest pending child. 0.9.1 itself rejects a second request for a
     pending ID (`crates/tokeira-kernel/src/kernel.rs:6295-6297 @ v0.9.1`), so this preserves every start it
     could accept and keeps the older child's result deliverable. Once the older child starts, the reuse policy
     may settle the younger request. If delivery is still needed, THE sender SHALL keep retrying until the
     younger child becomes the oldest pending one with that ID or the receiving shard moves. THE delay SHALL
     end by the finish of the upgrade and SHALL NOT cause a duplicate start.
   - **A stopped Nexus delivery stays stopped.** For example, 0.9.1 can derive another start for an operation
     that has not started. Only the new owner may send work from that shard, and it SHALL NOT send the stopped
     start or cancel.
3. WHERE a state derives a workflow task row, THE state SHALL be one that 0.9.1's decoder reads, so that no run can stop
   an old node's task discovery.
4. THE 1.32 release SHALL write new forms of history events at once.
5. THE 1.32 release SHALL read every form that 0.9.x wrote.
6. WHEN a 1.32 node has taken a shard, THE shard's work rows SHALL be the ones that 1.32 derives from each run's state,
   whatever 0.9.1 had written.
7. THE 1.32 release SHALL store a payload metadata value that isn't UTF-8 as the text that 0.9.1 makes of it, wherever
   0.9.1 reads payloads from a run's state, a history batch, a projection entry or a visibility row, and SHALL keep the
   exact bytes beside it: in a state section, and after the value in a batch, an entry and a row. Every answer of a 1.32
   node from the run's state or history SHALL give the exact bytes. THE upgrade documentation SHALL say that a list shows
   that text for a memo that an old node published: until the run is published again, and for good if the run has
   closed.
8. WHERE an event keeps an execution or a run timeout of zero, which means that there is none, THE 1.32 release SHALL
   store the event so that 0.9.1 reads no timeout, and SHALL keep the zero beside it. 0.9.1 takes a stored zero for a
   limit that has passed. As the owner of a child's shard it would end the child as soon as it starts.

### Requirement 10: Work between shards is late and never lost

**User Story:** As a workflow developer, I want child starts, child results, signals and cancels to arrive while
releases are mixed, so that an upgrade never loses work.

#### Acceptance Criteria

1. IF an old node can't read what it needs to deliver or accept work from another shard, or would do that work with a
   loss that stays, THEN THE work SHALL stay stored and be tried again until it is done. Two things SHALL NOT wait, and
   THE upgrade documentation SHALL name them:
   - The Nexus callback of a standalone activity. An old node sends a waiting one itself, and a new node can't stop it.
   - Work of which an old node loses only what explains it: the reason of a cancellation, for a workflow as for a Nexus
     operation, and the version stamp, the summary and the details of a child.
2. WHEN the shards on both sides have moved, THE owner of the sending shard SHALL try waiting work again, usually within
   5 seconds as long as the store answers each read within 2, and SHALL NOT wait for its retry interval of up to 64
   seconds. With a slower store, or with more waiting work than a node tries at once, it takes longer than those 5. A call
   whose next try has a time of its own in the store SHALL keep that time, as a system Nexus call does that an old node
   has refused. IF the waiting work is the successful result of a Nexus operation, with payload metadata that isn't
   UTF-8, and 0.9.x gave out its callback, THEN it SHALL wait until the upgrade is finished, because that callback
   doesn't name the workflow that it goes to. A failure or a cancellation SHALL wait until then too if 0.9.1 would refuse
   it as too large or unreadable (`v132-nexus` Requirement 11.19). Any other failure, and a result whose metadata is
   UTF-8, SHALL go at once, because 0.9.1 keeps them as they are. Any other cancellation SHALL go at once too, although
   0.9.1 records only the fact and drops the reason (`crates/tokeira-kernel/src/kernel.rs:3217-3231 @ v0.9.1`), which
   v1.32.0 keeps as the event's cause (`components/nexusoperations/completion.go:90-114 @ v1.32.0`). Every cancellation
   that a 0.9.1 node receives has this loss, and holding it back could cost the operation its deadline.
3. THE upgrade SHALL NOT make any work take effect twice.

### Requirement 11: Clients get answers they can retry

**User Story:** As a client, I want a node that can't serve my call to say so in a way that I retry, so that an upgrade
never looks like a permanent failure.

#### Acceptance Criteria

1. WHEN a call names a run on a shard that the node doesn't own, THE 1.32 node SHALL answer UNAVAILABLE before it loads
   the run. WHEN the call is a worker's reply to a task and the node has a route to the owner, THE node SHALL pass it on
   to the owner instead (`runtime-sweeper-recovery` Requirement 3.6), also without loading the run's state. It MAY read
   which workflow the run belongs to, because a task token doesn't say it and the shard depends on it.
2. IF a call needs a stored form that a 1.32 node doesn't know, THEN THE node SHALL answer UNAVAILABLE and write
   nothing. A worker deployment list or routing refresh needs only the readable prefix. WHEN the suffix is from
   a later release, THE node SHALL keep the deployment in the list and route from that prefix. A read of the full
   record, a replacement and a deletion still need the suffix.
   IF history, a run's state or its extensions, or a standalone activity cannot be decoded because of damage,
   THEN THE node SHALL log the cause, answer UNAVAILABLE with `internal history service error` and write nothing. This
   includes `TKW5`, `TKW6` and a state that names another run. A damaged worker deployment record SHALL give INTERNAL.
   IF a namespace document cannot be decoded because of damage, THEN THE frontend SHALL answer DATA_LOSS. For example,
   `DescribeNamespace` with strong consistency reads the stored document even if a cached copy is available.
3. IF a 1.32 fleet node has no route for a run's shard and doesn't own the shard, THEN THE node SHALL answer
   UNAVAILABLE.
4. A process running alone SHALL CONTINUE TO treat every shard as its own, except one whose lease a fleet node still
   holds (Requirement 16.6).
5. THE upgrade documentation SHALL say what an old node shows of the history of a moved run, to a client while the
   node's route is old or missing and to a worker that polls through it: each event in 0.9.1's form, without what that
   form can't hold. IT SHALL say that nothing is lost and that a new node shows the whole history. IT SHALL also say that
   an old node can answer INTERNAL while the tables and columns are added, and which SDKs don't retry that answer.
6. WHEN recovery, task discovery, dispatch, the discovery of outbound work or queue statistics meet a run whose stored
   data is damaged or in a form the node doesn't know, THE node SHALL keep its rows, count its place in the page and go
   on with the other runs. Damage includes a state whose parts or pages are missing or don't fit together, a state that
   contradicts its row, and a row of the run's waiting workflow task, outbound operation, close intent or publication
   that can't be decoded. THE node SHALL log the run key, which of the run's data is damaged and a remedy, and count
   skips wherever it counts unknown forms. Task discovery SHALL log a run once in each acquisition of its queue's shard
   and count every skip. A scan that leaves out such a row, sticky recovery and the pages of shard recovery SHALL log a
   run once in a process. THE node MAY stop after 1,000 such reports of damaged runs, and after 1,000 of runs that need
   a newer release. Reports of the one sort SHALL NOT use up those of the other.
   For example, a damaged first run on a shard lets the second run serve and the upgrade finish. Another example is a
   damaged operation row that fills a page alone: the scan finds the operations behind it. IF a database
   call fails after its retries or the lease is lost, THEN THE node SHALL end the take.
   WHEN the check whether a worker deployment version is drained meets such a run in the version's namespace, THE
   node SHALL log the run key, keep the version DRAINING and count the check as made. A description or a list of
   worker deployments and a query of a workflow pinned to the version SHALL go on. IF another check has found the
   version drained in the meantime, THEN THE version SHALL stay DRAINED.
7. IF DSQL refuses any statement of a commit, a deletion or a step of a reset with a serialization conflict, or a read
   that a call waits for, THEN THE release SHALL try again. IF every try is refused, THEN THE release SHALL answer
   UNAVAILABLE, except that a worker deployment API SHALL answer RESOURCE_EXHAUSTED when a read or write of the
   deployment fails this way. Validation of a compute configuration SHALL answer UNAVAILABLE. For example,
   a start that reads a deployment also gets UNAVAILABLE.

### Requirement 12: Shared data waits until the upgrade is finished

**User Story:** As an operator, I want data that every node reads to keep its older form until no old node is left, so
that one write from a new node can't stop the old ones.

#### Acceptance Criteria

1. THE upgrade of a fleet SHALL be finished when all of these hold by the rows in the store: every shard's lease is
   marked with the new data version, and every shard has been served for 60 seconds without a break, so that none was
   free, failing or under recovery; no controller has heard from an old node for 2 minutes; and nobody holds an
   ownership claim that Requirement 2.11 waits for. A shard counts as under recovery for as long as a controller has
   recorded the take in the last 30 seconds.
2. ONLY a controller that has itself been running for at least 180 seconds SHALL judge the second fact, and only if both
   the store and its own connections show no word from an old node for 2 minutes. A controller can't tell a cut
   connection from a node that has left, and a 0.9.1 node waits up to 30 seconds before each attempt to connect again, so
   the 2 minutes leave room for two attempts that fail. AN old node whose end no controller has recorded SHALL count as
   heard until its last contact is 20 minutes old, because the controller that hears it may be unable to write to the
   store. The 180 seconds cover a stop timeout of up to 120 seconds, after which a platform kills a 0.9.x controller, and
   the 30 seconds that its nodes may take to connect to another. THE upgrade documentation SHALL give the 120 seconds as
   the longest stop timeout for the older controllers, and 30,000 as the highest `reconnect_max_delay_ms` of the old
   nodes, say what more can cost, and have the operator start the new nodes only when the last older controller has
   ended.
3. THE upgrade of a process running alone SHALL be finished when it holds the ownership claim, every shard's lease is
   marked, and every shard answers.
4. WHEN the upgrade is finished, THE release SHALL record that once, in a row guarded by compare-and-swap, and SHALL
   never withdraw it.
5. WHILE the upgrade isn't finished, THE 1.32 release SHALL write namespace documents in version 1.
6. WHILE the upgrade isn't finished, THE 1.32 release SHALL refuse a call that would:
   - deprecate a namespace, or set it to deleted with `UpdateNamespace`;
   - start a standalone activity with a start delay;
   - remove a search attribute;
   - move the ramp of a worker deployment from unversioned workers to a version that doesn't serve every task queue of
     the current one (`SetWorkerDeploymentRampingVersion`), because such a queue would keep its share for unversioned
     workers, which 0.9.1's form can't hold;
   - store payload metadata that isn't UTF-8 in a worker deployment version (`CreateWorkerDeploymentVersion`,
     `UpdateWorkerDeploymentVersionMetadata`, `UpdateWorkerDeploymentVersionComputeConfig`).
7. EACH of those refusals SHALL be UNAVAILABLE, and say that the upgrade isn't finished.
8. THE 1.32 release SHALL record the cause that a worker reports for a failed workflow task, and SHALL store 0.9.1's
   cause where 0.9.1 reads it from the run's state.
9. WHEN the upgrade is finished, THE nodes SHALL use the new forms within 5 seconds, as long as the store answers each
   read within 2, and without a restart.
10. THE 1.32 release SHALL store the failure of a standalone activity that closes in the field that 0.9.1 reads, during
    the upgrade and after it, so that an old node answers and calls back with the whole failure. AFTER an old node has
    written the activity back, 1.32 SHALL give the same outcome, and SHALL treat what 0.9.1 has dropped as it treats an
    activity that 0.9.1 ran.
11. WHILE the upgrade isn't finished, THE 1.32 release SHALL write worker deployments in 0.9.1's form, which an old node
    can write back without loss, and SHALL answer from that form: a deployment's conflict token changes with every
    write, as in 0.9.1, and a task queue's route comes from the deployment's own fields, by 1.32's rule for choosing
    among them. A compute controller SHALL keep its form: an old node drops only the result of the last check, which
    1.32 then repeats.
12. WHEN an old node opens a stream and the upgrade's tables exist, THE controller SHALL accept it only after it has
    recorded in the store that the stream is open, and SHALL answer UNAVAILABLE if it can't. IF that record counts as
    the earlier contact beside a "closed" of another controller, THEN the row SHALL stay closed as Requirement 5.2 says,
    and THE next record of the stream SHALL open it. IF it accepted a stream
    before the tables existed and has yet to record its first sighting, THEN THE controller SHALL end the stream with
    UNAVAILABLE after a minute of failed reads of the upgrade or a minute of failed writes for the node. Once the
    first sighting is recorded, THE controller SHALL end the stream with UNAVAILABLE after 5 minutes of failed writes.
    A stream's deadline SHALL NOT cut short the write that closes its row after the node leaves. The controller SHALL
    never end a stream without an error (Requirement 5.13). In all these cases the node keeps serving and tries again.

### Requirement 13: Visibility is rebuilt while serving

**User Story:** As an operator, I want visibility rebuilt in the background, so that a better index never holds back a
start.

#### Acceptance Criteria

1. THE start check `ensure_visibility_upgraded` SHALL be removed, and no start SHALL refuse a store because its
   visibility hasn't been rebuilt. The check of the older copy that Requirement 18.2 keeps is another one.
2. THE 1.32 projector SHALL write complete entries, ordered words included, from its first write.
3. WHILE the marker `visibility_text_unicode61_d2_v1` is incomplete, as it is on a store from 0.9.x, THE query compiler
   SHALL match Text as 0.9.1 does.
4. WHEN the upgrade is finished, THE visibility pass SHALL start in the background, on the node that holds shard 0. It
   SHALL NOT start when the last shard has moved: standalone activities have no shard, so an old node that has given up
   all its shards still publishes them without the ordered words, and a pass that has gone by never comes back to them.
5. FOR each published run, THE pass SHALL recover a missing Text value from the run's state at the published version, or
   from a matching pending entry, and write the run's ordered words. IF the run's state is already newer than what is
   published, THEN THE pass SHALL publish the newest entry, which is complete. IF the state is absent, THEN THE
   pass SHALL accept only a newer pending deletion. An ordinary entry at the published version cannot rule out
   a deletion. 0.9.1 writes the deletion at the next sequence number
   (`crates/tokeira-storage/src/dsql/run_repository/delete.rs:126-139 @ v0.9.1`).
6. THE pass SHALL read in the `Projection` connection class. It SHALL have at most eight runs in flight, and at most one
   for every four connections that its node's pool holds, but at least one. WHILE another operation waits for a
   connection, THE pass SHALL begin no run, except one after each second of such waiting, so that it ends on a node that
   is always busy. THE pass SHALL keep its position in its marker row by compare-and-swap, and resume from it after a
   restart.
7. IF a run's published version moves while the pass works on it, THEN THE pass SHALL accept the newer publication.
8. WHEN the pass has reached every run, THE pass SHALL mark its marker complete. A node SHALL look at the marker for a
   query that compares Text, once its last look is 2 seconds old, and SHALL answer that query by what it finds. So the
   first such query on each node, more than 2 seconds after the end, SHALL have the new matching.
9. THE stopped `tokeirad storage visibility-upgrade` apply SHALL be removed.

### Requirement 14: Unresolved runs are listed and fixed one at a time

**User Story:** As an operator, I want a damaged run to cost only its own Text matches, so that one bad record never
holds back the store.

#### Acceptance Criteria

1. IF the pass can't recover a run's Text value from verified evidence, THEN THE pass SHALL record the run and the
   reason, and carry on.
2. THE pass SHALL NOT invent, blank or guess a value.
3. WHILE a run is unresolved, THE run SHALL CONTINUE TO appear in lists and match every predicate that isn't on Text.
4. WHEN an unresolved run changes, THE projector's complete entry SHALL resolve it, and its record SHALL be removed.
5. THE `tokeirad storage visibility-upgrade` command SHALL offer `status`, listing the count and the unresolved runs,
   and a `repair` plan and apply for named runs only, each fenced by the run's published version.

### Requirement 15: A process running alone has a short gap, plainly stated

**User Story:** As an operator running Tokeira as one process, I want the gap of an upgrade to be known and as short as
0.9.x allows, so that I can plan for it.

#### Acceptance Criteria

1. THE upgrade documentation and THE release notes SHALL say that the whole service is silent while a process running
   alone or an embedded engine is replaced, give each part of the gap and its length, and say that 0.9.x can't be asked
   to hand over.
2. WHEN a process is started as a successor, THE process SHALL connect, prepare the schema and warm up while the old
   process serves, without taking the claim or a lease.
3. WHILE a successor waits, THE successor SHALL look every 250 milliseconds whether anybody holds either ownership
   claim, SHALL take its own claim as soon as nobody does, and SHALL say that it is waiting for the old process to stop.
   IT SHALL give up a look that has no answer after 5 seconds and look again, so with a slow store the next look comes
   later. IF a `tokeirad` that is a successor loses its claim or the store before it serves, THEN it SHALL end what it
   has built, release the claim and wait again, because the operator may have stopped the old process already. It SHALL
   NOT give up, unless a later release has written to the store, the store belongs to another cluster, its start has met
   an error that would come again, or what it has built doesn't end within 30 seconds, because the next build would share
   its connections. An embedded successor SHALL wait in the same way while its looks at the claims fail.
   IF it fails to take the claim twice in a row, loses the claim or can't finish its build, THEN it SHALL end what it has
   built, give back the claim if it can, and return the error, because its host decides which release to start.
4. WHEN a `tokeirad` that is a successor is prepared, THE successor SHALL listen and report ready, so that a platform
   that waits for the new process can stop the old one. UNTIL it has recorded the ledger rows, it SHALL answer
   UNAVAILABLE to every call of Tokeira's gRPC services, one that names no shard included, UNIMPLEMENTED to a call of any
   other gRPC service, and 503 to an HTTP request. The one exception is the question that a browser asks before a
   gRPC-web call. It SHALL be answered as usual, because the browser would hide the UNAVAILABLE from the page otherwise.
   After that THE successor SHALL answer UNAVAILABLE to a call for a shard that it hasn't recovered. IF another process
   has its gRPC or metrics address, THEN its start SHALL fail before it takes anything. THE upgrade documentation SHALL
   say that a load balancer then sends it calls that fail and are retried before the gap begins, and that two processes
   on one host need ports of their own, for gRPC and for the metrics.
5. WHEN a process running alone holds the claim, started as a successor or not, THE process SHALL record the ledger rows
   with the marks on both claims, take the leases, and answer for each shard as soon as that shard is recovered. IF a
   shard's take or recovery fails, THEN THE process SHALL try that shard again every 5 seconds and answer for the others.
   Once the ledger rows are recorded, the start of an embedded engine SHALL NOT fail because of a shard.
6. WHILE another process holds the claim, a process that wasn't started as a successor SHALL CONTINUE TO refuse after
   its acquire window, so that an accidental start doesn't upgrade a store in use.
7. WHEN a claim expired without a release, THE process that takes it SHALL CONTINUE TO wait 5 minutes before it admits
   work, and before it records the ledger.
8. THE upgrade documentation SHALL tell the operator to allow the old process at least 100 seconds to stop, and what a
   kill before that costs.
9. THE upgrade documentation SHALL say that starting 1.32 on a store that no process is using upgrades it, with no
   further question, and that a process running alone tries to take every shard, even on a fleet's store.
10. THE embedded engine SHALL offer the same steps as calls: `Engine::prepare_successor` and `take_over`.
11. WHEN a `tokeirad` running alone is told to stop while it starts, THE process SHALL end the start, release what it
    holds once no statement of its own can still commit, and exit. WHILE the 5 minutes of criterion 7 run, IT SHALL let
    the claim expire instead, because a release would tell the next process that nobody can be writing any more.

### Requirement 16: 1.32 hands over when it is asked

**User Story:** As an operator running Tokeira as one process, I want the upgrade after 1.32 to have a gap of seconds,
so that the long wait for open polls happens once.

#### Acceptance Criteria

1. WHEN a prepared successor's first successful look at the claims finds that a process of 1.32 or later, of an older
   release than its own, holds one, THE successor SHALL write a handover request on that claim's row, and SHALL write the
   request's time again every 5 seconds while it waits.
2. THE successor SHALL ask only the process that this look found, known by its claim and owner id. IF another process
   takes the claim before it, THEN THE successor SHALL wait and ask nobody. WHEN a successor goes back to waiting, for
   example because it has lost its own hold before it served, THE first successful look after that SHALL choose anew.
3. WHEN a process of 1.32 or later sees on a renewal a request that is at most 15 seconds old by the store's clock, or
   is asked to stop, THE process SHALL close its listener, end its open worker polls with an empty answer, wait at most 5
   seconds in all for other open calls and until its schedules, its batch operations and the leases of its shards that
   haven't expired are given up, stop admitting work, wait at most 30 seconds for the statements that the store is still
   working on, and release the claim, trying again while the claim lasts for up to 40 seconds. IT SHALL ignore an older
   request, and any request before it has tried to recover each of its shards once. An embedded engine SHALL tell its
   host about the request, and the host SHALL shut it down.
4. WHEN a process takes the claim, THE same write SHALL clear the request.
5. WHEN a process has released the claim because of a request, THE process SHALL keep running, report not ready, admit
   nothing and ask nobody, until it is stopped. IF 10 seconds have passed and nobody else has taken either claim since
   that release, THEN THE process SHALL take it back under the same owner id, open its listener again and serve. Once a
   successor has taken either claim, THE process SHALL stay idle whatever becomes of the successor, and THE upgrade
   documentation SHALL say so. A process that was asked to stop SHALL exit. IF the claim couldn't be released, THEN THE
   process SHALL end with an error and leave the claim to expire. An embedded engine SHALL NOT take the claim back.
   Its host starts an engine again.
6. AT most one process running alone, including an embedded engine, SHALL admit work at any time. WHILE either claim
   or the wait after its expiry blocks placement, THE fleet SHALL keep serving the shards it holds and reserve and
   offer no more. WHILE a fleet node holds a shard's lease, THE process running alone SHALL leave that shard to it.

### Requirement 17: Schedules and batch operations of 0.9.x end with their process

**User Story:** As an operator, I want to be told before I begin that 0.9.x's schedules and running batch operations
won't survive, so that I can save them and create them again.

#### Acceptance Criteria

1. BEFORE its first step, THE upgrade documentation SHALL say that schedules and running batch operations held in the
   memory of a 0.9.x process end with that process, as they do at any restart of it, and that no backup holds them.
2. THE documentation SHALL have the operator save the definition of every schedule in every namespace before the
   upgrade, with calls made to each 0.9.x node directly, because a node knows only its own.
3. THE documentation SHALL have the operator create the schedules again after the last 0.9.x process has stopped, and
   SHALL say why not earlier: a 0.9.x node goes on starting workflows from its own copy. IT SHALL also have the operator
   start no batch operation before that, because a 0.9.x node doesn't know those of 1.32 and accepts one with the same
   job ID, and then both run.
4. THE documentation SHALL say that a 0.9.x node can't start a scheduled workflow on a moved shard and that this start
   is lost, that times missed before a schedule is created again aren't caught up by themselves, and how to start them
   with a backfill.
5. THE documentation SHALL say that a batch operation that is cut short leaves the runs it has reached changed, and that
   a repeated one can act on those runs again.
6. THE 1.32 release SHALL NOT read schedules or batch operations from a 0.9.x process.
7. THE 1.32 release SHALL keep its own schedules and batch operations in tables that 0.9.x doesn't read, so that none of
   them stops a start of 0.9.x. THE documentation SHALL say that 0.9.x doesn't see a schedule created on 1.32, should
   1.32 be withdrawn before the point of no return.

### Requirement 18: The conversions from before 0.7.0 are retired

**User Story:** As a Tokeira developer, I want the conversions that every 0.9.x store has completed removed, so that no
start carries one.

#### Acceptance Criteria

1. THE 1.32 release SHALL NOT contain the execution-home placement conversion, the CHASM current-pointer backfill or its
   fallback read, the outbound recovery cutover, or the visibility attribute copy.
2. WHEN a 1.32 process starts, THE process SHALL check, in a fixed number of single-row reads, that the store is empty
   or that the placement, outbound recovery, CHASM backfill and visibility copy markers are all complete.
3. IF that check fails, THEN THE process SHALL refuse to start, say that the store must be upgraded through 0.9.1 first,
   and write nothing. A snapshot of the in-memory store that holds an unfinished conversion SHALL be refused in the same
   way. A start with another shard count than the store's SHALL CONTINUE TO be refused. For a store and a release with a
   higher data version, Requirement 19.6 holds.
4. THE `tokeirad storage outbound-recovery` command and `docs/operations/outbound-recovery-cutover.md` SHALL be removed.

### Requirement 19: Later upgrades follow the same path

**User Story:** As a Tokeira developer, I want the upgrade after 1.32 to work the same way, so that every release rests
on one mechanism.

#### Acceptance Criteria

1. A release that stores anything its predecessor can't read, or adds a migration, SHALL raise the data version by one,
   and SHALL list each new form in its spec.
2. A release that does neither SHALL keep the data version, so that a fleet can move to it and back freely.
3. WHEN a release raises the data version, Requirements 2 to 12 SHALL hold for it, with the release before it in the
   place of 0.9.x. What they say about 0.9.1's own forms and code SHALL be read as that release's.
4. IF the upgrade to the data version before its own isn't finished on a served store, THEN a process SHALL refuse to
   start, name that upgrade and the release that has to serve the store until it is finished, and write nothing. So a
   release with data version 2 refuses a store that 0.9.x has served last, and names 0.10.0, which is 1.32.
5. THE test suite SHALL read what the release writes with the previous release's own decoders, and SHALL fail when a new
   form isn't in the list.
6. IF a process with data version 2 finds a served store with a schema older than V136, or with an incomplete marker
   from Requirement 18.2, THEN THE process SHALL refuse to start and write nothing. It SHALL say that 0.9.1 has to serve
   the store first, then 0.10.0 until that upgrade is finished, and only then the process's own release.
7. THE upgrade documentation SHALL say that releases which raise the data version are taken one at a time: 0.10.0 serves
   a store of 0.9.x until that upgrade is finished, and only then does the next one start. A store older than V136 goes
   to 0.9.1 before that.

### Requirement 20: The release needs evidence from DSQL

**User Story:** As a Tokeira developer, I want a recorded result for each fact about DSQL before release,
so that I can check the design against a live store.

#### Acceptance Criteria

1. THE implementation SHALL show, on a throwaway cluster deleted afterwards, that no statement of 0.9.1's lease code
   changes a marked lease under an owner name other than its own, in any order with a 1.32 take, renewal and release,
   and that no statement of its claim code takes a marked claim, in any order with the transaction that marks it.
2. THE implementation SHALL show there that a write fenced by the epoch from before a take fails after it.
3. THE implementation SHALL show there that `v0.9.1` binaries start and serve while 1.32's migrations are being prepared
   and afterwards, how many of their transactions are retried, whether a node gives up a shard, and how many connections
   the cluster holds.
4. BEFORE release, THE design SHALL record a result for each fact in its evidence table, including every live check.

### Requirement 21: The upgrade is proven from a real 0.9.1

**User Story:** As the owner of the release, I want the whole upgrade run from real 0.9.1 processes before 1.32 ships,
so that its first run isn't on an operator's data.

#### Acceptance Criteria

1. BEFORE 1.32 is released, THE implementation SHALL upgrade, on throwaway clusters deleted afterwards, a fleet of three
   `v0.9.1` nodes under load, and a `v0.9.1` process running alone, each on a store that `v0.9.1` filled.
2. THE fleet's store SHALL hold at least 100,000 runs, open and closed, in several namespaces, with timers, activities,
   children across shards, updates, continue-as-new chains and Text values, including a run whose visibility needs
   repair.
3. THE proof SHALL record how long each shard didn't answer, how long the move took, how long each background pass took,
   and each part of the gap of the process running alone. THE upgrade documentation SHALL give those times with the size
   of the store.
4. AFTER the upgrade, runs that 0.9.1 started SHALL complete under 1.32, their histories SHALL read back with the same
   events, and no work between shards SHALL be missing or doubled. An event MAY differ only where v1.32.0 writes the same
   content in another way or fills in what 0.9.1 left empty, and THE upgrade documentation SHALL list those places.
5. THE proof SHALL make each mistake that the Target State lists, and check its effect: new nodes before the
   controllers, one node at a time, new nodes while a process running alone serves, an old node stopped early, a
   `v0.9.1` node restarted during the move, an old node that only a `v0.9.1` controller hears, and a process running
   alone that is killed. IT SHALL also run two controllers with the old nodes on one and the new nodes on the other, and
   a second `v0.9.1` process that waits for the claim when the successor takes it.
6. THE proof SHALL withdraw 1.32 before the point of no return and show that 0.9.1 carries on, and SHALL restore a
   backup after it and show that 0.9.1 serves it.

### Requirement 22: Nothing else changes

**User Story:** As a Tokeira developer, I want this work confined to how upgrades run, so that nothing a client sees
changes once an upgrade is finished.

#### Acceptance Criteria

1. WHEN the upgrade is finished and the visibility pass has completed, THE public API SHALL behave as Temporal v1.32.0
   does for the same execution lineage, except where the design's table "Departures From Temporal v1.32.0" says
   otherwise. Three of its rows show in an answer: the Nexus operations of Requirement 23, a damaged run, which is kept
   and passed over, and the check of a compute configuration while the store fails. What 0.9.x didn't record stays
   absent, such as the reason of a Nexus operation that was cancelled there.
2. THE kernel SHALL stay free of I/O and configuration, and SHALL have no rule that asks whether an upgrade is under way.
   Beside comments, only this SHALL change in it, each time as v1.32.0 has it or without any effect that can be seen:
   - For a run that is stored without the first run of its chain, as 0.9.1 stored a child, its original run counts as the
     first, also in the check of a cancel or a terminate that names the first run.
   - The event that schedules a Nexus operation has the ID of the endpoint, where 0.9.1 wrote the name a second time
     (`components/nexusoperations/workflow/commands.go:107,224 @ v1.32.0`).
   - Two fairness weights that aren't numbers count as equal, so that a task with one is found, and an update to the
     same weight records no event (`service/history/api/updateworkflowoptions/api.go:158 @ v1.32.0`).
   - A transition keeps one event in place, and not eight, which takes less room on the stack. Nothing that is stored or
     answered changes.
   - A function reads the run that a start event continues (`HistoryEventKind::continued_run`). The runtime uses it to
     know a child of a chain whose first runs are gone. No rule of the kernel does.
3. THE marks, the node sightings, the prepared migrations, the finished record and the handover SHALL be durable rows,
   and SHALL NOT be system workflows or dynamic configuration.
4. EVERY time and count that these requirements state as a number SHALL be a constant in the code, without a setting. What
   they name by a setting that exists already, such as the normal placement interval, the acquire window or the length of
   a lease, SHALL CONTINUE TO follow that setting.

### Requirement 23: Nexus operations wait for an endpoint that 0.9.x kept in memory

**User Story:** As a workflow developer, I want the Nexus operations of my running workflows to survive the upgrade, so
that they don't fail because nobody could bring their endpoints over in time.

0.9.x keeps the Nexus endpoints in the memory of a process. A new node drives the operations of a shard within seconds of
taking it, and at v1.32.0 a missing endpoint fails an operation for good. No order of steps gives an operator the time to
create the endpoints in between, and a process running alone has no such moment at all.

This is for DSQL stores. A process that keeps its store in memory and restores a snapshot of 0.9.1 doesn't hold such
operations back. With 0.9.1 it lost its endpoints at each restart as well, and they failed then too.

#### Acceptance Criteria

1. IF the start or the cancellation of a Nexus operation finds no endpoint, and the upgrade isn't finished or the
   operation was scheduled before it was, THEN THE release SHALL hold it back until the endpoint exists. Meanwhile it
   SHALL write nothing for it and count no attempt. The one exception is an operation whose last attempt failed for
   another reason: when its pause ends, one write SHALL make it due, and then it waits like the others. The operation's
   own timeouts SHALL CONTINUE TO end it.
2. WHILE operations wait for an endpoint, EACH node SHALL look for it once in 30 seconds, however many of them wait. WHEN
   an operator has created it, they SHALL go on within about 30 seconds, as fast as the node makes its other Nexus calls.
   A look that the store doesn't answer SHALL count as one that found nothing.
3. WHILE an operation or its cancellation waits like that, DescribeWorkflowExecution SHALL show it as blocked, with the
   reason "endpoint not registered". One whose last attempt failed for another reason SHALL show its next attempt until
   that is due.
4. IF the operation was scheduled after the upgrade was finished, or 1.32 has created the store, THEN THE missing
   endpoint SHALL end the start or the cancellation for good, as at v1.32.0
   (`components/nexusoperations/executors.go:174-191, 694-712 @ v1.32.0`).
5. IF the store doesn't say whether and when the upgrade was finished, THEN THE release SHALL neither end an operation
   nor count an attempt.
6. THE upgrade documentation SHALL have the operator list the endpoints of every 0.9.x process while it still runs, and
   create them through any node of 1.32. IT SHALL say that the operations wait and how that shows, that those without a
   timeout wait for ever if nobody creates the endpoint, and that creating it later still helps.
