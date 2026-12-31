# Turmoil Engine Simulator

Runs Tokeira's real engine code on [turmoil](https://docs.rs/turmoil/0.7.2/turmoil/)'s
simulated hosts and network, in simulated time, from a seed.

The other simulators here, [`broker`](../broker/) and [`placement`](../placement/), and the
TLA+ models in [`spec/tla/`](../../../spec/tla/) check models of Tokeira's design. This crate
checks the code itself, against the same properties. It sits outside the workspace with its
own `Cargo.lock`, so the turmoil dependency never touches the workspace lockfile.

## How a scenario is built

A scenario has four parts, each in its own module:

- **Topology** ([`src/topology.rs`](src/topology.rs)): who runs. `single_node` is one engine
  node, `node`, that owns its single bundle. A `Cluster` is a placement controller and two
  or three engine nodes, `node-a`, `node-b` and `node-c`. `cluster` is the one with two
  nodes and four bundles that most scenarios use. Every node is a full listener-backed
  node: its gRPC listener, its calls to the other nodes and its calls to the controller all
  cross turmoil's network, and it reads the time from the simulation. The store is created
  outside the hosts and stands in for the DSQL database, so it outlives a crashed node or
  controller, and a host that restarts finds it as it was. It grants leases for a duration,
  as DSQL does: for 10 seconds in `cluster`, to keep the runs short. Each node has its own
  handle on the store, and so has the controller. Each node's incarnation id is drawn from
  the seed. `upgrade` is a larger fleet: three nodes of one release, `old-1` to `old-3`,
  three of the next, `new-1` to `new-3`, and two controllers, on a store of sixteen shards
  that the earlier release left ([below](#upgrade-shards-move-one-way-whatever-goes-wrong)).
  It brings its own worker and its own checks.
- **Workload** ([`src/workload.rs`](src/workload.rs)): what the `worker` host does, through
  the public gRPC API. Each workload is a scripted worker for one kind of workflow: one
  activity, a timer, an activity whose completion arrives late, a parent and a child, or
  several of them with long breaks between them. Like
  a client behind a load balancer, the worker offers each call to one node and, if that
  node refuses, to the other. On a cluster it begins once the store says that every bundle
  has the owner that the controller's routes name. The routes alone don't say that: they
  name a bundle's next owner before it has taken the bundle.
- **Faults** ([`src/faults.rs`](src/faults.rs)): what goes wrong, and when. A fault can hit:
  - the traffic between two hosts: a partition, or a hold until it is released;
  - a whole host: it crashes, and its peers learn of it at once; it is lost, and nobody
    learns of it; it is cut off with its connections open, and works on; it starts again,
    also with an address that leads to another controller; it is told to end; or an operator
    drains it;
  - calls that a host makes to the store: one call fails, all calls of one kind fail for a
    while, or a node's lease renewals stall;
  - the hints that wake the loops of a node that rest: each is lost or comes late
    ([`src/wakes.rs`](src/wakes.rs)). This one isn't part of a schedule.

  A fault is applied at a simulated time, or after a given line has been recorded. The
  second kind keeps landing at the right moment when the code's timing changes. A failed
  store call is planned at that moment and hits when a host makes the call. A run in which
  one that was planned with `Action::FailCall` never hits fails. A schedule is written out
  in the scenario, or drawn from the seed by `faults::random`.
- **Oracle** ([`src/oracle.rs`](src/oracle.rs)): what must hold. Some checks run on every
  tick, reading the shared store from an observer host that no fault cuts off. In an upgrade
  others run on every message between a controller and a node. Others run after the run, over
  the histories the worker recorded and over what the **probe**
  ([`src/probe.rs`](src/probe.rs)) saw: clients that offer a start for each bundle to each
  node, again and again, and record when it was accepted.

A scenario puts the four together. This one holds the worker's completion of an activity
on the network until the activity has timed out:

```rust
let mut run = topology::single_node(seed());
run.worker(workload::late_completion);
let trace = run
    .drive([
        Fault::when_seen(FIRST_ATTEMPT_RECEIVED, Action::Hold(WORKER, NODE)),
        Fault::after_seen(
            FIRST_ATTEMPT_RECEIVED,
            ACTIVITY_TIMEOUT + Duration::from_secs(10),
            Action::Release(WORKER, NODE),
        ),
    ])
    .expect("the simulation runs to the end");
oracle::exactly_once(trace.history("workflow"), EventType::ActivityTaskStarted)
    .unwrap_or_else(|error| panic!("{error}:\n{trace}"));
```

The scenarios share one test binary, [`tests/scenarios/`](tests/scenarios/), with one module
per area of the engine. One binary means the engine is linked once. Nextest still runs each
test in its own process. Each module's first lines name the property it checks and the
TLA+ model the property comes from.

## The scenarios

### `harness`: the simulation itself

- **A one-activity workflow completes on one node.**
- **A timer fires in simulated time.** A 60-second timer fires no sooner than 60 seconds
  after it started. The node stamps the firing no later than the moment the worker
  receives the task it caused, which shows the node's clock is the simulation's.
- **The same seed replays the same trace.** Two timer runs of one seed give the same
  trace, event times included.
- **The same seed replays the same cluster trace.** Two cluster runs of one seed give the
  same trace, and each host makes the same number of store calls. The controller places
  bundles by node id, so this holds because ids come from the seed.
- **The same seed replays the same lease handovers.** Every bundle changes its owner at the
  same simulated millisecond in both runs. Turmoil draws each message's latency in the
  order messages are sent, so this holds because the controller sends its placement
  directives in the order of the node ids, and because tokio's own random choices come from
  the seed ([Running it](#running-it)).

### `routing`: task routing and queue homes across two nodes

Property: every scheduled task is started or times out (`EventuallyResolved`,
[`40_dispatch_handoff`](../../../spec/tla/40_dispatch_handoff.tla)).

- **A workflow completes when its tasks start across nodes.** The workflow's home and its
  task queue's home are on different nodes. Its start, its tasks and its replies cross
  between them.
- **An activity poll is served on the node the edge sends it to.** The runtime serves an
  activity poll only at its queue's home, which it computes from the namespace id. The
  worker picks a queue whose home is on another node than the bundle a key of the namespace
  name picks. So the activity completes only if the edge routes the poll to the home, and
  not by that key.

### `leases`: who owns each bundle, and at which epoch

Property: at most one node owns a bundle at an epoch, and a bundle's epoch never goes back
(`OneOwnerPerEpoch`, [`30_bundle_lease`](../../../spec/tla/30_bundle_lease.tla)).

- **Bundles keep one owner per epoch while the cluster forms.** An observer reads every
  lease from the shared store every simulated millisecond while each bundle passes from
  the previous generation, through no owner, to `node-a` or `node-b`. A one-activity
  workflow runs across the nodes meanwhile.

The other scenarios choose a workflow homed on `node-a` and apply one fault: to `node-a`,
or to the controller. Then they wait out a lease and start the workflow. The observer
records each lease that lapses.

- **Bundles keep their owners through a controller restart.** The controller crashes and
  comes straight back. The nodes renew their leases with the store, not with the
  controller, so every bundle keeps its owner and its epoch. `node-a` serves the start, and
  the workflow completes.
- **A node that cannot renew admits nothing once its leases lapse.** `node-a`'s renewals
  stall, so its leases lapse, and it must not accept the start.
- **A lapsed home is taken over and its workflow completes.** The same fault. The controller
  sees that the leases go unrenewed and offers the bundles to `node-b`, which takes them at
  the next epoch, accepts the start and runs the workflow.
- **A crashed node's home is taken over and its workflow completes.** The same, with
  `node-a` crashed instead of cut off.
- **A restarted node's home is served again.** `node-a` crashes and comes straight back with
  a new incarnation id. Its leases still name the old id, so nobody can renew them. Once
  they have lapsed, either node may take the bundles, and the workflow completes.

### `dispatch`: attempts, timeouts, retries and completions

Properties: each activity attempt starts at most once, and only the live attempt can complete
the activity (`AtMostOneStartPerIncarnation`,
[`40_dispatch_handoff`](../../../spec/tla/40_dispatch_handoff.tla)). An attempt that no worker
has times out, also when the node doesn't know that it has started.

- **A completion held past its timeout is refused, and the retry completes.** The
  activity has a 10-second start-to-close timeout. The worker's completion of the first
  attempt is held on the network for 20 seconds. The node refuses it as not found once it
  arrives, and the second attempt completes the activity. The history has one scheduled,
  one started and one completed event. The started event, which records the attempt that
  completed, is at least 10 seconds after the scheduled one.
- **A workflow task whose start has no answer is given out again.** The store applies the
  start of the task, and the answer to the node is lost. The worker has an error instead of
  the task and only goes on asking. The attempt times out 10 to 11 seconds after its start,
  and the worker gets the second one, which completes the workflow.

### `outbound`: work one run starts on another run's home

Property: each child starts once, and its result reaches its parent once, however the link
between the two homes fails and recovers meanwhile.

The parent's home is on one node and the child's on the other. Every scenario checks the
same outcome. The parent's history has one initiated, one started and one completed child
event, and the child's history has one start. In the three that break the link, it goes
down between `node-a` and `node-b` just before a node commits one step and stays down for
10 seconds. Nothing is retried by hand: the engine recovers on its own.

- **A child homed on the other node starts once and reports back once.** No faults.
- **A child started across a held link starts once and reports back once.** The link is
  held from just before the parent's home commits the child's start. Messages wait rather
  than being lost. The child starts soon after the link is released.
- **A child started across a partitioned link starts once and reports back once.** As
  above, but the link is partitioned. Messages sent meanwhile are lost, and a connection
  open across the link stops making progress. The child starts a few seconds after the
  repair.
- **A child's result sent across a partitioned link reaches the parent once.** The link is
  partitioned from just before the child's home commits the child's completion, so the
  delivery of the result to the parent hits the partition. The child completes meanwhile.
  The parent records the result a few seconds after the repair.

### `resting`: loops that look seldom while there is nothing to do

Property: a loop that rests finds no piece of work later than one that never rests; a new
owner of a bundle looks at everything before a loop rests; and a wake-up that is lost costs
time only, because the loop's next look finds the work. The model of the outbound driver's
order is [`42_outbound_discovery`](../../../spec/tla/42_outbound_discovery.tla).

Three loops rest in every node: the timer scanner, the outbound driver and the sticky sweep.
While they find nothing they look after 1, 3, 7, 15 and 31 seconds, and once a minute from
then on. The seed draws seven errands ([`src/workload/errands.rs`](src/workload/errands.rs)):
a timer, a child and its result, or a task in a sticky queue, with breaks of up to about a
minute before them. The last three are one of each kind after a long break, whatever the
seed. The answer to the commit that makes the work is lost for these three, for every sticky
task and for about half of the others, so that only the loop can find it.

Each piece of work is judged twice. First, its loop has to look by a certain time and meet
it then. The store in memory records every page that these loops read, with the workflows
that were on it ([`src/looks.rs`](src/looks.rs)). Second, the work has to be done as soon as
the messages that are still to come allow it, by the times in the histories. So a row that is
found in time and then left alone shows as well. Each kind of work has its own bounds:

| Work | Could be found | Has to be found | Then, from one node to the other |
|---|---|---|---|
| Timer | When it is due | At once | Nothing, history has the time of the look |
| Start of a child, its first task, its result | When it is in the store | Within a turn, 100 to 300 ms | Up to 300 ms |
| Sticky task | When it is a second old | Within a second | Up to 600 ms, and 200 ms for the next poll |

What stays on its node may take no time after the look. Only a sticky task may. In one run of a
seed such a task was taken 24 ms after its look, and we infer that it was offered just as the
worker's poll had ended and the next one was on its way. No run has shown that. The bounds are
the same whether loops rest or not. A sweep that rests mostly looks just when the task is a
second old. But two looks are a second apart, and one that comes shortly before finds the task
too young. A turn takes as many rounds as the node needs for all streams of the bundles that
it has at that time. The driver gets two of them if the record shows that a scan of the stream
was under way, because the first turn may then only end that scan.

- **Nothing is later than with loops that never rest.** The same errands are carried out
  twice, once by loops that never rest and once by loops that do. In each of the two runs
  every piece of work has to keep to its bounds. On one node, and on two.
- **A late answer makes nothing later.** A timer, a child's result and a sticky task, each
  after a long break, judged in the same way. The work is in the store up to 300
  milliseconds after its commit was sent, and the answer comes two to three and a half
  seconds after that, or the connection breaks then. On one node, a loop that hears of its
  work only with the answer is always too late. The timer runs for half a second. The sticky
  queue keeps its task for three seconds, the shortest that a loop that never rests can
  always meet. On one node, and on two.
- **A new owner looks at everything before it rests.** In every errand a node crashes, is told
  to end or is drained within twenty seconds after the errand has asked for its work, and it
  starts again before the next errand. In the last three every node ends within a tenth of a
  second after the commit that makes the work. All wake-ups are lost, so nothing but the first
  look of the next owner can find the work in time. That look has to come within half a
  second after the bundle was taken, or after the only node started again, and it has to
  meet the work. The look after it is a second later. After the look there are 1.5 seconds
  more for calls to a node that has just ended. While the bundle that a child goes to has no
  owner, the calls fail, and each waits twice as long as the last. So the start may then take as
  long again as that lasted, and two seconds more. If the bundle has kept its owner, the owner's
  next planned look has to meet the work. On two nodes, and on one.
- **A lost wake-up costs time only.** Of the wake-ups of these loops one in three is lost, and
  one in three comes up to half a minute late. All work is done, and each piece of it is met
  by the next look that its loop had planned, if not sooner. The scenario works out when that
  is from the two looks before the work came, because each rest is twice as long as the last,
  up to a minute. So one look that is left out fails the run. On one node, and on two.
- **There is no wake-up that the gate doesn't see.** Every wake-up is lost, and the errands
  come just after a look. If a loop finds its work before its next planned look, something else
  has woken it. The gate must also have been asked for each kind of wake-up that the errands
  need. On one node, and on two. There, the announcement of a child to its own node isn't
  asked for, because the child can be on the other node.
- **Loops that never rest need no wake-up.** The switch that the first scenario uses holds
  them at their pace even with every wake-up lost.

`RUST_LOG=turmoil_sim::waits=debug` prints how long each piece of work waited.

These scenarios can't see everything:

- **The loops that never rest are those of this build**, with a switch. An earlier release
  also began a round of the outbound driver after each commit that handed out a task. That
  isn't in the comparison.
- **A look that is a little late.** The bounds leave the time of a turn, or half a second for
  a new owner. When each look has to come is checked to the millisecond by the tests of the
  loops in `crates/tokeira-runtime/src`: `scanner/rest_tests.rs`,
  `outbound/driver_rest_tests.rs` and `workflow_delivery/sweep_rest_tests.rs`.
- **How early the start of a child is found while its commit isn't answered.** The driver
  first commits the child's run id to the parent, and that waits for the answer to the commit
  before it. So the child starts with the answer, whether loops rest or not.
  `outbound/driver_rest_tests.rs` checks when the driver finds such a row.
- **A delay that is within the bound**, such as a sticky task that a home at rest offers half a
  second late. The tests of the loops see that too.
- **A sticky queue that keeps its task for two seconds.** A loop that never rests can miss
  that by itself, so there is nothing to compare with. `workflow_delivery/sweep_rest_tests.rs`
  has such a queue.
- **Each wake-up by itself, and those for Nexus calls.** A child is announced in two ways, and
  either is enough. No errand calls a Nexus endpoint. `outbound/gate_tests.rs` there lets one
  wake-up through at a time, and has such a call.
- **Many rows at once.** A few errands never fill the places for attempts, nor the 16 visits
  of a round. The tests of the driver do that.
- **On two nodes, a delay that is shorter than the messages may take.**

### `store_faults`: one failed store call never leaves a bundle without an owner

Property: after any one failed call of those that take, keep, give back or read leases,
begin a recovery, or tell the controllers of a node, every bundle is served again within a
bound, no bundle has two owners at one epoch (`OneOwnerPerEpoch`,
[`30_bundle_lease`](../../../spec/tla/30_bundle_lease.tla)), and every bundle that the call
wasn't about is served without a gap. The probe judges "served" from outside. Whoever made
a call that never answers must also give it up within the bound, even where another host
does its work meanwhile. These scenarios use the product's own times: leases of 30 seconds,
and a controller that places bundles every 5 seconds, at once when a node has room for
bundles that nobody owns, and four times a second while an upgrade moves bundles. That makes
for long runs, so they take steps of 5 simulated milliseconds instead of 1.

Each row of a table in [`store_faults.rs`](tests/scenarios/store_faults.rs) is one test,
which names the call and what happens to it. A call can:

| Fault | The store | The caller |
|---|---|---|
| conflict | changes nothing | gets the store's conflict error |
| hang | changes nothing, or takes the change | never gets an answer |
| lost answer | takes the change | gets an error |
| drop | changes nothing, or takes the change | has gone: it crashed, or was told to end |

The calls, and the moments at which each one fails. "At the start" means that both nodes
start together, on an empty store or on one that 0.9.1 left. "Serving" means that every
bundle has an owner:

| Call | Who makes it | Fails at the start | Fails while serving |
|---|---|---|---|
| `prepare_to_take` | a node's first take on a store that an older release left | yes | as another node ends |
| `try_acquire_bundle` | a take | yes | as another node ends |
| `list_recovery_candidates_for_shard` | a take that got the lease, before the bundle is served | yes | as another node ends |
| `renew_bundle` | an owner, every second | yes | yes |
| `relinquish_bundle` | a node that ends | no: it owns nothing yet | yes |
| `upgrade_rows` | a node, every five seconds until the upgrade is finished | each node's first | yes |
| `upgrade_rows` | the controller, in each pass and when a node registers | each of the first six | yes |
| `record_sighting` | the controller, when a node registers or something about it changes, every ten seconds, and before each offer until the upgrade is finished | each of the first four | yes |
| `clear_take_failures` | the controller, when a node serves a bundle that it took | yes, also after a take of the bundle has failed | as another node ends |
| `forget_old_sightings` | the controller, every ten seconds for each node | yes | yes |
| `current_generation` | the controller, every five seconds | yes | yes |
| `advance_generation` | the controller, right after it | yes | yes |

The controller's calls also fail at two moments around a handover by a previous generation:
before the bundles come free, and as they do. The nodes have registered by then, so only the
controller's next pass can offer them those bundles. And until an upgrade is finished, the
controller offers nothing before the store has what it is about to offer.

`list_bundle_leases` has no row, because nobody here makes it. The controller lists the
leases only when an edge asks who owns one bundle, before it forwards a call. The routes that
it sends to every edge come from what `upgrade_rows` read.

`every_call_that_a_host_makes_has_rows` makes every call that has rows once, and fails if a
host makes one that has no row for a way in which it can fail.

There are two bounds. Each is a sum of waits that the design has, taken from the constants
that set them, so a case that takes longer has found a wait that nobody planned:

- **37 seconds when the call leaves nothing behind**: 5 until the controller's next pass, 1
  until a node connects again, 1 for the take itself, and 30 until every edge has the new
  route. An edge whose stream of the routes ends again and again asks for them that seldom.
- **72 seconds when it leaves a lease that nobody serves**: the node doesn't know that it
  has the lease, can't recover the bundle, or is gone. Added are the 30 seconds until the
  lease lapses, and a second pass, because the controller has to see the lease unchanged for
  that long.

Three waits of the controller aren't in the sums, each of 5 seconds: until it gives up a store
call; until it offers a bundle again to a node that just failed to take it, when no other node
is left; and until it offers a bundle to another node when the first one doesn't answer. The
cases keep to the bounds all the same, because a new route reaches the edges sooner than the
30 seconds that the sums allow for it.

A renewal that fails must cost nothing at all: the owner keeps the bundle at its epoch.

Five more scenarios fail takes in ways that the table doesn't, or measure them more closely:

- **A failed take is tried again in time.** Three scenarios: `node-b` ends, and `node-a`, the
  only node left, fails to take one of its bundles, because the take conflicts, hangs, or gets
  the lease and can't recover the bundle. The controller leaves the bundle alone for 5
  seconds. One second after that it must be served.
- **Takes that fail one after another do not silence a node.** Three nodes start together
  on 32 bundles, and the first take of five of them fails. Every bundle is served within
  the shorter bound, and each node opens one membership stream and keeps it.
- **A refused take ends nothing.** Two nodes are offered one bundle, and one asks too late. It
  keeps its stream, and the bundle that it did get is served throughout. A controller offers
  a bundle to nobody else while a node owes it an answer, so here it is started again
  meanwhile, and hears that node last.

### `upgrade`: shards move one way, whatever goes wrong

Property: every shard moves once from the nodes of one release to those of the next and
never back, no node is given more at once than it has places for, and no workflow loses
anything by it.

There are three upgrades, and most scenarios run in each:

- **`from_0_9_1`**: from 0.9.1, which has no data version, to 0.10.0, the first release with
  one. The old nodes are 0.9.1's clients and lease statements ([Limits](#limits)). They have
  every shard from the first moment, and each run's state is in the bytes that 0.9.1 writes.
- **`from_0_10_0`**: from 0.10.0 to this release.
- **`to_the_next_release`**: from this release to the one after it. The old nodes are whole
  nodes of this release, because their code can't be changed any more when that upgrade
  comes.

In the last two, all nodes and controllers run the code here, and the new ones say that their
data version is one higher. The old nodes are offered the shards when all three have
registered, and the new ones join 15 seconds after the start, when every shard is served.

There are two controllers of the later release. Each node's controller address leads to one
of them after the other, as through a load balancer. In some runs of the last two upgrades the
first controller is still of the older release until it is replaced. Everything has the
product's own times, and the recovery of a shard takes up to 3 seconds, so that nodes have
several under way. The store holds the workflows that an earlier simulation left:

- on every shard one workflow whose first task nobody has taken, and one that waits for a
  timer, which fires while the shards move;
- on six shards a parent whose child is at home on another shard. Three have yet to start it,
  and three wait for it.

The worker answers their tasks throughout. After the last fault everything runs that the
fleet needs: a controller, a new node that can recover shards, and a store that answers. From
then on every shard has to be on a new node within ten minutes. Then the old nodes are
stopped, each shard has to accept one more workflow, every workflow has to complete, and the
end of the upgrade has to be recorded. The histories have to show each start, timer, child
start, child result and completion once.

These rules hold on every tick and every message meanwhile:

| Rule | Judged by |
|---|---|
| A shard's data version and its epoch never fall. | the store |
| No old node owns a shard that a new one has marked, and no write of one to it is accepted. | the store, and a write in the name of each old node to each of its shards four times a second |
| No new node has more than ten shards that it was offered or takes. | the messages |
| Nobody is asked for a shard while one has been free for more than 2 seconds or is failing, nor when no node has a place for it. | the messages, against what that controller had read |
| No node is offered a shard within 30 seconds of failing it while another one has a place and hasn't failed it. | the messages, against what that controller had read |
| No old node is offered a shard once one is marked, and no new one before the move has begun. | the messages |
| A node that says that it is safe to stop it owns no shard. | the messages and the store |
| The stream of a node of 0.10.0 or later ends only when something was done to the node or to the controller. | the streams |
| Such a node says what has become of an offer that an older controller made it, and such a controller asks nobody for a shard. | the messages |
| The end of the upgrade isn't recorded while an old node runs. | the store |

The scenarios of all three upgrades:

- **Old nodes on one controller and new ones on the other.** No fault. Each controller knows
  the other side from the store alone.
- **The new nodes' controller goes silent in the middle.** Its connections stay open. The new
  nodes find out, connect to the other one, and every shard moves without the silent one.
- **Every take fails on one node.** The other two take every shard.
- **One shard fails on every node, before its mark or after it.** Two scenarios. The shard is
  offered again and again, no other one is asked for, and the move goes on by itself when a
  take succeeds.
- **A new node drains in a take.** The take hangs. The node gives the shard back and is
  stopped, and the others take what it had.
- **The last new node is lost and comes back.** All three are lost right after the first
  shard has moved. What has moved waits for the one that comes back, and no old node gets it.
- **Old nodes take back what no new one could.** No take of a new node is committed, and all
  three are removed before there is a mark. The old nodes get back what they gave up. When the
  new nodes return, the upgrade goes on.
- **One new node takes over every shard.** All three are lost and every old node stops. One of
  the new ones comes back once the leases have run out, so it is offered ten of the sixteen
  shards at once, and the next ones as it recovers those.
- **Random faults never strand a shard.** The seed draws five to twelve faults between the
  start of the run and two minutes after the first shard has moved, over every controller and
  node. Besides what happens to one host or one call, all recoveries can be slow for a while.
- **The same seed replays the same upgrade.** Four runs with the same random faults, each in a
  process of its own, give the same trace ([Limits](#limits)).

Four more run in the last two. They ask what a node or a controller with this release's code
does as the old one:

- **An old node starts again until the migrations are recorded.** One that crashes before that
  comes back and joins the fleet again. One that crashes after it can't start any more, and
  its shards move without it.
- **An old node refuses what an older controller offers.** It is offered a shard once a second
  that has moved and that no new node can recover. The node leaves it alone, says that it
  refused, and keeps its stream.
- **An old node fails every take.** It names each failure, gives the shard back and keeps its
  stream.
- **An older controller runs on.** One controller is replaced two minutes later than the
  other. The old nodes that it hears keep their shards until then, and no new node stays with
  it. The third old node's shards can wait as long: the new controller may keep its places for
  shards that only the older one could ask for. All of them are served meanwhile. The scenario
  doesn't judge which shards move before the older controller is replaced. Every other random
  run of these upgrades begins like that as well.

The other scenarios put a defect into the run and expect a rule to name it. In every upgrade
these are controllers that don't read how many places a node has left, once in a run made for
it and once among random faults; controllers that count a shard as recovered once its take
has begun; a new node whose stream ends when a take fails; and controllers that forget who
has failed a shard. Three depend on the older release:

- A release that clears a lease's owner and leaves nothing in its place does harm only beside
  a node of 0.9.1.
- Controllers that take any mark for one of their own release do no harm in the upgrade from
  0.9.1, which has a run to show that. In the later ones they give the new nodes the old ones'
  shards before the move has begun.
- An old node whose stream ends when a take fails is wrong only if it is of 0.10.0 or later.

## Reading a trace

`Run::drive` returns the run's trace: each line the worker, the observer or the fault
schedule recorded, with the simulated time it was recorded. These lines are from the
timer scenario for seed 42:

```text
    116 ms  PollWorkflowTaskQueue served by node
    148 ms  started a 60-second timer
  60125 ms  PollWorkflowTaskQueue served by node
  60190 ms  workflow event 5 stamped 123 ms: EVENT_TYPE_TIMER_STARTED
  60190 ms  workflow event 6 stamped 60123 ms: EVENT_TYPE_TIMER_FIRED
```

The left column is when the line was recorded. "Stamped" is the time the node wrote on the
event. Both count simulated milliseconds from a fixed epoch, 2026-01-01T00:00:00Z. The
timer was due at 60 123 ms. The node fired it then, and the worker's waiting poll received
the task 2 ms later.

Faults appear in the trace as they are applied, for example
`fault: hold traffic between worker and node`. A failed store call appears when it hits,
for example `fault: node-a's take of shard 2 is applied, its answer is lost`. Owner changes
appear as the observer sees them, for example `bundle 2 at epoch 3 is owned by node-a`.

On a cluster, the worker gives each poll a 10-second deadline so it can move on to the
other node. A poll that waits out its deadline shows as a refusal:
`PollWorkflowTaskQueue refused by node-b: Cancelled: Timeout expired`. Temporal v1.32.0
behaves differently here. It ends a long poll just before the caller's deadline and returns
an empty response (`contextutil.WithDeadlineBuffer(..., returnEmptyTaskTimeBudget)` in
`service/matching/matching_engine.go`, and `longPollTailRoom` in
`service/frontend/workflow_handler.go`, both at v1.32.0). The worker treats the two the
same apart from a 500 ms backoff after a refusal.

## Seams in production code

The simulator reaches the engine through three sets of seams in production code, and three
that aren't in production builds. None of them changes production behaviour:

- **The node's connections.** `TokeiradHandle::start_in_memory_with_transport` in
  `tokeira-engine` accepts a `NodeTransport`. It carries the node's incoming connections as
  in-memory pipes, a connector for peer channels, and a connection to the controller.
  Every edge type that opens peer channels has a `with_peer_connector` builder.
  `tokeira-runtime`'s membership client takes an optional `ControllerConnection`, and so do
  the edge's routing subscription and the offers of a task to another node, which ask the
  controller again for the owner of a shard. Without a transport, a node binds its TCP
  listener and dials as it always has.
- **The node's clock.** The `tokeira-clock` crate gives the engine one clock to read.
  A node passes it to its runtime, its edge and its handle on the store. Deadlines are
  stamped and judged on that clock, so timers, timeouts, retries and backoffs come due on
  it. On a supplied network, the `date` header of the node's answers comes from it as well.
  Production passes the host's clock. The simulator passes `SimClock`, which reads
  turmoil's simulated time from the fixed epoch, so that one seed stamps the same times on
  every run.
- **The node's leases and identity.** The in-memory store judges lease expiry on its own
  clock rather than the tokio clock of whichever node calls, so an expiry one node writes
  and another judges line up. `InMemoryStore::with_own_lease_faults` gives one host a
  handle whose lease calls can fail as planned, and whose renewals can be stalled and
  resumed, without touching another host's.
  `start_in_memory_with_transport` takes the node's incarnation id, so a simulation can
  draw it from its seed. Every id that such a node hands out, and nearly every random delay
  that it draws ([Limits](#limits)), follows from that one, where production draws at random.
  Recovery goes through runs in the order of their ids, so a seed wouldn't replay otherwise.
- **0.9.1's clients.** The copies that the engine's own tests keep are a hidden module of
  `tokeira-engine` with the feature `previous-release-clients`, which nothing but this crate
  switches on. 0.9.1's lease statements and its bytes for a run's state are in
  `tokeira-storage` under `test-support`.
- **The data version.** Nodes, controllers and the memory store ask for their own with
  `own_data_version`, which is a constant in a production build. With the feature
  `test-support` of `tokeira-types` the simulator answers for each host
  ([`src/releases.rs`](src/releases.rs)).
- **Loops that rest, and what wakes them.** With the feature `test-support` a store can say
  that no loop of its nodes ever rests, and it can carry a `HintGate`, which every node on it
  sends its hints through. A node without `test-support` has neither.

## Why the cluster forms as a rolling replacement

The controller offers what nobody owns as soon as it hears that a node has room, and among
nodes of one release it never moves a bundle that has an owner (`compute_desired_placement`
in `tokeira-controller`). A node can recover ten bundles at once, so if both nodes start
together, the one that is heard first gets all four, and the other nothing. So one more
host, `previous-generation`, holds every lease until all nodes have registered, then hands
them back. The controller's next placement splits the bundles evenly. Scenarios about the
start itself leave that host out (`Formation::Together`).

## Running it

From this directory, all the scenarios:

```bash
cargo test --test scenarios
```

Run cargo from here, because [`.cargo/config.toml`](.cargo/config.toml) builds tokio so that
turmoil can seed it. Tokio wakes the readers of a `watch` channel in a random order, and the
controller sends the routes to every edge through one. A build without that setting, or with a
`RUSTFLAGS` of your own, which replaces it, stops with a compile error: the simulated clock
asks tokio for its number of blocking threads, and only this build of tokio can answer.

One area:

```bash
cargo nextest run --test scenarios -E 'test(/^leases::/)'
```

Every scenario runs on one fixed seed unless `TURMOIL_SEED` names another:

```bash
TURMOIL_SEED=7 cargo nextest run --test scenarios
```

A sweep runs them once per seed and names each seed that fails, keeping its log:

```bash
for seed in $(seq 1 100); do
  TURMOIL_SEED=$seed cargo nextest run --test scenarios --no-fail-fast >"seed-$seed.log" 2>&1 \
    || echo "seed $seed failed"
done
```

The random faults alone, over many seeds:

```bash
for seed in $(seq 1 200); do
  TURMOIL_SEED=$seed cargo nextest run --test scenarios -E 'test(random_faults)' \
    >"seed-$seed.log" 2>&1 || echo "seed $seed failed"
done
```

A seed decides which node owns which bundle, which node the worker reaches first for a
workflow, how long the recovery of each shard takes, every message's latency, and a random
schedule. Faults that are written out still land at the same step, because each is triggered
by a line that has been recorded.

A scenario that fails prints its trace. A passing scenario's trace:

```bash
RUST_LOG=turmoil_sim::trace=debug cargo test --test scenarios a_timer_fires -- --nocapture
```

The trace of one run with a seed of your choice, with no test around it. The workload is
`one-activity` or `timer`:

```bash
cargo run -- 42 timer
```

## Limits

- **A node can't be cut off from the whole store.** The store is shared memory, not
  network, so no partition reaches it. A fault can stall one node's lease renewals, or fail
  the calls listed under [`store_faults`](#store_faults-one-failed-store-call-never-leaves-a-bundle-without-an-owner).
  Of the calls that read and write runs, tasks and history, only the first read of a recovery
  and the commit of a transition can fail. Of a commit the scenarios lose or hold back only
  the answer, and only of the one that makes an errand's work. A store that is down isn't
  simulated.
- **The controller's loop is a copy.** `run_placement_loop` is private to the controller's
  binary, so `placement_loop` in [`src/topology.rs`](src/topology.rs) repeats it, and has to
  be changed with it.
- **0.10.0 and the next release are this one with another number.** Whatever 0.10.0's own code
  does differently isn't there, nor what the next release will do differently or store in a
  new form. So no old node meets a stored form that it doesn't know. How it treats such a one
  is tested in the crates that read them.
- **The simulation itself refuses an old node's start.** The memory store has no migrations,
  so an old node on it would start again even when the next ones are recorded. The simulation
  compares the versions in place of the check that a node makes on DSQL, which is tested in
  `tokeira-storage` and `tokeira-engine`.
- **An older controller sends the new nodes away.** A node that finds one opens a new
  connection for its next question, which a load balancer may lead to another controller.
  Here all of a node's calls to the controllers share one connection, so an older controller
  ends a new node's after a second.
- **No controller of 0.9.1 runs.** What one would offer a node of its release comes from the
  schedule.
- **A node of 0.9.1 is not a server.** It is 0.9.1's own membership client and routing
  client, copied into the engine's tests, over leases that it takes, renews and gives back
  with 0.9.1's statements. It has no engine, so it serves no call and runs no workflow, and
  the worker calls the new nodes only. 0.9.1 speaks HTTP/1.1 to a controller. Its copies speak
  HTTP/2, without the pings of this release.
- **Only a run's state is in 0.9.1's bytes.** The other rows of a store that an upgrade finds
  are as this release writes them. That 0.9.1's rows can be read is tested with the engine.
- **A few things follow the machine and not the seed.** A real draw decides when a poll that
  finds nothing ends on a node without others, 50 to 60 seconds after it began. Another
  decides how long a call waits, 40 to 50 or 160 to 200 milliseconds, before it is tried
  again because its workflow got a new run meanwhile. An HTTP/2 server that ends a call while
  the caller could still send, as the controller does with the stream of a node, remembers
  the call for one second of the machine's time, and at most 50 of them on a connection. When
  it forgets one, the others can change the order in which a broken connection ends them. Peer
  tokens are signed anew, so the bytes and lengths of a message between nodes differ from run
  to run. No scenario has been seen to
  part from its replay through one of these. Work on a thread of its own would do it, a
  look-up in the machine's DNS for instance, so [`SimClock`](src/lib.rs) ends a run in which
  a host starts one.
- **A seed with a crash replays in a new process only.** Tokio numbers its tasks through the
  whole process, and the connections of a crashed host close in an order that follows the
  numbers.
- **No visibility pass and no process running alone.** The memory store has neither.
- **Some times stay on the host's clock.** These include fairness snapshots, membership
  budgets, peer tokens and health reports. Each is stamped and judged on host clocks only,
  or never judged at all. The full list is in
  [the clock crate's page](../../../docs/crates/clock.md#what-stays-on-the-hosts-clock).
- **Most calls are not forwarded between nodes.** A node passes a worker's reply to a workflow
  task on to the node that owns the run. Most other calls that reach a node that does not own
  their work are refused, and the worker offers them to the other node. With more than one node,
  the worker counts a node that hasn't answered within 15 simulated seconds as refusing,
  as a real client's own deadline would, and asks it last until it answers again.
