# Bugfix Requirements Document

## Introduction

Under controller-managed placement, each runtime node holds one membership stream to a placement controller. It
registers on it, heartbeats on it every 5 s by default, and takes directives from it. Every 5 s the controller's
placement loop lists the bundle leases in DSQL and tells each active node which bundles to acquire. A node owns a
bundle through its lease row in `shard_lease`: an owner, an epoch and an expiry 30 s ahead, which the owner renews
every second. Another node can take a lease over only once it has expired, and the takeover advances the epoch, which
fences every later write at the old one ([bundle-lease-fence](../bundle-lease-fence/bugfix.md)).

A node can stop without its connection closing: its host loses power, hangs, or is cut off by a partition that leaves
the TCP connection open. Its heartbeats stop, and so do its renewals, so its leases lapse after 30 s. Nothing at the
controller notices. The node stays active, and the bundles it owned are never offered to another node, so the
workflows homed on them stop answering for good.

The same is true of a node whose stream did close, after a crash or a restart under a new incarnation. The controller
marks it suspect at once, but its bundles are never offered either: the controller offers a node only bundles whose
lease row has no owner, and a dead node's row still names it. Only a node's own release clears the owner, and a dead
node releases nothing.

This fix makes the controller notice silence and offer lapsed leases. It changes the placement controller library
(`crates/tokeira-controller`) and its binary (`apps/tokeira-controller`), and nothing in the runtime, the storage
layer or the lease protocol.

### Availability effect

Before the fix, a node that stops while its connection stays open goes on looking healthy at the controller, and the
workflows homed on its bundles stop answering until an operator removes the node and its leases by hand. A node that
crashes outright leaves its workflows in the same state. Neither recovers on its own, however long it waits.

After the fix, with the default settings (heartbeats every 5 s, a 30 s grace interval, 30 s leases renewed every
second, a placement loop every 5 s):
- the controller suspects the silent node 15 to 20 s after its last heartbeat, and stops placing new bundles on it;
- it declares the node lost 30 to 35 s after its last heartbeat;
- it counts each of the node's bundles as lapsed once it has watched that bundle's lease row stand unrenewed for 30 s,
  about 30 to 40 s after the node's last renewal, and offers it as soon as an active node that may take it has a place
  free (2.6, 2.10);
- that node takes the lease over at a higher epoch, and recovers the home as any acquisition does.

So the workflows homed on a stopped node stop answering for about 30 to 40 s, plus the wait for a free place and the
new owner's recovery of each home, and then answer again. A node recovers at most ten bundles at once, so a bundle
waits for a place only when the stopped node had more bundles than the other nodes have free places. The time until a
lease lapses does not grow with stored data. It is bounded below by the lease's 30 s: no node may take a lease over
before it expires. Workflows homed on other nodes keep answering throughout. Judging silence and lapses adds no work at
start, at a shard takeover or at lease renewal; each placement step does in-memory work that grows with the number of
nodes and bundles. For each step the controller reads the nodes' sightings together with the leases, and it writes a
sighting for each membership stream (`.kiro/specs/online-upgrades/`, component 5 of its design).

A controller that restarts has no record of how long a row has stood, so it offers a lease that lapsed before it
started a lease duration after its first listing: up to 30 s more.

## Bug Analysis

### Current Behavior (Defect)

1.1 WHEN a registered node's membership stream stays open and the node sends no heartbeat THEN the controller keeps the
node `Active` however long the silence lasts. Only a stream's end moves a node out of `Active`
(`mark_grace_period_for_stream`, `crates/tokeira-controller/src/connect_service.rs`). The membership code has a
`LiveMembership::expire_grace_periods` that would move a node in its grace period to `Unavailable`, but nothing calls
it: neither the binary's placement loop (`run_placement_loop`, `apps/tokeira-controller/src/main.rs`) nor anything else.

1.2 WHEN a node's stream closes THEN the controller marks it `GracePeriod` and keeps it there. Without a caller of
`expire_grace_periods` no node ever becomes `Unavailable`.

1.3 WHEN a node stops renewing its leases and they lapse THEN the controller never offers them to another node.
`compute_desired_placement` (`crates/tokeira-controller/src/placement.rs`) counts every lease row with an owner as
owned, lapsed or not. A takeover can't happen without an offer, because a runtime acquires only the bundles a directive
names (`apply_desired_placement`, `crates/tokeira-runtime/src/membership.rs`).

1.4 WHEN a node's host stops without closing its connection THEN the controller's server holds the stream open until
the operating system's TCP timeout, which is hours. The binary serves with `axum::serve`, which sends no HTTP/2
keepalive pings.

1.5 WHEN an `Unavailable` node heartbeats THEN `update_heartbeat` leaves it `Unavailable`: it restores only a node in
its grace period to `Active`. No node reaches `Unavailable` today (1.2), but a fix for 1.1 and 1.2 alone would strand
every lost node that comes back.

### Expected Behavior (Correct)

2.1 WHEN an `Active` node has sent no heartbeat for three heartbeat intervals THEN THE controller SHALL move it to its
grace period (`GracePeriod`, reachability `Suspect`), as if its stream had closed. The silence SHALL be counted from the
node's last heartbeat, or from its registration if it has sent none. The bound SHALL be a constant multiple of the
existing `heartbeat_interval` setting, with no new setting.

2.2 WHEN a node in its grace period has sent no heartbeat for the grace interval THEN THE controller SHALL mark it
`Unavailable`. The silence SHALL be counted from the node's last heartbeat, whether its grace period began with its
stream closing or with its silence. A node whose grace interval is shorter than three heartbeat intervals SHALL pass
through its grace period and become `Unavailable` in the same step.

2.3 THE controller SHALL judge silence at the start of every placement decision, both the placement loop's and a newly
opened stream's first directive, so that each decision is made among the nodes still heartbeating. It SHALL measure
silence on tokio's clock, which a simulation drives and a test can pause, and read no wall clock for it.

2.4 WHEN the controller has listed a bundle's lease row, with an owner and unchanged, for at least the lease duration
THEN THE controller SHALL treat the lease as lapsed. Any change to the row (a renewal's new expiry, a new owner or a new epoch)
SHALL start the count again. The controller SHALL not compare the expiry the owner wrote with a clock of its own.

2.5 WHEN the lease repository's leases do not expire THEN THE controller SHALL treat no lease as lapsed.

2.6 THE controller's desired placement SHALL offer every bundle that has no lease row, whose lease row has no owner, or
whose lease has lapsed, each to the active node its id picks round robin over the active nodes in id order, and SHALL
offer no other bundle.

2.7 WHEN the node a lapsed bundle's id picks is the node its lease names, and another node is active, THEN THE
controller SHALL offer the bundle to the next active node in id order instead. A node whose lease lapsed while it kept
heartbeating has stopped renewing it, and round robin would pick it every time.

2.8 WHEN a node that is suspect or `Unavailable` heartbeats THEN THE controller SHALL restore it to `Active`.

2.9 THE controller's server SHALL send an HTTP/2 keepalive ping on a connection after 5 s without traffic, and SHALL
close the connection when a ping goes unanswered for 10 s. Closing a membership stream's connection SHALL start the
node's grace period, as any closed stream does.

2.10 WHILE a store in use is upgraded, `.kiro/specs/online-upgrades/` (its requirement 5) SHALL decide which release's
nodes may be offered a bundle, and 2.6 and 2.7 SHALL hold among those. A bundle whose owner released it SHALL count as
one without an owner, although its row can still name one. WHERE the nodes that may be offered a bundle run this
release, in an upgrade or at any other time, THE controller SHALL differ from 2.6 and 2.7 in this:
- It SHALL offer a bundle only to a node with a place free. Among these it SHALL take the one with the fewest bundles,
  those on offer to it included, and the lowest id among equals, instead of round robin.
- WHILE no node has a place for a bundle, it SHALL keep the bundle for a later decision.
- It SHALL offer a lapsed bundle to the node that its lease names only when no other of these nodes can take it, because
  each one has no place free or owes the outcome of an offer of it (2.11). For example, node 1 stops renewing bundle 7
  and works again a minute later. Node 2 hangs over its offer of bundle 7, and no third node is there. Node 1 then gets
  bundle 7 back, which would answer nothing otherwise.
- After a failed take, and after an offer that didn't reach its node, that spec SHALL decide which node is next.

2.11 WHILE a node of this release has owed the outcome of an offer for less than five seconds, THE controller SHALL
offer the bundle to no other node. THE controller SHALL count this time on its own clock, for each node and bundle, from
when it first saw the offer. A new stream of the same node SHALL not start it again. A controller that restarts counts
from its own first sight. AFTER the five seconds, THE controller SHALL offer the bundle to another node if it is still
free or its lease has lapsed. The node that owes the outcome SHALL keep its place taken and SHALL not be offered the
bundle again until it names the outcome or its stream ends. IF both nodes try, THEN the lease statement lets one of them
take the bundle. For example, node 1 is offered bundle 7 and doesn't answer. Five seconds later node 2 is offered it. If
node 1 has taken it after all, its row names node 1 and is renewed, so bundle 7 isn't offered to anybody.

### Unchanged Behavior (Regression Prevention)

3.1 A bundle with no lease row, or whose row has no owner, SHALL CONTINUE TO be offered to an active node, picked as 2.6
and 2.10 say, and a bundle whose lease is held and renewed SHALL CONTINUE never to be offered.

3.2 A node that heartbeats at least every three heartbeat intervals SHALL CONTINUE TO stay `Active`.

3.3 A node that keeps renewing its leases SHALL CONTINUE TO keep its bundles, whatever its membership state, because
each renewal changes its row. In particular, a node of release 0.9.1 that takes longer than three heartbeat intervals to
apply a directive, during which its membership loop sends no heartbeat, is suspected until it heartbeats again but keeps
every bundle it renews. A node of this release heartbeats while it takes bundles.

3.4 A draining node SHALL CONTINUE TO stay draining. Silence SHALL not change its state, and its bundles SHALL CONTINUE
TO move through its releases or their leases' lapse.

3.5 The routing snapshot SHALL CONTINUE TO advertise the owner that the row of a held lease names. DSQL is the authority
on ownership, and the controller SHALL CONTINUE TO revoke nothing
([shard-placement-membership](../shard-placement-membership/requirements.md) requirement 2.3, criterion 5). For a bundle
that is free, or whose lease has lapsed, the snapshot names the node that is next for it (`.kiro/specs/online-upgrades/`,
criterion 7.4). Such a route gives that node no ownership: only the take does.

3.6 The lease statements SHALL CONTINUE as they are: a takeover only of an expired lease, at a higher epoch. WHEN an
offered lease is renewed by its owner before the takeover commits THEN the takeover SHALL CONTINUE TO be refused and the
owner SHALL CONTINUE TO keep the bundle. WHEN two controllers offer the same lapsed bundle to two nodes THEN one
takeover SHALL CONTINUE TO win and the other to be refused, as for a bundle nobody owns.

3.7 A stream's end SHALL CONTINUE TO start the node's grace period at once, and a stream that a node replaces by
reconnecting SHALL CONTINUE never to demote the replacement.

3.8 The controller's server SHALL CONTINUE TO serve the Connect, gRPC and gRPC-Web protocols on one listener, and to
drain the RPCs in flight when it shuts down.

### Out of Scope

- Moving a bundle before its lease expires. The lease fence lets a node take a lease over only once it has expired, so
  the 30 s lease duration bounds how soon a stopped node's workflows answer again. A takeover directed before expiry,
  under the epoch fence, belongs to the durable deadlines and immediate serving work.
- Heartbeating apart from directive handling in release 0.9.1, whose nodes can be suspected while they apply a
  directive. This fix keeps such a node's bundles (3.3). The runtime of this release heartbeats apart from its takes
  (`.kiro/specs/online-upgrades/`).
- New settings. The bounds are a constant multiple of the existing heartbeat interval, the existing grace interval and
  the repository's existing lease duration; the keepalive's are constants of the binary.
