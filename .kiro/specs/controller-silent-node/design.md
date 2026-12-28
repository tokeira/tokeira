# Controller Silent Node — Bugfix Design

## Overview

The placement controller learns four things it could not before:
- **Silence suspects a node.** At each placement decision, an `Active` node silent for three heartbeat intervals
  enters its grace period, as a node whose stream closed does. A node silent for the grace interval is
  `Unavailable`. A heartbeat brings either back.
- **A lapsed lease is offered.** The controller watches each owned lease row across its listings. A row it has seen
  unchanged for a whole lease duration has gone unrenewed that long, so its lease has lapsed, and placement offers
  the bundle to an active node: one of the release that the stage of an upgrade permits, with a place free if it runs
  this release (bugfix 2.6, 2.10). The lapsed lease's own owner comes last.
- **An unanswered offer has a limit.** A node that doesn't say how a take ended holds its bundle back for five seconds.
  Then another node may try (bugfix 2.11).
- **The server pings.** The binary serves with an HTTP/2 keepalive, so a dead peer's connection closes, which starts
  its grace period.

Nothing changes in the lease protocol. The node offered a lapsed bundle takes the lease over with the existing
statement, which succeeds only once the lease has expired and advances the epoch, so the fence of
[bundle-lease-fence](../bundle-lease-fence/design.md) refuses every later write of the old owner.

## Glossary

- **Silence:** the time since a node's last heartbeat, or since its registration if it has sent none, on tokio's clock.
- **Suspect bound:** three heartbeat intervals (`MISSED_HEARTBEATS_BEFORE_SUSPECT` times `heartbeat_interval`).
- **Lost bound:** the grace interval (`grace_interval`).
- **Lease row:** a bundle's `shard_lease` row as `upgrade_rows` returns it: owner, epoch, expiry and endpoint. That one
  read also returns the nodes' sightings and the state of an upgrade.
- **Free bundle:** one with no lease row, with a row without an owner, or with a released row, which can still name an
  owner (`BundleLease::is_free`).
- **Place:** room for one more recovery at a node of this release. It has ten, or one after a failed take, less the
  offers that it hasn't answered and the takes that it reports. It has none before its first heartbeat on a stream.
- **Lapse watch:** the controller's record, per owned bundle, of the row it last listed and when it first listed that
  row unchanged (`LapseWatch`).
- **Lapsed bundle:** a bundle whose owned row the lapse watch has seen unchanged for at least the lease duration.
- **Offer watch:** the controller's record, per node and bundle, of when it first saw an offer or a take whose outcome
  the node still owes (`OfferWatch`). It reads them from the sightings and from its own streams.
- **Placement decision:** one run of `publish_desired_placements` (the placement loop) or of
  `publish_initial_directives` (a newly opened stream).

## How this maps onto Tokeira's architecture

Temporal v1.31.0 detects a dead history host through its membership ring: ringpop's SWIM protocol, in which hosts
probe one another, with a heartbeat in the `cluster_membership` table to bootstrap it
(`common/membership/ringpop/monitor.go @ v1.31.0`). When the ring changes, each host's shard controller acquires the
shards the ring now gives it (`service/history/shard/ownership.go @ v1.31.0`, calling `acquireShards` in
`service/history/shard/controller_impl.go`). The takeover advances the shard's range id under the row's exclusive
lock and waits for no expiry (`common/persistence/sql/shard.go @ v1.31.0`).

Tokeira keeps the shape — detect the dead host, then hand its shards to live ones — with three departures:

1. **A controller, not a ring.** Runtimes report to a placement controller over membership streams, and the
   controller decides placement. So the controller is where silence is noticed: by missed heartbeats on the stream,
   and by the server's keepalive.
2. **A lease, not a range id alone.** A bundle is held by a lease with an expiry, and a takeover succeeds only once the
   lease has expired. Tokeira therefore moves a dead node's bundles when their leases lapse, not when the node is
   declared lost, and the lease duration bounds how soon. Moving a bundle before its expiry needs a takeover directed
   under the epoch fence, which this fix does not add.
3. **Watching, not comparing clocks.** v1.31.0's ring compares nothing across clocks to declare a host faulty. Neither
   does the controller: it judges a lapse by how long it has watched a row stand unrenewed on its own monotonic clock,
   never by comparing the expiry the owner wrote with its own wall clock.

## Bug Details

### Bug Condition

Let `X` be a run of the controller with an active node `m` that heartbeats throughout, and a node `n` that owns bundle
`b` and stops at time `t0`: it sends no further heartbeat and renews no lease. Its stream may stay open or close.
Throughout `X`, `m` is the only other node, runs the release that may take bundles, and has a place free.
Let `L` be the lease duration and `P` the placement interval.

`C(X)` holds when no placement decision after `t0 + L + P` offers `b` to `m`.

On the current code `C(X)` holds for every such `X`. The exploration tests assert `¬C(X)` and fail.

### Examples

- `n`'s host loses power. Its TCP connection stays open, its heartbeats stop. The controller shows `n` as `Active`
  indefinitely, and `b` is never offered: its row still names `n`.
- `n` crashes and its stream closes. The controller marks it `GracePeriod` and never `Unavailable`, and `b` is never
  offered, for the same reason.
- `n` restarts under a new incarnation. Its old leases name the old incarnation, which no node releases, and none is
  offered to the restarted node or any other.

## Expected Behavior

For every `X` above, the controller suspects `n` once it has been silent for the suspect bound, declares it lost once
silent for the lost bound, and offers `b` to an active node at the first placement decision after it has watched `b`'s
row stand unchanged for `L`. With the defaults that is about 30 to 40 s after `n`'s last renewal (bugfix,
*Availability effect*). If no node that may take `b` has a place free then, the offer follows at the first decision
after one has. A returned place starts a decision at once while a bundle waits.

### Preservation Requirements

- Bundles nobody owns are placed on an active node, on older nodes round robin as before; bundles whose leases are
  renewed are never offered (bugfix 3.1, 3.3).
- Heartbeating nodes stay `Active`; draining nodes stay draining (3.2, 3.4).
- The routes of held leases, the lease statements, stream-end handling and the served protocols are unchanged
  (3.5–3.8).

## Root Cause

1. **No caller judges silence.** `LiveMembership::expire_grace_periods` exists and nothing calls it, and nothing at
   all moves an `Active` node out of `Active` except its stream's end (bugfix 1.1, 1.2).
2. **Owned means unavailable to placement.** `compute_desired_placement` excludes every bundle whose row names an
   owner. A lapsed lease still names its owner, and a dead owner never clears it (1.3).
3. **Nothing closes a dead peer's connection.** `axum::serve` sends no keepalive pings (1.4).
4. **A heartbeat restores only a node in its grace period** (1.5); unreachable today, it would strand any node made
   `Unavailable` by a fix for 1 and 2 alone.

## Correctness Properties

Property 1: Liveness follows silence

_For any_ suspect bound `S`, lost bound `G`, and sequence of heartbeats and placement decisions for one node, after
each placement decision the node SHALL be `Active` if its silence is under `S`, `Unavailable` if its silence is at
least `S` and at least `G`, and in its grace period otherwise; after each heartbeat it SHALL be `Active`. A draining
node SHALL stay draining throughout.

**Validates: Requirements 1.1, 1.2, 1.5, 2.1, 2.2, 2.3, 2.8, 3.2, 3.4**

Property 2: A lease is lapsed exactly when its row stood unchanged for a lease duration

_For any_ lease duration and sequence of listings, each listing giving every bundle no row, an unowned row, or one of
several owned rows, the lapse watch SHALL report a bundle lapsed exactly when its current row is owned and every
listing since some earlier one at least a lease duration ago gave the same row. For a repository whose leases do not
expire it SHALL report nothing.

**Validates: Requirements 1.3, 2.4, 2.5, 3.3**

Property 3: Placement offers only free and lapsed bundles, to nodes that may take them

_For any_ membership (nodes of this release, active, suspect, lost or draining, with places free), lease rows (absent,
unowned, released, or owned by a registered node or a stranger) and set of lapsed bundles, with no upgrade under way, no
failed take and no unanswered offer, desired placement SHALL give a directive to every active node and no other. It
SHALL go through the free and lapsed bundles in id order, and offer each to the active node that has a place left and
the fewest bundles, those offered before it included, and the lowest id among equals. The lapsed lease's owner SHALL
come after every other node with a place left. Placement SHALL offer no bundle for which there is no such node, no other
bundle and none twice, no node more bundles than it has places, and relinquish none.

**Validates: Requirements 1.3, 2.7, 2.10, 3.1**

Property 4: Without a lapse, placement is unchanged

_For any_ active membership of the permitted release with places enough and no unanswered offer, and any lease rows,
with no lapsed bundle, desired placement SHALL offer each free bundle exactly once, and no owned bundle.

**Validates: Requirements 3.1, 3.3**

## Fix Implementation

### Membership (`crates/tokeira-controller/src/membership.rs`, `config.rs`)

- `expire_silent_nodes(now, suspect_after, lost_after)` replaces `expire_grace_periods`. It moves an `Active` node
  silent for `suspect_after` to `GracePeriod` (reachability `Suspect`), then a `GracePeriod` node silent for
  `lost_after` to `Unavailable`, in that order, so a short grace interval passes through both in one call. It leaves
  draining nodes alone.
- `update_heartbeat` restores `GracePeriod` and `Unavailable` to `Active`.
- Heartbeats are stamped with `tokio::time::Instant`, so a simulation drives silence and a test can pause it.
- `ControllerConfig::suspect_after` and `lost_after` derive the bounds from the existing `heartbeat_interval` and
  `grace_interval`, with the constant `MISSED_HEARTBEATS_BEFORE_SUSPECT = 3`. A non-positive interval, which
  `validate` refuses, yields an unbounded duration rather than suspecting every node.

### Placement (`crates/tokeira-controller/src/placement.rs`)

- `LapseWatch::observe(leases, now, lease_duration)` records each owned row with the time it was first listed
  unchanged, drops free bundles, and returns the bundles whose row has stood for `lease_duration`. `None` lapses
  nothing.
- `compute_desired_placement` takes the lapsed set and the stage. A lapsed bundle counts as unowned. Among nodes of this
  release its lease's owner is picked only when no other can take it, and among older nodes the pick passes over that
  owner when another is active. It reports when a bundle found no place, so that the next returned place starts a
  decision.
- `OfferWatch::observe` (`plan.rs`) notes when the controller first saw each node owe an outcome for each bundle, on
  tokio's clock. Until five seconds have passed, the bundle is left out of the decision. After that only that node is
  left out for it. The limit matters only for a take that hasn't committed. Once it commits, the row names the node, and
  the bundle is free again only after that lease has lapsed. So a second offer is safe at any time, because the lease
  statement decides.
- The routing snapshot advertises the owner that the row of a held lease names. For a free or lapsed bundle it names the
  node that is next (`service/routes.rs`), with the epoch in the row, so that calls find the new owner as soon as it has
  taken the lease.

### Placement decisions (`crates/tokeira-controller/src/service.rs`)

`PlacementControllerState` holds one `LapseWatch` and one `OfferWatch`, with the stage and the store time of the last
snapshot, behind a `std::sync::Mutex` that is never held over an await. `publish_desired_placements` and
`publish_initial_directives` each read one snapshot of the leases and the sightings. Then, under the membership write
lock, they observe lapses and offers, judge silence and compute placement. A snapshot older than the last one is
dropped, because it would move a watch back to an earlier lease. They release the lock before sending, as before.
Reading `now` after the snapshot has returned keeps a row's first sighting no earlier than the write it shows, so a
watch never credits a row with time before it existed.

### Binary (`apps/tokeira-controller`)

The server is connectrpc's own (`Server::from_listener`, the `server` feature of the existing `connectrpc` dependency,
already resolved in `Cargo.lock`), with an HTTP/2 keepalive ping after 5 s without traffic and a 10 s timeout. It
serves the same router with the same graceful shutdown. The peer's HTTP/2 connection task answers pings, not its
membership loop, so a runtime busy applying a directive still answers.

### Documentation

`docs/crates/clock.md` states that the controller judges liveness on tokio's clock and never compares a lease's
expiry with a clock of its own.

### Specs this changes

None. [shard-placement-membership](../shard-placement-membership/requirements.md) requirement 2.3 measures the grace
interval and declares a node unavailable as this fix does, and its criterion 5 (no revocation on stream drop) holds:
the controller offers a bundle only once its lease has lapsed, and DSQL decides the takeover.

## Testing Strategy

### Exploratory Bug Condition Checking

Two tests in `crates/tokeira-controller/src/connect_service.rs`, on paused tokio time with an in-memory store whose
leases last 30 s, serve two nodes through the Connect service. The owner registers and takes bundle 0's lease, then
goes silent. The live node heartbeats every 5 s, and the placement loop runs after each heartbeat. Each test records,
at every step, both nodes' states and whether the live node is offered bundle 0:
- `a_silent_node_on_an_open_stream_is_declared_lost_and_its_lapsed_bundle_moves`: the owner's stream stays open;
- `a_closed_streams_lapsed_bundle_moves`: the owner's stream closes at the start.

Both assert `¬C(X)`: suspect at 15 s, lost at 30 s, bundle 0 offered from 30 s. On the unfixed code both fail.

### Property-Based Tests

`proptest`, tagged `// Feature: controller-silent-node, Property N: <title>`:
- Property 1 in `membership.rs`, on a paused current-thread runtime per case, against a closed-form oracle of the
  silence since the last heartbeat.
- Properties 2, 3 and 4 in `placement.rs`. Property 2's oracle finds the run of identical listings that ends at each
  listing; Property 3 checks the pick of the node with the fewest bundles and, separately, that no lapsed bundle goes
  back to its owner while another node has a place left.

### Preservation Checking

- `an_owner_that_keeps_heartbeating_and_renewing_keeps_its_bundle`: the same two nodes, with the owner heartbeating
  and renewing at every step; the owner stays `Active` and bundle 0 is never offered.
- `a_heartbeat_brings_a_lost_node_back`: a lost node that heartbeats takes placements again.
- `a_peer_that_stops_answering_pings_is_disconnected`, in the binary: a raw HTTP/2 peer that never answers is pinged
  and disconnected no sooner than the keepalive interval plus timeout. It runs on real time with short bounds, because
  paused time can jump past a socket event the runtime has not yet been told of; it waits on the socket, never sleeps.
- The crate's existing tests, unchanged in substance.

### Simulation

The turmoil lease scenarios (`tools/simulation/turmoil/tests/scenarios/leases.rs`) exercise the fix across whole
nodes: a node whose renewals stall, a node that crashes, and a node that restarts under a new incarnation. They run in
the simulator's own workspace, outside the bar.
