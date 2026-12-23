# Implementation Plan

## Overview

The work lands on the 1.32 work before 1.32 is released. There are ten groups. A round is one piece of work for one
agent.

| Group | Work | Rounds | Needs first | Live DSQL run |
|---|---|---|---|---|
| 1 | The marked lease and claims, and the ledger before the first mark | 2 | task 6.1, for its second round | Yes: old and new takes racing |
| 2 | The controllers and the nodes: one-way moves side by side, routes, readiness | 3 | nothing for its first round, group 1 for the others | No. Group 10 covers it |
| 3 | Run data that 0.9.1 can read | 2 | nothing | No |
| 4 | Answers that clients can retry | 1 | nothing | No |
| 5 | Shared data waits, and work between shards | 2 | group 3 for its first round, group 1 and task 2.2 for its second | No. Group 10 covers it |
| 6 | The schema: prepare early | 1 | nothing | Yes: schema changes beside `v0.9.1` nodes |
| 7 | The visibility pass | 2 | nothing for its first round, group 1 for its second | Yes: how long the pass takes |
| 8 | A process running alone, and an embedded engine | 2 | group 6, and group 1 for its second round | Yes: a real handover from `v0.9.1` |
| 9 | Retire the conversions from before 0.7.0 | 1 | nothing | No |
| 10 | The whole upgrade from a real `v0.9.1`, and the documents | 2 | every other group | Yes: a fleet, a process running alone, a restore |

Groups 1, 2, 3, 4, 6, 7 and 9 can start together. Group 2 starts with tasks 2.1 and 2.4, which need no other group. The
longest chains, such as group 1, the last two rounds of group 2 and group 10, are 6 rounds one after another, of 18 in
all.

A task that establishes a fact records the result in the design's "Facts a Task Must Establish" before a later task
relies on it. If the fact turns out otherwise, the work stops there and the design changes first.

## Tasks

- [ ] 1. The marked lease and claims, and the ledger before the first mark
  - [ ] 1.1 Add `DATA_VERSION` to `crates/tokeira-types`, and the migrations for `held_until` and `data_version` on
    `shard_lease` and on `tokeira_control_lease`. Document when a release raises the number and when it doesn't.
    - _Requirements: 2.1, 2.9, 19.1, 19.2_
  - [ ] 1.2 Change the insert, take, refresh, renewal and release statements in `leases.rs`, and the in-memory
    repository, to the design's rules. Give `BundleLease` its data version, one accessor for the expiry and one for
    "free now", and use them in every reader of `owner` and `lease_expiry`. Leave the autoscaler's lease as it is.
    - _Requirements: 2.1, 2.2, 2.3, 2.4, 2.5, 2.7, 2.8_
  - [ ] 1.3 Make a marked take fail while the ledger lacks a migration of the release. Have a fleet node call
    `record_prepared` (task 6.1) when it is first offered a shard, and log the point of no return.
    - _Requirements: 3.2, 3.3, 3.5, 8.3_
  - [ ] 1.4 Mark `tokeirad-owner` and `embedded-owner` in the transaction of `record_prepared`, and insert a row that is
    missing. Refuse with `ClaimHeld` while another process holds either claim, and for 5 minutes after one expired
    without a release. Read both rows as one claim. Keep 0.9.1's form until the ledger is recorded, and the marked form
    from then on.
    - _Requirements: 2.9, 2.10, 2.11, 2.12, 3.1, 3.3_
  - [ ] 1.5 Write `spec/tla/31_one_way_lease.tla` with its configurations, and list it in `spec/README.md`. A start
    checks the ledger and takes the claim in two steps. The negative configurations clear the owner on release, use an
    expiry that passes, mark before the ledger rows, leave the claims unmarked, and mark beside a held claim. Each must
    fail.
    - _Requirements: 2.4, 2.6, 2.9, 2.10, 2.11, 3.2_
  - [ ] 1.6 Write property test for the marks against 0.9.1's statements
    - **Property 1: No statement of 0.9.1 takes a marked lease or a marked claim**
    - **Validates: Requirements 2.1, 2.2, 2.3, 2.6, 2.7, 2.8, 2.9, 2.10**
  - [ ] 1.7 Write property test for the fence across a move
    - **Property 2: No commit from an old node lands on a moved run**
    - **Validates: Requirements 2.4, 2.5**
  - [ ] 1.8 **Live DSQL run, on a throwaway cluster deleted afterwards.** Race the lease statements of `v0.9.1` with
    1.32's on one row, in every order, and a commit under the old epoch with a take. Race `v0.9.1`'s claim with the
    transaction that marks the claims. Let a `v0.9.1` process that passed its schema check wait for the claim until the
    ledger is recorded, and check that it refuses. Start `v0.9.1` binaries on a store with `FAR_EXPIRY` in some rows and
    the ledger still at V136, and check that their placement read, renewal loop, start and claim read it.
    - _Requirements: 2.5, 2.6, 2.10, 20.1, 20.2, 20.4_
  - [ ] 1.9 Write property test for the order of ledger and mark
    - **Property 3: The ledger is complete before the first mark**
    - **Validates: Requirements 2.9, 2.11, 3.1, 3.2, 3.3, 3.4, 4.3, 4.4**
  - [ ] 1.10 Checkpoint: the lease and claim tests, the model and the live results agree, and the design records the
    live results.
    - _Requirements: 20.4_

- [ ] 2. The controllers and the nodes: one-way moves side by side, routes, readiness
  - [ ] 2.1 Bring the `controller-silent-node` work into the 1.32 line, with its spec, and run its tests there. Confirm
    that a lost node's shards are offered again once their leases lapse.
    - _Requirements: 5.9_
  - [ ] 2.2 Add the `node_sighting`, `take_failure` and `store_upgrade` migrations, `RuntimeRegistration.data_version`
    and `stream`, and the write of sightings with the places free: with every heartbeat while shards move, dropped when
    it comes from an earlier stream. Write `UpgradeView` and `stage` as pure code over one snapshot, with live old nodes
    taken from the lease rows as well, with the holder of an ownership claim, and with the shards that are free or
    failing. Read the new tables only once `prepared_migration` shows them.
    - _Requirements: 5.1, 5.2, 5.3, 5.16_
  - [ ] 2.3 Add `DescribeController` and `DesiredPlacementDirective.data_version`. Make the membership client ask before
    it registers, and refuse an offer without a version or with a lower one.
    - _Requirements: 6.1, 6.2, 6.3, 6.4_
  - [ ] 2.4 Move takes and recovery out of the membership client's stream loop: up to ten shards at once, each in a task
    of its own, while the loop reads and sends heartbeats. List the shards that serve or are being taken in
    `RuntimeHeartbeat`, and how the last take ended. When a take ends, name its outcome at once, for every offer.
    Release the lease of a failed take. Let takes go on when the stream ends, and name them and their outcomes on the
    next one. On a drain or a stop, report it, refuse the offers that haven't started, await the lease statements under
    way, end the sweeps, release what was taken, and only then judge "safe to terminate". Ping the controller, connect
    again after every end of a stream but the node's own stop, and start from the shortest wait after a stream that
    worked. Have a controller that stops end each node stream with UNAVAILABLE at once.
    - _Requirements: 5.10, 5.11, 5.12, 5.13, 5.15_
  - [ ] 2.5 Make placement a function of the leases, the sightings, the connected nodes and the stage, with one plan for
    all controllers. Commit that a place is taken before the offer is sent, and give it back only when the node names
    the outcome. Set a node's places to 0 when its stream ends or it drains. Count only the places of nodes heard from
    in the last 10 seconds, and ask for no shard while another is failing or has been free for 2 seconds. Ask for one
    shard at a time for a node that has recovered none. Record a failed take with the place that comes back, and delete
    it when the shard serves, offer a failing shard to another node first, and give a node whose last take failed one
    shard at a time, in every stage. Run the pass within 250 milliseconds while shards move, and offer a shard that is
    still free after 2 seconds to a new node of the controller's own. Read a released row as free, in `LapseWatch` too,
    and keep the rule for a lost node in every stage.
    - _Requirements: 2.3, 2.11, 5.2, 5.3, 5.4, 5.5, 5.6, 5.7, 5.8, 5.9, 5.14, 5.16, 5.17, 5.18_
  - [ ] 2.6 Keep the routing stream open, number each stream's generations by itself, send each change at once, and name
    the next owner of a shard between owners, in `RefreshBundle` as well. Have 1.32's routing client ping its controller
    and connect again.
    - _Requirements: 5.15, 7.4, 7.5_
  - [ ] 2.7 Give `/readyz` its reasons, the held claim, the stalled move and a shard that answers nothing included. Add
    the three metrics and the log lines, and read the view every 5 seconds until the upgrade is finished.
    - _Requirements: 7.1, 7.2, 7.6, 8.1, 8.2, 8.3, 8.4, 8.5, 8.6_
  - [ ] 2.8 Write property test for one-way placement by several controllers. Two named cases have every old node on one
    controller and every new node on another: once with one place left, the take's commit at every point between the two
    controllers' passes and a heartbeat crossing the offer, and once with the new nodes' controller going silent in the
    middle. In the others every take fails on one node, one shard's take fails on every node and later succeeds, and an
    older controller places a failed shard on an old node. The generator makes takes fail at any point, before and after
    the mark.
    - **Property 8: Shards move one way, whichever controllers run**
    - **Validates: Requirements 5.1, 5.2, 5.3, 5.4, 5.5, 5.6, 5.7, 5.8, 5.9, 5.14, 5.16, 5.17, 5.18**
  - [ ] 2.9 Write property test for the check before registration
    - **Property 9: A new node takes nothing from an older controller**
    - **Validates: Requirements 6.1, 6.2, 6.3, 6.4**
  - [ ] 2.10 Establish that a 0.9.1 node follows a 1.32 controller. Run the routing and membership clients built from
    tag `v0.9.1` against it, move shards, forward a call before the next owner has taken its shard, and stop and restart
    the controller in the middle. Record how old the routes get, and that both clients connect again.
    - _Requirements: 5.13, 7.4, 7.5_
  - [ ] 2.11 Write property test for routes during the move
    - **Property 10: Routes always name someone during the move**
    - **Validates: Requirements 7.4, 7.5**
  - [ ] 2.12 Write property test for readiness, with shards that are free or failing before and after their mark
    - **Property 11: Readiness follows the stage**
    - **Validates: Requirements 7.1, 7.2, 7.6, 8.2, 8.4, 8.5, 8.6**
  - [ ] 2.13 Write property test for a node's takes, drains and reconnects. Drains, stops, failures and stream ends come
    at every point of a take, and a shard is lost between two heartbeats.
    - **Property 18: A node takes its shards side by side**
    - **Validates: Requirements 5.10, 5.11, 5.12, 5.15**
  - [ ] 2.14 Checkpoint: a move of every shard between in-process nodes passes with one controller, with the old nodes
    on one controller and the new ones on another, and with an old node that only a controller of `v0.9.1` hears until
    that controller stops. In these no shard's silence contains another shard's sweep. It also passes when the new
    nodes' controller goes silent, with no more shards waiting than the design gives, and when a new node drains during
    a take. It passes when every take fails on one node. When one shard's take fails on every node, the others keep
    answering and `/readyz` names that shard.
    - _Requirements: 5.3, 5.6, 5.7, 5.8, 5.10, 5.14, 5.15, 5.17, 5.18, 8.6_

- [ ] 3. Run data that 0.9.1 can read
  - [ ] 3.1 Move what the `TKW5` and `TKW6` envelopes carry into optional state sections, and write `TKW4` always. Keep
    the history envelopes as they are. Store payload metadata that isn't UTF-8 as 0.9.1's text, in state, in projection
    entries and in visibility rows, and its exact bytes in a section that the load puts back.
    - _Requirements: 9.1, 9.4, 9.7_
  - [ ] 3.2 Copy 0.9.1's types, decoders and encoders for state, history, namespaces, standalone activities, worker
    deployments, projection entries and visibility memos from its tag into
    `crates/tokeira-storage/src/previous_release/`, under `#[cfg(test)]`. Keep one list of the forms that 1.32 adds, and
    fail the suite when a stored form that 0.9.1 can't read isn't in it.
    - _Requirements: 9.2, 9.5, 19.1, 19.5_
  - [ ] 3.3 Write property test for state under 0.9.1's decoder. The generator makes both kinds of versioning override
    that 0.9.1 lacks, payload metadata of any bytes, and standalone activities at every point of their life. A state
    that 0.9.1 refuses must be one that task 5.1 holds back, or one with a buffered event of a new kind.
    - **Property 5: 0.9.1 reads every state that 1.32 writes before the upgrade is finished**
    - **Validates: Requirements 9.1, 9.2, 9.3, 9.7**
  - [ ] 3.4 Compare every stored form at the head of the 1.32 work with tag `v0.9.1`: state, history, namespaces, CHASM
    nodes, projection entries, visibility rows, worker deployments, compute controllers and the messages between nodes.
    For what has no shard, read 0.9.1's loops and its start as well, and what it drops when it writes a value back.
    Confirm that schedules and batch operations are in tables that 0.9.1 never reads. Put each new form in a section, on
    the list of task 5.1 or 5.2, or in the design with the reason why old nodes never meet it. Do this again when the
    last lane has merged.
    - _Requirements: 9.2, 9.3, 12.5, 12.6, 12.8, 17.7, 19.1_
  - [ ] 3.5 Write property test for work rows after a take. It also establishes whether 0.9.1 writes the state behind
    the three differences between the two derivations.
    - **Property 17: A take leaves 1.32's work rows**
    - **Validates: Requirements 9.5, 9.6**
  - [ ] 3.6 Checkpoint: 0.9.1's copied decoders read everything on the list as the design says.
    - _Requirements: 9.2, 19.5_

- [ ] 4. Answers that clients can retry
  - [ ] 4.1 Check ownership before the run is loaded, in `command_home` and in every read and call by run that lacks the
    check today.
    - _Requirements: 11.1_
  - [ ] 4.2 Add `UnknownStoredForm` to the storage errors, and answer UNAVAILABLE for it. Keep corrupt bytes an internal
    error.
    - _Requirements: 11.2_
  - [ ] 4.3 Answer UNAVAILABLE when a fleet node has no route and doesn't own the shard. Keep a process running alone as
    it is.
    - _Requirements: 11.3, 11.4_
  - [ ] 4.4 Write property test for the order of check and read
    - **Property 12: Ownership is checked before the run is read**
    - **Validates: Requirements 11.1, 11.2, 11.3, 11.4**
  - [ ] 4.5 Checkpoint: the edge suites pass, and each status matches v1.32.0's for a run whose shard is elsewhere.
    - _Requirements: 11.1, 11.3_

- [ ] 5. Shared data waits, and work between shards
  - [ ] 5.1 Add `SharedForms`, which stays `Previous` until task 5.3 lands. While `Previous`: write namespace documents
    in version 1, refuse each call on the design's list with UNAVAILABLE (needs task 3.4), and record 0.9.1's cause for
    a failure that a worker reports.
    - _Requirements: 12.5, 12.6, 12.7, 12.8_
  - [ ] 5.2 While `Previous`: write worker deployments without the suffix and compute controllers in format 1, answer
    from them as 0.9.1 does, and leave the providers unchecked. Store the failure of a standalone activity that closes
    in the field that 0.9.1 reads as well.
    - _Requirements: 12.6, 12.10, 12.11_
  - [ ] 5.3 Record the finished upgrade by compare-and-swap when both facts hold and no shard is free or failing, only
    on a controller that has run for 180 seconds. Carry `SharedForms` from it to every writer within 5 seconds.
    - _Requirements: 12.1, 12.2, 12.4, 12.9_
  - [ ] 5.4 When every shard has moved, make the waiting work of each shard due, spread over 5 seconds.
    - _Requirements: 10.1, 10.2_
  - [ ] 5.5 Write property test for shared forms, with "1.32 writes, 0.9.1 writes it back, 1.32 reads" for standalone
    activities and worker deployments
    - **Property 6: Shared data keeps its older form until both facts hold**
    - **Validates: Requirements 12.1, 12.2, 12.3, 12.4, 12.5, 12.6, 12.8, 12.10, 12.11**
  - [ ] 5.6 Write property test for work between shards of two releases, with the receiver's and the sender's decode
    failures chosen at random
    - **Property 7: Work between shards is late, and never lost or doubled**
    - **Validates: Requirements 10.1, 10.2, 10.3**
  - [ ] 5.7 Checkpoint: the tests of groups 1, 2 and 5 pass together.
    - _Requirements: 12.4, 12.9_

- [ ] 6. The schema: prepare early
  - [ ] 6.1 Add `prepared_migration`, `prepare` and `record_prepared` to the migration code, under the migration lease,
    and the start check's third answer.
    - _Requirements: 3.4, 4.3, 4.5_
  - [ ] 6.2 Call `prepare` when a fleet node, a successor or an embedded engine starts, and in `tkr schema setup`. Keep
    the creation of an empty store, and record its upgrade as finished. Keep `ValidateOnly` a refusal.
    - _Requirements: 4.1, 4.7, 4.8, 4.9_
  - [ ] 6.3 Add a test over the migrations after V136: each only adds, and none builds an index over a table that can
    hold rows unless nothing in the release needs it before it is built. State the rule in
    `crates/tokeira-storage/AGENTS.md`.
    - _Requirements: 4.2, 4.6, 4.10_
  - [ ] 6.4 **Live DSQL run, on a throwaway cluster deleted afterwards.** With three `v0.9.1` nodes under load, prepare
    1.32's migrations, then restart one of the nodes. Record the time for each migration, the transactions retried, any
    call that failed, any shard that a node gave up, and the connections open while both releases run. Do this again
    when the last lane has added its migrations.
    - _Requirements: 3.1, 4.1, 4.4, 20.3, 20.4_
  - [ ] 6.5 Write property test for preparing
    - **Property 4: Preparing the schema carries on where it stopped**
    - **Validates: Requirements 4.1, 4.2, 4.5, 4.9**
  - [ ] 6.6 Checkpoint: the schema and embedded-engine suites pass, and the design records the live results.
    - _Requirements: 4.8, 20.4_

- [ ] 7. The visibility pass
  - [ ] 7.1 Remove `ensure_visibility_upgraded` and both of its calls. Keep 0.9.1's Text matching in the query compiler
    until the marker is complete, and switch within 5 seconds after it.
    - _Requirements: 13.1, 13.2, 13.3, 13.8_
  - [ ] 7.2 Build the pass from the recovery and ordered-word steps that exist: a page at a time, a fixed number of runs
    in flight, the `Projection` connection class, the position in the marker row, and the version check before each
    write.
    - _Requirements: 13.5, 13.6, 13.7, 13.8_
  - [ ] 7.3 Add `visibility_unresolved`, the `status` command, and `repair` with plan and apply. Remove the stopped
    apply.
    - _Requirements: 13.9, 14.1, 14.2, 14.3, 14.4, 14.5_
  - [ ] 7.4 Write property test for Text matching before the switch
    - **Property 13: Text matches as 0.9.1 does until the pass is done**
    - **Validates: Requirements 13.2, 13.3, 13.8**
  - [ ] 7.5 Write property test for the pass
    - **Property 14: The visibility pass converges without inventing**
    - **Validates: Requirements 13.4, 13.5, 13.6, 13.7, 14.1, 14.2, 14.4**
  - [ ] 7.6 Start the pass on the owner of shard 0 once every shard is marked (needs group 1).
    - _Requirements: 13.4_
  - [ ] 7.7 **Live DSQL run, on a throwaway cluster deleted afterwards.** Run the pass over 100,000 runs under load.
    Record its time, its reads and writes, and the latency of live calls beside it.
    - _Requirements: 13.6, 21.3_
  - [ ] 7.8 Checkpoint: the visibility suites pass with the marker incomplete and complete.
    - _Requirements: 13.3, 13.8_

- [ ] 8. A process running alone, and an embedded engine
  - [ ] 8.1 Add the `[runtime] successor` setting. A successor prepares, takes nothing, tries the claim every 250
    milliseconds without giving up, and logs whom it waits for. Without the setting, keep today's refusal.
    - _Requirements: 15.2, 15.3, 15.6_
  - [ ] 8.2 Listen and report ready once prepared, and answer UNAVAILABLE for each shard that isn't recovered. After the
    claim, record the ledger rows with the marks on both claims and log the point of no return, take the leases, and
    admit shard by shard. If the other claim is held, release and wait again. Keep the 5 minutes after a claim that
    expired, before the ledger is recorded.
    - _Requirements: 3.5, 8.3, 15.4, 15.5, 15.7_
  - [ ] 8.3 Record the finished upgrade when the process holds the claim and every shard answers.
    - _Requirements: 12.3, 12.4_
  - [ ] 8.4 Add the holder's release and the request's id and time to the claim row, and the handover: a successor asks
    only the older release that held the claim at its start, and writes the time every 5 seconds. The holder ignores a
    request older than 15 seconds, or one before its own recovery is over. A take clears the request.
    - _Requirements: 16.1, 16.2, 16.3, 16.4_
  - [ ] 8.5 Shorten the stop: open polls end with an empty answer, the drain lasts at most 5 seconds, and the claim is
    released. After a handover the process stays up, not ready and idle. If nobody has taken the claim within 10
    seconds, it takes it back under the same owner id, opens its listener and serves.
    - _Requirements: 16.3, 16.5, 16.6_
  - [ ] 8.6 Add `Engine::prepare_successor` and `take_over` for embedded hosts, over the same code.
    - _Requirements: 15.10_
  - [ ] 8.7 Write property test for the change of process, with the four named cases
    - **Property 15: One process admits work at a time**
    - **Validates: Requirements 2.10, 2.12, 15.2, 15.3, 15.5, 15.6, 15.7, 16.1, 16.2, 16.3, 16.4, 16.5, 16.6**
  - [ ] 8.8 **Live DSQL run, on a throwaway cluster deleted afterwards.** Take over from a `v0.9.1` process with waiting
    workers, without them, after a kill, and with a second `v0.9.1` process waiting for the claim. Then hand over from
    1.32 to a build with a later release number: once as planned, once with the old process started again by a
    supervisor, and once with the successor killed after it has asked. Record each part of the gap on a small store and
    on a large one.
    - _Requirements: 2.10, 15.5, 15.7, 16.2, 16.3, 16.5, 21.3_
  - [ ] 8.9 Checkpoint: the claim, embedded-engine and shutdown suites pass.
    - _Requirements: 15.6, 16.6_

- [ ] 9. Retire the conversions from before 0.7.0
  - [ ] 9.1 Remove the placement conversion, the CHASM pointer backfill and its fallback read, the outbound cutover with
    its command and its operations page, and the visibility attribute copy.
    - _Requirements: 18.1, 18.4_
  - [ ] 9.2 Check the four markers at start, in a fixed number of single-row reads, and refuse a served store on which
    one is incomplete or whose schema is older than V136. Confirm at tags `v0.7.0` to `v0.9.1` that a start leaves all
    four complete.
    - _Requirements: 1.3, 18.2, 18.3_
  - [ ] 9.3 Refuse to start when an upgrade to an earlier data version isn't finished, and name it.
    - _Requirements: 19.4_
  - [ ] 9.4 Write property test for the start check
    - **Property 16: A store that can't be upgraded is refused without a write**
    - **Validates: Requirements 1.3, 18.2, 18.3, 19.4**
  - [ ] 9.5 Checkpoint: nothing refers to a removed command, page or table read.
    - _Requirements: 18.1, 18.4_

- [ ] 10. The whole upgrade from a real `v0.9.1`, and the documents
  - [ ] 10.1 Write `docs/operations/upgrades.md` and the release notes. Begin with what doesn't survive and with the
    backup. Give the fleet's steps, the longest stop timeout for the older controllers, what a longer one can cost, the
    start of the new nodes only after the last older controller has ended, the calls that are refused until the upgrade
    is finished, the gap of a process running alone with each of its parts, what each mistake costs, what to do when the
    new nodes name a shard that answers nothing, that a process that has handed over doesn't step in again, the memo
    text that lists keep, how to save the schedules from every node and create them after the last old process has
    stopped, and what the operator must check in person.
    - _Requirements: 1.4, 3.6, 7.3, 9.7, 11.5, 12.2, 15.1, 15.4, 15.8, 15.9, 16.5, 17.1, 17.2, 17.3, 17.4, 17.5, 17.7_
  - [ ] 10.2 Update the other documents and specs that the design lists. In `crates/tokeira-storage/AGENTS.md`, replace
    "only version 2 is written", about namespace documents, with the rule that holds until the upgrade is finished and
    after it.
    - _Requirements: 1.1, 17.6, 22.3_
  - [ ] 10.3 **Live DSQL run, on a throwaway cluster deleted afterwards.** Fill a store of at least 100,000 runs with
    three `v0.9.1` nodes, keep load on it, and upgrade it by following 10.1 word for word, behind a load balancer. Then
    do it again with each mistake that the requirements list for a fleet, and with two controllers that share the nodes
    as in Property 8's named case. Record how long each shard didn't answer, the answers that clients got, a Java
    worker's included, each old node's routes, the time of the commits that take a place, and the connections open while
    both releases run.
    - _Requirements: 1.1, 1.2, 7.3, 11.5, 21.1, 21.2, 21.3, 21.4, 21.5_
  - [ ] 10.4 **Live DSQL run, on a throwaway cluster deleted afterwards.** Upgrade a `v0.9.1` process running alone on a
    store that it filled, by following 10.1, again with the old process killed, and again with a second `v0.9.1` process
    waiting for the claim.
    - _Requirements: 15.1, 21.1, 21.3, 21.4, 21.5_
  - [ ] 10.5 **Live DSQL run, on a throwaway cluster deleted afterwards.** Withdraw 1.32 before the first move and show
    that `v0.9.1` carries on. Restore a backup after the first move and show that `v0.9.1` serves it.
    - _Requirements: 3.1, 3.6, 21.6_
  - [ ] 10.6 Write the simulation: two controllers, three old and three new nodes, lost, silenced, drained and restarted
    at random, with takes that fail on one node or on all. Run it, the model and Property 8 with data versions 1 and 2
    as well as 0 and 1.
    - _Requirements: 5.6, 10.3, 19.3_
  - [ ] 10.7 Run the API suites on a store upgraded from `v0.9.1` and on an empty one, and compare. Confirm that the
    kernel is unchanged and that every time and count is a constant.
    - _Requirements: 4.9, 22.1, 22.2, 22.4_
  - [ ] 10.8 Put the measured times into 10.1, each with the size of its store, and the settled facts into the design.
    - _Requirements: 1.4, 20.4, 21.3_
  - [ ] 10.9 Deferral sweep, then the full bar. Read every criterion against the code and the live results. Nothing
    stays undone without the owner's word. Tick the tasks.
    - _Requirements: 1.1, 1.2, 22.1, 22.3_

## Task Dependency Graph

```json
{
  "waves": [
    { "id": 0, "tasks": ["1.1", "2.1", "3.1", "4.1", "6.1", "7.1", "9.1"] },
    { "id": 1, "tasks": ["1.2", "2.4", "3.2", "4.2", "6.2", "7.2", "9.2"] },
    { "id": 2, "tasks": ["1.3", "1.5", "2.2", "2.13", "3.3", "3.4", "3.5", "4.3", "6.3", "6.5", "7.3", "7.4", "9.3"] },
    { "id": 3, "tasks": ["1.4", "1.7", "2.3", "3.6", "4.4", "5.1", "6.4", "7.5", "8.1", "9.4"] },
    { "id": 4, "tasks": ["1.6", "1.8", "1.9", "2.5", "4.5", "5.2", "6.6", "7.6", "8.2", "9.5"] },
    { "id": 5, "tasks": ["1.10", "2.6", "2.8", "2.9", "5.3", "7.7", "8.3", "8.4"] },
    { "id": 6, "tasks": ["2.7", "2.10", "2.11", "7.8", "8.5"] },
    { "id": 7, "tasks": ["2.12", "5.4", "8.6", "10.1"] },
    { "id": 8, "tasks": ["2.14", "5.5", "5.6", "8.7", "10.2", "10.6"] },
    { "id": 9, "tasks": ["5.7", "8.8"] },
    { "id": 10, "tasks": ["8.9", "10.3", "10.4", "10.7"] },
    { "id": 11, "tasks": ["10.5", "10.8"] },
    { "id": 12, "tasks": ["10.9"] }
  ]
}
```

## Notes

- The owner approves this spec before any task starts.
- Task 1.8 comes before anything takes a marked lease on a store that matters. If a 0.9.1 statement wins a race, or
  0.9.1 can't read the far expiry, the design of the marks changes first.
- Tasks 3.4 and 6.4 run twice: now, and when the last 1.32 lane has merged, because the lanes still add stored forms and
  migrations.
- Migration numbers are taken when a task merges, after those of the lanes.
- Each live run uses clusters made for it, and confirms by listing that they are deleted.
- Every property test runs at least 100 cases, with the tag `// Feature: online-upgrades, Property N`.
- Behaviour of 0.9.1 is read from tag `v0.9.1`. Behaviour of Temporal is read at tag `v1.32.0` (AGENTS.md §8).
