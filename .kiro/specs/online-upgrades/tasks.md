# Implementation Plan

## Overview

The work lands on the 1.32 work before 1.32 is released. There are ten groups. A round is one piece of work for one
agent.

| Group | Work | Rounds | Needs first | Live DSQL run |
|---|---|---|---|---|
| 1 | The marked lease and claims, and the ledger before the first mark | 3: the lease, the ledger with the claims, the model | group 6. The model needs nothing | Yes: old and new takes racing |
| 2 | The controllers and the nodes: one-way moves side by side, routes, readiness | 11: a node's takes, the recorded state in the view, and nine for placement, routes and readiness | nothing for a node's takes, group 1 for the others | No. Group 10 covers it |
| 3 | Run data that 0.9.1 can read | 5: three for state and metadata, two for history and buffered events | nothing. Its history round isn't released without the exact phases of task 5.4 | No |
| 4 | Answers that clients can retry | 1 | nothing | No |
| 5 | Shared data waits, and work between shards | 8: two for shared forms, one for the exact phases, four for the finish and the waiting work, a checkpoint | group 3 for the first three, the placement and readiness of group 2 for the others | No. Group 10 covers it |
| 6 | The schema: prepare early | 2 | nothing | Yes: schema changes beside `v0.9.1` nodes |
| 7 | The visibility pass | 3: two for the pass, one for its start | nothing for the pass, the finish of group 5 for its start | Yes: how long the pass takes |
| 8 | A process running alone, and an embedded engine | 10 | groups 1, 4 and 6, and task 2.7 for its readiness answers | Yes: a real handover from `v0.9.1` |
| 9 | Retire the conversions from before 0.7.0 | 2 | nothing | No |
| 10 | The whole upgrade from a real `v0.9.1`, and the documents | 8: three for the documents, two for the simulation, two for the tools of the live runs, a last look | every other group | Yes: a fleet, a process running alone, a restore |

That is 53 rounds. The live runs aren't counted. Groups 2, 3, 4, 6, 7 and 9 and the model can start together. Group 2
starts with tasks 2.1 and 2.4, which need no other group. The longest chain goes through group 6, the lease and the
claims of group 1, placement and readiness in group 2, the finish in group 5, the start of the visibility pass, and
group 10.

Before release, every fact in the design's “Evidence for the upgrade” table needs a recorded result.
If a result contradicts the design, resolve the contradiction before release.

## Tasks

- [x] 1. The marked lease and claims, and the ledger before the first mark
  - [x] 1.1 Add the migrations for `held_until` and `data_version` on `shard_lease` and on `tokeira_control_lease` (needs
    task 6.1).
    - DONE. They are V145 to V148, each with one nullable column.
    - _Requirements: 2.1, 2.9_
  - [x] 1.2 Change the insert, take, refresh, renewal and release statements in `leases.rs`, and the in-memory
    repository, to the design's rules. A release gives the row to the all-zero id. Give `BundleLease` its data version,
    one accessor for the expiry and one for "free now", and use them in every reader of `owner` and `lease_expiry`.
    Leave the autoscaler's lease as it is.
    - DONE. Tests cover each statement against a lease of 0.9.1 and against a marked one, the bytes of the in-memory
      snapshot, which don't change, and the autoscaler's lease, which stays unmarked.
    - _Requirements: 2.1, 2.2, 2.3, 2.4, 2.5, 2.7, 2.8_
  - [x] 1.3 Make a marked take fail while the ledger lacks a migration of the release. Have a fleet node call
    `record_prepared` (task 6.1) in the stage `Recording`, and before its first take, and log the point of no return.
    - DONE. Every take goes through `prepare_to_take`. Tests cover a node that records before a shard moves, one that
      drains and leaves the recording to the others, a first take that records, and an attempt that gets no answer.
    - _Requirements: 3.2, 3.3, 3.5, 8.3_
  - [x] 1.4 Mark `tokeirad-owner` and `embedded-owner` in the transaction of `record_prepared`, and insert a row that is
    missing. Refuse with `ClaimHeld` while another process holds either claim, and for 5 minutes after one expired
    without a release, and with `Fenced` if the caller has lost its own. Read both rows as one claim, in one
    transaction. Write 0.9.1's form until the ledger is recorded, and the marked form from then on. The row decides
    which, inside each statement. No other statement writes a claim's data version.
    - DONE. Tests cover both kinds of process, a missing row, a held claim, an expired one and its five minutes, a newer
      release's claim, and renewals and releases on either side of the marks.
    - _Requirements: 2.9, 2.10, 2.11, 2.12, 3.1, 3.3_
  - [x] 1.5 Write `spec/tla/31_one_way_lease.tla` with its configurations, and list it in `spec/README.md`. A start
    checks the ledger and takes the claim in two steps. There are nine negative configurations, and each must fail. They
    clear the owner on release, use an expiry that passes, mark before the ledger rows, leave the claims unmarked, mark
    beside a held claim, skip the wait after an expired claim, renew a claim in the old form after the marks, free a
    lease of 0.9.1 under its owner's name, and release a claim that was taken over from an expired one before its five
    minutes are over.
    - DONE. TLC and tla-rs agree on every configuration. A tenth negative one belongs to the upgrade after this one.
    - _Requirements: 2.4, 2.6, 2.9, 2.10, 2.11, 3.2_
  - [x] 1.6 Write property test for the marks against 0.9.1's statements
    - **Property 1: No statement of 0.9.1 takes a marked lease or a marked claim**
    - **Validates: Requirements 2.1, 2.2, 2.3, 2.6, 2.7, 2.8, 2.9, 2.10**
    - DONE. It runs over a model of the lease rows (`lease_model.rs`) and of the claims
      (`dsql/migration/online/tests/claims.rs`). The same property with the statements themselves
      (`dsql/run_repository/lease_fence_tests/marked.rs`) needs a cluster and belongs to task 1.8.
  - [x] 1.7 Write property test for the fence across a move
    - **Property 2: No commit from an old node lands on a moved run**
    - **Validates: Requirements 2.4, 2.5**
    - DONE. It runs over a model and over the in-memory store. The one with the statements themselves belongs to task 1.8.
  - [x] 1.8 **Live DSQL run, on a throwaway cluster deleted afterwards.** Race the lease statements of `v0.9.1` with
    1.32's on one row, in every order, and a commit under the old epoch with a take. Race `v0.9.1`'s claim with the
    transaction that marks the claims. Let a `v0.9.1` process that passed its schema check wait for the claim until the
    ledger is recorded, and check that it refuses. Start `v0.9.1` binaries on a store with `FAR_EXPIRY` in some rows and
    the ledger still at V136, and check that their placement read, renewal loop, start and claim read it.
    - DONE. `lease_fence_tests/marked.rs` runs each pair of lease statements in both commit orders, and
      `lease_fence_tests.rs` commits under the old epoch before and after a take. `online/tests/live.rs` races 0.9.1's
      claim, renewal and release with the transaction that marks the claims. In
      `tests/live_schema_beside_previous_release.rs`, 0.9.1 nodes serve and start beside marked leases with the ledger
      at V136. A 0.9.1 `tokeirad` that meets a marked claim refuses, and so does one that already waited at the
      recording.
    - _Requirements: 2.5, 2.6, 2.10, 20.1, 20.2, 20.4_
  - [x] 1.9 Write property test for the order of ledger and mark
    - **Property 3: The ledger is complete before the first mark**
    - **Validates: Requirements 2.9, 2.11, 3.1, 3.2, 3.3, 3.4, 4.3, 4.4**
    - DONE. It is in `dsql/migration/online/tests/claims.rs`, over a model with 0.9.1's own schema check.
  - [x] 1.10 Checkpoint: the lease and claim tests, the model and the live results agree, and the design records the
    live results.
    - DONE. The evidence table of the design has the outcome of each race and what 0.9.1's own programs did.
    - _Requirements: 20.4_

- [x] 2. The controllers and the nodes: one-way moves side by side, routes, readiness
  - DONE. The controller and fleet tests cover moves, lost contacts, readiness and failed takes.
  - [x] 2.1 Bring the `controller-silent-node` work into the 1.32 line, with its spec, and run its tests there. Confirm
    that a lost node's shards are offered again once their leases lapse.
    - DONE. Tests cover a node that goes silent on an open stream, one whose stream closes, and one that comes back.
    - _Requirements: 5.9_
  - [x] 2.2 Add the `node_sighting` and `take_failure` migrations, with a node's address, its open offers and since when
    it has been heard. Add `RuntimeRegistration.data_version` and `stream`, and the write of sightings: on registration,
    every 10 seconds, at every change and at the stream's end, and with every heartbeat in the stages `Recording` and
    `Moving` and while a shard is failing. They follow one another for each stream, and one from an earlier stream is
    dropped. For an old node, which gives its streams no number, the later contact decides. Write `UpgradeView` and
    `stage` as pure code over one snapshot, with live old nodes taken from the lease rows as well, with the holder of an
    ownership claim, with whether the migrations are recorded, and with the shards that are free, failing or under
    recovery. Ask the catalog for the new tables before reading them, because a store that 1.32 created has no
    `prepared_migration`. Delete old sightings in a transaction of their own, and no failures. A field that can't be read
    must not stop the read.
    - DONE. The tables are V149 and V150. Tests cover the order of a node's writes, what two controllers write about one
      old node, a lost answer, a missing or unreadable field, every stage with its counts and claims, and an open offer
      of a shard's holder, of another node and of a node that is no longer live.
    - _Requirements: 5.1, 5.2, 5.3, 5.16_
  - [x] 2.3 Add `DescribeController` and `DesiredPlacementDirective.data_version`. Make the membership client ask before
    it registers, and refuse a placement without a version or with a lower one, an empty one too. Obey a drain whatever
    its version. Send a heartbeat at least every 5 seconds.
    - DONE. Tests cover controllers of both releases behind one address, an empty placement, an order to drain without a
      version, and a longer heartbeat interval in the configuration.
    - _Requirements: 5.2, 6.1, 6.2, 6.3, 6.4_
  - [x] 2.4 Move takes and recovery out of the membership client's stream loop: up to ten shards at once, each in a task
    of its own, while the loop reads and sends heartbeats. List the shards that serve or are being taken in
    `RuntimeHeartbeat`, and how the last take ended. When a take ends, name its outcome at once, for every offer.
    Release the lease of a failed take. Give each answer that a take waits for 4 seconds, and each of a recovery 30, but
    no limit to a whole recovery. Repeat a take that has lost the race for a lease up to three times, within the same 4
    seconds, and count it as refused once it finds the winner's lease. Let takes go on when the stream ends, and name
    them and their outcomes on the next one. On a drain or a stop, report it, refuse the offers that haven't started,
    await the lease statements under way, end the sweeps, release what was taken, up to ten shards at once, and only
    then judge "safe to terminate". Let a stop wait for this for at most 30 seconds. Ping the controller, connect again
    after every end of a stream but the node's own stop, and start from the shortest wait after a stream that worked.
    Have a controller that stops end each node stream with UNAVAILABLE at once.
    - DONE. Tests cover takes beside one that hangs, failures and refusals, a release that fails or gets no answer, a
      take and a sweep that get none, a long recovery whose parts are each in time, a silent controller, and a drain at
      each point of a take.
    - _Requirements: 5.10, 5.11, 5.12, 5.13, 5.15_
  - [x] 2.5 Make placement a function of the leases, the sightings, the connected nodes and the stage, with one plan for
    all controllers. Commit that a place is taken before the offer is sent, count an offer and its take once, and give
    the place back only when the node names the outcome. Hold a shard back for 5 seconds while a node owes the outcome of
    an offer of it, by node and shard and on the controller's own clock, and then let another node have it. Try the owner
    of a lapsed lease when no other node can take the shard or each has failed it twice, and once that owner has failed
    it too, the node whose last failure is oldest. Drop a snapshot that is older than the last one used. Set a node's
    places to 0 when its stream ends or it drains, and leave out a node that reports a drain. Ask for no shard before the
    migrations are recorded. Count only the places of nodes heard from in the last 10 seconds, and ask for no
    shard while another is failing or has been free for 2 seconds. Ask for one shard at a time for a node that has
    recovered none. Record a failed take with the place that comes back, let it count until the shard serves, however
    old it is, offer a failing shard to another node first, and give a node whose last take failed one shard at a time,
    in every stage. Run the pass every 250 milliseconds while there is work, at once when a place comes back while a
    shard is free, and when the 5 seconds after a shard's last failure are over. Ask for the first shard only after one
    normal interval and one second of work. Count that time again when a look finds no work one normal interval or
    longer after the last work, and after a gap without a good look only when that lasts 250 milliseconds more than two
    normal intervals, and 10.25 seconds at least. Offer a shard that is still free after 2 seconds to a new node of the
    controller's own. For a failing shard, wait 30 seconds free without a pending offer or a new failure before trying
    local nodes. Give untried nodes on other controllers 5 seconds first. Read a released row as free, in `LapseWatch`
    too, and keep the rule for a lost node in every stage.
    - DONE. Tests cover one place left and two controllers, an offer whose write is slow, lost or never sent, a node
      that owes an answer, takes that fail on one node and on every node, a lapsed owner that alone can take its shard,
      and nodes that leave before and after the recording.
    - DONE. A claim can appear or clear during any pass. Tests cover a finished store past lease expiry and a fleet
      lease that a process running alone must leave in place.
    - _Requirements: 2.3, 2.11, 5.2, 5.3, 5.4, 5.5, 5.6, 5.7, 5.8, 5.9, 5.14, 5.16, 5.17, 5.18_
  - [x] 2.6 Keep the routing stream open, number each stream's generations by itself, send each change with the pass that
    sees it, and name the next owner of a shard between owners, in `RefreshBundle` as well. Have 1.32's routing client
    ping its controller and connect again. End the routing streams of a controller whose last good read ended three
    normal intervals, of 5 seconds at least, and 5 seconds ago, and refuse new ones until it can read. Let a node wait at
    most 5 seconds after a stream that brought no routes, and a starting node ask again within its 10 seconds.
    - DONE. Tests cover a shard between two owners, two readers that number their own changes, a slow reader, two failed
      reads that end no stream, a controller that can't read, and one that stops.
    - _Requirements: 5.15, 7.4, 7.5, 7.8_
  - [x] 2.7 Give `/readyz` its reasons, the held claim, the stalled move, a shard that answers nothing and a recording
    that fails included. Once a node knows that the migrations are recorded, keep it ready, whatever the counts or a
    claim say, under controllers of the older release and without a shard as well. Only a node that started before the
    recording, has served no shard and hasn't been able to read the store since may still answer 503. Answer "not ready"
    from the signal to stop on, and when the node begins to stop by itself. With every lease marked, say that no shard
    can go back, and either that the old nodes can be removed or how many shards have no live owner. Add the three
    metrics and the log lines. Read the view every 5 seconds until the migrations are recorded, and more often from then
    until the finish (task 5.3). Have the node
    record the migrations when the view says `Recording` and a controller of this release has just heard it (task 1.3).
    Tasks 2.5 and 2.7 are released together: without 2.7 no move would start while an old node is left.
    - DONE. Tests cover each text of the design's table, a shard that answers nothing for a minute for each of the three
      reasons, leases that expire after the last mark, an error whose text names a token, and a stop by signal and by
      itself. The node logs each wait for confirmation of a departure once, even when an old node returns and falls
      silent again.
    - _Requirements: 3.2, 6.2, 7.1, 7.2, 7.6, 7.7, 8.1, 8.2, 8.3, 8.4, 8.5, 8.6_
  - [x] 2.8 Write property test for one-way placement by several controllers. Two named cases have every old node on one
    controller and every new node on another: once with one place left, the take's commit at every point between the two
    controllers' passes and a heartbeat crossing the offer, and once with the new nodes' controller going silent in the
    middle. In the others every take fails on one node, one shard's take fails on every node and later succeeds, and an
    older controller places a failed shard on an old node. The generator makes takes fail at any point, before and after
    the mark.
    - **Property 8: Shards move one way, whichever controllers run**
    - **Validates: Requirements 5.1, 5.2, 5.3, 5.4, 5.5, 5.6, 5.7, 5.8, 5.9, 5.14, 5.16, 5.17, 5.18**
    - DONE. The generated runs are in `connect_service/tests/upgrades/moves/fleet/generated.rs`, and the named cases in
      `cases.rs` beside it. A lapsed owner that alone can take its shard has cases of its own in `plan/tests.rs`.
  - [x] 2.9 Write property test for the check before registration
    - **Property 9: A new node takes nothing from an older controller**
    - **Validates: Requirements 6.1, 6.2, 6.3, 6.4**
    - DONE. It is in `crates/tokeira-runtime/src/membership.rs`.
  - [x] 2.10 Establish that a 0.9.1 node follows a 1.32 controller. Run the routing and membership clients built from
    tag `v0.9.1` against it, move shards, forward a call before the next owner has taken its shard, and stop and restart
    the controller in the middle. Record how old the routes get, and that both clients connect again.
    - DONE. It is in `crates/tokeira-engine/tests/previous_release_clients.rs`, and the design records the facts.
    - _Requirements: 5.13, 7.4, 7.5_
  - [x] 2.11 Write property test for routes during the move, with a controller that can't read the store while another one
    moves shards, and with all of them unable to
    - **Property 10: Routes always name someone during the move**
    - **Validates: Requirements 7.4, 7.5, 7.8**
    - DONE. It is in `crates/tokeira-controller/src/connect_service/tests/upgrades/routes.rs`.
  - [x] 2.12 Write property test for readiness, with shards that are free, failing or under recovery before and after
    their mark, with older controllers put back at any point, reads that fail, and a stop
    - **Property 11: Readiness follows the stage**
    - **Validates: Requirements 6.2, 7.1, 7.2, 7.6, 7.7, 8.2, 8.4, 8.5, 8.6**
    - DONE. It is in `crates/tokeira-engine/src/upgrade_readiness/tests.rs`. A shard under recovery has a case of its
      own beside it.
  - [x] 2.13 Write property test for a node's takes, drains and reconnects. Drains, stops, failures and stream ends come
    at every point of a take, and a shard is lost between two heartbeats.
    - **Property 18: A node takes its shards side by side**
    - **Validates: Requirements 5.10, 5.11, 5.12, 5.15**
    - DONE. It is in `crates/tokeira-runtime/src/membership/take_tests.rs`.
  - [x] 2.14 Checkpoint: a move of every shard between in-process nodes passes with one controller, with the old nodes
    on one controller and the new ones on another, and with an old node that only a controller of `v0.9.1` hears until
    that controller stops. In these no shard's silence contains another shard's sweep. It also passes when the new
    nodes' controller goes silent, with no more shards waiting than the design gives, and when a new node drains during
    a take. It passes when every take fails on one node. When one shard's take fails on every node, the others keep
    answering and `/readyz` names that shard.
    - DONE. It is in `crates/tokeira-engine/src/one_way_move_tests.rs`. It also covers a slow recording, a controller
      that restarts, a node that is lost after it has recorded, and callers that go on during the move.
    - _Requirements: 5.3, 5.6, 5.7, 5.8, 5.10, 5.14, 5.15, 5.17, 5.18, 8.6_

- [x] 3. Run data that 0.9.1 can read
  - [x] 3.1 Move what the `TKW5` and `TKW6` envelopes carry into optional state sections, and write `TKW4` always. Give
    each value without a 0.9.1 form its substitute, a timeout of zero in an event included, and make 0.9.1 derive the
    same work rows as 1.32 from what it reads, for an activity that follows its run's build too. Write history in
    `TKH2`, with each event in 0.9.1's form and the rest after the last event, a command's summary and details included,
    and buffered events in the same way. Store payload metadata that isn't UTF-8 as 0.9.1's text wherever 0.9.1 reads
    it, with the exact bytes beside it, and put them back on load.
    - DONE. Tests cover each section and what 0.9.1 reads in its place, the frozen bytes of whole runs, and a batch that
      0.9.1 could have written, which keeps its bytes.
    - _Requirements: 9.1, 9.2, 9.4, 9.7, 9.8_
  - [x] 3.2 Copy 0.9.1's types, decoders and encoders for state, history, namespaces, standalone activities, worker
    deployments, projection entries and visibility memos from its tag into
    `crates/tokeira-storage/src/previous_release/`, for tests. Keep one list of the forms that 1.32 adds, and
    fail the suite when a stored form that 0.9.1 can't read isn't in it.
    - DONE. The copy is checked against bytes that 0.9.1 wrote. No form on the list makes 0.9.1 refuse a state or a
      batch of history. `inventory.rs` checks the list against the codec constants, event details and every table,
      column and index after V136.
    - _Requirements: 9.2, 9.5, 19.1, 19.5_
  - [x] 3.3 Write property test for state and history under 0.9.1's decoder. The generator makes both kinds of versioning
    override that 0.9.1 lacks, in state, in buffered events and in start and continue-as-new events, timeouts of zero in
    events, payload metadata of any bytes, activities that follow their run's build, and standalone activities at every
    point of their life. 0.9.1 refuses no state and no batch. Check each derived row against the design.
    - **Property 5: 0.9.1 reads every state that 1.32 writes before the upgrade is finished**
    - **Validates: Requirements 9.1, 9.2, 9.3, 9.7, 9.8**
    - DONE. It is in `crates/tokeira-storage/src/previous_release/tests/`, runs in `states.rs` and history in
      `listed.rs`. Mixed runs compare each row, including the exact child start and stopped Nexus delivery differences
      in the design. The only visible difference is the wait for an older child with the same workflow ID.
      Standalone activities are in `crates/tokeira-chasm-activity/src/previous_release.rs`, and the choice
      of a worker's version in `crates/tokeira-runtime/src/runtime/previous_release_routing_tests.rs`.
  - [x] 3.4 Compare every stored form at the head of the 1.32 work with tag `v0.9.1`: state, history, namespaces, CHASM
    nodes, projection entries, visibility rows, worker deployments, compute controllers and the messages between nodes.
    For what has no shard, read 0.9.1's loops and its start as well, and what it drops when it writes a value back.
    Confirm that schedules and batch operations are in tables that 0.9.1 never reads. Put each new form in a section, on
    the list of task 5.1 or 5.2, or in the design with the reason why old nodes never meet it. Do this again when the
    last lane has merged.
    - _Requirements: 9.2, 9.3, 12.5, 12.6, 12.8, 17.7, 19.1_
    - DONE. Compared the stored forms and messages between nodes with the readers, writers and startup
      paths at `v0.9.1`, including what a rewrite loses. Checked the copied readers against the tag.
    - DONE. The inventory also checks the query protocol, private headers, an empty endpoint description and
      the three failure bodies. Repeat the comparison for changes that join before release.
  - [x] 3.5 Write property test for work rows after a take. It also establishes whether 0.9.1 writes the state behind
    the three differences between the two derivations.
    - **Property 17: A take leaves 1.32's work rows**
    - **Validates: Requirements 9.5, 9.6**
    - DONE. `crates/tokeira-runtime/src/runtime/membership.rs` takes a shard from an old owner in 512 generated
      cases and checks every row against the run. The memory store seeds the rows with the copied encoders.
      0.9.1 writes none of the three states, as the design records.
  - [x] 3.6 Checkpoint: 0.9.1's copied decoders read everything on the list as the design says.
    - DONE. The copied readers check run state and derived rows, history, shared records and standalone activities.
      The token tests also cover calls between releases with and without the added names.
    - DONE. The design lists changes to copied records, activity tags, internal descriptors and the JSON fields of tokens and
      callbacks. Tests compare these lists with the declarations and the values on the wire.
    - _Requirements: 9.2, 19.5_

- [x] 4. Answers that clients can retry
  - DONE. The edge tests cover ownership loss, unknown forms and damage in stored data.
  - [x] 4.1 Check ownership before the run is loaded, in `command_home` and in every read and call by run that lacks the
    check today.
    - DONE. A test over the service descriptors fails if a call that names a run isn't covered. Others count the reads of
      a call, by workflow ID and by task token.
    - _Requirements: 11.1_
  - [x] 4.2 Answer UNAVAILABLE for `UnknownStoredForm` when the call needs the unknown part. Skip a later form in
    recovery, discovery, dispatch and queue statistics. Give the history service's public answer for damaged
    history or execution state. Keep damage to a deployment record an internal error.
    - DONE. Tests cover later forms and damaged bytes in a call, shard recovery, workflow discovery, sticky recovery,
      republishing and queue statistics. A healthy run on the same shard accepts a signal and a worker can poll it.
    - DONE. The damage cases include development envelopes, split values, standalone activities and namespace documents.
    - DONE. Tests cover each way in which the pages of a run that 0.9.1 converted, or the parts of a split state, can
      fail to fit, a state that contradicts its row and an outbound operation row that can't be decoded. A failed read
      of the pages or parts still ends the take. Discovery logs a run once in each acquisition.
      The live test for a later pointer or damaged run beside a readable one is written and awaits a DSQL run.
    - DONE. A scan of outbound operations, close intents or published runs finds every sound row between damaged ones.
      Tests cover each arrangement of up to three rows in pages of one to three, damaged rows on both sides of a page's
      edge, and more of them together than the largest page holds. A page of waiting workflow tasks goes on behind
      such a row. A call for a run whose state names another run is refused and writes nothing.
    - DONE. The log says which row or state is damaged. Tests cover both, that repeated reads log a run once, and that
      1,000 runs of a later release leave the reports of damaged runs untouched.
    - DONE. A run that can't be read keeps a worker deployment version DRAINING. Tests cover the check itself, and a
      description, a list and a query of a pinned workflow while such a run is there. Once the run is repaired, the next
      check finds the version drained. A check that ends after that one leaves the version drained.
    - _Requirements: 11.2, 11.6_
  - [x] 4.3 Answer UNAVAILABLE when a fleet node has no route and doesn't own the shard. Keep a process running alone as
    it is. Accept a worker's reply to a task that was running when its shard moved, as v1.32.0 does, with the write
    fenced by the present owner and epoch. A node without the shard passes such a reply on to the owner, once, and
    answers UNAVAILABLE when it has no route. Repeat a commit, a deletion, a step of a reset and a read that a call waits
    for when DSQL refuses one of their statements with a conflict. Exhaustion gives UNAVAILABLE except for the
    deployment API's own read, which gives RESOURCE_EXHAUSTED.
    - DONE. Tests cover a call without a route, a reply from before a move for workflow tasks, activities, updates and
      queries, also when the shard has come back, a reply sent to a node without the shard, with an owner, without one
      and passed on twice, and a conflict in each kind of statement.
    - _Requirements: 11.3, 11.4, 11.7, 22.1_
  - [x] 4.4 Write property test for the order of check and read
    - **Property 12: Ownership is checked before the run is read**
    - **Validates: Requirements 11.1, 11.2, 11.3, 11.4, 11.6**
    - DONE. It is in `crates/tokeira-edge/tests/grpc_new_endpoints/shard_answers.rs`, in two parts: a node without the
      shard, and a node that meets a later form. The loops that pass over a run have cases of their own.
    - DONE. The forwarding node counts identity reads with both ages of token and no reads for replies by ID.
  - [x] 4.4a Preserve later forms and retry refused deployment and Text reads.
    - DONE. Public calls cover start, both history directions and deployment reads and writes. Storage tests separate
      later versions from damage. Listings retain readable routing fields on a cold start. Recovery skips a later
      prepared pointer on one run. The Text marker shares the list or count budget in the production retry loop.
    - _Requirements: 11.2, 11.7_
  - [x] 4.4b Check upgrade bounds and the release after this one.
    - DONE. The production transport sends its ping at five seconds and ends a silent connection at fifteen.
      The placement checks cover settling, marks and the wait for an old node for both pairs of data versions.
      Two builds with one version can take a shard in either order. The lists of local and shared schedules
      and batch jobs stay separate across a restart. A successor must bind both ports before taking a claim.
    - _Requirements: 5.15, 15.4, 17.6, 19.2, 19.3, 22.4_
  - [x] 4.5 Checkpoint: the edge suites pass, and each status matches v1.32.0's for a run whose shard is elsewhere.
    - DONE. `grpc_new_endpoints/shard_answers.rs` checks calls before a read, after ownership changes and at commit.
    - _Requirements: 11.1, 11.3_

- [x] 5. Shared data waits, and work between shards
  - DONE. The tests cover shared records, work waiting on a shard and the recorded finish.
  - [x] 5.1 Add `SharedForms`, read from `store_upgrade` at start: `Current` on a store that 1.32 created, on one whose
    upgrade is finished, and in memory, and `Previous` otherwise. While `Previous`: write namespace documents in version
    1, and refuse each call on the design's list with UNAVAILABLE (needs task 3.4). Record the cause that a worker
    reports in both forms.
    - DONE. Tests cover the refused calls before and after the finish, a call that is wrong for another reason and keeps
      its own error, and a start that finds no table or can't read the row.
    - _Requirements: 12.5, 12.6, 12.7, 12.8_
  - [x] 5.2 While `Previous`: write worker deployments without the suffix, and take a queue's route from the deployment's
    fields by 1.32's rule. Refuse a ramp from unversioned workers to a version that doesn't serve every queue of the
    current one, and payload metadata that isn't UTF-8. Leave compute controllers as they are. In both forms: store the
    failure of a standalone activity that closes in the field that 0.9.1 reads.
    - DONE. Tests cover a deployment's writes and conflict tokens before the finish, its first write after it, both
      refusals, routes with and without the suffix, and what 0.9.1 drops from an activity.
    - _Requirements: 12.6, 12.10, 12.11_
  - [x] 5.3 Record the time at which the upgrade is finished, when every shard is marked and has been served for 60
    seconds without a break, no old node has been heard from for 2 minutes, by this controller either, and nobody holds
    an ownership claim. Write into an old node's row whether its stream is open, and count an open row for 20 minutes.
    Accept an old node's stream only once its open row is written, and end it with UNAVAILABLE when its row can't be
    written for five minutes, or after a minute of failed reads or a minute of failed writes before its first row.
    Let the closing write finish under its own limits. Only a controller that has run for 180 seconds may record
    the finish. Insert the row or fill in a missing time. The first writer wins. Have a controller log that the old
    nodes can be removed only after 10 seconds without a break. Give a take's wait for earlier writes on its node the 30
    seconds of a recovery's other answers. A shard that waited forever would prevent the finish. Carry `SharedForms`
    from the finish to every writer within 5 seconds. For that, have a node read the view every 2 seconds from the
    recording to the finish.
    - DONE. Tests cover each reason that holds the finish back, a finish that fails, an old node that leaves one
      controller for another, a last write that fails once, a controller that is lost together with its node, reads that
      fail while the finish is recorded, and one finish that reaches every writer.
    - _Requirements: 5.11, 8.4, 12.1, 12.2, 12.4, 12.9, 12.12_
  - [x] 5.4 When a shard has moved, make due the work that waited for it, on every node that has some, spread over 1
    second, and count its failures from zero again. That includes work whose last failure had another cause, if an
    earlier attempt named the shard. Leave alone what never waited for a shard. Give the work that an old receiver would
    do with a loss that stays the four phase numbers that 0.9.1 declines, and check a signal or cancel for children only
    at the sender. Hold a Nexus result with metadata that isn't UTF-8 until its caller's shard has moved, or until the
    upgrade is finished if 0.9.1 gave out the callback, and show it as blocked.
    - DONE. Tests cover each shard's own release, a refusal that arrives after it, a new owner that refuses for a while,
      a failure of the node's own store in between, a shard that comes back, more pieces than the driver remembers, the
      work that keeps its delay, and what 0.9.1 answers to each of the four numbers. For a held result they cover a new
      owner of the handler's shard, an earlier failed attempt, a callback of 0.9.1, one of another cluster, a store that
      can't say whose it is, and what goes at once.
    - _Requirements: 10.1, 10.2_
  - [x] 5.5 Write property test for shared forms, with "1.32 writes, 0.9.1 writes it back, 1.32 reads" for standalone
    activities and worker deployments. For the finish, let the model hold which old processes really run, controllers
    whose writes fail for a while and connections that are cut while the node lives on, and not the rule that the code
    follows
    - **Property 6: Shared data keeps its older form until the upgrade is finished**
    - **Validates: Requirements 12.1, 12.2, 12.3, 12.4, 12.5, 12.6, 12.8, 12.10, 12.11, 12.12**
    - DONE. It has a part for each record: namespaces (`crates/tokeira-storage/src/namespace/tests.rs`), standalone
      activities (`crates/tokeira-chasm-activity/src/previous_release.rs`), worker deployments
      (`crates/tokeira-runtime/src/deployment_registry/tests/shared_forms.rs`), and the finish
      (`connect_service/tests/upgrades/moves/finish.rs` in the controller). The standalone tests cover the claim holder.
  - [x] 5.6 Write property test for work between shards of two releases, with the receiver's and the sender's decode
    failures chosen at random
    - **Property 7: Work between shards is late, and never lost or doubled**
    - **Validates: Requirements 10.1, 10.2, 10.3**
    - DONE. It is in `crates/tokeira-runtime/src/outbound/mixed_release_tests.rs`. Its old nodes run 1.32's code with
      0.9.1's limits. The code of 0.9.1 itself takes part in task 10.3.
  - [x] 5.7 Checkpoint: the tests of groups 1, 2 and 5 pass together.
    - _Requirements: 12.4, 12.9_
    - DONE. The fleet tests in `crates/tokeira-engine/src/one_way_move_tests/finish.rs` follow the last old node's
      departure through the recorded finish, the change of shared forms on every node and the visibility pass.
      A waiting child starts within five seconds of its shard answering, even while older nodes hold other shards.
  - [x] 5.8 Hold back a Nexus start or cancellation from before the first finish while its endpoint is missing, without a
    write, with one look in 30 seconds for each name on a node, and show it as blocked. Test it with a thousand
    operations, a move, each side of the finish, a new store, a store that doesn't answer, and a process running alone.
    - **Property 19: An operation of the release before waits for its endpoint without a write**
    - DONE. The tests are in `crates/tokeira-runtime/tests/runtime_nexus/missing_endpoint.rs`, and the one for a process
      running alone is in `crates/tokeira-engine/src/start_order_tests.rs`.
    - _Requirements: 23.1, 23.2, 23.3, 23.4, 23.5, 23.6_

- [x] 6. The schema: prepare early
  - [x] 6.1 Add `DATA_VERSION` to `crates/tokeira-types`, and the migration for `store_upgrade`. Document when a release
    raises the number and when it doesn't, and that raising it takes a migration. Add `prepared_migration`, `prepare` and
    `record_prepared` to the migration code, and the start check's third answer. `prepare` runs under a lease row of its
    own, `schema-prepare`.
    - DONE. The table is V144. Tests cover the start check's answers, several processes that prepare and record together,
      and a changed checksum.
    - _Requirements: 3.4, 4.3, 4.5, 19.1, 19.2_
  - [x] 6.2 Call `prepare` when a fleet node, a successor, a process running alone or an embedded engine starts, and in
    `tkr schema setup`. Keep the creation of an empty store, and record its upgrade as finished. Keep `ValidateOnly` a
    refusal, for a `tokeirad` as well, and name both ways on. Refuse a served store whose schema is older than V136.
    - DONE. Tests cover the refusals with their texts, a connection that is lost while a start prepares, and a start that
      is stopped meanwhile. A successor (task 8.1) starts through the same call.
    - _Requirements: 1.3, 4.1, 4.7, 4.8, 4.9_
  - [x] 6.3 Add a test over the migrations after V136: each only adds, and none builds an index over a table that can
    hold rows unless nothing in the release needs it before it is built. State the rule in
    `crates/tokeira-storage/AGENTS.md`.
    - DONE. It is in `crates/tokeira-storage/src/dsql/migration/online_ddl_tests.rs`.
    - _Requirements: 4.2, 4.6, 4.10_
  - [x] 6.4 **Live DSQL run, on a throwaway cluster deleted afterwards.** With three `v0.9.1` nodes under load, prepare
    1.32's migrations, then restart one of the nodes. Record the time for each migration, the transactions retried, any
    call that failed, any shard that a node gave up, and the connections open while both releases run. Do this again
    when the last lane has added its migrations.
    - DONE, with all 19 migrations. Each of the three nodes was started again on the prepared store. The times and
      counts are in the design's table of evidence.
    - _Requirements: 3.1, 4.1, 4.4, 20.3, 20.4_
  - [x] 6.5 Write property test for preparing
    - **Property 4: Preparing the schema carries on where it stopped**
    - **Validates: Requirements 4.1, 4.2, 4.5, 4.9**
    - DONE. It is in `crates/tokeira-storage/src/dsql/migration/online/tests.rs`.
  - [x] 6.5a Submit independent builds in order and validate them before publication.
    - DONE. Tests cover five outstanding builds, database refusals, renewal, expiry, timeout and validation
      before recording. The engine can spawn schema preparation. The timing probe measured 313 seconds to create
      through V136 and 9.5 seconds to prepare through V154. A process running alone logs a confirmed recording.
    - _Requirements: 3.5, 4.5, 4.9, 4.11, 4.12_
  - [x] 6.6 Checkpoint: the schema and embedded-engine suites pass, and the design records the live results.
    - DONE.
    - _Requirements: 4.8, 20.4_

- [x] 7. The visibility pass
  - [x] 7.1 Remove `ensure_visibility_upgraded` and both of its calls. Keep 0.9.1's Text matching in the query compiler
    until the marker is complete. Check it on a query that compares Text when the last look is two seconds old.
    - DONE. Tests cover the change of the matching, a marker that can't be read, a query without a Text value, and an
      `!=` on a run without the attribute.
    - _Requirements: 13.1, 13.2, 13.3, 13.8_
  - [x] 7.2 Build the pass from the recovery and ordered-word steps that exist: a page at a time, at most eight runs in
    flight and fewer on a small pool or while others wait for a connection, the `Projection` connection class, the
    position in the marker row, and the version check before each write.
    - DONE. Tests cover a pool that shrinks, one that is always short, an outage, a damaged run between sound ones, an
      interrupted page, and rows that something else writes meanwhile.
    - _Requirements: 13.5, 13.6, 13.7, 13.8_
  - [x] 7.3 Add `visibility_unresolved`, the `status` command, and `repair` with plan and apply. Remove the stopped
    apply.
    - DONE. The table is V151. Tests cover the pages of the status, a repair whose data is back, one that wasn't
      reviewed, and a run that has been published again. An embedded host has the same two calls.
    - DONE. The DSQL test also lists and counts a run while its finding is open.
    - _Requirements: 13.9, 14.1, 14.2, 14.3, 14.4, 14.5_
  - [x] 7.4 Write property test for Text matching before the switch
    - **Property 13: Text matches as 0.9.1 does until the pass is done**
    - **Validates: Requirements 13.2, 13.3, 13.8**
    - DONE. It is in `crates/tokeira-projection/src/dsql_text_match_tests.rs`.
  - [x] 7.5 Write property test for the pass
    - **Property 14: The visibility pass converges without inventing**
    - **Validates: Requirements 13.4, 13.5, 13.6, 13.7, 14.1, 14.2, 14.4**
    - DONE. The pass is tested in `crates/tokeira-projection/src/dsql_visibility_pass_tests.rs`.
  - [x] 7.6 Start the pass on the owner of shard 0 once the upgrade is finished (needs task 5.3), and only on a store
    whose old attribute index was copied. Start it again if it ends in an error.
    - DONE. Tests cover a shard 0 that moves during the pass, a pass that fails, one that can never start, a store that
      this release created, and an activity that an old node publishes after the last mark.
    - _Requirements: 13.4_
  - [x] 7.7 **Live DSQL run, on a throwaway cluster deleted afterwards.** Run the pass over 100,000 runs under load.
    Record its time, its reads and writes, and the latency of live calls beside it.
    - DONE, over 119,400 runs. The design records its time, its cost in DPUs, and the times of live calls with the pass
      and after it.
    - _Requirements: 13.6, 21.3_
  - [x] 7.8 Checkpoint: the visibility suites pass with the marker incomplete and complete.
    - DONE. The matching and pass tests cover both answers, a failed marker read and the first Text comparison
      after the wait. Recovery tests check each released layout and rows that cannot be restored.
    - _Requirements: 13.3, 13.8_

- [ ] 8. A process running alone, and an embedded engine
  - [x] 8.1 Add the `[runtime] successor` setting, and refuse it with a placement controller, in memory and in an embedded
    engine. A successor prepares, takes nothing, looks at both claims every 250 milliseconds, and logs whom it waits for.
    Only a later release's store or another cluster's ends the wait. Without the setting, keep today's refusal. Let a
    start be stopped at any point, with the claim given back unless its 5 minutes are still running, and never cut a
    claim or a recording short.
    - DONE. Tests cover a wait of a day, a store that fails meanwhile, a later release's store, a take that another
      process wins, and a stop at each step of the start.
    - _Requirements: 2.12, 15.2, 15.3, 15.6, 15.11_
  - [x] 8.2 Listen and report ready once prepared. Until the ledger rows are recorded, answer UNAVAILABLE to every call of
    Tokeira's gRPC services and 503 to an HTTP request, and then UNAVAILABLE for each shard that isn't recovered. Fail
    the start before it takes anything if its address is taken. After the claim, record the ledger rows with the marks on
    both claims and log the point of no return, then take the leases, and admit shard by shard. Do the same for every
    process running alone, which opens its address after the recording. Try a failed shard again every 5 seconds. If the
    other claim is held, release and wait again. Keep the 5 minutes after a claim that expired, before the ledger is
    recorded. A successor that loses its claim or the store before it serves ends its build, releases and waits again.
    Give `/readyz` the answers of a process running alone.
    - DONE. Tests cover each answer before the recording, the change to the real server without a refused connection, an
      address in use, a claim or a store that is lost during the build, a shard that fails and one that is slow, and each
      text of `/readyz`.
    - _Requirements: 3.5, 8.3, 15.4, 15.5, 15.7_
  - [x] 8.3 Record the finished upgrade when the process holds the claim and every shard answers. Once the ledger is
    recorded, don't fail an embedded start for a shard.
    - DONE. Tests cover a finish that fails or gets no answer, a store that is finished already, and an embedded start
      with a shard that fails, a lost claim and a time limit that ends during the recording.
    - _Requirements: 12.3, 12.4, 15.5_
  - [x] 8.4 Add the holder's release and the request's id and time to the claim row, and the handover: once prepared, a
    successor asks only the holder of an older release that its first successful look finds, and writes the time every 5
    seconds. It chooses anew each time it goes back to waiting. The holder ignores a request older than 15 seconds, or
    one before it has tried each of its shards once. A take clears the request, and a release clears the holder's
    release.
    - DONE. A second wait selects the holder of the other claim and sends its request there.
    - _Requirements: 16.1, 16.2, 16.3, 16.4_
  - [x] 8.5 Shorten the stop: the listener closes, open polls end with an empty answer, other calls get 5 seconds and the
    store's statements 30, and the claim is released, again and again while it lasts if that fails. Background work ends
    after the release. After a handover the process stays up, not ready and idle. If nobody has taken the claim within 10
    seconds, it takes it back under the same owner id, opens its listener and serves. If the claim can't be released, it
    ends with an error.
    - DONE. A renewal during release leaves time for another try within the stop limit. A take and release of
      either claim between looks prevents a return.
    - _Requirements: 16.3, 16.5, 16.6_
  - [x] 8.6 Add `Engine::prepare_successor` and `take_over` for embedded hosts, over the same code, and
    `Engine::handover_requested`, which tells the host about a request.
    - DONE. `crates/tokeira-engine/src/lib.rs` exposes preparation, takeover and notification to the host.
    - _Requirements: 15.10, 16.3, 16.5_
  - [x] 8.7 Write property test for the change of process, with the named cases
    - DONE. `node_claim/one_at_a_time_tests.rs` checks admission across handover, loss and a return.
    - **Property 15: One process admits work at a time**
    - **Validates: Requirements 2.10, 2.12, 15.2, 15.3, 15.5, 15.6, 15.7, 15.11, 16.1, 16.2, 16.3, 16.4, 16.5, 16.6**
  - [ ] 8.8 **Live DSQL run, on a throwaway cluster deleted afterwards.** Take over from a `v0.9.1` process with waiting
    workers, without them, after a kill, and with a second `v0.9.1` process waiting for the claim. Then hand over from
    1.32 to a build with a later release number: once as planned, once with the old process started again by a
    supervisor, and once with the successor killed after it has asked. Record each part of the gap on a small store and
    on a large one.
    - PARTLY DONE. `tests/live_schema_beside_previous_release.rs` takes over from a real 0.9.1 process without workers,
      with two more of them waiting for the claim, and prints each part of the gap on a small store.
      `single_node_claim_live_tests.rs` hands over to a later release number: as planned, with the old process started
      again afterwards, and with the successor gone after it has asked. With this release in the place of 0.9.1 it also
      takes over from a process with ten waiting workers and from one that crashed. `tests/live_embedded_successor.rs`
      replaces an embedded engine in both ways. On a store of about 119,000 runs, a successor took over from a real
      0.9.1 process with waiting workers, handed over to a build with a later release number, and that one was killed.
      The design records each part of the three gaps.
    - Open: a kill of a real 0.9.1 process, followed until the next process has every shard. It was followed for four
      minutes, in which the next one waited as it should.
    - _Requirements: 2.10, 15.5, 15.7, 16.2, 16.3, 16.5, 21.3_
  - [x] 8.9 Checkpoint: the claim, embedded-engine and shutdown suites pass.
    - DONE. The claim, embedded host and shutdown tests cover the release deadline, failed starts and handover.
    - _Requirements: 15.6, 16.6_

- [x] 9. Retire the conversions from before 0.7.0
  - [x] 9.1 Remove the placement conversion, the CHASM pointer backfill and its fallback read, the outbound cutover with
    its command and its operations page, and the visibility attribute copy.
    - DONE. Tests cover the removed command, a row that only the old pointer table has and that no lookup finds, and
      queries on attributes, none of which reads the old index.
    - _Requirements: 18.1, 18.4_
  - [x] 9.2 Check the four markers at start, in a fixed number of single-row reads, and refuse a served store on which
    one is incomplete. Refuse a snapshot of the in-memory store with an unfinished conversion as well. Keep the refusal
    of another shard count. Confirm at tags `v0.7.0` to `v0.9.1` that a start leaves all four complete.
    - DONE. Startup checks the markers before any writes and repeats the check on confirmation. Tests cover the
      autoscaler's lease, reset timers without a visible run, and unfinished placement and outbound recovery.
    - _Requirements: 18.2, 18.3_
  - [x] 9.3 Refuse to start when an upgrade to an earlier data version isn't finished, and name it.
    - DONE. The refusal names the unfinished data version and directs the operator to the release that began it.
    - _Requirements: 19.4_
  - [x] 9.4 Write property test for the start check
    - DONE. The property checks the decision and read count across schemas, marker states, shard counts and data versions.
    - **Property 16: A store that can't be upgraded is refused without a write**
    - **Validates: Requirements 1.3, 18.2, 18.3, 19.4**
  - [x] 9.5 Checkpoint: nothing refers to a removed command, page or table read.
    - DONE. The old names are left only in migrations, in tests, in records of finished work and in what is said about
      0.9.1.
    - _Requirements: 18.1, 18.4_

- [ ] 10. The whole upgrade from a real `v0.9.1`, and the documents
  - [x] 10.1 Write `docs/operations/upgrades.md` and the release notes. Begin with what doesn't survive and with the
    backup. Give the fleet's steps, the longest stop timeout for the older controllers, the highest reconnect delay of
    the old nodes, what more can cost, the start of the new nodes only after the last older controller has ended, the
    calls that are refused until the upgrade is finished, the gap of a process running alone with each of its parts, what
    each mistake costs, what to do when the new nodes name a shard that answers nothing, that a process that has handed
    over doesn't step in again, the memo text that lists keep, what a cancel or a child that an old node handled lacks,
    what an old node shows of a moved run's history, which Nexus results wait and that a standalone activity's callback
    doesn't, which SDKs don't retry INTERNAL, the rows to delete when a backup goes into a new cluster, how to free the
    shards of a fleet of 0.9.x there and those of a single 0.9.x node that has stopped, that clients and workers need an
    address that spreads their calls over all nodes, how to save the schedules from every node and create them after the
    last old process has stopped, that no batch operation is started before then either, that the callback address of
    0.9.x has to last as long as the operations that were given it, that no namespace is deleted before the last old
    node has gone, which fields of older runs read differently afterwards, and what the operator must check in person.
    - DONE. The operator guide and release notes describe the backup, both deployment modes and mixed releases.
    - _Requirements: 1.4, 3.6, 7.3, 9.7, 10.1, 11.5, 12.2, 15.1, 15.4, 15.8, 15.9, 16.5, 17.1, 17.2, 17.3, 17.4, 17.5, 17.7_
  - [x] 10.2 Update the other documents and specs that the design lists. In `crates/tokeira-storage/AGENTS.md`, replace
    "only version 2 is written", about namespace documents, with the rule that holds until the upgrade is finished and
    after it.
    - DONE. The storage rules, architecture, operator pages and related specs cover the move and the claim deadlines.
    - _Requirements: 1.1, 17.6, 22.3_
  - [ ] 10.3 **Live DSQL run, on a throwaway cluster deleted afterwards.** Fill a store of at least 100,000 runs with
    three `v0.9.1` nodes, keep load on it, and upgrade it by following 10.1 word for word, behind a load balancer. Then
    do it again with each mistake that the requirements list for a fleet, and with two controllers that share the nodes
    as in Property 8's named case. Record how long each shard didn't answer, the answers that clients got, a Java
    worker's included, each old node's routes, the time of the commits that take a place, and the connections open while
    both releases run.
    - PARTLY DONE. A store of about 119,000 runs was upgraded by the guide behind a load balancer, and a small one with
      the mistakes: too few new nodes, new nodes without a new controller, new nodes beside a process running alone, an
      old node killed, one stopped before its shards had moved, and a controller of 0.9.1 left running. The design
      records what each shard and each caller met.
    - Open: two controllers of this release that share the nodes, a Java worker, and the time of the commits that take a
      place. The simulation and Property 8 cover the two controllers. A source check covers the Java SDK.
    - _Requirements: 1.1, 1.2, 7.3, 11.5, 21.1, 21.2, 21.3, 21.4, 21.5_
  - [ ] 10.4 **Live DSQL run, on a throwaway cluster deleted afterwards.** Upgrade a `v0.9.1` process running alone on a
    store that it filled, by following 10.1, again with the old process killed, and again with a second `v0.9.1` process
    waiting for the claim.
    - PARTLY DONE. A successor replaced a real 0.9.1 process on a restored store that 0.9.1 had filled, with waiting
      workers. The second waiting process is in `previous_listeners_that_wait_beside_a_takeover_never_get_anything`.
    - Open: the killed process, as in task 8.8.
    - _Requirements: 15.1, 21.1, 21.3, 21.4, 21.5_
  - [x] 10.5 **Live DSQL run, on a throwaway cluster deleted afterwards.** Withdraw 1.32 before the recording and show
    that `v0.9.1` carries on. Restore a backup after it and show that `v0.9.1` serves it.
    - DONE. After two new nodes had been withdrawn, 0.9.1 started and finished 435 more runs, and each of its nodes was
      started again. Three nodes of 0.9.1 and an embedded engine served the restored backup.
    - _Requirements: 3.1, 3.6, 21.6_
  - [x] 10.6 Write the simulation: two controllers, three old and three new nodes, lost, silenced, drained and restarted
    at random, with takes that fail on one node or on all and recoveries that are all slow for a while. Put defects into
    some runs, and have a rule name each. Have four processes with one seed agree on every step. Run the simulation, the
    model and Property 8 with data versions 1 and 2 as well as 0 and 1.
    - DONE. `tools/simulation/turmoil/tests/scenarios/upgrade.rs` covers both version pairs, faults and replay.
    - _Requirements: 5.6, 10.3, 19.3_
  - [x] 10.7 Run the API suites on a store upgraded from `v0.9.1` and on an empty one, and compare. Confirm that the
    kernel has changed only as Requirement 22.2 lists, and that every time and count is a constant.
    - DONE. 26 suites ran on both, and the design names the seven tests that failed on one or both. The kernel's changes
      and the constants were read against the requirements.
    - _Requirements: 4.9, 22.1, 22.2, 22.4_
  - [x] 10.8 Put the measured times into 10.1, each with the size of its store, and the settled facts into the design.
    - DONE. Where something wasn't measured by itself or to its end, the design says so.
    - _Requirements: 1.4, 20.4, 21.3_
  - [ ] 10.9 Deferral sweep, then the full bar. Read every criterion against the code and the live results. Nothing
    stays undone without the owner's word. Tick the tasks.
    - _Requirements: 1.1, 1.2, 22.1, 22.3_

## Task Dependency Graph

```json
{
  "waves": [
    { "id": 0, "tasks": ["1.5", "2.1", "3.2", "4.1", "6.1", "7.1", "9.1"] },
    { "id": 1, "tasks": ["1.1", "2.4", "3.1", "3.5", "4.2", "6.2", "7.2", "9.2"] },
    { "id": 2, "tasks": ["1.2", "2.13", "3.3", "3.4", "4.3", "6.3", "6.5", "7.3", "7.4", "9.3"] },
    { "id": 3, "tasks": ["1.3", "1.7", "2.2", "3.6", "4.4", "5.1", "6.4", "7.5", "8.1", "9.4"] },
    { "id": 4, "tasks": ["1.4", "2.3", "4.5", "5.2", "6.6", "9.5"] },
    { "id": 5, "tasks": ["1.6", "1.8", "1.9", "2.5", "2.9"] },
    { "id": 6, "tasks": ["1.10", "2.6", "2.7", "2.8", "5.3"] },
    { "id": 7, "tasks": ["2.10", "2.11", "2.12", "5.4", "5.8", "7.6", "8.2"] },
    { "id": 8, "tasks": ["2.14", "5.5", "5.6", "7.7", "8.3", "8.4"] },
    { "id": 9, "tasks": ["5.7", "7.8", "8.5", "10.6"] },
    { "id": 10, "tasks": ["8.6", "10.1"] },
    { "id": 11, "tasks": ["8.7", "10.2"] },
    { "id": 12, "tasks": ["8.8"] },
    { "id": 13, "tasks": ["8.9", "10.3", "10.4", "10.7"] },
    { "id": 14, "tasks": ["10.5", "10.8"] },
    { "id": 15, "tasks": ["10.9"] }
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
