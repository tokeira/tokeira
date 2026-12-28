# Implementation Plan

## Overview

Show first, with tests that fail on the current code, that a stopped node's bundle is never offered, whether its
stream stays open or closes. Then:
- judge silence at every placement decision;
- watch lease rows and offer the lapsed ones, passing over their own owners;
- ping connections from the controller's server;
- prove the properties and the preserved behaviour.

## Tasks

- [x] 1. Exploration, before the fix
  - [x] 1.1 Write the two exploration tests in `crates/tokeira-controller/src/connect_service.rs`: two nodes on the
    Connect service, paused tokio time, an in-memory store with 30 s leases; the owner takes bundle 0's lease and goes
    silent with its stream open, or with its stream closed; eight placement steps 5 s apart
    - _Requirements: 1.1, 1.2, 1.3_
  - [x] 1.2 Run them on the current code and confirm each fails
    - _Requirements: 1.1, 1.2, 1.3_
    - DONE: both fail on the unfixed code. With the stream open, every step from 5 s to 40 s shows the owner `Active`,
      the live node `Active` and bundle 0 not offered. With the stream closed, every step shows the owner
      `GracePeriod`, the live node `Active` and bundle 0 not offered.

- [x] 2. Silence
  - [x] 2.1 Replace `expire_grace_periods` with `expire_silent_nodes`, stamp heartbeats on tokio's clock, restore
    `Unavailable` as well as `GracePeriod` on a heartbeat, and derive the bounds from the existing settings
    (`suspect_after`, `lost_after`, `MISSED_HEARTBEATS_BEFORE_SUSPECT`)
    - _Requirements: 1.1, 1.2, 1.5, 2.1, 2.2, 2.8_
  - [x] 2.2 Write the property test for Property 1, on a paused runtime per case
    - **Property 1: Liveness follows silence**
    - **Validates: Requirements 1.1, 1.2, 1.5, 2.1, 2.2, 2.3, 2.8, 3.2, 3.4**

- [x] 3. Lapsed leases
  - [x] 3.1 Add `LapseWatch`, and make `compute_desired_placement` offer lapsed bundles, passing over a lapsed
    lease's own owner when another node is active
    - _Requirements: 1.3, 2.4, 2.5, 2.6, 2.7_
  - [x] 3.2 Write the property tests for Properties 2, 3 and 4
    - **Property 2: A lease is lapsed exactly when its row stood unchanged for a lease duration**
    - **Property 3: Placement offers exactly the unowned and lapsed bundles**
    - **Property 4: Without a lapse, placement is unchanged**
    - **Validates: Requirements 1.3, 2.4, 2.5, 2.6, 2.7, 3.1, 3.3**

- [x] 4. Placement decisions: hold one lapse watch in `PlacementControllerState`; in `publish_desired_placements` and
  `publish_initial_directives`, observe lapses with `now` read after the listing, then judge silence and compute
  placement under the membership write lock
  - _Requirements: 2.3, 2.4, 2.6_
  - DONE: both exploration tests pass. The silent owner is suspect at 15 s and lost at 30 s, and the closed one lost at
    30 s; bundle 0 is offered to the live node from 30 s.

- [x] 5. The keepalive: serve the binary with connectrpc's server and an HTTP/2 keepalive (5 s interval, 10 s timeout),
  with a test that a raw HTTP/2 peer that never answers is pinged and disconnected
  - _Requirements: 1.4, 2.9, 3.8_
  - DONE: the test fails without the keepalive and passed 200 runs in a row with it.

- [x] 6. Preservation: an owner that keeps heartbeating and renewing keeps its bundle and stays `Active`; a lost node
  that heartbeats takes placements again; the crate's existing tests pass
  - _Requirements: 3.1, 3.2, 3.3, 3.4, 3.5, 3.7_

- [x] 7. Documentation: the controller's liveness clock in `docs/crates/clock.md`, the timing settings'
  documentation, and the placement loop's
  - _Requirements: 2.3_

- [x] 8. Checkpoint: the exploration tests pass, the property tests pass, and the full bar of root `AGENTS.md` §10.4
  passes

## Notes

- Property tests use `proptest`, tagged `// Feature: controller-silent-node, Property N: <title>`.
- Tasks 2 and 3 are independent; task 4 builds on both; task 6 on 4.
- No test sleeps: the controller's tests run on paused tokio time, and the keepalive test waits on its socket.
