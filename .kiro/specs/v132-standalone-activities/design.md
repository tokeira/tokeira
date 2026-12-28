# Design Document: v132 Standalone Activities

## Overview

Temporal `1.32.0` makes standalone activities generally available: they are on by
default, a standalone start may carry a start delay, and four new operator RPCs act
on activities by id. By default the operator RPCs serve only a workflow's activity;
for a standalone activity they answer a fixed refusal. The release also changes how
a workflow's activity is paused, reset, unpaused and updated.

Tokeira already serves the standalone activity surface behind a switch that is off.
This design turns the switch on, adds start delay to the activity component, checks
a standalone start's task queue as the workflow start already does, wires
the four RPCs onto the workflow-activity machinery Tokeira already has, refuses what
`1.32.0` refuses, and brings the workflow-activity operations to `1.32.0`.

## Architecture departures

Tokeira reaches `1.32.0`'s answers through its own structure. Where the mechanism
differs, the observable answer is the same:

1. **One hop, not three.** `1.32.0` routes an Operator_RPC from the frontend activity
   handler to the activity library's history handler, which either updates the CHASM
   component or calls the workflow history handler's `PauseActivity` and friends
   (`chasm/lib/activity/frontend.go:450-576`, `handler.go:377-530 @ v1.32.0`). Tokeira's
   gRPC handler validates the request and, on the Embedded_Path, builds the matching
   Legacy_RPC request and hands it to the existing edge operation, which submits the
   same kernel command the Legacy_RPC submits. The run's transition log records the
   change (`AGENTS.md` §3); nothing else is written.
2. **Start delay is derived, not scheduled.** `1.32.0` adds CHASM tasks with a
   scheduled time for dispatch and for each timeout (`statemachine.go:39-84 @
   v1.32.0`). Tokeira's activity bridge already derives the next dispatch and the next
   timeout from `ActivityState` (`crates/tokeira-edge/src/chasm_activity.rs:657-712,
   1648-1712`; `crates/tokeira-chasm-activity/src/timeouts.rs`). Storing the delay in
   `ActivityState` and moving the first-attempt base from `scheduled_time` to
   First_Dispatch_Time gives the same deadlines with no new task kind.
3. **The pause request id lives in kernel state.** `1.32.0` keeps it in the mutable
   state's `ActivityInfo.PauseInfo` (`service/history/workflow/activity.go:245-276 @
   v1.32.0`). Tokeira keeps it on the kernel's activity record, so the comparison is a
   deterministic kernel decision (`AGENTS.md` §2). The runtime's per-run request
   dedupe stops recording pause request ids, because `1.32.0` has no such table for
   pause: a reused id after an unpause pauses again.
4. **No operator-command or batch gate exists in Tokeira.** `1.32.0` reads two
   namespace settings that default off. Tokeira adopts no dynamic configuration, so
   the refusals are constant code paths and the matching capabilities are constant
   `false`. For the same reason, one server-wide setting,
   `policy.compatibility.enable_standalone_activities`, controls standalone
   activities and delayed starts in every namespace. `1.32.0` reads
   `activity.enableStandalone` and `activity.startDelayEnabled` per namespace
   and defaults both to `true` (`chasm/lib/activity/config.go:11-15,31-35` and
   `chasm/lib/activity/frontend.go:97-100,383-388 @ v1.32.0`).

### Where this touches the three guarded areas

- **Kernel (`AGENTS.md` §2).** Four pure changes use existing commands and
  transitions and need no I/O.
  1. The schedule-activity timeout message matches the validator's text.
  2. The activity record holds `pause_request_id`, which `apply_pause_activity`
     compares in place of recording a `RequestDedupeOp`.
  3. Reset clears a pause on a started activity when `keep_paused` is false.
  4. An options update that selects a retry subfield validates the merged policy
     for every selected activity before the transition can commit.
- **History is authority (`AGENTS.md` §3).** Every state change still commits through
  the run's or the execution's transition; dispatch and visibility stay derived.
- **Storage (`crates/tokeira-storage/AGENTS.md`).** No migration. `ActivityState` is
  prost-encoded and gains optional fields 41–45 (`start_delay_nanos`, `sdk_name`,
  `sdk_version`, `retry_state`, `attempt_failure_payload`), which old rows decode as
  absent. An explicit zero
  delay is stored and described as `0s`; an absent one is described as unset. The run's
  state is positional postcard, where a new field on the kernel activity record would
  leave every stored run unreadable, whatever its serde attributes
  (`crates/tokeira-storage/src/codec.rs:3-40`). So `pause_request_id` is
  `#[serde(skip)]` on the record and is stored in a new state-extension section, a
  frozen postcard list of `(activity_id, pause_request_id)` for the paused activities
  that have a non-empty id. This follows the codec's rule for sections: a reader
  that doesn't know the section treats every pause as having no request id, which is
  how every release before the id behaves, and a stored run without the section reads
  the same way. The envelope version does not change. The activity's visibility row
  fills the existing `execution_time` column, which workflow rows already use. While a store in use is upgraded, a node of release 0.9.1 ignores the section and never writes such a run, because the run's shard has moved to this release (`.kiro/specs/online-upgrades/`), so no id is lost. The pause request id adds nothing to a history batch, so the umbrella's § Stored history across the delta specs does not apply to it.

## Components and Interfaces

### Defaults and the conformance switch (Requirements 1, 2)

- `CompatibilityConfig::default` and the serde default of
  `enable_standalone_activities` become `true`; `ActivityConfig::default` sets
  `enable_standalone: true`. Doc comments cite `chasm/lib/activity/config.go:11-15 @
  v1.32.0`. The config-validation rule that callbacks require standalone activities
  stays.
- The conformance consult site in `chasm_activity.rs:85-92` is unchanged: an override
  wins while set, and a cleared key falls back to the configured value, `true` by default.
  This alone makes the parity suite stable: a neighbour's cleanup can only restore
  `true`.
- `KEY_CLASSIFICATION` is unchanged. The four other activity keys stay unknown, so
  their bridge sets are refused and their cleanups are no-ops.
- The standalone RPCs check the switch after the interceptors admit the call, so an
  unknown namespace or a denied caller gets the same answer whatever the switch says.
  `RecordActivityTaskHeartbeat` checks it for a standalone task token, as the other
  worker calls do. The edge distinguishes empty task tokens from unreadable ones
  with either switch value. If the worker omits `namespace`, the token must
  supply the namespace for authorization, so both errors precede authorization
  (`common/rpc/interceptor/namespace_validator.go:38-40,111-155,324-353` and
  `service/frontend/fx.go:294-305 @ v1.32.0`).
  Workflow tokens use workflow admission regardless of the switch. The by-ID
  route uses the workflow id to distinguish the two paths
  (`service/frontend/workflow_handler.go:1445-1458,1517-1549 @ v1.32.0`).
- The Denominator row for `activity.enableStandalone` records the `1.32.0` default;
  the row for `frontend.enableBatchOperationsForStandaloneActivities` names this spec
  as owner.

### Start delay (Requirement 3)

- **Edge admission.** `start_activity_execution` validates `start_delay` first with
  the shared duration check (negative, mismatched signs, 100-year cap) and the text
  "invalid StartDelay: <reason>", then the existing option validation. It passes
  `start_delay_nanos` on `StartActivity`.
- **State.** `ActivityState.start_delay_nanos` (optional tag 41). `first_dispatch_nanos()` =
  `scheduled_time_nanos + start_delay_nanos`.
- **Dispatch.** The first attempt's dispatch entry is due at First_Dispatch_Time while
  `started_time_nanos == 0` and `attempt == 1`; retries keep their retry time. The
  dispatch queue already orders by due time (`dequeue_due`, `next_due_at`).
- **Restart.** The dispatch queue lives in memory, so a restart rebuilds it from
  state. Rebuild queues every pending dispatch entry at its due time, including those
  still ahead, rather than leaving a future entry to the periodic pass; a first
  attempt waiting for its delay, or a retry waiting for its backoff, is offered on time
  after a restart (requirements Requirement 3.11).
- **Timeouts.** `timeouts.rs` computes the first attempt's schedule-to-start deadline
  from First_Dispatch_Time and the schedule-to-close deadline from First_Dispatch_Time
  for every attempt; start-to-close and heartbeat are unchanged.
- **Describe.** `chasm_activity_info` sets `start_delay`, `execution_time =
  First_Dispatch_Time`, `expiration_time = First_Dispatch_Time + schedule_to_close`,
  and `next_attempt_schedule_time = First_Dispatch_Time` while the first attempt
  waits for it.
- **List.** The activity's visibility upsert writes `execution_time =
  First_Dispatch_Time`. `ActivityExecutionSummary` gains `execution_time`, mapped from
  the row, and `activity_execution_list_info_from_summary` emits it.
- **Capability.** `namespace_to_proto` sets `standalone_activity_start_delay` from the
  same effective switch it uses for `standalone_activities`.

### Start admission text and order (Requirement 4)

- The standalone validator's timeout message and the kernel's schedule-activity
  message become the `1.32.0` text (`chasm/lib/activity/validator.go:194-195 @
  v1.32.0`). The kernel message is the text of a workflow task failure; new failures
  record the new text and recorded history is never re-derived.
- A user-metadata check (400 / 20000 encoded bytes, `constants.go:3550-3558 @
  v1.32.0`) runs after the input-size check and before search attributes. The limits
  are constants: they are `1.32.0`'s defaults and Tokeira adopts no dynamic
  configuration.
- With callbacks off, a non-empty `completion_callbacks` is refused instead of
  dropped.

### Standalone start task-queue checks (Requirement 16)

`1.32.0` judges a standalone start's queue with the same function a client's workflow
start uses, `NormalizeAndValidateUserDefined` with no default name and no parent
queue (`chasm/lib/activity/validator.go:28-40`; `service/frontend/workflow_handler.go:645
@ v1.32.0`). Tokeira already mirrors that function for the workflow start, so the
standalone start reuses it rather than growing a second copy.

- **One check, at the edge, in `1.32.0`'s place.** `start_activity_execution` calls
  `translate::validate_user_task_queue` (made `pub(crate)`; today it is private to
  `crates/tokeira-edge/src/grpc/translate.rs:2971`) on `req.task_queue`. The handler's
  order becomes: the admission and bridge gates as today; the namespace resolution,
  moved up from after the input check; the start-delay check of Requirement 3.1; the
  task-queue check; then the request id and identity lengths and every check that
  follows them today. The call is gated on `bridge.is_enabled()`, like the request
  metadata and input checks, so a start with the switch off still answers "Standalone
  activity is disabled" whatever its queue.
- **The reserved-queue refusal joins the same call.** `validate_user_task_queue` ends
  with `reject_internal_per_ns_task_queue` (`translate.rs:1786`), after the length,
  prefix and sticky checks. The reserved check that `v132-lifecycle-fidelity` places
  in the standalone handler, between the request-metadata and input checks, is therefore removed, not kept beside this
  call: one call makes the whole sequence, and the length check precedes the reserved
  check as `task_queue_validator.go:74-85` requires.
- **The limit is the one constant both paths already share.** The helper checks
  against `translate::MAX_ID_LENGTH_LIMIT` (1000), the same value the bridge is
  built with (`DEFAULT_MAX_ID_LENGTH`, `crates/tokeira-engine/src/lib.rs:3181`) and
  `1.32.0`'s default `limit.maxIDLength`. Tokeira adopts no dynamic configuration, so
  no option is added; the edge's request-metadata check keeps reading the bridge's
  copy of the same number.
- **The activity validator keeps a guard, not a second opinion.**
  `validate_and_normalize` still refuses an empty queue, because the runtime's start
  executor calls it without the edge. Its test becomes `is_empty()` with the text
  "missing task queue name": with `trim()` it would refuse a name of spaces that the
  edge has just accepted, and `1.32.0` accepts it (`task_queue_validator.go:136-149`).
- **Nothing else moves.** No kernel change, no stored field, no history event: the
  refusal is answered before the activity exists.

### Operator RPCs (Requirements 5, 6)

Each of the four gRPC handlers in `grpc/workflow_service.rs` replaces its
Deferred_Stub and does, in order:

1. admission (`admit_request`) under the RPC's own action;
2. if `workflow_id` is empty: answer "Standalone activity is disabled" when the
   effective switch is off, otherwise "Standalone activity operator commands are
   disabled";
3. validate the request (`validate_activity_execution_request`, one function per RPC
   sharing the id, identity, run-id and request-id checks; an empty `request_id`
   becomes a new UUID);
4. build the Legacy_RPC proto request (`PauseActivityRequest`, `UnpauseActivityRequest`,
   `ResetActivityRequest`, `UpdateActivityOptionsRequest`) with the field mapping of
   `chasm/lib/activity/handler.go:381-391, 418-426, 454-466, 497-506 @ v1.32.0`, and
   call the existing `translate::*_to_edge` and `self.inner.*` path;
5. map the Legacy_RPC response; the options update returns its `activity_options`.

Step 4 reuses the existing translation and edge operations, so the Embedded_Path adds
no new edge DTO. The handlers do not touch `self.chasm_activity`, so they serve even
when the standalone bridge is absent.

### Workflow-activity pause, reset, unpause, update (Requirements 7–10)

- **Pause request id.** The kernel activity record gains `pause_request_id: String`.
  `apply_pause_activity`, for each selected activity: if paused and the ids are equal,
  skip it; if paused and they differ, reject the whole command with
  `Reject::ActivityAlreadyPaused`, mapped at the edge to `FAILED_PRECONDITION`
  "activity is already paused"; otherwise pause it and record the id (empty for a rule
  pause). Unpause and the reset unpause clear it. The command no longer pushes a
  `RequestDedupeOp`, for manual and rule pauses alike. Today `pause_activity_to_edge`
  drops the wire `request_id` (`grpc/translate.rs:7878-7895`); the edge's
  `PauseActivityRequest` and the kernel's `PauseActivityRequest` command each gain a
  `pause_request_id` that carries it as received (empty stays empty), apart from the
  `RequestContext` id the runtime uses for tracing.
- **All_Selectors.** `activity_control_target` maps `ActivityTarget::MatchAll` to
  `ActivityControlTarget::All`. The batch translator already produces `MatchAll` for
  the batch forms, so batches follow.
- **Reset.** The reset transition unpauses a paused activity when `keep_paused` is
  false before deciding whether to schedule; it schedules only an activity that is
  neither running nor paused.
- **Unpause timers.** The runtime derives activity timers from state; the
  implementation verifies that a timeout that fell due during the pause fires at
  unpause and adds a test.
- **Closed workflow.** The four operations answer `NOT_FOUND` "workflow execution
  already completed" for a closed run; the implementation verifies the existing
  mapping covers every one.
- **Options update.** The execution API defaults and validates a replacement
  selected by `retry_policy`, then checks each selected retry field on its own
  before forwarding the options to workflow history
  (`chasm/lib/activity/validator.go:612-641`, `chasm/lib/activity/handler.go:492-518 @ v1.32.0`).
  The legacy API forwards a replacement without these checks
  (`service/frontend/workflow_handler.go:7118-7154 @ v1.32.0`). For example, a
  policy with initial interval 10s, maximum 1s, coefficient 2 and three attempts
  fails on the execution API and succeeds on the legacy API with this mask.

  On either API a path beginning with `retryPolicy.` after mask normalization
  selects validation after the merge, even if the mask also names the whole policy
  (`common/util/proto.go:38-65`, `common/activityoptions/merge.go:77-122`,
  `service/history/api/updateactivityoptions/api.go:186-212 @ v1.32.0`).
  The command preserves whether the selected intervals have mixed signs.
  For example, converting 1s and −1ns to a single duration would lose the sign
  error, which the merged policy ignores only for a single attempt
  (`common/primitives/timestamp/duration.go:67-80`,
  `common/retrypolicy/retry_policy.go:109-122 @ v1.32.0`).
  The kernel checks the policy on the same activity record it updates. An earlier
  edge read could miss a concurrent change to the initial interval. The edge
  maps `Reject::InvalidActivityRetryPolicy` to `INVALID_ARGUMENT` with the exact
  validator message (`common/retrypolicy/retry_policy.go:103-140 @ v1.32.0`).

  A type or all-activities selector updates one workflow atomically. Temporal
  returns the first error from the loop and leaves the workflow action before
  persistence (`service/history/api/updateactivityoptions/api.go:56-88,157-168,254-271`,
  `service/history/api/update_workflow_util.go:70-74,112-114 @ v1.32.0`).
  The kernel discards the entire transition on error, including any earlier
  activity changes, dispatches and request record. For example, a 1s maximum
  that fits the first activity and falls below the second activity's 10s initial
  interval changes neither when both allow retries.
- **Pending activity info.** `DescribeWorkflowExecution` leaves
  `next_attempt_schedule_time` and `current_retry_interval` unset for a paused
  scheduled activity, and computes the interval from the two times otherwise.

### Describe and outcome fidelity (Requirement 15)

- `chasm_activity_info` returns `heartbeat_details` and `last_failure` only when the
  request asks for them.
- The start transition records the worker call's client-name and client-version
  headers on `ActivityState`; describe returns them.
- Each transition that closes the activity with a failure records its retry state on
  `ActivityState`; `ActivityExecutionOutcome.retry_state` reads it.
- The activity keeps two failures, as `1.32.0` keeps its outcome and its last attempt.
  `failure_payload` (tag 24) stays the outcome failure. The new optional
  `attempt_failure_payload` (tag 45) holds the last failed attempt's failure, written
  on every failed attempt. A start-to-close or heartbeat timeout followed by a retry
  writes the bare timeout failure there; one that ends the activity writes it with the
  last heartbeat's details and the prior attempt's failure as cause. A
  schedule-to-start or schedule-to-close timeout, and a timeout whose retry cannot fit
  before the schedule-to-close deadline, write their own outcome failure and leave the
  attempt failure as it was. Describe's `last_failure` reads the attempt failure; the
  outcome reads `failure_payload` and falls back to the attempt failure
  (`activity.go:2011-2022 @ v1.32.0`). A record written before tag 45 existed has none,
  and its `last_failure` reads `failure_payload` as before. An activity that was
  waiting to retry when the server was upgraded has no `failure_payload` either; it
  kept only the failure's message, and its attempt failure is a failure with that
  message, as describe returned it before. The first write of tag 45 to such a record
  starts from that failure (requirements Requirement 15.4–15.6).
- The bridge classifies the outer failure inside the fenced retry decision.
  It reads the exact application type or the canonical timeout type from the
  failure and checks the policy exclusions. A wrapper never inherits its cause's
  retry decision. The token RPC still requires application information for a
  supplied failure, while the by-ID RPC can report synthetic failures
  (`common/retrypolicy/retry_policy.go:21-63`,
  `chasm/lib/activity/activity.go:626-643` and
  `service/frontend/workflow_handler.go:1847-1853,2028-2033 @ v1.32.0`).
- A retry gives the cause all 4 KiB when the encoded failure exceeds 4 KiB.
  The runtime applies [the workflow activity rule](../v132-lifecycle-fidelity/requirements.md#requirement-26-the-cause-of-an-oversized-failure-gets-the-full-limit)
  after deciding to retry. The server failure adds its own bytes. For example,
  an empty application type and a 5 KiB ASCII message leave 4,088 message bytes
  in the cause. A closing attempt keeps the whole failure (Requirement 15.8,
  `chasm/lib/activity/activity.go:1374-1378,1396-1410 @ v1.32.0`).
- One helper at the gRPC edge gives both waiting calls their time
  (`activity_long_poll`). It takes the caller's deadline as it was when the call
  arrived, and `ActivityConfig` for the longest wait and the second that is left to the
  caller. No other place holds these two values. The engine's own wait has no end; the
  edge drops it when the time is up or the node stops.
- The commits of a node wake the calls that wait on that node, and no other. In `1.32.0`
  one node has the execution and all of its calls. Here every node can commit to every
  execution, so a waiting call also reads its execution every ten seconds. That is one
  read for each open call in ten seconds, whatever the size of the store. The first of
  these reads comes after five to ten seconds, drawn at random, so that calls which
  began together don't read together. If the store refuses such a read, the call waits
  on and reads again ten seconds later. If the read hangs and a commit of the node wakes
  the call, the call drops that read and reads again.

What this means for availability (Requirement 15.12–15.16):

- **A stop of a node** ends no call with an error and waits for none of these calls.
  Each gets the empty answer at once, and its client polls again on another node.
- **During the move to this release** an old node answers after 19 seconds as before.
  A client can go from one kind of node to the other between two polls.
- **Open calls:** a client that waits holds one call open, as before, for up to 29
  seconds instead of 19. The call holds a database connection only during its reads.
  While the store doesn't answer, such a read can last until the wait ends. Then more
  open calls than connections can hold all of the node's connections.
- **A proxy or load balancer that ends calls after 30 seconds or more** never ends one
  of these waits. A shorter limit has to be raised. One between 20 and 29 seconds did
  these waits no harm before. An idle worker's poll needs more, as before: it lasts up to
  60 seconds.

### Paused status (Requirement 11)

`activity_status_to_proto` gains `"Paused" => Proto::Paused`. The activity component
never writes `Paused`, because no transition leads there.

### Batch refusal (Requirement 12)

`translate/batch.rs` returns
`BatchTranslateError::InvalidArgument("The operation type *workflowservice.StartBatchOperationRequest_<Field> is not supported for this namespace")`
for the three standalone-activity operations. `1.32.0` checks only
`frontend.enableBatcher` before this refusal (`workflow_handler.go:5745-5761 @
v1.32.0`), and that setting defaults on (`common/dynamicconfig/constants.go:1130-1132
@ v1.32.0`); Tokeira has no batcher switch, so refusing in the translator, before any
other batch validation, gives the same order.

### Carried-over work (Requirement 13)

The property test and the three verification tasks of
`activity-executions-first-class` move here unchanged in substance (tasks 3.x).

### Remaining standalone surface

- Describe reads the approximate persisted execution size and total heartbeat
  count independently of payload disclosure. Count accepted heartbeat updates
  in the same transition as the details, including a failed response with
  details. Worker polls use the effective policy stored at start. See
  Requirements 15.9–15.11.
- Keep each request's links together under its request id. Check the execution
  limit against all stored entries and the entire incoming list inside the
  fenced update. Render the start response link from the resolved execution
  key and the request namespace. See Requirement 17.
- For by-ID replies use the current attempt. Preserve the attempt fence on
  polled tokens and allow completion before pickup only by ID. Validate the
  cancel request before accepting a cancellation. See Requirement 18.
- Decide a cancel or terminate request inside the fenced update, from the state that
  the update would change. An activity can close between the read and the write.
  The engine then refuses the write, and the bridge decides once more on the closed
  state. See Requirements 18.5–18.8.
- Record a cancel request and, where no worker holds the activity, its close in one
  update. The details are an encoded `Payloads`, as for a worker's cancellation, so
  Describe, Poll and both kinds of completion need no second path. The payload is
  written as Go's `encoding/json` writes a string: `<`, `>`, `&`, U+2028 and U+2029
  are escaped. See Requirement 18.6.
- Delete an open activity in two commits: the termination, then the removal. If the
  removal fails, so does the call, and its repeat deletes the closed activity. In
  `1.32.0` the task that deletes and the tasks that send the callbacks run side by side,
  so a callback that reads the activity too late is lost. Here the call waits between
  its two commits until the sender has read the activity for each callback, for one
  second at most, and not at all once the server stops. What the sender has read goes
  out, although the activity is gone by then. If the second is over first, the
  callbacks that weren't read are lost, and the Nexus operations that wait for them end
  at their own timeouts. That takes a store that is slower than a second, or more
  callbacks in line than it reads in one. Also lost is a callback whose address is
  busy, stopped or out of room, and one whose next attempt is due later. The call waits
  only for callbacks on its own server: if another server closed the activity a moment
  ago, that server's callbacks may read it too late. The time doesn't grow with stored
  data, and no other execution waits. See Requirements 18.10 and 18.11.
- Hand completion callbacks to a sender of the engine's own (`CallbackSender`,
  `crates/tokeira-runtime/src/chasm/callback_sender.rs`). The executor of the delivery
  task returns at once. The attempt runs in the background, in the engine's shutdown
  group, and commits its outcome through the held task as before. So no commit, timer
  pass or scan of the outboxes waits for a receiver. The senders of a workflow's
  callbacks and of its Nexus operations can't take these over: they work on runs, on
  shards that the node holds, and on rows of `run_operation`. The breaker is the same
  code with a set of its own. An address that is dead for both kinds of callback
  therefore gets more attempts than in `1.32.0`: at least six, and up to 100 if they are
  under way together.
  - *Nothing is lost.* The stored outbox stays the authority. A callback that the sender
    has no room for, or whose address is stopped, stays there, and the scan hands it
    over again. A scan begins every 30 seconds, and within about a second once there is
    room or the address has answered. It reads the latest run of every activity ID, one
    after another, so its length grows with the number of stored activities. An address
    that answers slowly and has more than 1,024 callbacks pending asks for one such scan
    after another, at most one a second.
  - *Nobody waits for a silent address.* 100 attempts to one address leave 150 places
    in its namespace and 400 in all, so a callback to another address waits for no
    place. When three addresses in one namespace are silent at once, they can take all
    of its 250 places. A fourth address there then waits for 11 seconds, until the
    breaker stops the three. The more addresses of one namespace fall silent at the
    same moment, the longer the others in it wait: 11 seconds for every 250 calls, so
    88 seconds behind a full line of 2,048. What doesn't fit in that line waits for a
    later scan. One busy namespace leaves half of everything free. If two or more fill
    all 500 places, others wait up to 11 seconds for each 500 calls ahead of them.
  - *Start.* A server that takes its shards itself hands nothing over before it has
    recorded its migrations, because an outcome is a write. A server with a controller
    hands over what it finds before it serves, and waits for none of it. Attempts begin
    once the server listens at its own callback address.
  - *Stop.* Nothing new begins, and an attempt that waits for an answer is given up. It
    would otherwise hold up the next owner of the store for up to 11 seconds. An
    attempt that has its answer commits it.
  - *Availability.* No start, stop, takeover, timeout or call waits for a receiver,
    whatever number of callbacks is stored. A start still reads the latest run of every
    activity ID once before it serves, with or without callbacks, and that time grows
    with stored data. `durable-deadlines-immediate-serving` replaces that scan.

    Callbacks to the server's own address can be late after a restart of the whole
    fleet. In a server with a controller such a callback fails with `UNAVAILABLE` while
    no server has the shard, and that counts against the address, as it does in `1.32.0`
    (`chasm/lib/callback/invocable_outbound.go:31-36 @ v1.32.0`) and for the callbacks
    of workflows. If six of them fail in a row, the namespace's callbacks to that
    address stop on this server for a minute, and go out with the next scan, up to 30
    seconds later. Callbacks to other addresses go on. See Requirement 20.
- Decide a start with an ID that was used before on the outcome of its latest run, not
  on the lifecycle that the engine stores for it. That lifecycle stays `Running` while
  a closed activity has callbacks to send, because it is what keeps the activity in the
  scan. The component therefore answers a start separately
  (`Lifecycle::lifecycle_for_start`, `crates/tokeira-chasm/src/component.rs`).
  - *The earlier run keeps its place in the scan.* The scan reads
    `chasm_current_execution`, which has one row for each ID, and that row names the
    latest run. The transaction that gives the ID to a new run also writes a row for
    the earlier one, if that has work left. The row has the same columns. It stands
    under the namespace `ffffffff-ffff-ffff-ffff-ffffffffffff`, its business ID is
    `<namespace id>/<run id>`, and the activity's own ID is in `request_id`. The server
    makes every namespace's ID itself: a random UUID of version 4 or, for `default`, the
    fixed one. The rows' namespace is neither. So no lookup finds such a row, whatever ID
    a caller chooses, and no answer or list shows it. The scan comes to these rows last,
    reads the run behind each like any other, and removes the row once the run has
    settled its callbacks or is gone. After a crash the next scan does it. The first scan
    of every start removes none, because that start may still be refused.
  - *A reserved archetype would not do.* A server of `0.9.1` that starts while the table
    names an archetype it doesn't know ends with an error
    (`crates/tokeira-engine/src/chasm_extensions.rs @ v0.9.1`).
  - *Everything that touches the table:*

    | Reader or writer | This release | `0.9.1` |
    |---|---|---|
    | A call that names an ID | Asks for a namespace, an archetype and an ID, so it never meets the row | The same |
    | A start | Writes the row in the transaction that takes the ID, and only for a run that isn't settled | Replaces no run until it is settled, and writes no such row |
    | The scan of the outboxes | Serves the run, or removes the row | Finds no run under the row's own name, and goes on |
    | The check of the archetypes at a start | Counts the row for its own archetype | The same |
    | The deletion of a run | Removes the row with the run | Removes the run and leaves the row, which the next scan of this release removes |
    | The deletion of a namespace | Deletes each run, and the row with it | Deletes no standalone activity and leaves the row |
    | The copy of the older pointer table | This release has none | Writes only IDs that have no row yet, and none of these |

    Listing and counting activities read the visibility store. The snapshot of the
    in-memory store holds no standalone activities.
  - *One row for each run.* Neither run refers to the other. So the deletion of one
    leaves the callbacks of the other alone, and ten quick restarts give ten rows, not
    a chain that each scan would have to follow. After each scan there are as many such
    rows as there are earlier runs with callbacks pending. `1.32.0` keeps a task in its
    queue for each of these callbacks.
  - *Components.* An activity that a component started counts as open for a start until
    the component has its outcome (Requirement 21.3). The scan runs the component's
    start again until then, and the start finds its activity by the latest run's request
    ID. With another run in between, it would start the activity a second time. `1.32.0`
    makes no such difference.
  - *Mixed releases.* While both releases serve, a server of `0.9.1` may still send those
    callbacks of an earlier run that it already knew. Its scan has put the run's next
    attempt among its timers, and nothing takes it out when the ID goes to another run
    (`crates/tokeira-runtime/src/chasm/rebuild.rs`,
    `crates/tokeira-runtime/src/chasm/sweeper.rs @ v0.9.1`). All others come only from
    servers of `1.32`. The attempts are fenced as before, so none is settled twice. On a
    server of `0.9.1` the ID stays taken until the latest run has settled its callbacks:
    a start is refused, or gets the closed run with `USE_EXISTING`. If `1.32` is
    withdrawn, the processes of `0.9.1` that start then don't know the callbacks of the
    earlier runs, and these wait until `1.32` is back.
  - *Availability.* A start waits for no callback. It reads one row more if the ID had a
    run before, and writes one more if that run has work left, whatever is stored. A scan
    reads one row and one run more for each such run. It removes the row of each run that
    is done in a commit of its own, one after another. So the first scan after a receiver
    has come back takes longer with the number of runs that it had held up, on every
    server. No call waits for a scan. See Requirement 21.
- Check a component's user metadata in the executor that starts the activity, after
  decoding and before the search attributes. A refusal is permanent unless the
  current run is the one that this start created. See Requirement 4.6.
- Emit metrics once for the committed transition. A separate change to the
  conformance fork maps the real counter deltas and timer observations with
  their tags. The test overrides for link count and queue breakdown do not
  add production settings. See Requirements 17.4 and 19.

Describe measures the stored execution at the same transition it returns.
Temporal sums each CHASM path and serialized node and includes buffered
events (`service/history/workflow/mutable_state_impl.go:575-579,2542-2548,7721-7728`
and `chasm/context.go:192-196 @ v1.32.0`). A standalone execution has no
buffered workflow events. Tokeira sums the path, encoded metadata and component
data of every node in that snapshot. For example, a describe that waits for
completion reports the size of the closed tree, including the result even
when the caller omits it from the response.

Each accepted checkpoint increments the durable total. For example, a
heartbeat followed by a failed attempt with empty but present details gives
two heartbeats. An omitted checkpoint leaves the previous details intact
(`chasm/lib/activity/activity.go:629-635,1714-1736 @ v1.32.0`). An attachment
retains its original list even when the same request arrives after close
(`chasm/lib/activity/activity.go:498-522 @ v1.32.0`).

Each retry of the fenced write checks the worker token against the attempt it
would change. For example, attempt zero addresses a running second attempt,
while a token for the first attempt fails. A nonzero stamp must match when
the started attempt also has a stamp (`chasm/lib/activity/activity.go:2040-2076
@ v1.32.0`). Tokeira puts the stamp at field 50000 on every polled standalone
token. Field 15 keeps the deployment target. Older readers skip the stamp,
and a missing stamp reads as zero.

Timers need the current namespace name after the request ends. The standalone
bridge and workflow scanner resolve it from the namespace ID after commit.
For example, two committed timeouts with a retry between them give two
task timeouts, one terminal timeout and one schedule-to-close observation.
A repeated scan of the same deadline adds nothing
(`chasm/lib/activity/activity_tasks.go:205-220,293-302` and
`service/history/timer_queue_active_task_executor.go:312-337 @ v1.32.0`).

## Data Models

| Item | Change | Compatibility |
|---|---|---|
| `tokeira_chasm_activity::ActivityState` | `#[prost(int64, optional, tag = "41")] start_delay_nanos`; optional tags 42–44 `sdk_name`, `sdk_version`, `retry_state`; `#[prost(bytes = "vec", optional, tag = "45")] attempt_failure_payload` | Additive prost fields; old rows decode as absent, and a record with no attempt failure reads its last failure from `failure_payload` as before |
| `tokeira_chasm_activity::ActivityState` | Protobuf fields 46 (heartbeat total) and 47 (request id and repeated encoded links) | Absent fields read as zero and no links. Readers unaware of these fields skip them and drop them on rewrite. |
| `tokeira_chasm_activity::ActivityState` | No new field for cancellation. Fields 26 (request id), 27 (reason) and 34 (identity) are as `0.9.1` writes them. Field 35 (canceled details) holds the reason where no worker held the activity. `0.9.1` leaves it empty there. | `0.9.1` reads field 35 as an encoded `Payloads` in every case, so it shows the reason too. |
| `chasm_current_execution` | A second kind of row, for a closed run that has lost its ID while it has callbacks pending. It stands under a namespace ID that no namespace has. No new table or column | `0.9.1` passes over it and removes none |
| Kernel activity record (`ActivityPauseInfo`) | `pause_request_id: String`, `#[serde(skip)]` | Positional layout unchanged; stored in a new state-extension section with a frozen payload layout; a run without the section reads `""` |
| Edge and kernel `PauseActivityRequest` | `pause_request_id: String` | In-memory types only |
| `ActivityExecutionSummary` | `execution_time: Option<OffsetDateTime>` | In-memory type only |
| `StartActivity` | `start_delay_nanos: i64` | In-memory type only |
| `Reject` | `ActivityAlreadyPaused` variant | In-memory type only |

## Correctness Properties

*A property is a characteristic that holds across all valid executions — the bridge
between the specification and a machine-checkable guarantee.*

### Property 1: Start-delay deadlines

*For any* schedule time `s`, delay `d ≥ 0`, timeouts, and attempt history, the first
attempt is not dispatchable before `s + d`; its schedule-to-start deadline is
`s + d + schedule_to_start`; the schedule-to-close deadline and `expiration_time` are
`s + d + schedule_to_close`; `execution_time` is `s + d`; and a retry attempt's
dispatch time equals the time it would have with `d = 0`.

**Validates: Requirements 3.2, 3.3, 3.4, 3.5, 3.6, 3.7, 3.8**

### Property 2: Start-delay admission

*For any* `Duration { seconds, nanos }`, the start is refused with "invalid
StartDelay: negative duration" exactly when the value is negative with matching
signs, with "…different signs" exactly when the signs differ, and otherwise accepted
with the value capped at 100 years; the refusal comes before every other option
check.

**Validates: Requirement 3.1**

### Property 3: The standalone path refuses without looking

*For any* Operator_RPC request with an empty `workflow_id` and any other field values,
the answer is "Standalone activity is disabled" when the effective switch is off and
"Standalone activity operator commands are disabled" when it is on, and no state
changes.

**Validates: Requirements 5.1, 5.2, 5.3, 5.4**

### Property 4: Embedded path validation order

*For any* Embedded_Path request, the answer is the first failing check of
Requirement 6.1 in its listed order, with its exact text, or the request is forwarded.

**Validates: Requirement 6.1**

### Property 5: Embedded path equals the legacy RPC

*For any* run with pending activities and any valid Embedded_Path request, the run
state and the answer after the Operator_RPC equal the run state and the answer after
the Legacy_RPC built by the field mapping of Requirement 6.3.

**Validates: Requirements 6.2, 6.3, 6.4**

### Property 6: Pause request-id idempotency

*For any* sequence of pauses (each with a request id, possibly empty), unpauses and
resets on one activity, the outcome of each pause equals the reference model: not
paused → pause and remember the id; paused with the same id → no change, success;
paused with another id → `FAILED_PRECONDITION`, no change; unpause or unpausing reset
→ forget the id.

**Validates: Requirements 7.1, 7.2, 7.3, 7.6, 7.7**

### Property 7: All selectors select every pending activity

*For any* run, an All_Selector selects exactly the run's pending activities, and an
empty set answers `NOT_FOUND`.

**Validates: Requirements 8.1, 8.2**

### Property 8: Reset unpause matrix

*For any* activity state in {scheduled, started} × {paused, not paused} and any
`keep_paused`, after a reset the activity is paused exactly when it was paused and
`keep_paused` is true, and a new attempt is scheduled exactly when it was not started
and is not paused afterwards.

**Validates: Requirements 9.1, 9.2**

### Property 9: Batch refusal

*For any* `StartBatchOperation` carrying one of the three standalone-activity
operations and any query, job id and reason, with the batcher on, the answer is the
Requirement 12.1 text naming that operation.

**Validates: Requirements 12.1, 12.2, 12.3**

### Property 10: The switch under overrides

*For any* sequence of set and clear operations on `activity.enableStandalone`
interleaved with reads, each read returns the value of the latest set not followed by
a clear, or the configured value.

**Validates: Requirements 2.1, 2.2, 2.3**

### Property 11: Current run never tears

*For any* interleaving of concurrent starts of one activity id under any reuse and
conflict policies, the current-run pointer names a run whose node exists, and a
lookup without a run id returns the most recent run.

**Validates: Requirement 13.1**

### Property 12: Retry policy updates and pending retry fields

*For any* workflow activity update, the execution API checks a defaulted
replacement and the individually selected fields before forwarding. A bare
`retry_policy` on the legacy API skips validation. On either API, selecting a
retry subfield commits the update only if every merged policy passes validation.
For example, a positive maximum below one selected activity's initial interval
rejects the entire update unless that activity allows only one attempt
(`chasm/lib/activity/validator.go:612-641`, `service/frontend/workflow_handler.go:7118-7154`,
`service/history/api/updateactivityoptions/api.go:157-168,204-212`,
`common/util/proto.go:50-65`, `common/retrypolicy/retry_policy.go:103-140 @ v1.32.0`).

*For any* scheduled workflow activity with a retry policy, `next_attempt_schedule_time`
and `current_retry_interval` are unset when it is paused or its retry time has
passed, and otherwise equal the retry time and the retry time minus the last attempt's
completion time.

**Validates: Requirements 10.1, 10.2, 10.3**

### Property 13: Describe returns what was asked for

*For any* activity with heartbeat details and a last failure, and any values of
`include_heartbeat_details` and `include_last_failure`, describe returns the heartbeat
details exactly when the first is true and the last failure exactly when the second
is true.

**Validates: Requirement 15.1**

### Property 14: The pause request id survives a store round trip

*For any* run state whose activities carry any mix of paused and unpaused states and
pause request ids, encoding and decoding the hot state returns the same ids, and the
same state encoded without the section decodes every id as `""`.

**Validates: Requirements 7.1, 7.2, 7.6**

### Property 15: Standalone task-queue check order

*For any* standalone start whose `task_queue` is absent, has an empty name, a name of
any length up to 1100 bytes built from ordinary characters, the `/_sys/` prefix or a
reserved per-namespace prefix, with any kind and normal name, and whose request id,
activity id and input are each valid or faulty, the answer is the first fault in
Requirement 16's order with its exact text, and a start with no fault is admitted.

**Validates: Requirements 16.1, 16.2, 16.3, 16.4, 16.5, 16.6, 16.7**

### Property 16: Timeout outcomes

*For any* timeout type, prior attempt failure (present or absent), last heartbeat
details (present or absent) and retry decision (a retry follows; no retry; a retry that
cannot fit before the schedule-to-close deadline), describe's `last_failure` and the
outcome failure, or the absence of an outcome while a retry is pending, are the ones
requirements Requirement 15.4–15.6 state: type, message, heartbeat details and cause.

**Validates: Requirements 15.4, 15.5, 15.6**

### Property 17: Worker failure retryability

*For any* admitted failure kind, timeout type, retry flag, application delay
and list of excluded types, the encoded failure and policy give the decision
of `IsRetryableFailure`. Only a retryable application failure can supply a
delay override (`common/retrypolicy/retry_policy.go:27-63` and
`chasm/lib/activity/activity.go:637-643 @ v1.32.0`).

**Validates: Requirements 15.7**

### Property 18: Heartbeat routing

*For any* workflow, standalone or malformed heartbeat token, only a standalone
token can make the switch change the result. Workflow tokens are accepted for
a live attempt. Empty and unreadable tokens receive the corresponding
`INVALID_ARGUMENT` message from the namespace validator
(`common/rpc/interceptor/namespace_validator.go:38-40,324-353` and
`service/frontend/workflow_handler.go:1445-1458 @ v1.32.0`).

**Validates: Requirements 1.8, 1.9, 1.10**

### Property 19: The scan finds every run with work left

*For any* sequence of starts, closes and deletions of the runs of two IDs, and of scans
in between, the scan finds exactly the latest run of each ID, closed or not, and the
earlier runs that still had work when they lost it, without those that a scan has since
found closed or that were deleted.

**Validates: Requirement 21.2**

## Testing Strategy

- Property tests use `proptest` beside the code they exercise: Properties 1, 2 and
  11 in `tokeira-chasm-activity` and `tokeira-edge`; 3, 4, 5, 9, 10, 13 and 15–18 in
  `tokeira-edge`; 6, 7, 8 and 12 in `tokeira-kernel` (pure models, no I/O); 14 and 19
  in `tokeira-storage`. Each
  carries `// Feature: v132-standalone-activities, Property N: <title>`.
- Example tests pin the exact texts of Requirements 4, 5, 6.1, 7.2, 12.1 and 16.
- Corpus checkpoints run on Conformance_Branch against `tokeirad --features
  conformance`, three times each.
