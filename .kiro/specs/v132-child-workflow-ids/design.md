# How a parent distinguishes children with the same workflow ID

## Overview

The parent identifies a child by the event that requested it. The target
decides whether the workflow ID is available. For example, if the run
started for event 7 finishes before the parent hears about it, event 12
can already start a new run of that ID under `ALLOW_DUPLICATE`. A late
completion for 7 leaves 12 alone.

The [requirements and field policy](requirements.md) use Temporal API
v1.63.5. The behavioural references below are to Temporal server v1.32.0.
Tokeira's run log owns every decision. An outbound row can always be
checked against its source.

## Dependencies and non-goals

- [Command validation](../v132-visibility-query-converter/design.md)
  determines which command error wins. [Kernel child workflows](../kernel-child-workflows/design.md)
  owns the pure transitions.
- [Outbound recovery](../outbound-dispatch-recovery/design.md) owns
  fencing, target verification, first-task gates, retention and close
  intents. Keep one delivery path for local and remote targets.
- `.kiro/specs/online-upgrades/design.md` moves the shards of a store in
  use from nodes of release 0.9.1 to nodes of this release. It says what
  0.9.1 makes of a run that this release wrote.
- No feature switch, SQL migration, bulk rewrite, new queue, target
  reservation or compatibility claim is needed.

## Architecture

```mermaid
flowchart TD
    Command[Complete workflow task] --> Apply[Validate and apply in the parent lane]
    Apply --> Commit[Commit parent history and pending entries]
    Commit --> Reply[Return completion]
    Commit --> Row[Derive a start per unanswered initiation]
    Row --> Worker[Bounded outbound worker]
    Worker --> Verify{Verified result or reset reconnection?}
    Verify -->|Yes| Answer[Confirm that initiation on the open parent]
    Verify -->|No| Target[Resolve target and apply reuse policy]
    Target -->|Transient or uncertain| Row
    Target -->|Created or refused| Answer
    Answer -->|Started| Release[Verify and release the child first task]
    Target -->|Incumbent closes| Result[Deliver result for incumbent initiation]
    Result --> Parent[Append or buffer on the matching parent]
    Answer --> Parent
    Commit --> Close[Parent closes]
    Close --> Copy[Freeze the five fields for each pending initiation]
    Copy --> Describe[Describe the closed parent]
    Close --> Intents[Derive close intents from prior state and events]
```

### Components and interfaces

Paths in this section are relative to `crates/`. Each row gives the
selection rule when events 7 and 12 both request `invoice`.

| Consumer | Selection and effect |
|---|---|
| `tokeira-kernel/src/kernel.rs`, `apply_workflow_command` | Validate each command in order. Insert 7 and 12 independently. Emit each start with its own initiation. Keep a completion-local set of successfully initiated workflow IDs for later cancels. Never use it for child admission or signals. |
| Pending limit, resettable check and recovery index | Count `children.len()`, including both entries. Test emptiness for reset-point eligibility and recovery. A buffered terminal answer already applied to state frees one place. A pending start awaiting delivery still counts. |
| `apply_child_start_confirmed` | `pending_child<'a>(state: &'a WorkflowState, id: i64, workflow: &WorkflowId) -> Option<&'a ChildWorkflowState>` selects by initiation and verifies the ID. Success updates only 12 and its release. Failure removes only 12. Repeated success for the same run is a no-op. |
| `apply_child_resolved` | `ChildResolvedV2` selects `identity.parent_initiated_event`. Verify namespace, workflow ID, first run, actual final run and applicable prepared identity. Reject a conflicting result before changing state. The internal `ChildResolved` form without identity is usable only for an unambiguous single match. Production delivery uses V2. |
| `append_external`, `flush_buffered` and inline task delivery | Buffer answers while a task runs, including a task returned inline. Backfill the Started ID of the entry, its release and each terminal link by initiation. Deliver the flushed history once to the next task, including an inline response. |
| `apply_replayed_event`, `replay_reset_prefix` and `prepare_reset_fork` | Insert by initiation for both initiation event variants. Started updates its own entry. Start failure and all terminal variants remove that entry. No waiting list, promotion, deferred rejection, `refused_child_starts` or artificial failure after scheduling. |
| `tokeira-storage/src/outbound.rs`, `derive_operations` and `outbound_upgrade.rs` | Derive a start for each unstarted entry of an open run. Key seeds, repairs, verified adoption and releases by initiation. Validate legacy relationships separately for 7 and 12. A missing original policy needs checked repair. |
| `tokeira-runtime/src/publisher/outbound/{child,delivery,close}.rs` | Use the operation's initiating event for start, confirmation and release. Use the result intent's parent initiation in both publisher and destination checks. After apply, test that this key disappeared. Another pending `invoice` does not require redelivery. |
| `publisher/outbound/external.rs` and `delivery.rs` | Use the cancel or signal's own initiation to recover its target. Select the explicit run or current execution. Never take the first or last pending child. |
| `apply_parent_close_policy` and storage's close fold | Visit each active initiation in order. Fold the before-image and this transition's child events by event ID and links before assigning intent ordinals. An initiation and close in one completion can be absent from both active maps. |
| `tokeira-engine/src/lib.rs:5985-6020,6174-6187` and `tokeira-edge/src/grpc/translate.rs:5812-5822` | Select the open run's active entries or the closed run's [Describe rows](#describe-after-close). Fill `PendingChildDescription.workflow_type` from the entry. Return two rows even with identical workflow and run IDs. Compare responses by initiated ID because Temporal iterates a map. |
| Test helpers | Mirror the type in `tokeira-edge/tests/grpc_new_endpoints.rs:216-229`. In `tokeira-runtime/src/outbound/fan_out_measurement.rs:60-82` count Started events by initiation and verify each (workflow, run) pair. A workflow-ID map would hide a second start. |

Admission and counting follow
`service/history/api/respondworkflowtaskcompleted/workflow_task_completed_handler.go:993-1008,1243-1263,1282-1296 @ v1.32.0`,
`service/history/api/respondworkflowtaskcompleted/workflow_size_checker.go:107-113,151-157 @ v1.32.0`,
`service/history/api/command_attr_validator.go:263-297,301-347 @ v1.32.0`
and `service/history/workflow/mutable_state_impl.go:2356-2365,4107-4111,6351-6413 @ v1.32.0`.
Thus a limit of two admits 7 and 12 but refuses a third. A later
cancel of `invoice` in that completion fails even with a run ID or
child-only false. A cancel before the starts or in another completion
passes this particular check. Describe copies all five fields from each
entry (`service/history/api/describeworkflow/api.go:191-224 @ v1.32.0`).

## Start decision

A distinct initiation has its own request ID. Retrying that request
checks for the already created run first. Temporal passes the initiated
reuse policy and conflict `FAIL` through the history starter. It maps
`TERMINATE_IF_RUNNING` to running conflict `TERMINATE_EXISTING` and
closed reuse `ALLOW_DUPLICATE`
(`service/history/transfer_queue_active_task_executor.go:1697-1738,1750-1760 @ v1.32.0`,
`service/history/handler.go:630-648 @ v1.32.0`,
`service/history/history_engine.go:415-434 @ v1.32.0`,
`service/history/api/startworkflow/api.go:119-124,339-372 @ v1.32.0`,
`service/history/api/workflow_id_dedup.go:260-272 @ v1.32.0`).

| Reuse policy of this initiation | No target | Running or created | Closed successfully | Failed, canceled, terminated or timed out |
|---|---|---|---|---|
| `UNSPECIFIED` or `ALLOW_DUPLICATE` | Start | Fail | Start | Start |
| `ALLOW_DUPLICATE_FAILED_ONLY` | Start | Fail | Fail | Start |
| `REJECT_DUPLICATE` | Start | Fail | Fail | Fail |
| `TERMINATE_IF_RUNNING` | Start | Replace | Start | Start |

The default close policy is terminate. Follow a successor to the
current execution before classifying the target. Only the four listed
failure statuses admit failed-only reuse
(`common/enums/defaults.go:7-11,47-51 @ v1.32.0`,
`service/history/api/workflow_id_dedup.go:48-76,98-105,123-138 @ v1.32.0`,
`service/history/consts/const.go:129-136 @ v1.32.0`).
A workflow ID in another namespace is an independent target.

- **Start** creates a child and confirms Started for this initiation.
- **Fail** maps AlreadyStarted to `WORKFLOW_ALREADY_EXISTS`. Missing
  namespace and invalid version override retain `NAMESPACE_NOT_FOUND`
  and `INVALID_VERSIONING_OVERRIDE` respectively. The parent records
  exactly one start failure for that initiation, with its own workflow
  ID and type. The failure's workflow-task-completed ID is zero
  (`service/history/transfer_queue_active_task_executor.go:939-957,1113-1141,1408-1431 @ v1.32.0`,
  `service/history/workflow/mutable_state_impl.go:6488-6520 @ v1.32.0`,
  `common/constants.go:13-14 @ v1.32.0`).
- **Replace** terminates the incumbent and creates a fresh chain. On
  the incumbent, `WorkflowExecutionTerminated` carries reason
  `TerminateIfRunning WorkflowIdReusePolicy`, one `json/plain` string
  payload `terminated by new runID: <replacement run ID>` and identity
  `history-service`. The parent's `ChildWorkflowExecutionTerminated`
  for the old initiation carries its own links. The new initiation
  receives Started, never an AlreadyStarted failure solely because the
  old entry exists (`service/history/api/workflow_id_dedup.go:207-234 @ v1.32.0`,
  `service/history/api/startworkflow/api.go:464-480,496-556 @ v1.32.0`,
  `common/payloads/payloads.go:12-19 @ v1.32.0`,
  `service/history/consts/const.go:13 @ v1.32.0`). The default converter
  encodes a string as JSON (`go.mod:71 @ v1.32.0`,
  `converter/default_data_converter.go:4-16`,
  `converter/composite_data_converter.go:84-101`,
  `converter/json_payload_converter.go:20-25,42-44` and
  `converter/metadata.go:11` in `go.temporal.io/sdk` v1.44.0).

**Replacement can be immediate.** For example, starting at 10.000 s and
replacing at 10.100 s succeeds. The interval defaults to one second,
but `history.enableWorkflowIdReuseStartTimeValidation` defaults to false.
The starter passes Go's zero time to both elapsed-time checks, so the
interval is already satisfied. Continue-as-new computes a separate
first-task backoff from the actual lifetime
(`common/dynamicconfig/constants.go:3066-3075 @ v1.32.0`,
`service/history/configs/config.go:818-819 @ v1.32.0`,
`service/history/api/startworkflow/api.go:447-453,466-480 @ v1.32.0`,
`service/history/api/workflow_id_dedup.go:140-162,183-204 @ v1.32.0`,
`service/history/workflow/mutable_state_impl.go:2868-2894 @ v1.32.0`).

### Delivery, retries and order

1. Commit the completion and derive `OperationKey { source_run, kind:
   ChildStart, initiating_event }`. The parent can return immediately.
   `publisher.rs:1620-1626` leaves volatile dispatch hints inert.
   `outbound/driver.rs` discovers the work independently.
2. `drive_child_start` reloads the open source and initiating event.
   Verify an existing creation before another attempt. For a fresh
   start commit a separate `ChildStartSeed` under the initiating event,
   including the chosen run ID, stable `child-start:<parent key>:<event>`
   request ID, root, inheritance and priority. A sequence conflict
   reloads the winning seed within the existing lane retry bound.
3. `child_start_request` builds the target request from that event and
   seed. `ChildStart` and `ChildReplace` revalidate the source operation,
   both ownership fences and the observed current pointer. Re-read on
   contention. Reuse `runtime/lifecycle.rs::replacement_termination`
   and the guarded replacement transaction. Verify the stored child,
   start request and parent link even after a successful or lost reply.
4. `confirm_child` submits a separate parent transition. A verified
   repeat cannot create another child. A matching committed Started
   authorizes the first task through `ParentChildStartRecorded`. A
   buffered Started must acquire a real event ID before that release.
   A terminal result uses the child's parent initiation, first run and
   final run. If it arrives first, record Started from the initiation
   and first run, then the outcome for the final run. Only the last
   member of a child chain reports completion
   (`service/history/transfer_queue_active_task_executor.go:413-416,450-464,1374-1405 @ v1.32.0`,
   `service/history/api/recordchildworkflowcompleted/api.go:103-160,175-202 @ v1.32.0`).
5. On a transient error, including a real `BUSY_WORKFLOW` or timeout,
   return the attempt to the driver. It releases the in-flight slot
   and schedules a bounded retry by operation incarnation. No sleeping
   in a lane, lock across target I/O, shard-wide queue or per-ID wait.
   Revalidate on rediscovery after a lost reply, ownership change or
   restart. Replacing the parent itself remains retryable without any
   effect until close. Once the source no longer derives this start,
   reconcile it as obsolete. Never add an answer to a closed parent
   (`common/util.go:302-321 @ v1.32.0`,
   `service/history/workflow/cache/cache.go:314-317,333-354 @ v1.32.0`,
   `service/history/transfer_queue_active_task_executor.go:824-844,864-916,1113-1141 @ v1.32.0`,
   `crates/tokeira-runtime/src/outbound/driver.rs:39-48,330-339,902-939,1243-1265`).

**Parent history order.** Temporal normally records initiation 12,
Started for 12, then termination for 7. Its transfer task holds the
parent lock through the start and recording Started. For two commands
in one completion, both initiations appear first. With ordinary conflict
handling, the winning Started normally precedes the other failure. A
lost reply can let that failure arrive first
(`service/history/transfer_queue_active_task_executor.go:824-830,1095-1166 @ v1.32.0`).

Tokeira lets independent deliveries commit in either order to keep the
parent responsive. Termination for 7 can precede Started for 12. Two
unstarted requests can race for the target. The first successful target
commit decides which one runs first. Each initiation precedes its own
answer, and each Started precedes its own terminal event. Within one
buffer flush, keep the normal stable ordering of outcomes after starts
and start failures. Preserve an existing task or schedule one when
runnable (`service/history/historybuilder/event_store.go:161-199,297-358,411-439,461-491 @ v1.32.0`,
`service/history/workflow/mutable_state_impl.go:8447-8457,8604-8619 @ v1.32.0`,
`service/history/transfer_queue_active_task_executor.go:1586-1610 @ v1.32.0`,
`service/history/workflow/util.go:53-69 @ v1.32.0`).

**Transaction size.** Temporal updates the incumbent and creates the
replacement together (`service/history/api/startworkflow/api.go:496-556 @ v1.32.0`).
Only a transaction-size refusal allows Tokeira's existing guarded
terminate and start in separate commits. DSQL cannot commit the pair
in that case. During the gap rediscovery rechecks the parent and current
pointer, resumes with the same seed and tolerates another contender.
A parent that closes in the gap gets no new start or answer.

## External cancels and signals

An external command addresses an execution. For example, if 7 started
run A and 12 replaced it with B, an unpinned signal goes to B. A
signal pinned to closed A fails. A cancel pinned to closed A succeeds
without changing B. A running unrelated replacement can receive an
ordinary signal, but fails the child-only check.

1. Pass `child_workflow_only` from both arms in `grpc/translate.rs` to
   `WorkflowCommand` and the initiating history event. Return it in
   `translate/history_serializer.rs` and round-trip command conversion.
   Replay and both delivery paths read the event by the external
   operation's initiation. Pending signal and cancel maps already carry
   these keys. Never infer the flag from pending children.
   Keep the cancel reason with the same initiation. For example, for a
   cancel with reason `invoice paid`, return that text in the sender's
   history and use it as the target's `WorkflowExecutionCancelRequested`
   cause. The receiving node reads the committed event on either route.
   A reason absent from a stored initiation means the empty string.
   A closed target or a repeated cancellation adds no event
   and cannot overwrite an earlier cause
   (`service/history/historybuilder/event_factory.go:588-594,623-635 @ v1.32.0`,
   `service/history/transfer_queue_active_task_executor.go:1620-1635 @ v1.32.0`,
   `service/history/api/requestcancelworkflow/api.go:46-53,73-85 @ v1.32.0`).
2. Resolve the target namespace, workflow ID and optional run ID.
   Preserve self-target rejection and check earlier delivery receipts.
   Recheck the selected execution at the destination. For an unpinned
   operation rediscover if the current pointer moved. Never fan out.
3. At the target's parent check compare the sender's workflow ID and
   run ID to the target's parent. Neither the child's initiation nor
   reset ancestry substitutes for the exact parent run. A mismatch
   gives NotFound. Map it back to the failed external event for this
   operation. A closed cancel succeeds before this check. A duplicate
   signal receipt also wins before the closed check. An otherwise new
   signal to a closed run fails.

See `service/history/historybuilder/event_factory.go:623-637,706-720 @ v1.32.0`,
`service/history/transfer_queue_active_task_executor.go:573-606,715-754,1620-1671 @ v1.32.0`,
`service/history/api/consistency_checker.go:187-191,228-272 @ v1.32.0`,
`service/history/api/requestcancelworkflow/api.go:27-86 @ v1.32.0`,
`service/history/api/signalworkflow/api.go:29-87 @ v1.32.0` and
`service/history/consts/const.go:50-57 @ v1.32.0`.

## Replay and reset

Replay inserts every initiation immediately. For example, if a task
starts 12 while 7's completion is buffered, replay can briefly hold
both. Flushing 7 removes only 7. A later failure for 12 removes only 12, even if both starts
were unanswered at the fork. Apply the
durable buffer exactly once when comparing to live state. Public
history alone cannot reconstruct undelivered seeds or unflushed events
(`service/history/workflow/mutable_state_rebuilder.go:388-449 @ v1.32.0`,
`service/history/workflow/mutable_state_impl.go:6386-6413,6451-6475,6514-6520,6562-6568,6617,6665,6711,6759 @ v1.32.0`).

### Reapply

Copy the prefix under the new parent run. Visit the eligible tail and
successor runs in order under the [reset exclusion rules](../v132-visibility-query-converter/design.md).
`lane.rs::collect_reset_reapply` filters the events. The kernel takes
the replayed state directly from `runtime/reset.rs` so each pending
initiation survives until its own answer.
Reapply a start failure to an unanswered initiation, Started to an
unstarted one and a terminal event to its started entry. Use the reset
run's own Started event ID, including when reapply has renumbered it.
A consumed answer cannot be applied twice. Preserve the event's
principal. Regenerate start work from each remaining unstarted entry
and restore proven releases separately. The reset schedules its normal
workflow task without waiting for delivery
(`service/history/ndc/state_rebuilder.go:137-143 @ v1.32.0`,
`service/history/workflow/task_refresher.go:501-538 @ v1.32.0`,
`service/history/ndc/workflow_resetter.go:179-203,801-824,867-875,1088-1102,1252-1346 @ v1.32.0`,
`service/history/workflow/mutable_state_impl.go:6488-6507,6533-6549 @ v1.32.0`).

A contradictory answer for a pending child fails the whole reset. For
example, the prefix contains initiation 7, the caller excludes the tail
that contains Started for 7, and termination flushes a buffered completion
for 7. The completion is eligible even though Started is absent. Reapply
also fails if 7 already has Started and a start failure arrives for 7.
An unknown initiation has no pending entry. Skip its answers, including
Started. Skip a repeated Started for an already started entry as well
(`service/history/ndc/workflow_resetter.go:179-203,730-734,1088-1102,1252-1346 @ v1.32.0`).

The internal message is `add-childworkflow-<action>-event operation failed`.
The action is `initiation-failed` for the start failure or `completed`,
`failed`, `canceled`, `terminated` or `timedout` for the terminal event
(`service/history/workflow/mutable_state_impl.go:6483-6496,6528-6541,6576-6589,6625-6638,6672-6685,6719-6732,9046-9050 @ v1.32.0`,
`common/log/tag/values.go:60-65 @ v1.32.0`). The client receives gRPC
`Internal` and `something went wrong, please retry (<hash>)`. The hash
is the eight lowercase hexadecimal digits of FarmHash Fingerprint32 of
`rpc error: code = Internal desc = ` followed by the internal message
(`service/frontend/fx.go:285-291 @ v1.32.0`,
`common/dynamicconfig/constants.go:864-868 @ v1.32.0`,
`common/rpc/interceptor/service_error_interceptor.go:54-63 @ v1.32.0`,
`common/rpc/interceptor/mask_internal_error.go:21,51-86 @ v1.32.0`,
`common/util.go:409-414 @ v1.32.0`).

A refusal changes no run, history, work or preparation. Temporal checks
reapply before persisting the workflow participants
(`service/history/ndc/workflow_resetter.go:233-268 @ v1.32.0`). Temporal
can allocate history branch metadata before reapply
(`service/history/ndc/workflow_resetter.go:513-523,673-696 @ v1.32.0`,
`common/persistence/history_manager.go:97-125 @ v1.32.0`,
`common/persistence/sql/history_store.go:310-319 @ v1.32.0`). Tokeira
builds the fork in memory, so it needs no such write. Validate it before
retiring even an interrupted preparation for the same request.

A second reset can copy the first reset's failed workflow task. This
event fails the task and leaves the new run open. The legacy base close
has no fork version. The reset successor records a fork version, even
when it is zero (`service/history/workflow/mutable_state_rebuilder.go:289-300 @ v1.32.0`).

**Decision on cross-run reapply.** Temporal selects by initiated ID in
`service/history/ndc/workflow_resetter.go:1252-1346 @ v1.32.0`. Tokeira
also requires the workflow ID to match. Event numbers restart in each
run. A failure for `shipment` at 7 in a later run must not erase
`invoice` at 7 in the copied prefix. When 7 and 12 both name `invoice`,
only the event number selects between them.

### Reconnection and proof of delivery

`can_reconnect(parent, latest_child)` is separate from
`child_release_matches(parent, child, release)` in
`crates/tokeira-runtime/src/publisher/outbound/child.rs`.

- Only unanswered initiations **in the copied prefix** try reconnection.
  Use the fork boundary of this reset, including a reset of a reset.
  Compare the initiation to the last copied event, strictly before
  Tokeira's excluded fork event (`runtime/reset.rs:120-153`).
  A reset request ID alone cannot classify a later start.
  The reset publishes its prefix and reapply in one creation transition.
  Reapply adds no initiations. Thus a start in that transition is
  copied, even if a transient task left no reset failure marker.
  Compare the transition sequence for the initiation with the one
  for event 1. Expose a bounded
  `history_event_sequence(run: RunKey, event: i64) -> Result<Option<TransitionSeq>>`
  lookup on the repository and its wrappers. DSQL already selects the sequence
  in the one-batch lookup. Memory records it on every staged batch.
  Avoid loading a whole audit or scanning history for each child.
  Missing required history is a recovery error
  (`crates/tokeira-runtime/src/runtime/reset.rs:259-311`,
  `crates/tokeira-runtime/src/lane.rs:3646-3656`,
  `crates/tokeira-storage/src/dsql/run_repository/preparation/stage.rs:79-97,213`,
  `crates/tokeira-storage/src/dsql/run_repository/load.rs:123-129`,
  `crates/tokeira-storage/src/memory.rs:2861-2884`).
- Resolve the latest run in the child's namespace. It must name this
  parent workflow ID. Its recorded parent run must equal the reset
  run's original run or itself share that original run. **Do not
  compare initiation numbers here.** Reconnect under every policy
  even if the latest run is closed. Record Started with its chain's
  first run and this initiation's type and header. Absence or an
  unrelated parent leads to ordinary delivery. A transient read
  error retries. A fresh command after the fork uses its own policy.
- If both 7 and 12 reconnect to A, both can record Started for A.
  Only A's actual parent initiation may open its gate or receive its
  result. Verify the child-side gate, original parent relationship,
  first run and committed Started before authoring a release. A
  reconnection alone creates no second release, outcome or synthetic
  failure. Check for a committed creation before retrying a lost
  reply. If a verified reconnection supersedes an unused seed, retire
  that reservation in the same fenced confirmation so the result
  check uses the verified first run. Skip unrelated gates in
  `prepare_reset_child_releases` and in live confirmation,
  including on a further reset.

**Verification without a seed.** A result must come from the committed
terminal child. Match its parent run and initiation, namespace, workflow
ID, first run and final run to the result intent, terminal event and
pending entry, checking any recorded Started or seed against the first
run. Without either, the child's recorded parent link and chain supply
the proof. A matching workflow ID and event number alone cannot do so.
For each committed reset redirect, require the initiation in the copied
prefix at that hop using the creation transition check above. Keep the
cycle and redirect bounds. Check this both when publishing the result
and at its destination before filling in Started
(`crates/tokeira-runtime/src/publisher/outbound/close.rs:241-280`,
`crates/tokeira-runtime/src/publisher/outbound/delivery.rs:378-417`,
`crates/tokeira-kernel/src/kernel.rs:3100-3133`).

**Decision on redirected results.** If the reset run issues its own
`invoice` start at event 12 after the fork, Tokeira refuses a result
redirected from the base run's event 12 because it belongs to a different
initiation, while v1.32.0 accepts it for the unstarted entry when the
branch check passes, filling in Started from the result before checking
workflow ID and first run
(`service/history/api/recordchildworkflowcompleted/api.go:39-59,108-133,175-197 @ v1.32.0`,
`service/history/api/retry_util.go:20-52 @ v1.32.0`).
This keeps a late completion from consuming the new request.

Temporal supplies the prefix boundary and tests parent lineage at
`service/history/ndc/workflow_resetter.go:562-566,730-749,836-838,867-902 @ v1.32.0`
and `service/history/transfer_queue_active_task_executor.go:1045-1084,1179-1245,1374-1405 @ v1.32.0`.
The terminal sender carries the actual initiation and chain
(`service/history/transfer_queue_active_task_executor.go:450-464 @ v1.32.0`,
`service/history/api/recordchildworkflowcompleted/api.go:39-59,103-160 @ v1.32.0`).
Temporal can request the first task again on reconnection. Its scheduler
coalesces a repeated request (`service/history/api/scheduleworkflowtask/api.go:40-51 @ v1.32.0`).
Tokeira keeps the original gate proof because a durable release can be
retried after ownership changes and must never open another child's gate.

## Parent close

Apply policy independently on success, failure, cancellation, timeout,
termination and continue-as-new. For example, 7 can abandon A while 12
cancels B. If A has continued as new, use the current member of A's
chain. Never cancel B on A's behalf. After taking the entries, clear
the active map. A reset termination with a reset link suppresses
ordinary close work. A confirmed abandon can still owe first-task
release after ordinary close. An unconfirmed start cannot run merely
because the parent closed.

Temporal copies pending entries by initiation. It skips abandon and
addresses terminate or cancel by workflow ID with child-only true and
the stored first run when available
(`service/history/transfer_queue_active_task_executor.go:411-416,481-494,864-916,1866-1914,1933-1996,2034-2045 @ v1.32.0`,
`common/dynamicconfig/constants.go:2667-2671 @ v1.32.0`,
`service/history/api/terminateworkflow/api.go:28-64 @ v1.32.0`,
`service/history/api/requestcancelworkflow/api.go:27-70 @ v1.32.0`).

**Decision on close safety.** Tokeira honours each child's own policy.
Suppose initiation 7 started A for `invoice` with `ABANDON` and 12
requests `invoice` with `TERMINATE` but has no Started. On parent close,
v1.32.0 terminates A. Initiation 12 already sets `StartedWorkflowId`.
The terminate or cancel request targets the current execution with
`ChildWorkflowOnly` true and an empty `FirstExecutionRunId`, so A passes
the parent check
(`service/history/workflow/mutable_state_impl.go:6392-6406 @ v1.32.0`,
`service/history/transfer_queue_active_task_executor.go:1949-1966,1977-1992 @ v1.32.0`,
`service/history/api/terminateworkflow/api.go:51-65 @ v1.32.0`,
`service/history/api/requestcancelworkflow/api.go:55-70 @ v1.32.0`).
Tokeira leaves A running. To prevent a delayed intent for 12 from
overriding 7's `ABANDON`, the destination rechecks the current pointer,
actual parent run, initiation and first run. Use 12's committed seed
if creation outran confirmation. Retire the intent without acting if
there is no proof. This also keeps delivery after deletion safe
(`crates/tokeira-storage/src/outbound.rs:461-539,577-632`,
`crates/tokeira-runtime/src/publisher/outbound/close.rs:149-178`).

### Describe after close

Describe returns exactly the entries pending when that parent run
closed. In the example above it returns two rows, even after close work
retires. Temporal reads pending children for both open and closed runs
(`service/history/api/describeworkflow/api.go:191-224 @ v1.32.0`).

| `PendingChildExecutionInfo` field | Value at close | Event 7 | Event 12 |
|---|---|---|---|
| `workflow_id` | Workflow ID from the initiation | `invoice` | `invoice` |
| `run_id` | First run from Started, empty before Started even with a seed | `A` | `""` |
| `workflow_type_name` | Type from that initiation | `Bill` | `Rebill` |
| `initiated_id` | Initiated event ID | 7 | 12 |
| `parent_close_policy` | Effective policy for that initiation | `ABANDON` | `TERMINATE` |

The wire fields are in `proto/upstream/temporal/api/workflow/v1/message.proto:381-388`.
Initiation supplies four fields and Started supplies the run ID
(`service/history/workflow/mutable_state_impl.go:6386-6407,6451-6472 @ v1.32.0`).

At the open-to-closed transition, project the active entries in
initiation order into `WorkflowState.closed_children_for_describe` and
clear `children` in the same commit. Take the copy after applying child
events up to close, before consuming the active map. Include a child
initiated in the closing completion, exclude a child whose failure or
terminal answer has already applied, and keep unstarted and abandoned
entries. Do this even when reset suppresses close actions. A later
reset link or callback update preserves the copy. A successor starts
without one. Replay of a close derives the same rows from its own
prefix without consulting a stored copy
(`crates/tokeira-kernel/src/kernel.rs:5773-5794,10851-10874,10937-10970`,
`crates/tokeira-runtime/src/runtime/reset.rs:444-493`).

Only Describe consumes these rows. The codec transports them separately
from the active map. Recovery and delivery use active entries, outbound
metadata and surviving intents. Reset reads the history prefix. Close
policy uses the active entries and `derive_close_intents` reads the
pre-close state and transition events once. None of those paths reads
the copy or converts it back into a child, a seed, a release or an
intent. Retiring the last intent therefore leaves nothing to rediscover
even after restoring a snapshot
(`crates/tokeira-storage/src/recovery_index.rs:37-53`,
`crates/tokeira-storage/src/outbound.rs:327-337,433-469,577-626`,
`crates/tokeira-storage/src/memory.rs:987-1000`).

## Data models and upgrades

### State and snapshot

`WorkflowState.children: BTreeMap<i64, ChildWorkflowState>` uses the
positive initiated event ID. Each value already contains that ID,
workflow ID, namespace ID and name, workflow type, header, optional
first run and Started ID, and parent close policy. Leave that record
unchanged. Reuse policy comes from the initiation. A buffered Started
sentinel is valid only for the Started link. No permanent secondary
index is necessary.

Keep `closed_children_for_describe: Option<Vec<ChildAtClose>>` out of the
shared positional layout with `#[serde(skip)]`. Each `ChildAtClose`
contains only the [five Describe fields](#describe-after-close), in
wire field order, using the existing domain types and an optional run
ID. No namespace, header, seed or delivery metadata travels with it.
Bound the copy by the number of active entries at close. An open run
has no copy. A closing run records even an empty list so
Describe can distinguish a known empty result from a missing copy.
This saves a history scan when no children are pending. The list adds
a few bytes to every closed run, plus the rows themselves.
Every run that this release closes has section 18, because every close
keeps its Describe fields.

For a run that release 0.9.1 closed, without a copy, Describe alone folds the
selected run's committed child events through close by initiation. Read
in `HISTORY_READ_PAGE` pages and retain only the outstanding rows. Stop
at that run's close, fail on missing required history and never write
the result back. History through close is immutable. Describe runs off
the lane, holds no lane or shard (`crates/tokeira-engine/src/lib.rs:5985-6018`)
and stops at the request deadline. The 51,200-event cap
(`crates/tokeira-kernel/src/limits.rs:48`) fits in 50 pages of 1,024 events
(`crates/tokeira-storage/src/api.rs:1073,1483-1512`), for up to 51 page
reads if the closing batch fits on one more page. A larger closing batch
can add pages because the cap applies to writes that leave the run open
(`crates/tokeira-storage/src/growth.rs:41-54,76-86`). History size and
payload statistics still come from the state and stats read.

Use one checked serialization adapter on the children field. Postcard
encodes a map as a length and pairs. Write the same pairs
`(WorkflowId, ChildWorkflowState)` in order of workflow ID then
initiation. Read them as a sequence, inserting by the value's
initiation **before** any collection by workflow ID could discard a
pair. Validate ID agreement, positive unique initiations and ordering.
For unique workflow IDs these are precisely the frozen sorted map bytes.

A run's stored state keeps the `TKW4` envelope, which release 0.9.1 reads.
Its pairs hold only the oldest child of each workflow ID, so their bytes
always have the frozen form. `younger_children(state: &WorkflowState)`
gives the others. It looks at all active entries, including unstarted
children and different target namespaces. Use the existing pending count
to bound scratch space. Measurement and writing share one function that
divides a run into its positional state and its sections. A snapshot of
version 10 holds all pairs. Its selection asks one question of each run:
does it have a younger child or a Describe copy?

| Content at the write | Encoding and checks |
|---|---|
| Unique active workflow IDs and no Describe copy | Write neither section. The bytes are those of a run without this feature. Re-evaluate every write, including after a failure or removal. Replay overlap, seeds, old history and buffered answers alone never write a section. |
| Repeated active workflow ID | Keep the oldest child of each workflow ID in the pairs. Write the younger ones in section 19, `YOUNGER_CHILDREN_SECTION`, as a postcard `Vec<ChildWorkflowState>` in order of initiation. |
| Describe copy | Write section 18, `CHILDREN_AT_CLOSE_SECTION`, as a postcard `Vec<ChildAtClose>` in order of initiation, also for an empty list. |
| Read TKWS, TKW2, TKW3 or TKW4 | Decode the frozen pairs, verify each key and reject any repetition. Only TKW4 can have sections 18 and 19. Add their children and their copy after that check. Preserve legacy outbound preparation, receipts and extension checks. Never downgrade an in-memory duplicate by keeping one value. |
| Read the words `TKW5` and `TKW6` | Refuse them. Development builds wrote them and no release did. They are never used again, because a store may still hold them. |
| Any live or retained run has a repeated ID or a copy | Write version 10. Append the copy as a positional option to each version 9 run tuple. Keep the checked pair reader, history, audit, intents and mandatory framed extension. A retained run counts for what it holds, even after logical deletion. |
| Other snapshots | Preserve versions 8 and 9 and their readers. Check live and retained runs, buffered starts, revisions, builds, Nexus, both history copies and embedded intent versions exactly as `snapshot_version` does. Equal IDs in different parent runs alone never select 10. |

Reject a copy on an open run, a copy alongside active entries, or rows
with nonpositive, repeated or unordered initiated IDs. Reject a section
19 that is empty or unordered, or that holds a child without an older one
of its workflow ID. Never populate active entries from a copy. Keep
explicit version 9 branches in capture, restore, extension framing
and trailer tests. On restore validate all retained sources and reject
a version inconsistent with its contents before publishing a store.

Release 0.9.1 reads such a run and skips both sections. It sees one child
for each workflow ID. That has to be the oldest, whose result 0.9.1 may
have to deliver. If it saw a younger one instead, it would take that result
for obsolete and drop it
(`crates/tokeira-runtime/src/publisher/outbound/close.rs @ v0.9.1`). It
can't start a child that it doesn't see, and the sender tries again.
A rewrite by 0.9.1 would lose the sections. It never writes such a run,
because a run gets a section only on a shard that has moved to this release,
and such a shard never goes back. An older reader rejects snapshot 10 with
`SnapshotError::VersionMismatch` before decoding the body. See
`crates/tokeira-storage/src/codec.rs`, its module `older_view` and
`crates/tokeira-storage/src/memory.rs`.

The child map requires no change to persisted history. External commands
store the restriction and cancel reason in the initiating event. Postcard
has no field boundary where a reader could detect an appended string.
So the live events have these append-only kinds.

| Event | Tag | Fields after those of the ordinary initiation |
|---|---|---|
| Child-only signal | `0x47` | None. The tag means true. |
| Child-only cancel with empty reason | `0x48` | None. The tag means true. |
| Cancel with a nonempty reason | `0x49` | The child-only boolean followed by the reason string. |

A stored batch doesn't hold these kinds. It holds the ordinary initiation,
and beside it, in section 27, the flag and the reason (`External` in
`crates/tokeira-storage/src/codec/history_details.rs`). An unrestricted
signal or unrestricted cancel with no reason has no such detail and keeps
its bytes. The target's cancellation event already has a string for the
cause. No other event changes.
Include the variants in history sizes, replay, outbound
repair, both snapshot history copies and wire conversion. These
commands are never buffered (`service/history/historybuilder/event_store.go:319-336 @ v1.32.0`).
They require no new hot-state or pending-operation field. A true flag
or a nonempty reason selects at least snapshot 9 for either history copy.
A run with a repeated workflow ID or a Describe copy takes precedence for
snapshot 10. Release 0.9.1 reads the ordinary initiation, without the flag
and the reason. What the sender does about that is in
`.kiro/specs/online-upgrades/design.md`. 0.9.1 accepts only snapshot
8 and rejects 9 and 10 with `SnapshotError::VersionMismatch` before
reading the body (`crates/tokeira-storage/src/memory.rs:879-889,1004 @ v0.9.1`).

No SQL migration is needed. `run_operation` already conflicts on
`(source_run_key, kind, initiating_event_id)`. Seeds, release records
and terminal identities already include the initiation. Keep the
existing sorted close ordinals and bounded close batches
(`crates/tokeira-storage/src/dsql/run_repository/outbound.rs:314-335`,
`crates/tokeira-storage/src/outbound.rs:313-366,594-632`,
`crates/tokeira-kernel/src/outbound.rs:115-157`).

### While both releases serve

A store in use goes from release 0.9.1 to this release shard by shard
(`.kiro/specs/online-upgrades/design.md`). One node owns a shard at a
time, and a shard that has moved never goes back. This contract holds for
a run as soon as its shard has moved. No code asks which releases are
running, and the operator gives no command.

What happens to a second start of `invoice` while the first is pending
depends on who owns the two shards:

| Parent's shard | Child's shard | Second start |
|---|---|---|
| 0.9.1 | Either | 0.9.1 rejects the completion with `Reject::DuplicateChildWorkflowId` and records nothing of it (`crates/tokeira-kernel/src/kernel.rs:6295-6297 @ v0.9.1`). The workflow task is tried again. The next try after the move succeeds. |
| This release | This release | Accepted and delivered. |
| This release | 0.9.1 | Accepted. A failure under the [start decision](#start-decision) is recorded at once, because the sender decides it. A start or a replacement can wait for the child's shard to move. |

**Nothing is lost in the last case.** Suppose initiations 7 and 12 both
name `invoice` and a node of 0.9.1 owns the child's shard.

- That node reads the parent's run from the store and sees only 7, the
  oldest. It accepts and delivers work for 7 as before.
- It finds no operation for 12 in the run and answers `Obsolete`. For
  the sender that isn't the end of the work. Its own run still derives the
  operation, so it records no answer, finds the operation again and sends
  it again after a second (`crates/tokeira-runtime/src/outbound/driver.rs`).
  The parent and its other work go on.
- 12 has no result that 0.9.1 could drop, because 0.9.1 can't start it
  while 7 is pending. Once 7 has finished, 12 is the oldest child of its
  workflow ID and 0.9.1 sees it.

The kernel has one admission rule, with no choice for the caller. Replay
rebuilds the children from history, whichever release wrote it. A run that
0.9.1 wrote derives the same operation keys, so it needs no rewrite and no
extra scan when its shard moves.

The upgrade design's part on work between shards says what a node of 0.9.1
does with a cancel or a signal that carries a reason or is for children
only. After the upgrade's migrations are recorded, only a backup from
before it leads back to 0.9.1.

## Feature interactions

| Feature | Effect |
|---|---|
| Workflow pause | Accept external answers while paused. Coalesce the wakeup on resume. Avoid scheduling during pause (`service/history/workflow/util.go:53-69 @ v1.32.0`, `service/history/api/update_workflow_util.go:79-90 @ v1.32.0`). |
| Activity pause and reset | Activity identity, timers and pause state do not select children. Preserve their fields whatever sections the run has. |
| Sticky queues | Existing routing and sticky fallback select the worker. Both carry identical event links. |
| Transient and speculative tasks | Use the committed initiation ID after task materialization. An abandoned completion leaves no work to deliver. |
| Buffered events | Confirm or retire in state on receipt. Flush once, including inline delivery, with the real Started IDs. |
| Reset | Reapply by initiation, reconnect copied starts by lineage, fence each actual release and result. |
| Continue-as-new | The parent successor starts with an empty map. A child successor retains its original parent initiation and first run. Only its final run reports. |
| Closed runs | Describe keeps the entries pending at close. No late parent events. Close intents can outlive deletion. A reset redirect can deliver only to an open run that copied the original initiation. |

## Correctness properties

### Property 1: Admission and target outcomes

*For any* batches over a small pool of IDs, namespaces, limits and
target states, the committed initiations and per-initiation decisions
SHALL equal a reference model that counts each start, tracks IDs in
command order for cancels and evaluates the start table in target
commit order. Exercise every policy, every terminal status, zero age,
ages on both sides of one second and a closed target whose parent
answer is delayed. Replacement terminates only the selected incumbent
with the exact payload and identity.

**Validates: Requirements 1.1–1.6, 2.1–2.4, 3.1–3.2**

### Property 2: Replay agrees with delivery

*For any* interleaving of starts, confirmations, retries and the five
outcomes with inline and ordinary task boundaries, replay of each
committed prefix plus its durable buffer SHALL agree with live child
state and links. Compare the Describe copy of a close too,
even when empty. Compare derived work after restoring the same private
metadata. Check missing Started, mismatched identities, both event
orders, coalesced tasks and at most one verified release per initiation.

**Validates: Requirements 2.5, 3.1–3.9, 5.1, 6.8**

### Property 3: Reset preserves every pending initiation

*For any* fork and eligible tail, including later runs reusing event
numbers, reset SHALL equal an independent fold by initiation with the
workflow-ID check. A contradictory answer for a pending entry SHALL
refuse the entire fork. Unknown and repeated Started events SHALL have
no effect. Vary exclusions, buffered answers, lineage, missing
targets, target status, every reuse policy and unequal parent initiation
numbers. Every remaining unanswered start gets work. Two reconnections
to one chain never give the wrong initiation its release or outcome.
Redirect an unseeded result through one or more resets. Only a copy
of the original initiation at every hop can take the result. Reuse
both the event number and workflow ID after a fork to test refusal.

**Validates: Requirements 3.4, 3.8–3.9, 5.1–5.9**

### Property 4: Select the least required format

*For any* representable child map, Describe copy, order of insertion,
routing data, Nexus data, history, audit, intents and retained runs,
encoding and decoding SHALL preserve the state, measured length and
derived work. Compare unique maps without a copy with frozen bytes.
Check the exact section and snapshot predicates before and after
removal and close, including an empty copy, one row, repeated IDs
and a retained source as the only reason to select version 10. The frozen
reader of release 0.9.1 reads every encoded run, with the oldest child of
each workflow ID and no other. Frozen older readers refuse snapshot 10
before reading a body, even a truncated one. Reject malformed pairs or
sections and a mismatched version.

**Validates: Requirements 6.1–6.5, 6.8**

### Property 5: Targeting and close isolation

*For any* pending entries, types, policies and run chains, Describe of
the closed parent SHALL return exactly the five fields of every entry
pending at close. Compute the expected rows independently from child
events through close, comparing by initiation. Cross all six close paths
with unstarted, seeded, started and abandoned children. Include an
initiation in the closing completion and a result just before close.
After delivery, intent retirement, takeover and snapshot restore the
rows stay identical and no retired operation or intent reappears. Vary
only the copy and require identical derived work and reset behaviour.

Explicit and current cancels and signals with either child-only value
SHALL affect at most the selected execution. For any cancel reason,
including empty and non-ASCII text, the initiation and the target's
first cancellation cause SHALL agree with the command.
Exercise both routes and duplicate delivery. Each close intent can
affect only its proven chain, including after redelivery.

**Validates: Requirements 2.7, 4.1–4.11, 6.8**

### Property 6: Retry and upgrade safety

*For any* sequence of delivery failures, lost replies, parent closes,
ownership changes and shard moves, each attempt SHALL release its
slot and preserve one verified outcome or retryable operation until
obsolete. While one delivery is held, another parent command and
unrelated work on that shard can complete.

Let some child shards belong to an owner that reads the parent with
release 0.9.1's decoder and derives its work as 0.9.1 does. That owner
SHALL see the oldest pending child of each workflow ID and no other. Its
result for that child SHALL be recorded once. It SHALL start no younger
child, and each younger child SHALL start once its shard has moved or it
has become the oldest, exactly once. Replaying the same committed events
SHALL give identical child state, including the Describe copy derived
from the prefix, whichever releases own the shards. No accepted child is
lost on a restart.

**Validates: Requirements 2.5–2.7, 3.8, 6.6–6.10**

## Error handling

| Condition | Internal result | Visible result |
|---|---|---|
| Pending child ID repeated on a shard that release 0.9.1 still owns | 0.9.1's `Reject::DuplicateChildWorkflowId` before initiation | The completion fails. While the ID remains pending, the workflow task is tried again and fails, until the shard has moved. No other work on the parent or shard is held. |
| Start of a younger child sent to a node of release 0.9.1 | The peer answers `Obsolete` | None. The start stays pending and is sent again until the child's shard has moved or the older child has finished. |
| Invalid same-completion cancel or child limit | Command rejection with the corresponding workflow-task failure cause | No partial child effects. The task fails with the cause in the requirements. |
| Definitive conflict or reuse refusal | `ChildStartResult::Failed` | Start failure on this initiation. The completion that issued the start succeeds. |
| Missing or mismatched confirmation | `StaleChildConfirmation` for exactly one other candidate with that workflow ID, otherwise `UnknownChild` | No new history. Use a sole candidate only to report the expected ID. |
| Conflicting confirmation or outcome | `ChildStartAlreadyConfirmed` or `StaleChildResult` | No new history. Never guess between several entries on an outcome without identity. |
| Inconsistent child answer during reapply | `Reject::InconsistentResetChild` | Masked `Internal`. The reset makes no writes. |
| Redirect to a different initiation at the same event number | Obsolete child result | No Started or terminal event. The new initiation stays pending. |
| Child-only mismatch | Target NotFound | Failed cancel or signal for the external initiation. |
| Timeout, transient refusal or lost ownership | Retry or rediscover under a fresh fence | No synthetic child answer. Other work continues. |
| Missing required origin or malformed state | Recovery or format error naming the run | No guessed start or partial rewrite. Use a compatible reader and checked repair. |

## Testing strategy

Use `proptest` with at least 100 cases per property and an independent
oracle. Drive delivery with barriers, injected outcomes and a controlled
clock. Compare entire event links, map contents and derived rows after
reload. Include memory and DSQL contract tests for the same operation
keys and replacement races.

- In `crates/tokeira-kernel/tests/golden_tests.rs` rename and rewrite
  `a_start_for_a_pending_childs_workflow_id_fails_after_the_completion`,
  `terminate_if_running_still_fails_a_start_for_a_pending_childs_workflow_id`,
  `a_refused_start_beside_an_inline_task_fails_when_the_task_closes`,
  `reset_fails_a_refused_start_the_reapply_leaves_unanswered` and
  `reset_answers_two_refused_starts_for_one_workflow_id_independently`.
  Update `pending_child_ids_survive_duplicate_starts_and_reset`.
  Assert separate dispatches and apply each answer by initiation. Exercise
  reset before and after delivery. Retain the limit, same-task cancel,
  close, and cross-run mismatch checks. Extend
  `reset_reapplies_a_childs_events_only_to_the_child_they_name`,
  `replay_keeps_a_child_started_again_beside_its_holders_buffered_outcome`
  and `child_start_and_completion_buffered_together_flush_wired`.
- Rekey fixtures and assertions in `property_33_start_child_workflow_happy_path`,
  `child_confirmation_records_the_outcome_and_coalesces_tasks`,
  `child_start_confirmed_stale_fencing`,
  `property_40_child_resolved_removes_child`,
  `property_42_parent_close_policy_all_paths` and
  `child_terminal_identity_and_attributes_survive_buffering`.
- Extend runtime `child_start_survives_lost_publication`,
  `parent_close_checks_first_run_parent_and_initiation`,
  `reset_reconnects_child_and_retains_deleted_redirect_until_result`,
  `child_replacement_refusal_preserves_both_runs_and_unknown_reply_confirms_once`
  and `child_replacement_size_fallback_and_interrupted_terminate_resume`.
  Keep `duplicate_child_start_delivers_failed_confirmation_to_parent`
  for an independent incumbent. Exercise the real driver.
  `child_start.rs` is test-only (`crates/tokeira-runtime/src/lib.rs:33-34`).
- Update direct map assertions in `child_confirmation_is_idempotent`,
  `child_metadata_retries_sibling_commits_within_the_attempt`,
  `child_metadata_retry_adopts_the_committed_seed`,
  `child_first_task_waits_for_parent_confirmation` and
  `reset_excluding_all_keeps_buffered_child_completion_and_options_when_base_is_current`.
  Rekey the fixtures for `guarded_child_pair_notifies_both_histories_only_after_application`,
  `outbound_live_close_at_pending_child_limit_commits`,
  `outbound_live_child_start_refused_after_parent_close` and
  `child_release_live_survives_parent_deletion`. Keep the memory and
  DSQL fan-out tests for independently started children.
- Extend edge `property_pending_children_count_and_fields` through the
  engine. In storage extend `property_hot_state_blobs_round_trip_with_their_times`,
  `property_snapshot_malformed_input_refused`,
  `snapshot_9_run_layout_has_stable_bytes` and
  `retained_inherited_run_alone_selects_snapshot_9`. Test a retained run
  as the only one with a repeated ID or a copy, both history copies, true
  and false external flags and a previous reader that cannot reach the
  snapshot's body. Cover malformed sections 18 and 19, malformed Describe
  rows, an empty copy and a closed run without one. Verify a paged
  Describe of that run makes no writes and a stored copy needs no
  history read.

### Functional cases

No existing corpus outcome change is expected.
`TestChildWorkflowExecution_AlreadyRunning_RecordsFailedEvent` and
`TestChildWorkflowExecution_AlreadyRunning_TerminateIfRunningStartsNewChild`
start a separate incumbent and issue one child command
(`tests/child_workflow_test.go:961-1046,1048-1165 @ v1.32.0`).
Both pass in the [recorded results](../temporal-v1.32-compatibility/reference/outcomes-v1.32.0.json).
The fixed-ID cases `TestResetWithChild_WithChildID`,
`TestResetWithChild_WithChildID_WithRejectDuplicate`,
`TestResetWithChild_RunningChild_SetWID` and
`TestResetWithChild_RunningChild_SetWID_WithRejectDuplicate` explicitly
skip (`tests/workflow_reset_with_child_test.go:163-165,289-291,432-434,489-491 @ v1.32.0`).

Add three Tokeira tests through the workflow service.

1. `two_pending_starts_for_one_child_id` issues two starts with distinct
   types in one completion. Hold delivery to inspect both rows and
   prove the completion returned. Deliver the first, keep it running,
   then deliver the second. Require one Started and one
   `WORKFLOW_ALREADY_EXISTS` linked to the second initiation. Finish
   the first and check its own links.
2. `replace_pending_child_within_one_second` starts a child, waits for
   Started, advances a controlled clock by 100 ms and issues
   `TERMINATE_IF_RUNNING` from the same parent. Check the incumbent's
   exact termination, the replacement run and both parent links.
   Force each allowed order, lose a reply and verify one replacement.
   In a retry case inject a transient error, demonstrate unrelated
   progress, close the parent and verify no late answer.
3. `describe_closed_parent_keeps_pending_children` closes the parent
   with 7 started under `ABANDON` and 12 unconfirmed under `TERMINATE`.
   Pin Describe to the closed parent run. Compare all five fields for
   both rows with the [example](#describe-after-close), verify A keeps
   running and retire the unproven intent. Restore the store and check
   the same response, an empty active map and no recreated work.
