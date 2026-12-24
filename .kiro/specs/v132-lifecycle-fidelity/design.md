# Design Document: v132 Lifecycle Fidelity (D6)

## Overview

D6 closes the lifecycle and response-fidelity gaps between Temporal `1.31.0` and
`1.32.0` that the `v1.32.0` corpus baseline measured against an unchanged engine. It
is a set of narrow changes on top of features Tokeira already implements: threading
one stored value to three response paths, a continue-as-new command envelope and an
update command field, an admission counter, a once-only re-execution, link
population, an absence rule for empty maps, a feature gate with its validation
order, a handful of schedule rules, reset linkage, the update-with-start ladder and
its refusal order, and the update request as sent, on the worker's message and in
the update's history events.
Behaviour is derived from the server source at tag `v1.32.0`; wire shape from the vendored
`v1.63.5` protos, which already carry every field used here. Each phase below is one
Codex slice.

## Dependencies and Non-Goals

### Owning relationships

- The umbrella spec owns the pins, the fork branch, and the ledger; D6 amends two
  ledger dispositions (Requirement 18.2) and adds one registry skip (18.1).
- `kernel-pause-workflow`, `kernel-updates`, `runtime-update-lifecycle`,
  `edge-schedule-transport`, `workflow-reset`, `runtime-reset-replay-support`, and
  `edge-eager-dispatch` own the machinery; D6 changes their observable edges only.
- D5 owns the `__temporal_system` endpoint, signal-with-start from a workflow, and
  update completion callbacks; the corpus leaves that need them are D5's.
- D4 owns versioning-override semantics; D6 applies its deprecated-field describe
  rule (Requirement 16.5) and nothing else.
- D3 owns the visibility query converter; the schedule list filter in
  `tokeira-projection::filter` is a separate parser owned here.

### Non-goals

- Any new RPC, capability flip, or dynamic-config production surface. The two keys
  that become `Wired` are conformance-only overrides.
- Implementing update completion callbacks, signal-with-start from a workflow, or
  worker-command activity cancellation.
- Changing the kernel beyond the continue-as-new backoff (the
  `WorkflowCommand::ContinueAsNewWithBackoff` envelope and the pure functions that
  compute the successor's minimum delay) and the update callback check after the
  update limits (A6).
- The `TestHTTPAPIHeaders` assertion (expected until the claim flips).

## Architecture departures

- **One scheduler.** Tokeira uses one schedule record and one execution path.
  The same schedule must have the same describe and query results in every
  namespace. Temporal defaults to the workflow-backed scheduler
  (`common/dynamicconfig/constants.go:3159-3168 @ v1.32.0`). Tokeira uses its
  failure and timeout pause notes, including the failure message when present
  (`service/worker/scheduler/workflow.go:923-938 @ v1.32.0`). Temporal's CHASM
  notes name the status and workflow ID
  (`chasm/lib/scheduler/scheduler.go:667-676 @ v1.32.0`).
  - Tokeira uses the CHASM catchup rule so unset and nonpositive windows
    both select the default of 365 days. The workflow-backed scheduler clamps
    nonpositive windows to 10 seconds
    (`chasm/lib/scheduler/config.go:88-89`, `chasm/lib/scheduler/spec_processor.go:242-249`
    and `service/worker/scheduler/workflow.go:201-202,1333-1342 @ v1.32.0`).
  - Temporal's CHASM scheduler reports approximate execution size and exposes
    the next action time and running and buffered counts to query validation
    (`chasm/lib/scheduler/scheduler.go:745,1001-1026` and
    `service/frontend/workflow_handler.go:5158-5177 @ v1.32.0`). The workflow
    scheduler leaves size unset and has no mapper for those fields. Tokeira
    measures the stored schedule and exposes all three fields because the same
    record supplies them for every schedule.
- **Stable diagnostic spacing.** Temporal renders malformed schedule durations
  and undecodable search attributes with Go protobuf text
  (`service/frontend/workflow_handler.go:6908-6930` and
  `common/searchattribute/validator.go:155-160,174-180 @ v1.32.0`). That encoder
  can insert an extra space between fields (`internal/encoding/text/encode.go:227-242`
  in google.golang.org/protobuf v1.36.11). Tokeira uses one space so the same
  invalid input gives a reproducible diagnostic.
- **Payload bytes in JSON.** Temporal enables shorthand at the HTTP frontend
  (`service/frontend/protojson_marshaler.go:34-74 @ v1.32.0`). For an invalid
  UTF-8 message type the shorthand writer can leave a JSON string unfinished
  (`internal/temporalcommonv1/payload_json.go:164-178,196,366-381` and
  `internal/protojson/json/encode.go:91-98` in go.temporal.io/api v1.63.5).
  The [HTTP gateway](../edge-http-api-gateway/design.md) keeps that payload
  canonical so the response is valid JSON and retains every metadata byte.

## Architecture

Every change sits on an existing request path. The diagram marks where each
requirement lands; nothing new crosses the kernel boundary except the continue-as-new
backoff envelope and the update command's `callbacks_without_request_id`.

```mermaid
flowchart LR
    SDK[SDK / corpus] --> EDGE
    subgraph EDGE["tokeira-edge (translate + workflow_service)"]
        E1["R1 chain head on Start/SwS/AlreadyStarted"]
        E3["R3 multi-op: limit error shape, retry-once, running-leg link, StartDeduped status"]
        E19["R19/R20 worker update request and update events: the request as sent"]
        E45["R4/R5 update + signal links; links on events"]
        E6["R6 nil-map omission (serializer + describe)"]
        E9["R9 status truncation interceptor"]
        E10["R10 pause gate + length validation"]
        E13["R13 schedule validation order, list caps"]
        E16["R16 reset_run_id, deprecated override fields, batch post-reset"]
    end
    EDGE --> RT
    subgraph RT["tokeira-runtime"]
        R1["R1 StartWorkflowResult carries first_execution_run_id"]
        R3["R3 admission counter vs history.maxTotalUpdates; update-with-start ladder and refusal order"]
        R19["R19 update registry keeps the admitted request"]
        R5["R5 signal request-id infos (override-gated)"]
        R12["R12 manual actions; reconcile paused schedules"]
        R14["R14 schedule filter operators + schedule SAs"]
        R15["R15 pause-on-failure, catchup, state size, successor tracking"]
        R16r["R16 chain reapply; missing current"]
    end
    RT --> K
    subgraph K["tokeira-kernel (pure)"]
        K2["R2 ContinueAsNewWithBackoff"]
        K7["R7 callbacks without a request id refused after the update limits"]
        K20["R20 update events carry the admitted request and the worker's meta"]
    end
    RT --> P["tokeira-projection filter (R14)"]
```

## Components and Interfaces

### Phase A — execution lineage and response fidelity

**A1. Chain head on start paths (Req 1).** `crates/tokeira-runtime/src/runtime/mod.rs`
`StartWorkflowResult::{Started, UsedExisting, Deduped, Rejected}` and
`SignalWithStartResult` each gain `first_execution_run_id: RunId`, taken from the
resolved run's `state.first_execution_run_id.unwrap_or(run_id)`. The edge DTOs
(`crates/tokeira-edge/src/translate/mod.rs` start and signal-with-start responses,
`EdgeError::WorkflowStartRejected`) carry it; the three proto builders
(`grpc/translate.rs` start response, signal-with-start response, `grpc/errors.rs`
`workflow_already_started_status`) emit it together with `start_request_id`. The
runtime's multi-operation result (`MultiOperationResult`) carries the resolved run's
chain head too; the edge puts it on the start leg only when that leg started a run
(Req 1.8, A3). No kernel change: reset already forks the value (`kernel.rs:1435-1445`).

```rust
pub enum StartWorkflowResult {
    Started { run_id: RunId, first_execution_run_id: RunId, /* … */ },
    UsedExisting { run_id: RunId, first_execution_run_id: RunId, /* … */ },
    Deduped { run_id: RunId, first_execution_run_id: RunId, /* … */ },
    Rejected { run_id: RunId, first_execution_run_id: RunId, start_request_id: String, reason: StartRejectReason },
}
```

**A2. Continue-as-new backoff (Req 2).** When
`ContinueAsNewWorkflowExecutionCommandAttributes.backoff_start_interval` is set, the
edge sends `WorkflowCommand::ContinueAsNewWithBackoff { command, backoff }`
(`crates/tokeira-kernel/src/command.rs`), a separate command that wraps the
unchanged `ContinueAsNew`, so the existing command's positional encoding stays as
it was; without a backoff the edge sends `ContinueAsNew` alone. The kernel unwraps
the envelope and records the requested value unchanged in the continued-as-new
event (`service/history/historybuilder/event_factory.go:476-499 @ v1.32.0`). When
creating that event's successor, the runtime lane calls the pure kernel function
`continue_as_new_successor_backoff`. It measures the closing run's lifetime as
`1.32.0` does: from its execution time (the start plus the first workflow task's
delay) once that has passed, and from its start while the execution time is still
ahead, never negative (`continue_as_new_lifetime`). It then applies
`continue_as_new_min_backoff` to the requested value. The result becomes the
successor's `workflow_start_delay`
(`service/history/workflow/mutable_state_impl.go:2778-2794, 2868-2894 @ v1.32.0`).
Retry and cron successors go through the same function with the delay selected for
them.

**Continue-as-new timeouts (Req 28).** Resolve both timeouts when validating
the worker's command. For example, if a run has a 7-second task timeout,
omitting the task timeout keeps 7 seconds and explicitly sending 10 seconds
selects 10, subject to the run timeout. The edge preserves that distinction
with zero for an omitted task timeout and `None` for an omitted run timeout
(`proto/upstream/temporal/api/command/v1/message.proto:158-166`).

In `crates/tokeira-runtime/src/runtime/workflow_task.rs`,
`prepare_continue_as_new` loads the predecessor for versioning. Its
timeouts are fixed for that run, so a commit retry can reuse the resolved
command. For either form of the command, `resolve_continue_as_new_timeouts`
fills missing values from the run, caps the run by the chain's execution
duration and caps the task by both 120 seconds and the resulting run duration.
A positive execution limit also supplies the run timeout when neither
the command nor the run has one. With no limit, validation records a zero
duration for the close and the next start. The deadline stays absent
(`service/history/api/command_attr_validator.go:435-445` and
`service/history/api/create_workflow_util.go:362-395 @ v1.32.0`).

**Timeout presence in history.** An unlimited duration can be present or
absent. For example, a start with two explicit zeros shows
`"workflowExecutionTimeout":"0s"` and `"workflowRunTimeout":"0s"` in
JSON and two empty duration messages in protobuf. Omitting both fields
shows neither. Sending only a zero execution timeout leaves the run
field absent. The Go SDK sends both durations even when the caller leaves
the options at zero (`internal/internal_workflow_client.go:2027-2029,2069-2071`
in `go.temporal.io/sdk` v1.44.0).

| Event with no positive limit | Execution timeout | Run timeout |
|---|---|---|
| Fresh start, signal-with-start or scheduled start | Zero if supplied, otherwise absent | Zero if supplied, otherwise absent |
| Retry or cron start | Copy the preceding start | Copy the preceding start |
| Continue-as-new close | No such field | Zero |
| Continue-as-new successor start | Copy the preceding start | Zero |
| Child initiation and child start | Zero if supplied on the child command, otherwise absent | Zero |

Only a positive execution limit can supply or shorten a fresh run limit.
For example, a 90-second run or a zero run with a 30-second execution
limit records 30 seconds for both fields. Fresh admission replaces the
run duration only when the value changes. Child validation always writes
the bounded run duration. Continue-as-new inherits the preceding run
limit for a missing or zero request before applying that bound
(`service/history/api/create_workflow_util.go:333-344,363-374`,
`service/history/api/signalwithstartworkflow/api.go:65` and
`service/history/api/command_attr_validator.go:435-445,551-553 @ v1.32.0`).
Child transfer copies both fields. Continue-as-new copies the execution
field from the chain and the run field from the validated command
(`service/history/transfer_queue_active_task_executor.go:1704-1706`,
`service/history/workflow/mutable_state_impl.go:2653,2744-2746` and
`service/history/historybuilder/event_factory.go:55-57,489-490,862-864 @ v1.32.0`).

The task timeout is present on all these events. An ordinary first task
uses the resolved default, ten seconds without other limits
(`common/primitives/constants.go:16`, `common/dynamicconfig/constants.go:2733-2736`,
`service/history/workflow/workflow_task_state_machine.go:353-369,1476-1482` and
`service/history/historybuilder/event_factory.go:116 @ v1.32.0`).

**Scheduled starts.** Both the edge and the schedule engine resolve the
limits when the action fires. For example, an action with a 30-second
execution limit and a 90-second run limit still shows 90 seconds on
`DescribeSchedule`, while each run records 30 seconds. Zero execution
and run limits on an action create no workflow deadline. The action
retains the supplied durations so it can be described unchanged
(`service/worker/scheduler/workflow.go:1152-1162,1513-1521`,
`service/worker/scheduler/activities.go:67-74` and
`service/history/api/create_workflow_util.go:333-344,363-374 @ v1.32.0`).

**Stored timeouts and replay.** Start requests and history use their existing
`Option<Duration>` fields. `None` is absent, `Some(Duration::ZERO)` is
present and unlimited, and a positive duration is a limit. This preserves
both fields independently without adding positional fields to a postcard
record or changing a history or state envelope. For example, the pair of
duration fields for two zeros encodes as `01 00 00 01 00 00`, while two
absent fields encode as `00 00`.

The kernel projects only positive durations into `WorkflowState` on start,
signal-with-start and replay. For example, replay of a start with two
zeros produces no recovery entry for workflow timeouts. This keeps zero
out of the scanner, which treats a tracked zero as due at its anchor,
and out of the execution deadline used to decide retries
(`common/util.go:585-588`, `service/history/workflow/mutable_state_impl.go:3070-3084`
and `service/history/workflow/retry.go:108-111 @ v1.32.0`).

The existing point read of the preceding start supplies both fields for
retry and cron. When an unlimited child or continue-as-new start lacks
the run field, its parent or initiator identifies the zero required by
command validation. History and successor copies share this rule. An
ordinary start without a recorded field stays absent. A retry after an
unlimited continue-as-new retains the zero run duration even though its
own initiator is retry
(`service/history/workflow/mutable_state_impl.go:3002-3004` and
`service/history/workflow/retry.go:189,251-253 @ v1.32.0`). The
continue-as-new plan carries the execution zero from that same read.
The close supplies the positive chain limit and the recorded run duration.
Only a new command undergoes validation. Rebuilding a successor never
fills a missing recorded run limit from its predecessor. These operations
require no additional reads or walks of the chain.

**Timeouts in Describe.** `DescribeWorkflowExecution` shows the same
execution and run durations as the selected run's started event.
For example, an unlimited child whose command omitted both fields shows
only a zero run timeout. Temporal copies both durations from the started
event into execution info and returns them in `executionConfig`
(`service/history/workflow/mutable_state_impl.go:3002-3003`,
`service/history/api/describeworkflow/api.go:105-115` and
`service/frontend/workflow_handler.go:3337-3339 @ v1.32.0`).

Describe returns the time of event 1 in the selected run as
`original_start_time`. For example, a continuation, retry or cron run
starting at second 10 reports 10. Resetting that run at second 20 also
reports 10 because the fork copies event 1
(`service/history/api/describeworkflow/api.go:101,147`,
`service/history/workflow/mutable_state_impl.go:1956-1980,2929-2936` and
`service/history/ndc/workflow_resetter.go:683-695 @ v1.32.0`).

For workflow timing, a fresh start with two positive limits needs only `WorkflowState`.
The kernel uses the same instant for `started_at` and event 1. A reset
replaces both state clocks, so even with two positive limits it needs
one point read of event 1. All other runs share the existing event 1
read for the start time, zero versus omission and any inherited deadline
with sub-millisecond precision. The start is immutable and the lookup uses
the selected run key, so a change of current run cannot mix two runs.
DSQL looks up one batch by run key and event ID. If the batch is split,
DSQL reads it again with its parts in a read-only transaction. The cost
depends on the first batch's size and is independent of history length
and chain length. A missing or invalid start fails the request.
`DescribeSchedule` uses the same resolver to check each tracked workflow,
so the same bound applies per workflow it checks.

Describe uses the same rule as history for a missing run field. A positive
execution limit supplies the run limit. An unlimited child or continue-as-new
start supplies zero. A fresh start with a zero execution timeout alone
leaves the run field absent
(`service/history/api/create_workflow_util.go:333-344,363-374` and
`service/history/api/command_attr_validator.go:443,551 @ v1.32.0`).

**Recorded and live deadlines.** A start records the chain deadline once.
For example, if a chain starts at 0.0006 seconds with a 60-second timeout,
the start and its retry at second 10 both record 60.001 seconds. Resetting
the retry at 20.0006 seconds keeps 60.001 in history. Describe and the next
continuation use 80.0006 seconds even after both earlier runs are deleted.

- The caller supplies the clock. The kernel rounds the sum of that instant
  and a positive execution timeout to milliseconds. Children use the
  transfer instant and the child's timeout. The delay affects only the
  run window (`common/util.go:570-597`,
  `service/history/transfer_queue_active_task_executor.go:1704-1706,1722-1738`
  and `service/history/historybuilder/event_factory.go:39,55-68 @ v1.32.0`).
- Continue-as-new, retry and cron reuse the existing read of the source
  start. The lane combines it with the source state at commit. The reset
  request in state identifies a fork, so its refreshed deadline takes
  precedence over the copied event. A successor of that fork carries the
  exact refreshed value through every further hop
  (`service/history/workflow/mutable_state_impl.go:2786,2800-2803` and
  `service/history/workflow/retry.go:293,305-316 @ v1.32.0`).
  When the two runs exceed the atomic write budget, the reservation
  protects the closed source until publication. Recovery reads that
  source state for a finite execution and at most its first history
  batch for a carried deadline. No intent field or chain walk is needed.
- Describe uses live state. A positive run limit includes the first
  task delay and is capped by a present execution deadline. An unlimited
  run returns a present timestamp with seconds `-62135596800` and zero
  nanos. An unlimited execution omits its timestamp
  (`service/history/workflow/mutable_state_impl.go:3061-3084` and
  `service/history/api/describeworkflow/api.go:145-146 @ v1.32.0`).
  Reset sets both anchors to the reset instant. Neither rounding nor
  the copied delay applies to these windows
  (`service/history/ndc/workflow_resetter.go:316-324,539-554,683-695`,
  `service/history/ndc/resetter.go:107-134,212-214` and
  `service/history/workflow/mutable_state_impl.go:9081-9097 @ v1.32.0`).

**Workflow timeout decisions.** A zero limit creates no timer. A first
start uses the same millisecond rounding for the scanner as for history.
A committed successor supplies its inherited expiration to the in-memory
timer. Both retry checks use the selected run's start event, which they
also need to construct a successor. An execution that expires at second
10 admits a retry starting at second 10
(`common/util.go:585-588`, `service/history/workflow/task_generator.go:157-176`,
`service/history/timer_queue_active_task_executor.go:690-699` and
`service/history/workflow/retry.go:108-111 @ v1.32.0`).

A recovered successor can have only a chain anchor in the recovery
index. The same instant can mean a first start rounded to milliseconds
or a reset whose deadline keeps full precision
(`service/history/workflow/mutable_state_impl.go:9085-9097 @ v1.32.0`).
In that case the scanner uses the exact anchor plus the positive timeout.
This keeps reset deadlines intact and keeps history reads out of scans.
For an ordinary successor this can differ from the recorded deadline by
up to half a millisecond.

**Pending activities.** A retry at second 12 reports second 12 as its
schedule time even during backoff. A pause blocks dispatch without
clearing that time. When a stored paused attempt lacks a schedule, use
the original time. Intermediate retry times cannot be reconstructed from
history. Both priority fields copy the activity's own priority, including
absence, regardless of the workflow's priority
(`service/history/workflow/activity.go:67-71,100-105,147-159,199-209,245-275`
and `service/history/workflow/mutable_state_impl.go:6804-6818 @ v1.32.0`).

**Activity retries.** The scheduled event fixes the retry expiration for
Describe and backoff. An activity scheduled at second 0 with a policy and
a 30-second timeout expires for retries at second 30 even if an edit
extends the timer to second 60. A retry due exactly at second 30 fits.
Without a policy or a positive timeout at schedule time there is no
expiration, even if an edit supplies the missing option
(`service/history/workflow/mutable_state_impl.go:4232-4256,4274-4286,6831-6841`,
`service/history/workflow/activity.go:147-153` and
`service/history/workflow/retry.go:108-111 @ v1.32.0`).

`ActivityState::retry_expiration` derives this value from the schedule
until the first options edit, options restore or workflow reset. Before
changing the inputs the kernel saves the result, including absence.
Later changes keep it. Starts and retries also advance the delivery stamp,
so the stamp cannot identify an edit. Describe uses the loaded run without
reading activity history, regardless of how many activities have started
(`service/history/api/updateactivityoptions/api.go:280-298`,
`service/history/workflow/activity.go:67-75,315-342` and
`service/history/ndc/workflow_resetter.go:639-647 @ v1.32.0`).

Optional run section 16 stores only saved values, in activity ID order.
Each entry contains the ID, schedule event ID and optional timestamp.
The hot state and memory snapshot share this section and keep their
positional layouts and versions. A reader that recognizes malformed data,
duplicate or unordered IDs or a mismatched schedule refuses the run.
Dropping a known limit could allow another attempt, and a reused ID must
never inherit a previous activity's limit. Older readers skip the section
and drop it on rewrite. Runs edited or reset before this release have no
saved value and continue to derive the limit from their stored state.

The schedule-to-close timer uses the current timeout and the first
schedule time, which a workflow reset moves to the fork time. A timer
that fires first can therefore end the activity before the retry limit.
The scanner skips paused activities. A paused retry parks before backoff
checks and unpause recreates timers without moving the retry limit
(`service/history/workflow/timer_sequence.go:185-200,334-363`,
`service/history/timer_queue_active_task_executor.go:248-264,297-320`,
`service/history/workflow/mutable_state_impl.go:6787-6792,6804-6841` and
`service/history/workflow/activity.go:267-276,380-425 @ v1.32.0`).

Temporal hands matching the current schedule-to-start timeout and checks
the stamp and pause state at dispatch
(`service/history/transfer_queue_active_task_executor.go:254-284` and
`service/history/timer_queue_active_task_executor.go:549-575,591-621 @ v1.32.0`).
Tokeira also defers republication to the timeout scanner when either live
schedule deadline is due. This avoids racing a terminal timeout with
another offer. The saved retry limit never gates dispatch.

**Activity retries.** Each activity uses its own policy. A schedule
command that omits it gets the default policy before history records the
event. An internal activity with no policy ends on its first failure or
timeout with `RETRY_STATE_RETRY_POLICY_NOT_SET`. For example, a workflow
with five attempts cannot grant that activity a second attempt
(`service/history/api/command_attr_validator.go:99-101,132-136` and
`service/history/workflow/mutable_state_impl.go:6762-6775 @ v1.32.0`).

ResetActivity restores the scheduled intervals, coefficient and maximum
attempts. If the current policy excludes `InvalidOrder` and the scheduled
policy excludes `InvalidAddress`, the reset keeps `InvalidOrder`.
Temporal reads all four values directly from the scheduled policy, which
is present on every public schedule. For an internal schedule without
one, Tokeira leaves the retry fields alone
(`service/history/workflow/activity.go:298-313,325-335 @ v1.32.0`).

UpdateActivityOptions keeps the current retry exclusions and whether
retries are enabled. For example, replacing a policy with one that excludes
`InvalidAddress` returns that exclusion to the caller. If the current
policy excludes `InvalidOrder`, retries still exclude `InvalidOrder`.
Restore reads the schedule event before the transition and returns those
options with the outcome. A failed read cannot leave a committed restore
behind. Both operations write only the four numbers into an existing
policy. An activity without a policy still ends on its first failure
(`service/history/api/updateactivityoptions/api.go:64-89,186-212,274-298,321,340-382`
and `service/history/workflow/mutable_state_impl.go:6770-6772 @ v1.32.0`).

| Selected retry paths | Merge and response | Validation and storage |
|---|---|---|
| Whole policy | Use the supplied policy including exclusions | Require a policy. Copy the numbers into the existing policy. |
| Initial interval, maximum interval, coefficient or maximum attempts | Start from the four current numbers. Replace the selected numbers. | Require a policy and validate the merged result before writing. |
| Other child, including exclusions | Leave the numbers alone. | Validate the merged result. |
| Parent and child | Apply the parent first. | Validate the result including the replacement exclusions. |
| Restore | Use the schedule event. | Keep the current exclusions. |

A missing source for a selected numeric field or whole policy returns
`INVALID_ARGUMENT` with `RetryPolicy is not provided`
(`common/activityoptions/merge.go:77-122`, `common/util/proto.go:50-65` and
`service/history/api/updateactivityoptions/api.go:204-212 @ v1.32.0`).

**Reset identity.** Only the fork reports its execution start as
`last_reset_time`. A second reset reports the second fork's start. Temporal
compares the copied original run ID with the current ID. Successors get
their own new ID in the start event. Tokeira propagates lineage across
successors, so the persisted reset request on the fork makes the same
distinction without reading ancestors
(`service/history/api/describeworkflow/api.go:163-165`,
`service/history/workflow/mutable_state_impl.go:1110-1113,2929-2936,3005`
and `service/history/ndc/workflow_resetter.go:683-695 @ v1.32.0`).

**Client starts.** Direct and multi-operation starts carry the failure
and last result to event 1 and the first workflow task. The input and
memo limit excludes both messages. Transport and history limits still
apply. Signal-with-start has neither field
(`service/frontend/workflow_handler.go:562-571,857-885`,
`common/util.go:567-583`, `service/history/historybuilder/event_factory.go:64-66`,
`service/history/api/create_workflow_util.go:230-259,310-318` and
`service/history/api/signalwithstartworkflow/convert.go:17-43 @ v1.32.0`).
A failure retry carries the new failure alone. A timeout retry and a
failed cron run carry the new failure and the prior result. A successful
cron run supplies its own result
(`service/history/api/respondworkflowtaskcompleted/workflow_task_completed_handler.go:1466-1476,1506-1534`
and `service/history/timer_queue_active_task_executor.go:750-761 @ v1.32.0`).

**Namespace reads.** If another node creates a namespace, a weak read by
name or ID returns `NOT_FOUND` until the local registry observes it. A
normal read consults persistence directly. Both authorize the request
name before either store is read. A lookup by ID has no name, so it needs
cluster read access, and scoped workers cannot use it. A denied caller
gets the same answer for a known and an unknown ID. Requests with both keys use the registry error
for weak reads and the SQL error for normal reads, including the two
spaces after the first sentence in the SQL message
(`service/frontend/namespace_handler.go:325-335,350-365`,
`common/namespace/nsregistry/registry.go:335-342,355-362,725-745` and
`common/persistence/sql/metadata.go:83-91 @ v1.32.0`).

With neither key, authorization still comes first. An authorized
`DescribeNamespace` with only `weak_consistency = true` receives
`INVALID_ARGUMENT` with `Namespace not set on request.`. The same
answer applies with the flag off because namespace state validation
precedes the choice of store
(`service/frontend/fx.go:285-305` and
`common/rpc/interceptor/namespace_validator.go:35,202-217,235-244,266-273 @ v1.32.0`).

**Nexus polling.** A worker registry forwarding header conveys no poll
authority. Polls require a deadline and a permit. Registry forwarding
uses the heartbeat RPC
(`service/frontend/workflow_handler.go:6286-6295,6306-6329 @ v1.32.0`).

**Stored starts and mixed releases.** Only a start with a recorded
execution deadline uses `WorkflowExecutionStartedV3`. For example, an
omitted or zero execution timeout selects `WorkflowExecutionStartedV2`
and keeps TKH2 and snapshot version 8 unless another field requires the
newer layout. The same rule applies to signal-with-start and successors.

Postcard stores an enum position followed by fields in order. The appended
V3 tag carries the V2 fields and an optional absolute
`workflow_execution_expiration_time`. The frozen TKH2 enum skips this
tag and those just before it, so a recorded deadline selects TKH3 and at
least snapshot version 9. The envelope versions, tables and columns stay
the same. The first start variant is decode-only. A reset copies the prefix as stored. Field 19 is
absent on both earlier forms even when state supplies a finite live
deadline from the chain anchor. Forward and reverse history, ordinary
and query polls, eager starts and tasks returned at completion all
serialize the recorded value without another read.

The writer follows the appended update events and has no local release
floor check. All readers must support the tag before a writer emits it.
A reader that understands TKH3 but lacks the tag rejects the unknown
variant. Release 0.9.1 rejects the TKH3 envelope and snapshot version 9
themselves (`crates/tokeira-storage/src/codec.rs:108-111,694-704` and
`crates/tokeira-storage/src/memory.rs:882,1004 @ v0.9.1`). This applies
during a rolling upgrade or rollback. Lowering a zero duration alone
cannot make this tag readable.

**Release floor for timeout presence.** Below the durable release floor
for 1.32, lower every present zero in these two workflow timeout fields
to `None` before writing a start request or history event. Apply this to
child initiation, continue-as-new close, successor and child start
requests, including durable outbound work, and copies of these records
in snapshots. Preserve positive limits, workflow task timeouts and the
schedule action returned by describe. For example, two zeros lower to
two absent fields. The original presence of a client zero cannot be
recovered from that representation.

Release 0.9.1 decodes these values in a TKH2 history batch. A normal
load of state with absent limits is safe. An unlowered start request or
a replay of unlowered history on 0.9.1 copies a zero into state, where
the scanner can time the run out at its anchor. See
`crates/tokeira-kernel/src/kernel.rs:489-490,631-632,823-824` and
`crates/tokeira-runtime/src/timeout.rs:171-186 @ v0.9.1`.

This rule applies alongside the envelope rules. For example, a
reserved successor also needs the version 1 intent layout below the
floor. Release 0.9.1 rejects a version 2 intent independently of the
timeout values (`crates/tokeira-storage/src/dsql/run_repository/outbound.rs:645-649 @ v0.9.1`).
The writer preserves the fields without a local floor check.

**A3. Update-with-start (Req 3).** Runtime update admission (`crates/tokeira-runtime`
update registry) gains a per-run counter `admitted + completed` distinct update ids
and rejects a new id at or above a non-zero `history.maxTotalUpdates` consult value
(already `Wired`); zero disables the limit (`registry.go:438-444 @ v1.32.0`). The
`FAILED_PRECONDITION` message equals the full formatted string from
`registry.go:446-449`, with the limit interpolated; a retried
`(request_id, update_id)` does not count. The edge's `execute_multi_operation`
re-executes the whole operation once when the update leg reports a closing abort and
the start leg did not start a run; a second abort maps to `ABORTED`
(`multioperation/api.go:126-163`). `MultiOperationResult` and the edge's
`ExecuteMultiOperationResponse` say which way the start leg resolved, through
`started` and `update_already_completed`, and `multi_operation_response_to_proto`
builds the leg `1.32.0` builds for each. A started run names itself as the chain head
and links its start (`startworkflow/api.go:226-232, 543-549`). An update applied to the
running run, by start dedup, an update id already on the run, or `USE_EXISTING`, returns
`started = false`, `status = RUNNING`, `Link = StartedEventRef(run)`, and an empty
`first_execution_run_id` (`multioperation/api.go:207-223, 333-339`). An update that
had already completed returns `started = false`, the run's status, the stored outcome,
no link on either leg, and an empty `first_execution_run_id`, and changes nothing
(`:189-205`; `updateworkflow/api.go:344-362 @ v1.32.0`).

The ladder in `execute_multi_operation_once` (`crates/tokeira-runtime/src/runtime/lifecycle.rs`)
returns an update as completed only when its snapshot is `Completed` with an outcome
other than `UpdateOutcome::AcceptedRunClosed`. That outcome answers a plain update on
a closed run that accepted the update and never completed it, but the run holds no
completion, so `1.32.0`'s `GetUpdateOutcome` finds none
(`mutable_state_impl.go:1535-1560 @ v1.32.0`). Any other update the run knows is used
only while the run is running; on a closed run the call goes to the start (Req 3.8).
Every call that goes to the start makes the same checks, in Requirement 3.9's order,
before conflict resolution acts: `NewRunRefusals.history`, then
`refuse_absent_pinned_version`, then the in-flight payload limit through
`check_update_admission` with nothing else in flight, then the callbacks refusal.
After them, `resolve_conflict`'s answer applies. A run that records the start's
request id answers `MultiOperationError::StartDeduped`, which the edge returns as the
start leg's `UNAVAILABLE` `"Workflow was not started: StartDeduped"` with the update
aborted (Req 3.10). `resolve_conflict` reads the run's recorded request ids through
`recorded_request` (`crates/tokeira-runtime/src/runtime/lifecycle.rs`): the id that
started the run, each id a later start attached and each update's, and not a
signal's (Req 21.1). Its `ConflictResolution::DedupRetried` answer says whether the
id started the run. A plain start turns it into `StartWorkflowResult::Deduped` with
the same flag, which the edge renders as `started` and, when the id did not start
the run, as the request-id link in place of the start event's (Req 21.2).
`NewRunRefusals.own` applies last, only where a run is about to start
(`startworkflow/api.go:119-160, 182-221, 254-271, 338-359`,
`multioperation/api.go:235-283, 354-367 @ v1.32.0`).

A signal-with-start consults the map in one place only: when the store refuses its
create because another run is current. `answer_from_create_winner`
(`crates/tokeira-runtime/src/runtime/lifecycle.rs`) then loads that run and answers
from it when `recorded_request` finds the id (Req 21.4). It reads the run, not the
refusal, whose `request_ids` the DSQL store always leaves empty. The call answers in
the round that the store refused, because by the next one the winner can have closed
and another run can be current or reserved. A delivery to the system endpoint must
also prove that its node still owns the target workflow. The winner's lane therefore
reads the map (`observe_system_request` with `SystemProof::LostCreate`,
`crates/tokeira-runtime/src/lane.rs`) and answers only once an empty commit under both
of the delivery's leases has confirmed the state that it read. A refused replacement of
a running workflow never consults the map.

The delivery's proof on both sides is the request record, except where the run holds
the id without one: an update's id has no record, and a later start with the same id
takes the record over. `request_held_by`
(`crates/tokeira-runtime/src/publisher/outbound/system_nexus.rs`) then finds the id in
the run itself. No record of the answer is written, so a delivery whose answer was
lost runs the whole call again (Req 21.4).

Every start under the policies tells the store which run it applied them to (Req 21.6).
`resolve_conflict` returns that as `CurrentRunSeen` with
`ConflictResolution::StartNew`, and the lane puts it on the start's transition
(`Transition::current_run_seen`, `crates/tokeira-kernel/src/transition.rs`). It is never
stored. Both stores ask `current_run_refuses` (`crates/tokeira-storage/src/api.rs`) in
the transaction that writes the start. The DSQL store compares the `current_execution`
row that each start already reads, so an ordinary start costs no further statement. The
start writes that row too, as do a racing start and the close of its run. A write that
comes between the read and the commit therefore fails the commit with a serialization
conflict, and the retry reads the new row. Only a start refused for a closed run reads
more: the successor's reservation. A start whose caller applied no policies carries
nothing and is refused only for an open run.

A start or an update-with-start that the store refuses begins again in the runtime, with
the run that is current then, for at most `START_ROUNDS` rounds
(`crates/tokeira-runtime/src/runtime/lifecycle.rs`, Req 21.9). Every way to lose the run
counts as a round: a refused create, a refused replacement, and a running workflow that
closes or changes before `apply_start_on_conflict_options` attaches to it. The last loss
answers `UNAVAILABLE`, as a status for a start and as `MultiOperationError::StartLost`
for an update-with-start. The edge doesn't repeat either one, so the rounds aren't
multiplied. Giving an update-with-start the same rounds and the same answer as a start is
a deliberate difference from `1.32.0`, which fails it at once with `UNKNOWN` when the
store refuses its create (Req 21.9).

A signal is a repeat only if an earlier signal of its run carried its request id (Req
21.7). The stores keep one `request_dedupe` record for each request id of a workflow,
whatever kind of request used it. A client's cancellation, a pause, an unpause, an
attached start and the four calls on an activity write none: the run's state knows their
repeats (Req 21.8, 21.10), and a record would answer such a request as a repeat of a signal
with the same id, or the signal as a repeat of the request. A cancellation from
another run does write one, because that run looks for it as proof that its delivery
arrived. Release 0.9.1 wrote a record for all of them, and its records stay. So when a
store answers `Duplicate` to a signal, or the run refuses it, `run_applied_signal` (`crates/tokeira-runtime/src/signal_limits.rs`) finds
out whose record that is, outside the run's lane. The record names a transition. A signal's
event is written in that transition or, while a worker holds a workflow task, buffered; and
whatever ends the task writes the buffer in the same commit, before any other batch. The
event is therefore in the run's buffer or in the first history batch at or after the
record's transition, or the record is another request's (Property 38). Release 0.9.1 buffers
and writes by the same rule. A reset writes its whole copied history in one transition,
with its request's record, and `1.32.0` doesn't count the copied signals, so that record is
always the reset's.

A run can be deleted while it is asked. A deletion removes the state first and the history
after it, so `run_applied_signal` looks at the state again when an event is missing or a
whole history held no signal. If the state is gone it fails with `Reject::MissingRun`, the
refusal that the lane gives for a run that is gone. Every other call that reads a run
outside its lane answers a missing run the same way: an activity call that restores the
options its activity was scheduled with, a pin that a call implies, a query, and an update
and its poll. `with_run` (`crates/tokeira-edge/src/workflow_service/current_run.rs`) turns that
refusal into `NOT_FOUND` for every call that goes through it, a batch takes it as the end
of its item, and a signal-with-start goes back to its policies. The answer names the run
id if the caller did, as `1.32.0`'s does.

Transitions and event ids rise together, so a binary search over the event ids finds the
batch. Each step is one `history_event_sequence`, a lookup by the primary key. **The answer
costs at most 21 reads for a history of 51,200 events**, the length at which a run ends:
two request records, the run, the first event's transition, 16 steps and one batch
(`read_history_batch`). A run or a batch whose value is stored in parts takes a few
statements more. A signal with a new id costs nothing more than it did.

If the record is another request's, `signal_run`
(`crates/tokeira-runtime/src/runtime/lifecycle.rs`) submits the signal a second time, to be
recorded under an id that no client sends: `signal-request:` and a hash of the run key and
the request id (`signal_record_id`). The lane reads nothing for this
(`WorkflowCheck::SignalRecord`), and the commit writes one row where a signal writes one
today. The store looks for that row in the commit's own transaction. Two copies of the
signal write the same key, so one of them conflicts, and its retry finds the row and is a
duplicate. A later run can't take the row over, because the run key is part of it, and the
row goes when its run is deleted. A repeat finds it with the first of the 21 reads. Nodes of
0.9.1 don't look for it: they answer such a signal as a duplicate, as they always have.

The second submission takes a new place in the lane's queue and meets every refusal again.
Nothing is written before it, and the caller's one deadline covers the whole call. If the
run closes in between, the signal is refused as by any closed run, and a signal-with-start
goes back to its policies. If the answer to the second submission is lost, the caller's
retry finds the row and is a repeat. For a delivery to the system endpoint,
`system_request_record` (`crates/tokeira-runtime/src/outbound/delivery.rs`) prefers that row
to a client's record of the same id, because it carries the delivery's own proof.

One case still reads a whole history: a signal sent to a closed run by its run id, when a
later run of the workflow has used the same request id and so holds the record. The place
of the closed run's signal went with that record. If a reset made the run, a signal that
came in the run's first transition is passed over, because the reset copied it or applied
it again.

`signal_with_start_body` goes round until it has an answer. `pause_before_round` ends
it at the 30 seconds that `1.32.0` gives each call to the history service, and a
caller's own deadline drops the call sooner. On the public endpoint `retry_moved`
(`crates/tokeira-edge/src/workflow_service/current_run.rs`) attempts the call again when
the current run changed while it was read (Req 21.5).

**A4. Links (Req 4, 5).** `grpc/translate.rs` gains two constructors mirroring
`link_util.go`: `started_event_ref_link(ns, wf, run)` and
`request_id_ref_link(ns, wf, run, request_id, event_type)`. Update response: by
outcome (`updateworkflow/api.go:277-303`). Signal and signal-with-start responses:
`request_id_ref_link(…, WORKFLOW_EXECUTION_SIGNALED)`, unconditional. Request `links`
thread through the existing DTOs onto the produced event's `links` (start, signal,
cancel-requested, terminated). Signal request-id infos: the runtime records
`(request_id → SIGNALED, event_id | buffered)` when the Backlinks_Override is on,
using the existing request-id-info model that start and attach use; reset rebuilds it
from the reapplied signals. A signal leaves the entry of an attached start or an update
with its id alone, because a later start is checked against it. A flush resolves a
buffered entry only while the override is on. With it off, `signal_backlinks` records and resolves nothing, at a workflow
task's flush or a reset's close, so an entry recorded while it was on stays buffered
(`mutable_state_impl.go:8621-8643 @ v1.32.0`).

**A5. Nil maps (Req 6).** `crates/tokeira-proto/src/conversions/common.rs`
`is_temporal_nil_payload` matches `isNilPayload`
(`common/payload/payload.go:90-95 @ v1.32.0`): nil data, or
data `null` / `[]`, regardless of encoding. `translate/history_serializer.rs` emits
`memo`/`search_attributes` as `None` when the filtered map is empty, for the start,
continue-as-new, and child-start events (`filtered_memo_from_domain`,
`filtered_search_attributes_from_domain`). Describe always emits both messages with
nil entries dropped (`memo_without_nil_from_domain`,
`search_attributes_without_nil_from_domain`), because `1.32.0` sets them
unconditionally (`describeworkflow/api.go:254-259`).

**A6. Update callbacks precondition (Req 7).** Callbacks stay unregistered, and
`update_request_to_edge` refuses nothing for them: it sets
`callbacks_without_request_id` on the edge request, and the runtime refuses where
`1.32.0` does, with `UpdateCallbacksWithoutRequestId`, which the edge answers as
`INVALID_ARGUMENT` with the exact message.

- A new id reaches the kernel. `apply_update` refuses it with
  `Reject::UpdateCallbacksWithoutRequestId` after `check_update_admission`, because
  `Admit` runs the request checks after the limit check (`update.go:320-334`,
  `validation.go:56-69 @ v1.32.0`).
- A known id on a running workflow is refused by `update_workflow` after the refusals
  and the lookup, as `AttachCallbacks` refuses it (`update.go:384-395`,
  `registry.go:455-481 @ v1.32.0`); a closed run answers without the check
  (`updateworkflow/api.go:118-125 @ v1.32.0`).
- Update-with-start refuses on every leg but the return of an already completed
  update. An attach to the running workflow refuses after that workflow's refusals;
  every other leg refuses after the start's checks and the update's payload limit
  (A3) and before conflict resolution acts, because `1.32.0` applies the
  update to the new run in `prepareNewWorkflow`, before the start meets an existing run
  (`startworkflow/api.go:254-271`, `multioperation/api.go:235-283 @ v1.32.0`).
- Callbacks attached to an update the run has sent or accepted are outside D6 and
  belong to D5 (Req 7.5). `1.32.0` attaches them in stock configuration and writes a
  `WorkflowExecutionOptionsUpdated` event for each request (`update.go:384-499`,
  `updateworkflow/api.go:168-177 @ v1.32.0`). Tokeira writes none. The accepted
  event's `accepted_request` keeps the admitted request's `request_id`, callbacks and
  links (A10).

**A7. Eager guards (Req 8).** The kernel's workflow-task completion decides which
activities start inline. It takes a `ScheduleActivity` that requests eager execution
only while the runtime has eager execution on for the call and the run is unversioned
or the command sets `use_workflow_build_id`
(`crates/tokeira-kernel/src/kernel.rs`, the completion's command loop;
`service/history/api/respondworkflowtaskcompleted/workflow_task_completed_handler.go:528-543
@ v1.32.0`). `start_completion_activity` starts none for a paused run (`:545-550`).
Nothing limits how many activities one response starts inline, and the inline task
carries the activity's retry policy through both edge translations
(`crates/tokeira-edge/src/translate/from_internal.rs`).

**A8. Truncation (Req 9).** `StatusMessageLimit`
(`crates/tokeira-edge/src/grpc/status_limit.rs`) wraps each gRPC service and rewrites
the status in initial headers and in trailers. A message longer than 4000 bytes
becomes `truncate_utf8(msg, 4000 − suffix.len()) + "... <truncated>"`, both in
`grpc-message` and in the `google.rpc.Status` that `grpc-status-details-bin` carries;
the code, each detail, and other metadata stay as they were. `1.32.0` truncates the
message of the one status proto that also carries the details, so a client that reads
the details sees the truncated message too. Details pass through untouched unless they
are exactly a status, that is, unless decoding and re-encoding them gives back the same
bytes: decoding skips every field the status does not declare, so rewriting other
bytes would drop what they carry, where `1.32.0` keeps every field but the message.
The result has at most 4000 bytes and never splits a code point
(`common/util/strings.go:9-20`,
`common/rpc/interceptor/service_error_interceptor.go:54-63 @ v1.32.0`).

**A9. The worker's update request (Req 19).** One kernel value,
`AdmittedUpdateRequest` (`crates/tokeira-kernel/src/event.rs`), is the update's
`update.v1.Request` as admitted: update id, identity, name, header, arguments,
`request_id`, and the callbacks and links. The header and the arguments are each
optional, so a request without `input.args` and one with an empty `args` stay two
requests. The edge's update translation builds it
from `UpdateWorkflowExecutionRequest` (`crates/tokeira-edge/src/translate/mod.rs`),
which both `UpdateWorkflowExecution` and the update operation of
`ExecuteMultiOperation` use, and passes it to the runtime's `update_workflow` and
`execute_multi_operation`. `UpdateRegistry::register`
(`crates/tokeira-runtime/src/update.rs`) keeps it on the update's entry, as `1.32.0`
keeps the request it admitted whole (`update.go:320-352 @ v1.32.0`); a later caller
that names the same id attaches a waiter and leaves the request alone
(`update.go:320-326`). Every path that sends an update to a worker builds the message
with `update_message` (`crates/tokeira-edge/src/grpc/workflow_dispatch.rs`), whose
body is `update_request_to_proto` of that value
(`crates/tokeira-edge/src/translate/history_serializer.rs`). The accepted and admitted
events render the same value through the same function (A10), which is what makes the
request a worker receives equal the request a replay rebuilds (Req 19.4).

Callbacks and links are kept as the protobuf encoding of each message. The frontend
passes an update's callbacks and links through unchecked
(`workflow_handler.go:5428-5479 @ v1.32.0`), so they may hold what the kernel's
`CompletionCallback` and `Link` cannot: an internal callback, a `Link.Workflow`, or a
callback header name in the caller's case. The kernel never reads inside them.

**A10. Update history events (Req 20).** Three `HistoryEventKind` variants hold what
`1.32.0` records:

| Variant | Holds | Written by |
|---|---|---|
| `WorkflowExecutionUpdateAcceptedV2` | update id, handler name, sequencing event id, `accepted_request: Option<AdmittedUpdateRequest>` | a worker's `Acceptance` |
| `WorkflowExecutionUpdateAdmittedV2` | `request: AdmittedUpdateRequest`, `origin` | a reset's reapply |
| `WorkflowExecutionUpdateCompletedV3` | update id, the worker's `identity`, handler name, accepted event id, outcome | a worker's `Response` |

- *Acceptance.* `UpdateProtocolBody::Accepted` carries `accepted_request`. The edge
  decodes the request the worker echoes and replaces it with the registry's request
  when the owner holds one (`workflow_service.rs`, the completion's hydration step),
  so the echo stands in only for an update the owner no longer holds (Req 20.3). The
  decoded echo takes the message's protocol instance id as its `meta.update_id`, and
  an absent `meta` or `input` is rendered present, where `1.32.0` keeps the echo
  untouched (`update/registry.go:262-279 @ v1.32.0`). The kernel rebuilds an update
  it does not know whenever the acceptance carries a request, as `TryResurrect` does
  (`update/registry.go:255-264 @ v1.32.0`). It writes `None` in the request's place
  when the update id is in `history_admitted_updates`, the set of updates a
  `WorkflowExecutionUpdateAdmitted` event of the run carries (Req 20.2), and refuses
  an acceptance without a request for any other update as not found (Req 20.11), so
  an accepted event lacks a request only after an admitted event that has it. The
  total update limit is checked before that refusal, as `1.32.0`'s `TryResurrect`
  checks it before it looks for the request; for an update whose admission the run
  holds, the check leaves that update out of the count, since `1.32.0` holds no such
  update (`update/registry.go:238-247, 438-453 @ v1.32.0`). An accepted event that
  carries a request attaches the request's id to the run's request ids
  (`attach_update_request_id`, Req 20.10). The handler name is kept beside the request because the pending update and the
  completed event name the handler when the request is absent.
- *Completion.* `UpdateProtocolBody::Completed` carries the response's
  `meta.identity`, which the completed event records (Req 20.5), and its
  `meta.update_id` as `meta_update_id`, `None` when the response has no `meta`. Once
  the update's state allows a response, the kernel refuses one without `meta`, with
  an empty id or with another update's id, failing the workflow task with `1.32.0`'s
  texts (Req 20.12; `update/validation.go:80-88 @ v1.32.0`). The event's update id is
  therefore both the update's own and the one the response named. A response whose
  outcome is set but holds neither a success nor a failure becomes
  `UpdateProtocolBody::CompletedWithEmptyOutcome`, which completes the update through
  the same `complete_update` and records `UpdateEventOutcome::Empty` (Req 20.13). The
  runtime answers it as `UpdateOutcome::CompletedEmpty`, which the edge renders as an
  `Outcome` with no value.
- *Reset.* `collect_reset_reapply` (`crates/tokeira-runtime/src/lane.rs`) turns each
  accepted event that carries a request into an admitted event with origin `REAPPLY`,
  copies an admitted event, and skips an accepted event without a request (Req 20.6).
  The reapplied update is not put in the update registry and no message is sent for
  it, as `1.32.0` sends none for an update it rebuilt without a request
  (`update.go:563-591`); the worker's SDK reads the request from the admitted event.
- *Rendering.* `history_serializer.rs` renders `accepted_request` and the admitted
  `request` with `update_request_to_proto`, sets the accepted event's links from its
  request's Nexus callbacks (Req 20.4), and renders the completed event's meta from
  the stored identity.
- *Size.* `buffered_event_payload_size` (`crates/tokeira-kernel/src/payload_size.rs`)
  counts an admitted event's arguments, header, callbacks and links (Req 20.7). The
  history size is the stored batch's encoded size, so it includes the request.
- *Stored form.* History events are postcard-encoded, which writes a variant as its
  position in `HistoryEventKind` and its fields in order. The three variants are
  therefore appended at the end of the enum, and `WorkflowExecutionUpdateAccepted`,
  `WorkflowExecutionUpdateAdmitted` and `WorkflowExecutionUpdateCompletedV2` are kept
  for reading only: every reader handles them, and no code writes them (Req 20.8). A
  reset that reapplies one of them writes `WorkflowExecutionUpdateAdmittedV2` built
  from its id, name and arguments. No table or column changes, and the history batch
  envelope keeps its version. A release without the three variants fails to decode a
  batch that holds one, with postcard's unknown-variant error (Req 20.9): a history
  written by this release cannot be read by an earlier one. An empty outcome is a
  third variant of `UpdateEventOutcome`, which the frozen TKH2 events also hold.
  `requires_v3` (`crates/tokeira-storage/src/codec.rs`) therefore writes a batch that
  has one as TKH3, and a snapshot that has one as version 9, so a release that knows
  only the first two variants refuses it by its version. Every other completion keeps
  its bytes (Req 20.13).
- *Outside D6.* The request's callbacks are not registered, as in stock `1.32.0`,
  where update callbacks are off (`mutable_state_impl.go:3355-3372 @ v1.32.0`). A request's
  `meta` and `input` are always rendered: `1.32.0` admits no request without them
  (`update/validation.go:56-71 @ v1.32.0`), so only a worker's malformed echo can
  lack them.

### Phase B — workflow pause

**B1. Gate and validation (Req 10).** `crates/tokeira-edge/src/workflow_pause.rs` owns
pause admission. Its gate has the consult-site shape the other conformance-only
overrides use: a production build answers `false`, the `1.32.0` default, and has no
control for it; a conformance build reads `frontend.WorkflowPauseEnabled` live through
the bridge on every pause call. There is no `tokeira-config` field, per the Non-goals.
In `1.32.0` the interceptor chain validates the namespace before any handler runs
(`common/rpc/interceptor/namespace_validator.go:202-219`); the pause handler then
checks the gate (`workflow_handler.go:7547-7556`), and history checks reason, request
id and identity, in that order, before loading the workflow
(`service/history/api/pauseworkflow/api.go:23-36, 99-111 @ v1.32.0`). Unpause has no
gate and checks the same three lengths in the frontend
(`workflow_handler.go:7574-7595`). Tokeira's `EdgeInterceptors::begin` plays the
interceptor chain's part, so the edge handlers run: interceptors → gate (pause only)
→ reason → request id → identity → workflow id → workflow. An empty workflow id gets
the refusal of `1.32.0`'s workflow lease, `INVALID_ARGUMENT`
`"Can't load workflow execution.  WorkflowId not set."`
(`service/history/workflow/cache/cache.go:188-190, 442-449 @ v1.32.0`; Req 10.5).
The proto translation does no validation of its own, so nothing about the workflow is
examined for a call the gate refuses.

**B2. Outside this campaign (Req 11).** Phase B ends at B1. It adds no describe
projection and no paused-workflow behaviour, and drives neither schedule
pause-interaction suite. The 17 tests that
`tests/pause_workflow_execution_test.go` has at `1.32.0` beyond the 7 it has at
`1.31.0`, and `TestScheduleV1WorkflowPauseInteraction` and
`TestScheduleCHASMWorkflowPauseInteraction`, which exist only at `1.32.0`, are
Registry_Skips by name citing Requirement 11. The 7 shared tests run: the two
validation tests check B1, and the paused path the other five exercise is fixed
outside this campaign.

### Phase C — schedules

**C1. Manual actions and paused reconciliation (Req 12).** `BufferedAction` in
`crates/tokeira-runtime/src/schedule.rs` gains `manual: bool`, and `handle_due_action`
and `trigger_schedule_action` take one; a manual action skips the paused,
remaining-actions, and catchup gates and the remaining-actions decrement, and any
other action the pause or the limit refuses is dropped. Buffered starts keep the
flag, and the edge buffers its triggers and backfills as manual.
`reconcile_running_workflows` iterates every schedule, not `all_active_schedules()`,
releases a buffered action whether or not the schedule is paused, and leaves a paused
schedule's notes alone. `handle_due_action` takes an `ActionOrigin` (`Spec`, `Buffer`
or `Manual`) in place of a flag: only a `Spec` action, one the spec produces on this
evaluation, is measured against the catchup window. A buffered action was measured
when the spec produced it, and v1.32.0's `processBuffer` does not measure it again
however long it waited (`service/worker/scheduler/workflow.go:727, 1376-1414
@ v1.32.0`). For example, with the default 365-day window, an action buffered behind a
run that lasts longer than the window still starts when that run closes.

**C2. Validation and caps (Req 13).** `translate/schedule.rs` `list_schedules_response_to_proto`
tails `recent_actions` to 5 and heads `future_action_times` to 5.
The gRPC handlers call `validate_create_schedule_request` and
`validate_patch_schedule_request` after namespace resolution. On update,
`validate_update_action` and `validate_update_after_action` surround action
attribute admission. The handler calls `validate_update_payload` after
checking the schedule's own attributes. Create checks the scheduler workflow
ID formed by prefixing the schedule ID with `temporal-sys-scheduler:`.
Create and update check the start action's workflow ID with
`-2009-11-10T23:00:00Z` appended, then its type, task queue, timeouts, cron schedule
and ID reuse policy. The payload sizes use the `limit.blobSize.*` accessors in
`grpc/payload_limits.rs`.

**C3. Filter (Req 14).** `compile_schedule_filter` in
`crates/tokeira-projection/src/filter.rs` parses comparisons (`=`, `!=`, `>`, `>=`, `<`,
`<=`), `IN`, `NOT IN`, `STARTS_WITH`, `NOT STARTS_WITH`, `BETWEEN`, `IS NULL` and
`IS NOT NULL`, with case-insensitive keywords, joined by `AND` and `OR` with SQL
precedence (`OR` binds looser) and parentheses. `ScheduleId` compares the schedule's ID, which is never null, as v1.32.0's rewrite to a `WorkflowId`
comparison implies; a custom search attribute named `ScheduleId` takes precedence
(`service/worker/scheduler/schedule_id_query_rewriter.go:29-74, 98-150 @ v1.32.0`).
`ScheduleNextActionTime` (RFC 3339 text or integer nanoseconds),
`ScheduleRunningWorkflowCount` and `ScheduleBufferedStartsCount` (integers) are read
from a `ScheduleFilterTarget` the runtime fills at list and count time: the first
future action time describe would report (computed only when the query reads it, and
absent when there is none), the running-workflow set's length and the buffer's length
(`chasm/lib/scheduler/scheduler.go:75-86, 1001-1030 @ v1.32.0`). A field with no value
satisfies only `IS NULL`. A literal a system attribute cannot hold, `STARTS_WITH` on a
non-text system attribute, an empty `IN` list or an unknown operator fails
`INVALID_ARGUMENT` `"unsupported schedule query"`. For example,
`ScheduleRunningWorkflowCount >= 1` lists the schedules with a workflow running, and
`ScheduleRunningWorkflowCount = 'two'` is refused. The schedule's own fields are
`ScheduleId`, `TemporalSchedulePaused` and `SchedulePaused` (which v1.32.0 resolves by
adding the `Temporal` prefix) and the three scheduler attributes; every other name is
a search attribute. Before the store lists or counts, the edge's
`check_schedule_query` validates the names in v1.32.0's order
(`service/worker/scheduler/query.go:70-110 @ v1.32.0`). First the whole query must
parse. Then every name must resolve: a system or predefined attribute, a custom
attribute the namespace registers, `ScheduleId` under either spelling, or one of these
with the `Temporal` prefix toggled
(`common/persistence/visibility/store/query/resolve.go:13-85 @ v1.32.0`). The first
that does not, left to right, fails `INVALID_ARGUMENT`
`invalid query: invalid search attribute: <name>`. The registry is read through
`VisibilityApi::search_attribute_types`, the seam that admits search attributes on
writes, one read per name. Last, a name v1.32.0 reserves (a system or predefined
search attribute or any `Temporal`-prefixed name but `TemporalSchedulePaused`) fails
`INVALID_ARGUMENT` `invalid query filter for schedules: cannot filter on "<name>"`.
For example, `ExecutionDuration > '1s' AND Foo = 'x'` is refused for `Foo` when the
namespace has no `Foo`, and for `ExecutionDuration` when it has one.
`TemporalScheduleId` resolves but is reserved, so v1.32.0 refuses it before its
schedule-id rewrite runs. `NamespaceId`, `Memo`, `MemoEncoding` and
`VisibilityTaskKey` are in no type map, so they are refused as unknown. Without a
registry the edge refuses no name as unknown, and `compile_schedule_filter` still
refuses reserved names, including those four. v1.32.0 supplies the three
scheduler attributes to its query validator only when CHASM schedulers are enabled,
and with the workflow-backed scheduler, its default, refuses them as unknown
(`service/frontend/workflow_handler.go:5158-5177 @ v1.32.0`). Tokeira accepts them
whatever the mode, as Requirement 14 asks.

**C4. Describe fidelity (Req 15).**

- *Pause-on-failure.* `reconcile_running_workflows` pauses a `pause_on_failure`
  schedule for the first closed run whose status is `FAILED` or `TIMED_OUT`, with the
  workflow-backed scheduler's notes `"paused due to workflow failure: <workflow_id>:
  <failure message>"` and `"paused due to workflow timeout: <workflow_id>"`
  (`service/worker/scheduler/workflow.go:923-938 @ v1.32.0`). A canceled, terminated or
  completed run, or one that cannot be loaded, leaves the schedule running. The CHASM
  scheduler pauses on the same statuses but writes `"paused, workflow failed:
  <workflow_id>"` or `"paused, workflow timedout: <workflow_id>"`
  (`chasm/lib/scheduler/scheduler.go:606-614, 667-676 @ v1.32.0`); its leaves assert
  only the pause, never the note (`tests/schedule_test.go:314-402 @ v1.32.0`), so
  Tokeira writes the workflow-backed scheduler's note, as for the memo rejection.
- *Catchup window.* `resolve_catchup_window` in `crates/tokeira-runtime/src/schedule.rs`
  resolves the requested window when create or update translates the policies, and
  describe reports the stored value. The rule is the CHASM scheduler's
  (`chasm/lib/scheduler/spec_processor.go:242-249 @ v1.32.0`), which its describe leaf
  pins (`tests/schedule_test.go:454-503`). The workflow-backed scheduler raises a zero
  or negative window to 10 s rather than defaulting it
  (`service/worker/scheduler/workflow.go:413, 1333-1342 @ v1.32.0`); the two agree for
  every unset or positive window.
- *State size.* `schedule_state_size_bytes` in `crates/tokeira-edge/src/translate/schedule.rs`
  is the protobuf-encoded size of the stored schedule record: the schedule, its info
  without the future action times describe computes from the clock, memo, search
  attributes, conflict token, and carried completion result and failure. It is positive
  and depends only on the stored state. v1.32.0's CHASM scheduler reports its
  execution's approximate state size (`chasm/lib/scheduler/scheduler.go:745`); the
  workflow-backed scheduler leaves the field zero.
- *Successors.* For each tracked run that has closed, reconciliation loads the
  workflow's latest run and takes its status when it belongs to the same chain: its
  `first_execution_run_id`, else its `original_execution_run_id`, else its own run ID,
  equals the started run's. A continue-as-new successor carries the chain's first run;
  a reset run carries its base's first run, or names the base as its original run.
  The running set and the recent action keep the started run's ID, so the action
  completes with the chain's last run (`service/worker/scheduler/activities.go:116-147,
  workflow.go:1609, 1636 @ v1.32.0`).
- *Idle retention.* Each engine tick, after the tick's actions,
  `ScheduleStore::remove_expired` in `crates/tokeira-runtime/src/schedule.rs` removes
  every unpaused schedule whose last event (`schedule_last_event`: the newest recent
  action's actual time, the create time and the update time) is at least
  `SCHEDULE_RETENTION`, 7 days, old and that cannot fire again: it is out of remaining
  actions, or its spec has no time still to come. The removal is the map removal delete
  makes, guarded by the conflict token the schedule was judged at, so a request that
  changes the schedule meanwhile keeps it. The expiration is derived from the stored
  create time, update time and recent actions, and is never stored itself. The next-time
  search without exclusions covers the 366 days that describe previews.
  Finding none proves the spec exhausted only when its end time or its
  calendars' year bounds rule out
  every later time, so a spec without a year bound, such as 29 February, is kept.
  The answer is remembered per conflict token until the time found arrives, so an idle
  calendar schedule is searched once rather than every tick.
- *Update time.* `ScheduleInfo::update_time` in `crates/tokeira-runtime/src/schedule.rs`
  is `None` until an update applies, and only `UpdateSchedule` sets it. Neither action
  path, `trigger_schedule_action` nor the edge's `trigger_scheduled_workflow`, writes
  it, so describe omits it for a schedule never updated and keeps the update's time
  across later actions, as v1.32.0 does (`service/worker/scheduler/workflow.go:276-278,
  1027 @ v1.32.0`). The idle retention's last event reads the actions' own times, so
  it does not depend on the update time moving with them.

#### Decision on excluded schedule times

Count the candidates the schedule rejects while looking for one next time.
For example, an interval and a calendar that both include midnight contribute
one candidate. If two calendars exclude it, the count advances by one. An
accepted time resets the count. The next search starts with the next nominal
time, even if it falls in another day or tick.

`crates/tokeira-runtime/src/schedule/search.rs` merges interval and calendar
matches in time order at whole-second precision, removing ties before
testing exclusions. Jitter stays short of the next nominal time, so no
later candidate can fire first (`service/worker/scheduler/spec.go:333-375,403-406
@ v1.32.0`). The search can stop without building a whole day of matches.
Only a spec with exclusions needs to look
beyond a requested range for a hard stop. For such a spec the next-time
search continues across the 366-day preview horizon up to the spec end or
the last calendar year, 2100. A time outside the request ends the list only
after it survives exclusion. The spec end is checked before exclusion. Thus
a one-hour query can fail even with a limit of two weeks of one-second
candidates (`service/worker/scheduler/calendar.go:35`,
`service/worker/scheduler/spec.go:295-340` and
`chasm/lib/scheduler/scheduler.go:811-825 @ v1.32.0`).

| Setting | Production | Conformance | Effect |
|---|---|---|---|
| `scheduler.specWarnIterations` | 86,400 | Same | Continue and flag the search |
| `scheduler.specMaxIterations` | 1,209,600 | Live integer override, nonpositive disables | Return no next time at the bound |

These are the defaults passed to the compiled spec
(`common/dynamicconfig/constants.go:3517-3530`, `chasm/lib/scheduler/fx.go:22-23`
and `service/worker/scheduler/spec.go:304-324 @ v1.32.0`). A list query
turns a hard stop into the public invalid argument and discards its prefix.
Describe keeps the prefix. The engine keeps due actions and remembers the
next wakeup or the stop in the in-memory schedule store. This prevents each
tick from repeating the search or eventually firing a time beyond the bound.
The stop participates in idle retention without changing the pause flag,
notes or conflict token. Manual requests and independent list queries still run.

Count each search for a next time as the default workflow scheduler does.
For example, if two searches warn and the third hits the hard limit, the
scheduler records two warnings and one hard stop. Temporal creates schedules
on the workflow scheduler by default
(`common/dynamicconfig/constants.go:3159-3164` and
`service/frontend/workflow_handler.go:3843-3845,3868-3886 @ v1.32.0`).
Its counters carry the namespace name and `scheduler_backend=legacy`.
Each search that reaches the warning threshold increments
`schedule_compute_limit_warning`, even if the calendar ends without a match.
A search that hits the hard limit increments only
`schedule_compute_limit_exceeded`. Each increment produces one warning log
with the namespace and schedule ID
(`service/worker/scheduler/workflow.go:246-250,599-636` and
`common/metrics/metric_defs.go:627-629,1550-1557 @ v1.32.0`).

The scheduler counts the search that finds the next wakeup, including a
time past the range end. A tick publishes its results only if the schedule
and its previous wakeup still match. Later ticks use the saved wakeup.
Overlapping backfills can revisit a time even after it fires, so the
schedule remembers which resolved times produced warnings until the schedule
is updated. This set affects only reporting. Each new entry needs at least
86,400 distinct excluded seconds. Matching-time queries and describe previews
bypass reporting (`service/worker/scheduler/workflow.go:578-596,695-711,857-869,1107-1125,1152-1155,1173-1189 @ v1.32.0`).

A hard stop prevents further automatic searches until the schedule is updated.
Every successful `UpdateSchedule` recompiles the spec and clears the cache,
even when only the action, policies or state change. For example, after an
update to the notes alone, the next tick can count a second hard stop or
warn again for the same time. A patch, including a pause or unpause, leaves
the cache in place (`service/worker/scheduler/workflow.go:426-430,465-518,593-596,611-628,995-1011 @ v1.32.0`).

Only a full update sets `info.update_time`. When that time or the spec
changes, the store discards both the saved wakeup and the record of warnings.
The next automatic search skips actions before the update time, including
any earlier pending wakeup
(`service/worker/scheduler/workflow.go:711-719,1027 @ v1.32.0`).

### Phase D — reset

**D1. Linkage and chain (Req 16).** The base run's state already records
`reset_run_id` in the reset's own publication, closed base or not; describe now
carries it into `WorkflowExtendedInfo.reset_run_id` (`WorkflowExecutionDescription`
gains the field, filled by the engine's describe). The runtime's reset
(`crates/tokeira-runtime/src/runtime/reset.rs`) already tolerates a missing current
run: `find_latest_run` answers none, the publication expects no current run and makes
the new run current. Its reapply walk follows each run's continue-as-new event from the
base's events after the reset point, collecting signals in event order, and now stops
at a run that loads absent instead of failing the reset; any other load error still
fails it (`workflow_resetter.go:802-812 @ v1.32.0`). The walk needs no storage change.

A batch reset carries `post_reset_operations` in `BatchOperationParams::Reset` as
`BatchPostResetOverride` values (the kernel override change plus whether its pinned
version needs a task-queue membership check, which the kernel override cannot tell
from the deprecated deployment form). The batch translation and the direct reset share
`post_reset_versioning_overrides` (`crates/tokeira-edge/src/grpc/translate.rs`), and
each workflow's reset and the direct reset share `resolve_post_reset_overrides`
(`crates/tokeira-edge/src/workflow_service.rs`), which checks the overrides against the
base run and returns the pinned versions to reactivate after the reset commits. The
translation runs once, when the batch starts; an operation it refuses is kept in
`post_reset_overrides` as `Err(message)`, so the batch starts and each workflow's
reset fails with `InvalidArgument(message)` and counts as failed, as each reset the
batcher sends fails (`activities.go:739-750 @ v1.32.0`).

The batch also carries the reapply exclusions as a `ResetReapplyExclusions`, read
from `options` when it is set and otherwise from the deprecated top-level
`reset_reapply_type`, through `reset_reapply_exclusions`, the mapping the direct reset
uses (`activities.go:718-747`, `resetworkflow/api.go:233-259 @ v1.32.0`). Nexus events
are left out only when the exclude list names them. Each workflow's reset runs with the
request id `deterministic_request_id` derives from the job id, `reset`, the workflow id and the listed run id
(`crates/tokeira-edge/src/batch_engine.rs`; `activities.go:605-615, 740-744
@ v1.32.0`), in place of the batch request's id. The runtime's reset deduplicates by
that id against the current run and the reset's prepared run, so a repeated reset of
one execution in one job returns the first reset's run. The batch engine applies each
listed execution once and does not retry an item; the derived id makes a repeat
harmless all the same. The id is a version 5 UUID, and the edge computes its SHA-1
itself because no dependency in the lockfile gives the edge one. The parameters are
process-local, so no stored format changes.

The reapply walk gives the kernel each selected event with its original time
(`ReappliedEvent`). `reapply_nexus_event` (`crates/tokeira-kernel/src/kernel.rs`) finds
the pending operation by request ID, compares the scheduled event ID and applies the
event to it, or skips the event. A live start, a replayed start and a reapplied start
share `accept_nexus_start`, which takes the time to record. The written event has the
reset's time while the operation keeps the original one, so a start-to-close timeout
that has already passed fires at once. The new run publishes the starts, cancels and
timeouts that its final state still needs, so the reapply emits no dispatch of its own.
A callback that names the old run finds the operation through the workflow's current run.

`ReappliedEvent` carries no principal. The kernel stamps a reapplied event as it stamps
the reset's other new events, with the principal on the reset request. Terminating the
current run records that run's buffered events with their own principals.

Describe emits the deprecated `behavior` beside every override, and for a pinned one
`pinned_version = "<deployment>.<build>"`, through `described_versioning_override`
(`worker_versioning.go:1131-1144 @ v1.32.0`). Other responses that carry an override
keep the stored override alone. Describe's versioning info also carries the deprecated
`version` as `<deployment>.<build>` of its `deployment_version`, empty when there is
none (`worker_versioning.go:1115-1123 @ v1.32.0`).

### Phase E — registry, ledger, kept-clean suites

Registry skip for the in-process metric leaf; ledger amendments for the two keys;
verification of `limit.blobSize.*`; re-run of the kept-clean suites and the HTTP
basics after the fork's synchronized read; Ledger rows.

### Worker reply admission

Every request that names a namespace checks the name's byte length before
authentication and authorization. For example, a heartbeat with a 1,001-byte
name gets `INVALID_ARGUMENT` with "Namespace length exceeds limit." even if
the caller lacks permission to send heartbeats. The gRPC and HTTP APIs share
this check in `begin_with_worker_target`. The admin call `DescribeMutableState`
checks the request field separately because its authorization is cluster-wide.
Nexus HTTP checks the decoded name against the same limit before authenticating
the caller
(`service/frontend/fx.go:294-305,676-684,1064-1071`,
`common/dynamicconfig/constants.go:494-496`,
`common/rpc/interceptor/namespace_validator.go:37,111-137` and
`service/frontend/nexus_operation_http_handler.go:131-143 @ v1.32.0`).

For a named reply, `begin_worker_reply` authorizes and resolves the supplied
name before decoding the token. An unknown name returns `NOT_FOUND` even with
unreadable bytes. A token with an unknown namespace ID returns `NOT_FOUND`
for that ID. A token for another known namespace returns the mismatch error.
Both checks precede namespace state. For a standalone activity the outer
task namespace is checked independently of the component reference.
For an omitted name the decoder runs first and
`begin_worker_with_task_token_backfill` finds the name to authorize
(`service/frontend/fx.go:294-305`, `common/rpc/interceptor/redirection.go:259-275`,
`common/rpc/interceptor/namespace.go:44-50` and
`common/rpc/interceptor/namespace_validator.go:111-200,208-217,233-257,324-364 @ v1.32.0`).
Activity replies use the workflow or standalone activity decoder. Query replies
use the query waiter key and Nexus replies use the Nexus decoder.

Bind the admitted context, effective namespace, decoded token and checked scoped
provenance to the original action and token bytes. The seven activity, workflow
and query gRPC paths pass this crate-private value to internal handlers, following
`admit_activity_task_queue_poll` and `poll_activity_task_queue_admitted` in
`workflow_service.rs`. Public methods taking headers admit direct callers.
Both Nexus replies use the same ordering in `admit_nexus_task_token`. Headers,
shared state and task-local storage cannot confer admission.

Use the same value for owner selection, local handling after a route lookup and
conversion of an oversized activity reply to failure. For example, a large
heartbeat reaches the failure handler with the heartbeat authorization. Reusing
that decision on the receiving node preserves the API seen by the authorizer.
A remote owner checks the forwarded reply independently. Preserve token routing,
retry rules and feature switches.

### Oversized failures (Requirement 26)

The edge and runtime check the original protobuf size once. The edge replaces
a worker's failure above 2 MiB and passes 512 KiB to
`tokeira_proto::failure_limits::oversized_failure`. Workflow and standalone
activity retries use `stored_activity_failure` and pass 4 KiB above the 4 KiB
threshold. The server failure wraps the result of `truncate_failure` even
when the cause has no fields. It adds its own bytes, so a 4,097-byte ASCII
message alone leaves 4,096 message bytes in the cause. Reading a stored
failure never applies the rule again
(`service/frontend/workflow_handler.go:1285-1302,1884-1900,2010-2026`,
`service/history/workflow/mutable_state_impl.go:7111-7131` and
`chasm/lib/activity/activity.go:1396-1410 @ v1.32.0`).

The order of the charges determines which characters survive. The application
type gets first use of the budget, before the charge for failure information.
Source, message and stack trace follow. Each nonempty prefix costs four bytes
beyond its UTF-8 length. A character that cannot fit at the start of a field
leaves the budget available to the next field. Subtraction can stop at zero
because a negative balance also yields empty text. Each nested cause needs
more than four bytes left and gets the balance less four. The depth count
starts at the original failure, so its twentieth cause can still keep text
(`common/failure/failure.go:48-90` and `common/util/strings.go:9-19 @ v1.32.0`).

## Data Models

| Type | Change | Contract source |
|---|---|---|
| `StartWorkflowResult`, `SignalWithStartResult` (runtime) | `+ first_execution_run_id: RunId`; `Rejected` also `+ start_request_id: String` | `WorkflowExecutionStartedEventAttributes.first_execution_run_id`; `WorkflowExecutionAlreadyStartedFailure` |
| `WorkflowCommand::ContinueAsNewWithBackoff` (kernel) | `{ command: Box<WorkflowCommand>, backoff: Duration }`, wrapping `ContinueAsNew` only | `ContinueAsNewWorkflowExecutionCommandAttributes.backoff_start_interval` |
| `Transition` (kernel) | `+ current_run_seen: Option<CurrentRunSeen>`, set by the runtime on a start and not stored | `common/persistence/sql/execution.go:108-165` |
| `CommitResult::CurrentExecutionConflict` (storage) | `existing_open: bool` in place of the run's status, which the DSQL store doesn't read | `common/persistence/sql/errors.go:10-41` |
| Update registry entry (runtime) | `+ distinct_update_count` per run | `history.maxTotalUpdates` |
| `AdmittedUpdateRequest` (kernel) | the admitted `update.v1.Request`: `update_id`, `identity`, `update_name`, `header` and `input` (each optional), `request_id`, `completion_callbacks` and `links`, the last two as encoded messages | `update.v1.Request` |
| `UpdateRegistryEntry` (runtime) | holds `request: AdmittedUpdateRequest`, which is also what the registry hands out for delivery | `update/update.go:320-352` |
| `UpdateWorkflowExecutionRequest` (edge DTO) | `+ header`, `+ identity`, `+ completion_callbacks`, `+ links`, shared by the update operation of `ExecuteMultiOperationRequest` | `update.v1.Request` |
| `HistoryEventKind` (kernel) | `+ WorkflowExecutionUpdateAcceptedV2`, `+ WorkflowExecutionUpdateAdmittedV2`, `+ WorkflowExecutionUpdateCompletedV3`, appended; the earlier update variants are read and not written | `historybuilder/event_factory.go:432-474` |
| `UpdateProtocolBody` (kernel command) | `Accepted` carries `accepted_request: Option<AdmittedUpdateRequest>`; `Completed` `+ identity`; `+ CompletedWithEmptyOutcome` | `update.v1.Acceptance.accepted_request`, `update.v1.Response.meta`, `update.v1.Outcome` |
| `UpdateEventOutcome` (kernel) | `+ Empty`, appended; stored only in TKH3 batches and in snapshots from version 9 | `update/validation.go:80-88` |
| `MultiOperationError` (runtime) | `+ StartDeduped` | `StartOutcome` `StartDeduped` (`startworkflow/api.go:887-900`) |
| Request-id info (runtime) | signal entries `{event_type: SIGNALED, event_id: Option, buffered: bool}` behind the override, in the one map that holds start and update ids; start deduplication passes over them, where `1.32.0` keeps two maps that describe merges | `WorkflowExtendedInfo.request_id_infos`; `describeworkflow/api.go:173-182, 295-310` |
| `BufferedAction` (runtime) | `+ manual: bool`; `handle_due_action` takes an `ActionOrigin` | `workflow.go:727, 750-753, 1376-1414` |
| Schedule record (runtime) | resolved `catchup_window`; `state_size_bytes` derived at describe | `spec_processor.go:242-249`, `scheduler.go:745` |
| Pause gate (edge consult site) | production `false`; conformance override `frontend.WorkflowPauseEnabled` | `constants.go:3634-3638` |
| Backlinks policy (config) | conformance override `history.enableCHASMSignalBacklinks`, default `false` | `constants.go:3224-3231` |
| Batch reset operation (`BatchOperationParams::Reset`) | `+ post_reset_overrides: Result<Vec<BatchPostResetOverride>, String>`, `+ reapply_exclusions: Result<ResetReapplyExclusions, String>` | `BatchOperationReset.post_reset_operations`, `options.reset_reapply_type`, `options.reset_reapply_exclude_types`, `reset_reapply_type` |

## Replay signatures (2026-09-15, engine `d019b605`, fork `4d71235ef`)

| Suite | Result | Failing assertion |
|---|---|---|
| `TestUpdateWithStartSuite` | 32 pass / 8 fail | `TestReturnUpdateRateLimitError`: "An error is expected but got nil" (`:5809`); `retry_request_once_when_workflow_was_not_started`: "failed to poll workflow task: context deadline exceeded" (`:5686`); `only_send_update/and_{accept,reject}`: `s.NotNil(startResp.Link)` (`:5169`, `:5226`) |
| `TestUpdateWorkflowSdkSuite` | 5 pass / 2 fail | `TestUpdateSameRequestIDDeduplicatesCallbacks`: expected 2 callbacks, got 0; override `history.enableUpdateCallbacks` not delivered |
| `TestPauseWorkflowExecutionSuite` | 1 pass / 24 fail | override `frontend.WorkflowPauseEnabled` not delivered; 63× "TemporalPauseInfo search attribute should exist" (`:2303`); 21× `DescribeWorkflowExecution` "context deadline exceeded" over 25 attempts (`:2290`); unpause validation returned `NotFound` before `InvalidArgument` (`:1170`) |
| `TestContinueAsNewTestSuite` | 8 pass / 5 fail | three `FirstExecutionRunId` equalities against `""`; `TestContinueAsNewWithDelayStart`: expected 1s, actual 992.672ms (`:558`) |
| `TestResetWorkflowTestSuite` | 16 pass / 2 fail | `CurrentExecutionMissing`: `reset_run_id` `""` (`:1141`) |
| `TestWorkflowResetTestSuite` | 9 pass / 4 fail | `ResetWorkflowWithOptionsUpdate`: describe override lacks deprecated `behavior`/`pinned_version` (`:314`); `BatchResetWithOptionsUpdate`: no options-updated event (`:414`); metric leaf (`:197`) |
| `TestNilSearchAttributeSuite` | 4 pass / 3 fail | present-but-empty `SearchAttributes` (`:131`) and `Memo` (`:296`) |
| `TestLinksTestSuite` | 2 pass / 14 fail | six leaves: "nexus endpoint not found: __temporal_system" (`:923`, D5); `request_id_infos` missing the signal request id (`:68`, `:354`); proto mismatch on links |
| `TestScheduleV1` | 38 pass / 11 fail | `NotIn`: "unsupported schedule query"; `RecentActionsCapped`: 6 > 5 (`:1811`); `RequestIDTooLong`: no error (`:4675`); `BlobSizeLimit`: `FailedPrecondition` memo rejection first (`:4762`); backfill leaves: `RunningWorkflows` never empties on a paused schedule (`:4514`) |

## Correctness Properties

*A property is a characteristic that holds across all valid executions — the bridge
between the specification and a machine-checkable guarantee.*

### Property 1: Chain head propagates to every start-path outcome

*For any* lineage built from starts, retries, cron successors, continue-as-new
successors, and resets, and any `StartWorkflowExecution` or
`SignalWithStartWorkflowExecution` request resolving to a run in it, the response or
AlreadyStarted_Failure carries `first_execution_run_id` equal to that run's
Chain_Head, and the failure carries the run's start request id. The runtime's
update-with-start result carries the same Chain_Head; Property 5 states which start
legs put it on the wire.

**Validates: Requirements 1.1, 1.2, 1.3, 1.4, 1.5, 1.6**

### Property 2: Continue-as-new backoff arithmetic

*For any* command backoff `b ≥ 0`, lifetime `l ≥ 0`, and minimum interval `m`, the
continued-as-new event carries `b`, and the successor's first-task backoff equals
`max(b, m − l)` when `l + b < m` and `b` otherwise. *For any* closing time `now`,
start `s` and execution time `e`, the lifetime `l` is `now − e` when `now ≥ e` and
`max(0, now − s)` otherwise.

**Validates: Requirements 2.1, 2.2, 2.3**

### Property 3: Total-updates limit at admission

*For any* sequence of update requests on one run with limit `M`, a request with a
new update id is rejected `FAILED_PRECONDITION` exactly when `M` is non-zero and the
count of distinct update ids already admitted or completed is at least `M`; zero
disables the limit (`service/history/workflow/update/registry.go:438-444 @ v1.32.0`).
The rejection message equals the full formatted string from `registry.go:446-449`,
with `M` interpolated, and the test compares the whole text. Retried requests with a
seen `(request_id, update_id)` never change the count.

**Validates: Requirements 3.1, 3.2, 3.6**

### Property 4: Update-with-start re-executes once on a closing abort

*For any* update-with-start whose update leg aborts because the target closes, with
no run started by the request, exactly one re-execution occurs; a second abort yields
`ABORTED`; a request that did start a run is never re-executed.

**Validates: Requirements 3.3, 3.4**

### Property 5: Running-workflow start leg

*For any* update-with-start that applies its update to a running run without
starting one, the start leg reports `started = false`, `status = RUNNING`, the
Started_Event_Ref_Link of that run, and an empty `first_execution_run_id`. *For any*
whose update had already completed, the start leg reports `started = false` and the
run's status with no link and an empty `first_execution_run_id`, and the update leg
carries no link. *For any* that started a run, the start leg names that run's
Chain_Head.

**Validates: Requirements 1.8, 3.5, 3.7**

### Property 6: Update response link by outcome

*For any* completed update request, the response link is the `"Update rejected"`
workflow link when it was rejected with a failure and the `UPDATE_ACCEPTED` request-id
link otherwise. A rejection without a failure is answered with an empty one.

**Validates: Requirements 4.1, 4.2**

### Property 7: Signal links are unconditional and idempotent

*For any* signal or signal-with-start request with request id `r`, the response link
is the `SIGNALED` request-id link for `r`; a repeated request with `r` returns the
same link and adds no event.

**Validates: Requirements 5.1, 5.2, 5.3**

### Property 8: Request links land on the produced event

*For any* start, signal, cancel, or terminate request carrying `links`, the event the
request produces carries exactly those links.

**Validates: Requirements 5.4**

### Property 9: Signal request-id infos follow the override

*For any* signal admitted while the Backlinks_Override is on, `request_id_infos`
holds `SIGNALED` with `buffered = true` while a workflow task is in flight and the
real event id after a flush that runs while the override is on, and reset rebuilds
it. While the override is off nothing is recorded or resolved: a signal admitted then
has no entry, even once the override is on, and a flush, a reset's included, leaves a
buffered entry buffered. An entry of an attached start or an update never changes when a
signal with its id is taken, buffered, flushed or copied by a reset.

**Validates: Requirements 5.5, 5.6, 5.7**

### Property 10: Nil-map omission

*For any* memo or search-attribute map, on the start, continue-as-new and child-start
history events the emitted message is absent when every value is nil under
`isNilPayload`, and present without the nil keys otherwise. On describe the message is
always present, without the nil keys.

**Validates: Requirements 6.1, 6.2, 6.3, 6.4, 6.5, 6.6**

### Property 11: Callback precondition

*For any* update request carrying callbacks without a request id, the refusal is
`INVALID_ARGUMENT` with the exact message and comes last: a paused, failing or closing
workflow refuses first, and for an id the run does not know so does every update
limit; a refused request leaves the run's state and history unchanged. Callbacks with a
request id are accepted and never registered while the feature is off. Update-with-start
fails its update leg the same way unless the update already completed
(`update.go:320-334, 384-395`, `validation.go:47-69`,
`multioperation/api.go:189-283 @ v1.32.0`).

**Validates: Requirements 7.1, 7.2, 7.4**

### Property 12: Status message truncation

*For any* outgoing status, the message is unchanged when at most 4000 bytes and equals
the UTF-8-safe prefix plus `"... <truncated>"` with at most 4000 bytes otherwise,
and never splits a code point; the code is unchanged, and the status carried in
`grpc-status-details-bin` keeps its code and details and takes the same message
(`common/util/strings.go:9-20`,
`common/rpc/interceptor/service_error_interceptor.go:54-63 @ v1.32.0`).

**Validates: Requirements 9.1, 9.2**

### Property 13: Pause gate and validation order

*For any* pause or unpause request, the first violated rule in the documented order
determines the error: for pause the gate, then reason, request id and identity length;
for unpause the three lengths. The gate is consulted before any field is validated or
the workflow is resolved.

**Validates: Requirements 10.1, 10.2, 10.3, 10.4**

### Property 14: Not part of this campaign

Requirement 11 leaves pause behaviour beyond the gate and the validation order outside
this campaign, so no property covers it. The number stays unused so that the
properties after it keep theirs.

### Property 15: Manual schedule actions bypass gates

*For any* schedule state (paused or not, any remaining-actions count, any catchup
window) and any backfill range or trigger, every matching time in the range produces
exactly one start, `remaining_actions` is unchanged, and completions are reconciled.

**Validates: Requirements 12.1, 12.2, 12.3, 12.4, 12.5**

### Property 16: Schedule list caps and validation order

*For any* schedule with `n` recent actions and `k` future times, the list entry
carries `min(n, 5)` latest actions and `min(k, 5)` earliest times; for any update
request carrying any set of faults, the refusal is the first fault's in the order
request-id length, start action, spec durations, payload size, memo rejection; and for
any create request, the first in the order scheduler workflow ID, request ID set,
request-id length, spec durations, start action's workflow ID.

**Validates: Requirements 13.1, 13.2, 13.3, 13.4, 13.5, 13.6, 13.7, 13.8**

### Property 17: Schedule-id filter algebra

*For any* set of schedules and any query over `ScheduleId` with the eight operators
combined by `AND`/`OR`, list and count return exactly the schedules satisfying the
predicate.

**Validates: Requirements 14.1, 14.2, 14.3**

### Property 18: Schedule describe resolution

*For any* schedule, the described catchup window is `resolve(w)` (365 days for unset or
non-positive, else `max(w, 10 s)`), `state_size_bytes` is positive and deterministic,
and a closed scheduled run pauses the schedule iff `pause_on_failure` and the status is
`FAILED` or `TIMED_OUT`.

**Validates: Requirements 15.1, 15.3, 15.4**

### Property 19: Reset linkage and chain reapply

*For any* continue-as-new chain, any run of it deleted after the base (the current
run included) or none, and a reset of the base by run id, the base run's
`reset_run_id` names the new run, the new run is current, and the reset run replays
the base's signals after the reset point and those of every later run in order,
stopping at the deleted run.

**Validates: Requirements 16.1, 16.2, 16.3**

### Property 20: Eager dispatch guards

*For any* completion with `k` eager-requested activities, all `k` are returned inline
unless the workflow is paused or the routing is versioned without the workflow build
id, in which case none are.

**Validates: Requirements 8.1, 8.2, 8.3**

### Property 21: A closed run answers only an update it completed

*For any* closed latest run that never saw an update, admitted it and closed before
accepting it, accepted it and closed before completing it, or completed it, and any
start request id and reuse policy, an update-with-start for that update returns the
stored outcome and changes nothing exactly when the run completed the update.
Otherwise the call goes to the start: a start whose request id started the closed run
is answered `StartDeduped`, `REJECT_DUPLICATE` is answered `ALREADY_EXISTS`, both
changing nothing, and `ALLOW_DUPLICATE` starts a run that takes the update and
becomes the latest.

**Validates: Requirements 3.7, 3.8, 3.10**

### Property 22: Refusal order where a call goes to the start

*For any* call that goes to the start (no workflow; a running workflow under `FAIL`
or `TERMINATE_EXISTING`; a closed run under `REJECT_DUPLICATE` or `ALLOW_DUPLICATE`,
or one started by the start's request id) and any combination of a fault among
history's checks of the start, a pinned version absent from the task queue, an update
request at the in-flight payload limit, callbacks without a request id, and Tokeira's
own refusal, the answer is the first that applies
in Requirement 3.9's order, on the leg that owns it with the other aborted, and a
refused call changes nothing. Tokeira's own refusal applies only where a run is about
to start; with nothing refused, a run starts.

**Validates: Requirements 3.9, 3.10, 7.4**

### Property 23: The worker's update request is the request history records

*For any* update request (header; no arguments, empty arguments or payloads with
metadata values of any bytes; identity, `request_id`, callbacks and links) sent by
`UpdateWorkflowExecution` or as the update operation of an update-with-start that
starts a run or applies the update to the running workflow, the update request the
worker receives is that request, and it equals the request an SDK rebuilds from
history on each path: the accepted event's `accepted_request` when the owner holds the
request, the same when the owner has lost it and the worker echoes what it received,
and the admitted event's request where a reset reapplied the update and the accepted
event carries none. A later caller that names a held update changes neither.

**Validates: Requirements 19.1, 19.2, 19.3, 19.4, 19.5**

### Property 24: Update events record what `1.32.0` records

*For any* admitted request, worker identity and sequencing event id, an acceptance
writes an accepted event carrying the request, or none when an admitted event of the
run carries the update, and a completion writes a completed event carrying the
worker's identity. *For any* base history, a reset reapplies each accepted event that
carries a request, and each admitted event, as an admitted event with that request,
and nothing for an accepted event without one. An acceptance without a request, for
an update no admitted event carries, is refused as not found.

**Validates: Requirements 20.1, 20.2, 20.5, 20.6, 20.11**

### Property 25: Update event forms

The three variants that carry the request and the worker's identity round-trip
through the history codec, and a batch of them, kept as literal bytes, pins each
variant's position and the order of the request's fields. A batch written with the
earlier variants, kept as literal
bytes, decodes to the events it was written as and re-encodes to the same bytes, and
each earlier variant renders the history it rendered: the update's id, name and
arguments, origin `REAPPLY`, an empty completed identity.

**Validates: Requirements 20.8**

### Property 26: Start deduplication follows the recorded entry

*For any* run with any set of recorded request ids, signals' among them, and any
start request id, a start whose id has an entry other than a signal's is answered
`started = true` when that entry is the start event's and `started = false`
otherwise, including for the id that started the run once an update has replaced
its entry; an id whose only entry is a signal's, or none, is a retry of the start
when it is the id that started the run, and is otherwise left to the policies.
*For any* conflict and reuse policy, a signal-with-start whose create loses to
another run is answered `started = false` from that run, which it leaves unchanged,
exactly when the run records the call's id other than as a signal's, whether the run
is open, closed or already followed by another run, and however many creates the call
lost before. For example, a run started by the same request id answers the call
even after it completes under `REJECT_DUPLICATE`. In every other case
signal-with-start recognises only the run it is itself creating. A call that only
loses ends at its deadline.

**Validates: Requirements 21.1, 21.2, 21.3, 21.4, 21.5**

### Property 27: Worker reply admission order

*For any* of the nine replies, a named, omitted, unknown or overlong namespace,
an empty, unreadable or valid token and an allowing or denying authorizer, the
first error follows Requirement 25. The length check precedes authentication
and authorization. An overlong name skips both, as does an omitted name
with an empty or unreadable token. An authorized reply for an unknown name
returns `NOT_FOUND` before token decoding, including for an empty or unreadable
token. For a known name, an unknown token namespace ID returns `NOT_FOUND`,
a different known ID returns `INVALID_ARGUMENT`, and either error precedes
a namespace state error.
Each node authorizes the original API at most once, including after routing,
local fallback and conversion to failure.

**Validates: Requirements 25.1–25.5**

### Property 28: Oversized failures keep the longest prefixes in field order

*For any* activity failure, retry storage SHALL preserve its bytes through
4 KiB and keep a retryable server failure with a cause above that threshold.
*For any* failure and truncation budget, each retained string SHALL be the
longest UTF-8 prefix allowed by the bytes left after earlier fields. Each
level SHALL keep only application or server information with its original
retry flag and follow a nested cause exactly when its budget and depth allow.

**Validates: Requirements 26.1, 26.3, 26.4**

### Property 29: Only consecutive excluded candidates count

*For any* finite sequence of interval and calendar matches, exclusion set
and positive limits, the runtime SHALL agree with a walk of the sorted
distinct nominal times. Each run of exclusions that reaches the warning
threshold without hitting the hard limit produces one warning. The first
run reaching the hard limit ends the walk with one hard stop, preserving
all earlier accepted times and warnings.
Duplicate inclusions, duplicate exclusions and gaps leave the outcome unchanged.

**Validates: Requirements 27.1, 27.2, 27.3, 27.5, 27.6**

### Property 30: Continue-as-new timeout selection

*For any* nonnegative command and predecessor timeouts, the runtime SHALL
choose the first positive run timeout from the command and the predecessor,
then take the smaller of that and the execution timeout, ignoring absent
limits. The task timeout SHALL be the least of the first positive value
from the command, predecessor and 10 seconds, the 120-second maximum and
any resulting run limit.

**Validates: Requirements 28.1, 28.2, 28.3, 28.4**

### Property 31: Reapplied Nexus events follow their operation

*For any* set of pending operations, started or not, and any sequence of Nexus events
that name them by matching or mismatched request ID and scheduled event ID, the reset
writes exactly the events that a fold over the pending operations accepts, and leaves
the operations as that fold leaves them.

**Validates: Requirements 16.9**

### Property 32: Presence and deadlines are independent

*For any* pair of omitted, zero or positive execution and run durations,
admission SHALL preserve the execution field and the run field except
where a positive execution limit supplies or shortens the run. Only
the positive results SHALL enter workflow state.

**Validates: Requirements 28.8, 28.9, 28.11, 28.15**

### Property 33: Execution deadline rounding

*For any* start instant, first task delay and positive execution timeout,
the recorded deadline SHALL equal the nearest millisecond to the sum of
the instant and the timeout alone. An omitted timeout has no deadline.

**Validates: Requirements 28.17, 28.19**

### Property 34: Pending activity schedule and expiration

*For any* sequence of edits, restores, resets, pauses and retries, the
attempt time follows the current schedule. The expiration used by Describe
and backoff equals the one from the scheduled event. Only a policy and a
positive timeout in that event supply a limit.

**Validates: Requirements 29.1, 29.2, 29.11, 29.12**

### Property 35: Outbound circuit breaker

*For any* sequence of admissions, clock steps and results on a retained
destination, the runtime admits the same calls as the default breaker.
Only outcomes from the current generation count. In particular a reply
from before the sixth failure cannot close an open breaker. The indexes
for open deadlines, eviction and pending work SHALL agree with a walk
of the entries after every change.

**Validates: Requirements 30.1, 30.2, 30.3, 30.4, 30.6**

### Property 36: Every reader gets the outcome that the worker sent

*For any* accepted update, a response whose outcome is set but empty leaves the run in
the state that a success leaves it in, and only the recorded outcome differs. The
event, the waiting caller, a repeat of the update and a poll after a restart each
return an `Outcome` that is set and has no value. A replay rebuilds the same run, and
a reset reapplies nothing for the completed event. A stored batch or snapshot takes
the newer version exactly when it holds an empty outcome or another part that needs
it.

**Validates: Requirements 20.13**

### Property 37: A start is refused for a current run that its caller didn't see

*For any* current run, open, closed or none, and *for any* run that the caller of a
start says it saw, both stores refuse the start exactly when the current run is open,
or is closed and not the one seen, and a refused start changes nothing. *For any*
conflict and reuse policy and any winner that closes before the start commits, a
start, an update-with-start and a signal-with-start answer as they do for a winner
that closes later. A schedule's action follows such a winner in a second try. Without a
race, a start after a closed run is not refused.

**Validates: Requirements 21.6**

### Property 38: A signal's event is where its record says

*For any* sequence of signals, other requests and workflow tasks, and for every way that a
worker's task ends (completion, failure, timeout, a full buffer, a reset, a termination, a
workflow timeout, or a close that hasn't seen the signal), each signal's event is in the
run's buffer or in the first batch at or after the transition that its record names, and
never in both.

**Validates: Requirements 21.7**

### Property 39: A run takes one signal for each request id, whatever else holds the id

*For any* run that holds a request id for its start, an attached start, an update, a
cancellation or a reset, or doesn't hold it, a signal or signal-with-start with that id adds
one signal. A repeat by either call, before or after the signal's workflow task completes,
changes nothing. Once the run has closed, a repeat succeeds and a signal that it never took
is refused, also when a reset made the run and copied that signal, and whether or not a
later run has used the id. This also holds for two copies that race, for a run that closes
between the two submissions, for a lost answer, and for a commit that lands while the run is
asked. If the run is deleted then, the signal finds no run. For a history of 51,200 events
the answer costs at most 21 reads.

**Validates: Requirements 21.7**

### Property 40: A request is carried out whatever else used its request id

*For any* run that holds a request id for its start, an attached start, an update, a
cancellation or a signal, in any combination or not at all, a cancellation, a pause, an
unpause and a start that attaches with that id are carried out, unless the run's own state
says that they are repeats. A repeat changes nothing, and the signal with that id is still
delivered exactly once. This also holds while a worker holds a workflow task, for two
copies of a start that arrive together, for one id used for every pause and unpause, for
a start that attached to the base run of a reset, and for one id used for every options
update, unpause and reset of an activity.

**Validates: Requirements 21.8, 21.10**

### Property 41: A message is taken only in a state that allows it

*For any* update that the run doesn't know, has admitted, has accepted or has completed,
*for any* sequence of acceptances, rejections and responses in one completion, and
wherever the command that closes the workflow stands among them, the first message that
the update's state doesn't allow fails the workflow task and names that state. An
acceptance in a state that allows it fails the task if it doesn't name the message it
answers. A completion without such a message is taken.

**Validates: Requirements 20.14, 20.15, 20.16**

### Property 42: A call on a run that is deleted while it is handled finds no run

*For any* call that takes the key of a run, and *for any* of the reads that it makes, if the
run is deleted before that read, with or without its history, the call fails with
`Reject::MissingRun`, or for an update that the run knew with not found. It succeeds only
if it had committed before the deletion, or, for a call that only reads, if it had read the
run's state for the last time.

**Validates: Requirements 21.7**

## Outbound delivery and Describe

A host pauses a destination after six consecutive failures. For example,
if six starts to `payments` fail in one namespace, cancellations there and
starts in another namespace still run. The broker shares the volatile
breaker with all publishers on this host. A success clears the count.
The first call strictly after 60 seconds is the only probe. Success closes
the breaker and failure starts another interval. Each state change and
each new entry gets a distinct generation so late results have no effect
(`service/history/circuitbreakerpool/fx.go:21-51`,
`common/dynamicconfig/constants.go:2378-2380`,
`common/circuitbreaker/circuitbreaker.go:54-70` and `go.mod:49 @ v1.32.0`,
sony/gobreaker v1.0.0 `gobreaker.go:147-166,189-194,277-345,364-378`).

Tokeira measures the open interval with the runtime clock so that the
driver and operation deadlines use the same time. A backward wall-clock
step lengthens the interval by the size of the step. A forward step
shortens it by as much. For example, a ten-second step forward halfway
through leaves twenty seconds. No refusal holds work past that interval.
One probe can then run while other calls wait for its result. Temporal
uses Go's monotonic clock reading when available (sony/gobreaker v1.0.0
`gobreaker.go:280,297,337-343,376` and Go 1.26.8
`src/time/time.go:281-287,1170-1192,1347-1360`).

| Delivery | Destination in the source namespace | Failure |
|---|---|---|
| Nexus invocation | Endpoint name | Retryable handler errors and other call errors, with the exceptions below |
| Nexus cancellation | Endpoint name, independent of invocation | Same rule |
| Workflow completion callback | Scheme and decoded host, including any explicit port | Retryable invocation outcome |

Service errors, operation results including errors, terminal handler
errors, processor failures, oversized bodies, invalid tokens and timeouts
below the minimum clear the count. The synchronous system endpoint resolves
processor and internal service failures locally and has no cancellation
delivery. A worker reply and its request timeout share one permit. Losing
ownership, draining, closing the run or expiring the operation frees the
probe without fabricating a result. An unanswered worker request that
reaches its own timeout counts as a retryable failure
(`components/nexusoperations/tasks.go:19-22,94-96,167-177`,
`components/nexusoperations/executors.go:339-343,797-801,1023-1047,1117-1145`,
`chasm/lib/nexusoperation/config.go:38-40,60-65`,
`chasm/lib/workflow/nexus_commands.go:38-45`,
`chasm/lib/callback/statemachine.go:23-27,40-47` and
`chasm/lib/callback/invocable_outbound.go:31-36 @ v1.32.0`).

A refusal makes no write. Existing schedule-to-start and schedule-to-close
deadlines still apply. Expiring a backoff independently restores scheduled
state (`components/nexusoperations/statemachine.go:259-266,546-552 @ v1.32.0`).
The counter `tokeira_runtime_outbound_circuit_breaker_blocked_total` labels
only the kind of delivery (`service/history/queues/executable.go:950-981`
and `common/metrics/metric_defs.go:1186 @ v1.32.0`).

**Bounded memory.** Caller-selected hosts must not exhaust a node. Tokeira
uses the outbound driver's 4,096 retry slots as the bound for remembered
destinations. A clean idle entry disappears immediately. At capacity the
least recently used idle closed entry goes first. Only an entirely open
or half-open table evicts the oldest such entry. An evicted destination
starts closed and can receive six more attempts. If all closed entries
have calls in flight, a new destination can proceed without retaining a
streak. This preserves active calls and keeps unrelated work moving.
Ordered indexes identify the oldest idle or blocked destination and the
next open deadline. Each held destination contributes at most one wakeup
time, so changing a deadline does not visit every waiting operation.

**Discovery and wakeup.** A commit publishes a fresh descriptor directly
to the driver. The ordinary scan still recovers a lost publication. It may
need one source read to learn an endpoint. The driver remembers up to
4,096 fresh and 4,096 held descriptors by incarnation. A held descriptor
uses the same page budget as a future retry. It occupies no connection
or delivery slot and requires no further delivery read of the run or
history. The independent timeout and callback recovery scans continue.
A missing outbound state can cost the immediate hint. The publisher
still wakes the scan and publishes every other dispatch in the commit.

Only a delivery's own breaker can refuse it
(`service/history/queues/executable.go:950-981 @ v1.32.0`). For example,
a scan can deliver a start to `orders` even after `payments` fills every
slot. When held descriptors fill the table, the driver records a 64-bit
fingerprint of the whole incarnation and its open deadline. There are
65,536 slots, one retry table for each of the 16 stream visits in a pass.
The pairs cost up to 1 MiB. Indexes for expiry and closure add about
6 MiB of keys and values, plus tree overhead. The expiry index also checks
the full incarnation, so even a fingerprint collision cannot refuse
another operation. An entry leaves on admission, closure or expiry.
At capacity the earliest deadline goes first. A forgotten operation or
one without a known deadline during a probe may need another run read
when its page comes around, within the same page and concurrency limits.

Temporal reschedules a refusal on a backoff from three seconds to five
minutes (`common/util.go:84-86` and
`service/history/queues/executable.go:950-964 @ v1.32.0`). Tokeira wakes
at probe eligibility to avoid polling a known outage. A successful probe
wakes the driver or callback scanner. Each turn uses the existing page,
concurrency and scanner limits to avoid a burst.

**Describe.** A scheduled start or cancellation reports `BLOCKED` with
`The circuit breaker is open.` during the open interval and the probe
(`service/history/api/describeworkflow/api.go:724-735,784-796 @ v1.32.0`).
The source home delivers and answers Describe. `ensure_local` refuses
a known remote route. A routing miss can fall back locally and an absent
breaker means `SCHEDULED`. Reading creates no entry and sends no peer call.

A scheduled callback stays `SCHEDULED` with an empty reason. For example,
delivery to `https://example.org/a` uses `callback.invoke` and
`https://example.org` by default. Workflow Describe checks
`callbacks.Invocation` and the full URL, so it sees a closed breaker.
Standalone activity Describe maps the scheduled state directly
(`common/dynamicconfig/constants.go:3140-3143,3211-3215`,
`chasm/callback.go:4`, `chasm/lib/callback/library.go:33-35,46-51`,
`chasm/registrable_task.go:169-175,192-198`, `chasm/library.go:58-59`,
`components/callbacks/tasks.go:12`,
`service/history/api/describeworkflow/api.go:583-592,633-639` and
`chasm/lib/activity/activity.go:1943-1974 @ v1.32.0`).

## Error Handling

| Condition | Internal error | External status / message |
|---|---|---|
| Update id count at limit | `UpdateAdmission::TotalLimit` | `FAILED_PRECONDITION`, message per `registry.go:445-450` |
| Multi-op limit failure | `MultiOperationError` | first `"Operation was aborted."`, second the limit message |
| Second closing abort | `MultiOperationAborted` | `ABORTED` |
| Callbacks without request id | `UpdateCallbacksWithoutRequestId` (kernel `Reject::UpdateCallbacksWithoutRequestId`) | `INVALID_ARGUMENT` `"invalid *update.Request: request_id is required when completion_callbacks are set"`; on update-with-start, the update leg |
| Update-with-start's update request at or over the in-flight payload limit, where the call goes to the start | `MultiOperationError::UpdateFailed` carrying `Reject::UpdateLimitExceeded` | update leg `RESOURCE_EXHAUSTED` `"limit on total payload size of in-flight updates has been reached (<limit> bytes)"`; start leg `"Operation was aborted."` |
| Update-with-start that goes to the start while the latest run records the start's request id | `MultiOperationError::StartDeduped` | start leg `UNAVAILABLE` `"Workflow was not started: StartDeduped"`; update leg `"Operation was aborted."`; top level `UNAVAILABLE` `"Update-with-Start could not be executed."` |
| Start or update-with-start that loses the current run in every round | `tonic::Status` or `MultiOperationError::StartLost` | `UNAVAILABLE` `"another call changed the workflow's current run each time this start was tried"`, on update-with-start as the start leg; update leg `"Operation was aborted."` |
| Worker's message for an update whose state doesn't allow it | `Reject::BadUpdateMessage` | the workflow task fails with `BAD_UPDATE_WORKFLOW_EXECUTION_MESSAGE`; `INVALID_ARGUMENT` `"invalid state transition attempted for Update <id>: received *update.<type> message while in state <state>"` |
| Pause with gate off | `EdgeError::Unimplemented` | `UNIMPLEMENTED` `"workflow pause is not enabled for namespace: <ns>"` |
| Pause/unpause field too long | `EdgeError::BadRequest` | `INVALID_ARGUMENT` `"reason is too long."` / `"request id is too long."` / `"identity is too long."` |
| Pause/unpause without a workflow id | `EdgeError::BadRequest` | `INVALID_ARGUMENT` `"Can't load workflow execution.  WorkflowId not set."` |
| Schedule request id too long | same | `INVALID_ARGUMENT` `"RequestId length exceeds limit."` |
| Schedule create without a request id | same | `INVALID_ARGUMENT` `"RequestId is not set on request."` |
| Schedule or start-action workflow ID too long | same | `INVALID_ARGUMENT` `"WorkflowId exceeds maximum allowed length (<length>/1000)"` |
| Schedule start action without a workflow type, or with a cron schedule or ID reuse policy | same | `INVALID_ARGUMENT` `"WorkflowType is not set on request."` / `"Scheduled workflow must not contain CronSchedule"` / `"Scheduled workflow must not contain WorkflowIDReusePolicy"` |
| Schedule update without a start action | same | `INVALID_ARGUMENT` `"Only StartWorkflow action is supported for schedules"` |
| Schedule patch missing, or notes too long | same | `INVALID_ARGUMENT` `"Patch is not set on request."` / `"Schedule notes exceeds limit."` |
| Schedule payload over blob limit | same | `INVALID_ARGUMENT` per `CheckEventBlobSizeLimit` |
| Invalid schedule duration | same | `INVALID_ARGUMENT` `"Invalid schedule spec: interval is not a valid duration: …"` / `"… phase …"` |
| Matching-times query reaches the exclusion bound | `ScheduleError::InvalidArgument` | `INVALID_ARGUMENT` `"the schedule calendar specification has too many exclusions. Please modify the specification."` |
| Unsupported schedule query | existing | `INVALID_ARGUMENT` `"unsupported schedule query"` |
| Status message over 4000 bytes | — | same code, truncated message |

## Testing Strategy

- **Property tests (required, ≥100 iterations):** Properties 1–13 and 15–23 as
  `proptest` suites: 1, 9, 19 in `tokeira-runtime` (lineage and reapply over
  generated chains); 2 in `tokeira-kernel` (pure arithmetic); 3, 4, 5, 15, 16, 17, 18
  in `tokeira-runtime` and `tokeira-projection` (reference models over generated
  sequences); 6, 7, 8, 10, 12, 13, 20 in `tokeira-edge` (translation and ordering);
  11 in `tokeira-kernel`, `tokeira-runtime` and `tokeira-edge` (each layer's part of
  the refusal order); 21 and 22 in `tokeira-runtime`
  (`tests/runtime_update_refusals.rs`, over generated closed runs, paths and
  refusals); 23 in `tokeira-runtime` (`tests/runtime_update.rs`, the registry's
  transport on each update path) and `tokeira-edge` (`grpc/fidelity_properties.rs`,
  the translation and `update_message`). Tags:
  `// Feature: v132-lifecycle-fidelity, Property N: <name>`.
- **Unit tests:** exact message strings; the four link shapes; the pause validation
  order; the catchup resolution table; the update-with-start refusal order pair by
  pair over its start paths and the `StartDeduped` answer
  (`crates/tokeira-runtime/tests/runtime_update_refusals.rs`); the `StartDeduped`
  status over gRPC, and the start's checks answered ahead of it
  (`crates/tokeira-edge/tests/grpc_new_endpoints/request_validation.rs`); the worker's
  update request, and the header the update keeps, through both update paths of the
  edge service (`crates/tokeira-edge/src/workflow_service.rs` tests).
- **Describe:** In-process workflow service tests in
  `crates/tokeira-engine/src/start_admission_tests.rs` check the two
  duration fields independently on direct starts, an unlimited child
  and both runs across continue-as-new. An injected read failure checks
  a fresh run with two positive limits needs no start read. The deadline
  tests also cover children, elapsed chain time and the original start
  time of a continuation, retry, cron run and reset after both predecessor
  runs are deleted. Edge tests check frozen TKH2 starts and snapshot
  version 8 for unlimited executions.
- **Corpus:** each phase ends with the owning tiers re-run three times on the
  `v1.32.0` fork; the Ledger rows are updated per the campaign's Requirement 10.
- **Placement:** existing modules named in § Components; no new crates.

## Migration and Rollout

Each phase is one Codex slice on `compat/temporal-1.32`, in this order:

1. **Phase A** (lineage, backoff, update-with-start, links, nil maps, callbacks
   precondition, eager guards, truncation) — restores Tiers 1.1, 3.15, 2.12, 5.31
   (D6 leaves), and the nil-attribute suite.
2. **Phase B** (pause gate and validation order; Requirement 11 states what stays
   outside this campaign).
3. **Phase C** (schedules) — restores Tier 5.30 and takes the CHASM-mode and
   visibility schedule suites.
4. **Phase D + E** (reset; registry, ledger, kept-clean re-runs).

The kernel changes in Phase A, which adds the continue-as-new backoff envelope and the
update events that carry the admitted request (A10), and in Phase B, which adds the
pure lifetime function beside it and the update callback check after the update
limits (A6). Everything else is runtime and edge only.

The update events of A10 change the stored history. A release with them reads every
history an earlier release wrote. An earlier release cannot read a history batch that
holds one of them and fails with a decode error, so a deployment that has run this
release cannot go back to an earlier one for runs that accepted, completed or
reapplied an update since. The same holds during a rolling upgrade: a node still on
the earlier release fails to load a run whose history holds one of them.
