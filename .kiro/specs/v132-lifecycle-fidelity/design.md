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
- The schedule filter in `tokeira-projection::filter` shares the visibility
  parser and converter checks with `v132-visibility-query-converter`.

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
  Where the two schedulers differ, Tokeira gives the default scheduler's
  answer:
  - *Catchup window: the default scheduler's answer.* The two schedulers
    answer the same request differently. The workflow-backed scheduler keeps
    365 days for an unset window and raises any set window under 10 seconds,
    zero and negative included, to 10 seconds; the CHASM scheduler gives a
    zero or negative window 365 days
    (`service/worker/scheduler/workflow.go:201-202, 1333-1342` and
    `chasm/lib/scheduler/spec_processor.go:242-249 @ v1.32.0`). A client of a
    stock server that sends a zero window gets 10 seconds back and has its
    actions measured against 10 seconds, so Tokeira does the same. The two
    CHASM leaves that expect 365 days,
    `TestScheduleCHASM/TestDescribeCatchupWindowAfterCreateAndUpdate/zero`
    and `…/negative` (`tests/schedule_test.go:404-427, 454-503 @ v1.32.0`),
    are Registry_Skips with the reason "v1.32.0's default scheduler raises
    the window to 10 s".
  - *State size and four query fields: the default scheduler's answer.*
    Describe reports `state_size_bytes`
    as 0. Only the CHASM scheduler fills the field
    (`chasm/lib/scheduler/scheduler.go:745 @ v1.32.0`). Describe asks it
    first, because `history.enableCHASMSchedulerRouting` defaults to on, finds
    no schedule there, because `history.enableCHASMSchedulerCreation`
    defaults to off, and answers from the workflow-backed scheduler, which
    never sets the field (`service/frontend/workflow_handler.go:3895-3902,
    4405-4426, 4564-4566`; `common/dynamicconfig/constants.go:3159-3164,
    3174-3179`). The same routing sends ListSchedules and CountSchedules to
    `listSchedulesChasm` and `countSchedulesChasm`, and their query
    preparation supplies the scheduler archetype's mapper, so a query may
    name `ScheduleNextActionTime`, `ScheduleIdleCloseTime`,
    `ScheduleRunningWorkflowCount` and `ScheduleBufferedStartsCount`
    (`workflow_handler.go:5087-5133, 5137-5246, 5290-5345`). A registered
    custom name resolves first (`common/persistence/visibility/store/query/resolve.go:52-58 @ v1.32.0`).
    For unregistered names the mapper reads
    the generic columns `TemporalDatetime01`, `TemporalDatetime02`,
    `TemporalInt01` and `TemporalInt02` (`chasm/lib/scheduler/scheduler.go:75-86`,
    `library.go:65-71`). None of the four is reserved, so the schedule query
    validator accepts each (`service/worker/scheduler/query.go:97-104`). The
    workflow-backed scheduler
    writes only its custom search attributes and `TemporalSchedulePaused`
    (`service/worker/scheduler/workflow.go:1223-1268, 1296-1308`), so those
    columns are NULL for every schedule it runs: PostgreSQL generates them
    from keys the row lacks, and MySQL reads them through a left join on
    `chasm_search_attributes`
    (`schema/postgresql/v12/visibility/schema.sql:95-100`,
    `schema/mysql/v8/visibility/schema.sql:176, 185-202`,
    `common/persistence/sql/sqlplugin/mysql/query_converter.go:182, 224`).
    SQL visibility hands `NOT`, `AND`, `OR`, comparisons and `IS NULL` to the
    database as written
    (`common/persistence/visibility/store/sql/query_converter.go:86-160,
    252-263`), and the database judges them with three-valued logic.
    `ScheduleFilter` in `crates/tokeira-projection/src/filter.rs` judges them
    the same way. Each unregistered field reads as NULL, a comparison with NULL is
    unknown, `NOT` of unknown is unknown, and a schedule matches only when the
    whole query is true. For example, `NOT ScheduleRunningWorkflowCount = 0`
    matches no schedule, and `ScheduleNextActionTime IS NULL` matches every
    one. Elasticsearch visibility turns `NOT`, `!=`, `NOT IN`,
    `NOT STARTS_WITH`, `NOT BETWEEN` and `IS NULL` into `must_not` clauses,
    which match a document that lacks the field
    (`common/persistence/visibility/store/elasticsearch/query_converter.go:31-41,
    100-215`), so there `NOT ScheduleRunningWorkflowCount = 0` and
    `ScheduleRunningWorkflowCount != 0` match every schedule; Tokeira follows the
    SQL stores. No list or count searches a spec.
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
resolved run's `state.first_run()`. The edge DTOs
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

**Scheduled starts.** The runtime resolves the limits for both manual
and automatic starts when the action fires. For example, an action with a 30-second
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

One function, `workflow_retry`, answers for a failed run and for a run timeout.
It looks at the policy, the failure's type, the attempts, the interval and the
deadline, in this order, and gives either the delay or the retry state for the
closing event. The failure's `next_retry_delay` stands in for the interval
there. The runtime asks once, before the close commits. The new run's start
carries the delay in the same transaction, so neither a restart nor a replay
computes it again. Both kinds of event keep their stored form, and 0.9.1 reads
every retry state that they can now carry.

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
their own new ID in the start event, here too. A successor that 0.9.1
started has the ID of its chain's first run there, so the persisted reset
request on the fork makes the distinction for every stored run
(`service/history/api/describeworkflow/api.go:163-165`,
`service/history/workflow/mutable_state_impl.go:1110-1113,2929-2936,3005`
and `service/history/ndc/workflow_resetter.go:683-695 @ v1.32.0`).

**Runs named by a start.** The three builders of successors
(`crates/tokeira-runtime/src/successor.rs` and
`crates/tokeira-runtime/src/runtime/workflow_task.rs`) leave the original
run unset, and the kernel records the new run's own ID. A child's start
names the child as its chain's first run. A reset copies the start event,
so the new run has the same first run, and its parent and a schedule find
it by that.

A child that 0.9.1 started has no first run, and neither has a run that
0.9.1 made from it by a reset. The original run is the first run of the
chain in both, because every reset keeps it. `WorkflowState::first_run`
gives the first run or, without one, the original run. Whoever needs the
first run asks for it there, also for the successor's start and for the
row of a new reset.

0.9.1 took a run that it had reset from a child for the first of a chain.
Suppose it reset child A to R. The run that it made after R names R as
its first run. A parent that it reset after that can know the child as R,
while any other parent knows it as A. When a child's result or a parent's
close policy goes out and the two names differ, the publisher loads the
runs that they name and compares the first runs of those (`began_chain`
in `crates/tokeira-runtime/src/publisher/outbound/child.rs`). The
parent's transition gets the name that the parent has. The stored work
keeps the name that 0.9.1 writes and compares.

The named runs can be gone after their retention. The child's original
run and the run that its start event continues are always runs of its own
chain, so the publisher accepts those names too. That covers every run
that 0.9.1 made after R, because its original run is A. It also covers
the run directly after R if the parent knows R. Later runs of this
release name neither, and can't be told from another chain's once R is
gone.

A parent can have no name for the child yet: it was reset to a point
before the child started. It then records the first run that the named
run's row gives. If that row can't be read, it records the name in the
child's own row, so a damaged run costs only its own work. A comparison
that needs such a row waits for its repair, since a "no" would settle the
work for good.

A node of 0.9.1 that still owns the parent's shard would drop such a
result, so the result waits until the shard has moved. A close policy
waits too: 0.9.1 answers that it is obsolete, which settles nothing, and
the driver tries it again every second. What a node of 0.9.1 dropped
before the sender's shard had moved stays lost. Nothing stops answering
for any of this. The sender and the receiver each make at most three more
point reads, two of a run and one of an event, whatever the store holds.
Without a name to compare it is one read at each end.

One reader uses the original run itself. The reconnection of a child
after its parent's reset compares it to tell whether two parents are
resets of one run (`crates/tokeira-runtime/src/publisher/outbound/child.rs`).
It reads the rows of 0.9.1 as before, and 0.9.1 reads today's. After a
reset of a successor that 0.9.1 started, a child that an earlier run of
the chain left behind can still be taken over, as it can on 0.9.1.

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

**Stored starts.** Only a start with a recorded
execution deadline uses `WorkflowExecutionStartedV3`. For example, an
omitted or zero execution timeout selects `WorkflowExecutionStartedV2`.
An omitted one also keeps snapshot version 8. An explicit zero selects version 9,
because version 8 can't hold it. The same rule applies to
signal-with-start and successors.

Postcard stores an enum position followed by fields in order. The appended
V3 tag carries the V2 fields and an optional absolute
`workflow_execution_expiration_time`. The frozen events of a stored batch
don't have this tag. So a batch holds the V2 start, and the deadline beside
it in section 27. A recorded deadline selects at least snapshot version 9.
The envelope versions, tables and columns stay the same. The first start variant is decode-only. A reset copies the prefix as stored. Field 19 is
absent on both earlier forms even when state supplies a finite live
deadline from the chain anchor. Forward and reverse history, ordinary
and query polls, eager starts and tasks returned at completion all
serialize the recorded value without another read.

Release 0.9.1 reads the V2 start, without the deadline. It rejects snapshot
version 9 itself (`crates/tokeira-storage/src/memory.rs:882,1004 @ v0.9.1`). While a store
in use is upgraded, a node of 0.9.1 needs the history of a moved run when
it is home to the run's task queue. `.kiro/specs/online-upgrades/design.md`
says how history is stored for that. Only a backup from before the upgrade
leads back to 0.9.1.

**Zero timeouts and release 0.9.1.** Release 0.9.1 stores no zero for
these two fields. It takes a zero that a client sends for an absent one,
which means no limit (`crates/tokeira-edge/src/grpc/translate.rs:323-325
@ v0.9.1`). A zero that it finds in stored data is to it a limit that has
passed. If it owns a child's shard, it copies the timeouts of the parent's
event into the child's state, and its scanner ends the child at once
(`crates/tokeira-runtime/src/publisher/outbound/child.rs:707-837`,
`crates/tokeira-kernel/src/kernel.rs:823-824` and
`crates/tokeira-runtime/src/timeout.rs:171-186 @ v0.9.1`).

While a store in use is upgraded, the parent's shard can have moved while
a node of 0.9.1 still owns the child's. So the form of an event that 0.9.1
reads must leave a zero in these two fields out, and the exact value must
follow the batch's last event, as `.kiro/specs/online-upgrades/design.md`
stores whatever 0.9.1 can't hold. Positive limits and workflow task
timeouts stay in that form. For example, a child initiation with two zeros
gives 0.9.1 two absent fields, and the child runs without a limit. The
initiation that this release serves shows both as `0s`. The started event
that 0.9.1 writes for the child has neither field.

**A workflow's own cron.** `StartWorkflowExecution` and
`SignalWithStartWorkflowExecution` take a cron string in fields 13 and 16
respectively (`proto/upstream/temporal/api/workflowservice/v1/request_response.proto:177, 915`).
The started event carries that string and the first workflow task's backoff
(`proto/upstream/temporal/api/history/v1/message.proto:71-74`).
An empty string requests no cron. Both calls validate a nonempty expression
before starting the workflow. History computes the delay again at the start
instant and rounds it up to whole seconds. A child uses the same calculation
on delivery (`service/history/transfer_queue_active_task_executor.go:1722`,
`common/util.go:576 @ v1.32.0`). If no next time is reachable then,
the first task is ready immediately. For example, validation can see a leap
day that has passed by the time history starts the run
(`service/frontend/workflow_handler.go:633, 2345`,
`service/history/api/signalwithstartworkflow/convert.go:17-43`,
`common/util.go:576`, `common/backoff/cron.go:14-72 @ v1.32.0`).

`crates/tokeira-runtime/src/schedule/workflow_cron.rs` evaluates workflow cron
separately from the schedule service's calendars. Temporal uses
`ParseStandard` and `Next` from robfig/cron v3.0.1
(`go.mod:48`, `common/backoff/cron.go:19-23, 38-54 @ v1.32.0`).
Standard expressions have minute, hour, day
of month, month and weekday fields. Seconds are zero. The two day fields
form a union unless either contains `*` or `?` with step one, in which case
both must match. For example, `0 0 13 * FRI` includes Friday the second.
Names are specific to their field. Each character maps to its simple
Unicode lowercase form, so `FRİ` means Friday (robfig/cron v3.0.1
`parser.go:321-327`, Go 1.26.8 `src/strings/strings.go:727-763`,
`src/unicode/tables.go:8635`). `CRON_TZ=` and `TZ=` select a zone before
the parser reads fields or a descriptor. Without a zone, and for `Local`,
the caller's UTC clock applies. The edge maps a missing space after a zone
prefix to the internal error that the frontend catches. Other syntax errors
and valid expressions without a next time have distinct invalid argument
messages (`parser.go:88-119, 217-317, 365-433`, `spec.go:68-79, 177-188`,
`common/log/panic.go:15-27 @ v1.32.0`).

Each validation and each start or close parses once in linear time in the
string length, with five fixed masks and at most 60 bits to set per range.
`@every` uses Go duration syntax, discards fractional seconds and takes at
least one second. Arithmetic on whole seconds preserves the execution
time's phase in constant time even after many missed intervals
(`constantdelay.go:14-26`, Go 1.26.8 `src/time/format.go:1615-1728`).

The calendar walk starts at the next whole second. Each call to `Next`
checks the year through the fifth following local year, a span of at most
72 months and 2,192 dates. It steps over unselected months and days.
A workflow start, a child start and each successor resolve clock changes
by the same rule as schedule calendars (see Repeated and skipped local
times). A search without a match gives the admission error for no next
time. At execution it gives no initial delay or ends the chain
(`common/backoff/cron.go:15-28,46-72 @ v1.32.0`, robfig/cron v3.0.1
`spec.go:81-93`).

At close, a retry takes precedence. Otherwise the next cron time is strictly
after the run's execution time and may equal the close time. If execution
is still in the future it is itself the target. A local match depends only
on the selected fields and the zone. The search can jump to the close
without visiting every missed occurrence. To reach an answer beyond the
initial horizon it checks for a match in a later year within that horizon.
Each such match extends the horizon through the fifth year after its own.
This costs at most one additional search per elapsed year and stops at the
first gap beyond the horizon. For example, a leap day run in 2096 cannot
reach 2104 even if it closes in 2104
(`common/backoff/cron.go:33-64 @ v1.32.0`).

The closing task records completion or failure even if there is no next
time. A run timeout likewise records its timeout. Only a successor gets
a new run ID in the closing event, and a failed run keeps its retry state
(`proto/upstream/temporal/api/history/v1/message.proto:236-252`,
`service/history/api/respondworkflowtaskcompleted/workflow_task_completed_handler.go:832-849,
887-919`, `service/history/timer_queue_active_task_executor.go:690-719 @ v1.32.0`).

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
  envelope keeps its version. A stored batch holds the earlier variant in the place of
  each of the three, with the arguments, and in section 27 what that one has no place
  for: the rest of the request, the origin and the identity (`RequestDetail` in
  `crates/tokeira-storage/src/codec/history_details.rs`). So release 0.9.1 can read
  the batch, and the arguments are stored once (Req 20.9). An empty outcome is a
  third variant of `UpdateEventOutcome`. A batch holds a success without payloads in
  its place, and section 27 says that it is empty. A snapshot that has one is of
  version 9, so a release that knows only the first two variants refuses it by its
  version. Every other completion keeps its bytes (Req 20.13).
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

**C1. Manual actions and paused reconciliation (Req 12).** Triggers
and backfills share the automatic start buffer. A manual action bypasses
the pause, action limit and catchup checks even when it waits for a
running workflow. For example, a paused schedule with no remaining
actions still starts a buffered trigger when that workflow closes.
The executor refreshes tracked runs when it admits a start or handles
a refresh request. It checks after the search permit wait and before
deciding overlap, including while paused. A completion leaves an
existing pause note intact. A waiting action watches the first tracked
workflow. Local lane closes wake the schedule immediately. The next
driver tick detects a remote close within one interval (1 s by default).
An empty patch with no waiter and no elapsed action reads no runs
(`service/worker/scheduler/workflow.go:879-938,1031-1037,1354-1399,1447-1458 @ v1.32.0`). `BufferedAction::manual` preserves the
distinction during overlap waits. Automatic times enter the buffer
only after passing the catchup check. A time admitted within the default
365-day window can start after a longer wait
(`service/worker/scheduler/workflow.go:727-740,751-774,1376-1419 @ v1.32.0`).

**C2. Validation and caps (Req 13).** `translate/schedule.rs` `list_schedules_response_to_proto`
tails `recent_actions` to 5 and heads `future_action_times` to 5, and
`ScheduleEntry::list_future_action_times` asks the search for those 5 only. `schedule_list_page_size`
gives a page size that is unset, below one or over 1,000 the maximum of 1,000, with no
error (`service/frontend/workflow_handler.go:5101-5104`, the default of
`frontend.visibilityMaxPageSize` at `common/dynamicconfig/constants.go:709-713
@ v1.32.0`). Tokeira keeps the maximum as a constant.

**Compiling schedule strings.** Create and update compile each spec once,
after checking the supplied interval and phase durations. Create checks the
action after compilation. Update checks it first
(`service/frontend/workflow_handler.go:3851-3861,4649-4662,6924-6942 @ v1.32.0`).
The edge appends calendars, excluded calendars and cron entries to the
corresponding structured fields, then removes the strings. Parsing stops
at the first failing entry. Within a calendar the first error of each field
is collected in second, minute, hour, weekday, day of month, month and year
order. For example, `1//2` in the minute field gives
`Invalid schedule spec: Minute has too many slashes`
(`service/worker/scheduler/calendar.go:216-239,410-475`,
`service/worker/scheduler/spec.go:143-214 @ v1.32.0`).

A calendar field is trimmed once. Commas separate ranges without further
trimming. A step on a single start runs through the field maximum. Month
and weekday prefixes match their own field, with at least three and two
bytes respectively after reading the original UTF-8 input. Weekday 7
can add Sunday before the rest of a range. For example, `3-7/2` produces
Sunday followed by 3 through 6 by two, while `1-7` produces 1 through 6.
An unrestricted year is empty. An explicit year and a stepped wildcard
use 2000 through 2100 (`service/worker/scheduler/calendar.go:30-38,410-542 @ v1.32.0`).

Cron reads an optional zone up to the first space and a comment after
the first `#`. Calendar descriptors expand to five fields. A sixth field
sets the year and a seventh adds seconds at the front. For example,
`TZ=UTC @midnight # daily` contributes a UTC calendar with comment
`daily`. An interval beginning with `@every` discards both the prefix
and the comment. Its duration and optional phase use Go duration syntax
with decimal days converted to hours at six decimal places. An explicit
zero phase survives describe and list. Every cron entry must agree on
the zone, including the empty name. A nonempty name conflicts with
different spec names or any supplied zone data
(`service/worker/scheduler/calendar.go:241-342`,
`service/worker/scheduler/spec.go:167-197`,
`common/primitives/timestamp/parse_duration.go:12-33 @ v1.32.0`,
Go 1.26.8 `src/time/format.go:1574-1728`).

Parsing takes linear time and space in the input bytes and output
ranges. A cron holds at most seven fields and rejects the eighth.
Each comma term emits at most two ranges. The duration scan looks at
each digit run at most twice during day expansion and once during
conversion. Neither parsing nor sizing searches for a matching time.
Describe and list show an omitted end as the start and a zero step as
one. Only list omits the zone data and limits each repeated spec field
to ten entries (`service/worker/scheduler/spec.go:113-140`,
`service/worker/scheduler/workflow.go:1201-1210`,
`service/frontend/workflow_handler.go:4562,6957 @ v1.32.0`).

After parsing, `validate_schedule_spec_ranges` checks each structured
calendar in order. The first faulty calendar gives `INVALID_ARGUMENT`
with `Invalid schedule spec: invalid calendar spec: ` and its faults
joined by a comma and space. Second, minute, hour, day of month, month,
year and weekday use 0–59, 0–59, 0–23, 1–31, 1–12, 2000–2100 and 0–6
respectively. Each range must start in bounds, have a zero end or an end
from its start through the maximum, and have a nonnegative step. The
comment can hold up to 200 bytes. Parsed calendars follow the supplied
structured calendars. A parsed step can become negative when narrowed
to a signed 32-bit value. Structured exclusions skip these checks.

Each interval must last at least a second or the error is `interval is too small`.
A phase below zero gives `phase is negative`. A phase equal to or greater
than the interval gives `phase cannot be greater than Interval`
(`service/worker/scheduler/spec.go:199-270`,
`service/frontend/workflow_handler.go:6935-6938 @ v1.32.0`).

After namespace resolution the handlers call `admit_create_schedule_request`,
`admit_update_schedule_request` or `validate_patch_schedule_request`.
On create, `compile_create_schedule_request` checks the scheduler workflow
ID formed by prefixing the schedule ID with `temporal-sys-scheduler:` and
the request ID before compiling the spec and checking the action. On update,
`validate_update_action` and `validate_update_after_action` surround action
attribute admission. Both paths check the schedule's own attributes after
the action and spec, before measuring the payload. For example, an invalid
action attribute takes precedence over an invalid calendar on update
(`service/frontend/workflow_handler.go:3641-3680,3851-3861,4643-4681 @ v1.32.0`).
Create and update check the start action's workflow ID with
`-2009-11-10T23:00:00Z` appended, then its type, task queue, timeouts, cron schedule
and ID reuse policy. The payload sizes use the `limit.blobSize.*` accessors in
`grpc/payload_limits.rs`.

Create and update then check the size of what v1.32.0 hands its scheduler workflow
against the same limit (Requirement 13.8): `start_schedule_args_size` measures the
`StartScheduleArgs` input history checks as it starts that workflow, and
`full_update_request_size` the `FullUpdateRequest` the frontend checks before it
signals an update (`service/history/api/create_workflow_util.go:233-245, 310-318`;
`service/frontend/workflow_handler.go:3666-3680, 4732-4758 @ v1.32.0`). Each is
computed from the protos' encoding as Go writes it, without building the message: the
schedule with the exact compact calendars and intervals from admission
(`service/worker/scheduler/spec.go:143-214 @ v1.32.0`), then for create the initial patch and a
state of the namespace, its ID, the schedule ID and the first token, 1, and for update
the token's number and the search attributes; the whole wrapped as one payload with
`encoding` and `messageType` metadata in `Payloads`, as `PreferProtoDataConverter`
writes it. A parsed entry is sized in the form v1.32.0's `makeRange` gives each
range: an end equal to its start is written as 0, a step of 1 as 0, a year of `*` as
no range, and a day-of-week range that ends at 7 as Sunday, when the step reaches it,
and the range ending at 6 (`service/worker/scheduler/calendar.go:215-302, 409-500
@ v1.32.0`). So `0 0 * * *` counts 24 bytes, as in v1.32.0. Each map entry, in a
memo, a header, the search attributes or a payload's metadata, is sized with its key
and its value both written, as Go writes them even when empty, so an empty payload
value counts 2 bytes (`sizeMap`, `google.golang.org/protobuf/internal/impl/codec_map.go:92-112`
at v1.36.11, pinned in `go.mod:85 @ v1.32.0`). The size is v1.32.0's
`Payloads.Size()`, with the namespace ID counted at a UUID's 36 bytes. Tests check
the computation against the message encoded whole, at the limit and one byte over
it, among them a create with 1,000 cron strings.

Search attributes are checked independently for the start action and the schedule.
Create checks the spec before the action. Update checks the action before the spec.
The action checks end with its search attributes. Both calls check the schedule's
own attributes after the spec and action, before any blob check
(`service/frontend/workflow_handler.go:3827-3861, 3929-3978, 4643-4681 @ v1.32.0`).
Create first sets the schedule's `TemporalNamespaceDivision` to the JSON string
`"TemporalScheduler"`, replacing a supplied value. This entry counts once and takes
76 bytes. Update checks the map as sent. The division stays out of the schedule
returned to clients (`service/frontend/workflow_handler.go:3641-3655, 6962-6980`,
`service/worker/scheduler/fx.go:27` and `common/payload/payload.go:20-23, 66-82
@ v1.32.0`).

`search_attribute_admission::admit` resolves custom names against the namespace,
checks the 100-key limit, rejects system and reserved predefined attributes and
checks values against their registered types. Then it limits each value's data to
2,048 bytes and the Go encoding of the entire map to 40 KiB, metadata included
(`chasm/lib/workflow/validator.go:126-146`, `common/searchattribute/mapper.go:185-223`,
`common/searchattribute/validator.go:79-232` and `common/dynamicconfig/constants.go:889-902
@ v1.32.0`). SQL visibility accepts the resulting custom values unchanged
(`common/persistence/visibility/store/sql/visibility_store.go:108-112 @ v1.32.0`).
Translation uses the same lookup to decode values. For example, an integer attribute
sent as `[7]` is stored as 7 even if its metadata says `Keyword`.

**Decision on the map size.** Tokeira stores custom attributes by the client's
names, so it measures the map with those names. The SQL visibility mapper in
v1.32.0 replaces each alias with a field name before measuring the map
(`common/searchattribute/mapper.go:200-216`, `common/namespace/namespace.go:365-371`,
`chasm/lib/workflow/validator.go:126-146`, `common/searchattribute/validator.go:223-229
@ v1.32.0`). For example, `City` takes five fewer bytes than `Keyword01`
when the length prefixes have the same width. The difference includes any
change in those prefixes. Tokeira has no SQL field assignments to substitute.

**Decision for a negative remaining count.** When actions are limited, create
refuses a negative count with `INVALID_ARGUMENT` and
`"Remaining actions cannot be negative when actions are limited."` after the
attribute checks and before the size checks. Neither server creates a schedule.
In v1.32.0 the initial memo asks for future times with a negative capacity.
The frontend catches the panic and returns `INTERNAL`
`"runtime error: makeslice: cap out of range"`
(`service/frontend/workflow_handler.go:3681-3698, 3817, 6997-6999`,
`service/worker/scheduler/workflow.go:1127-1134, 1219, 1732-1744` and
`common/log/panic.go:15-27 @ v1.32.0`, Go 1.26.8 `src/runtime/slice.go:33-34, 102-114`).
That error reports a caught runtime panic, not a designed refusal. Naming the
invalid field tells the caller how to correct the request.

Update accepts the count. In v1.32.0 the frontend signals the update and the
schedule workflow panics when refreshing its memo, before the retention check.
Until corrected, no action takes effect, including a trigger or backfill, and
describe replays into the panic. A new workflow task attempt drains the update
signals and applies the last one, so a correcting update restores the schedule
(`service/frontend/workflow_handler.go:4693-4698, 4732-4763` and
`service/worker/scheduler/workflow.go:325, 363-373, 780-782, 841-844, 1003-1012,
1127-1134, 1152-1155, 1219, 1270-1271 @ v1.32.0`).

Tokeira treats the count as exhausted for scheduled starts and future times.
This preserves the successful update and lets a caller inspect and correct the
count without failing a workflow task. Describe works normally, and triggers
and backfills still run. Unless paused, a schedule left in this state expires
seven days after its last event (`ScheduleEntry::next_wake` in
`crates/tokeira-runtime/src/schedule/pass.rs`). An update before removal can restore
scheduled starts.

A time zone's data, when set, must read as Go's `LoadLocationFromTZData` reads it,
or the request fails `"Invalid schedule spec: malformed time zone information"`
(`loadTimezone`, `service/worker/scheduler/spec.go:272-275 @ v1.32.0`).
`crates/tokeira-runtime/src/schedule/zone_file.rs` reads it as
`src/time/zoneinfo_read.go:112-318` does at Go 1.26.8, the release v1.32.0's `go.mod`
names. *A spec's own zone data*, below, names three kinds of file that it refuses and Go
doesn't.

Last, create checks the scheduler workflow's memo against `limit.memoSize.error`,
2 MiB, failing `INVALID_ARGUMENT` `"Memo size exceeds limit."`, as history does after
the input (`ValidateStart`, `service/history/api/create_workflow_util.go:247-260
@ v1.32.0`). That memo is the request's memo with its `ScheduleInfo` entry set to the
schedule's list view as `binary/plain` bytes: the canonical spec without its zone data
and with at most ten calendars, exclusions and intervals, the action's workflow type,
the notes, the pause and the next five action times, or fewer when fewer actions
remain (`addInitialScheduleMemo`, `service/frontend/workflow_handler.go:3681-3682,
6997-7016`; `getListInfo`, `GetListInfoFromStartArgs`,
`service/worker/scheduler/workflow.go:1196-1220, 1732-1744 @ v1.32.0`).
`validate_create_schedule_memo` judges a memo without a search when it is over the
limit without the times or within it with the largest times there can be, and
otherwise finds the times as describe does, off the async worker under a search
permit.

Jitter contributes whole milliseconds to the times in the memo. A zero fraction
omits the timestamp's `nanos` field. A nonzero fraction takes three to five varint
bytes plus its tag. `apply_jitter` uses the same draw for the memo, queries and
scheduled starts. It fingerprints Go's binary UTC time followed by the namespace
ID, a hyphen and the schedule ID, then takes the high 32 bits of the product of
that fingerprint and the span in milliseconds. The span ends at the following
nominal time if earlier and is capped at 4,294,967,295 ms. Thus even a final match
in 2100 stays before 2102 and fits the memo's five-byte seconds bound
(`service/worker/scheduler/spec.go:333-340, 388-407`,
`service/worker/scheduler/workflow.go:1112-1118, 1579-1584 @ v1.32.0`,
Go 1.26.8 `src/time/time.go:560, 1465-1520`). For example, 999 microseconds of
jitter add nothing.

**C3. Filter (Req 14).** `compile_schedule_filter` in
`crates/tokeira-projection/src/filter.rs` parses comparisons (`=`, `!=`, `>`, `>=`, `<`,
`<=`), `IN`, `NOT IN`, `STARTS_WITH`, `NOT STARTS_WITH`, `BETWEEN`, `IS NULL` and
`IS NOT NULL`, with case-insensitive keywords, joined by `AND` and `OR` with SQL
precedence (`OR` binds looser) and parentheses.

The namespace chooses the source and type of `ScheduleId` and `SchedulePaused`.
For example, with an integer `ScheduleId` and a keyword `SchedulePaused`,
`ScheduleId BETWEEN 1 AND 7 AND SchedulePaused = 'hold'` matches the
custom values 5 and `hold`. A schedule missing either value does not
match. Registration binds the predicate to the custom column even when
it is NULL. Each unregistered name uses its built-in value, the schedule's
ID (keyword) or pause flag (Boolean). `TemporalSchedulePaused` always
reads the flag. Without a registry the filter keeps the
literal's type and uses a stored custom value when present, falling back
to the built-in value otherwise
(`common/persistence/visibility/store/query/resolve.go:52-78`,
`common/searchattribute/mapper.go:235-242` and
`service/worker/scheduler/schedule_id_query_rewriter.go:98-108,132-140,155-160 @ v1.32.0`).

A schedule's custom keyword list matches an exact element. For example,
`Tags IN ('a', 'c')` matches a list containing `b` and `c`. Both list
and count use the visibility query converter, which joins containment
tests with OR and negates the whole answer for `NOT IN`. Equality uses
one containment test and inequality negates it. An empty list contains
nothing. SQL NULL leaves even the negative tests unknown
(`service/frontend/workflow_handler.go:5116-5132,5204-5209,5314-5330,5340-5343`,
`common/persistence/visibility/store/query/converter.go:420-424` and
`common/persistence/sql/sqlplugin/postgresql/query_converter.go:54-81,212-246 @ v1.32.0`).

The edge validates the literal types and operators of every predicate before looking at any
schedule. For example, `Tags > 3` reports the integer, while `Tags > '3'`
reports the unsupported operator. `BETWEEN` checks the field type before
either bound. The shared visibility parser preserves these distinctions
during the name lookup. The converter checks tuple members left to right
and validates comparisons before checking for reserved fields.
For example, `BuildIds > 'a'` reports the operator before reservation
(`common/searchattribute/sadefs/constants.go:156-157`,
`common/persistence/visibility/store/query/resolve.go:52-84`,
`service/worker/scheduler/query.go:82-105,121-134`,
`common/persistence/visibility/store/query/converter.go:117-122,401-451,531-543,655-662,696-701`
and `common/persistence/visibility/store/query/errors.go:34-50 @ v1.32.0`).

Syntax errors report the parser's byte position. For example, `ScheduleId =`
fails at position 40 in the SQL statement built for validation.
`GROUP BY` and `ORDER BY` first undergo the converter's checks on the
original query. For example, grouping by `ScheduleId` fails the field
allowlist. Sorting by an unknown field fails name resolution. The scheduler
rewrites comparisons and null tests on the built-in ID, retaining grouping
and dropping ordering when it rebuilds the condition. A custom ID skips
this rewrite. Any remaining clause lands inside parentheses, so the
parser reports a syntax error at its keyword. For example,
`ORDER BY ScheduleId` fails at position 213. The filter keeps the first
clause's byte offset. When the scheduler rewrites an ID and retains
grouping, the filter counts the formatted condition's bytes instead.
For example, `ScheduleId='a' GROUP BY NamespaceDivision` fails at
position 275 because the rewritten comparison covers both forms of
the workflow ID. The default scheduler query prefix contributes to
both positions. Neither case requires another parse
(`common/persistence/visibility/store/query/converter.go:238-254,286-321`,
`common/persistence/visibility/store/query/errors.go:18-23,34-36`,
`service/worker/scheduler/query.go:82-105,121-135`,
`service/worker/scheduler/schedule_id_query_rewriter.go:53-70,76-101,111-177`,
`service/worker/scheduler/fx.go:42-48` and
`service/frontend/workflow_handler.go:5146-5149,5169-5192 @ v1.32.0`).

List and count evaluate the filter the edge validates. For example,
`Rank NOT BETWEEN 1 AND 7` excludes both endpoints and a missing rank.
`Tags IN ('it''s blue', 'red')` tests the first alternative as `it's blue`.
The edge parses once with the visibility parser's nesting bound of 200.
It gathers names, reads the registry at most once per distinct candidate
and compiles the predicates in order. Reservation is checked on the
complete filter. Each keyword list literal is checked once, using space
bounded by the query text and one entry per literal. The store takes
the compiled filter directly. Calls without a registry use the same
grammar and compare custom literals with the stored attribute values
(`service/worker/scheduler/query.go:82-105,121-134`,
`common/persistence/visibility/store/query/converter.go:238-254,326-347,438-464,518-543`
and `common/persistence/visibility/store/sql/query_converter.go:228-249 @ v1.32.0`).

Create and update treat exact `[]` and `null` as deletion markers on
both the schedule and its workflow start. Describe also retains the
original clear payloads on the start action.
For example, `[ ]` survives the byte check and decodes as a present
empty list. The edge makes that distinction in the existing typed
decode, under the same attribute size limits. It adds no payload parse
or registry read. The filter indexes the quoted alternatives once
during parsing, using at most the query's literal bytes plus one entry
per distinct string. Each comparison borrows the stored list and scans
it at most once, with one equality check or hash lookup per element.
No schedule query reparses stored JSON or searches a calendar
(`common/payload/payload.go:90-110`, `service/history/historybuilder/event_factory.go:74`,
`common/searchattribute/sadefs/encode_value.go:65-66,110-122` and
`common/persistence/visibility/store/sql/visibility_store.go:800-824 @ v1.32.0`).

Registered custom fields take precedence over the CHASM mapper. For example,
with a Boolean `ScheduleNextActionTime`, the query `ScheduleNextActionTime = true`
reads the stored Boolean. A missing value stays NULL. Only when no registration
resolves the name does the filter use the CHASM type and read NULL.
`ScheduleNextActionTime` and `ScheduleIdleCloseTime` then accept RFC 3339 text
or integer nanoseconds. `ScheduleRunningWorkflowCount` and
`ScheduleBufferedStartsCount` accept integers. Together with the ID and pause
aliases these cost at most six asynchronous registry reads per request, one
per distinct name mentioned, independent of the number of schedules.
No schedule lock spans a read and no predicate searches a calendar
(`common/searchattribute/sadefs/constants.go:299-322`,
`common/persistence/visibility/store/query/resolve.go:52-58` and
`chasm/lib/scheduler/scheduler.go:75-86 @ v1.32.0`).

`NOT` negates any condition. It binds tighter than `AND` and looser than a
comparison. A query is judged with SQL's three-valued logic. A comparison, `IN`,
`BETWEEN` or `STARTS_WITH` on a NULL value is unknown, `NOT` leaves unknown unknown,
`AND` is false when either side is false and `OR` true when either side is true, and
a schedule matches only when the whole query is true; `IS NULL` and `IS NOT NULL` are
never unknown. A literal a system attribute cannot hold, `STARTS_WITH` on a non-text
system attribute, an empty `IN` list or an unknown operator fails `INVALID_ARGUMENT`.
The converter reports the field type and offending value or operator
(`common/persistence/visibility/store/query/converter.go:401-436,650-701 @ v1.32.0`).
For example, without custom registrations,
`ScheduleRunningWorkflowCount >= 1 OR ScheduleId = 'a'` lists only schedule `a`, and
`ScheduleRunningWorkflowCount = 'two'` is refused. Before the store lists or counts, the edge's
`check_schedule_query` validates the names in v1.32.0's order
(`service/worker/scheduler/query.go:70-110 @ v1.32.0`). First the whole query must
parse. Then every name must resolve: a system or predefined attribute, a custom
attribute the namespace registers, `ScheduleId` under either spelling, or one of these
with the `Temporal` prefix toggled
(`common/persistence/visibility/store/query/resolve.go:13-85 @ v1.32.0`). The first
that does not, left to right, fails `INVALID_ARGUMENT`
`invalid query: invalid search attribute: <name>`. The registry is read through
`VisibilityApi::search_attribute_types`, the seam that admits search attributes on
writes, one read per distinct candidate. Last, a name v1.32.0 reserves
(a system or predefined search attribute or any `Temporal`-prefixed name
but `TemporalSchedulePaused`) fails
`INVALID_ARGUMENT` `invalid query filter for schedules: cannot filter on "<name>"`.
For example, `ExecutionDuration > '1s' AND Foo = 'x'` is refused for `Foo` when the
namespace has no `Foo`, and for `ExecutionDuration` when it has one.
`TemporalScheduleId` resolves but is reserved, so v1.32.0 refuses it before its
schedule-id rewrite runs. `NamespaceId`, `Memo`, `MemoEncoding` and
`VisibilityTaskKey` are in no type map, so they are refused as unknown. Without a
registry the edge refuses no name as unknown, and `compile_schedule_filter` still
refuses reserved names, including those four. The CHASM scheduler registers
the four schedule fields alongside execution status. The frontend supplies
its mapper for schedule queries under default routing
(`chasm/lib/scheduler/library.go:65-71`, `chasm/lib/scheduler/scheduler.go:75-86`,
`service/frontend/workflow_handler.go:3895-3902,5158-5177` and
`common/dynamicconfig/constants.go:3174-3179 @ v1.32.0`).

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
  resolves the requested window when create or update translates the policies
  (`schedule_policies_to_domain` in `crates/tokeira-edge/src/translate/schedule.rs`),
  the scheduler measures spec actions against the stored value, and describe reports it.
  A patch leaves the policies alone. The rule is the default, workflow-backed
  scheduler's: `None` gives 365 days and `Some(w)` gives `max(w, 10 s)`, so a zero or
  negative window becomes 10 s (`getCatchupWindow`,
  `service/worker/scheduler/workflow.go:1333-1342 @ v1.32.0`, unchanged from
  `workflow.go:1280-1289 @ v1.31.0`). That scheduler writes the resolved window back
  into the policies it keeps so describe shows it (`ensureFields`, `workflow.go:411-413`,
  called on start and update at `:260, 1009`); `processPatch` does not call it
  (`:465-518`). Resolving at create and update is the same point. The CHASM scheduler
  answers a zero or negative window with 365 days
  (`chasm/lib/scheduler/spec_processor.go:242-249 @ v1.32.0`); see Architecture
  departures for why Tokeira does not follow it. A schedule stored before this rule
  holds an already-resolved window, which resolves to itself.
- *State size.* Describe reports `state_size_bytes` as 0, the default scheduler's
  answer (see Architecture departures): `describe_schedule_response_to_proto` in
  `crates/tokeira-edge/src/translate/schedule.rs` leaves the field at the 0
  `schedule_info_to_proto` gives.
- *Successors.* For each tracked run that has closed, reconciliation loads the
  workflow's latest run and takes its status when it belongs to the same chain: its
  `first_execution_run_id`, else its `original_execution_run_id`, else its own run ID,
  equals the started run's. A retry, cron or continue-as-new successor carries the
  chain's first run, and a reset run has its base's. The original run stands in only
  for a first run that is missing.
  The running set and the recent action keep the started run's ID, so the action
  completes with the chain's last run (`service/worker/scheduler/activities.go:116-147,
  workflow.go:1609, 1636 @ v1.32.0`).
- *Idle retention.* The end of an idle schedule is an ordinary wake. A pass that finds
  an unpaused schedule with no next time (it is out of remaining actions, or its spec
  has no time still to come) stores `SCHEDULE_RETENTION`, 7 days, after its last event as
  the time to look again (`ScheduleEntry::next_wake` in
  `crates/tokeira-runtime/src/schedule/pass.rs`). The last event (`schedule_last_event`)
  is the latest of the newest recent action's actual time, the create time and the update
  time. The node that finds the schedule due then takes in what it has accepted, judges it
  again and deletes it. The delete names the version of the row that was judged, so a
  request accepted meanwhile keeps the schedule. A first pending backfill that resolves to
  AllowAll sets an earlier wake and so postpones the removal. Whether the
  spec has a time still to come depends on the next wakeup after the elapsed
  range, searched to the spec's end or the end of 2100 (see Searching to the last calendar year). Finding
  none proves the spec exhausted, as v1.32.0's `compiledCalendar.next` returns no
  time past `maxCalendarYear` and its idle check then counts from the last event
  (`service/worker/scheduler/calendar.go:30-35, 115-161`, `workflow.go:1679-1691
  @ v1.32.0`). For example, a calendar for 30 February is removed 7 days after its
  last event, and one for 29 February on a Monday is kept for its 2044 time. The
  record keeps the search's answer, so an idle schedule is searched once and costs
  nothing until its last day.
- *Update time.* `ScheduleInfo::update_time` in `crates/tokeira-runtime/src/schedule.rs`
  is `None` until an update applies. Only `UpdateSchedule` sets it.
  Describe omits it for a schedule never updated and keeps the update's time
  across later actions, as v1.32.0 does (`service/worker/scheduler/workflow.go:276-278,
  1027 @ v1.32.0`). The idle retention's last event reads the actions' own times, so
  it does not depend on the update time moving with them.

#### Decision on excluded schedule times

Count the candidates the schedule rejects while looking for one next time.
For example, an interval and a calendar that both include midnight contribute
one candidate. If two calendars exclude it, the count advances by one. An
accepted time resets the count. The next search starts with the next nominal
time, even if it falls in another day or wake.

`crates/tokeira-runtime/src/schedule/search.rs` merges interval and calendar
matches in time order at whole-second precision, removing ties before
testing exclusions. Jitter stays short of the next nominal time, so no
later candidate can fire first (`service/worker/scheduler/spec.go:333-375,403-406
@ v1.32.0`). The search can stop without building a whole day of matches.
Only a spec with exclusions needs to look
beyond a requested range for a hard stop. For such a spec the next-time
search continues past the range up to the spec end or the last calendar
year, 2100. A time outside the request ends the list only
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
Describe keeps the prefix. The scheduler keeps due actions and stores the
next wakeup or the stop with the schedule. This prevents each
wake from repeating the search or eventually firing a time beyond the bound.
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
time past the range end, as one search, though the walk of the past and the search
beyond it are made apart: the first carries the excluded candidates it counted to the
second (see No waiting on a search). The record keeps the wakeup that was found.
Overlapping backfills can revisit a time even after it fires, so a node
remembers which resolved times produced warnings until the schedule
is updated. This set affects only reporting and isn't stored. A node that takes the
schedule over can warn of such a time once more. Each new entry needs at least
86,400 distinct excluded seconds. Matching-time queries and describe previews
bypass reporting (`service/worker/scheduler/workflow.go:578-596,695-711,857-869,1107-1125,1152-1155,1173-1189 @ v1.32.0`).

A hard stop prevents further automatic searches until the schedule is updated.
Every successful `UpdateSchedule` recompiles the spec and clears the cache,
even when only the action, policies or state change. For example, after an
update to the notes alone, the next wake can count a second hard stop or
warn again for the same time. A patch, including a pause or unpause, leaves
the cache in place (`service/worker/scheduler/workflow.go:426-430,465-518,593-596,611-628,995-1011 @ v1.32.0`).
Describe and list include the times between the workflow cursor and
the stop. For example, a final time missed during an outage remains
visible even after the scheduler exhausts the calendar. The record keeps
the first ten such times, enough for describe and the
five shown by list. An admission, a wake that skips the range or a
replacement clears them. A held answer covering the request also
applies at a stop. Describe needs no search permit there. Retention
asks for a time after the elapsed range, so those earlier times cannot
extend the schedule's lifetime
(`service/worker/scheduler/workflow.go:206-209,305-325,1107-1155,1219,1679-1691 @ v1.32.0`).

**The last processed time.** Describe and list start at the schedule's
last processed time. For example, at 15.5 they still show a nominal start
at second 10 that jitter puts at 19.389. Creation sets the time to the
creation instant, also used for the initial list memo. An active wake
advances it to the last jittered time admitted for automatic dispatch,
before overlap decisions. An empty window, a missed catchup, a manual
start or a backfill cannot advance it. The workflow runs with
`UseLastAction` and `AccurateFutureActionTimes` enabled
(`service/worker/scheduler/workflow.go:59-68,206-218,270-278,305-325,708-748,1107-1155,1219,1722-1724,1732-1743 @ v1.32.0`).

A missed time counts again each time the workflow wakes with that time
still after its cursor. For example, a wake at 31 misses 19.389 with a
ten-second window. Passes at 32 through 42 leave the count at one. A
patch or the next timer at 42.530 counts 19.389 again. Admitting 42.530
moves the cursor past both times. A trigger or backfill wakes the workflow
as part of its patch. An update wakes it under the old definition
(`service/worker/scheduler/workflow.go:305-335,708-740,779-787,811-844,1088-1099 @ v1.32.0`).

**Decision on close delivery.** While a start waits for a running workflow,
the node keeps the schedule's lease and reads the first blocking chain once a second.
A close committed on the same node ends the wait at once. One committed on another node
is seen by the next read. For example, when A continues as B, the start waits through
A's close, and if B finishes on another node, the read within the next second finds it.
Tokeira reads because a call to the run's owner would stay open for as long as the run
does, and would have to follow the home whenever that moves. Temporal's watcher uses a long
poll served by the run's shard owner
(`service/worker/scheduler/activities.go:123-132`,
`service/worker/scheduler/workflow.go:1619-1639`,
`client/history/client_gen.go:662-679` and
`service/history/handler.go:884-901 @ v1.32.0`).

Describe also wakes the schedule when it omits a tracked run. It answers from
what it read, and then asks for the refresh through the inbox, like any other request,
so the node that drives the schedule hears of it wherever the describe ran. It asks for
nothing while an earlier refresh waits. Nobody waits for this write, and if it fails the
next describe asks again. A completion and a refresh that are ready together share a single
elapsed range, so they recount the missed prefix once
(`service/frontend/workflow_handler.go:4516-4550` and
`service/worker/scheduler/workflow.go:789-790,836-844,1031-1037,1447-1458,1619-1641 @ v1.32.0`).

The waiting schedule leaves one entry in an index of this node
(`crates/tokeira-runtime/src/schedule/watcher.rs`), keyed by namespace and first run
ID across all local lanes. It enters it before it reads the chain. So a close before that
shows in the read, and a later one takes the entry out and wakes the schedule. The
committing lane does one indexed removal and takes no schedule lock.
A close with a successor leaves the entry. The entry only prompts a read, and the
read decides, so losing one costs a second at most. The wait ends with the lease, and the
entry with the wait.

Each check reads the current pointer and a run, confirming
the pointer once if the run is closed. An unpublished successor or a
read error keeps the slot occupied. If another chain owns the ID,
the schedule's task starts at the original run and follows the recorded
successor IDs. It reads at most one lookup, one run and one final event
per run of that chain. No request waits for these reads. A pass checks the
first chain while a start waits, and makes at most one full pass over the
tracked set on admission or describe refresh
(`service/worker/scheduler/activities.go:123-151,176-203,216-228,314-365 @ v1.32.0`).
Without a waiter, an admission or a refresh, a tracked run costs no
repository reads.

The elapsed search caches the number of misses between the cursor and
the end of its walk. Each wake adds that prefix in constant time. A patch
processes the elapsed range once. Only a full update asks the workflow to
calculate its next wakeup again. The wake counts each miss once before
advancing its cursor. For example, a patch at 31 that first finds the
miss at 19.389 reports one miss. A separate patch at 32 reports two.
A pass for neither a due time nor a signal adds nothing. Admitting a time, skipping a paused or
exhausted range, or replacing the spec clears the prefix
(`service/worker/scheduler/workflow.go:305-335,708-740,1088-1099 @ v1.32.0`).

The workflow sleeps while paused or out of actions. A pause patch first
processes the active range. The next signal, including an unpause or an
update restoring actions, skips the elapsed range through the signal time.
For example, a pause at 5 keeps 19.389 in the preview even at 25. An
unpause at 25 skips that start. A patch consumes any cached wakeup
already due and keeps later ones. If a pause at 40.1 and an unpause at
40.6 retain a cached start for second 40 due at 42.530, the list memo can
still show it. A fresh describe searches after 40.6. The list adds the
cached time only if earlier than the fresh answer and still within the
action count, leaving the shared answer alone. It remembers that one
time at the signal so that a later pass cannot change the sleeping
schedule's list entry. Inserting it moves at most five times
(`service/worker/scheduler/workflow.go:508-517,547-591,698-711,751-773,801-804,1112-1125,1152-1155,1219,1270-1272 @ v1.32.0`).

The record holds the applied definition, ongoing backfills and buffered
starts, and the inbox the changes for the next wake. The record
keeps `ScheduleInfo::last_processed`,
`search.update_nominal` and `search.list_wakeup` because a new search
cannot reconstruct the nominal match across an update or the extra
jittered time visible in the list. The instant that the past has been walked to,
`SearchState::last_tick`, only bounds the next walk. A pass
can advance it during a pause without moving the preview. Recent
actions include manual starts and cannot reconstruct this time. Retention
uses the next wakeup beyond the processed window, including any pending
jittered start, and counts from the last event. A paused schedule stays
even when its last previewed action is in the past
(`service/worker/scheduler/workflow.go:312-335,369-373,1679-1705 @ v1.32.0`).

Only a full update sets `info.update_time`. It clears the cache and keeps
the last processed time. The reset to the last event at line 1024 is
disabled by `UseLastAction`. The replacement ignores jittered times strictly
before the update. For example, an update at 15.5 keeps 19.389, as does
one at 19.389 if the old schedule has no start due. An update that ends
a pause at 40.7 skips the nominal second 40 even if it would fire at
42.530. The search starts after the later of the processed time and one
nanosecond before the earliest qualifying nominal time. The replacement
already finds that nominal time when jitter crosses the update. Otherwise
the update itself is the inclusive lower bound. This costs a comparison
and a subtraction per preview, with no extra parse or calendar search
(`service/worker/scheduler/workflow.go:305-335,426-430,702-719,995-1028,1142-1147 @ v1.32.0`).

**One wake per schedule.** The executor uses one cutoff for admission
and selection. For example, when a start at second 10 holds it until 14, the next
wake admits all elapsed times through 14 with the published calendar and
catchup window. A pause received during that start applies after admission
and suppresses the selected automatic actions. If a replacement is ready too,
it supplies the action, policies and limit, and whichever of the two arrived
last decides whether the schedule is paused and what its note says. The
executor recalculates the next wake with that definition,
including equality at the update time, then runs backfills and decides
the buffer. This follows the default workflow scheduler
(`common/dynamicconfig/constants.go:3159-3163`,
`service/frontend/workflow_handler.go:3879-3887` and
`service/worker/scheduler/workflow.go:305-335,363-388,715-719,1088-1099 @ v1.32.0`).

**Decision on conflicts.** Tokeira returns `FAILED_PRECONDITION` at
receipt, because a caller that gets an error can describe the schedule
and try again, while one whose update is dropped in silence never learns
of it. A repeat of a refused update is refused too. A nonzero token must equal
the token in the schedule's row. Zero bypasses the check, and acceptance is final.
An accepted update, pause or unpause moves the token in the same write, and a describe
shows the change with that token at once. What a node has answered then holds for the next
request, whichever node gets it. For example, of two replacements that present the same
token during one held start, the second is refused, and it succeeds with the token that a
describe shows after the first. A client that sends pause, describe and update in turn
succeeds even while a start is held back. Temporal's frontend
acknowledges signal delivery and the workflow tests the token after
the patch, discarding a conflicting update. Its describe is a query, which waits for the
signals before it (`service/frontend/workflow_handler.go:4732-4739,4760-4775`,
`service/history/api/queryworkflow/api.go:156-162` and
`service/worker/scheduler/workflow.go:508-517,995-1028,1088-1099,1311-1316 @ v1.32.0`).

**Decision on patches.** Tokeira applies every accepted patch in
receipt order so that a later pause cannot erase an acknowledged trigger
or backfill. For example, a trigger followed by a pause still runs the
manual action. Temporal drains all ready messages into one slot per
channel, so a later patch can replace an earlier one before application
(`service/worker/scheduler/workflow.go:465-518,779-787,841-844,1088-1099 @ v1.32.0`).
The inbox keeps the ordered triggers and ranges, the final pause state
and note, and the number of pauses and unpauses, each of which moves the token. There is
no intervening buffer decision that could observe an intermediate note.

The same order holds between a pause and an update. For example, an update arrives during
a start and then a pause: both have been answered, and the schedule gets the new definition
and stays paused. v1.32.0 applies the pause first whichever came first. That moves the
token, so it then drops an update that has one, and an update without one undoes the pause
(`service/worker/scheduler/workflow.go:995-999,1088-1099,1311-1316 @ v1.32.0`). An update
that arrives after a pause replaces the pause here too. Of two waiting updates the last is
applied. If it leaves out the search attributes, it takes over those of the first, because
the first would have set them and the second would have kept them.

**Backfills run in bounded passes.** A patch queues ranges and returns without
searching them. For example, ten years of minute starts occupy one range.
The record keeps up to 1,000 ongoing ranges and 1,000 buffered
starts independently. Waiting starts precede new automatic times, then
triggers. Each excess range or start adds one to the same `buffer_dropped`
count before overlap selection. Describe reports that count
(`proto/upstream/temporal/api/schedule/v1/message.proto:287-307,325-331`,
`service/frontend/workflow_handler.go:4863-4878` and
`service/worker/scheduler/workflow.go:212-213,465-495,1354-1367 @ v1.32.0`).

Each wake uses the calendar after any replacement. The executor starts a
range only below 500 buffered starts. One range at 499 can supply all ten
starts. Two ranges with six times each can supply six and four if the
buffer still has fewer than 500 after the first six. The first search
begins one nanosecond after the requested start minus one millisecond,
because the search includes its lower bound. Subsequent passes begin one
nanosecond after the last admitted action's jittered time. Spending the last
place keeps that range first, even at its end. The next pass tests for
exhaustion. Manual starts retain their gate exemptions and nominal IDs
(`service/worker/scheduler/workflow.go:305-335,363-368,479-495,578-589,708-755,847-872 @ v1.32.0`).

One pass visits at most 1,000 ranges and admits at most ten times in total.
Each exhausted range can cost one final search for a next time, so the
bound is 1,010 next-time searches, including empty ranges. Each search
retains the exclusion limit of 1,209,600 candidates and the calendar year
limit. The executor searches on the blocking pool under one permit.
At half capacity it needs no permit for backfills. A patch
never waits for these searches or for workflow starts, and neither does another schedule
(`common/dynamicconfig/constants.go:3517-3530` and
`service/worker/scheduler/spec.go:295-340 @ v1.32.0`).

Only the first range can hold the schedule open. Its override takes
precedence over the current schedule policy. If it resolves to AllowAll,
the engine sets a deadline one second after the wake finishes, even on a
paused or exhausted schedule. A Skip range ahead of AllowAll gives no
hold. A signal or a watched close can wake the executor sooner. The
deadline is stored with the wake's decision, before anything is sent, so another
node goes on with the ranges if this one dies. It is less than five seconds away, so the
node keeps the lease and waits. A wake that drains the
queue clears the deadline and the ordinary last-event check applies
(`service/worker/scheduler/workflow.go:371-387,798-844,874-877,1344-1351,1679-1705 @ v1.32.0`).

**Buffer and start order.**

The executor resolves each unspecified policy at the buffer decision.
It selects AllowAll starts in order, then at most one non-overlapping
start. Only the latter enters the tracked running set. Skip counts a
conflict with a selection even if its start later fails. BufferOne
keeps the first waiting time. CancelOther and TerminateOther replace a
selection that has yet to start. Against a running workflow they keep
the request buffered until closure and suppress overlapping starts.
Termination takes precedence. Both policies send only the workflow ID
as the target and restrict the request to the first run ID recorded
by the schedule. The kernel checks the restriction against the run
admitted by the commit fence. A reused ID cannot redirect the request.
Cancellation of a closed execution has no effect. Termination of a
closed execution and a mismatched open chain fail. A refusal does not
release the slot or fail the schedule. The next decision can try again
after checking the chain
(`service/history/api/requestcancelworkflow/api.go:30-62`,
`service/history/api/terminateworkflow/api.go:30-58`,
`service/worker/scheduler/activities.go:233-289` and
`service/worker/scheduler/workflow.go:1436-1458,1643-1677 @ v1.32.0`).

The executor charges only eligible
automatic selections. A manual request may reuse a closed workflow ID.
Automatic starts reject duplicates. An explicit AllowAll override omits
the last completion result and continued failure
(`service/worker/scheduler/workflow.go:1499-1511,1524-1530 @ v1.32.0`). A refusal or a closed
gate can cause another pass over the retained buffer before the next signal
(`service/worker/scheduler/buffer.go:47-112` and
`service/worker/scheduler/workflow.go:751-774,1344-1352,1390-1468 @ v1.32.0`).

The catchup window applies once. `advance_processed` counts and removes
times older than the window before a timer or signal admits them. The
buffer retains that decision across subsequent overlap waits. For example, a time admitted at the fifteen-second
boundary stays eligible if an update shortens the window to ten seconds.
Temporal uses the window again to set the start activity's timeout.
The five-second minimum lets it attempt a start even after the window
closes (`service/worker/scheduler/workflow.go:182-188,727-740,1376-1419,1485-1496 @ v1.32.0`).

**Workflow identity.** The ID uses the nominal second. For example,
a match at midnight delayed by nine seconds gives
`sync-1970-01-01T00:00:00Z` and a schedule time nine seconds past midnight.
The calendar walk keeps both instants together through cached wakeups,
replacement, buffering and backfill. This adds one timestamp per match
and no second search. `keep_original_workflow_id` round trips through
describe. The default scheduler always appends the timestamp. It converts
to UTC and drops the fractional part for both the suffix and
`TemporalScheduledStartTime`. A trigger uses its own timestamp for both
instants. PatchSchedule fills a missing timestamp at receipt. The first
wake supplies an omitted initial timestamp and any wake supplies an
explicit Go zero time
(`service/frontend/workflow_handler.go:3669,4806-4808` and
`service/worker/scheduler/workflow.go:205,285-286,468-477,739,857-863,1354-1367,1475-1480,1527,1558-1565,1586-1597 @ v1.32.0`).

An automatic start rejects an ID used by a closed run. Triggers and
backfills can reuse it. A running ID refuses all three. A refused
attempt adds no action to the count or recent history. An automatic
attempt still spends its limited action
(`service/worker/scheduler/workflow.go:751-774,1413-1433,1462-1469,1506-1525 @ v1.32.0`).

Each start reads the clock after obtaining its own permit, and again for
every attempt. The request uses that instant for both `now` and `received_at`. A slow first start
can delay the second without moving the admission cutoff
(`service/worker/scheduler/workflow.go:1413-1419,1535-1556 @ v1.32.0`).
The scheduler reads its clock immediately after a successful start.
The result keeps the scheduled instant, including jitter, in
`schedule_time`. Its `actual_time` includes the wait for a permit and
the start request. A trigger at 20.5 that succeeds at 31.5 therefore
counts as an event at 31.5 for idle retention
(`service/worker/scheduler/activities.go:67-86` and
`service/worker/scheduler/workflow.go:1558-1565,1689-1704 @ v1.32.0`).

**A pass over one schedule.** The executor is the task that a node runs for a schedule
whose lease it holds. One pass reads the row, walks the elapsed range, takes the inbox,
decides on a private copy, stores the decision, sends it and stores the outcomes. Nothing
that it does before the first write can be seen, so a pass that ends early is done again
from the same row. It stores its decision and the emptied inbox in one write. A change
that is accepted in the meantime makes that write start again with the new inbox, minus
what the record says it has applied. For example, a trigger received
while a replacement waits for a jitter search runs under the replacement
on the next wake. A permit wait or slow start cannot move the decision
instant for a later selection. If nothing was selected and the inbox was empty, there is
nothing to store before the pass rests.

The next wake uses the schedule's own cursor. After admitting work the executor looks at
the time again. For example, if a start at second 1 blocks through 15, a ten-second
window counts seconds 2–4 as missed and admits 5–15 immediately.
Temporal's sleep uses the next deadline and accepts zero delay
(`service/worker/scheduler/workflow.go:214,383-388,798-844 @ v1.32.0`). A pass rests only
once its next time is known and still ahead. Each immediate
pass advances the walk strictly beyond the previous cutoff. So
a waiting buffer or a missed prefix alone cannot repeat the pass.
No change request waits for an executor's
calendar searches, namespace permits, starts or overlap requests
(`service/worker/scheduler/workflow.go:312-368,727-737` and
`service/frontend/workflow_handler.go:4760-4775,4863-4878 @ v1.32.0`).

Only the last raw match through the update can survive. Jitter ends
strictly before the next raw match, including an excluded one, and is
less than 4,294,967,295 milliseconds
(`service/worker/scheduler/spec.go:333-340,388-407 @ v1.32.0`).
Without positive replacement jitter or a backfill to search, the
executor needs no permit. For example, it can apply a pause while every
permit is busy. The elapsed window under the previous spec has at most
one candidate per second of elapsed time. A replacement with positive jitter also needs a forward
search and bisection over the jitter span to find the last possible nominal
time. It waits for a search permit and runs on the blocking pool so that
this search leaves the async worker free. A window covering one candidate
checks exclusions and jitter, including one lookup for the following raw
match. Each probe and lookup covers at
most the same jitter span, under 50 days. Each uses the calendar field
jumps described below.

The search for the next time comes last, on a copy of the schedule. While it waits for its
permit or runs, a request or a time that falls due ends the wait: the pass stores what it
has, and the next one searches again from where the walk of the past ended. For example, a
trigger starts at once although every permit is taken by other schedules. The walk is
part of the record, so an excluded second is never counted twice.

#### Searching to the last calendar year

Every search for a schedule's next times runs, with or without exclusions, until it
has the times asked for or there are none: describe asks for ten
(`ScheduleEntry::future_action_times`), the pass for the five that a list shows, and for
the one that wakes the schedule next. A schedule with limited actions asks for no
more times than it has actions left. v1.32.0's default scheduler searches the same
way (`getFutureActionTimes`, `FutureActionCount`, `FutureActionCountForList`,
`service/worker/scheduler/workflow.go:206-208, 1107-1150, 1127-1129, 1219 @ v1.32.0`).
For example, a calendar for noon UTC on 29 February when it is a Monday describes
2044-02-29 12:00 and 2072-02-29 12:00, and one for 30 February has no next time, so
idle retention removes it. The walk for the due actions ends at the pass's
cutoff, and the next wakeup past it is found on the blocking pool
(see No waiting on a search).

*The end of 2100.* v1.32.0 ends a search in two ways. A calendar's own walk gives up
once its local year passes 2100 (`maxCalendarYear`,
`service/worker/scheduler/calendar.go:35, 159-161`), and any next time, from a
calendar or an interval, ends the spec once its nominal time's UTC year passes 2100
(`pastEndTime`, `spec.go:301-303, 328 @ v1.32.0`). In
`crates/tokeira-runtime/src/schedule/search.rs`, `calendar_wait` gives up past the
local year 2100 and the search stops at `CALENDAR_END`, 2100-12-31 23:59:59 UTC, so a
calendar time must fall in 2100 or before both in its zone and in UTC. Both tests
read the nominal time: jitter is added after them and may carry the last time into
2101 (`spec.go:333-338`), so the window a next-time search uses has no end of its
own (`NO_WINDOW_END`). For example, a daily 03:00 in Asia/Tokyo last fires at local
2100-12-31 03:00, 2100-12-30 18:00 UTC; a daily 22:00 in America/New_York last fires
at local 2100-12-30 22:00, because its 31 December 22:00 is in 2101 in UTC.

*Calendar fields.* A calendar field other than the year that lists no range matches
no value, so its calendar never fires; an empty year matches every year
(`makeBitMatcher`, `makeYearMatcher`, `calendar.go:82-93, 344-368 @ v1.32.0`). A
range whose end is before its start stands for its start, and a step below one for a
step of one (`iterateRanges`, `:370-383`). The SDKs fill every field but the year
before they send a calendar, so only a client that builds the request itself meets
an empty field.

*Cost of a search.* Before the walk begins, `live_calendars` leaves out a calendar
that can produce no time at or after the search's start: one with a field that
matches no value in its range (a minute of 60), one whose days of the month fall in
none of its months (30 February, 31 April), and one whose years all lie before the
start's year or after 2100. Each test reads the bounds and steps of the ranges, a few
comparisons a range, so leaving a calendar out costs less than one step of the walk,
and the test runs on every search rather than being kept per version of the spec.
The walk (`next_nominal` and `calendar_wait`) moves from candidate to candidate. At
each step it asks every live calendar how far away the first time it could match is,
and goes to the nearest. A calendar answers with the 1st of the next local month when
its year or month rules out this one or none of its days is left in it; with the
first day left in the month whose day of month and day of week both match; and on a
matching day with its first matching hour, then minute, then second. v1.32.0 skips by
the same fields (`calendar.go:162-200`). The walk stops at the next
transition reported by Jiff. It also stops at the end of the skipped or
repeated period. Inside a gap it checks at most two readings at a step,
the displayed fields and the fields the clock skipped. It never scans the
seconds of a change to discover its length.

A search costs O(steps × the ranges of its live calendars). It takes
one step per ruled-out month, at most two extra boundaries per clock
change, and steps to reach each matching day, hour, minute and second.
Requirement 27 bounds the number of excluded candidates. A search from
2026 through 2100 covers at most 900 local months and about 150 transitions
in a zone with two changes per year. The scheduler input limit of 2 MiB
bounds the number of calendars on create and update
(`common/dynamicconfig/constants.go:387-391 @ v1.32.0`, Requirement 13.8).

*Searches per call.* A list or count query searches nothing. Describe makes at most
one search, for ten times, and `ListScheduleMatchingTimes` one, for the times
in its range. Create makes one, for the five that a list shows, and another if its memo is
near the limit. The executor searches each backfill range it reaches, and at the end of a pass that changed something once for the
next wakeup and once for the five times. Each runs on the blocking pool (see No waiting on
a search). Apart from these a pass walks only the past since the one before it. A held
answer serves describe and the pass only when it holds as many times as the
call asks for or all the times there are, and each search's answer replaces the one
held before. So a describe after a pass searches again, unless the pass found fewer than
five times, and a second describe reads the held answer.

*Answers held.* Each node keeps the last answer for up to 4,096 schedules, those it drives
and those it describes. A preview and a lookup for a held preview use the same
start computed from the schedule that was read. The answer records its conflict token,
search start and first nominal match. It covers a request at that token starting
at or after the search start and strictly before the first nominal match.
The answer must contain enough times or all there are. Wall time passing
a nominal or jittered time cannot invalidate a paused preview. Processing
the first action advances the start past that nominal match even if the
conflict token stays unchanged. A search stopped by the exclusion limit
before finding a time is never held because a later start can get past
that limit. The answers are kept by the schedule's key and the number of its last update, so
a replacement or a new schedule under the ID begins without one.
An answer is disposable, isn't stored, and losing it costs one search.

*The conflict token.* v1.32.0 moves a schedule's conflict token on an update, on a
patch's pause and on its unpause, on a pause after a failed or timed-out run, and
when a scheduled action uses one of the schedule's remaining actions (`incSeqNo`,
`service/worker/scheduler/workflow.go:511, 516, 765-769, 925-938, 1028 @ v1.32.0`).
Nothing else moves it: a workflow that starts or finishes, a recent action, a
buffered or skipped action and a missed catchup window leave it where it was.
A patch with both a pause and an unpause advances the token twice.
A failed start still spends the action but adds no result. Manual actions
leave the balance alone. The first eight bytes of the caller's token are
a big-endian number. A shorter token counts as zero
(`service/frontend/workflow_handler.go:4736-4738` and
`service/worker/scheduler/workflow.go:508-517,751-774,1311-1316,1413-1430 @ v1.32.0`).

*Repeated and skipped local times.* Each local date and time a user
schedules is one event, so it runs once. Schedule calendars, cron strings
and workflow cron use the same rule in the selected zone.

- A repeated time runs at its first occurrence. In London a daily 01:30
  runs at 01:30 BST. A calendar for every quarter hour runs at 01:00,
  01:15, 01:30 and 01:45 BST, then at 02:00 GMT.
- A skipped time uses the offset in force before the change (RFC 5545
  §3.3.5). In London the skipped 01:15 and 01:45 run at 02:15 and 02:45
  BST. If the calendar also selects 02:45, that instant gets one run.
  The selected local date and weekday still apply, even for a skipped
  midnight in Beirut or a skipped Friday in Apia.
- An interval spec gives a fixed real-time rhythm. A 15-minute interval
  stays 15 minutes apart through either change.

Exclusions match the time the clock shows at the candidate instant, before
jitter. A Sunday exclusion from 01:00 through 01:59 allows a run moved
from 01:30 to 02:30 BST. An exclusion for 02:30 suppresses it. In autumn,
an exclusion for 01:30 covers both times an interval can reach that reading
(`service/worker/scheduler/calendar.go:96-110` and
`service/worker/scheduler/spec.go:315-340,377-385 @ v1.32.0`).

The walk in `crates/tokeira-runtime/src/schedule/local_time.rs` uses
Jiff's `Disambiguation::Compatible` (PEP 495 `fold=0`). It checks adjacent
transitions even when a window starts inside a change. It skips the second
occurrence of a repeated period. For the duration of a gap it also reads
the skipped fields using the old offset. Taking the earliest instant across
all matches merges ties before exclusions and jitter. Firing, catch-up,
backfill, `ListScheduleMatchingTimes`, describe, list and their held answers
use this walk. Each excluded instant counts once towards the search limit.

Named zones come from Jiff's bundled IANA 2026f data so all hosts agree.
The compiler accepts exact spellings and backward links such as
`US/Pacific`. It refuses a name found only in the host's zone files.
An empty name, `UTC` and `Local` use UTC to keep results independent of
the host. Go's `LoadLocation` uses the host for `Local` and checks host
files before the embedded data (`cmd/server/main.go:10 @ v1.32.0`, Go
1.26.8 `src/time/zoneinfo.go:663-695`, `src/time/zoneinfo_read.go:531-553`).
Workflow cron uses its caller's UTC clock for `Local`
(robfig/cron v3.0.1 `spec.go:68-82`). Schedule cron prefixes must agree
with one another, including absent prefixes. A nonempty prefix conflicts
with a different explicit name or supplied zone data
(`service/worker/scheduler/calendar.go:241-265`,
`service/worker/scheduler/spec.go:77-111,167-212,272-285` and
`service/frontend/workflow_handler.go:6924-6941 @ v1.32.0`).

Temporal v1.32.0 omits a skipped time and runs a repeated time at both
occurrences, as in US/Pacific. It constructs each candidate with Go's
`time.Date` and applies an hour correction
(`service/worker/scheduler/calendar.go:115-209` and
`service/worker/scheduler/calendar_test.go:205-247 @ v1.32.0`).
When the offset after the change is UTC or east of it, Go can select
the second occurrence (Go 1.26.8 `src/time/time.go:1750-1772`).
The correction can then repeat a time in the preceding hour or skip
matches of a frequent schedule. For example, a London 00:30 can also
run at 01:30 BST. Temporal's workflow cron advances hours and minutes
by elapsed time, which can carry a match across a local date boundary
(`common/backoff/cron.go:19-23,38-54 @ v1.32.0`, robfig/cron v3.0.1
`spec.go:117-174`).

*New time zone data.* A release can bring newer data for a zone, and for a while nodes of
two releases can take turns with one schedule. The same instant then has two readings, so
the place of the walk alone no longer tells which local times are over. The record
therefore holds readings of the clock (`crates/tokeira-runtime/src/schedule/turns.rs`):

| Stored | Meaning |
|---|---|
| `here` | How the data in use read the clock in the two days up to the place of the walk: the offset at the end, and the last change of it with the offset before |
| `next` | The same up to when the next start is due, jitter included, if it is known |
| `before` | The readings of other data at the place where each was last in use |
| `idle` | When in those two days no time could have an action: before the definition, in a pause, and with no actions left |

Two days is more than two versions can differ: offsets lie between -12 and +14 hours, and a
zone that crosses the date line skips a day. Jiff doesn't tell the version of its data, and
a new version changes few zones, so a node compares readings. It does so each time it
loads a schedule. If its own data gives the same ones, the node keeps the stored next time.
Otherwise it moves `here` to `before` and searches again, from two days before the place. If
`here` lies before the last reading in `before`, the node
that stored it stopped before it walked. Then nothing has had its turn under its data, and
`here` is dropped. A calendar match is left out in two cases:

- It was over under one of the earlier readings: the instant at which its turn came lies at
  or before the place of that reading.
- Its instant had an action under an earlier reading, although the clock showed another time
  then. The workflow ID names the instant, so a second start would be the same workflow. An
  instant that lies in `idle`, or that an exclusion left out by that reading, had none.

So a match that no earlier walk reached is found even if it now lies in the past. It starts
at once, without jitter. For example, a job runs daily at 09:00, and a node of the new
release first works it when it is 08:30 by the old reading and 09:30 by its own. The job
starts then. An interval counts elapsed time, so its times go on from the place itself.

The search isn't cut off where the definition or a pause began or ended. The readings decide
there too, because each was taken by the clock that the client saw. For example, a client ends
a pause at 09:10 while a job for 09:30 is still to come. Newer data then puts 09:30 into the
pause. The reading from the end of the pause doesn't have 09:30 as over, and no instant of the
pause had an action, so the job starts. A time that was over at that moment stays over. So the
order of a change of the spec and of the data matters: what is over for a new spec is told by
the data in use at its update. At most 32 pauses are kept. With more in two days, a time that
newer data puts into the oldest is left out.

A time that comes earlier under newer data is late at its next walk, and only the data is to
blame. Until that walk is stored, `next` keeps the earlier data's reading. The walk reads
from it when the local time would have come, with its jitter, and when the next start was due.
No node had to look before that start, so the later of the two is the instant that counts for
the catchup window, for the time that the action reports and for how long its start is tried.
The workflow ID names the new instant, so that it stays unique. For example, a daily job with a
catchup window of 10 minutes was stored for 09:00 UTC, and newer data puts it at 08:00 UTC. A
node that wakes at 09:00 UTC starts it, as v1.32.0 does with the next time that it had
stored.

An earlier reading is dropped once the walk is two days past it. It is dropped sooner if the
data in use gives the same one and has walked past the places of all the others. Until then
it still says what a node with other data left out. For example, an hourly job runs at
09:00. Newer data shows 09:00 again at 10:00, so that is left out. If the earlier data then
returns, its 10:00 has had no action, and only the reading from 09:00 tells so. The list
stays short however often nodes of two releases take turns.

If only `next` differs, the place stands and the node searches from there. That can also be
because of the jitter. For example, jobs for 09:00 and 10:00 have an hour of jitter, and the
first one waits until 09:40. Newer data sets the clock forward at 09:01, so that it shows
10:00 at 09:03 by the earlier clock. The walk goes on from 09:40, so only a reading that
reaches that far shows that a time has come before it.

A time that newer data moves forward would still be missed until the old one, so a schedule
whose next time is further away rests for at most a day, less a part of an hour that depends
on its key, so that schedules don't all look together. Such a look claims the schedule, finds
nothing to do and releases it. It writes only the lease and the next look.

Six cases are accepted:

- A time that newer data moves forward can run at its old wake, so late by the change, if no
  node looks at the schedule before that.
- If nodes of three versions that disagree take turns within two days, and two local times
  fall on one instant, a node can judge wrongly whether that instant had its action.
- The times that a list shows for a paused schedule are those of its last pass, while
  describe always uses the data of the node that answers.
- The two readings don't show a change of the clock that lies more than two days after the
  place and more than two days before the next start. Without exclusions only a time whose
  jitter is longer than two days depends on it, and keeps the start that the earlier data
  gave it. The search found no other match in between. With exclusions more can, because the
  clock says which instants an exclusion covers. For example, an interval comes each Wednesday
  at 09:30 UTC, and only times shown between 10:00 and 11:00 are allowed. Newer data moves the
  start of summer time from 29 to 15 March. The runs of 18 and 25 March are then left out,
  unless something else makes a node search before them.
- A reading ends at the next start and doesn't say which clock changes the earlier data had
  after that. If newer data arrives during a long outage that spans such a change, the instant
  at which a missed time would have come by the earlier data can be an hour off. It still has
  one turn, but its catchup window counts from the wrong instant: with a short one, the time
  may run although it should count as missed, or the reverse. No later change is stored, and
  both ways to guess it, to keep the last offset or to shift by the difference of the two
  readings, are wrong for some data.
- A node that doesn't know a schedule's zone leaves it to the others for five seconds (see
  below). If the store fails for every node just then, these seconds pass although nobody could
  look, and that node can be the first to take the schedule afterwards. It handles the requests
  that wait and leaves the times alone, and a node that knows the zone finds them within a
  minute. Only if a pause, an unpause or an update waits are the times before it passed over.
  The node's own failed looks don't tell it whether the others could look, and with longer
  waits every request to a schedule whose zone nobody knows would take longer too.

*A zone that a node doesn't know.* A zone's name can be newer than a node's data, or no longer
be in it. Such a node must not touch what is stored about the times, because it can't tell
them. When the schedule is due, the node gives its lease back at once and leaves the schedule
to the others until it has lain due for five seconds (`ScheduleStore::nobody_took` in
`crates/tokeira-runtime/src/schedule/store.rs`). A node that knows the zone finds it at its
next look, within a second. If the schedule is still due after that, no other node can work it.
The node then does what needs no times: it applies the requests and starts triggers and the
actions that already wait. A backfill finds no time. An update, a pause and an unpause pass
over the time so far, as v1.32.0 does without a compiled spec. Otherwise the place and the
readings stay as they are, so the times since then still run once a node knows the zone.
Such a schedule is looked at each minute, and also when its stored next time comes, because a
node that knows the zone may be back by then. The log warns of it once for each definition.
v1.32.0 removes it after seven days, because it has no next time. Here a later release can
know the zone, so it stays (`ScheduleEntry::next_wake`).

The stored wake time tells how long a schedule has lain due. Each claim moves it, and a request
leaves it alone if the schedule is due already. That a look doesn't return a schedule tells
less: it returns the first sixteen of a bucket, and others can stand in front. Only if no
bucket is full has a node taken the schedule, and that can be the looking node itself. Sixteen
or more schedules of one bucket that wait for other nodes hide those behind them in the same
way, so the starts of other schedules there can be up to five seconds late meanwhile.

*A spec's own zone data.* `crates/tokeira-runtime/src/schedule/zone_file.rs` reads the data as
Go does and writes it again as a plain file for jiff, which refuses some files that Go
accepts, such as one without a rule for the time after its last change. A change that leaves
the offset as it was moves no time, however soon it comes after another one: it is left out,
or if a rule begins with it, `local_time::next` looks past it. The data never
changes, so such a schedule stores no readings and needs no daily look. Three kinds of file
fail as malformed although Go takes them, because their times would be a guess: one whose
changes are out of order, one with an offset of 26 hours or more, and one whose rule for the
time after the last change can't be read or names a day that only leap years have.

*No waiting on a search.* No search whose length grows with the spec or with the
distance to 2100 runs under a lock or on an async worker, and none keeps a schedule's
lease from being renewed.
Describe reads a held answer in place, or else searches a copy of the schedule on the
blocking pool (`describe_future_action_times` in
`crates/tokeira-edge/src/translate/schedule.rs`). `ListScheduleMatchingTimes`, a
backfill's times and a create's five times are searched there too, so a search toward 2100
occupies a blocking thread, not the async worker that serves other calls. A list or count
query reads only stored fields and filters in place.

A pass walks the past from the last instant walked to its cutoff, `now`. The cost grows
with that window, at most one candidate for each second of it, and never with the distance
to 2100. A window of up to a minute is walked in place and a longer one on the blocking
pool (see *Gaps*). The previous walk's endpoint is excluded. With or without exclusions, a nominal
time in the window whose jitter puts it past `now` is saved as `Wakeup::At`.
For example, a start at second 10 with 9.389 seconds of jitter stays pending
until second 20. Jitter ends before the next nominal time, so one
wakeup suffices and the search can resume just after it. Retention also
counts this pending start even if it is the last one
(`service/worker/scheduler/spec.go:333-340, 403-406`,
`service/worker/scheduler/workflow.go:578-591, 629-635, 708-711 @ v1.32.0`).
When the window ends the run without a next time, the pass notes how far it got
(`Wakeup::Ahead`, with the excluded candidates counted) and finds the next time on the
blocking pool (`search_window` and `look_ahead` in
`crates/tokeira-runtime/src/schedule/search.rs`). The window and that search count
excluded candidates together. Splitting the walk changes no answer.

When the scheduler skips a range while paused or out of actions, v1.32.0 asks
for the next time after the range. It usually answers from its cache, where the
count of exclusions began at an earlier cached time. The cache compares
jittered times. If a delayed wake passes one start and jitter puts a second
start beyond the wake, the second stays pending even if its nominal time
passed. Unpausing before it falls due lets it fire
(`service/worker/scheduler/workflow.go:325-334, 578-591, 698-711 @ v1.32.0`).
Tokeira keeps one wakeup so a pass need only walk its own window. It retains
a pending wakeup. When a pass needs a fresh search
after skipping a range, it starts at `now` with a count of zero. This
changes a warning or stop only when the exclusions across the range reach 86,400 or
1,209,600 respectively and those after the restart alone fall short.

Searches on the blocking pool are bounded by the store's search permits, one for each
CPU the process may use (`std::thread::available_parallelism`, 4 when it is unknown;
`ScheduleStore::search_permit`). Everything that searches waits for one: a pass, describe,
`ListScheduleMatchingTimes` and create. A schedule keeps its lease while it waits. No one
holds a permit while it waits for anything else, or one slow namespace would stop every
schedule. Tokio queues callers in arrival
order. The wait can last as long as
the longest search in flight, plus work queued ahead of it. Each search for one
next time can reach the hard stop or the end of 2100. With `conformance` the hard
stop can be off. There is no fixed time bound. A client deadline
drops a queued read. An accepted change stays in the store. A search
already running keeps its permit until it ends.
Sustained demand can delay a describe and a wake that
needs a calendar search. The deadline drops the handler in
`crates/tokeira-edge/src/grpc/deadline.rs` (`CallDeadline::call`). Tokio 1.51.6
queues at the front, serves from the back and removes a dropped waiter
(`src/sync/batch_semaphore.rs:340-359, 566-574, 758-780`).

A search is CPU-bound, so more searches at once than there are cores finish none
sooner. Without the bound, every schedule that came due in an outage would start its walk
at once and fill tokio's blocking pool, which the storage layer
also uses for the DNS lookups that open new database connections.

*Work in flight.* A schedule sends its starts in three steps, so that nothing it
has decided depends on the process that decided it.

1. *Decide.* The wake selects starts, or a cancel or terminate, and publishes them
   with the rest of its decision: `ScheduleInfo::starting` in send order, and at most
   one stop in `ScheduleInfo::stopping`. Each start holds the buffered action, its
   request ID, the run ID it proposes and whether it takes the running slot. The IDs
   are drawn here, and a limited action is charged here.
2. *Send.* `ScheduleStore::send_start` and `send_stop` in
   `crates/tokeira-runtime/src/schedule/in_flight.rs` do all the waiting and return an
   outcome. They change nothing in the schedule.
3. *Record.* `ScheduleEntry::finish_start` stores the outcome and removes the start,
   in one step. A thousand AllowAll starts are recorded one at a time as each answer
   arrives in the pass's private copy.

Publishing the decision is one write to the store. An outcome is in the store within
about a second, or at the latest with the write that ends the pass, so a hundred quick
starts share a few writes and a slow one delays the outcome of no other. While a start
waits for its retry, the outcomes before it are stored.

A pass sends its own decision, and an executor that finds a decision left by an
earlier owner finishes that one first. Accepted changes wait in the inbox in the
meantime, and stay there until the write that applies them. For example, if a driver stops after a start commits and before its
answer is recorded, the next driver looks for the run by request ID, records it and
only then applies the pause that arrived in between.

*One run for each start.* Every attempt proposes the same run ID, because the store
compares a request ID only within one run. Two attempts can therefore never make two
runs, even if the first commits after the second began. Before any attempt that may
follow another, `lookup_request_dedupe` looks for a run with the start's workflow ID
and request ID. It finds the run after it has closed or continued as new, which a
manual start needs, since it may reuse a closed ID. A start refused because the ID is
in use is looked up too: the run in the way may be its own.

After the last attempt fails, the scheduler looks once more. This is a deliberate
difference from v1.32.0, which records the failure, counts no action and tracks no run
(`service/worker/scheduler/workflow.go:1419-1428,1536-1546 @ v1.32.0`). If that
attempt did start a workflow, v1.32.0 has lost sight of it, and a Skip schedule starts
the next one beside it. Tokeira finds the run, counts the action and holds the slot, so
the schedule keeps to its overlap policy. The lookup can only find the start's own run,
because the request ID is new for each start. An attempt that commits after the lookup
is still missed, as in v1.32.0. Such an attempt has read the schedule before its outcome
was stored. One that begins later finds nothing to do.

*Retries.* The intervals and deadlines are those of v1.32.0's local activities. The
SDK gives up before a wait that would end after the deadline, so a manual start's
last attempt begins 31 seconds after its first and not at 60. The deadline is read
from the injected clock. The wait itself is a tokio timer, because the clock has no
sleep, and it ends when the lease does or the node stops. A schedule that another node
deletes ends its lease at the next renewal. An attempt that
exceeds its 5 seconds counts as a failure with an unknown outcome
(`service/worker/scheduler/workflow.go:182-194,1483-1496,1535-1545` and
`service/worker/scheduler/activities.go:278-290 @ v1.32.0`). The first repeat is logged as
a warning with its reason, because a start can stay without a success for an hour.

*Homes on other nodes.* Each firing has a workflow ID of its own, and so a home of its own
(`execution_home_bundle`). Only the owner of a home can write its workflows, and in a
cluster most homes belong to nodes other than the one that drives the schedule. In v1.32.0
the scheduler's activities go through the frontend and the history client, which route by
workflow ID (`service/worker/scheduler/activities.go:67-86,233-275 @ v1.32.0`). In Tokeira
the driving node asks the owner of the home (`crates/tokeira-runtime/src/schedule/forward.rs`
and `crates/tokeira-edge/src/grpc/schedule_delivery.rs`). It keeps the decision, the
retries, the start permit and the outcome.

The call is a reference: namespace, schedule ID, schedule key, home, request ID and, for a
stop, the run. The owner loads the schedule from the store, finds the entry with that
request ID and runs the same `start_here` or `stop_here` that it runs for a schedule of its
own. So the two histories can't differ, and a node can't ask for a workflow that no
schedule has decided. The owner answers one of four things:

| Answer | When | What the driving node does |
|---|---|---|
| Done, with the run of a start | This call did it, or an earlier one with the same request ID | Records it |
| Refused | No other attempt can succeed | Treats it as its own refusal |
| Retry | The receiver doesn't own the home, or something failed | Makes the next attempt |
| Gone | The store no longer has the schedule or the entry | Lets the schedule go: its own copy is old |

Everything else counts as a retry: no known owner, a broken connection, a deadline, an
unknown method and an answer that doesn't fit. The owner is looked up again for each
attempt. A receiver that doesn't own the home never passes the call on, so two nodes that
take each other for the owner can't send it in circles.

The owner can be slow. If the driving node loses its lease meanwhile, the next one finds the
start in the record and sends it too, maybe to another owner. All these calls name the
request ID and lead to the run ID in the record, so there is one run. The owner looks for a
run with the request ID before every start, because only the store knows whether an earlier
attempt arrived.

A schedule waits for one call at a time. A node serves 64 at once, apart from the calls of
other purposes, and lets further ones wait. A refusal would cost an attempt, and an automatic
start whose catchup window is over is tried for only 5 seconds. The caller's deadline of 5
seconds ends the wait. Nodes authenticate each other as for the other calls between them, with a credential
that is good for this purpose alone.

*Repeated requests.* A schedule remembers the ID of the request that created it and
the last 64 patch and update IDs it accepted. v1.32.0 remembers every signal ID until
the scheduler workflow continues as new. The shorter list is deliberate: a client
repeats a request within seconds, and a list without a bound would grow with every
change to the schedule. The ID is compared before the conflict token, because the
first copy of an update moves the token that both copies carry
(`service/history/api/signalworkflow/api.go:45,88 @ v1.32.0`).

A deleted schedule leaves these IDs behind for ten minutes, in its row (see After a delete). A
repeat of one succeeds and changes nothing, and a create under a new request ID
replaces them. In v1.32.0 the scheduler's closed workflow holds them until the
namespace's retention ends, and both its dedup checks come before the one that asks
whether the workflow is open (`service/history/api/signalworkflow/api.go:45-56` and
`service/history/api/startworkflow/api.go:338-359 @ v1.32.0`). Ten minutes is
deliberate, for the same reason as the list of 64. For example, a cluster that sees 100
schedules created and deleted each second keeps about 60,000 such rows. A schedule that
ends by itself leaves nothing: it does so at least a week after its last event.

*Gaps.* The driver keeps no position. A walk begins after the latest of the schedule's
own `last_processed`, last walked instant, update time and creation time, so a driver
that has just started continues exactly where the last one stopped. `Matches` keeps
only what the buffer can hold and counts the rest, together with the times that missed
the catchup window and the last time inside it. A walk longer than a minute runs
once on the blocking pool under a search permit. After an
outage every schedule has such a walk, and the permits keep them from filling the
pool. For example, a year of an every-second schedule visits 31.5 million times and
returns at most 1,000. Deleting the schedule gives up its place in line for a permit.
A walk that has begun can't be interrupted, so it keeps its permit until it ends.

`ScheduleInfo::missed_catchup_window` is not a count of distinct times. v1.32.0 moves
its position only when it admits a time, so each later wake walks past the same misses
and counts them again (`service/worker/scheduler/workflow.go:319-320,708,725-734
@ v1.32.0`). `ScheduleEntry::advance_processed` gives the same number without the
second walk: it holds the misses since the last admitted time and adds them all at each
wake for a due time or a signal.

*The stored schedule.* `tokeira_storage::schedule` keeps a schedule in one row of
`tokeira_schedule`. The row has
three documents, because different nodes write them and a list reads only one:

| Document | Written by | Holds |
|---|---|---|
| `record_data` | The node that holds the lease | Everything a restart must keep |
| `inbox_data` | Any node that accepts a request; the holder empties it | The changes not yet applied, the create's request ID and the last 64 others |
| `list_data` | Both | What a list and a count show |

Each document begins with the number of its layout. A number this release doesn't know
gives `NewerLayoutError`, never part of a schedule. The search state is one optional
unit, because part of it could run a time twice or skip one. `ScheduleRecord::updates`
rises with every full update and says which definition an answer was searched for.

*What only describe shows.* Describe returns an action as it was sent, and what a start
uses doesn't give back all of it. The rest is the versioning override, a task queue's normal
name and any kind but the normal one, the reuse policy, a memo entry without a value, a
search attribute that was spelled in another way, a timeout whose nanoseconds hold a second
or more, a retry policy that the start's form changes, such as one with an initial interval
of zero or an interval whose seconds and nanoseconds have different signs, and which fields
were sent empty.
These parts are kept as one encoded `NewWorkflowExecutionInfo` that has nothing else
(`ScheduleDefinition::described`). It is beside the start's own fields and not one of them,
so no start can carry it. A record with such parts, and an inbox with an update that has
them, use layout 2: all of layout 1, and then the parts. Every other record and inbox uses
layout 1, and one of that layout reads as having none.

*No action.* A schedule without an action stores one whose fields are all empty
(`StartWorkflowAction::absent`), and its listing has an empty workflow type. The empty type
tells such an action from any other, because no create or update may leave the type of an
action empty. Both servers accept an empty workflow ID, so that can't tell it. No layout
changes for this.

*Who may write.* Every write names what it expects: `schedule_key`, which is new for
each create, and then the version it read, the lease it holds, or both. The rules are
functions from a row to a decision (`decide_create`, `decide_commit` and the others in
`crates/tokeira-storage/src/schedule.rs`), and both backends apply that decision in the
transaction that read the row. DSQL can report a conflict at any statement, a read
included, or at the commit. Either way the row is read and judged again, up to eight
times, so a caller sees a conflict only when what it expected is no longer true. A claim
and a renewal leave `version` alone, because they change no document and must not make a
request start again. A create that is sent again finds its schedule by the key. It then
claims the lease like any other claim, and its answer has the claim or says that another
node holds it.

*Accepting beside the holder.* A request writes the inbox, the listing and the token, and
never the record. If a node holds the lease, the request also sets `asked_at` to now,
unless an earlier one has, and `asked_node` to a number made from the node's name.
Otherwise it sets `wake_at` to now. A claim and a commit clear `asked_at`. A commit follows
a read of the inbox, and a claim returns the row. A create that takes the lease is the
exception: if it is a repeat, requests may have come since the first one, and its caller
has read none of them. So the caller loads the schedule before it goes on. A renewal keeps
`asked_at` and returns it, so the holder hears of a request within 10 seconds even if its
looks don't reach it. Each
trigger and each backfill has a number, and pauses and dropped changes have running
totals. The record says how far it has applied them. If the holder's commit is refused or
its answer is lost, it reads the inbox again, removes what its own record says it has
applied, and commits the rest. For example, a node applies two triggers and hears
nothing back while a third arrives: the next read has one trigger left, or three of which
it removes two, and in both cases three runs start.

*Finding due work.* `wake_at` says when any node may take the schedule; null means never.
A claim, a renewal and a commit that keeps the lease set it to the lease's end. A held
schedule is therefore not due, and that of a node that stops comes due by itself after at
most 30 seconds. The index is on `(wake_bucket, wake_at)`. The bucket is one of 16, from a
hash of the namespace and the schedule ID. It leads the key because times only grow, and
one growing range would take every write. One statement reads up to 16 rows of each bucket
in time order.

The time is the only condition besides the bucket. DSQL stops reading at the limit only if
it can test every condition in the index. With a condition on the lease it reads every due
row of the bucket and looks each one up, which with 10,000 due schedules is 10,000 rows
for each look of each node. So whatever must not be found has a later `wake_at` instead.
This costs an index entry with each renewal, one for each schedule that a node drives every
10 seconds.

The index has a copy of everything that a look returns: the schedule's name and its key.
For any other column DSQL would have to look each row up. Its planner takes a table for a
small one long after many rows have come, and then finds it cheaper to read all of the
primary key, which has every column. The name and the key of a schedule never change, so
the copies cost no write of their own. The version does change with every write, so a look
doesn't return it.

A look returns no document, so one damaged schedule can't stop the rest. When a claim
finds that it can't read a schedule, it leaves the lease free and moves `wake_at` a minute
ahead. Otherwise 16 of them in one bucket would hide every other schedule there. After the
minute a node of another release may be able to read it. A node starts at a bucket that
depends on its own name, so that nodes don't all reach for the same rows.

*Finding what a node is asked.* A second statement reads up to 64 rows of the index on
`(asked_node, asked_at)`: the node's own schedules with a request it hasn't read, the
longest waiting first. An index with the node's name would be too large beside the longest
schedule ID, so the number has two bytes. Two nodes can have the same number, and a look
drops the rows whose lease names another node. This index has a copy of what the look
returns too, and of the lease's owner. Only a schedule with such a request has an entry.

*Key sizes.* DSQL allows a key 1 KiB, and it refused one of 1,016 bytes. The longest
schedule ID has 977 bytes, which makes a primary key of 993 bytes and, with the primary
key counted in, index entries of up to 1,003. A live cluster has taken both. The columns
that an index only has a copy of are no part of its key.
`the_longest_ids_fit_every_key` computes the size of each key from the migrations and
fails if one is larger than those.

*Large values.* Nine parts of a schedule are limited only by the request that brought
them: the spec, the action, what only describe shows of it, the notes, the memo, the
definition a list shows, a pending update, the last result and the last failure. One of up
to 64 KiB is in its document, and every write of the document writes it again. One of more
than 64 KiB is stored apart, in `tokeira_schedule_value`, in parts that fit a DSQL value,
and the document names it. Its ID is taken from a hash of its bytes, so the memo that the
record and the listing both name is stored once, and the IDs alone tell a commit which
values it must write. The transaction that writes the row adds the values it names and
removes those that nothing names any more. A request leaves the record as it is, so it
reads there what the record still names. If only a commit removed values, a node without
background work would add one with every update and remove none, until not even a delete
fitted one transaction. The largest create has about 8 MiB in three documents and their
values, and one transaction holds 9 MiB of values (`crates/tokeira-storage/src/write_budget.rs`).

*After a delete.* The row becomes a marker: the inbox with its request IDs, no record and
no listing, no lease, and `wake_at` ten minutes ahead. The look for due work finds it then,
and the claim removes it. A create under another request ID replaces it at once.

*Availability.* No call waits for a lease, and none holds a connection after it returns.
A request is accepted while its schedule's holder is slow or gone. No read or write takes
longer because more schedules are stored: each looks at one row, one page or 17 short
ranges of two indexes. The deletion of a namespace removes one page of schedules a call.

*Driving from the store.* A node keeps in memory only the schedules it holds a lease on,
and only while they have something to do
(`crates/tokeira-runtime/src/schedule/driver.rs`).

- *Look.* Once a second, and again at once after a full read, a node asks for due schedules
  and claims them. The same look finds the schedules it holds that have a new request, and
  their executors are told. A renewal whose answer has `asked_at` tells them too.
- *Hold.* Each held schedule has two tasks. One makes the passes and the other renews the
  lease every 10 seconds, so no search, permit or start can delay a renewal. A lease ends
  for its owner 30 seconds after the last claim or renewal was sent, by the node's monotonic
  clock. The store's answer comes later than that, so the node stops before the store lets
  another one begin. `HeldLease::may_send` is asked before every start, cancel and
  terminate.
- *Rest.* A pass gives the lease up in its last write if nothing happens for five seconds
  and no start waits for a running workflow. The same write says when the schedule is due
  next: at its next jittered time, at the end of its retention, or never if it is paused.
  If a request came in the meantime, the write leaves the lease and another pass follows.
- *Stop.* A node that stops claims nothing more, abandons what it is sending and gives each
  lease up with the schedule due at once. A start that it abandoned is in the record, and the
  next owner finds its run by the request ID or sends it. A `tokeirad` begins with this as
  soon as it is stopped. It has at most five seconds for it, in the time that its open calls
  get to end, and one without a controller gives back its claim on the store only after that
  (`crates/tokeira-engine/src/server_stop.rs`). An embedded engine begins with it once its
  open calls have ended or were dropped, and has what is left of the 30 seconds of its
  shutdown (`Engine::shutdown`, `crates/tokeira-engine/src/lib.rs`). A lease that could not
  be given up in time lapses.
- *A run that is gone.* If a run was started, its result wasn't stored, and somebody deletes
  the run before the next owner takes over, that owner starts it again. It finds no run
  under the request ID, just as after a start that never arrived.

At most 32 schedules are read, decided or written at once by a node. Those that send or wait
don't count, so a few slow starts can't hold up the others.

A request reads the row, writes the inbox and is answered. If nobody holds the schedule,
the same write takes the lease, and the pass begins without waiting for the next look. If
this node holds it, the executor is told. If another node does, that node's next look finds
the request. A node with `background` off accepts the same requests but never claims.
Describe applies what is in the inbox to the copy that it read, with the functions that the
executor uses. So a pause shows before any executor has seen it.

*Whose clock.* The times of a schedule are compared only with the store's clock, which each
read and write returns. A pass takes that as its cutoff, or the last processed time if the
clock was set back. The node's own clock measures only how long to wait. For example, a
node whose clock is 30 seconds ahead starts everything on time.

*What it costs.* A request costs one read and one write, and a describe one read. A
firing costs three small writes: the claim, the decision, and the outcome together with the
next time. A start or a search that takes longer than a second can add one. A schedule that
waits for a running workflow costs one write every 10 seconds and one look at the run every
second, and one that waits for its next time nothing at all. Each node reads the two
indexes once a second, at most 256 rows of one and 64 of the other, however many schedules
there are. If more are due than one read returns, it reads again as soon as it has claimed
those. What is left of a deleted schedule comes due after ten minutes in the same order, and
a claim removes it. That counts as progress too, so thousands of deleted schedules hold up a
live one behind them only for as long as their removal takes.

The limit of 30 starts a second for a namespace holds on each node. v1.32.0 divides it among
the namespace's workers (`service/worker/scheduler/fx.go:116-133 @ v1.32.0`). It protects
against load and decides nothing about an action, so it isn't shared or stored.

*Faults.* If the store can't be reached, a request fails with `UNAVAILABLE` and a pass
begins again from a new read after a second, for as long as the lease lasts. A look, a
claim, and each read and write of a pass wait five seconds for the store's answer and then
count as failed (`record_lease::answer`). Without that limit a connection that falls silent
could hold one up for as long as TCP keeps it, while the renewals of its schedule go on and
no other node takes over.

A call that failed may still have reached the store. So a pass that begins again reads the
inbox and its own record first. A claim that failed is asked for once more, because a node
may claim its own lease again. Without that the row would name this node, no look would find
it, and the schedule would stand still until the lease lapsed. The same is done for a request
whose write takes the lease along: the caller gets `UNAVAILABLE`, and the node claims the
schedule by itself. If the second claim fails too, the lease lapses. A record
that a node can't read is left alone for a minute, with a warning. Then any node tries
again, because a later release may have written it. A list that contains it fails, and the log says why.
A namespace's deletion needs no record: it deletes the schedules by their rows, then the
runs, and looks for both again, because a pass that began earlier can still have made a run.
A run that can't be deleted is named in the log.

*A rolling upgrade from 0.9.x.* A 0.9.x node keeps its schedules in its memory, and this
release never reads them. They end with that node. Operators save every definition before
the upgrade and create the schedules again after the last 0.9.x node has stopped. Until then
a 0.9.x node ignores the tables, answers not found for a stored schedule, and can accept a
new schedule that it will lose. The two kinds of node never share a schedule's state. If one
schedule exists on both, an automatic time still runs once, because both use the same
workflow ID and refuse duplicates. A trigger or a backfill could run twice.

*One driver at a time.* A node's store has one driver. A cancelled driver gives up its
leases when its task next runs, and its handle ends after that. A caller that starts a second
one in the same process awaits the first one's handle.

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
`PostResetUpdate` values: what the mask selects (`PostResetOptions`, the kernel's changes
of the override and the priority), the override of the request, and whether its version
needs a task-queue membership check, which the kernel override cannot tell from the
deprecated deployment form. The batch translation and the direct reset share
`post_reset_updates` (`crates/tokeira-edge/src/grpc/translate.rs`), and each workflow's
reset and the direct reset share `reset_run`
(`crates/tokeira-edge/src/workflow_service.rs`), which checks the overrides against the
base run and reactivates their versions after the reset commits. The
translation runs once, when the batch starts; an operation it refuses is kept in
`post_reset_updates` as `Err(message)`, so the batch starts and each workflow's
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

Size checks use the protobuf size Go reports. For example, a metadata
entry with an empty value still carries the value tag and length.
If the payload grows from 127 to 129 bytes, its enclosing length takes
one more byte too. `tokeira_proto::payload_size` measures maps from the
inside out, including details, encoded attributes and every failure cause.
Retry storage decodes the failure for measurement and keeps the original
bytes when it fits. The same measurements apply to workflow starts,
signals, queries, activity fields, command payloads, search attribute
totals, update requests and Nexus inputs and results. Marker details
charge bare keys and whole payload lists. An upsert's initial check
charges only key and data lengths
(`service/history/api/create_workflow_util.go:310-319`,
`service/history/workflow/update/registry.go:418-430`,
`common/util.go:679-686`, `common/searchattribute/validator.go:203-232`,
`service/history/api/respondworkflowtaskcompleted/workflow_task_completed_handler.go:1034,1430-1438`,
`service/frontend/nexus_handler.go:442` and
`components/nexusoperations/executors.go:312 @ v1.32.0`,
`google.golang.org/protobuf/internal/impl/codec_map.go:92-112` at v1.36.11).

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
| `UpdateEventOutcome` (kernel) | `+ Empty`, appended; a batch says it in section 27, and a snapshot that has it is of version 9 or later | `update/validation.go:80-88` |
| `MultiOperationError` (runtime) | `+ StartDeduped` | `StartOutcome` `StartDeduped` (`startworkflow/api.go:887-900`) |
| Request-id info (runtime) | signal entries `{event_type: SIGNALED, event_id: Option, buffered: bool}` behind the override, in the one map that holds start and update ids; start deduplication passes over them, where `1.32.0` keeps two maps that describe merges | `WorkflowExtendedInfo.request_id_infos`; `describeworkflow/api.go:173-182, 295-310` |
| `BufferedAction` (runtime) | `+ manual: bool`; `handle_due_action` takes an `ActionOrigin` | `workflow.go:727, 750-753, 1376-1414` |
| Schedule record (runtime) | resolved `catchup_window`; `state_size_bytes` derived at describe; the answers held in a node's memory per conflict token, not stored | `service/worker/scheduler/workflow.go:411-413, 1333-1342`, `chasm/lib/scheduler/scheduler.go:745` |
| Stored schedule (`tokeira_storage::schedule`) | `tokeira_schedule` (V140, its indexes V141 and V143): `schedule_key`, `version`, `conflict_token`, `wake_bucket`, `wake_at`, the lease, `asked_node`, `asked_at`, and three documents at layout 1; `tokeira_schedule_value` (V142): the values over 64 KiB, in parts | Requirement 31.12–30.18 |
| Pause gate (edge consult site) | production `false`; conformance override `frontend.WorkflowPauseEnabled` | `constants.go:3634-3638` |
| Backlinks policy (config) | conformance override `history.enableCHASMSignalBacklinks`, default `false` | `constants.go:3224-3231` |
| Batch reset operation (`BatchOperationParams::Reset`) | `+ post_reset_updates: Result<Vec<PostResetUpdate>, String>`, `+ reapply_exclusions: Result<ResetReapplyExclusions, String>` | `BatchOperationReset.post_reset_operations`, `options.reset_reapply_type`, `options.reset_reapply_exclude_types`, `reset_reapply_type` |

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
window) and any backfill range or trigger, each manual selection bypasses these gates, leaves `remaining_actions` unchanged
and participates in reconciliation when tracked.

**Validates: Requirements 12.1, 12.2, 12.3, 12.4, 12.5**

### Property 16: Schedule list caps and validation order

*For any* schedule with `n` recent actions and `k` future times, the list entry
carries `min(n, 5)` latest actions and `min(k, 5)` earliest times; for any update
request carrying any set of faults, the refusal is the first fault's in the order
request-id length, start action including its attributes, spec, schedule attributes,
payload size, memo rejection and signal size. For any create request the order is
scheduler workflow ID, request ID presence and length, spec, start action including
its attributes, schedule attributes, limited action count, input size and memo size.

**Validates: Requirements 13.1, 13.2, 13.3, 13.4, 13.5, 13.6, 13.7, 13.8, 13.9, 13.10**

### Property 17: Schedule-id filter algebra

*For any* set of schedules and any query over `ScheduleId` with the eight operators
combined by `AND`/`OR` and negated by `NOT`, list and count return exactly the
schedules satisfying the predicate.

**Validates: Requirements 14.1, 14.2, 14.3**

### Property 18: Schedule describe resolution

*For any* schedule, the described catchup window is `resolve(w)` (365 days for unset,
else `max(w, 10 s)`, so zero and negative windows give 10 s), `state_size_bytes` is
0, and a closed scheduled run pauses the schedule iff `pause_on_failure` and the status is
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
4 KiB measured by Go and keep a retryable server failure with a cause above
that threshold.
*For any* failure and truncation budget, each retained string SHALL be the
longest UTF-8 prefix allowed by the bytes left after earlier fields. Each
level SHALL keep only application or server information with its original
retry flag and follow a nested cause exactly when its budget and depth allow.

**Validates: Requirements 26.1, 26.3, 26.4, 26.5**

### Property 29: Only consecutive excluded candidates count

*For any* finite sequence of interval and calendar matches, exclusion set
and positive limits, the runtime SHALL agree with a walk of the sorted
distinct nominal times. Each run of exclusions that reaches the warning
threshold without hitting the hard limit produces one warning. The first
run reaching the hard limit ends the walk with one hard stop, preserving
all earlier accepted times and warnings.
Duplicate inclusions, duplicate exclusions and gaps leave the outcome unchanged.
*For any* calendars and time zone, the walk that skips the months, days,
hours and minutes a calendar rules out and lands on each change of UTC offset
finds exactly the times a check of every candidate in the window finds,
resolving each local candidate under the clock-change rule.

**Validates: Requirements 27.1, 27.2, 27.3, 27.5, 27.6, 27.8**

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

One wait of Tokeira's own is shown. While releases are mixed, a node can
hold back a workflow callback's result, because an older node would alter
its metadata (`.kiro/specs/online-upgrades/design.md`, component 11).
Workflow Describe then reports `BLOCKED` with that reason and no next
attempt time. The breaker plays no part in it.

### Property 43: Local times agree across searches and firing

*For any* calendar or cron string, each scheduled local date and time
contributes exactly one instant before exclusions, including when the
clock skips or repeats it. Coincident matches merge and the runs strictly
increase. Adding exclusions can only remove runs. Matching times and
backfill agree with firing. Describe and list give the same prefixes as
firing, including when the answers are held.

**Validates: Requirements 27.7, 27.8, 27.10, 27.12**

### Property 44: A gap is walked the same whole or in pieces

*For any* calendar in a named zone, with or without exclusions and jitter, and
*for any* set of instants at which a driver runs across a clock change, one walk
over the whole gap keeps, misses and drops the same times as the walks between
those instants and leaves the same buffer, last processed time and next wake. Each
scheduled local time is started, missed, dropped or still pending, and is exactly one
of these. With room in the buffer each starts once, in order, until a limited schedule
has no actions left. The property compares the times that each walk itself misses. The
counter that describe returns also counts earlier misses again at a later wake.

**Validates: Requirements 27.12, 31.1, 31.10, 31.11**

### Property 45: A stored schedule reads back as written

*For any* definition, memo, position, counts, search state and accepted changes,
with values inside and outside the row, the schedule that is read equals the one
that was written, and so does each large value.

**Validates: Requirements 31.12, 31.16**

### Property 46: Each accepted change is applied once

*For any* order of accepted changes and commits, where a commit can be refused or
lose its answer before or after it is made, each trigger and backfill is taken once
and the count of pauses taken equals the count accepted.

**Validates: Requirements 31.14**

### Property 47: The largest schedule fits

*For any* split of the largest legal request between the parts of a definition,
each document fits a DSQL value, and the create, a full update and the commit that
applies it each fit one transaction.

**Validates: Requirements 31.16**

### Property 48: A node that stops changes no outcome

*For any* point of a pass at which a node stops, or at which its write fails before or after
it is made, and *for any* two such faults in turn, the runs, the counts and the stored
schedule become those that one node without a fault leaves.

**Validates: Requirements 31.1, 31.2, 31.5, 31.14, 31.19**

### Property 49: The owner of a home changes no outcome

*For any* overlap policy, the runs and their histories, the counts and the recent actions are
the same whether the node that drives a schedule or another one owns the workflows' homes.
*For any* call between them that is lost, repeated, not understood or left without its
answer, the runs, the counts and the recent actions stay the same too.

**Validates: Requirements 31.5, 31.27, 31.28**

### Property 50: Each local time has one turn under changing data

*For any* two versions of a zone's data and *for any* order in which nodes of both take
turns with a schedule, no instant has two actions, and every action belongs to a local time
that has had no turn or to an interval. A local time that was over when the schedule was
made, or that came in a pause or an exclusion by the data in use then, has had its turn
without an action. Each other local time whose instants under both versions lie in the past
has had its turn, by its own action or by the one of its instant, and so has every time of an
interval outside of pauses and exclusions. No action comes at an instant that the data in use
excludes. A reading says what its zone's data says about each instant and each local time of
the two days that it covers.

*For any* zone file that Go accepts, except the three kinds that *A spec's own zone data*
names, each instant from the first change on has the offset that the file gives it, and a
search in the zone always moves forward. More changes in it that leave the offset as it was
don't alter what the search finds.

**Validates: Requirements 27.12, 31.30, 31.31, 31.34**

### Property 51: Describe returns the action as it was sent

*For any* action that a create or an update accepts, with fields left out, sent empty or
sent with values that no start would accept, describe returns the message that was sent,
except for what criterion 35 of requirement 31 fills in.

**Validates: Requirement 31.35**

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
| Invalid schedule calendar or cron string, interval syntax or zone conflict | same | `INVALID_ARGUMENT` `"Invalid schedule spec: <parse error>"` |
| Schedule calendar range, step or comment out of bounds | same | `INVALID_ARGUMENT` `"Invalid schedule spec: invalid calendar spec: <faults>"` |
| Schedule interval under a second, or its phase negative or not under it | same | `INVALID_ARGUMENT` `"Invalid schedule spec: interval is too small"` / `"… phase is negative"` / `"… phase cannot be greater than Interval"` |
| Matching-times query for a schedule whose zone the node doesn't know | `ScheduleError::InvalidArgument` | `INVALID_ARGUMENT` `"invalid schedule: unknown time zone <name>"` |
| Matching-times query reaches the exclusion bound | `ScheduleError::InvalidArgument` | `INVALID_ARGUMENT` `"the schedule calendar specification has too many exclusions. Please modify the specification."` |
| Malformed schedule query | visibility parser | `INVALID_ARGUMENT` `"invalid query: malformed SQL query: <diagnostic>"` |
| Schedule query with invalid literal, operator or clause | visibility converter | `INVALID_ARGUMENT` `"invalid query: <converter message>"` |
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
  version 8 for executions without a limit in their start.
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

The update events of A10 change the stored history. This release reads every history
that release 0.9.1 wrote. Release 0.9.1 reads the earlier form in the place of each of
them (Req 20.9). While a store in use is upgraded, a node of 0.9.1
needs the history of a moved run when it is home to the run's task queue.
`.kiro/specs/online-upgrades/design.md` says how history is stored for that. Only a
backup from before the upgrade leads back to 0.9.1.
