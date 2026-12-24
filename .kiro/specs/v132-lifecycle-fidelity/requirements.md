# Requirements Document: v132 Lifecycle Fidelity (D6)

## Introduction

This is delta spec D6 of the Temporal `1.32.0` campaign
(`.kiro/specs/temporal-v1.32-compatibility/`, Requirement 9.1). It owns the workflow
lifecycle and response-fidelity differences between Temporal server `1.31.0` and
`1.32.0` that are visible through the public `WorkflowService` API and measured by the
`v1.32.0` functional corpus: execution lineage on start paths, continue-as-new backoff,
update-with-start admission and retry, response links, nil memo and search-attribute
omission, the workflow-pause gate and its validation order, schedule
list/describe/backfill semantics, reset linkage, and service-error truncation. It
also states the update-with-start legs as `1.32.0` has them, which `1.31.0` shares,
the update request a worker receives, and what an update's history events record
(Requirements 3.8–3.10, 19 and 20).

The compatibility authority is Temporal server at tag `v1.32.0` in the reference fork
(`AGENTS.md` §8). Every behavioural claim below cites `path:line @ v1.32.0`. Corpus
assertions cite `tests/<file>.go:line @ v1.32.0`. Tokeira anchors cite the campaign
branch `compat/temporal-1.32` at `d019b605`.

Baseline evidence: `../temporal-v1.32-compatibility/reference/FINDINGS-v1.32.0.md`
(per-suite counts and owners) and the focused replays recorded in this spec's
`design.md` § Replay signatures. D6 owns these suites: `TestWorkflowTestSuite` (Tier
1.1), `TestContinueAsNewTestSuite` (3.15), `TestUpdateWithStartSuite` and
`TestUpdateWorkflowSdkSuite` (2.12), `TestScheduleV1` (5.30) and the CHASM-mode
schedule suites, `TestResetWorkflowTestSuite` and `TestWorkflowResetTestSuite` (3.17),
`TestLinksTestSuite` (5.31, shared with D5), `TestNilSearchAttributeSuite`, the gate
and validation leaves of `TestPauseWorkflowExecutionSuite` (Requirement 11 states the
rest), `TestHttpApiTestSuite` (9.43), and the three
already-clean suites `TestWorkflowTypeEncodingSuite`, `TestPrematureEosTestSuite`,
`TestRelayTaskTestSuite`.

This spec is a fidelity delta on top of implemented features. It adds no crate, no
dependency, and no kernel transition kind. Where a change needs a new kernel command
(the continue-as-new backoff envelope) or a new kernel-visible flag (the update
request's `callbacks_without_request_id`; manual schedule actions live in the runtime,
not the kernel), the design says so explicitly.

### Sibling work this spec depends on or defers to

- `.kiro/specs/kernel-pause-workflow/` (complete at `1.31.0`) implements
  pause/unpause; D6 adds the stock gate and the validation order, and Requirement 11
  states what stays outside this campaign.
- `.kiro/specs/kernel-updates/`, `runtime-update-lifecycle/`,
  `api-conformance-update-lifecycle/` implement updates, and
  `api-conformance-multi-operation/` implements update-with-start; D6 adds the
  total-updates limit, the update-with-start retry and the order of its refusals, the
  request the worker receives and the update's history events record, and response
  links.
- `.kiro/specs/edge-schedule-transport/` and `api-conformance-schedule-fields/`
  implement schedules; D6 adds the `1.32.0` semantics listed in Requirements 12–15.
- `.kiro/specs/workflow-reset/`, `kernel-reset/`, `runtime-reset-replay-support/`
  implement reset; D6 adds `reset_run_id` and chain reapply.
- `.kiro/specs/edge-eager-dispatch/` implements eager dispatch; D6 records the stock
  posture and adds the server's guards.
- `.kiro/specs/api-conformance-start-fields/` implements start-field policy; D6 adds
  `first_execution_run_id` on the response paths.
- D5 (`v132-nexus`) owns the `__temporal_system` Nexus endpoint, signal-with-start
  from a workflow, and update completion callbacks. D4 (`v132-worker-deployments`)
  owns versioning-override semantics; D6 consumes one deprecated-field rule from it.
  D3 (`v132-visibility-query-converter`) owns the visibility converter; D6 owns the
  schedule list filter, which is a separate parser.

## Glossary

- **Chain_Head**: the run id recorded as `first_execution_run_id` on event 1 of a run;
  the first run of a retry, cron, or continue-as-new chain. A reset run inherits the
  base run's Chain_Head because its event 1 is replayed from the base
  (`service/history/ndc/workflow_resetter.go:501 @ v1.32.0`).
- **Start_Path**: `StartWorkflowExecution`, `SignalWithStartWorkflowExecution`, and
  the start leg of `ExecuteMultiOperation`.
- **AlreadyStarted_Failure**: the `WorkflowExecutionAlreadyStartedFailure` error
  detail carried by an `ALREADY_EXISTS` status on a Start_Path.
- **Started_Event_Ref_Link**: a `Link.WorkflowEvent` naming the run with
  `EventRef{event_id = 1, event_type = WORKFLOW_EXECUTION_STARTED}`
  (`service/history/api/link_util.go:12-31 @ v1.32.0`).
- **Request_Id_Ref_Link**: a `Link.WorkflowEvent` naming the run with
  `RequestIdRef{request_id, event_type}` (`link_util.go:34-50 @ v1.32.0`).
- **Total_Updates_Limit**: `history.maxTotalUpdates` (default 2000,
  `common/dynamicconfig/constants.go:2561-2565 @ v1.32.0`), enforced at update
  admission (`service/history/workflow/update/registry.go:438-452`).
- **Closing_Abort**: the update outcome when the workflow closes before the update is
  accepted (`multioperation/api.go:126-163 @ v1.32.0`).
- **Backlinks_Override**: `history.enableCHASMSignalBacklinks` (default `false`,
  `constants.go:3224-3231 @ v1.32.0`); gates only whether signal request ids are
  recorded in `WorkflowExtendedInfo.request_id_infos`
  (`mutable_state_impl.go:708-710, 6174-6185`).
- **Pause_Gate**: `frontend.WorkflowPauseEnabled` (default `false`,
  `constants.go:3634-3638 @ v1.32.0`), checked by `PauseWorkflowExecution` only
  (`service/frontend/workflow_handler.go:7554-7556`).
- **Manual_Action**: a schedule action produced by a backfill or an immediate trigger,
  as opposed to a spec-driven action (`service/worker/scheduler/workflow.go:750-753,
  727 @ v1.32.0`).
- **Catchup_Window**: the resolved value Temporal describes: default 365 days when
  unset or non-positive, at least 10 seconds otherwise
  (`chasm/lib/scheduler/spec_processor.go:243-249`, `config.go:87-95 @ v1.32.0`;
  V1 `workflow.go:1333-1342`).
- **Override_Bridge**: the conformance dynamic-config bridge
  (`crates/tokeira-conformance`, `.kiro/specs/conformance-config-override/`); a key is
  `Wired` when the bridge delivers it to a typed consult site.
- **Registry_Skip**: a fork skip-registry entry by exact test name with a cited reason.
- **Tier**: a row of `docs/readiness/functional-test-order.md`.

## Target State

- Every Start_Path response and AlreadyStarted_Failure carries the Chain_Head, and
  `SignalWithStartWorkflowExecutionResponse.signal_link` and
  `SignalWorkflowExecutionResponse.link` carry a Request_Id_Ref_Link.
- Continue-as-new honours the command's `backoff_start_interval` and records
  the resolved run and workflow task timeouts on both sides of the transition.
- Update admission enforces the Total_Updates_Limit; update-with-start re-executes
  once on a Closing_Abort; the running-workflow start leg carries a
  Started_Event_Ref_Link; `UpdateWorkflowExecutionResponse.link` is populated.
- Update-with-start returns an update's outcome only where the run recorded the
  update's completion, refuses in `1.32.0`'s order wherever the call goes to the
  start, and answers a closed run started by the start's request id with
  `UNAVAILABLE`. The update request a worker receives is the request the caller
  sent, and the update's history events record that request and the worker's own
  response meta.
- All-nil memo and search-attribute maps are omitted from the start, continue-as-new
  and child-start history events. `DescribeWorkflowExecution` always carries both
  messages, possibly empty, with nil entries dropped.
- `PauseWorkflowExecution` is refused exactly as `1.32.0` stock refuses it, and pause
  and unpause check their fields in `1.32.0`'s order. Pause behaviour beyond that is
  outside this campaign (Requirement 11).
- Schedules: Manual_Actions bypass pause, remaining-actions, and catchup; paused
  schedules keep reconciling; list entries are capped; `ScheduleId` supports the
  full operator set; the resolved Catchup_Window is described; pause-on-failure keys
  on failure and timeout only; `state_size_bytes` is positive; the three schedule
  search attributes are queryable; interval and phase durations are validated.
- Reset surfaces `reset_run_id`, reapplies along the surviving chain, tolerates a
  deleted current run, and batch reset carries post-reset options.
- Service error messages truncate at 4000 bytes.
- The Ledger rows for the D6 tiers are clean or classified.

Out of scope: the `__temporal_system` endpoint and every leaf that drives it (D5);
update completion callback registration and delivery (D5); versioning-override
semantics beyond the deprecated-field rule (D4); the visibility query converter (D3);
in-process metric assertions (Registry_Skip); workflow pause beyond the stock refusal
and the validation order (Requirement 11).

Sanctioned exceptions, each returning exactly what `1.32.0` returns:

- `PauseWorkflowExecution` with the Pause_Gate off:
  `UNIMPLEMENTED` `"workflow pause is not enabled for namespace: <ns>"`
  (`workflow_handler.go:7554-7556 @ v1.32.0`).
- Update `completion_callbacks` with `history.enableUpdateCallbacks` off: accepted and
  silently not registered (`mutable_state_impl.go:3355-3367 @ v1.32.0`); a request
  with callbacks and no `request_id` fails `INVALID_ARGUMENT`
  `"invalid *update.Request: request_id is required when completion_callbacks are set"`
  as the last of the update's checks
  (`service/history/workflow/update/validation.go:47-69`,
  `update.go:320-334, 384-395 @ v1.32.0`).
- `TestWorkflowResetTestSuite/TestRepeatedResets_FailedWorkflowDoesNotDoubleCountFailedMetric`
  reads an in-process metric capture (`tests/workflow_reset_test.go:181-199 @ v1.32.0`);
  it is a Registry_Skip.

## Evidence From Current Code

- **Lineage stored, not surfaced.** `crates/tokeira-kernel/src/state.rs:139` holds
  `first_execution_run_id`; it is inherited on continue-as-new
  (`crates/tokeira-runtime/src/lane.rs:1133-1137`), retry and cron
  (`runtime/workflow_task.rs:2095, 2264`), and forked by reset
  (`kernel.rs:1435-1445`). `StartWorkflowResult` and `SignalWithStartResult`
  (`runtime/mod.rs:360-383, 447-460`) carry only `run_id`; the edge emits empty
  strings (`crates/tokeira-edge/src/grpc/translate.rs:3257-3264, 4762-4769`,
  `grpc/errors.rs:282-289`).
- **Continue-as-new timeouts.** `prepare_continue_as_new` in
  `crates/tokeira-runtime/src/runtime/workflow_task.rs` resolves both timeouts
  before the kernel records the command. `build_continue_as_new_start` in
  `crates/tokeira-runtime/src/successor.rs` uses the recorded values.
- **Continue-as-new backoff.** A command that carries `backoff_start_interval` reaches
  the kernel as `WorkflowCommand::ContinueAsNewWithBackoff`, a separate command that
  wraps `ContinueAsNew` so the existing command's encoding is unchanged
  (`crates/tokeira-kernel/src/command.rs:2469-2479`, `grpc/translate.rs:5843-5849`).
  The kernel records the delay in the close event as sent (`kernel.rs:5690-5693,
  6194-6199`). The runtime holds the successor's first workflow task to the minimum
  interval between runs (`crates/tokeira-runtime/src/successor.rs:370-384`) through
  the pure `continue_as_new_successor_backoff` (`kernel.rs:232-272`).
- **Updates.** `history.maxTotalUpdates` is read only for the suggest-continue-as-new
  threshold (`runtime/workflow_task.rs:104-117`); `execute_multi_operation`
  (`crates/tokeira-edge/src/workflow_service.rs:6555-6670`) maps a Closing_Abort to
  the typed abort without re-execution; the update DTO has no `request_id` or
  `completion_callbacks` (`translate/mod.rs:972-982`); update and query responses
  emit `link: None` (`grpc/translate.rs:6432, 6569`).
- **Signals.** Signal and signal-with-start responses emit no link
  (`grpc/translate.rs:3269-3270, 4762-4767`); `request_id_infos` covers start and
  attach only (`:5608-5624`); internally authored requests set `links: Vec::new()`
  (`workflow_service.rs:3470, 3501`).
- **Nil payloads.** Domain filtering exists (`crates/tokeira-proto/src/conversions/common.rs:113-160`,
  predicate `:169-178`); the history serializer always wraps memo and search
  attributes in `Some` (`translate/history_serializer.rs:617-618`); describe likewise
  (`grpc/translate.rs:5551-5552`).
- **Pause.** Edge pause/unpause have no gate and no length validation
  (`workflow_service.rs:7759-7830`); storage regenerates the `TemporalPauseInfo`
  keyword list for visibility rows (`crates/tokeira-storage/src/api.rs:2009-2038`)
  but `DescribeWorkflowExecution` builds `search_attributes` from the run state only
  (`grpc/translate.rs:3933`); the bridge rejects `frontend.WorkflowPauseEnabled`
  (`crates/tokeira-conformance/src/lib.rs:489`).
- **Schedules.** `reconcile_running_workflows` iterates `all_active_schedules()`,
  which excludes paused schedules (`crates/tokeira-runtime/src/schedule.rs:422-428,
  1229`); runtime replay re-applies remaining-actions and catchup gates to manual
  starts (`:1107-1114`) and decrements `remaining_actions` for every start
  (`:1447-1449`); pause-on-failure fires on any completion (`:1252-1255`); the list
  memo copies `recent_actions` uncapped (`translate/schedule.rs:188-193`); the
  catchup window is echoed raw (`:455-472`); `state_size_bytes` is `0`
  (`:181, 499`); the schedule filter supports `=`, `IN`, `AND`, `OR` only
  (`crates/tokeira-projection/src/filter.rs:60-71, 183-226`); durations are not
  validated (`translate/schedule.rs:808-812`); memo updates are rejected before size
  validation (`workflow_service.rs:2103-2110`); no request-id length check.
- **Reset.** Missing current run tolerated (`runtime/lifecycle.rs:1407-1466`); reapply
  reads only the base run's post-fork history (`lane.rs:642-681`); the kernel sets
  `reset_run_id` (`kernel.rs:1474-1477`) but the edge never emits it
  (`grpc/translate.rs:5600-5630`); post-reset options are applied on direct reset
  (`grpc/translate.rs:4607-4640`, `lane.rs:806-815`) but the batch reset translation
  has no post-reset operations (`translate/batch.rs`, no match); describe emits the
  modern `pinned` override only.
- **Error truncation.** No equivalent in `crates/tokeira-edge/src/grpc/`.
- **Eager activities.** Always eager, capped at 3 per response
  (`workflow_service.rs:9503-9531, 1420-1428`), no paused-workflow or versioning
  guard.
- **Behaviour (authoritative) for each item:** cited inline in the requirements below.

## Contract Policy

### Response fields owned by D6

| Field | `1.32.0` behaviour | Policy |
|---|---|---|
| `StartWorkflowExecutionResponse.first_execution_run_id` (6) | Chain_Head of the resolved run on every outcome: new start (`startworkflow/api.go:226-232`, or `:543-549` when it terminates the current run), dedup (`:353, 579, 600`), use-existing (`:755`), and `generateResponse`, which new and eager starts return through (`:817`, eager `:846`) | populate |
| `SignalWithStartWorkflowExecutionResponse.first_execution_run_id` (4) | `signalwithstartworkflow/api.go:96-99` from the resolved run | populate |
| `WorkflowExecutionAlreadyStartedFailure.first_execution_run_id` (3), `.start_request_id` (1) | `workflow_id_dedup.go:236-256` | populate both |
| `StartWorkflowExecutionRequest` and `SignalWithStartWorkflowExecutionRequest` execution and run timeouts (6, 7) | A zero duration is present and unlimited. Only a positive execution limit can supply or shorten a run timeout (`service/history/api/create_workflow_util.go:333-344,363-374 @ v1.32.0`). | Preserve presence in started fields 7 and 8. Only positive limits create deadlines. |
| `DescribeWorkflowExecutionResponse.execution_config` (1), execution and run timeouts (2, 3) | Each duration has the value and presence of the selected run's started event (`service/history/api/describeworkflow/api.go:105-115` and `service/history/workflow/mutable_state_impl.go:3002-3003 @ v1.32.0`). | Return omitted, zero and positive durations independently. Only positive limits create deadlines. |
| `StartChildWorkflowExecutionCommandAttributes` execution and run timeouts (6, 7) | Preserve execution presence and always supply the bounded run duration (`service/history/api/command_attr_validator.go:551-553 @ v1.32.0`). | Copy both to child initiation fields 6 and 7 and the child start. |
| `ContinueAsNewWorkflowExecutionCommandAttributes.workflow_run_timeout` (4), `.workflow_task_timeout` (5) | Absent or zero inherits from the current run. Invalid durations fail the task with `BAD_CONTINUE_AS_NEW_ATTRIBUTES` (`service/history/api/command_attr_validator.go:397,423-445 @ v1.32.0`). | Record the bounded durations on the close (5, 6) and successor start (8, 9). |
| `StartWorkflowExecutionResponse.link` (4) on the multi-operation running-workflow leg | Started_Event_Ref_Link, `started = false`, `status = RUNNING` (`multioperation/api.go:334-339`) | populate |
| `SignalWorkflowExecutionResponse.link` (1) | Request_Id_Ref_Link(`request_id`, `WORKFLOW_EXECUTION_SIGNALED`), unconditional (`signalworkflow/api.go:115-122`) | populate |
| `SignalWithStartWorkflowExecutionResponse.signal_link` | same rule (`workflow_handler.go:2386`) | populate |
| `UpdateWorkflowExecutionResponse.link` (4) | rejected → `Link.Workflow{reason "Update rejected"}`; accepted or completed → Request_Id_Ref_Link(`request_id`, `WORKFLOW_EXECUTION_UPDATE_ACCEPTED`) (`updateworkflow/api.go:277-303`) | populate |
| The update request a workflow task carries to the worker (`protocol.v1.Message.body`, an `update.v1.Request`) | the request as admitted, sent whole: `meta.update_id`, `meta.identity`, `input.name`, `input.header`, `input.args`, `request_id`, `completion_callbacks` and `links` as the caller sent them (`update/update.go:320-352, 563-591`) | populate, whole (Requirement 19) |
| `WorkflowExecutionUpdateAcceptedEventAttributes.accepted_request` (4), and the event's own `links` | the request as admitted, or absent where a `WorkflowExecutionUpdateAdmitted` event of the run carries it; the event's links are those of the request's Nexus callbacks (`update/update.go:625-647`; `historybuilder/event_factory.go:432-448`; `mutable_state_impl.go:5652-5673`) | populate (Requirement 20) |
| `WorkflowExecutionUpdateAdmittedEventAttributes.request` (1), `.origin` (2) | the reapplied update's request as admitted, and why the event was written (`historybuilder/event_factory.go:465-474`; `ndc/workflow_resetter.go:970-1013`) | populate (Requirement 20) |
| `WorkflowExecutionUpdateCompletedEventAttributes.meta` (1) | the meta of the worker's response (`update/update.go:775-785`; `historybuilder/event_factory.go:450-463`) | populate (Requirement 20) |
| `QueryWorkflowResponse.link` (3) | not populated at `1.32.0` (`queryworkflow/api.go:95-110, 223-226, 371-374, 418-419`) | keep `None` |
| `WorkflowExtendedInfo.request_id_infos[signal request id]` | present only with the Backlinks_Override on | populate iff the override is on |
| `WorkflowExtendedInfo.reset_run_id` | set on the base run by a reset | populate |
| `WorkflowExecutionInfo.versioning_info.versioning_override` deprecated `behavior`, `pinned_version` | populated alongside `pinned` (`common/worker_versioning/worker_versioning.go:1141`) | populate (rule owned by D4) |
| `WorkflowExecutionStartedEventAttributes.memo` / `.search_attributes`, and the same fields on the continue-as-new and child-start events | absent when every value is nil (`historybuilder/event_factory.go:73-74, 498-499, 872-873`; `common/payload/payload.go:97-131`) | omit |
| `DescribeWorkflowExecutionResponse.workflow_execution_info.memo` / `.search_attributes` | always present, possibly empty (`describeworkflow/api.go:254-259`) | keep present; drop nil entries |
| `ScheduleListEntry.info.recent_actions`, `.future_action_times` | last 5 / first 5 (`scheduler/workflow.go:207-209, 1218`) | cap |
| `DescribeScheduleResponse.schedule.policies.catchup_window` | resolved Catchup_Window (`scheduler.go:718-720`) | resolve |
| `DescribeScheduleResponse.info.state_size_bytes` | positive approximate size (`scheduler.go:745`) | populate |
| `DescribeWorkflowExecutionResponse.workflow_execution_info.search_attributes["TemporalPauseInfo"]` | `Workflow:<id>` and `Reason:<reason>` while the workflow is paused, `property:activityType=<type>` per paused activity (`mutable_state_impl.go:6955-6979`; built the same way at `:6431-6455 @ v1.31.0`) | no D6 change (Requirement 11): the workflow entries need a paused workflow, which production never has, and the paused path is fixed outside this campaign |

### Dynamic-config keys owned or consulted by D6

| Key | `1.32.0` stock | Ledger disposition at `d019b605` | D6 policy |
|---|---|---|---|
| `frontend.WorkflowPauseEnabled` | `false` | pinned-behavioral-constant, override none | change to conformance-only override, `Wired`; edge gate default `false` |
| `history.maxTotalUpdates` | `2000` | conformance-only override, `Wired` | enforce at admission |
| `history.enableCHASMSignalBacklinks` | `false` | pinned-behavioral-constant | change to conformance-only override, `Wired`; gates signal `request_id_infos` |
| `history.enableUpdateCallbacks` | `false` | pinned false | unchanged; request-id precondition only |
| `history.enableSignalWithStartFromWorkflow` | `false` | pinned false | change to conformance-only override, `Wired` (owned by `v132-nexus`) |
| `history.enableUpdateWithStartRetryOnClosedWorkflowAbort`, `…RetryableErrorOnClosedWorkflowAbort` | `true` | pinned | behave as `true` |
| `system.enableActivityEagerExecution` | `true` | pinned true | behave as `true` |
| `system.maxServiceErrorMessageLength` | `4000` | pinned | implement at the edge |
| `frontend.enforceScheduleDurationValidation` | `true` | pinned true | implement |
| `limit.blobSize.error`, `limit.blobSize.warn` | `2 MiB` / `512 KiB` | verify `Wired` | consulted by schedule payload validation |
| `history.workflowIdReuseMinimalInterval` | `1s` | kernel-excluded | unchanged (`kernel.rs:138`) |

## Requirements

### Requirement 1: First execution run id on start paths

**User Story:** As an SDK user, I want every start-path response and already-started
error to name the head of the execution chain, so that clients can address a
workflow's lineage the way `1.32.0` lets them.

#### Acceptance Criteria

1. WHEN a Start_Path creates a new run, THE response SHALL carry
   `first_execution_run_id` equal to the new run id
   (`startworkflow/api.go:226-232, 543-549 @ v1.32.0`; `tests/workflow_test.go:1950`).
2. WHEN `StartWorkflowExecution` resolves to an existing run by request-id dedup or
   by `USE_EXISTING`, THE response SHALL carry that run's Chain_Head
   (`:353, 579, 600, 755`; `tests/workflow_test.go:1974, 2020`).
3. WHEN a Start_Path fails with `ALREADY_EXISTS`, THE AlreadyStarted_Failure SHALL
   carry `run_id` of the current run, `first_execution_run_id` of its Chain_Head, and
   `start_request_id` of its start request (`workflow_id_dedup.go:236-256`;
   `tests/workflow_test.go:1998, 2091-2092, 2162-2173`).
4. WHEN the resolved run is a retry, cron, or continue-as-new successor, THE
   Chain_Head SHALL be the first run of that chain (`mutable_state_impl.go:1993-2011,
   6256-6272`; `retry.go:158, 315`; `tests/continue_as_new_test.go:1279-1290`).
5. WHEN the resolved run is a reset run, THE Chain_Head SHALL be the base run's
   Chain_Head, including a base run from an older chain (`workflow_resetter.go:501`;
   `tests/continue_as_new_test.go:1350, 1402-1403, 1496`).
6. WHEN `SignalWithStartWorkflowExecution` signals an existing run or rejects a
   duplicate on a completed run, THE response or failure SHALL carry the Chain_Head
   (`signalwithstartworkflow/api.go:96-99`; `tests/workflow_test.go:2197, 2232, 2279`).
7. THE kernel SHALL NOT change: the value is read from the existing
   `first_execution_run_id` state field.
8. WHEN the start leg of `ExecuteMultiOperation` does not start a run, THE start leg
   SHALL carry an empty `first_execution_run_id`. `1.32.0` builds that leg without one
   both when the update is applied to the running run and when the update had already
   completed (`service/history/api/multioperation/api.go:193-205, 333-339 @ v1.32.0`);
   on this leg only a new run names a chain head
   (`startworkflow/api.go:226-232, 543-549`).

### Requirement 2: Continue-as-new backoff pass-through

**User Story:** As a workflow author, I want a continue-as-new `backoff_start_interval`
to delay the successor's first workflow task exactly as requested, so that delayed
restarts behave like `1.32.0`.

#### Acceptance Criteria

1. WHEN a `ContinueAsNewWorkflowExecution` command carries `backoff_start_interval`,
   THE `WorkflowExecutionContinuedAsNew` event SHALL carry the same value
   (`historybuilder/event_factory.go:491 @ v1.32.0`; `tests/continue_as_new_test.go:559`).
2. WHEN the successor run starts, THE successor's `first_workflow_task_backoff` SHALL
   equal the command backoff, raised to `min_interval − lifetime` only when
   `lifetime + backoff < history.workflowIdReuseMinimalInterval`. The lifetime is the
   time since the closing run's execution time (its start plus its first workflow
   task's delay), or since its start while the execution time is still ahead, and is
   never negative (`mutable_state_impl.go:2786, 2868-2894`;
   `tests/continue_as_new_test.go:580`).
3. WHEN the successor's first workflow task is scheduled, THE scheduled time SHALL be
   at least the backoff after the run start (`:592-594`).
4. THE kernel SHALL receive the backoff as `WorkflowCommand::ContinueAsNewWithBackoff`,
   a separate command that wraps `ContinueAsNew` and leaves its encoding unchanged;
   the edge SHALL send it only when the command carries a backoff. The
   minimum-interval arithmetic SHALL stay in pure kernel functions that the runtime
   calls when it builds the successor.

### Requirement 3: Update-with-start admission and retry

**User Story:** As an SDK user, I want update-with-start to enforce the update budget,
retry once when the target closes underneath it, describe a running target with a
link, return only an update the run completed, and refuse in `1.32.0`'s order, so that
the multi-operation contract matches `1.32.0`.

#### Acceptance Criteria

1. WHEN an update with a new update id is admitted, THE admission SHALL fail
   `FAILED_PRECONDITION` exactly when the Total_Updates_Limit is non-zero and the
   count of distinct admitted-plus-completed update ids for the run is at least
   that limit; zero disables the limit (`service/history/workflow/update/registry.go:438-444
   @ v1.32.0`). The error message SHALL equal the full formatted string from
   `registry.go:446-449`, with the limit interpolated; tests SHALL compare the whole
   text rather than a substring.
2. WHEN that failure occurs inside `ExecuteMultiOperation`, THE response SHALL be the
   multi-operation error whose first entry is `"Operation was aborted."` and whose
   second entry carries the limit message (`tests/update_workflow_test.go:5809-5812`).
3. WHEN an update-with-start with `USE_EXISTING` is aborted by a Closing_Abort and no
   workflow was started by the request, THE service SHALL re-execute the whole
   multi-operation exactly once. The re-execution goes to the start (criterion 9):
   where the closed run's start request id is not the start's and the ID policies
   allow a new run, a fresh run starts and the update proceeds there; where it is
   the start's, the call answers as criterion 10 states
   (`multioperation/api.go:126-147`; `tests/update_workflow_test.go:5645-5692`).
4. IF the re-execution is aborted again, THEN THE service SHALL return `ABORTED`
   (`multioperation/api.go:151-163`).
5. WHEN an update-with-start applies its update to a running workflow without
   starting one, because the start request id is the run's own, the update id is
   already on the run, or the conflict policy is `USE_EXISTING`, THE start leg SHALL
   report `started = false`, `status = RUNNING`, a Started_Event_Ref_Link for the
   running run, and an empty `first_execution_run_id`
   (`multioperation/api.go:207-223, 333-339, 420-422`;
   `tests/update_workflow_test.go:5169-5175, 5226`).
6. WHEN a retried request with the same request id and update id arrives, THE retried
   request SHALL NOT count against the Total_Updates_Limit.
7. WHEN an update-with-start finds its update already completed on the workflow's
   current run, THE service SHALL change nothing and SHALL return a start leg with the
   run's id, `started = false`, the run's current status, no link, and an empty
   `first_execution_run_id`, and an update leg with the stored outcome at stage
   `COMPLETED` and no link (`multioperation/api.go:189-205`;
   `service/history/api/updateworkflow/api.go:344-362 @ v1.32.0`).
8. WHEN an update-with-start finds the workflow's latest run closed and that run
   recorded no completion of the update, THE call SHALL go to the start as it does
   for an update the run never saw, including when the run admitted or accepted the
   update and closed before completing it. `1.32.0` returns a stored outcome only
   from the update's completion, and applies an update to an existing run only while
   that run is running (`multioperation/api.go:183-233`;
   `service/history/workflow/mutable_state_impl.go:1535-1560 @ v1.32.0`). For
   example, when the run accepted the update and then completed, a start with
   `ALLOW_DUPLICATE` and a new request id starts a run that takes the update, a start
   with `REJECT_DUPLICATE` fails its start leg `ALREADY_EXISTS`, and the closed run
   is not changed.
9. WHEN an update-with-start goes to the start, THE service SHALL answer the first
   refusal in this order, and a refused call SHALL change nothing. A call goes to the
   start when no workflow exists, when the latest run is closed and the update is not
   returned (criteria 7 and 8), and when the workflow is running but its start request
   id is not the start's, the update is not on it, and the conflict policy is not
   `USE_EXISTING` (criterion 5).
   1. The history service's checks of the start: its input and memo sizes, its
      versioning override and, last, its pinned version's presence in the task
      queue. A fault fails the start leg and aborts the update leg.
   2. The in-flight update payload limit, against the update's request alone, since
      the run the start would make holds no other update. A request at or over the
      limit fails the update leg `RESOURCE_EXHAUSTED` with
      `"limit on total payload size of in-flight updates has been reached (<limit> bytes)"`
      and aborts the start leg.
   3. Completion callbacks without a request id (Requirement 7.4), on the update leg.
   4. The ID policies' answer, or the deduplication of criterion 10.
   5. Tokeira's own refusals of the start, only where a run is about to start
      (`api-conformance-start-fields` criterion 6.8).

   `1.32.0` checks the start, then builds the new run and applies the update to it,
   all before the start meets an existing run
   (`service/history/api/startworkflow/api.go:119-160, 182-221, 254-271, 324-382`;
   `multioperation/api.go:235-283, 344-353`;
   `service/history/workflow/update/registry.go:226-236, 415-436`;
   `service/history/workflow/update/update.go:320-334 @ v1.32.0`).
10. WHEN an update-with-start goes to the start and the workflow's latest run
    records the start's request id (Requirement 21.1), THE start leg SHALL fail
    `UNAVAILABLE` with `"Workflow was not started: StartDeduped"`, THE update leg
    SHALL be aborted, THE top-level status SHALL be `UNAVAILABLE` with
    `"Update-with-Start could not be executed."`, and THE call SHALL change nothing.
    The start is deduplicated against that run and starts nothing, so no run takes
    the update; Tokeira's own refusals do not apply
    (`multioperation/api.go:27, 354-367`; `startworkflow/api.go:338-359, 887-900`;
    `service/frontend/workflow_handler.go:788-796 @ v1.32.0`). An update-with-start
    goes to the start for a closed run, and for a running one unless the start's
    request id started that run or the conflict policy is `USE_EXISTING`: a request
    id the running workflow records against another event does not send the update to
    it (`canDedup`, `multioperation/api.go:207-223 @ v1.32.0`). For example, with
    request id `r1` attached to a running workflow by an earlier start, an
    update-with-start that reuses `r1` under `FAIL` fails as above, and under
    `USE_EXISTING` applies its update to the running workflow. `1.32.0`'s frontend
    retries a call that fails `UNAVAILABLE` once, after a
    backoff of up to 200 ms, and the retry meets the same closed run and gets the same
    answer, so Tokeira's single attempt answers as `1.32.0` does
    (`service/frontend/fx.go:386-391`; `common/util.go:51-53, 218-222, 356-374`;
    `common/backoff/retrypolicy.go:141-185 @ v1.32.0`).

### Requirement 4: Update response link

**User Story:** As an SDK user, I want `UpdateWorkflowExecution` to return the link
`1.32.0` returns, so that callers can reference the update outcome.

#### Acceptance Criteria

1. WHEN an update is rejected, THE response `link` SHALL be
   `Link.Workflow{namespace, workflow_id, run_id, reason = "Update rejected"}`
   (`updateworkflow/api.go:277-291 @ v1.32.0`). A worker MAY reject without giving a
   failure (`service/history/workflow/update/validation.go:92-96 @ v1.32.0`). THE
   update SHALL then complete with an outcome whose failure is empty, with no text
   that the worker did not send, and the link SHALL be criterion 2's, since `1.32.0`
   asks for the failure itself (`service/history/workflow/update/update.go:745-790`;
   `updateworkflow/api.go:283 @ v1.32.0`).
2. WHEN an update reaches `ACCEPTED` or `COMPLETED`, THE response `link` SHALL be a
   Request_Id_Ref_Link with the update's request id and
   `WORKFLOW_EXECUTION_UPDATE_ACCEPTED` (`:292-303`;
   `tests/nexus_workflow_update_test.go:112-124`).
3. THE `QueryWorkflowResponse.link` SHALL stay unset.

### Requirement 5: Signal links and request-id infos

**User Story:** As an SDK user, I want signal and signal-with-start responses to carry
links, attached links to land on the events they describe, and signal request ids to
be describable when backlinks are enabled, so that `1.32.0` link semantics hold.

#### Acceptance Criteria

1. WHEN `SignalWorkflowExecution` succeeds, THE response `link` SHALL be a
   Request_Id_Ref_Link with the request id and `WORKFLOW_EXECUTION_SIGNALED`,
   regardless of the Backlinks_Override (`signalworkflow/api.go:115-122 @ v1.32.0`;
   `tests/links_test.go:141-207`).
2. WHEN a signal request is deduplicated by request id, THE response SHALL carry the
   same link and THE history SHALL NOT gain a second `WorkflowExecutionSignaled`
   event (`tests/links_test.go:141-207`).
3. WHEN `SignalWithStartWorkflowExecution` succeeds, THE response `signal_link` SHALL
   be the same Request_Id_Ref_Link, for a new and for an existing run
   (`workflow_handler.go:2386`; `tests/links_test.go:627-756`).
4. WHEN a request carries `links`, THE links SHALL be attached to the event the request
   produces: `WorkflowExecutionStarted`, `WorkflowExecutionSignaled`,
   `WorkflowExecutionCancelRequested`, `WorkflowExecutionTerminated`
   (`tests/links_test.go:73-139, 627-756`).
5. WHILE the Backlinks_Override is on, WHEN a signal is recorded, THE
   `WorkflowExtendedInfo.request_id_infos[request_id]` SHALL name
   `WORKFLOW_EXECUTION_SIGNALED` with `buffered = true` and no event id while a
   workflow task is in flight, and the real event id once a flush runs while the
   override is on (`mutable_state_impl.go:708-710, 6174-6185, 8621-8643`;
   `tests/links_test.go:488-534`).
6. WHILE the Backlinks_Override is on, WHEN a run is reset, THE reset run's
   `request_id_infos` SHALL be rebuilt from the reapplied signals
   (`tests/links_test.go:286-365`).
7. WHILE the Backlinks_Override is off, THE runtime SHALL record no signal request id
   in `request_id_infos` and SHALL resolve none at a flush, a reset's included: a
   signal admitted while it is off has no entry, even once the override is on, and an
   entry buffered while it was on keeps `buffered = true` and no event id, which
   describe reports as it stands (`mutable_state_impl.go:6174-6190, 8621-8643`;
   `chasm/lib/workflow/workflow.go:290-303`;
   `service/history/api/describeworkflow/api.go:295-307 @ v1.32.0`).

Signal request ids share the run's one `request_id_infos` map with the ids of starts
and updates, and start deduplication passes over them (Requirement 21.1). `1.32.0`
keeps two maps, which describe merges
(`service/history/api/describeworkflow/api.go:173-182, 295-310 @ v1.32.0`). When a
signal and an attached start or an update of the run have the same id, whichever came
first, the one map keeps the entry of the start or the update. A later start with that id
is then answered from the run, as in `1.32.0`. Describe reports that entry, where
`1.32.0` reports the signal's. When a signal has the id of the start that made the run,
the map keeps the signal's entry, which describe reports as `1.32.0` does, and the run's
first event answers for the start. Only a conformance build
can turn the Backlinks_Override on, and it is off by default
(`common/dynamicconfig/constants.go:3224-3231 @ v1.32.0`), so no production run stores
a signal's entry.

### Requirement 6: Nil memo and search-attribute omission

**User Story:** As an SDK user, I want a memo or search-attribute map whose values are
all nil to be absent from history events, and describe to carry both maps every time,
so that clients see what `1.32.0` emits.

#### Acceptance Criteria

1. WHEN every value of a start request's memo is a nil payload, THE
   `WorkflowExecutionStartedEventAttributes.memo` SHALL be absent
   (`payload.go:97-131 @ v1.32.0`; `tests/nil_search_attribute_test.go:296`).
2. WHEN every value of a start request's search attributes is a nil payload, THE
   `WorkflowExecutionStartedEventAttributes.search_attributes` SHALL be absent
   (`:130`).
3. WHEN a memo or search-attribute map mixes nil and non-nil values, THE nil keys
   SHALL be dropped and the message SHALL be present (`:72-75, 247`).
4. THE same rule SHALL apply to the continue-as-new and child-start events
   (`event_factory.go:498-499, 872-873`). No other response takes this omission.
5. THE nil predicate SHALL match `isNilPayload`
   (`common/payload/payload.go:90-95 @ v1.32.0`): a nil payload, a payload with nil
   data, or data equal to `null` or `[]`, regardless of encoding.
6. WHEN `DescribeWorkflowExecution` answers, THE `workflow_execution_info.memo` and
   `.search_attributes` SHALL both be present, possibly empty, with nil entries
   dropped (`describeworkflow/api.go:254-259 @ v1.32.0`). Clients read these maps
   without a presence check (`tests/advanced_visibility_test.go:2715`).

### Requirement 7: Update completion callbacks, stock posture

**User Story:** As an operator running stock configuration, I want update completion
callbacks to behave as `1.32.0` does when the feature is off, so that no undocumented
behaviour appears.

#### Acceptance Criteria

1. WHEN an `UpdateWorkflowExecutionRequest` carries `completion_callbacks` and an empty
   `request_id`, THE request SHALL fail `INVALID_ARGUMENT` with
   `"invalid *update.Request: request_id is required when completion_callbacks are set"`,
   and only as the update's last check. A paused, failing or closing workflow refuses
   first, and so does every update limit for an id the run does not know; a known id
   on a running workflow is refused when the update would be attached to, and a closed
   run answers as it would without callbacks (`updateworkflow/api.go:118-171`,
   `update.go:320-334, 384-395`, `validation.go:47-69 @ v1.32.0`).
2. WHEN it carries both, THE update SHALL proceed and THE callbacks SHALL NOT be
   registered (`mutable_state_impl.go:3355-3367`), and `DescribeNamespace` SHALL keep
   advertising `workflow_update_callbacks = false`.
3. THE leaf `TestUpdateWorkflowSdkSuite/TestUpdateSameRequestIDDeduplicatesCallbacks`
   SHALL be reassigned to D5 with the Nexus update-callback suite; it is a positive
   test of the gated feature.
4. WHEN an `ExecuteMultiOperationRequest`'s update carries them, THE update leg SHALL
   fail with the same status and the start leg SHALL be aborted, unless the update
   already completed on the current run, which is returned unchanged. A leg that
   attaches to the running workflow refuses after that workflow's refusals; every
   other leg refuses in the order of Requirement 3.9, after the start's checks and the
   payload limit and before the start meets an existing run, since `1.32.0` applies the
   update to the new run before it resolves a conflict
   (`multioperation/api.go:189-232, 235-283, 344-353`,
   `startworkflow/api.go:186-221, 254-271 @ v1.32.0`).
5. WHEN a request carrying `completion_callbacks` and a `request_id` names an update the
   run has sent to a worker or accepted, THE attached callbacks SHALL stay outside D6;
   they belong to D5 with the rest of update callbacks. `1.32.0` attaches them in stock
   configuration, because only their registration is gated
   (`mutable_state_impl.go:3355-3372`): callbacks for a sent update wait for its
   acceptance, and each request then gets a `WorkflowExecutionOptionsUpdated` event
   carrying `workflow_update_options` (`update.go:384-499`,
   `updateworkflow/api.go:168-177 @ v1.32.0`). Tokeira writes no such event. The
   update's `WorkflowExecutionUpdateAccepted` event keeps the callbacks of the request
   that was admitted, in its `accepted_request` (Requirement 20.1).

### Requirement 8: Eager activity execution, stock posture

**User Story:** As an operator, I want eager activity dispatch to follow `1.32.0` stock
behaviour, which is now enabled, including its guards.

#### Acceptance Criteria

1. WHEN a `ScheduleActivityTask` command requests eager execution, THE activity task
   SHALL be returned inline unless the workflow is paused or the task queue routing
   is versioned without `use_workflow_build_id`
   (`respondworkflowtaskcompleted/workflow_task_completed_handler.go:542-549 @ v1.32.0`).
2. THE per-response cap of three eager tasks (`workflow_service.rs:1420-1428`) SHALL
   be removed; `1.32.0` has no cap (`:672`).
3. THE returned eager task SHALL carry the activity's retry policy (`:663-669`).

### Requirement 9: Service error message truncation

**User Story:** As an operator, I want oversized error messages truncated the way
`1.32.0` truncates them, so that clients never receive unbounded status text.

#### Acceptance Criteria

1. WHEN a gRPC status message exceeds 4000 bytes, THE edge SHALL return
   `TruncateUTF8(message, 4000 − len(suffix)) + "... <truncated>"`
   with at most 4000 bytes, never splitting a code point
   (`common/util/strings.go:9-20`;
   `common/rpc/interceptor/service_error_interceptor.go:17, 54-60 @ v1.32.0`).
2. THE truncation SHALL preserve the status code and the error details, and SHALL put
   the same truncated message in the `google.rpc.Status` that
   `grpc-status-details-bin` carries: `1.32.0` truncates the message of the one status
   proto that also carries the details
   (`service_error_interceptor.go:54-63 @ v1.32.0`).

### Requirement 10: Workflow pause gate and validation

**User Story:** As an operator running stock configuration, I want
`PauseWorkflowExecution` refused the way `1.32.0` refuses it, and request validation in
the same order, so that pause is stock-compatible.

#### Acceptance Criteria

1. WHILE the Pause_Gate is off, WHEN `PauseWorkflowExecution` is called, THE edge SHALL
   return `UNIMPLEMENTED` `"workflow pause is not enabled for namespace: <ns>"` before
   validating any request field or resolving the workflow
   (`workflow_handler.go:7547-7556 @ v1.32.0`;
   `tests/pause_workflow_execution_test.go:1129-1145`). Only the checks every call
   passes first, authorization and namespace validation, come before the gate, as
   `1.32.0`'s interceptor chain runs before its handler
   (`common/rpc/interceptor/namespace_validator.go:202-219 @ v1.32.0`).
2. WHEN `UnpauseWorkflowExecution` is called, THE edge SHALL reject `reason`,
   `request_id`, and `identity` longer than 1000 bytes with `INVALID_ARGUMENT`
   `"reason is too long."`, `"request id is too long."`, `"identity is too long."`, in
   that order, before resolving the workflow: the lengths at `:7581-7590`, then the
   namespace id at `:7592-7595` (`tests/pause_workflow_execution_test.go:1152-1205`).
   Unpause has no gate.
3. WHEN `PauseWorkflowExecution` is called with the gate on, THE same length
   validation, in the same order, SHALL apply after the gate and before the workflow
   resolves (`service/history/api/pauseworkflow/api.go:34-36, 99-111 @ v1.32.0`).
4. THE key `frontend.WorkflowPauseEnabled` SHALL be `Wired` in the Override_Bridge and
   consulted by an edge gate whose production default is `false`.
5. WHEN either call names no workflow id and passes the gate and the lengths, THE edge
   SHALL return `INVALID_ARGUMENT` `"Can't load workflow execution.  WorkflowId not set."`,
   two spaces included. Neither call checks the workflow id itself in `1.32.0`; the
   workflow lease refuses the empty id (`pauseworkflow/api.go:34-45`,
   `unpauseworkflow/api.go:34-45`,
   `service/history/workflow/cache/cache.go:188-190, 442-449 @ v1.32.0`).

### Requirement 11: Pause behaviour outside this campaign

**User Story:** As the integration seat, I want this campaign's pause claim stated
exactly, so that no one reads more into it than the stock refusal and the validation
order.

#### Acceptance Criteria

1. THE campaign's claim for workflow pause SHALL be the stock refusal and the
   validation order of Requirement 10 (tasks 2.1–2.2), and nothing more. Production
   keeps `frontend.WorkflowPauseEnabled` off, as `1.31.0` and `1.32.0` do by default
   (`common/dynamicconfig/constants.go:3634-3638 @ v1.32.0`;
   `constants.go:3229-3233 @ v1.31.0`); only the conformance harness can turn it on,
   and pause is refused while it is off.
2. THE `1.32.0` pause behaviour beyond `1.31.0`'s SHALL stay outside the claim:
   - the 17 tests that `tests/pause_workflow_execution_test.go` has at `1.32.0`
     beyond the 7 it has at `1.31.0` (24 in all):
     `TestPauseUnpauseWorkflowExecution_PendingWorkflowTaskAtPauseTime`,
     `TestPauseWorkflowExecution_StartedWorkflowTaskSurvivesPause`,
     `TestPauseWorkflowExecution_StartedWorkflowTaskTimesOutWhilePaused`,
     `TestPauseWorkflowExecution_StartedWorkflowTaskFailsWhilePaused`,
     `TestListWorkflowExecutionsPausedHasNoCloseTime`,
     `TestPauseDuringInFlightWorkflowTask`, `TestUpdateWorkflowWhilePaused`,
     `TestSignalWithStartWhilePaused`, `TestSignalBufferingOrderWhilePaused`,
     `TestPauseIdempotentSameRequestId`, `TestTerminateWhilePaused`,
     `TestPauseLatestRunEmptyRunId`, `TestRunTimeoutWhilePaused`,
     `TestExecutionTimeoutWhilePaused`, `TestCancelWhilePaused`,
     `TestResetWhilePaused`, and `TestActivityRetryDeferredWhilePaused`
     (`tests/pause_workflow_execution_test.go:166-2130 @ v1.32.0`,
     `:151-746 @ v1.31.0`);
   - `TestScheduleV1WorkflowPauseInteraction` and
     `TestScheduleCHASMWorkflowPauseInteraction`, which exist only at `1.32.0`
     (`tests/schedule_workflow_pause_interaction_test.go:76-90 @ v1.32.0`).
3. THE tests criterion 2 names SHALL each be a Registry_Skip by exact name, citing
   this requirement.
4. WHEN `TestPauseWorkflowExecutionSuite` runs with the Pause_Gate wired on, THE 7
   tests it shares with `1.31.0` SHALL run.
   `TestPauseWorkflowExecutionRequestValidation` and
   `TestUnpauseWorkflowExecutionRequestValidation` check Requirement 10; the paused
   path that `TestPauseUnpauseWorkflowExecution`,
   `TestPauseWorkflowAndActivity`, `TestUnpauseWorkflowKeepsActivityPaused`,
   `TestQueryWorkflowWhenPaused` and `TestPauseWorkflowExecutionAlreadyPaused`
   exercise is fixed outside this campaign.

### Requirement 12: Schedule manual actions and paused reconciliation

**User Story:** As an operator, I want backfills and immediate triggers to run on
paused schedules and complete their bookkeeping, so that catch-up operations behave
like `1.32.0`.

#### Acceptance Criteria

1. WHEN a backfill or trigger produces a Manual_Action, THE action SHALL run even if
   the schedule is paused or has no remaining actions, and SHALL ignore the catchup
   window (`scheduler/workflow.go:727, 750-753, 1414 @ v1.32.0`;
   `tests/schedule_test.go:4449-4507, 5070-5122`).
2. WHEN a Manual_Action starts a workflow, THE `remaining_actions` counter SHALL NOT
   be decremented.
3. WHEN a scheduled workflow completes, THE schedule SHALL update `recent_actions`
   and clear `running_workflows` whether or not the schedule is paused
   (`workflow.go:900-921`; `tests/schedule_test.go:4510-4512`).
4. WHEN a backfill range is given, THE first matching time SHALL be inclusive of the
   range start (`workflow.go:481-484`).
5. WHEN buffered Manual_Actions are released, THE same bypass rules SHALL apply. A
   buffered action that is not a Manual_Action and is released while the schedule is
   paused or out of actions SHALL be dropped, not started
   (`processBuffer`, `workflow.go:1388-1414`). For example, a backfill buffered behind a
   running workflow on a paused schedule starts when that workflow completes.
6. WHEN a buffered action that is not a Manual_Action is released, THE catchup window
   SHALL NOT be measured again: an action is measured only when the spec produces it
   (`processTimeRange`, `processBuffer`, `workflow.go:727, 1376-1414 @ v1.32.0`). For
   example, an action buffered behind a run that outlasts the catchup window still
   starts when that run closes, and `missed_catchup_window` does not grow.

### Requirement 13: Schedule request validation and list caps

**User Story:** As an SDK user, I want schedule requests validated and list entries
shaped as `1.32.0` does.

#### Acceptance Criteria

1. WHEN `ListSchedules` returns an entry, THE `info.recent_actions` SHALL be the last
   5 actions and `info.future_action_times` the first 5 (`workflow.go:207-209, 1218`;
   `tests/schedule_test.go:1810-1812`).
2. WHEN `UpdateSchedule` or `PatchSchedule` carries a `request_id` longer than 1000
   bytes, THE request SHALL fail `INVALID_ARGUMENT` `"RequestId length exceeds limit."`
   before any other check of the request; `PatchSchedule` first refuses a request
   with no patch, `INVALID_ARGUMENT` `"Patch is not set on request."`
   (`workflow_handler.go:4643-4645, 4787-4797`, `errors.go:31, 48`;
   `tests/schedule_test.go:4670-4676`).
3. WHEN `CreateSchedule` carries an empty `request_id`, THE request SHALL fail
   `INVALID_ARGUMENT` `"RequestId is not set on request."`, and a `request_id` longer
   than 1000 bytes SHALL fail `"RequestId length exceeds limit."`
   (`workflow_handler.go:3834-3840`, `errors.go:19, 31`).
4. WHEN an `UpdateSchedule` memo plus action input exceeds `limit.blobSize.error`,
   THE request SHALL fail `INVALID_ARGUMENT` before the memo-update rejection
   (`:4677-4682, 6880-6905`; `tests/schedule_test.go:4750-4766`).
5. WHEN a schedule spec interval or phase is not a valid protobuf duration, THE
   request SHALL fail `INVALID_ARGUMENT`
   `"Invalid schedule spec: interval is not a valid duration: …"` or
   `"… phase is not a valid duration: …"` (`:6907-6934`). The text after the colon is
   Go's protobuf runtime's: `proto: duration (<fields>) <fault>`, where the fault is
   `exceeds -10000 years`, `exceeds +10000 years`, `has out-of-range nanos` or
   `has seconds and nanos with different signs`
   (`types/known/durationpb/duration.pb.go:200-244` of google.golang.org/protobuf
   v1.36.11). Go spaces the rendered fields differently between builds; Tokeira
   separates them with one space. For example, an interval of 1 s and -1 ns fails
   `"Invalid schedule spec: interval is not a valid duration: proto: duration
   (seconds:1 nanos:-1) has seconds and nanos with different signs"`.
6. WHEN `CreateSchedule`'s scheduler workflow ID, `temporal-sys-scheduler:` followed by
   the `schedule_id`, is longer than 1000 bytes, THE request SHALL fail
   `INVALID_ARGUMENT` `"WorkflowId exceeds maximum allowed length (<length>/1000)"`,
   with the scheduler workflow ID's length. `1.32.0` makes this check for both
   schedulers, so that a schedule can move back to the workflow-backed scheduler
   within the limit (`workflow_handler.go:3826-3832`;
   `service/worker/scheduler/workflow.go:73`;
   `chasm/lib/workflow/validator.go:51-61 @ v1.32.0`). For example, a 977-byte
   `schedule_id` is accepted and a 978-byte one fails
   `"WorkflowId exceeds maximum allowed length (1001/1000)"`.
7. WHEN `CreateSchedule` or `UpdateSchedule` carries a start-workflow action, THE
   request SHALL check the action in this order, each failing `INVALID_ARGUMENT`:
   the action's `workflow_id` followed by `-2009-11-10T23:00:00Z` within 1000 bytes
   (`"WorkflowId exceeds maximum allowed length (<length>/1000)"`); a workflow type
   (`"WorkflowType is not set on request."`) of at most 1000 bytes
   (`"WorkflowType length exceeds limit."`); the task queue, as a start checks it; the
   three timeouts, as a start checks them; no cron schedule
   (`"Scheduled workflow must not contain CronSchedule"`); and no ID reuse policy but
   `ALLOW_DUPLICATE` (`"Scheduled workflow must not contain WorkflowIDReusePolicy"`)
   (`validateStartWorkflowArgsForSchedule`, `workflow_handler.go:3928-3984`;
   `service/worker/scheduler/workflow.go:77 @ v1.32.0`). An empty `workflow_id` passes
   this check. For example, a 979-byte `workflow_id` is accepted and a 980-byte one
   fails `"WorkflowId exceeds maximum allowed length (1001/1000)"`, before a missing
   workflow type is reported.
8. THE schedule requests SHALL make their checks in `1.32.0`'s order, after the
   namespace resolves. `CreateSchedule`: the scheduler workflow ID, the `request_id`,
   the spec's durations, then the start action (`workflow_handler.go:3812-3863`).
   `UpdateSchedule`: the `request_id`, the start action, the spec's durations, the size
   of the memo and the action's input together against `limit.blobSize.error`, then the
   memo rejection; an update without a start action fails the size check with
   `INVALID_ARGUMENT` `"Only StartWorkflow action is supported for schedules"`
   (`:4629-4697, 6880-6892`). `PatchSchedule`: the patch, the `request_id`, the pause
   and unpause notes at most 1000 bytes each (`"Schedule notes exceeds limit."`), then
   the patch's size, encoded as one `binary/protobuf` payload and measured with a
   trigger's missing scheduled time set to now, against `limit.blobSize.error`
   (`:4779-4834`; `common/constants.go:50`; `common/sdk/converter.go:11-17`). For
   example, an update carrying a 1001-byte `request_id` and an over-limit memo fails
   `"RequestId length exceeds limit."`.
### Requirement 14: Schedule-id filter and schedule search attributes

**User Story:** As an operator, I want `ListSchedules` and `CountSchedules` to accept
the `ScheduleId` operators and schedule search attributes `1.32.0` accepts.

#### Acceptance Criteria

1. WHEN a schedule query compares `ScheduleId` with `=`, `!=`, `IN`, `NOT IN`,
   `STARTS_WITH`, `NOT STARTS_WITH`, `IS NULL`, or `IS NOT NULL`, THE filter SHALL
   evaluate it exactly (`service/worker/scheduler/schedule_id_query_rewriter.go:29-74,
   98-135, 146-150 @ v1.32.0`; `tests/schedule_test.go:2235-2364`).
2. WHEN a schedule query references `ScheduleNextActionTime`,
   `ScheduleRunningWorkflowCount`, or `ScheduleBufferedStartsCount`, THE filter SHALL
   evaluate it against the schedule's live values (`chasm/lib/scheduler/scheduler.go:75-86,
   1012`; `tests/schedule_test.go:5157-5236, 5460-5525`).
3. IF a query uses an unsupported field or operator, THEN THE request SHALL fail
   `INVALID_ARGUMENT` as today.
4. IF a schedule query names a reserved field, THEN `ListSchedules` and
   `CountSchedules` SHALL fail `INVALID_ARGUMENT`
   `invalid query filter for schedules: cannot filter on "<name>"`. A reserved field is
   a system or predefined search attribute or any name starting `Temporal`, except
   `TemporalSchedulePaused` (`service/worker/scheduler/query.go:70-110`,
   `common/searchattribute/sadefs/constants.go:186-193, 299-311 @ v1.32.0`). For
   example, `ExecutionDuration > '1s'` and `TemporalScheduleId = 'nightly'` are both
   refused, and `TemporalSchedulePaused = true` is accepted
   (`tests/schedule_test.go:1135-1140`). A malformed predicate anywhere in the query is
   refused as unsupported first, as v1.32.0 resolves every name before it checks any.
5. IF a schedule query names a field that resolves to no search attribute, THEN
   `ListSchedules` and `CountSchedules` SHALL fail `INVALID_ARGUMENT`
   `invalid query: invalid search attribute: <name>`, before any name is checked for
   reservation. A name resolves when it is a system or predefined search attribute, a
   custom search attribute the namespace registers, `ScheduleId` or
   `TemporalScheduleId`, or one of these once the `Temporal` prefix is added or removed
   (`common/persistence/visibility/store/query/resolve.go:13-85`,
   `common/persistence/visibility/store/query/errors.go:22, 34-36 @ v1.32.0`). For
   example, `Foo = 'x'` with no custom attribute `Foo`, `paused = true`, `notes = 'x'`
   and `NamespaceId = 'ns'` are refused as unknown;
   `ExecutionDuration > '1s' AND Foo = 'x'` is refused for `Foo`; and
   `CustomKeywordField = 'x'` is accepted once the namespace registers
   `CustomKeywordField`. A deployment without a search-attribute registry refuses no
   name as unknown.

### Requirement 15: Schedule describe fidelity

**User Story:** As an SDK user, I want schedule pause-on-failure, catchup window, and
state size described as `1.32.0` describes them.

#### Acceptance Criteria

1. WHEN a scheduled workflow closes and `pause_on_failure` is set, THE schedule SHALL
   pause only for `FAILED` or `TIMED_OUT`; canceled and terminated runs SHALL NOT
   pause it (`scheduler/workflow.go:923-928 @ v1.32.0`;
   `tests/schedule_test.go:314-402`).
2. WHEN the schedule pauses for a failure, THE note SHALL be
   `"paused due to workflow failure: <workflow_id>: <message>"`, and for a timeout
   `"paused due to workflow timeout: <workflow_id>"` (`workflow.go:923-938`). The
   CHASM scheduler writes `"paused, workflow failed: <workflow_id>"` or
   `"paused, workflow timedout: <workflow_id>"` (`scheduler.go:606-614, 667-676`); its
   leaves assert only the pause, never the note (`tests/schedule_test.go:314-402`), so
   Tokeira writes the workflow-backed scheduler's note. For example, run `wf-1` failing
   with the message `boom` pauses the schedule with the note
   `"paused due to workflow failure: wf-1: boom"`.
3. WHEN a schedule is described, THE `policies.catchup_window` SHALL be the resolved
   Catchup_Window (`spec_processor.go:243-249`; `tests/schedule_test.go:454-503`).
4. WHEN a schedule is described, THE `info.state_size_bytes` SHALL be a positive
   deterministic approximation of the stored state (`scheduler.go:745`;
   `tests/schedule_test.go:2861-2903`).
5. WHEN a scheduled run continues-as-new or is reset, THE schedule SHALL track the
   successor run for overlap and completion. The V1 scheduler watches a started
   workflow by its id and first execution run id, so it follows the latest run of the
   chain, and a continue-as-new hands it the new run
   (`service/worker/scheduler/workflow.go:1609, 1636`,
   `activities.go:143-147, 354-358 @ v1.32.0`). The CHASM leaves check that a buffered
   schedule drains as continued-as-new runs complete, and that completing a reset run
   completes the original action (`tests/schedule_test.go:443, 1549-1672, 2536, 2566,
   2605-2612, 2733, 2778-2785`).
6. WHEN a schedule is described, THE `info.running_workflows` SHALL list only the
   tracked workflows whose latest run is still running and belongs to the chain the
   schedule started; a workflow that is not found is left out and one that cannot be
   read is kept (`service/frontend/workflow_handler.go:4516-4533 @ v1.32.0`). For
   example, describing a schedule right after its last backfilled run completes lists
   no running workflow, though the scheduler records the completion on its next tick
   (`tests/schedule_test.go:4508-4514`).
7. WHEN a calendar's `second`, `minute` or `hour` is `*` or a stepped range such as
   `*/6`, THE calendar SHALL span the field's whole range (0–59, 0–59, 0–23); an empty
   field means 0 (`service/worker/scheduler/calendar.go:226-228 @ v1.32.0`). For
   example, `{second: "7", minute: "*", hour: "*"}` fires at second 7 of every minute.
8. WHEN a schedule has been idle for 7 days since its last event, THE schedule SHALL be
   removed: describe answers `NOT_FOUND` `schedule not found`, list and count leave it
   out, and its ID is free for a new schedule. A schedule is idle unless it is paused,
   or it may still take a scheduled action (it is not out of remaining actions) and its
   spec has a time still to come. Its last event is the latest of its newest recent
   action's actual time, its create time and its update time; an update moves it, a
   trigger or a backfill moves it through the action it takes, and a pause or unpause
   on its own does not. A buffered action or a running workflow does not keep it, and
   a running workflow keeps running. The retention is a constant of 7 days. The
   expiration is derived from the stored create time, update time and recent actions,
   and is never stored itself
   (`getRetentionExpiration`, `getLastEvent`,
   `service/worker/scheduler/workflow.go:148, 203, 371-374, 806-809, 1027, 1679-1704`;
   `service/frontend/workflow_handler.go:3692-3693, 4465-4472`;
   `service/worker/scheduler/fx.go:32-36 @ v1.32.0`). For example, a schedule whose
   only calendar date, 10:00 on 1 May, has passed and fired is described until 09:59:59
   on 8 May and answers `NOT_FOUND` `schedule not found` from 10:00 on 8 May.
9. WHEN a schedule is described, THE `info.update_time` SHALL be the time its last
   update was applied, and SHALL be absent for a schedule never updated. Only an
   update sets it; an action, a trigger, a backfill, a pause and an unpause leave it
   alone (`processUpdate`, `service/worker/scheduler/workflow.go:276-278, 1027
   @ v1.32.0`). For example, a schedule created at 09:00 and triggered at 09:05
   describes with `create_time` 09:00 and no `update_time`; updated at 09:10 and
   triggered again at 09:15, it describes with `update_time` 09:10.

### Requirement 16: Reset linkage and chain reapply

**User Story:** As an operator, I want a reset to describe its successor and to reapply
signals from the whole surviving chain, so that reset semantics match `1.32.0`.

#### Acceptance Criteria

1. WHEN a run is reset, THE base run's `WorkflowExtendedInfo.reset_run_id` SHALL name
   the new run, whether or not the base was the current run, and a run that was never
   reset as a base SHALL describe it empty
   (`service/history/ndc/workflow_resetter.go:132`,
   `service/history/api/describeworkflow/api.go:149`,
   `tests/reset_workflow_test.go:1136-1141 @ v1.32.0`). `1.31.0` records and describes
   the field the same way (`describeworkflow/api.go:145 @ v1.31.0`). For example, after
   run A is reset into run R, describing A by its run id answers `reset_run_id = R`.
2. WHEN a reset names its base run by run id and the workflow has no current run (the
   current run was deleted), THE reset SHALL succeed, THE base SHALL record the reset
   run, THE new run SHALL become current, and `DescribeWorkflowExecution` by workflow id
   alone SHALL resolve it (`service/history/api/resetworkflow/api.go:93-106, 218-231`;
   `service/history/ndc/workflow_resetter.go:139-160, 379-420`;
   `tests/reset_workflow_test.go:1093-1148 @ v1.32.0`). A reset that names no run id
   still answers `NotFound` when there is no current run. This is new in `1.32.0`:
   `1.31.0` answers `NotFound` whenever the current run is missing
   (`resetworkflow/api.go:73-82 @ v1.31.0`). For example, with the chain A → B → C and
   C deleted, a reset of A by run id returns the new run R, and a describe of the
   workflow id answers R.
3. WHEN a reset reapplies events, THE signals the base recorded after the reset point
   and those recorded on every later run of the continue-as-new chain SHALL be reapplied
   in order; THE walk SHALL stop at the first run that no longer exists and the reset
   SHALL still succeed, while any other failure to load a run SHALL fail the reset
   (`service/history/ndc/workflow_resetter.go:713-830 @ v1.32.0`;
   `tests/reset_workflow_test.go:1150-1160 @ v1.32.0`). Stopping at a deleted run is new
   in `1.32.0`: `1.31.0` fails the reset there
   (`workflow_resetter.go:732-737 @ v1.31.0`). For example, with A → B → C where B
   received signal `reapply-me` and C was deleted, the run reset from A carries
   `reapply-me`.
4. WHEN `StartBatchOperation` carries a reset operation with `post_reset_operations`,
   THE operations SHALL go with each workflow's reset, which checks them against that
   workflow's base run and applies them to its new run as a direct reset does, writing a
   `WorkflowExecutionOptionsUpdated` event (`service/worker/batcher/activities.go:739-750
   @ v1.32.0`, `:509-519 @ v1.31.0`; `tests/workflow_reset_test.go:318-437 @ v1.32.0`).
   An operation that every reset would refuse (an unsupported variant, a malformed mask
   or a pinned override with no version) SHALL NOT refuse `StartBatchOperation`: THE
   batch SHALL start, and each workflow's reset SHALL fail with the refusal a direct
   reset gives and count as a failed operation, with no reset made. For example, a batch
   reset of workflows `a` and `b` whose post-reset operation pins with no version starts,
   and its describe answers two operations, both failed. A version's presence in a
   workflow's task queue is checked per workflow too.
5. WHEN `DescribeWorkflowExecution` reports a versioning override, THE deprecated
   `behavior` SHALL be populated beside it, `PINNED` for a pinned override and
   `AUTO_UPGRADE` for an auto-upgrade one, and a pinned override SHALL also carry the
   deprecated `pinned_version` as `<deployment>.<build>`; and WHEN it reports versioning
   info with a `deployment_version`, THE deprecated `versioning_info.version` SHALL carry
   that version as `<deployment>.<build>`, and SHALL stay empty when there is none
   (`common/worker_versioning/worker_versioning.go:1115-1144, 1210-1215`,
   `service/frontend/workflow_handler.go:3335`; `tests/workflow_reset_test.go:310-316
   @ v1.32.0`). `1.31.0` backfills the same fields (`workflow_handler.go:3227`,
   `worker_versioning.go:992-995 @ v1.31.0`). Only the describe path backfills; the rule
   is D4's and D6 applies it on the describe path only. For example, a run on deployment
   `d`, build `b` and pinned there describes `versioning_info.version = "d.b"`, and
   `behavior = PINNED`, `pinned_version = "d.b"` beside `pinned`.
6. WHEN `StartBatchOperation` carries a reset operation, THE reapply settings SHALL go
   with each workflow's reset and be applied as a direct reset applies them: those of
   `options` (`reset_reapply_type` and `reset_reapply_exclude_types`) when `options` is
   set, and otherwise the deprecated top-level `reset_reapply_type` alone
   (`service/worker/batcher/activities.go:718-747 @ v1.32.0`, `:488-516 @ v1.31.0`;
   `service/history/api/resetworkflow/api.go:233-259 @ v1.32.0`). For example, a batch
   reset whose `options` exclude `SIGNAL` makes reset runs that carry none of the base's
   later signals, as `ResetWorkflowExecution` with the same exclusion does. Excluding
   `NEXUS` works the same way for the events of criterion 9, and `NONE` and `SIGNAL`
   leave those events in.
7. WHEN a batch reset resets one workflow, THE reset's request id SHALL be the version 5
   (SHA-1) UUID, in the nil namespace, of the job id, `reset`, the workflow id and the
   run id as the batch lists them, joined by `:`; an execution listed without a run id
   contributes an empty run id (`deterministicRequestID`,
   `service/worker/batcher/activities.go:605-615, 740-744 @ v1.32.0`). THE same job and
   execution SHALL always give the same id, so a repeated reset of that execution
   deduplicates against the first instead of resetting again. This is new in `1.32.0`:
   `1.31.0` draws a random id for each reset (`activities.go:513 @ v1.31.0`). For
   example, job `job`, workflow `workflow-id`, run `run-id` resets with request id
   `9e78d350-ac50-5576-9831-42d0410c5fe7`, and listing that execution twice resets it
   once.
8. WHEN a `ResetWorkflowExecution` request names a reset reapply type that is not a
   known enum value, THE edge SHALL refuse it with `INTERNAL`
   "unknown reset reapply type: <n>", after the execution is validated and before any
   post-reset operation is checked (`service/frontend/workflow_handler.go:2409-2412
   @ v1.32.0`; the same check at `:2399-2402 @ v1.31.0`).
   Example: reapply type 42 with no post-reset operations → `INTERNAL`
   "unknown reset reapply type: 42".
9. WHEN a reset reapplies events and its exclude list does not name `NEXUS`, THE reset
   SHALL reapply each Nexus operation event that says the operation started, completed,
   failed, was canceled or timed out. THE scheduled event ID and the request ID SHALL
   both match an operation still pending in the new run. An event that matches none,
   and a second start, SHALL be skipped. THE reset SHALL never reapply a scheduled or a
   cancel-request event. A reapplied start SHALL give the operation the original event's
   time, from which start-to-close runs, and the handler's token, and SHALL make a
   cancellation that waits for the start due. A start that names no token, reapplied or
   live, SHALL leave the operation's token as it was. A reapplied outcome SHALL remove the
   operation and its cancellation. THE new events SHALL carry the reset's time and no
   links (`components/nexusoperations/events.go:28-371`,
   `components/nexusoperations/statemachine.go:298-421`,
   `service/history/ndc/workflow_resetter.go:1115-1183 @ v1.32.0`). For example, a run
   schedules a charge, completes a workflow task, and then the handler accepts the
   charge and completes it. A reset to that workflow task gives a run whose history
   already holds the start and the result, and the charge is not sent again. With
   `NEXUS` excluded the new run sends the charge again under the same request ID.
10. WHEN a reset writes a reapplied event of any kind, THE event SHALL carry the
    principal of the caller that asked for the reset, or none when the server records
    no principals. Events copied up to the reset point SHALL keep their own
    (`service/history/ndc/workflow_resetter.go:363-374, 928-1140`,
    `service/history/workflow/mutable_state_impl.go:7694-7713 @ v1.32.0`). For example,
    when Alice sent a signal after the reset point and Bob resets the run, the reapplied
    signal carries Bob's principal and still names Alice's client as its identity.

### Requirement 17: Suites kept clean

**User Story:** As a maintainer, I want the suites that already pass to stay green
through this delta.

#### Acceptance Criteria

1. WHEN D6 lands, THE suites `TestWorkflowTypeEncodingSuite`,
   `TestPrematureEosTestSuite`, and `TestRelayTaskTestSuite` SHALL remain clean.
2. WHEN D6 lands, THE `TestHttpApiTestSuite` basics leaves SHALL pass with the
   fork's synchronized close-history read; the in-process
   `HTTPServiceRequests` metric assertion requires a namespace-tagged sample from the
   metrics bridge (`tests/http_api_test.go:100-114`, `tests/testcore/test_env.go:576-578 @ v1.32.0`).
3. THE `TestHTTPAPIHeaders` leaf SHALL stay `expected-until-flip`.

### Requirement 18: Registry and ledger dispositions

**User Story:** As the integration seat, I want every D6 skip and configuration
decision recorded where the campaign records them.

#### Acceptance Criteria

1. THE `TestRepeatedResets_FailedWorkflowDoesNotDoubleCountFailedMetric` leaf SHALL be
   a Registry_Skip citing the in-process capture (`tests/workflow_reset_test.go:181-199`).
2. THE classification ledger SHALL change `frontend.WorkflowPauseEnabled` and
   `history.enableCHASMSignalBacklinks` to conformance-only overrides with `Wired`
   dispositions, with evidence anchors and the D6 owner.
3. THE `limit.blobSize.error` and `limit.blobSize.warn` dispositions SHALL be verified
   `Wired` before Requirement 13.4 is implemented.
4. WHEN each D6 tier is clean, THE Ledger row SHALL be updated with counts and the
   commit, per the campaign's Requirement 10.

### Requirement 19: The update request a worker receives

**User Story:** As a workflow author, I want the update request my worker receives to
be the request the caller sent and the request a replay rebuilds, so that an update
handler sees the same request on every execution.

#### Acceptance Criteria

1. WHEN `UpdateWorkflowExecution` admits an update, THE update request that a workflow
   task carries to the worker SHALL be the request as the caller sent it: the update
   id and the caller's `meta.identity`, the input's `name`, `header` and `args`, and
   the request's `request_id`, `completion_callbacks` and `links`. The frontend passes
   the request through untouched, callbacks and links unchecked, and history keeps
   the request it admitted whole and sends it as the message body
   (`service/frontend/workflow_handler.go:5428-5479`;
   `service/history/api/updateworkflow/api.go:161-171`;
   `service/history/workflow/update/update.go:320-352, 563-591 @ v1.32.0`). For
   example, a request with header `{trace: span}`, `request_id` `r1` and one Nexus
   callback reaches the worker with that header, that id and that callback, its
   header names in the caller's case. A field the caller left out stays out: a
   request without `input.args`, which a Go SDK caller sends for an update that
   takes no arguments, reaches the worker without `args`, and a request with an
   empty `args` reaches it with an empty one.
2. WHEN an update-with-start admits its update, to the run it starts or to the running
   workflow, THE worker's update request SHALL be the update operation's request in
   the same way, with nothing taken from the start
   (`service/history/api/multioperation/api.go:207-223, 235-283 @ v1.32.0`).
3. WHEN a caller names an update the run already holds, THE update SHALL keep the
   request it was admitted with, and THE worker SHALL receive that request whatever
   the later caller sent. `Admit` returns at once for an update that is past its
   created state (`service/history/workflow/update/update.go:320-326 @ v1.32.0`). For
   example, when a second caller sends the same update id with header `{other: x}`,
   the worker still receives `{trace: span}`.
4. WHEN a worker receives an update's request, THE request SHALL equal the request an
   SDK rebuilds for that update on replay. An SDK rebuilds it from the
   `WorkflowExecutionUpdateAccepted` event's `accepted_request` (Go SDK `v1.44.0`
   `inferMessageFromAcceptedEvent`, `internal/internal_task_handlers.go:553-562`), or
   from the `WorkflowExecutionUpdateAdmitted` event for the same update where one
   precedes the accepted event (`internal/internal_task_handlers.go:519-528,
   1108-1121`). Requirement 20 states what those events record.
5. THE header and argument payloads of an update's request SHALL be held as Tokeira
   holds every payload, with each metadata value kept byte for byte, whether or not it
   is UTF-8. The wire carries metadata values as bytes (`map<string,bytes> metadata`,
   `proto/upstream/temporal/api/common/v1/message.proto:34`), and `1.32.0` holds the
   request as the message it was sent as
   (`service/history/workflow/update/update.go:347-351 @ v1.32.0`). For example, a
   header payload whose `key-id` metadata value is the two bytes `ff 00` reaches the
   worker with those two bytes.

### Requirement 20: What an update's history events record

**User Story:** As a workflow author, I want an update's history events to record the
request that was admitted and the worker's own response, as `1.32.0` records them, so
that replay, reset and history readers see the update that ran.

#### Acceptance Criteria

1. WHEN a worker accepts an update, THE `WorkflowExecutionUpdateAccepted` event's
   `accepted_request` SHALL be the request as admitted: `meta.update_id`,
   `meta.identity`, `input.name`, `input.header`, `input.args`, `request_id`,
   `completion_callbacks` and `links`, with `input.header` and `input.args` absent
   where the request had none. The event also carries the update id as
   `protocol_instance_id`, the request's message id and the sequencing event id the
   worker sent (`service/history/workflow/update/update.go:625-647`;
   `service/history/historybuilder/event_factory.go:432-448 @ v1.32.0`).
2. WHEN a `WorkflowExecutionUpdateAdmitted` event of the run carries the update, THE
   accepted event SHALL carry no `accepted_request`, whatever the worker's acceptance
   echoes. `1.32.0` rebuilds such an update with no request and writes none, since the
   admitted event has it (`service/history/workflow/update/registry.go:189-204`;
   `update.go:625-647 @ v1.32.0`).
3. WHEN a worker accepts an update whose request the owner no longer holds, and its
   acceptance echoes the request, THE accepted event SHALL record the echoed request,
   under the update id the message names. `1.32.0` rebuilds the update from that
   request whenever the acceptance carries one, whatever it holds (`TryResurrect`,
   `service/history/workflow/update/registry.go:238-281 @ v1.32.0`). An owner that
   holds the request records its own, not the echo. Where `1.32.0` keeps the echoed
   request untouched, the recorded request's `meta.update_id` SHALL be the message's
   protocol instance id, and an absent `meta` or `input` SHALL be rendered present;
   the two differ only for a worker that echoes another id or leaves either out.
4. THE accepted event's own `links` SHALL be the links of the `accepted_request`'s
   Nexus callbacks, in order, and empty where it carries no request
   (`service/history/workflow/mutable_state_impl.go:5652-5673 @ v1.32.0`).
5. WHEN a worker completes an update, THE `WorkflowExecutionUpdateCompleted` event's
   `meta` SHALL be the meta of the worker's response: the update id and the
   `identity` the worker sent, not the identity of the caller that issued the update
   (`service/history/workflow/update/update.go:775-785`;
   `service/history/historybuilder/event_factory.go:450-463 @ v1.32.0`). For example,
   an update issued by `client-a` and completed by a response whose meta names
   `worker-1` records `worker-1`. THE event's `meta.update_id` SHALL be the update's
   own id, which is also the id the response named (criterion 12).
6. WHEN a reset reapplies updates, THE new run SHALL get one
   `WorkflowExecutionUpdateAdmitted` event with origin `REAPPLY` for each accepted
   event after the reset point that carries a request, holding that request, and one
   for each admitted event after it, holding that event's request and origin. An
   accepted event without a request adds nothing
   (`service/history/ndc/workflow_resetter.go:970-1013`;
   `service/history/historybuilder/event_factory.go:465-474 @ v1.32.0`).
7. WHEN a `WorkflowExecutionUpdateAdmitted` event is buffered, THE buffered-event size
   SHALL count its request's arguments, header, callbacks and links. Accepted and
   completed events are never buffered. `1.32.0` counts the whole event
   (`SizeInBytesOfBufferedEvents` and `bufferEvent`,
   `service/history/historybuilder/event_store.go:150-159, 297-341 @ v1.32.0`).
8. THE stored history SHALL hold an update's events in forms that carry the admitted
   request and the worker's identity. A history that holds the forms with only the
   update's id, name and arguments SHALL stay readable and SHALL read as it did:
   `accepted_request` and the admitted `request` hold that id, name and arguments,
   the admitted origin is `REAPPLY`, and the completed `meta.identity` is empty.
9. A release that does not know the forms of criterion 8 SHALL fail to read a history
   batch that holds one, and SHALL NOT read it as other events.
10. THE callbacks an update's request carries SHALL NOT be registered or delivered, as
    in stock `1.32.0`, where update callbacks are off (Requirement 7.2, 7.5;
    `service/history/workflow/mutable_state_impl.go:3355-3372 @ v1.32.0`). THE
    request's `request_id`, when it is not empty, SHALL be attached to the run's
    request ids when the event that carries the request is written, with callbacks on
    or off: against the `WorkflowExecutionUpdateAccepted` event, or against the
    `WorkflowExecutionUpdateAdmitted` event when a reset reapplies the update
    (`service/history/workflow/mutable_state_impl.go:2584-2601, 5640-5643, 5717-5721
    @ v1.32.0`). An accepted event without a request attaches nothing. A state rebuilt
    from the run's history SHALL hold the same ids. Requirement 21 states what a later
    start that reuses the id gets.
11. WHEN a worker's acceptance carries no request for an update that no
    `WorkflowExecutionUpdateAdmitted` event of the run carries, and the owner holds no
    request for it, THE workflow task SHALL fail with
    `BAD_UPDATE_WORKFLOW_EXECUTION_MESSAGE` and the not-found message, whether the
    run does not know the update or only holds its admission. `1.32.0` cannot rebuild
    such an update and fails the message the same way
    (`service/history/workflow/update/registry.go:255-264`;
    `service/history/api/respondworkflowtaskcompleted/workflow_task_completed_handler.go:418-422
    @ v1.32.0`). An accepted event therefore lacks a request only after an admitted
    event that has it. THE total update limit SHALL be checked before the not-found
    refusal, in both cases: a run at the limit answers the limit's error for such an
    acceptance, as `1.32.0`'s `TryResurrect` checks the limit before it looks for the
    request (`service/history/workflow/update/registry.go:238-247, 438-453 @ v1.32.0`).
    An update whose admission the run holds does not count toward the limit in that
    check, since `1.32.0` holds no such update. For example, with a limit of 5, one
    accepted update and four completed ones, a requestless acceptance for a sixth,
    admitted update answers the limit's error; with a limit of 6 it answers not-found.
12. WHEN a worker's response for an accepted update has no `meta`, an empty
    `meta.update_id`, or a `meta.update_id` other than the update's id, THE workflow
    task SHALL fail with `BAD_UPDATE_WORKFLOW_EXECUTION_MESSAGE` and the message
    `invalid *update.Response: meta is not set`, `invalid *update.Response:
    meta.update_id is not set` or `invalid *update.Response: meta.update_id !=
    <update id>` respectively, and SHALL write no completed event. The check SHALL come
    after the check that the update's state allows a response
    (`validateResponseMsg`, `service/history/workflow/update/validation.go:9-32,
    80-88`; `service/history/workflow/update/update.go:771-784`;
    `service/history/api/respondworkflowtaskcompleted/workflow_task_completed_handler.go:425-428
    @ v1.32.0`). A response without an `outcome` SHALL fail the workflow task the same
    way, with `invalid *update.Response: outcome is not set`, after the meta checks
    (`validation.go:80-88 @ v1.32.0`). For example, a worker that accepts update `u1`
    and answers it with a response whose meta names `u1` and which has no outcome gets
    `BAD_UPDATE_WORKFLOW_EXECUTION_MESSAGE` with that message, and history records no
    completed event; with no meta as well, the message is `invalid *update.Response:
    meta is not set`.
13. WHEN a worker's response for an accepted update has an `outcome` that holds neither
    a success nor a failure, THE update SHALL complete, since `1.32.0` checks only that
    the outcome is set (`service/history/workflow/update/validation.go:80-88 @
    v1.32.0`). THE completed event, the reply to each caller that waits, a repeat of
    the update and a poll SHALL each return the outcome as the worker sent it: set, and
    with no value (`service/history/workflow/update/update.go:775-816`;
    `service/history/workflow/mutable_state_impl.go:1535-1580 @ v1.32.0`). It is not a
    failure, so the update response's link names the accepted event
    (`service/history/api/updateworkflow/api.go:276-311 @ v1.32.0`). For example, a
    worker that accepts `u1` and answers it with `outcome {}` completes `u1`, and a
    client that waits for completion gets stage `COMPLETED` with `outcome {}`, not a
    success without payloads. THE stored history SHALL hold such an event only in a
    batch, or a snapshot, whose version an earlier release refuses.
14. WHEN a worker rejects an update that it has accepted, THE workflow task SHALL fail
    with `BAD_UPDATE_WORKFLOW_EXECUTION_MESSAGE` and the message `invalid state
    transition attempted for Update <update id>: received *update.Rejection message
    while in state Accepted`, and the update SHALL stay accepted. IF the same completion
    accepted the update, THEN the state SHALL be `ProvisionallyAccepted`, and nothing of
    the completion SHALL be recorded. This holds for a rejection that follows the command
    that closes the workflow, and for one that a speculative workflow task sends
    (`service/history/workflow/update/update.go:522-546, 711-718, 818-824 @ v1.32.0`).
    For example, a worker accepts `u1`, and its next task rejects `u1`: that task fails,
    and `u1` still waits for its completion.
15. WHEN a completion names an update again after one of its messages has rejected the
    update, THE workflow task SHALL fail in the same way, with the later message's type
    and the state `ProvisionallyCompleted`. AFTER the command that closes the workflow,
    an acceptance or a response only aborts its update, so it SHALL NOT fail the task for
    the update's state, and a rejection of an update that such a message has aborted SHALL
    fail the task with the state `ProvisionallyAborted`
    (`service/history/workflow/update/update.go:522-546, 617-619, 716-718, 779-781`;
    `service/history/workflow/update/abort_reason.go:52-68 @ v1.32.0`). For example, a
    completion that closes the workflow and then holds an acceptance and a rejection of
    `u1` fails, and the workflow stays open.
16. WHEN a worker accepts an update without naming the message it answers (an empty
    `accepted_request_message_id`), THE workflow task SHALL fail with
    `BAD_UPDATE_WORKFLOW_EXECUTION_MESSAGE` and the message `invalid *update.Acceptance:
    accepted_request_message_id is not set`, and the update SHALL stay as it was. THE
    update's state and the sequencing event id SHALL be checked first, so an acceptance
    that the state doesn't allow is refused for that state. AFTER the command that closes the
    workflow, such an acceptance aborts its update like any other
    (`service/history/workflow/update/update.go:522-546, 617-622`;
    `service/history/workflow/update/validation.go:73-79 @ v1.32.0`). For example, a
    worker accepts `u1` with an empty message id: its task fails, history records no
    acceptance, and the next task delivers `u1` again.

### Requirement 21: Start deduplication against the run's request ids

**User Story:** As a client that retries, I want a start that reuses a request id the
workflow's run already records to be answered from that run, so that a retry or a
reused id never starts a second run.

#### Acceptance Criteria

1. THE run SHALL record, for start deduplication, the request id that started it, each
   request id that a later start attached to it under `USE_EXISTING`, and each
   update's request id (Requirement 20.10). A signal's request id SHALL NOT count
   (`service/history/workflow/mutable_state_impl.go:2584-2601, 5640-5643, 5717-5721,
   5897-5917 @ v1.32.0`).
2. WHEN a `StartWorkflowExecution` carries a request id that the workflow's current
   run records, whether that run is running or closed, THE start SHALL be answered
   from that run before any conflict or reuse policy applies, and SHALL start nothing.
   The run's entry for the id decides, as `1.32.0`'s does: IF the entry is the start
   event's, THEN the response SHALL be `started = true` with the run's status and a
   link to its start event. Otherwise the response SHALL be
   `started = false`, the run's id, first execution run id and status, a link that
   names the request id with event type `WORKFLOW_EXECUTION_OPTIONS_UPDATED`, and no
   eager workflow task (`service/history/api/startworkflow/api.go:338-359, 877-885
   @ v1.32.0`). For example, after an update with request id `u1` is accepted by a
   running workflow, a start with request id `u1` and conflict policy `FAIL` answers
   `started = false` and `RUNNING`, where a start with an unrecorded id answers
   already-started. An update whose request id equals the id that started the run
   replaces the start's entry, since `1.32.0` keeps one entry for each id
   (`AttachRequestID`, `service/history/workflow/mutable_state_impl.go:2584-2601 @
   v1.32.0`): after a start with request id `s1` and an accepted update with request
   id `s1`, a retried start with `s1` answers `started = false` with the request-id
   link. A signal's entry stands aside: the run's start event then answers for the id
   that started it.
3. Signal-with-start SHALL signal a running workflow and otherwise start a run. While
   it chooses between them it SHALL NOT look its request id up among a run's request
   ids, and it SHALL answer `started = true` only for the run it created
   (`service/history/api/signalwithstartworkflow/signal_with_start_workflow.go:42-66,
   287-290 @ v1.32.0`). A signal whose request id an earlier signal of the run carried
   SHALL NOT be delivered again (`signal_with_start_workflow.go:333-339`;
   `service/history/api/create_workflow_util.go:76-77 @ v1.32.0`). For example, a
   retry of a signal-with-start whose first attempt started a run that is still
   running answers `started = false`, and the run's history holds one signal.
4. WHEN a signal-with-start starts a run and another run of the workflow is created
   first, THE call SHALL be answered from that other run IF the run records the call's
   request id as criterion 1 says: `started = false`, with that run's id and first
   execution run id, no signal delivered and no run started, under every conflict and
   reuse policy and whether the other run is still open or has closed
   (`signal_with_start_workflow.go:291-305 @ v1.32.0`). For example, two copies of one
   signal-with-start with conflict policy `TERMINATE_EXISTING` arrive together and both
   find no run: one starts a run, and the other answers `started = false` with that run
   instead of terminating it. IF the other run does not record the id, or records it
   only as a signal's, THEN the policies SHALL apply to that run, as `1.32.0`'s retry
   of the whole call applies them (`service/history/handler.go:1014-1042 @ v1.32.0`).
   A call that replaces a running workflow and finds it changed SHALL apply the
   policies again, whatever the new current run records: `1.32.0` replaces a run by
   updating it and compares request ids only when a create fails
   (`signal_with_start_workflow.go:117-151, 175-205 @ v1.32.0`). THE same SHALL hold
   for the signal-with-start that a Nexus operation on the system endpoint makes, but
   only while the node that handles the delivery still owns the target workflow. The
   refusal decides the answer: a winner that has closed since, with a successor that is
   current or only reserved, still answers. IF that answer is lost on its way back,
   THEN the delivery is made again as a new call, and the policies SHALL apply to the
   workflow's current run, as they do when `1.32.0`'s client repeats the call
   (`signal_with_start_workflow.go:41-75 @ v1.32.0`): `USE_EXISTING` answers from that
   run and `TERMINATE_EXISTING` replaces it, so the operation always names the run that
   the repeated call leaves current.
5. WHEN a signal-with-start loses a race and has no answer from it, THE call SHALL begin
   again with its policies, however often that happens, until it has an answer or its
   deadline passes, and SHALL then fail with `DEADLINE_EXCEEDED`
   (`service/history/handler.go:1014-1042 @ v1.32.0`). THE deadline SHALL be the
   caller's, and at most 30 seconds after each attempt at the call begins
   (`client/history/client.go:33-34, 287-289 @ v1.32.0`). WHEN the workflow's current
   run changes while an attempt on the public endpoint reads it, THE call SHALL be
   attempted again, for at most eight attempts in all, and SHALL then fail with
   `UNAVAILABLE`. `1.32.0` tries twice at each of three levels
   (`service/history/fx.go:264-268`; `common/resource/fx.go:328-334`;
   `service/frontend/fx.go:386-391`; `common/util.go:45-56 @ v1.32.0`). Within an
   attempt, `1.32.0` begins again at once each time. Tokeira begins again at once four
   times and pauses before each later round, for at most 64 milliseconds, so that a call
   that only loses doesn't load the store.
6. WHEN a call that starts a run commits it, THE start SHALL be refused if the
   workflow's current run is open, or is a closed run other than the one that the call
   applied its request id and policies to. THE call SHALL then apply them to that
   current run, and criteria 2, 4 and 5 and Requirement 3.10 say what it answers.
   `1.32.0` refuses a new run while any run of the workflow is current, open or closed,
   and a run that follows a closed one names it
   (`common/persistence/sql/execution.go:108-165`;
   `service/history/api/startworkflow/api.go:304-424`;
   `service/history/api/signalwithstartworkflow/signal_with_start_workflow.go:259-313
   @ v1.32.0`). For example, a start with `REJECT_DUPLICATE` finds no run; before it
   commits, another caller starts a run and terminates it; the first start answers
   already-started, where it would otherwise start a second run. This holds for
   `StartWorkflowExecution`, `SignalWithStartWorkflowExecution` on both endpoints, the
   start of an update-with-start, a schedule's action, and the start that follows a
   `TERMINATE_EXISTING` termination in a commit of its own. A start that follows the
   closed run it applied its policies to SHALL NOT be refused. IF the closed current
   run's successor is reserved and not yet published, THEN the call SHALL fail with
   `UNAVAILABLE`, so that its retry meets the successor. A child's start, a reset and
   the successor of a run that continues as new, retries or follows a cron schedule
   already compare the current run in the transaction that starts them.
7. WHEN a signal carries a request id that its run holds only for a request of another
   kind, such as its start, an attached start, a cancellation or the reset that made the
   run, THE run SHALL take the signal, and SHALL take no later signal with that id.
   `1.32.0` keeps the ids of a run's signals in a set of their own, to which only a
   signal and the start of a signal-with-start add
   (`service/history/api/signalworkflow/api.go:42-60, 87-90`;
   `service/history/api/signalwithstartworkflow/signal_with_start_workflow.go:333-343`;
   `service/history/api/create_workflow_util.go:76-77`;
   `service/history/workflow/mutable_state_impl.go:2511-2530, 2550-2566 @ v1.32.0`). So
   a reset run, open or closed, doesn't hold the ids of the signals that its reset copied
   or applied again (`service/history/workflow/mutable_state_rebuilder.go:517-522`;
   `service/history/ndc/workflow_resetter.go:954-969 @ v1.32.0`).
   For example, a client starts a workflow with request id `r1` and signals it twice
   with `r1`: the run's history holds one signal. This holds for
   `SignalWorkflowExecution`, for the signal of a signal-with-start on both endpoints,
   and for a run that an earlier release recorded. A closed run SHALL answer such a
   signal as it answers any new one, and SHALL answer a repeat of a signal that it took
   with success. A signal with an empty request id is never a repeat. THE answer SHALL
   take at most 21 reads for a run with 51,200 events, the most that a run can have. The
   exception is a repeat sent to a closed run whose id a later run of the workflow has
   used: it reads the closed run's history. IF the run is deleted before the answer is
   found, THEN the call SHALL answer as for a run that isn't there: `NOT_FOUND` for a
   signal, and the policies again for a signal-with-start
   (`common/persistence/execution_manager.go:474-481 @ v1.32.0`). The same SHALL hold for
   a cancellation, a termination, a pause, an unpause, an options update, a query, an
   update and its poll, a sticky reset and the calls on an activity, whichever of its reads
   the run is deleted before. An item of a batch that meets such a run SHALL count as complete, after
   one attempt (`service/worker/batcher/activities.go:962-984 @ v1.32.0`).
8. WHEN a cancellation, a pause, an unpause or a start that attaches to a running
   workflow carries a request id that the run holds for a request of another kind, such
   as a signal, THE run SHALL carry it out. The run's own state alone SHALL decide what
   is a repeat, as in `1.32.0`: a cancellation is one IF one was already requested; a
   pause is one IF the workflow is paused under the same id; an unpause of a workflow
   that isn't paused fails; and a start is answered as criterion 2 says IF the run
   records its id for a start or an update
   (`service/history/api/requestcancelworkflow/api.go:73-81`;
   `service/history/api/pauseworkflow/api.go:59-69`;
   `service/history/api/unpauseworkflow/api.go:59-61`;
   `service/history/api/startworkflow/api.go:338-359, 707-740 @ v1.32.0`). For example,
   a client signals a workflow with request id `r1` and then starts it with `r1`,
   `USE_EXISTING` and a completion callback: the callback is attached, and a retry of
   the start attaches it no second time. A client that uses one id for each pause and
   unpause pauses the workflow every time. A start that attaches its links but not its id
   leaves the run nothing to know it by, so each copy of it attaches them.
   Two copies of a start that attaches its id SHALL attach once, also when they arrive
   together, where `1.32.0` can attach both.
9. WHEN a `StartWorkflowExecution` or the start of an update-with-start loses the
   workflow's current run to another call, and criterion 2 gives it no answer, THE call
   SHALL apply its policies to the run that is current then. It SHALL do so for at most
   eight rounds in all, and SHALL then have started nothing and fail with `UNAVAILABLE`,
   which for an update-with-start is the start's error, beside an aborted update.
   `1.32.0` fails a `StartWorkflowExecution` with `UNAVAILABLE` at its first loss, and
   makes the call again: twice at each of the three levels that criterion 5 names
   (`service/history/handler.go:2281-2302 @ v1.32.0`). An update-with-start whose create
   the store refuses fails there at once, with `UNKNOWN`. The store's error stays inside
   the call's own, where the handler doesn't convert it and the retry doesn't recognise it
   (`service/history/api/multioperation/api.go:344-353, 399-418`;
   `common/util.go:356-374 @ v1.32.0`). `1.32.0` repeats the call only if the start's
   error is already `UNAVAILABLE`, for example when the run that it was to terminate
   closed first (`service/history/api/startworkflow/api.go:557-561 @ v1.32.0`).
   Tokeira deliberately treats both calls alike. The refused start has written nothing,
   so another round is safe, and `UNAVAILABLE` tells the caller that it can try again,
   which `UNKNOWN` doesn't. A `USE_EXISTING` start that attaches to a
   running workflow which closes first has lost it too, so the reuse policy decides
   (`service/history/api/startworkflow/api.go:728-730, 761-782 @ v1.32.0`). For example,
   a start with `USE_EXISTING` and `ALLOW_DUPLICATE` finds the workflow running, and the
   workflow completes before the start's id is attached: the start starts a new run.
10. WHEN a call updates an activity's options, pauses, unpauses or resets it, THE run
    SHALL keep no record of the call's request id, and the activity's own state SHALL
    decide what the call does. An options update and a reset are carried out each time. An
    unpause changes only a paused activity. A pause of a paused activity changes nothing IF
    it has the id of that pause, and fails otherwise
    (`service/history/api/updateactivityoptions/api.go:56-90`;
    `service/history/api/unpauseactivity/api.go:26-46, 103-124`;
    `service/history/api/resetactivity/api.go:31-81`;
    `service/history/workflow/activity.go:260-275 @ v1.32.0`). For example, a client that
    uses one id for all its calls resets an activity twice, and then signals the workflow
    with that id: both resets are carried out and the signal is delivered.

### Requirement 22: Reserved per-namespace task queues on the activity surfaces

**User Story:** As an operator, I want a workflow or a client unable to put an
activity on a task queue reserved for a per-namespace system worker, so that only
the system worker polls that queue.

A reserved queue is any name that begins `temporal-sys-per-ns-`, and
`temporal-sys-worker-controller-per-ns-tq` (`IsInternalPerNsTaskQueue`,
`common/primitives/task_queues.go:45-49 @ v1.32.0`).

#### Acceptance Criteria

1. WHEN a workflow task schedules an activity on a reserved queue and the run's own
   queue is not reserved, THE workflow task SHALL fail with
   `BAD_SCHEDULE_ACTIVITY_ATTRIBUTES` and the message `cannot use internal
   per-namespace task queue:<queue> (in parent component task queue: <run's queue>)`.
   The check SHALL come before the activity's other attribute checks, the retry
   policy and the timeouts among them, and before the duplicate activity id check
   (`ValidateAndNormalizeEmbeddedActivity`, `chasm/lib/activity/validator.go:54-67`;
   `service/history/api/command_attr_validator.go:117-127`;
   `CheckInternalPerNsTaskQueueAllowed`, `common/primitives/task_queues.go:57-72 @
   v1.32.0`). For example, a run on `orders` that schedules an activity on
   `temporal-sys-per-ns-tq` has its workflow task failed with `cannot use internal
   per-namespace task queue:temporal-sys-per-ns-tq (in parent component task queue:
   orders)`, as `TestActivityAPIBatchSecurityTestSuite/TestScheduleActivityOnPerNSTQ_Blocked`
   expects (`tests/activity_api_batch_security_test.go @ v1.32.0`). A run whose own
   queue is reserved may schedule an activity on a reserved queue.
2. WHEN `UpdateActivityOptions` leaves an activity on a reserved queue and the run's
   own queue is not reserved, THE call SHALL be refused with `INVALID_ARGUMENT` and
   the message of criterion 1, and SHALL change nothing
   (`adjustActivityOptions`, `service/history/api/updateactivityoptions/api.go:215,
   223-241 @ v1.32.0`). For example, an update of activity `a1`'s task queue to
   `temporal-sys-per-ns-tq` on a run on `orders` answers `INVALID_ARGUMENT` `cannot
   use internal per-namespace task queue:temporal-sys-per-ns-tq (in parent component
   task queue: orders)`.
3. WHEN `StartActivityExecution` names a reserved queue, THE call SHALL be refused
   with `INVALID_ARGUMENT` and `cannot use internal per-namespace task
   queue:<queue>`, with no parent named, before the activity's other checks and its
   input size (`ValidateAndNormalizeStandaloneActivity`,
   `chasm/lib/activity/validator.go:28-40 @ v1.32.0`). For example, a standalone
   activity on `temporal-sys-per-ns-tq` answers `INVALID_ARGUMENT` `cannot use
   internal per-namespace task queue:temporal-sys-per-ns-tq`.
4. A continue-as-new or a child workflow on a reserved queue SHALL fail the workflow
   task with `1.32.0`'s texts: `error validating ContinueAsNewWorkflowExecutionCommand
   TaskQueue: <refusal>. WorkflowType=<type> TaskQueue=<queue as protobuf text>` and
   `invalid TaskQueue on StartChildWorkflowExecutionCommand: <refusal>.
   WorkflowId=<id> WorkflowType=<type> Namespace=<namespace> TaskQueue=<queue as
   protobuf text>`, where the refusal is criterion 1's
   (`service/history/api/command_attr_validator.go:418-421, 543-546 @ v1.32.0`).

### Requirement 23: Resource-exhausted cause and scope headers

**User Story:** As an operator or client library, I want a resource-exhausted
answer to name its cause and scope in response headers, as `1.32.0` does, so that a
proxy or client can act on them without decoding the status.

#### Acceptance Criteria

1. WHEN a public `WorkflowService` or `OperatorService` call over gRPC answers
   `RESOURCE_EXHAUSTED` with a `ResourceExhaustedFailure` cause and scope, THE answer
   SHALL carry the response headers `x-resource-exhausted-cause` and
   `x-resource-exhausted-scope` in a header frame ahead of the status trailers.
   The values SHALL be the short names returned by the Go API's `String()`
   methods (`common/rpc/interceptor/frontend_service_error.go:16-20,40-50` and
   `service/frontend/fx.go:291 @ v1.32.0`, `enums/v1/failed_cause.pb.go:566-596,644-656`
   in `go.temporal.io/api` v1.63.5). For example, a start refused under load
   sends `x-resource-exhausted-cause: SystemOverloaded` and
   `x-resource-exhausted-scope: System`. An update over the in-flight limit sends
   `ConcurrentLimit` and `Namespace`.
2. A `RESOURCE_EXHAUSTED` answer without that detail, such as a transport's frame
   limit, SHALL carry neither header, and no other status SHALL carry them.
3. THE HTTP API SHALL send neither header: `1.32.0`'s HTTP error handler writes only
   the content type, the status code and the body
   (`service/frontend/http_api_server.go:290-317 @ v1.32.0`).

### Requirement 24: A task poll's wait after a discarded task

**User Story:** As a worker, I want a poll that is handed a task it cannot start to
wait again as long as a new poll would, so that its wait matches `1.32.0`'s.

#### Acceptance Criteria

1. WHEN a workflow or activity task poll is handed a task that the run's owner
   refuses as stale, THE poll SHALL discard it and wait again for the wait cap and a
   random cut computed afresh, ending one second before the caller's deadline, and
   SHALL answer empty at once when no more than that second remains
   (`pollTask`, `service/matching/matching_engine.go:75-82, 3036-3050`;
   `contextutil.WithDeadlineBuffer`, `common/contextutil/deadline.go:16-39 @ v1.32.0`).
   For example, a poll with a 70-second deadline that discards a task 40 seconds in
   waits up to 29 more seconds, not until the end of the wait it began with.

### Requirement 25: A worker reply is authorized before its task token is read

**User Story:** As an operator with a custom authorizer, I want a reply that names
its namespace to be authorized under the API the worker called, so that a denied
caller cannot learn whether the task token is valid.

The nine replies are `RecordActivityTaskHeartbeat`, `RespondActivityTaskCompleted`,
`RespondActivityTaskFailed`, `RespondActivityTaskCanceled`, `RespondWorkflowTaskCompleted`,
`RespondWorkflowTaskFailed`, `RespondQueryTaskCompleted`, `RespondNexusTaskCompleted`
and `RespondNexusTaskFailed`
(`common/rpc/interceptor/namespace_validator.go:139-200 @ v1.32.0`).

#### Acceptance Criteria

1. WHEN a reply names its namespace, THE edge SHALL check the name length,
   authenticate and authorize the caller, look up the supplied name, read the
   token, check its namespace and validate namespace state in that order
   (`service/frontend/fx.go:294-305`, `common/rpc/interceptor/redirection.go:259-275`,
   `common/rpc/interceptor/namespace.go:44-50` and
   `common/rpc/interceptor/namespace_validator.go:37-40,111-137,208-217,233-257,324-364 @ v1.32.0`).
   For example, a 1,001-byte name returns `INVALID_ARGUMENT` without a decision.
   A denied completion for `payments` returns `PERMISSION_DENIED`. If authorized
   and `payments` exists, unreadable bytes return `Error deserializing task token.`
   and an empty token returns `Task token not set on request.` An empty
   outer namespace ID in a standalone activity or Nexus token returns
   `Namespace not set on request.` An unknown ID returns `NOT_FOUND` for
   that ID. Only a known ID can produce a namespace mismatch
   (`common/rpc/interceptor/namespace_validator.go:35,324-364` and
   `common/namespace/nsregistry/registry.go:347-352,785-809,865-876 @ v1.32.0`).
2. WHEN the namespace is empty, THE edge SHALL read the token first and authorize
   against the namespace it identifies. An empty or unreadable token fails before
   authorization (`common/rpc/interceptor/namespace_validator.go:111-155,324-353 @ v1.32.0`).
3. WHEN an authorized reply names an unknown namespace, THE edge SHALL
   return `NOT_FOUND` for that name before reading the token. For example, an
   unknown `billing` returns `Namespace billing is not found.` with an empty,
   unreadable or valid token, including a token issued for `payments`
   (`common/rpc/interceptor/redirection.go:259-275,363-375` and
   `common/rpc/interceptor/namespace.go:44-50 @ v1.32.0`).
4. WHEN an oversized activity heartbeat, completion or cancellation becomes an
   activity failure, THE edge SHALL authorize the original API once before
   conversion. Temporal converts the request in the handler after authorization
   (`service/frontend/fx.go:294-305` and
   `service/frontend/workflow_handler.go:1463-1485,1663-1686,2079-2102 @ v1.32.0`).
5. WHEN a reply passes admission, THE edge SHALL authorize the called API once
   on that node, including when it looks up the owner and then handles the reply
   locally. A remote owner admits a forwarded reply independently. Authorization
   of commands targeting other namespaces is separate
   (`common/authorization/interceptor.go:179-182,362-413 @ v1.32.0`).

### Requirement 26: The cause of an oversized failure gets the full limit

**User Story:** As a worker author, I want to see the same failure text that
Temporal keeps, so I can diagnose a failed attempt from its recorded cause.

#### Acceptance Criteria

1. WHEN a workflow or standalone activity retries, THE runtime SHALL keep the
   failure unchanged if its protobuf encoding is at most 4 KiB. Above 4 KiB it
   SHALL store a server failure with message `Failure exceeds size limit.` and
   `non_retryable` false. Its cause gets all 4 KiB. For example, a failure
   containing only a 4,097-byte ASCII message keeps the first 4,096 bytes of
   that message in the cause. The server failure adds its own bytes
   (`service/history/workflow/mutable_state_impl.go:7111-7131`,
   `chasm/lib/activity/activity.go:1374-1378,1396-1410`,
   `common/dynamicconfig/constants.go:457-466` and `common/util.go:101 @ v1.32.0`).
2. WHEN a worker reports a workflow task or activity task failure, by token or
   by activity ID where supported, THE edge SHALL leave a failure of at most
   2 MiB unchanged. Above 2 MiB it SHALL use the same server message with
   `non_retryable` true and give the cause the full 512 KiB warning limit.
   For example, an application failure of type `Boom` with only a 3 MiB ASCII
   message keeps 524,272 message bytes in its cause
   (`service/frontend/workflow_handler.go:1285-1302,1859-1860,1884-1900,1985-1986,2010-2026`,
   `common/util.go:604-633` and `common/dynamicconfig/constants.go:387-396 @ v1.32.0`).
3. WHEN forming the cause, THE server SHALL keep application or server
   information with its `non_retryable` flag. It takes the application type
   first, then charges eight bytes for application information or four for
   server information. It takes the source, message and stack trace in order.
   Each string keeps the longest UTF-8 prefix that fits the remaining bytes.
   A nonempty prefix costs its byte length plus four. An empty prefix costs
   nothing. Zero or fewer bytes yield empty text. All other fields except the
   nested cause are dropped. For example, with two bytes left, a source of
   `😀` leaves both bytes for a message of `héllo`, which keeps `h`
   (`common/failure/failure.go:57-85` and `common/util/strings.go:9-19 @ v1.32.0`).
4. WHEN more than four bytes remain and a nested cause exists, THE server
   SHALL give it the remainder minus four and apply the same rule, down to
   twenty causes below the original failure. Four bytes leave no cause.
   Five bytes keep the cause with one byte for its text, even if it keeps
   no fields (`common/failure/failure.go:48-55,86-90 @ v1.32.0`).

### Requirement 27: Bound the search for a schedule's next time

**User Story:** As a schedule owner, I want a clear error when exclusions
prevent the scheduler from finding a next time, so I can fix the spec.

For example, a calendar that includes and excludes every second can be
created or supplied in an update. Asking for matching times in the next
hour returns an error. `TestMirroredIncludeExcludeSpec` and
`TestMirroredIncludeExcludeSpecOnUpdate` exercise both paths with a limit of
1,000 (`tests/schedule_test.go:5236-5312 @ v1.32.0`).

#### Acceptance Criteria

1. WHEN searching for one next time, THE scheduler SHALL count each distinct
   nominal time rejected by an exclusion once, before jitter, starting again
   after every accepted time. A second that no inclusion matches and a time
   beyond the spec's inclusive end do not count
   (`service/worker/scheduler/spec.go:295-340,344-385 @ v1.32.0`).
2. WHEN the count reaches 86,400, THE search SHALL flag a warning and continue.
   WHEN it reaches 1,209,600, THE search SHALL stop before another candidate.
   WHERE the conformance build has a `scheduler.specMaxIterations` override,
   THE search SHALL use that integer as the hard limit, with a nonpositive
   value disabling it. Production uses the two constants
   (`common/dynamicconfig/constants.go:3517-3530` and
   `service/worker/scheduler/spec.go:304-324 @ v1.32.0`).
3. IF any next-time search hits the hard limit, THEN `ListScheduleMatchingTimes`
   SHALL answer `INVALID_ARGUMENT` with “the schedule calendar specification has
   too many exclusions. Please modify the specification.” and no partial list.
   THE query SHALL search strictly after the start, test its inclusive end
   after each search, and stop after 1,000 results
   (`chasm/lib/scheduler/scheduler.go:107,811-825`,
   `service/worker/scheduler/workflow.go:94,1173-1189` and
   `service/worker/scheduler/spec.go:60-61 @ v1.32.0`).
4. WHEN a running schedule hits the hard limit, THE scheduler SHALL keep
   actions already found and stop automatic searches until the schedule is
   updated. Ordinary idle retention applies. THE schedule SHALL remain
   editable, with its pause flag and notes unchanged. WHEN `UpdateSchedule`
   succeeds, THE scheduler SHALL search again on the next tick even if the
   spec is unchanged. A pause or unpause through `PatchSchedule` preserves
   the stop (`service/worker/scheduler/workflow.go:426-430,508-517,593-596,611-628,995-1011,1679-1691 @ v1.32.0`).
5. WHEN describe searches for future actions, THE response SHALL include only
   times found before the limit, empty if the first search fails, with no
   invalid-schedule error (`chasm/lib/scheduler/generator.go:98-114` and
   `chasm/lib/scheduler/scheduler.go:723-739 @ v1.32.0`).
6. WHEN a search for the next scheduled or backfill action reaches a
   threshold, THE scheduler SHALL report one outcome for that search.
   A hard stop increments `schedule_compute_limit_exceeded` only. A search
   that reaches the warning threshold and finishes without a hard stop
   increments `schedule_compute_limit_warning`, even at the end of the spec.
   Each increment carries `namespace` and `scheduler_backend=legacy` and
   produces one warning log with the namespace and schedule ID. Repeated
   ticks and overlapping backfills count a resolved time at most once until
   the schedule is updated. A full update lets that time warn again.
   Patches preserve the record of warnings
   (`service/worker/scheduler/workflow.go:426-430,465-518,995-1011 @ v1.32.0`).
   Listing matching times and previewing future actions emit neither
   logs nor counters. For example, two searches that warn before a
   third hits the limit produce two warnings and one exceeded count
   (`service/worker/scheduler/workflow.go:246-250,578-596,611-628,1107-1125,1152-1155,1173-1189`
   and `common/metrics/metric_defs.go:627-629,1550-1557 @ v1.32.0`).

### Requirement 28: Workflow timeouts in history, Describe and across runs

**User Story:** As a workflow author, I want history and Describe to agree
on the timeouts for direct and scheduled starts, children, retries, cron
runs and continue-as-new so that I can tell which limits apply to each run.
For example, a scheduled start with a zero execution timeout and no run
timeout shows only the execution timeout, even on a retry.

#### Acceptance Criteria

1. WHEN a workflow continues as new, THE runtime SHALL use the command's
   `workflow_run_timeout` if nonzero and the current run's timeout otherwise
   (`service/history/api/command_attr_validator.go:435-437 @ v1.32.0`).
2. WHEN the chain has an execution timeout, THE runtime SHALL use it as the
   run timeout if the selected run timeout is zero or exceeds it. With both
   unset the run has no deadline
   (`service/history/api/create_workflow_util.go:362-374 @ v1.32.0`).
3. WHEN the command omits `workflow_task_timeout` or sets it to zero, THE
   runtime SHALL select the current run's default workflow task timeout,
   falling back to 10 seconds if that too is zero
   (`service/history/api/command_attr_validator.go:439-445`,
   `service/history/api/create_workflow_util.go:384-386`,
   `common/dynamicconfig/constants.go:2733-2736`,
   `common/primitives/constants.go:15-16` and `common/debug/not_debug.go:8 @ v1.32.0`).
4. THE runtime SHALL cap the explicit or inherited workflow task timeout at
   120 seconds and at the resolved run timeout when it is positive
   (`service/history/api/create_workflow_util.go:28-29,388-394 @ v1.32.0`).
5. WHEN the workflow continues as new, THE continued-as-new event and the
   next run's started event SHALL record the same resolved timeouts. The
   run deadline includes the first task delay and respects the chain deadline
   (`service/history/historybuilder/event_factory.go:54-57,489-491` and
   `service/history/workflow/mutable_state_impl.go:2744-2746,3070-3084 @ v1.32.0`).
6. WHEN reading recorded history, THE successor builder and replay SHALL
   use the recorded timeouts unchanged except for the zero run timeout
   that validation always supplies on an unlimited child or continue-as-new
   start (`service/history/api/command_attr_validator.go:443,551 @ v1.32.0`).
   For example, if an older unlimited child start omits the run field,
   a retry records zero. This creates no deadline.
7. WHEN a continue-as-new or child command has no run or execution limit,
   THE edge SHALL render a present zero run timeout on the command event and
   the new run's started event. For example, history JSON contains
   `"workflowRunTimeout":"0s"` and protobuf contains an empty duration
   message (`service/history/api/command_attr_validator.go:435-445,551-553 @ v1.32.0`).
8. WHEN a fresh start omits both limits, THE edge SHALL omit both fields,
   including on a retry or cron run that copies this start. An execution
   limit alone supplies the run limit. THE edge SHALL keep the resolved
   workflow task timeout present, including on the scheduled task
   (`service/history/api/create_workflow_util.go:328-354,368-394`,
   `service/history/workflow/retry.go:180-189,251-253` and
   `service/history/workflow/workflow_task_state_machine.go:353-369 @ v1.32.0`).
9. WHEN a fresh start, scheduled start or child command specifies a run
   limit or an execution limit, THE server SHALL use the smallest positive
   duration as the run limit. A zero or missing limit is unlimited.
   For example, a 90-second run with a 30-second execution limit records
   30 seconds for each. Two zero limits create no deadline
   (`service/history/api/create_workflow_util.go:333-338,363-374` and
   `service/history/api/command_attr_validator.go:551-553 @ v1.32.0`).
10. WHEN a schedule fires, THE server SHALL resolve timeouts for that start
    without changing the action returned by `DescribeSchedule`. For example,
    the action still shows the requested 90-second run limit
    (`service/worker/scheduler/workflow.go:1152-1162,1513-1521 @ v1.32.0`).
11. WHEN a fresh start, signal-with-start or schedule supplies a zero
    execution or run timeout, THE started event SHALL retain each supplied
    zero independently unless a positive execution limit supplies the run
    timeout. For example, a zero execution timeout alone gives
    `"workflowExecutionTimeout":"0s"` and no `workflowRunTimeout`
    (`service/history/api/create_workflow_util.go:333-344,363-374`,
    `service/history/api/signalwithstartworkflow/api.go:65`,
    `service/worker/scheduler/workflow.go:1513-1521` and
    `service/history/historybuilder/event_factory.go:55-57 @ v1.32.0`).
12. WHEN a run retries or starts the next cron run, THE successor SHALL
    copy the preceding start's execution and run fields, including omission
    and zero. For example, a retry of an unlimited continue-as-new run
    shows `"workflowRunTimeout":"0s"`
    (`service/history/workflow/retry.go:189,251-253` and
    `service/history/workflow/mutable_state_impl.go:3002-3004 @ v1.32.0`).
13. WHEN a workflow continues as new, THE successor SHALL preserve the
    execution timeout from the preceding start, including an explicit
    zero or an omitted field
    (`service/history/workflow/mutable_state_impl.go:2653,2744-2746 @ v1.32.0`).
14. WHEN a worker starts a child, THE initiation and child start SHALL
    preserve the child's execution timeout independently of its run
    timeout. For example, a zero execution timeout and no run timeout
    give two zero fields on both events
    (`service/history/api/command_attr_validator.go:551-553`,
    `service/history/historybuilder/event_factory.go:862-864` and
    `service/history/transfer_queue_active_task_executor.go:1704-1706 @ v1.32.0`).
15. WHEN a run starts or its history is replayed, THE server SHALL create
    deadlines only for positive limits. For example, two zeros on a
    scheduled start produce two empty protobuf duration messages and
    no entry in the workflow timeout scanner
    (`common/util.go:585-588` and
    `service/history/workflow/mutable_state_impl.go:3070-3084 @ v1.32.0`).
16. WHEN a client describes a workflow execution, THE server SHALL return
    the execution and run timeouts in `executionConfig` exactly as they
    appear in the selected run's started event. For example, a fresh
    start that omits both fields shows neither, while its unlimited
    continue-as-new successor shows only `"workflowRunTimeout":"0s"`
    (`service/history/workflow/mutable_state_impl.go:3002-3003`,
    `service/history/api/describeworkflow/api.go:105-115` and
    `service/frontend/workflow_handler.go:3337-3339 @ v1.32.0`).
17. WHEN a workflow starts with a positive execution timeout, THE
    started event SHALL record the start instant plus the timeout rounded
    to the nearest millisecond, with ties rounded up. For example, a
    30-second timeout starting at 0.0005 seconds expires at 30.001 seconds
    even with a five-second first task delay. A child uses its own start
    and timeout (`common/util.go:585-597`,
    `service/history/transfer_queue_active_task_executor.go:1704-1706,1722-1738`
    and `service/history/historybuilder/event_factory.go:55-68 @ v1.32.0`).
18. WHEN an execution continues as new, retries or starts its next cron run,
    THE new started event SHALL carry the live execution deadline unchanged.
    For example, a retry at second 10 of a chain expiring at second 60
    still expires at second 60
    (`service/history/workflow/mutable_state_impl.go:2800-2803` and
    `service/history/workflow/retry.go:305-316 @ v1.32.0`).
19. WHEN any history or workflow task response includes the started event,
    THE serializer SHALL return its recorded execution expiration in
    field 19 and omit the field if absent. For example, a query poll for
    an unlimited execution or a start encoded without a deadline omits it
    (`proto/upstream/temporal/api/history/v1/message.proto:69`).
20. WHEN a client describes a run, THE server SHALL return its live
    execution deadline if finite and its run deadline in
    `workflowExtendedInfo`. The run deadline is the earlier of the
    execution deadline and the run start plus run timeout and first task
    delay. For example, a run starting at second 10 with a 45-second
    timeout and ten seconds of delay expires at second 60 if the execution
    ends then. An unlimited run has a present timestamp at the start of
    year 1 UTC and an unlimited execution has no timestamp
    (`service/history/workflow/mutable_state_impl.go:3061-3084` and
    `service/history/api/describeworkflow/api.go:145-146 @ v1.32.0`).
21. WHEN a workflow resets, THE new run SHALL keep the copied event's
    deadline and refresh both live windows from the reset clock, with the
    execution cap, without rounding or adding the copied delay. For
    example, resetting a retry at second 20 of a 60-second chain started
    at second 0 leaves 60 in history and gives 80 in Describe, even if
    both earlier runs are deleted
    (`service/history/ndc/workflow_resetter.go:316-324,683-695`,
    `service/history/ndc/resetter.go:107-134,212-214` and
    `service/history/workflow/mutable_state_impl.go:9081-9097 @ v1.32.0`).
22. WHEN a client describes a run, THE server SHALL return the time of
    that run's first history event in `workflowExtendedInfo.originalStartTime`.
    For example, if a run starts at second 0 and retries at second 10,
    Describe returns 10 for the retry. A reset of the retry at second 20
    also returns 10 because it copies the retry's start event
    (`proto/upstream/temporal/api/workflow/v1/message.proto:124`,
    `service/history/api/describeworkflow/api.go:101,147` and
    `service/history/workflow/mutable_state_impl.go:1956-1980 @ v1.32.0`).

### Requirement 29: Workflow details, client starts and namespace reads

**User Story:** As a workflow operator, I want to see when the current
activity attempt is due and which run a reset created. For example, a
retry scheduled for second 12 can still expire at second 30, measured
from the first attempt at second 0.

#### Acceptance Criteria

1. WHEN an activity is pending, Describe SHALL give the current attempt's
   schedule time, including during backoff. A pause keeps that time
   until the activity is rescheduled.
2. WHEN the scheduled event carries a retry policy and a positive
   schedule-to-close timeout, Describe SHALL return the event time plus
   that timeout as the retry expiration. Otherwise it SHALL omit the
   expiration. Describe SHALL read no activity history for these values
   (`service/history/workflow/activity.go:147-153` and
   `service/history/workflow/mutable_state_impl.go:4274-4286 @ v1.32.0`).
3. WHEN an activity has a priority, Describe SHALL return it both on the
   pending activity and inside its options. Without one, both fields
   SHALL be absent.
4. WHEN a reset creates a run, Describe SHALL return that run's start
   time as `last_reset_time`. A second reset has its own time. Ordinary
   starts and continue-as-new, retry and cron successors SHALL omit it.
5. WHEN a direct start or a start with an update includes `continued_failure`
   or `last_completion_result`, history and the first workflow task SHALL
   preserve each supplied field. Neither counts against the input and
   memo size limit. Signal-with-start supplies neither field.
6. WHEN a client describes a namespace by name or ID with weak consistency,
   the server SHALL use only the local namespace registry. A miss returns
   `NOT_FOUND`. A normal read can fetch a miss from persistence.
7. WHEN a caller supplies both keys, the server SHALL return
   `INVALID_ARGUMENT` after authorization. The consistency flag SHALL
   preserve the namespace used for authorization.
8. WHEN a client polls for a Nexus task, the server SHALL require the
   ordinary poll deadline and permit even with a forwarding header.
9. WHEN either stored workflow limit is zero, the scanner SHALL ignore
   that limit. For example, a zero run limit and a finite execution
   limit leave only the execution deadline in force.
10. WHEN the execution deadline is available, the timeout scanner and
    both retry checks SHALL use the same expiration as Describe. A retry
    may start exactly at the deadline.
11. WHEN an activity retries, pauses, resumes, changes or restores options,
    or survives a workflow reset, the server SHALL preserve its original
    retry expiration, including absence. For example, extending a timeout
    from 30 to 60 seconds leaves a retry at second 31 outside the window.
12. WHEN evaluating backoff for an unpaused activity, the server SHALL
    reject a retry strictly after the original expiration. The
    schedule-to-close timer SHALL use the current timeout. For example,
    shortening 60 seconds to 30 permits a retry at second 60 if the timer
    has not already resolved the activity
    (`service/history/workflow/mutable_state_impl.go:6804-6841`,
    `service/history/workflow/retry.go:108-111` and
    `service/history/workflow/timer_sequence.go:334-363 @ v1.32.0`).
13. WHEN a caller supplies neither name nor ID to DescribeNamespace, the
    server SHALL authorize the call first. IF authorized, the server SHALL
    return `INVALID_ARGUMENT` with `Namespace not set on request.` in
    both consistency modes.
14. WHEN ResetActivity restores original options, it SHALL restore the
    initial interval, maximum interval, backoff coefficient and maximum
    attempts while keeping the current non-retryable error types.
15. WHEN a workflow task schedules an activity without specifying a retry
    policy, the server SHALL record the default policy on that activity.
16. IF a stored activity has no retry policy, THEN a failure or timeout
    SHALL end the activity with `RETRY_STATE_RETRY_POLICY_NOT_SET` even
    if the workflow has a retry policy.

17. WHEN UpdateActivityOptions restores or replaces a policy, THE server
    SHALL copy only the four numeric fields into an existing policy. It
    SHALL keep current exclusions and leave retries disabled when the
    activity has no policy.
18. WHEN the mask names a child of `retry_policy`, THE server SHALL validate
    the merged policy and apply only the selected numeric fields. THE
    response SHALL include the merged options, including exclusions only
    from a whole replacement or the original schedule on restore
    (`common/activityoptions/merge.go:77-122` and
    `service/history/api/updateactivityoptions/api.go:186-212,288-291,321,359-382 @ v1.32.0`).

### Requirement 30: Hold deliveries to an unavailable destination

**User Story** As an operator, I want repeated destination failures to pause
delivery so that other endpoints keep receiving work and I can see which
Nexus calls are waiting.

#### Acceptance Criteria

1. WHEN a destination has six consecutive failures on this host, THE
   runtime SHALL withhold calls for 60 seconds. A success clears the
   streak. Time alone SHALL NOT clear it.
2. WHEN that interval has elapsed, THE runtime SHALL admit one probe.
   Success SHALL close the breaker and failure SHALL reopen it for 60
   seconds. A lost probe SHALL release admission. Outcomes from a prior
   state or an evicted entry SHALL have no effect.
3. THE runtime SHALL separate namespaces and distinguish starts, cancellations
   and callbacks. Starts and cancellations use the endpoint name. Callback
   URLs with the same scheme and host share a destination.
4. WHEN a call fails, THE runtime SHALL count the failure according to
   `components/nexusoperations/executors.go:1023-1047` or
   `chasm/lib/callback/invocable_outbound.go:31-36 @ v1.32.0`.
5. WHILE a delivery is withheld, THE runtime SHALL leave its attempt,
   failure, backoff and history unchanged and keep operation deadlines
   active. THE runtime SHALL count refusals without labeling callback hosts.
6. WHILE a known operation waits, THE driver SHALL skip it before taking
   a slot or reading the run. THE runtime SHALL bound destination memory,
   admit new publications independently of the scan and resume held work
   in bounded steps. IF a destination fills the available slots, THEN
   the driver SHALL still admit eligible work for other destinations
   within its usual scan and concurrency limits.
7. WHEN a scheduled Nexus start or cancellation has an open or half-open
   local breaker, Describe SHALL show `BLOCKED` and
   `The circuit breaker is open.` Otherwise the stored state SHALL apply.
   A scheduled callback SHALL remain `SCHEDULED` with no reason.

## Iteration and Feedback Notes

- Replays on 2026-09-15 against the campaign head reproduced the baseline exactly for
  every D6 suite; the signatures are in `design.md` § Replay signatures.
- Brief B expected the reset-with-options leaves to fail at setup on an internal
  matching RPC; the replay shows the fork's matching adapter already bridges it and the
  leaves fail on the deprecated describe fields and the missing batch post-reset
  options. Requirement 16.4–16.5 follow the replay.
- All seven pause tests shared with `1.31.0` run with the gate on. Only
  `TestPauseWorkflowExecutionRequestValidation` and
  `TestUnpauseWorkflowExecutionRequestValidation` check the validation order in
  Requirement 10. Requirement 11.4 leaves fixes to the paused path outside
  this campaign. The five tests that exercise it are
  `TestPauseUnpauseWorkflowExecution`, `TestPauseWorkflowAndActivity`,
  `TestUnpauseWorkflowKeepsActivityPaused`, `TestQueryWorkflowWhenPaused` and
  `TestPauseWorkflowExecutionAlreadyPaused`.
