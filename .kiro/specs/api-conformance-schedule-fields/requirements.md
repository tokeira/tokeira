# Requirements Document

## Introduction

This spec completes field-level conformance for schedule RPCs: create, describe, update, patch, list matching times, delete, list, and count. It covers timezone data, calendar and cron strings, and the action. The Schedule Field Policy below has a row for each.

## Glossary

- **Schedule transport:** The upstream schedule request/response proto model.
- **Structured calendar:** Tokeira's normalized schedule representation after parsing calendar and cron inputs.
- **Schedule action metadata:** Headers and user metadata, which are applied when a schedule starts a workflow, and the versioning override, which is only described.

## Target State

`Implemented`. Schedule lifecycle RPCs preserve authored schedule fields,
timezone data, action headers, user metadata, and versioning override through
storage and describe responses. Headers and user metadata also reach the
workflow start.

## Evidence From Current Code

- Proto messages inspected: `CreateScheduleRequest`, `DescribeScheduleResponse`, `UpdateScheduleRequest`, `PatchScheduleRequest`, `ListScheduleMatchingTimesRequest`, `ListSchedulesRequest`, `CountSchedulesRequest`.
- Current handlers: schedule methods in `crates/tokeira-edge/src/grpc/workflow_service.rs`.
- Existing translation/runtime: `crates/tokeira-edge/src/translate/schedule.rs`, `crates/tokeira-runtime/src/schedule.rs`.
- Unsupported fields: `crates/tokeira-edge/UNSUPPORTED_FIELDS.md` has no entry for schedules.

## Schedule Field Policy

| Field group | Current state | Target policy | Error if invalid | Storage/firing impact |
|---|---|---|---|---|
| Schedule id, namespace, action, policies | Partial | Preserve existing behavior | validation errors | Schedule state |
| `ScheduleSpec.timezone_data` | Stored and described | Preserve authored bytes, return them on describe and leave them out of a list | validation errors | Schedule state |
| Original calendar/cron strings | Normalized | Store authored form plus normalized form | n/a | Describe/list round trip |
| `NewWorkflowExecutionInfo.header` | Not supported | Thread into scheduled workflow start | validation errors | Scheduled start history |
| `NewWorkflowExecutionInfo.user_metadata` | Not supported | Thread into scheduled workflow start | validation errors | Start history/describe |
| `NewWorkflowExecutionInfo.versioning_override` | Stored and described | Return on describe, leave out of the start | n/a, never checked | Schedule state |
| `NewWorkflowExecutionInfo.retry_policy` | Stored, described and applied | Return on describe as sent, fill in and check for each start | the start fails | Schedule state, scheduled start |
| `NewWorkflowExecutionInfo.task_queue` kind and normal name, `workflow_id_reuse_policy`, and fields sent empty | Stored and described | Return on describe as sent | validation errors | Schedule state |

## Requirements

### Requirement 1: Schedule Spec Round Trip

**User Story:** As an operator, I want schedule describe/list responses to preserve authored schedule fields, so that editing a schedule does not lose user intent.

#### Acceptance Criteria

1. WHEN a schedule is created with `timezone_data`, THE system SHALL preserve the authored bytes in schedule state and return them on describe. A list SHALL leave them out (`service/worker/scheduler/workflow.go:1201-1203 @ v1.32.0`).
2. WHEN a schedule is created with calendar or cron strings, THE describe/list response SHALL round-trip the authored representation or explicitly document normalized output.
3. WHEN structured calendar fields are stored, THE response SHALL remain semantically equivalent to the input.
4. An update SHALL replace the spec, the action, the policies and the state as a whole, so that a field it leaves out is unset afterwards (`service/worker/scheduler/workflow.go:995-1010 @ v1.32.0`). For example, an update without a jitter removes the jitter. A patch SHALL leave all four as they are, except that a pause or an unpause sets the state's `paused` and `notes` (`service/worker/scheduler/workflow.go:465-518 @ v1.32.0`).

### Requirement 2: Schedule Action Metadata

**User Story:** As an SDK user, I want scheduled workflow starts to carry the same metadata as direct starts, so that scheduled executions behave consistently.

#### Acceptance Criteria

1. WHEN `NewWorkflowExecutionInfo.header` is supplied, THE schedule action SHALL store it and pass it to the internal workflow start when the schedule fires.
2. WHEN `user_metadata` is supplied, THE schedule action SHALL store it and pass it to the internal workflow start when the schedule fires.
3. WHEN `versioning_override` is supplied, THE schedule action SHALL store it unchecked and describe SHALL return it. The workflow start SHALL not have it (`service/worker/scheduler/workflow.go:1152-1159,1514-1533 @ v1.32.0`).
4. Header, user metadata, and versioning override SHALL survive a patch and a process restart. An update SHALL replace all three.
5. Describe SHALL return the rest of the action as it was sent too, and keep a field that was left out apart from one that was sent empty. Three things are filled in or changed: a task queue without a kind gets the normal one, a search attribute without a type gets the type it is registered with, and a timeout of more than 100 years becomes 100 years (`common/tqid/task_queue_validator.go:87-98`, `service/frontend/workflow_handler.go:3929-3984,4562-4626` and `service/worker/scheduler/workflow.go:1152-1163 @ v1.32.0`).
6. Create and update SHALL accept any `retry_policy`. An invalid one SHALL make each start fail, unless it allows a single attempt (`service/frontend/workflow_handler.go:625,3929-3984` and `common/retrypolicy/retry_policy.go:101-140 @ v1.32.0`). An interval whose seconds and nanoseconds have different signs is invalid, unless they add up to nothing, which each start fills in before it checks (`common/primitives/timestamp/duration.go:67-80` and `common/retrypolicy/retry_policy.go:84-98 @ v1.32.0`). A start that fails for its policy SHALL be logged and not tried again. Describe SHALL show no action for it, and the schedule SHALL go on with its next time (`service/worker/scheduler/workflow.go:1413-1430 @ v1.32.0`).
   - Example: an action has an initial interval of 100,000,000 seconds and no maximum. The default maximum is 100 times that, which overflows signed 64-bit nanoseconds and becomes negative. Each start fails, as a direct start with this policy does.

### Requirement 3: Existing Schedule RPC Semantics

**User Story:** As an operator, I want current schedule lifecycle behavior preserved while fields become complete.

#### Acceptance Criteria

1. Create SHALL reject duplicate schedule ids.
2. Describe/Delete/Patch/Update SHALL return `NOT_FOUND` for missing schedules.
3. List SHALL honor namespace and pagination behavior already implemented.
4. Count SHALL count schedules in the requested namespace.
5. List matching times SHALL use the same schedule spec as describe/update.
