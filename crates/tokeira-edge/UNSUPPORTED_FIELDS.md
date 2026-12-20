# Unsupported Temporal fields

These are differences in the [public API](../../proto/upstream/temporal/api)
when compared with Temporal server v1.32.0 under its default settings.
The tables cover fields that change a request's outcome or a response's
contents. They omit fields that both servers ignore or reject.

## Workflow start and namespace lookup

| Field | Tokeira | Temporal server |
|---|---|---|
| `StartWorkflowExecutionRequest.continued_failure`, `last_completion_result` | Rejects either field on a client start. | Passes both values to the started event (`common/util.go:567-578` and `service/history/historybuilder/event_factory.go:64-66 @ v1.32.0`). |
| `DescribeNamespaceRequest.weak_consistency` | Uses the metadata read path for both values. A name takes precedence over an ID. | With the flag set, reads the registry without fetching misses from persistence. Supplying both name and ID fails with `INVALID_ARGUMENT` (`service/frontend/namespace_handler.go:325-335,350-365 @ v1.32.0`). |

## Schedules

Both servers return a canonical schedule. For example, an ordinary five-field
cron expression becomes a structured calendar, and the original string is
absent (`service/frontend/workflow_handler.go:6935-6942` and
`service/worker/scheduler/spec.go:143-155,168-187 @ v1.32.0`).

| Field | Tokeira | Temporal server |
|---|---|---|
| `ScheduleSpec.timezone_data` | Uses the zone name and discards embedded zone data. The workspace already includes `jiff`. Reading the bytes with `TimeZone::tzif` needs only a dependency from `tokeira-runtime` to `jiff`. | Loads the embedded definition and keeps it on describe. The list view clears it (`service/worker/scheduler/spec.go:273-274` and `service/worker/scheduler/workflow.go:1152-1159,1203 @ v1.32.0`). |
| `ScheduleSpec.calendar`, `cron_string` | Emits an explicit year range for an unrestricted year. The parser accepts some invalid ranges and lacks cron time zone prefixes, `@every` and `@midnight`. | Represents all years with an empty range list, validates ranges, extracts the zone, converts `@every` to an interval and accepts `@midnight` as daily (`service/worker/scheduler/calendar.go:241-269,334-336,410-417,453-469 @ v1.32.0`). |
| `NewWorkflowExecutionInfo.versioning_override` | Rejects an action with an override. | Accepts the action and returns it on describe. The generated start request omits the override (`service/frontend/workflow_handler.go:3928-3984`, `service/worker/scheduler/workflow.go:1152-1159,1514-1533` and `chasm/lib/scheduler/invoker_tasks.go:673-696 @ v1.32.0`). |

## DescribeWorkflowExecutionResponse

| Field | Tokeira | Temporal server |
|---|---|---|
| `pending_activities[].scheduled_time` | Returns the original schedule time during retries. | Returns the current attempt's schedule time (`service/history/workflow/activity.go:67-71,147 @ v1.32.0`). |
| `pending_activities[].expiration_time` | Omits the timestamp. | Reports retry expiration for a retry policy with a positive schedule-to-close timeout (`service/history/workflow/mutable_state_impl.go:4274-4286` and `service/history/workflow/activity.go:150-152 @ v1.32.0`). |
| `pending_activities[].priority` | Returns priority only inside `activity_options`. | Sets both fields from the activity priority (`service/history/workflow/activity.go:100-105,199-209 @ v1.32.0`). |
| `callbacks[]`, `pending_nexus_operations[]` and their `cancellation_info` — `state` and `blocked_reason` | Reports delivery and retry state without a circuit breaker check. The reason stays empty. | When a scheduled delivery's circuit breaker is outside the closed state, reports `BLOCKED` and `The circuit breaker is open.` (`service/history/api/describeworkflow/api.go:424-434,724-734,784-795 @ v1.32.0`). |
| `workflow_extended_info.last_reset_time` | Omits the timestamp. | Returns the execution state's start time on a reset run (`service/history/api/describeworkflow/api.go:163-165` and `service/history/workflow/mutable_state_impl.go:1110-1113 @ v1.32.0`). |

## Batch reset

| Field | Tokeira | Temporal server |
|---|---|---|
| `BatchOperationReset.options.current_run_only` | Selects a build ID's event in the targeted run without retaining the flag or switching runs. | For a build ID reset point on another run, fails the item when the flag is true and selects the point's run otherwise (`service/worker/batcher/activities.go:1068,1171-1183 @ v1.32.0`). |
