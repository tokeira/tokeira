# Unsupported Temporal fields

These are differences in the [public API](../../proto/upstream/temporal/api)
when compared with Temporal server v1.32.0 under its default settings.
The tables cover fields that change a request's outcome or a response's
contents. They omit fields that both servers ignore or reject.

## Schedules

Both servers return a canonical schedule. For example, an ordinary five-field
cron expression becomes a structured calendar, and the original string is
absent (`service/frontend/workflow_handler.go:6935-6942` and
`service/worker/scheduler/spec.go:143-155,168-187 @ v1.32.0`).

| Field | Tokeira | Temporal server |
|---|---|---|
| `ScheduleSpec.calendar`, `cron_string` | Emits an explicit year range for an unrestricted year. The parser accepts some invalid ranges and lacks cron time zone prefixes, `@every` and `@midnight`. | Represents all years with an empty range list, validates ranges, extracts the zone, converts `@every` to an interval and accepts `@midnight` as daily (`service/worker/scheduler/calendar.go:241-269,334-336,410-417,453-469 @ v1.32.0`). |
| `NewWorkflowExecutionInfo.versioning_override` | Rejects an action with an override. | Accepts the action and returns it on describe. The generated start request omits the override (`service/frontend/workflow_handler.go:3928-3984`, `service/worker/scheduler/workflow.go:1152-1159,1514-1533` and `chasm/lib/scheduler/invoker_tasks.go:673-696 @ v1.32.0`). |

## Batch reset

| Field | Tokeira | Temporal server |
|---|---|---|
| `BatchOperationReset.options.build_id` | Finds a build that began in the targeted run. | Also finds one that began in an earlier run and was carried over when the workflow continued as new, and then resets that run, unless `current_run_only` is set (`service/worker/batcher/activities.go:1156-1186`, `service/history/workflow/mutable_state_impl.go:3095-3099 @ v1.32.0`). |
