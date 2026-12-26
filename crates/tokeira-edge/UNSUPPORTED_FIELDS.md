# Unsupported Temporal fields

These are differences in the [public API](../../proto/upstream/temporal/api)
when compared with Temporal server v1.32.0 under its default settings.
The tables cover fields that change a request's outcome or a response's
contents. They omit fields that both servers ignore or reject.

## Batch reset

| Field | Tokeira | Temporal server |
|---|---|---|
| `BatchOperationReset.options.build_id` | Finds a build that began in the targeted run. | Also finds one that began in an earlier run and was carried over when the workflow continued as new, and then resets that run, unless `current_run_only` is set (`service/worker/batcher/activities.go:1156-1186`, `service/history/workflow/mutable_state_impl.go:3095-3099 @ v1.32.0`). |
