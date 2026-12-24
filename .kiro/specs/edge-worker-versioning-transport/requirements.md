# Worker versioning transport requirements

## Introduction

Tokeira answers the deprecated Worker Versioning APIs as Temporal v1.32.0
does with its default settings. For example, an authorized request to
commit a build ID in an active namespace gets `PERMISSION_DENIED` for
either value of `force`. It cannot change how tasks are routed.

The **data gate** controls the version set and reachability APIs. The
**rules gate** controls the assignment and redirect rule APIs. Both default
to false (`common/dynamicconfig/constants.go:1159-1173 @ v1.32.0`).
[Worker Deployments](../worker-deployments/design.md) owns deployment
registration, routing and the use of recent pollers in Version deletion.

## Request and response contract

The request fields come from
`proto/upstream/temporal/api/workflowservice/v1/request_response.proto:1154-1174,1571-1800,2473-2486,2525-2555,2885-2910`.
For every refusal below the edge uses the method and namespace for
admission. Other fields cannot change the handler's answer. None of
these refusals writes state.

| Methods | Fields after admission | Handler response |
|---|---|---|
| `UpdateWorkerBuildIdCompatibility`, `GetWorkerBuildIdCompatibility` | Task queue, operation and set limit | `PERMISSION_DENIED` with the v0.1 message |
| `UpdateWorkerVersioningRules`, `GetWorkerVersioningRules` | Task queue, conflict token and every operation, including `commit_build_id` | `PERMISSION_DENIED` with the v0.2 message |
| `GetWorkerTaskReachability` | Build IDs, task queues and reachability selection | `PERMISSION_DENIED` with the v0.2 message |
| `DescribeDeployment`, `GetCurrentDeployment`, `ListDeployments`, `GetDeploymentReachability`, `SetCurrentDeployment` | All deployment selectors, pagination and update fields | `UNIMPLEMENTED` with the deprecation message |

## Requirements

### Requirement 1. Admission and disabled APIs

**User story.** As an SDK user, I want the same status and failure
details as the default Temporal frontend so that my client can handle
an unavailable operation consistently.

1. WHEN a request fails common authorization or namespace checks, THE
   edge SHALL return that error before any handler refusal
   (`service/frontend/fx.go:294-305 @ v1.32.0`).
2. WHEN admission succeeds, THE edge SHALL return the response in the
   table before validating a queue, operation or conflict token
   (`service/frontend/workflow_handler.go:3982-4009,5522-5534,5564-5577,5597-5609,5637-5650,5676-5689 @ v1.32.0`).
3. WHEN either versioning gate refuses a request, THE edge SHALL include
   one `PermissionDeniedFailure` with an empty reason
   (`service/frontend/errors.go:112-113 @ v1.32.0` and
   `serviceerror/permission_denied.go:41-52` in API v1.63.5).
4. THE edge SHALL leave assignment, dispatch and poller observations
   unchanged by these requests.

### Requirement 2. Worker shutdown

**User story.** As a worker operator, I want to stop polling a queue
without relying on a versioning rule.

1. WHEN a worker shuts down with a sticky queue, THE edge SHALL stop
   workflow delivery to that identity on the named sticky queue for thirty
   seconds. A worker that has stopped polls no more by then
   (`shutdownWorkersCacheTTL`, `service/matching/matching_engine.go:84-90 @ v1.32.0`).
2. WHEN the shutdown request omits task queue types, THE edge SHALL
   select workflow and activity polls for cancellation. WHEN the worker
   selects Nexus, THE edge SHALL include Nexus polls
   (`service/frontend/workflow_handler.go:3021-3029,3051-3059,3083-3089 @ v1.32.0`).
3. WHEN shutdown cancellation applies, THE edge SHALL remove the worker's
   observations for the queue family. Repeating shutdown with no
   outstanding poll SHALL succeed.
4. WHEN another node is the home of the sticky queue, THE edge SHALL tell
   that home, which SHALL then offer the queue's tasks to the worker no
   longer. The next workflow task for the queue SHALL go to the normal
   queue at once. One that already waits in the sticky queue SHALL follow
   within about two seconds, or some seconds later when more than 64 such
   tasks wait in its shard. Neither SHALL wait for its
   schedule-to-start timeout. For example, a worker polls node A and is
   shut down through node B. It gets no further task, and another worker
   on the normal queue takes the next one. v1.32.0 unloads the sticky
   queue on its owner for the same reason
   (`service/frontend/workflow_handler.go:3006-3068` and
   `ForceUnloadTaskQueuePartition`,
   `service/matching/matching_engine.go @ v1.32.0`).
5. THE edge SHALL wait at most two seconds for the home. IF the home does
   not answer in that time, THE edge SHALL return `DEADLINE_EXCEEDED`
   with "context deadline exceeded". IF the home cannot be reached or
   refuses, THE edge SHALL return `UNAVAILABLE`. A worker can safely
   repeat the call.
6. IF the home runs a release that does not know the call, THE edge SHALL
   log it and return success, because the worker can do nothing about it.
7. WHEN a worker starts again with the same identity, THE edge SHALL give
   it tasks as any other worker. Its new sticky queue has another name,
   and the denial names the old queue.

Ending the worker's polls of the sticky queue and refusing later ones is
deliberate. v1.32.0 does so only when
`frontend.enableCancelWorkerPollsOnShutdown` is on, and it is off by
default (`common/dynamicconfig/constants.go:3597 @ v1.32.0`). The polls
belong to a worker that has said it is stopping, so a task handed to one
of them would only time out. `DescribeNamespace` still answers
`worker_poll_complete_on_shutdown: false`, since the polls of the normal
queue go on.
