# Worker versioning transport design

## Admission and handler responses

The edge handles the deprecated versioning methods without reading or
writing rules. For example, `UpdateWorkerVersioningRules` with a
`commit_build_id` operation in an admitted request returns the rules
error even if there is no recent poller for the build ID.

`WorkflowServiceGrpc::refuse_after_admission` in
`crates/tokeira-edge/src/grpc/workflow_service.rs` admits each request
under its own action and namespace. A caller denied by policy sees that
denial. An authorized caller naming an unknown namespace sees
`NOT_FOUND`. Only an admitted request reaches the responses below
(`service/frontend/fx.go:294-305 @ v1.32.0`).

| Gate or handler | Message |
|---|---|
| Version sets | `Worker versioning v0.1 (Version Set-based, deprecated) is disabled on this namespace.` |
| Rules and reachability | `Worker versioning v0.2 (Rules-based, deprecated) is disabled on this namespace.` |
| Deprecated Deployment methods | `Deployments are deprecated and no longer supported, use Worker Deployments instead` |

Temporal checks the data gate for both version set methods and the
rules gate for both rule methods. Reachability checks the data gate
but returns the rules message. These gates run before request-specific
validation (`service/frontend/workflow_handler.go:5529-5534,5571-5577,5604-5609,5644-5650,5683-5689`
and `common/dynamicconfig/constants.go:1159-1173 @ v1.32.0`).

`crates/tokeira-edge/src/grpc/errors.rs` builds the typed
`PERMISSION_DENIED` trailer with an empty reason so SDKs can decode the
failure (`service/frontend/errors.go:112-113 @ v1.32.0` and
`serviceerror/permission_denied.go:41-52` in API v1.63.5). The five
deprecated Deployment handlers return `UNIMPLEMENTED`
(`service/frontend/workflow_handler.go:3982-4009 @ v1.32.0`).
No handler checks a recent poller, allocates a conflict token or changes
workflow start or task dispatch. [Worker Deployments](../worker-deployments/design.md)
owns the active routing path.

## Shutdown and poll history

`ShutdownWorker` is independent of both gates. After worker admission,
the edge handles sticky queue delivery, outstanding polls and an optional
final heartbeat concurrently. A slow or failed heartbeat cannot prevent
poll cancellation (`service/frontend/workflow_handler.go:3018-3064 @ v1.32.0`).
The broker denies sticky deliveries by namespace, sticky queue and worker
identity. It forgets a worker after thirty seconds and holds at most 10,000, as
v1.32.0 does (`service/matching/matching_engine.go:84-90 @ v1.32.0`). A new one
over that limit takes the place of the worker that stopped first. The normal
queue selects workflow and activity polls by default and selects Nexus only when
requested.

A sticky queue has one home, the node that decides whether a task goes
there. The home needs a poll of the queue that waits or is less than ten
seconds old, by a worker that it doesn't deny. The node that serves
`ShutdownWorker` is usually another one. It denies the worker itself and
then calls `ReleaseStickyQueue` on the home, which does the same. The call
is one unary message on the internal dispatch service, with the peers,
credentials and limits of a workflow task offer. It writes nothing to
storage, and repeating it changes nothing.

The home then answers the next offer to the sticky queue with
"unavailable", so the task goes to the normal queue at once. A task that
already waits in the sticky queue is offered again by the sweep. It gets
the same answer and moves too, within about two seconds. A pass of the
sweep starts a second after the last one ended, reads up to 64 waiting
tasks of one shard and leaves out those scheduled less than a second ago.
A shard with more waiting tasks needs more passes. If the home has just
lost the queue, the queue's new home has seen no poll of the worker, so
the call needn't find it.

When the runtime applies shutdown cancellation,
`WorkflowService::cancel_outstanding_worker_polls` removes the identity
from the edge's poller history and the runtime's worker registry. A
client disconnect leaves the admission observation to expire
(`service/matching/task_queue_partition_manager.go:832-856,1197-1207`
and `service/matching/matching_engine.go:1211-1219,1243-1248 @ v1.32.0`).

## Verification

- `every_public_method_authorizes_before_validation` exercises admission
  with empty and populated requests. `worker_versioning_v1_v2_rpcs_are_rejected_like_stock_default_config`
  checks each disabled response and decodes its trailer.
  `deployment_handlers_return_unimplemented_messages` checks all five
  deprecated Deployment responses. These tests cover Requirement 1.
- `grpc_shutdown_hands_a_waiting_sticky_task_to_another_worker` in
  `crates/tokeira-engine/src/peer/delivery_tests.rs` and the tests in
  `crates/tokeira-edge/src/grpc/sticky_release_tests.rs` cover a sticky
  queue whose home is another node.
- `shutdown_worker_is_idempotent_and_blocks_workflow_delivery`,
  `cancelled_poll_keeps_admission_observation` and
  `shutdown_cancelled_poll_removes_admission_observation` cover
  Requirement 2 and distinguish shutdown from a disconnected poll.
