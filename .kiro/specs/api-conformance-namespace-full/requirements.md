# Requirements Document

## Introduction

This spec implements the full single-cluster namespace lifecycle surface for the
Temporal v1.31.0 compatibility target: `UpdateNamespace`, `DeprecateNamespace`,
OperatorService `DeleteNamespace`, and namespace admission guards. Wire shape comes
from the vendored Temporal API; observable behaviour comes from Temporal server
v1.31.0. Multi-cluster replication and failover remain outside Tokeira's
single-cluster product scope.

## Glossary

- **Namespace record:** Metadata that identifies a namespace and stores its lifecycle
  state and configuration.
- **Namespace ID:** Stable UUID identity of a namespace. Renaming a namespace does not
  change this identity.
- **Namespace state:** One of `REGISTERED`, `DEPRECATED` or `DELETED`, stored on the
  namespace record. `UpdateNamespace`, `DeprecateNamespace` and `DeleteNamespace` set it.
- **Deletion in progress:** A `DeleteNamespace` that has been admitted and not yet
  finished, stored on the namespace record apart from its state, with the selected delete
  delay and, once reclaim has finished, the removal deadline. Only `DeleteNamespace` sets
  it.
- **Deleted-name tombstone:** The temporary renamed namespace record, in state
  `DELETED` with a deletion in progress, used while namespace-owned executions are
  reclaimed.
- **Component execution:** A standalone activity, or an execution of another component
  that isn't a workflow.
- **Reclaim:** Authoritative deletion of every workflow execution and every component
  execution owned by a namespace, followed by removal of the namespace record.
- **Delete delay:** Time between successful execution reclaim and final namespace-record
  removal. An explicit request value takes precedence over the cluster default.
- **Task-token namespace:** Namespace identity embedded in, or authoritatively resolved
  from, a worker task token.

## Target State

`Implemented`. Namespace metadata lifecycle and OperatorService deletion match the
single-cluster behaviour of Temporal v1.31.0. Deletion accepts namespaces containing
open or closed executions: it marks and renames the namespace synchronously, starts
reclaim asynchronously, and removes the tombstone after reclaim and the selected delete
delay. The v1.31.0 default delete delay is zero. Tokeira does not expose Temporal's
dynamic-config system; its default protected-namespace list is empty, while its system
namespace remains undeletable. `frontend.allowDeleteNamespaceIfNexusEndpointTarget` is
pinned at its v1.31.0 default of false, so a namespace that a Nexus endpoint targets is
never deleted.

A namespace's state and a deletion in progress are separate facts. An update or a
deprecation changes the state and nothing else; only `DeleteNamespace` reclaims
executions.

## Evidence From Current Code

- **Contract shape (authoritative):**
  `proto/upstream/temporal/api/operatorservice/v1/request_response.proto`,
  `DeleteNamespaceRequest` and `DeleteNamespaceResponse`.
- **Request validation, the state each call accepts, and task-token namespace
  behaviour:** `common/rpc/interceptor/namespace_validator.go:41-56, 226-283, 359-379 @ v1.31.0`.
- **State updates and deprecation:**
  `service/frontend/namespace_handler.go:60, 434-440, 619-663, 1117-1152 @ v1.31.0`.
- **Duplicate registration:** `service/frontend/namespace_handler.go:116-122 @ v1.31.0`.
- **Error messages and typed details:** `serviceerror/namespace_invalid_state.go` and
  `serviceerror/namespace_already_exists.go` in `go.temporal.io/api` v1.62.8.
- **Delete orchestration and response timing:**
  `service/frontend/operator_handler.go`,
  `service/worker/deletenamespace/workflow.go`, and
  `service/worker/deletenamespace/reclaimresources/workflow.go @ v1.31.0`.
- **Mark, rename, collision handling, protection, and the Nexus endpoint check:**
  `service/worker/deletenamespace/activities.go:99-205 @ v1.31.0`.
- **A repeated delete replaces the reclaim in progress:**
  `service/worker/deletenamespace/workflow.go:63-70, 170-188 @ v1.31.0`.
- **Delete-delay default:**
  `common/dynamicconfig/constants.go @ v1.31.0`
  (`frontend.deleteNamespaceNamespaceDeleteDelay = 0`).
- **Functional contract:** `tests/namespace_delete_test.go` and
  `tests/namespace_interceptor_test.go @ v1.31.0`.
- **Current Tokeira handlers:**
  `crates/tokeira-edge/src/grpc/operator_service.rs`,
  `crates/tokeira-edge/src/workflow_service.rs`, and
  `crates/tokeira-edge/src/namespace_cache.rs`.
- **Authoritative run deletion:** `RunRepository::delete_run_for_bundle` and
  `WorkflowRuntimeApi::delete_workflow`.

## Field Policy

### `DeleteNamespaceRequest`

| Field | Target policy | Error if invalid | Persistence / side-effect impact |
|---|---|---|---|
| `namespace` (1) | Select by name when non-empty and `namespace_id` is empty | `INVALID_ARGUMENT` if both selectors are empty or both are set; `NOT_FOUND` if unknown | Resolves the stable namespace ID and current name |
| `namespace_id` (2) | Select by stable ID when non-empty and `namespace` is empty | `INVALID_ARGUMENT` if both selectors are empty or both are set; `NOT_FOUND` if unknown | Resolves the current namespace name and stable ID |
| `namespace_delete_delay` (3) | Explicit value wins, including explicit zero; absence uses the pinned v1.31.0 default of zero | Malformed protobuf duration is rejected at translation | Delays final tombstone removal after execution reclaim; does not delay mark-and-rename |

### `DeleteNamespaceResponse`

| Field | Target policy | Error if invalid | Persistence / side-effect impact |
|---|---|---|---|
| `deleted_namespace` (1) | Return the temporary deleted name generated from the original name plus `-deleted-` and a collision-free namespace-ID prefix | n/a | Names the tombstone visible while asynchronous reclaim runs |

## Requirements

### Requirement 1: UpdateNamespace

**User Story:** As an operator, I want to update namespace metadata and config, so that
namespace behaviour can change without recreation.

#### Acceptance Criteria

1. WHEN a namespace exists, THE Namespace Service SHALL update every supported field
   present in the request.
2. WHEN a supported namespace field is updated, THE Namespace Service SHALL return the
   updated value from subsequent `DescribeNamespace` calls.
3. IF the namespace does not exist, THEN THE Namespace Service SHALL return `NOT_FOUND`.
4. IF the request is structurally invalid, THEN THE Namespace Service SHALL return
   `INVALID_ARGUMENT`.
5. WHEN `replication_config` is absent or names only the local cluster, THE Namespace
   Service SHALL accept the request.
6. IF `replication_config` names another cluster, THEN THE Namespace Service SHALL return
   `INVALID_ARGUMENT`.
7. IF `promote_namespace` is true, THEN THE Namespace Service SHALL return
   `INVALID_ARGUMENT` with message `global namespace is not enabled on this cluster,
   cannot update global namespace or promote local namespace: <name>`, after the state
   and the retention have been checked, and SHALL leave the record unchanged
   (`service/frontend/namespace_handler.go:368, 520-533 @ v1.31.0`).
8. WHEN `update_info.state` is unspecified or equals the stored state, THE Namespace
   Service SHALL leave the state unchanged.
9. WHEN `update_info.state` moves the namespace from `REGISTERED` to `DEPRECATED`, from
   `REGISTERED` to `DELETED`, or from `DEPRECATED` to `DELETED`, THE Namespace Service
   SHALL store the new state.
10. IF `update_info.state` asks for any other change of state, THEN THE Namespace Service
    SHALL return `INVALID_ARGUMENT` with message `Invalid namespace state update.` and
    leave the record unchanged.
11. WHEN an update stores `DEPRECATED` or `DELETED`, THE Namespace Service SHALL change
    the state only: it SHALL NOT rename the namespace, record a deletion in progress, or
    reclaim any execution, then or after a restart.
12. IF the namespace is in state `DELETED`, THEN THE admission layer SHALL refuse
    `UpdateNamespace` with the state error of Requirement 5.
13. WHEN `config.workflow_execution_retention_ttl` is present, THE Namespace Service SHALL
    validate it after the state and store it: a negative or mixed-sign period, or one
    below the minimum, SHALL return `INVALID_ARGUMENT` with message `A valid retention
    period is not set on request.` and leave the record unchanged. The minimum is 1 hour
    (`system.namespaceMinRetentionLocal`), or 24 hours (`system.namespaceMinRetentionGlobal`)
    when the request also asks for a promotion. A period over 100 years is capped. A
    request without a config, or with a config that carries no retention, SHALL leave the
    stored retention unchanged (`service/frontend/namespace_handler.go:59, 368, 439-451,
    1065-1081`; `common/dynamicconfig/constants.go:198-207 @ v1.31.0`).
14. `RegisterNamespace` SHALL refuse `is_global_namespace` with `INVALID_ARGUMENT` and
    message `Cannot register global namespace when not enabled`; then validate
    `workflow_execution_retention_period` as criterion 13 does against the 1 hour minimum,
    a missing period counting as zero and being refused; and only then look the name up
    (Requirement 6). There is no default retention on a request
    (`service/frontend/namespace_handler.go:92-130 @ v1.31.0`). The bootstrap `default`
    namespace keeps its 24 hours.
15. A stored retention SHALL NOT be validated again: a record keeps the retention it has,
    and retention is checked only when a request sets it.
16. THE other `config` fields SHALL NOT be honoured: bad binaries, `delete_bad_binary`,
    the archival settings and custom search attribute aliases are accepted and ignored,
    because Tokeira stores none of them. `DescribeNamespace`, `ListNamespaces` and the
    `UpdateNamespace` response SHALL carry an empty `bad_binaries`, not an absent one
    (`service/frontend/namespace_handler.go:198, 885 @ v1.31.0`).
17. WHEN a request names a namespace longer than 1,000 bytes, THE admission layer SHALL
    return `INVALID_ARGUMENT` with "Namespace length exceeds limit." before authentication
    and authorization (`service/frontend/fx.go:294-305,676-684`,
    `common/dynamicconfig/constants.go:494-496` and
    `common/rpc/interceptor/namespace_validator.go:37,111-137 @ v1.32.0`).
    For example, a `RegisterNamespace` request with a 1,001-byte name gets this error
    even if the caller cannot register namespaces. An authorized `RegisterNamespace`
    with an empty name SHALL return `INVALID_ARGUMENT` with "Namespace not set on request."
    before the handler checks the registration
    (`common/rpc/interceptor/namespace_validator.go:35,201-217,280-286 @ v1.32.0`).

### Requirement 2: DeprecateNamespace

**User Story:** As an operator, I want to deprecate a namespace, so that new executions
are blocked while existing data remains inspectable.

#### Acceptance Criteria

1. WHEN `DeprecateNamespace` names a namespace in state `REGISTERED` or `DEPRECATED`,
   THE Namespace Service SHALL store the `DEPRECATED` state and answer with an empty
   response.
2. WHILE a namespace is deprecated, THE admission layer SHALL reject
   `StartWorkflowExecution` and `SignalWithStartWorkflowExecution` with the state error of
   Requirement 5.
3. WHILE a namespace is deprecated, THE admission layer SHALL continue to permit every
   other call, reads included.
4. WHEN deprecation is repeated for an already-deprecated namespace, THE Namespace
   Service SHALL change nothing and answer with an empty response.
5. IF the namespace is in state `DELETED`, THEN THE admission layer SHALL refuse
   `DeprecateNamespace` with the state error of Requirement 5.

### Requirement 3: DeleteNamespace

**User Story:** As an operator, I want to delete a namespace and its owned executions,
so that administrative namespaces can be fully reclaimed.

#### Acceptance Criteria

1. IF both `namespace` and `namespace_id` are empty, THEN THE Operator Service SHALL
   return `INVALID_ARGUMENT`.
2. IF both `namespace` and `namespace_id` are set, THEN THE Operator Service SHALL return
   `INVALID_ARGUMENT` with message `Only one of namespace name or Id should be set on request.`
3. WHEN exactly one selector identifies an existing namespace, THE Operator Service
   SHALL resolve its stable ID and current name.
4. IF the selected namespace does not exist, THEN THE Operator Service SHALL return
   `NOT_FOUND`.
5. IF the selected namespace is Tokeira's system namespace, THEN THE Operator Service
   SHALL return `FAILED_PRECONDITION`.
6. WHEN deletion is admitted, THE Namespace Service SHALL mark the namespace `DELETED`
   before returning success, including a namespace that is already in state `DELETED`.
7. WHEN deletion is admitted, THE Namespace Service SHALL atomically rename the namespace
   to `<name>-deleted-<namespace-id-prefix>` without changing its namespace ID, choosing
   the prefix as v1.31.0 does: starting at five characters of the namespace ID, a name
   that already ends with `-deleted-<prefix>` is kept as it is, and a candidate name that
   another namespace holds lengthens the prefix by one character
   (`service/worker/deletenamespace/activities.go:171-205 @ v1.31.0`). A namespace that an
   update marked `DELETED` is renamed like any other.
8. WHEN mark-and-rename succeeds, THE Operator Service SHALL return the temporary name in
   `deleted_namespace` without waiting for execution reclaim.
9. WHILE the deleted-name tombstone exists, THE Namespace Service SHALL return state
   `DELETED` when described by stable namespace ID.
10. WHEN deletion targets a namespace containing open or closed executions, THE reclaim
    coordinator SHALL delete every owned execution, workflow and component alike, through
    the authoritative deletion path of its kind
    (`service/worker/deletenamespace/deleteexecutions/activities.go:146-215 @ v1.32.0`).
    - Example: a namespace holds two workflows, and an activity ID with a closed run and
      an open one. All four go before the namespace record does.
11. WHEN reclaim deletes namespace-owned executions, THE reclaim coordinator SHALL leave
    executions in every other namespace unchanged.
12. WHEN `namespace_delete_delay` is present, THE reclaim coordinator SHALL use that
    explicit duration, including explicit zero.
13. WHEN `namespace_delete_delay` is absent, THE reclaim coordinator SHALL use the pinned
    v1.31.0 default of zero.
14. WHEN execution reclaim, the selected delete delay and the last reclaim of criterion 26
    finish, THE Namespace Service SHALL remove the deleted-name tombstone.
15. WHEN the tombstone has been removed, THE Namespace Service SHALL return
    `NamespaceNotFound` for `DescribeNamespace` by the deleted namespace ID.
16. WHEN the tombstone has been removed, THE admission layer SHALL return
    `NamespaceNotFound` for workflow operations using the original namespace name.
17. WHILE normal `ListNamespaces` omits deleted namespaces, THE Namespace Service SHALL
    exclude deleted-name tombstones unless `include_deleted` is requested.
18. IF a Nexus endpoint targets the selected namespace, THEN THE Operator Service SHALL
    return `FAILED_PRECONDITION` with message
    `cannot delete a namespace that is a target of a Nexus endpoint <endpoint name>` and
    leave the namespace unchanged. This check follows the system-namespace check and
    precedes the mark.
19. WHEN deletion is admitted, THE Namespace Service SHALL record a deletion in progress
    with the selected delete delay, replacing any deletion already in progress.
20. WHEN `DeleteNamespace` is repeated while a reclaim is in progress, THE reclaim
    coordinator SHALL start the reclaim again with the new request's delay, and SHALL
    compute the removal deadline afresh from that delay. This SHALL hold for every repeat
    that succeeds, up to the removal of the tombstone.
    - Example: a namespace is deleted without a delay. Four seconds later its tombstone is
      about to go when the deletion is repeated with a delay of an hour, and succeeds. The
      tombstone stays for that hour.
21. THE reclaim coordinator SHALL reclaim only namespaces with a deletion in progress, at
    the request and after a restart. A namespace in state `DELETED` with no deletion in
    progress keeps its executions.
22. WHEN a namespace record written before state and deletion were stored apart is read,
    THE Namespace Service SHALL read a record marked deleted as state `DELETED`, and SHALL
    treat it as a deletion in progress only if its name already ends with its deleted
    suffix or it holds a removal deadline. Records are written only in the current form.
23. WHEN reclaim comes to a component execution, THE reclaim coordinator SHALL delete it
    at once. It SHALL NOT close an open one first, and SHALL NOT wait for completion
    callbacks. A callback that hasn't been sent by then is lost
    (`service/history/api/forcedeleteworkflowexecution/api.go`,
    `common/dynamicconfig/constants.go:1175 @ v1.32.0`).
    - Example: an activity has completed, and the receiver of its callback has been down
      for an hour. Its namespace is deleted. The activity goes, and the receiver never
      hears of it.
24. IF a workflow run or a component execution can't be deleted, THEN THE reclaim
    coordinator SHALL still delete all other component executions, keep the tombstone,
    and try again: after 2 seconds, and then after twice as long each time, up to a
    minute.
25. WHEN the server stops during a reclaim, THE reclaim coordinator SHALL finish the
    deletion that it is writing and begin no other. Another server, or the next start,
    SHALL go on with the rest.
26. WHEN the delete delay is over, and at least 4 seconds have passed since the first
    reclaim ended, THE reclaim coordinator SHALL reclaim once more, and only then SHALL
    the tombstone be removed. The other servers read the namespaces every 2 seconds, and
    until then they accept starts in the deleted one. The other 2 seconds are v1.32.0's
    (`service/worker/deletenamespace/reclaimresources/workflow.go:160-172 @ v1.32.0`).
    After a failure, and after a reclaim during which the record has changed, THE reclaim
    coordinator SHALL begin with a first reclaim again, because the record can now be that
    of another deletion.
    - Example: a namespace is deleted without a delay. One second later another server,
      which hasn't noticed, accepts a workflow and an activity. Both go before the
      namespace record does.
    - Example: a server reclaims `default` for a minute. Meanwhile another server finishes
      the deletion, and `default` is registered and deleted again. The record of the second
      deletion stays for at least 4 seconds as well, although the first one was equal to it.

### Requirement 4: Task-Token Namespace Enforcement

**User Story:** As a namespace operator, I want worker task tokens fenced to their owning
namespace, so that a token cannot mutate a workflow through another namespace.

#### Acceptance Criteria

1. WHEN a worker response supplies a non-empty request namespace matching the task-token
   namespace, THE admission layer SHALL permit normal task processing.
2. IF a worker response supplies a non-empty request namespace different from the
   task-token namespace, THEN THE admission layer SHALL return `INVALID_ARGUMENT` with
   message `Operation requested with a token from a different namespace.`
3. IF namespace mismatch validation rejects a worker response, THEN THE admission layer
   SHALL leave workflow and edge-side response state unchanged.
4. WHEN a task-token request omits the request namespace, THE admission layer SHALL use
   the task-token namespace as the authoritative namespace.

### Requirement 5: Namespace State Admission

**User Story:** As an operator, I want every call checked against the namespace's state
as Temporal checks it, so that a deprecated or deleted namespace behaves as clients
expect.

#### Acceptance Criteria

1. WHEN a call names a namespace, in its request or through a task token, THE admission
   layer SHALL compare the namespace's state with the states the call accepts:
   `StartWorkflowExecution` and `SignalWithStartWorkflowExecution` accept `REGISTERED`;
   `DeleteNamespace` accepts all three states; every other call, `UpdateNamespace`,
   `DeprecateNamespace` and `ExecuteMultiOperation` included, accepts `REGISTERED` or
   `DEPRECATED` (`common/rpc/interceptor/namespace_validator.go:41-56, 359-379 @ v1.31.0`).
2. THE admission layer SHALL NOT check the state for `RegisterNamespace` or
   `DescribeNamespace` (`namespace_validator.go:252-283 @ v1.31.0`).
3. WHEN a request carries a task token, THE admission layer SHALL check the state of the
   task token's namespace (`namespace_validator.go:226-250 @ v1.31.0`).
4. IF the namespace's state is not one the call accepts, THEN THE admission layer SHALL
   return `FAILED_PRECONDITION` with message
   `Namespace has invalid state: <state>. Must be <allowed>.`, where the states print as
   `Registered`, `Deprecated` and `Deleted` and the allowed states are joined with ` or `,
   and with a `NamespaceInvalidStateFailure` detail that carries the namespace, its state
   and the allowed states.
5. WHEN a Nexus task is dispatched over HTTP, by namespace and task queue or by endpoint,
   THE admission layer SHALL accept a namespace in state `REGISTERED` or `DEPRECATED`, and
   SHALL answer any other state, after authorization, as a bad request with message
   `bad request`. v1.31.0's validator names a `REGISTERED`-only rule for
   `DispatchNexusTask`, but the HTTP handler checks the state under the API names
   `DispatchByNamespaceAndTaskQueue` and `DispatchByEndpoint`, which that rule does not
   match (`service/frontend/nexus_handler.go:181-184`,
   `service/frontend/configs/quotas.go:24-25 @ v1.31.0`).

### Requirement 6: Duplicate Registration Error

**User Story:** As a client, I want a duplicate registration reported as Temporal reports
it, so that existing error handling works unchanged.

#### Acceptance Criteria

1. IF `RegisterNamespace` names a namespace that exists, THEN THE Namespace Service SHALL
   return `ALREADY_EXISTS` with message `Namespace "<name>" already exists`, the name
   quoted as Go's `%q` quotes it, and with a `NamespaceAlreadyExistsFailure` detail
   (`service/frontend/namespace_handler.go:116-122 @ v1.31.0`).
2. THE global flag and the retention (Requirement 1.14) SHALL be checked before the name
   is looked up, so a registration with a bad retention on a name that exists SHALL return
   the retention error (`service/frontend/namespace_handler.go:97-122 @ v1.31.0`).

## Iteration and Feedback Notes

- Earlier text treated the `DELETED` state and a deletion in progress as one fact, left
  the deprecated state and the per-call state check unspecified, and gave neither
  namespace error its v1.31.0 message. Requirements 1.8–1.12, 2, 3.6, 3.7, 3.18–3.22, 5
  and 6 state the v1.31.0 behaviour.

- The previous deletion requirements incorrectly rejected namespaces with open
  executions and prohibited history deletion. Temporal v1.31.0 does the opposite:
  `DeleteNamespaceWorkflow` launches `ReclaimResourcesWorkflow`, which deletes owned
  executions before removing the namespace record. Tier 4.28 corrected all dependent
  requirements, design properties, and tasks to that verified contract.
