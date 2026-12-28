# Requirements Document: v132 Nexus

## Introduction

This is the `v132-nexus` delta spec of the Temporal `1.32.0` campaign
(`.kiro/specs/temporal-v1.32-compatibility/`, Requirement 9.1). It owns the Nexus and
completion-callback differences between Temporal server `1.31.0` and `1.32.0` that are
visible through the public API and measured by the `v1.32.0` functional corpus:
completion-callback admission and its address policy, the callback URL a Nexus handler
receives and how a callback is routed by its URL, the reserved `__temporal_system`
endpoint and the signal-with-start operation it serves, the answers for an endpoint
that does not exist, standalone Nexus operations as their Stock_Rejection, Nexus
request metrics, and update completion callbacks.

It also owns how a Nexus task reaches a worker, and how the worker's answer comes back,
when several nodes serve one cluster (Requirement 16). Temporal server `1.31.0` and
`1.32.0` agree on that behaviour. The corpus runs against one node and doesn't measure it.

And it owns where the endpoints are kept and how every node knows them (Requirement 17).

The compatibility authority is Temporal server at tag `v1.32.0` in the reference fork
(`AGENTS.md` §8) and its API module `v1.63.5`. Every behavioural claim below cites
`path:line @ v1.32.0`. Corpus assertions cite `tests/<file>.go:line @ v1.32.0`. Tokeira
anchors cite the campaign branch `compat/temporal-1.32` at `2e28fe4d`.

Baseline evidence: `../temporal-v1.32-compatibility/reference/FINDINGS-v1.32.0.md`
(per-suite counts and owners) and `outcomes-v1.32.0.json` beside it. This spec owns these
suites: `TestCallbacksSuiteHSM`, `TestCallbacksSuiteCHASM`, `TestCallbacksMigrationSuite`,
`TestNexusAPIValidationTestSuite`, `TestNexusApiTestSuiteWithLegacyErrorPaths`,
`TestNexusApiTestSuiteWithTemporalFailures`, the three `TestNexusEndpoints*Suite`
successors, `TestNexusStandaloneTestSuite`, `TestNexusWorkflowTestSuiteHSM`,
`TestNexusWorkflowTestSuiteCHASM`, `TestNexusWorkflowUpdateTestSuite`,
`TestSignalWithStartFromWorkflowTestSuite`, the signal-with-start leaves of
`TestLinksTestSuite` (shared with `v132-lifecycle-fidelity`), and the leaf
`TestUpdateWorkflowSdkSuite/TestUpdateSameRequestIDDeduplicatesCallbacks`.

This spec adds one table, for the endpoints, and no crate or dependency. The kernel records admission
refusals, callback attachments, attempt times and cancellation failures. The
design states which records require a newer reader.

### Sibling work this spec depends on or defers to

- `.kiro/specs/kernel-nexus-operations/`, `runtime-nexus-dispatch/` and
  `runtime-nexus-http-client/` implement Nexus operations scheduled by a workflow;
  this spec adds the reserved endpoint, the endpoint-not-found answers and the callback URL a
  worker handler receives.
- `.kiro/specs/nexus-async-completion/` implements the inbound completion route and the
  firing of `temporal://system` callbacks; this spec changes which URL a worker handler is
  given and keeps the firing path.
- `.kiro/specs/edge-nexus-http-dispatch/` and `edge-nexus-task-transport/` implement
  the Nexus HTTP surface and task transport; this spec covers request errors, caller
  metrics and the stock refusal of the standalone operation RPCs.
- `.kiro/specs/api-conformance-nexus-admin/` implements endpoint administration,
  which the corpus measures clean; this spec keeps it clean, gives it a store that all
  nodes share, and disposes of the two internal endpoint suites.
- `v132-lifecycle-fidelity` owns update requests, their `request_id` precondition,
  response links and signal request ids. It hands `v132-nexus` the attachment of update
  callbacks, the `__temporal_system` endpoint and every leaf that drives it
  (`v132-lifecycle-fidelity` Requirement 7.3, 7.5).
- The general Nexus transport owns content types and payload metadata. The reserved
  operation uses the proto-first converter for its request and response.
- `shard-placement-membership` criteria 6.2.4 to 6.2.6 (its task 13) end the polls that
  wait at a queue's old home. Checkpoint 8.11 needs them.

### Criteria of the existing Nexus specs that this spec changes

- `edge-nexus-task-transport` Requirement 11.5 and `runtime-nexus-dispatch`
  Requirement 5.3: an operation whose endpoint is not registered fails with the
  non-retryable `NOT_FOUND` handler error `"endpoint not registered"` (Requirement 6.2),
  not a descriptive "endpoint not found" message. System_Endpoint is never looked up
  (Requirement 5.1).
- `runtime-nexus-dispatch` Requirement 5.4: a cancel whose endpoint is not registered
  fails the same way (Requirement 6.3) instead of being a logged no-op.
- `kernel-nexus-operations` Requirement 2.1: it applies only to a
  `ScheduleNexusOperation` command that passes the command-time checks of
  Requirements 4 and 6.1; a refused command fails the workflow task instead.
- `nexus-async-completion` Requirement 1.2 already requires System_Callback_URL for a
  worker target; Requirement 3.1 restores it. That spec's design (Overview, item 1) and
  its record of the worker-dispatch callback URL describe the http URL that this spec
  replaces.
- `edge-nexus-task-transport`: the eight standalone operation RPCs stop naming that spec
  and answer Requirement 7.
- `edge-nexus-http-dispatch`, `runtime-nexus-http-client` and
  `api-conformance-nexus-admin`: no criterion changes. `edge-nexus-http-dispatch`
  Requirement 2.4 already resolves an endpoint through the live endpoint store, which
  Requirement 6.4 relies on; Requirement 8.1 adds a metric beside the ones that spec
  records.
- `edge-nexus-task-transport` Requirements 5.13 and 6.10: a node that doesn't know a
  `task_id` asks the home of the token's queue before it answers `NOT_FOUND`
  (Requirements 16.12 to 16.14). The token keeps its fields and its form.

## Glossary

- **Target_Release**, **Stock_Rejection**, **Stock_Posture**, **Empty_Configuration**,
  **Ledger**, **Reference_Fork**, **Conformance_Branch**: as defined by the umbrella spec
  (`../temporal-v1.32-compatibility/requirements.md`, Glossary).
- **Registry_Skip**: an entry in the fork's skip registry
  (`tests/testcore/tokeira_conformance_skip.go` on Conformance_Branch) naming one test,
  its cited reason and its classified `skip` outcome.
- **Conformance_Override**: a dynamic-config key that the override bridge delivers to a
  `--features conformance` `tokeirad` (`.kiro/specs/conformance-config-override/`); a
  production build keeps the stock value as a constant.
- **System_Endpoint**: the reserved endpoint name `__temporal_system`
  (`common/nexus/constants.go:7-9 @ v1.32.0`). It is never stored in the endpoint
  registry, since an endpoint name must start with a letter
  (`service/frontend/nexus_endpoint_client.go:29 @ v1.32.0`), and a workflow addresses
  it by name.
- **System_Callback_URL**: the literal `temporal://system`
  (`common/nexus/constants.go:5 @ v1.32.0`). A callback with this URL is delivered to
  the local completion route.
- **Internal_Callback_URL**: the literal `temporal://internal`
  (`chasm/nexus_completion.go:13 @ v1.32.0`). A callback with this URL completes a
  component inside the engine.
- **Address_Rules**: the ordered list of `{Pattern, AllowInsecure}` entries under the
  key `callback.allowedAddresses` (`chasm/lib/callback/config.go:82-94 @ v1.32.0`). The
  stock value is the empty list.
- **SWS_Operation**: the operation `SignalWithStartWorkflowExecution` of the service
  `temporal.api.workflowservice.v1.WorkflowService` on System_Endpoint
  (`chasm/lib/workflow/nexus_service.go:60-69 @ v1.32.0`).
- **SWS_Gate**: the key `history.enableSignalWithStartFromWorkflow`, stock `false`
  (`common/dynamicconfig/constants.go:3218-3222 @ v1.32.0`).
- **Execution_Callback_Cap**: the key `callback.maxPerExecution`, stock `2000`
  (`chasm/lib/callback/config.go:17-21 @ v1.32.0`).
- **Update_Callback_Gate**: the key `history.enableUpdateCallbacks`, stock `false`
  (`common/dynamicconfig/constants.go:3232-3235 @ v1.32.0`).
- **Standalone_Gate**: the key `nexusoperation.enableStandalone`, stock `false`
  (`chasm/lib/nexusoperation/config.go:32-36 @ v1.32.0`).
- **Nexus_Task**: one start or cancel request for a worker, from the moment a node
  decides to send it until a worker's answer or the end of its window.
- **Waiting_Node**: the node that waits for a worker's answer to a Nexus_Task. For an
  operation of a workflow it owns the caller's run. For a request over HTTP it is the
  node that received the request. For an attempt to start compute for workers it is the
  node that holds the claim on that attempt.
- **Queue_Home**: the node that serves a task queue's polls. It owns the bundle of the
  queue's workflow partition, and Nexus polls of the queue go there too.
- **Dispatch_Window**: the time a Nexus_Task may take from its dispatch to the worker's
  answer. For an operation of a workflow it is 9 seconds, the request timeout of 10
  less one second, or less when the operation's own timeouts allow less. For a request
  over HTTP it is 60 seconds, or less when the caller's `Request-Timeout` allows less.
  For an attempt to start compute it is two minutes.
- **Dispatch_Call**: the call with which the Waiting_Node gives a Nexus_Task to the
  Queue_Home on another node. It carries the request, stays open while the task waits
  and while the worker is busy, and ends with the worker's answer.

## Scope

In scope:

- Completion-callback admission: the count cap and its text, the URL and header
  checks, and the Address_Rules policy under its `1.32.0` key and stock value.
- The callback URL a Nexus handler receives, and the delivery of a callback by its URL.
- System_Endpoint at command time and at execution time, and SWS_Operation with
  SWS_Gate off (its Stock_Rejection) and on (as a Conformance_Override).
- The answers for an endpoint that is not registered, at command time, at execution
  time and on the Nexus HTTP surface.
- Standalone Nexus operation RPCs as their Stock_Rejection, the
  `standalone_nexus_operation` capability, and the `state_size_bytes` fields.
- Standalone `user_metadata` checks, behind the Stock_Rejection. A standalone start's
  `user_metadata` is checked only after the Standalone_Gate, which refuses first
  (`chasm/lib/nexusoperation/frontend.go:62-68 @ v1.32.0`). An admitted standalone
  start with any `user_metadata` gets the refusal of Requirement 7.
- `callback.maxPerExecution` as the start cap. `history.enableCHASMCallbacks` is on by
  default at `1.32.0` (`common/dynamicconfig/constants.go:3211-3216 @ v1.32.0`; it was
  `false` at `1.31.0`), so a start's callbacks are created by the CHASM callback
  component and capped by `callback.maxPerExecution` (Requirement 2).
- The `nexus_request_errors` counter, the label set of `nexus_requests` on a missing
  namespace, and the caller-side operation counters and three latency timers.
- Update completion callbacks attached to an update the run already knows, with
  Update_Callback_Gate off.
- One observable answer across the corpus's HSM and CHASM modes.
- Nexus tasks for workers when the node that waits for the answer isn't the node where
  the workers poll: start, cancel, requests over HTTP and attempts to start compute
  (Requirement 16).
- The number of operations that one node keeps open at once for one caller namespace and
  endpoint (Requirements 16.17 and 16.18).
- The store of the endpoints, and how a node learns of a new, changed or deleted one
  (Requirement 17).

Out of scope, each with the answer Tokeira still returns:

- **Standalone Nexus operations beyond the gate.** With Standalone_Gate off,
  each admitted RPC returns its Stock_Rejection (Requirement 7). In
  `TestNexusStandaloneTestSuite` only cases that need a standalone operation
  or validation after the gate are Registry_Skips. List and count can reject a
  missing namespace before the gate. Poll's missing-namespace case first starts
  an operation (`tests/nexus_standalone_test.go:46-51,2173-2189` and
  `common/rpc/interceptor/namespace_validator.go:202-217,315-320 @ v1.32.0`).
- **Registering update completion callbacks.** With Update_Callback_Gate off,
  an accepted request retains its callbacks in history without registering them
  (Requirement 9, `service/history/workflow/mutable_state_impl.go:3355-3373 @ v1.32.0`).
  Only the nine methods of `TestNexusWorkflowUpdateTestSuite` that need a
  registered callback and the SDK callback deduplication case are Registry_Skips.
  The handler can return an update outcome directly
  (`tests/nexus_workflow_update_test.go:95-106,127-153,160-168 @ v1.32.0`).
- **Cross-namespace commands.** `system.enableCrossNamespaceCommands` stays `false` in
  `1.32.0` as in `1.31.0` (`common/dynamicconfig/constants.go:144-146 @ v1.32.0`); no
  change.
- **Client calls that reach the wrong node.** A poll or a client call for a queue or a
  workflow of another node still gets `UNAVAILABLE`, and the client tries again. For
  example, a Nexus poll reaches the Queue_Home when the balancer sends it there.
- **The pause of an endpoint that keeps failing.** `v132-lifecycle-fidelity` Requirement 30
  has it. This spec only says which windows count for it (Requirement 16.22).
- **General payload conversion.** This spec covers the reserved operation's
  protobuf messages and the callback and link headers on the external transport.
- **Temporal's internal representations.** Tests that inspect Temporal's completion
  token, its HSM and CHASM trees, its persistence tables or its MatchingService are
  Registry_Skips (Requirement 10).

### Cases that run with the gates off

The two standalone cases run in `TestNexusStandaloneTestSuite`. Both expect
`NamespaceNotFound` for `non-existent-namespace`.

| Case | Source |
| --- | --- |
| `TestListStandaloneNexusOperation/NamespaceNotFound` | `tests/nexus_standalone_test.go:1586-1594 @ v1.32.0` |
| `TestCountStandaloneNexusOperation/NamespaceNotFound` | `tests/nexus_standalone_test.go:1749-1757 @ v1.32.0` |

Six methods run in `TestNexusWorkflowUpdateTestSuite`. Their answers depend on
the update outcome or the accepted request in history.

| Method | Observable answer | Source |
| --- | --- | --- |
| `TestWorkflowUpdateAsyncNexusOperation` | The caller gets `updated: test` and the accepted request carries the callbacks. | `tests/nexus_workflow_update_test.go:271-279,304-324 @ v1.32.0` |
| `TestWorkflowUpdateCallbackAfterResetCompletedUpdate` | A second call gets the completed result after reset. | `tests/nexus_workflow_update_test.go:773-786,808-849 @ v1.32.0` |
| `TestWorkflowUpdateSyncReturnForCompletedWorkflow` | A second call gets the result after workflow completion. | `tests/nexus_workflow_update_test.go:859-872,894-916 @ v1.32.0` |
| `TestWorkflowUpdateCallbackOnFailedUpdate` | The handler failure reaches the caller as a Nexus operation error. | `tests/nexus_workflow_update_test.go:922-941,966-971 @ v1.32.0` |
| `TestWorkflowUpdateCallbackOnRejectedUpdate` | The caller's error includes the validator's rejection. | `tests/nexus_workflow_update_test.go:1234-1256,1287-1292 @ v1.32.0` |
| `TestWorkflowUpdateRequestIDInAcceptedEvent` | The accepted request contains the supplied request ID. | `tests/nexus_workflow_update_test.go:1300-1301,1316-1355 @ v1.32.0` |

## Evidence From Current Code

- **The callback cap reads the old key and says "workflow".**
  `crates/tokeira-edge/src/grpc/translate.rs:135` caps a start at 32
  (`MAX_CALLBACKS_PER_WORKFLOW`), overridable through `system.maxCallbacksPerWorkflow`
  (`:144`), and refuses with "cannot attach more than {n} callbacks to a workflow"
  (`:533-535`). `1.32.0` caps at Execution_Callback_Cap and says "execution". The
  baseline's `too_many_callbacks` leaves fail on the text.
- **Address_Rules are read under the `1.31.0` key.** `translate.rs:146` and
  `crates/tokeira-conformance/src/lib.rs:377, 742` read
  `component.callbacks.allowedAddresses`. The corpus writes `callback.allowedAddresses`
  (`tests/callbacks_test.go:71-74, 234-237 @ v1.32.0`), so no rule reaches the
  validator and the `url_not_configured` and `https_required` leaves succeed where they
  expect `INVALID_ARGUMENT`.
- **A production build admits every http(s) callback.** `translate.rs:751-753` returns
  no rules outside the conformance build, and `validate_callback_url` admits any URL
  with a host when there are no rules (`:854-857`). `1.32.0` refuses every URL other
  than System_Callback_URL and Internal_Callback_URL when Address_Rules is empty
  (`chasm/lib/callback/config.go:100-125 @ v1.32.0`), as `1.31.0` did under its old key
  (`components/callbacks/config.go:56, 95 @ v1.31.0`).
- **A worker handler receives an http URL.** `crates/tokeira-runtime/src/publisher/outbound/nexus.rs:231-249`
  hands a worker-target handler Tokeira's own listener URL. `1.32.0` hands every
  worker-target handler System_Callback_URL
  (`components/nexusoperations/executors.go:124-141 @ v1.32.0`), as `1.31.0` did by
  default (`component.nexusoperations.useSystemCallbackURL = true`,
  `components/nexusoperations/config.go:78-80 @ v1.31.0`), so this is a standing
  difference rather than a new one. The Go SDK copies the URL it receives into the handler
  workflow's completion callback unchanged (`temporalnexus/operation.go:326-338` in
  `go.temporal.io/sdk@v1.41.1`) and holds no "unknown scheme" check.
- **System_Callback_URL already fires locally.** `crates/tokeira-runtime/src/publisher.rs:117`
  resolves it to the configured local listener; `crates/tokeira-runtime/src/nexus.rs:71`
  holds the constant.
- **Endpoint lookup.** The reserved endpoint bypasses the registry. Ordinary
  names must resolve when the command is accepted. A later deletion fails the
  operation with the handler error `NOT_FOUND`, "endpoint not registered"
  (`components/nexusoperations/workflow/commands.go:53-109` and
  `components/nexusoperations/executors.go:174-191,694-711 @ v1.32.0`).
- **Standalone operations.** The edge authorizes the caller, checks the namespace
  and then returns the stock refusal. The capability stays false.
- **Request errors.** The edge counts errors from the start and cancel handlers.
  Namespace lookup fails before these handlers install their error recorder
  (`service/frontend/nexus_handler.go:106-111,370-400,634-640 @ v1.32.0`).
- **The history-side callback cap is 32-based.** The edge passes its cap to the kernel
  as `completion_callback_limit` (`crates/tokeira-kernel/src/command.rs:1237`), whose
  refusal text (`kernel.rs:9586-9593`) already matches `1.32.0`
  (`chasm/lib/workflow/workflow.go:136-140 @ v1.32.0`); only the limit's source
  changes.
- **Update callbacks.** The kernel records a repeat caller's callbacks after
  acceptance and keeps the first caller's request intact. For example, when an
  update sent with request id `one` gains callbacks from request `two`, acceptance
  carries `one` and the options event carries `two`.
- **A Nexus task stays on the node that made it.** The run's owner puts the task into
  the Nexus broker of its own process
  (`crates/tokeira-runtime/src/publisher/outbound/nexus.rs:781,1043`). Workers poll at
  the Queue_Home (`crates/tokeira-edge/src/workflow_service.rs:3214-3222`). When these
  are two nodes, no worker sees the task, and each attempt ends with "upstream timeout".
  For example, in a fleet of four nodes with evenly spread shards about three of four
  operations never start. A cancel, a request over HTTP
  (`crates/tokeira-edge/src/nexus_http.rs:826`) and an attempt to start compute
  (`crates/tokeira-runtime/src/worker_compute/provider.rs:205`) have the same gap.
- **A worker's answer is looked up only on the node that receives it.** Any other node
  answers `NOT_FOUND`, "Nexus task not found or already expired"
  (`crates/tokeira-edge/src/workflow_service.rs:3415`).
- **Each due operation goes to the broker at once.** Nothing limits how many wait there
  for one endpoint. For example, 1,000 operations for a queue without workers all begin
  their window together, and each shows a failed attempt after 9 seconds.
- **HTTP requests get their timeouts in another form.** The worker reads
  `Request-Timeout` as `8999ms`, where Temporal writes `8.999s`, and an
  `Operation-Timeout` that doesn't shrink while the task waits
  (`crates/tokeira-edge/src/translate/nexus.rs:291-299`).
- **The origin of a scoped worker's task is stored for all nodes.** The node that hands
  out a task records its origin under a digest of the token, in durable storage
  (`crates/tokeira-storage/src/dsql/worker_task_provenance.rs:108`). A different node
  can check the answer against it.

## Requirements

### Requirement 1: Completion-callback address policy

**User Story:** As an operator running stock configuration, I want a start's completion
callbacks checked against the same address policy as `1.32.0`, so that a callback can
only reach an address the namespace allows.

#### Acceptance Criteria

1. THE address policy SHALL be read from the key `callback.allowedAddresses`, and THE
   key `component.callbacks.allowedAddresses` SHALL no longer be read
   (`chasm/lib/callback/config.go:82-94`; `service/frontend/fx.go:904-913 @ v1.32.0`).
2. WHEN a Nexus callback URL equals System_Callback_URL or Internal_Callback_URL
   exactly, THE URL SHALL be admitted without consulting Address_Rules
   (`chasm/lib/callback/config.go:100-104 @ v1.32.0`). For example,
   `temporal://system` is admitted, and `temporal://system/x` is checked as any other
   URL and refused for its scheme.
3. WHEN any other URL does not parse, THE start SHALL fail `INVALID_ARGUMENT`
   `"invalid callback url: <parse error>"`; WHEN its scheme is neither `http` nor
   `https`, `"invalid url: unknown scheme: <url>"`; WHEN its host is empty,
   `"invalid url: missing host"` (`chasm/lib/callback/config.go:105-113 @ v1.32.0`).
4. WHEN Address_Rules holds entries, THE URL's host and port SHALL be matched against
   each entry's pattern in order, `*` matching any run of characters and every other
   character matching itself; THE first matching entry SHALL decide: an `http` URL on
   an entry without `AllowInsecure` fails `INVALID_ARGUMENT`
   `"invalid url: callback address does not allow insecure connections: <url>"`, and
   any other match is admitted (`chasm/lib/callback/config.go:114-150, 180-194
   @ v1.32.0`; `tests/callbacks_test.go:220-223 @ v1.32.0`).
5. WHEN no entry matches, including when Address_Rules is empty, THE start SHALL fail
   `INVALID_ARGUMENT` `"invalid url: url does not match any configured callback
   address: <url>"` (`chasm/lib/callback/config.go:124 @ v1.32.0`;
   `tests/callbacks_test.go:215-218 @ v1.32.0`). Under Empty_Configuration, a start
   carrying `http://example.com/cb` is refused with that message.
6. WHEN an entry has an empty pattern, THE entry SHALL be ignored; WHEN the value is not
   a list of such entries, THE whole value SHALL be ignored and the empty list SHALL
   apply (`chasm/lib/callback/config.go:152-178`;
   `common/dynamicconfig/collection.go:305, 373 @ v1.32.0`).
7. THE key `callback.allowedAddresses` SHALL be a Conformance_Override; a production
   build SHALL use the stock empty list.
8. THE checks SHALL run in the order of `Validate`: the count cap (Requirement 2.1)
   first, then for each Nexus callback in order its URL length, its address, and its
   header size; an `Internal` variant is skipped
   (`chasm/lib/callback/validator.go:41-84 @ v1.32.0`). The URL-length and header-size
   texts stay as today: `"invalid url: url length longer than max length allowed of
   <n>"` and `"invalid header: header size longer than max allowed size of <n>"`
   (`:52-57, 71-75`).

### Requirement 2: Completion-callback count caps

**User Story:** As an SDK user, I want the callback cap and its message to be the
`1.32.0` ones, so that the limits I see match the server I target.

#### Acceptance Criteria

1. WHEN a start carries more than Execution_Callback_Cap callbacks, THE start SHALL
   fail `INVALID_ARGUMENT` `"cannot attach more than <n> callbacks to an execution"`
   with `<n>` the cap (`chasm/lib/callback/validator.go:42-47 @ v1.32.0`;
   `tests/callbacks_test.go:210-213 @ v1.32.0`). With the stock cap, 2000 callbacks are
   admitted and 2001 are refused.
2. THE key `system.maxCallbacksPerWorkflow` SHALL no longer bound a start's callbacks,
   since `1.32.0` stock creates callbacks in its CHASM implementation and reads
   Execution_Callback_Cap there (`service/history/workflow/mutable_state_impl.go:3392-3408,
   3460-3472`; `service/history/configs/config.go:512`;
   `common/dynamicconfig/constants.go:3211-3216 @ v1.32.0`).
3. WHEN callbacks are attached to an existing run (a start that uses the running
   workflow with `attach_completion_callbacks`) and the run's total would exceed
   Execution_Callback_Cap, THE request SHALL fail `FAILED_PRECONDITION`
   `"cannot attach more than <n> callbacks to a workflow (<m> callbacks already
   attached)"` (`chasm/lib/workflow/workflow.go:136-140 @ v1.32.0`).
4. THE key `callback.maxPerExecution` SHALL be a Conformance_Override; a production
   build SHALL use 2000.

### Requirement 3: The callback URL a handler receives, and routing by URL

**User Story:** As a Nexus user, I want a worker handler to receive the same callback
URL `1.32.0` sends, and every callback delivered by its URL as `1.32.0` delivers it, so
that handlers and the address policy work unchanged.

#### Acceptance Criteria

1. WHEN Tokeira starts an operation on an endpoint whose target is a worker, THE
   `StartOperation` request SHALL carry callback URL System_Callback_URL and the
   completion token in its callback header (`components/nexusoperations/executors.go:124-141,
   262-267 @ v1.32.0`).
2. WHEN the target is an external endpoint with a configured callback template, THE
   callback URL SHALL be the addressable completion URL in Requirement 11 for
   external targets (`components/nexusoperations/executors.go:136-137, 143-160
   @ v1.32.0`).
3. WHEN a callback fires, THE delivery SHALL be chosen by its URL: System_Callback_URL
   goes to the local completion route; Internal_Callback_URL completes the in-engine
   component; any other URL is sent to that URL
   (`chasm/lib/callback/component.go:96-110`; `chasm/lib/callback/request.go:105-118
   @ v1.32.0`).
4. WHEN a callback request carries the legacy `source` header, THE header SHALL NOT
   route the request internally, matching stock `callback.inspectSourceHeader = false`
   (`chasm/lib/callback/config.go:41-48`; `chasm/lib/callback/request.go:119-122
   @ v1.32.0`).
5. WHEN a workflow started by a worker handler carries a System_Callback_URL callback
   and completes, THE caller's operation SHALL resolve exactly as it does today through
   the inbound completion route (`.kiro/specs/nexus-async-completion/`).

### Requirement 4: System_Endpoint at command time

**User Story:** As a workflow author, I want a `ScheduleNexusOperation` command naming
System_Endpoint to be checked as `1.32.0` checks it, so that a bad command fails the
workflow task with the same cause and message.

#### Acceptance Criteria

1. WHEN a command names System_Endpoint, THE endpoint registry SHALL NOT be consulted
   (`components/nexusoperations/workflow/commands.go:53-55 @ v1.32.0`).
2. WHEN that command carries a non-empty `nexus_header`, THE workflow task SHALL fail
   with cause `BAD_SCHEDULE_NEXUS_OPERATION_ATTRIBUTES` and message
   `"ScheduleNexusOperationCommandAttributes.NexusHeader must be empty when using
   __temporal_system endpoint"` (`:55-60`).
3. WHEN its `service` is not served at System_Endpoint, THE workflow task SHALL fail
   with that cause and message `service "<service>" not found`; WHEN its `operation` is
   not served by that service, `operation "<operation>" not found`; WHEN its input does
   not decode as the operation's request, `failed to decode input payload: <error>`
   (`chasm/nexus_operation_processor.go:85, 154, 198`;
   `components/nexusoperations/workflow/commands.go:61-86 @ v1.32.0`).
4. THE only service served at System_Endpoint in a production build SHALL be
   `temporal.api.workflowservice.v1.WorkflowService` with the single operation
   SWS_Operation (`chasm/lib/workflow/library.go:80-96 @ v1.32.0`). The `TestService`
   that the corpus calls is registered only in builds tagged `test_dep`
   (`chasm/lib/tests/fx.go:1-15 @ v1.32.0`), so a production `1.32.0` server answers
   it with `service "TestService" not found`.
5. WHEN a current task reaches a command naming SWS_Operation with an input that
   decodes and SWS_Gate is off,
   THE `RespondWorkflowTaskCompleted` call SHALL fail `UNIMPLEMENTED`
   `"SignalWithStart operation is disabled"`, the workflow task SHALL stay started, and
   no history SHALL be written (`chasm/lib/workflow/nexus_service.go:18, 79-82`;
   `components/nexusoperations/workflow/commands.go:86-87`;
   `service/history/api/respondworkflowtaskcompleted/workflow_task_completed_handler.go:368-375
   @ v1.32.0`). This is the Stock_Rejection.
6. WHEN SWS_Gate is on, THE command's input SHALL be checked in this order, each
   failure failing the workflow task with cause `BAD_SCHEDULE_NEXUS_OPERATION_ATTRIBUTES`
   and the corresponding message. A nil request fails with `Request is empty`. Next
   come a namespace other than the workflow's,
   `Namespace in request "<a>" does not match namespace in context "<b>"`; a non-empty
   `request_id`, `RequestID should not be set on the request`; non-empty `links`,
   `Links should not be set on the request`; then the shared
   `ValidateSignalWithStartRequest` checks (`chasm/lib/workflow/nexus_service.go:79-122
   @ v1.32.0`). An empty namespace takes the workflow's.
7. THE remaining command checks (service and operation name lengths, timeouts, header
   keys and size, the pending-operation limit) SHALL apply after these, unchanged, and
   System_Endpoint's input SHALL stay exempt from the payload size check
   (`components/nexusoperations/workflow/commands.go:94-181 @ v1.32.0`).
8. THE key `history.enableSignalWithStartFromWorkflow` SHALL be a Conformance_Override;
   a production build SHALL use `false`.
9. WHEN the completion token is stale or an earlier command fails, THE server SHALL
   return that error before any disabled-operation refusal. For example, a stale
   task returns `NOT_FOUND` even if it schedules a disabled operation
   (`service/history/api/respondworkflowtaskcompleted/api.go:203-211,442` and
   `service/history/api/respondworkflowtaskcompleted/workflow_task_completed_handler.go:173-185 @ v1.32.0`).
10. WHEN an ordinary registered endpoint receives oversized input and a disallowed
    header, THE server SHALL terminate the workflow for the oversized input
    (`components/nexusoperations/workflow/commands.go:154-181 @ v1.32.0`).
11. WHEN the system input is `json/plain`, THE server SHALL read the generated Go
    JSON field names. For example, `workflow_id` sets the workflow ID and
    `workflowId` is ignored. WHEN the encoding is `json/protobuf`, THE server
    SHALL recognize both spellings (`common/sdk/converter.go:11-17` and
    `chasm/nexus_operation_processor.go:81-87 @ v1.32.0`).

### Requirement 5: SWS_Operation at execution time

**User Story:** As a workflow author with SWS_Gate on, I want a scheduled
signal-with-start operation to complete as it does in `1.32.0`, so that the caller
sees the target's run and the link between the two workflows.

#### Acceptance Criteria

1. WHEN a scheduled operation names System_Endpoint, THE operation SHALL be run inside
   the engine without calling an external HTTP handler
   (`components/nexusoperations/executors.go:272-276,1119-1144 @ v1.32.0`).
2. WHEN SWS_Operation runs, THE engine SHALL perform `SignalWithStartWorkflowExecution`
   in the caller's namespace with the operation's request id as `request_id` and the
   caller's `NexusOperationScheduled` event link as the request's link
   (`chasm/lib/workflow/nexus_service.go:27-56, 90-108 @ v1.32.0`).
3. WHEN it succeeds, THE caller's history SHALL record `NexusOperationCompleted` whose
   result decodes as a `SignalWithStartWorkflowExecutionResponse` carrying `run_id`,
   `started` and `signal_link` (`:52-56`; `tests/signal_with_start_from_workflow_test.go:83-148
   @ v1.32.0`), and the handler link added to the operation SHALL name the target's
   signal event (`:46-50`).
4. WHEN it fails with a non-retryable service error,
   THE caller's history SHALL record `NexusOperationFailed` with the failure
   `startOnHistoryService` builds from that error
   (`components/nexusoperations/executors.go:1112 @ v1.32.0`;
   `service/history/handler.go:2543-2600 @ v1.32.0`); for example, a reuse policy that
   rejects the duplicate fails the operation, as
   `tests/signal_with_start_from_workflow_test.go:428-448 @ v1.32.0` asserts.
5. WHEN SWS_Gate was turned off after the command was accepted, THE operation SHALL
   fail with `Unimplemented: SignalWithStart operation is disabled` as a non-retryable
   server failure (`chasm/lib/workflow/nexus_service.go:32-34` and
   `components/nexusoperations/executors.go:1026-1028,1050-1060 @ v1.32.0`).
6. THE target workflow SHALL receive the backlink and request id that a direct
   `SignalWithStartWorkflowExecution` with the same link gives it (`v132-lifecycle-fidelity` Requirements on
   signal links and request ids apply unchanged).
7. WHEN the history client returns Canceled, Unknown, Unavailable, DeadlineExceeded,
   ResourceExhausted, Aborted or Internal, THE engine SHALL record the failed
   attempt, its server failure and the next attempt time without a terminal
   event. For example, Unavailable with a four-second interval can schedule
   a retry 3.5 seconds later even if the operation will time out in three seconds
   (`common/util.go:766-790`, `components/nexusoperations/executors.go:530-575,1050-1061`
   and `components/nexusoperations/statemachine.go:276-288 @ v1.32.0`).
8. WHEN a system operation carries an unparseable cron schedule, THE engine
   SHALL start without cron delay. A valid schedule delays the first task until
   the next occurrence (`chasm/lib/workflow/nexus_service.go:39-42`,
   `common/util.go:576` and `common/backoff/cron.go:33-41,67-72 @ v1.32.0`).

### Requirement 6: Endpoint-not-found answers

**User Story:** As a workflow author, I want a command or a request naming an endpoint
that does not exist to be answered as `1.32.0` answers it, so that my error handling
matches.

#### Acceptance Criteria

1. WHEN a `ScheduleNexusOperation` command names an endpoint other than System_Endpoint
   that is not registered in the namespace, THE workflow task SHALL fail with cause
   `BAD_SCHEDULE_NEXUS_OPERATION_ATTRIBUTES` and message `endpoint "<name>" not found`
   (`components/nexusoperations/workflow/commands.go:91-99 @ v1.32.0`).
2. WHEN a scheduled operation's endpoint was deleted before its start is attempted,
   THE operation SHALL fail with a non-retryable `NOT_FOUND` handler error
   `"endpoint not registered"` (`components/nexusoperations/executors.go:174-191
   @ v1.32.0`). An operation that an upgrade from release 0.9.1 has brought along waits for
   its endpoint instead (`online-upgrades` Requirement 23).
3. WHEN a cancel is attempted for an operation whose endpoint was deleted, THE cancel
   SHALL fail the same way (`components/nexusoperations/executors.go:694-711 @ v1.32.0`),
   with the same exception for an upgrade.
   A cancel for an operation on System_Endpoint SHALL NOT consult the endpoint registry
   (`:694, 737-739`).
4. WHEN an endpoint is created and a Nexus HTTP request names it immediately after the
   create returns, THE request SHALL find it. The `1.32.0` corpus no longer waits for
   the endpoint to load (`tests/nexus_api_test.go`, the `TestNexusStartOperation_Outcomes`
   and `TestNexusCancelOperation_Outcomes` bodies @ v1.32.0).
5. WHEN a Nexus HTTP request names a namespace that does not exist, THE answer SHALL
   be a `NOT_FOUND` handler error `namespace not found: "<ns>"`, and exactly one
   `nexus_requests` sample SHALL be recorded with labels `namespace`, `method`,
   `outcome = namespace_not_found`, `nexus_endpoint = _unknown_` and
   `service_name = frontend` and no other label
   (`tests/nexus_api_validation_test.go:30-57 @ v1.32.0`). THE edge SHALL record
   neither handler latency nor a request error for this lookup failure
   (`service/frontend/nexus_handler.go:361-400,634-640 @ v1.32.0`).

### Requirement 7: Standalone Nexus operations as their Stock_Rejection

**User Story:** As an operator running stock configuration, I want every standalone
Nexus operation RPC refused as `1.32.0` refuses it, so that no undocumented behaviour
appears.

#### Acceptance Criteria

1. WHEN any of `StartNexusOperationExecution`, `DescribeNexusOperationExecution`,
   `PollNexusOperationExecution`, `ListNexusOperationExecutions`,
   `CountNexusOperationExecutions`, `RequestCancelNexusOperationExecution`,
   `TerminateNexusOperationExecution` or `DeleteNexusOperationExecution` passes the
   namespace length check, THE edge SHALL authorize the caller for that method
   and namespace before checking namespace presence, existence and state
   (`service/frontend/fx.go:294-305`, `common/authorization/interceptor.go:160-184`
   and `common/rpc/interceptor/namespace_validator.go:111-137,202-217 @ v1.32.0`).
   - IF authorization fails, THE edge SHALL return `PERMISSION_DENIED` without
     looking up the namespace. For example, a denied poll gets the same answer
     for `default`, an unknown name and an empty name
     (`common/authorization/interceptor.go:44-51,322-328 @ v1.32.0`).
   - WHEN authorized, THE edge SHALL return `INVALID_ARGUMENT`
     `"Namespace is empty."` for an empty name and `NOT_FOUND` for an
     unknown name (`common/rpc/interceptor/redirection.go:259-275`, `common/rpc/interceptor/namespace.go:44-50`
     and `common/namespace/nsregistry/registry.go:327-330 @ v1.32.0`).
   - WHEN authorization and namespace validation succeed, THE edge SHALL return
     `UNIMPLEMENTED` `"Standalone Nexus operation is disabled"` before checking
     operation fields, even for an empty operation ID
     (`chasm/lib/nexusoperation/frontend.go:34,62-68,93-99,118-124,142-148,204-210,234-240,262-268,290-296,319-321 @ v1.32.0`).
2. `DescribeNamespace` SHALL advertise `capabilities.standalone_nexus_operation = false`
   (umbrella Contract Policy; `chasm/lib/nexusoperation/config.go:32-36 @ v1.32.0`).
3. THE fields `NexusOperationExecutionInfo.state_size_bytes` and
   `NexusOperationExecutionListInfo.state_size_bytes` SHALL never be emitted, because
   the only responses that carry them are refused by criterion 1.
4. THE Feature_Matrix rows for the eight RPCs SHALL name `v132-nexus` and the Stock_Rejection.

### Requirement 8: Nexus request and operation metrics

**User Story:** As an operator, I want the Nexus metrics `1.32.0` emits, so that the
dashboards I built for it work.

#### Acceptance Criteria

1. WHEN a Nexus HTTP start or cancel handler returns an error after namespace
   lookup succeeds, THE edge SHALL record one
   `nexus_request_errors` sample with the same labels as its `nexus_requests` sample; a
   request that ends without an error SHALL record none
   (`service/frontend/nexus_handler.go:106-111 @ v1.32.0`). The error-free outcomes are
   `sync_success` and `async_success` for a start and `success` for a cancel
   (`service/frontend/nexus_handler.go:491, 499, 708`;
   `tests/nexus_api_test.go:319-331, 578-590 @ v1.32.0`). For example, a cancel that
   answers `success` records no error sample, and a start that answers `handler_error`
   records one.
2. WHEN a workflow's Nexus operation reaches a terminal state, THE runtime SHALL record
   one sample of the matching `nexus_operation_success`, `nexus_operation_fail`,
   `nexus_operation_cancel` or `nexus_operation_timeout` counter and one
   `nexus_operation_schedule_to_close_latency` sample, each labelled with `namespace`,
   `nexus_endpoint`, `workflowType` (the caller's workflow type) and
   `service_name = history`. THE timeout counter SHALL also carry `timeout_type`
   and THE latency SHALL also carry `outcome`. For example, a schedule-to-close
   timeout gives `timeout_type = ScheduleToClose` on the counter and
   `outcome = timedout` on the latency
   (`temporal/fx.go:485`, `common/primitives/role.go:10`,
   `components/nexusoperations/metrics.go:22-100`,
   `chasm/lib/nexusoperation/gen/nexusoperationpb/v1/operation.pb.go:99-106`,
   `chasm/lib/nexusoperation/metrics.go:15-39 @ v1.32.0`;
   `tests/nexus_workflow_test.go:570-620 @ v1.32.0`).
3. THE fork's metrics bridge SHALL map each new engine metric to its Temporal name.
4. WHEN an asynchronous operation starts, THE runtime SHALL record
   `nexus_operation_schedule_to_start_latency` from schedule to start with the four
   caller labels in criterion 2. A completion that supplies a missing start counts
   once, using its start time or the transition time if absent
   (`components/nexusoperations/executors.go:511-518`,
   `components/nexusoperations/completion.go:148-163,207-213,261-273 @ v1.32.0`).
5. WHEN a started operation closes, THE runtime SHALL record
   `nexus_operation_start_to_close_latency` with the four caller labels and
   `outcome`. For example, an operation scheduled at second 1, started at second 3
   and completed at second 8 records delays of 2, 5 and 7 seconds for schedule to
   start, start to close and schedule to close respectively.
6. WHEN an operation closes without starting, THE runtime SHALL record
   `nexus_operation_schedule_to_start_latency` equal to schedule to close, with
   the four caller labels alone. It SHALL omit start to close
   (`components/nexusoperations/metrics.go:88-115`,
   `chasm/lib/nexusoperation/metrics.go:36-47`,
   `chasm/lib/nexusoperation/operation.go:664-678 @ v1.32.0`).
7. THE runtime SHALL record caller samples only for committed transitions, including
   those whose events wait for a workflow task to finish
   (`components/nexusoperations/completion.go:249-255 @ v1.32.0`).

### Requirement 9: Update completion callbacks with Update_Callback_Gate off

**User Story:** As an SDK user, I want callbacks I attach to an update the workflow
already knows to be recorded in history as `1.32.0` records them, so that history
matches even though the callbacks are not registered.

#### Acceptance Criteria

1. WHEN an `UpdateWorkflowExecution` request with `completion_callbacks` and a
   `request_id` names an update the run has accepted, THE run SHALL record a
   `WorkflowExecutionOptionsUpdated` event whose only content is one
   `workflow_update_options` entry with `update_id`, `attached_request_id` and
   `attached_completion_callbacks`, unless the run already holds that request id, in
   which case nothing is written (`service/history/workflow/update/update.go:435-439,
   478-499`; `service/history/api/updateworkflow/api.go:168-177 @ v1.32.0`).
2. WHEN it names an update the run has sent to a worker but not accepted, THE request
   SHALL be held with the update, a second request with the same request id SHALL not
   be held again, and each held request SHALL be recorded as in criterion 1 when the
   update is accepted (`update.go:411-433, 466-476`).
3. WHEN it names an update that completed, or one in an earlier state, THE request SHALL
   proceed with nothing attached (`update.go:440-445`).
4. THE callbacks SHALL NOT be registered, fired or counted against
   Execution_Callback_Cap, and `DescribeNamespace` SHALL keep advertising
   `workflow_update_callbacks = false`
   (`service/history/workflow/mutable_state_impl.go:3355-3373 @ v1.32.0`).
5. WHEN the attachment event is recorded, THE request id SHALL become one of the
   run's known request ids, so a later attachment with it writes nothing
   (`service/history/workflow/update/update.go:483-486 @ v1.32.0`).
6. WHEN the task start commits, THE lane SHALL mark the updates selected for
   that task sent before any repeat request can run. A worker failure or a
   timeout SHALL keep the update sent through redelivery
   (`service/history/api/recordworkflowtaskstarted/api.go:55-101,452-457`,
   `service/history/workflow/update/update.go:563-578 @ v1.32.0`).
7. WHEN the server fails a completion, THE lane SHALL discard the sent updates'
   held callbacks and answer waiting callers with `WorkflowNotReady`, even when a
   transient task waits for timeout. For example, if request `two` was held,
   accepting the redelivered update records no attachment for `two` unless the
   caller attaches again (`service/history/api/respondworkflowtaskcompleted/api.go:486-515`,
   `service/history/workflow/update/abort_reason.go:86-103`,
   `service/history/workflow/update/update.go:258-305 @ v1.32.0`).
8. WHEN the worker rejects an update or its workflow closes before acceptance,
   THE run SHALL discard the hold without recording its request id
   (`service/history/workflow/update/update.go:258-271,725-731 @ v1.32.0`).

### Requirement 10: One answer across modes, and corpus dispositions

**User Story:** As the integration seat, I want every `v132-nexus` suite clean or classified,
with each skip cited, so that the Ledger shows exactly what Tokeira answers.

#### Acceptance Criteria

1. THE HSM and CHASM modes of a suite SHALL get the same answers from Tokeira, which
   has one implementation of callbacks and Nexus operations; a mode switch SHALL change
   nothing observable.
2. THE corpus SHALL pass [eight cases with the gates off](#cases-that-run-with-the-gates-off).
   THE fork SHALL record the following Registry_Skips in `tests/testcore/tokeira_conformance_skip.go`.
   - In `TestNexusWorkflowTestSuiteHSM`, the three `CrossTree` methods check
     internal tree placement on cancellation or reset. The `AfterFrameworkFlip`
     method uses a token from one tree after rebuilding in the other. Tokeira
     has one implementation. The CHASM suite skips these methods itself
     (`tests/nexus_workflow_test.go:278-301,360-367,375-385,461-497,2046-2071,2110-2135,3325-3349,3399-3428 @ v1.32.0`).
   - `TestNexusWorkflowTestSuite{HSM,CHASM}/TestNexusOperationSystemEndpoint`
     expects a greeting from `TestService`, registered only in a `test_dep` build
     (`tests/nexus_workflow_test.go:3253-3259,3301-3303` and
     `chasm/lib/tests/fx.go:1,10-14 @ v1.32.0`). Requirement 4.4 states the production answer.
   - `TestCallbacksSuite{HSM,CHASM}/TestScheduledCallbackTokenMigration_LegacyWriteEnvelopeRead`
     decodes Temporal's internal CHASM token and checks the legacy encoding
     (`tests/callbacks_test.go:86-89,144-157 @ v1.32.0`).
   - In `TestNexusStandaloneTestSuite`, skip start, describe, cancel, terminate,
     delete, poll and the asynchronous completion token test. Skip every list
     and count case except each method's `NamespaceNotFound`. The skipped cases
     need operations or request validation behind Standalone_Gate
     (`tests/nexus_standalone_test.go:78-93,231-238,871-880,1134,1267-1584,1598-1747,1771,1883,2177-2186,2268-2276,2318-2327 @ v1.32.0`).
   - In `TestNexusWorkflowUpdateTestSuite`, nine methods need registered callbacks.
     - `TestWorkflowUpdateAsyncAttachedNexusOperation` waits for two attached
       callers to receive one result (`tests/nexus_workflow_update_test.go:348-370 @ v1.32.0`).
     - `TestWorkflowUpdateNoCallbackAttachedOnAlreadyCompletedUpdate` and
       `TestDescribeWorkflowShowsUpdateCallbacks` inspect registered callbacks
       on describe (`tests/nexus_workflow_update_test.go:448-461,551-582 @ v1.32.0`).
     - `TestWorkflowUpdateCallbackAfterResetInflightUpdate` and
       `TestWorkflowUpdateCallbackAfterResetRejectedUpdate` wait for a pending
       caller to receive success or rejection when reset reapplies an accepted
       update (`tests/nexus_workflow_update_test.go:641-665,692-705,735-763 @ v1.32.0`).
     - `TestWorkflowUpdateCallbackOnWorkflowTerminate`,
       `TestWorkflowUpdateCallbackOnWorkflowComplete`,
       `TestWorkflowUpdateCallbackOnWorkflowContinueAsNew` and
       `TestWorkflowUpdateCallbackOnWorkflowFailedWithRetry` expect the callback
       to deliver `AcceptedUpdateCompletedWorkflow` when the run closes
       (`tests/nexus_workflow_update_test.go:245-250,1026-1038,1081-1091,1145-1156,1215-1227 @ v1.32.0`).
   - `TestUpdateWorkflowSdkSuite/TestUpdateSameRequestIDDeduplicatesCallbacks`
     requires two registered callbacks for three requests with two distinct
     request IDs (`tests/update_workflow_sdk_test.go:390-395,433-466 @ v1.32.0`).
3. EVERY other failing or unfinished `v132-nexus` leaf in the baseline SHALL be replayed, its
   cause recorded in `design.md` § Replay signatures, and fixed under the requirement
   it falls in or raised to the integration seat.
4. THE `v132-nexus` suites SHALL come out clean or classified three times in a row, and their
   Ledger rows SHALL be updated.

### Requirement 11: External operation callbacks

**User Story:** As an external handler, I want a callback URL and token so that I can
complete a pending operation even when its caller has been reset.

#### Acceptance Criteria

1. WHEN the external endpoint has a callback template,
   THE publisher SHALL substitute the caller's namespace name for `{{.NamespaceName}}`
   and its ID for `{{.NamespaceID}}` and send the URL as `callback` and the completion
   token as `Nexus-Callback-Temporal-Callback-Token` on external starts
   (`components/nexusoperations/executors.go:124-160,258-265` and
   `chasm/lib/nexusoperation/config.go:161-178 @ v1.32.0`).
2. WHILE the template is unset, THE publisher SHALL fail each external start before
   sending a request, recording a Nexus outbound metric or changing the operation.
   For example, a synchronous operation stays scheduled at attempt zero with no
   failure (`components/nexusoperations/executors.go:143-146,194-197` and
   `chasm/lib/nexusoperation/operation_tasks.go:105-108 @ v1.32.0`).
3. WHEN an external handler posts a completion to
   `/namespaces/{namespace}/nexus/callback` with the returned token, THE frontend
   SHALL resolve the matching scheduled operation in that namespace. IF a reset moved
   the operation to the current run, THEN THE runtime SHALL accept the completion
   only for the same request and scheduled event
   (`components/nexusoperations/completion.go:211-223,238-247 @ v1.32.0`).
4. WHEN the handler posts a failed completion with a Nexus JSON failure, THE
   frontend SHALL preserve the cause in the Nexus operation failure. For example,
   an operation error with message `test operation failed` gives the caller that
   message and the accepted operation token. IF the SDK cannot decode the wire
   error, THEN THE frontend SHALL return HTTP 400 before history lookup.
   IF the operation is missing or the request does not match, THEN THE frontend
   SHALL return HTTP 404 before history converts the cause. For example, invalid
   encoded attributes give HTTP 404 for a completed operation or a closed run
   without a matching reset, and HTTP 400 for a pending operation on an open run
   (`service/history/hsm/tree.go:495-511`, `service/history/consts/const.go:51`
   and `components/nexusoperations/completion.go:199-247 @ v1.32.0`).
   WHEN a canceled completion supplies a failure, THE caller SHALL receive
   the cancellation failure inside the operation failure, including after
   history reload. For example, a cancellation with a reason of type
   `Rejected` keeps its details and that nested reason. IF the handler
   supplies an application failure instead, THEN THE caller SHALL receive
   a cancellation with the same message, stack trace and nested cause
   (`common/nexus/nexusrpc/completion.go:256-291`, `common/nexus/failure.go:192-287`,
   `components/nexusoperations/completion.go:55-114,199-222` and
   `components/nexusoperations/executors.go:944-960 @ v1.32.0`).
5. THE server SHALL accept the optional TOML field
   `policy.nexus_completion.callback_url_template` with no default URL. Omission
   and the literal `"unset"` mean no template. For example,
   `https://frontend/namespaces/{{.NamespaceName}}/nexus/callback` gives namespace
   `demo` the URL `https://frontend/namespaces/demo/nexus/callback`.
6. IF an expression is unterminated or names anything except `.NamespaceName`
   or `.NamespaceID`, THEN THE server SHALL refuse to load the configuration
   and name the field and offending expression, for example `{{.Cluster}}`.
7. WHERE conformance overrides are enabled, THE publisher SHALL select the
   first supplied value in order of `nexusoperation.callback.endpoint.template`,
   `component.nexusoperations.callback.endpoint.template`, then the TOML field.
   THE production publisher SHALL read only the TOML field.
8. WHEN a start fails for lack of a template, THE publisher SHALL log one
   warning naming `callback_url_template` and directing the operator to set a
   reachable frontend callback URL.
9. WHILE that start remains pending, THE outbound driver SHALL retry with
   backoff, leaving cancellation and timeouts effective
   (`service/history/queues/executable.go:724-739,813-834 @ v1.32.0`).
10. WHEN dispatching to a worker or to the system endpoint, THE publisher
    SHALL use the system route independently of the template
    (`components/nexusoperations/executors.go:129-137 @ v1.32.0`).
11. WHEN issuing a completion token, THE publisher SHALL include the namespace
    ID and workflow ID. WHEN receiving it, THE frontend SHALL decode the token,
    look up its namespace ID, compare the URL name, authorize the request and
    enforce the 4096-byte operation-token limit before any run read. An unknown
    ID gives HTTP 404. A different URL name or 4097 bytes gives HTTP 400
    (`service/frontend/nexus_completion_http_handler.go:125-212` and
    `components/nexusoperations/config.go:61-66 @ v1.32.0`).
12. WHEN the original run is deleted, THE runtime SHALL use the token identity
    to try the current run under the same request and scheduled-event checks.
    WHEN a token lacks identity, THE frontend SHALL authorize against the URL
    namespace before reading the run and return HTTP 404 for a missing original
    (`components/nexusoperations/completion.go:199-247 @ v1.32.0`).
13. WHEN a start commits during admission of a failed callback, THE runtime SHALL
    wrap the cause with the accepted token even if the callback supplies a
    different one (`components/nexusoperations/completion.go:199-222 @ v1.32.0`).
14. WHEN an untyped HTTP failure has explicit empty metadata or null details,
    THE server SHALL convert it to an application failure of type `NexusFailure`.
    With neither field the failure has no such type (`common/nexus/failure.go:198-277,289-316 @ v1.32.0`).
15. WHEN a workflow or a standalone activity with a completion callback fails, times out or
    is cancelled or terminated, THE server SHALL post the failure as v1.32.0 does, byte for
    byte: a JSON `nexus.Failure` with the message, the stack trace, `metadata.type`, the rest
    of the failure as `details` and the cause in the same form. For example, an application
    failure `no stock` gives
    `{"message":"no stock","metadata":{"type":"temporal.api.failure.v1.Failure"},"details":{"applicationFailureInfo":{}}}`
    (`common/nexus/nexusrpc/completion.go:113-182`, `common/nexus/failure.go:109-184`,
    `service/history/workflow/mutable_state_impl.go:841-957` and
    `chasm/lib/activity/activity.go:527-582 @ v1.32.0`).
16. WHEN the server posts a completion, THE request SHALL carry the headers that came with
    the callback, over those of the outcome. THE server SHALL add its user agent, the
    callback token, the operation token, the links and the times of start and close where
    the callback has no value of its own, each written as v1.32.0 writes it. For example, a
    workflow that closed 120 milliseconds after a full second gives
    `Nexus-Operation-Close-Time: 2026-01-02T03:04:05.120Z`, and the link to its start ends in
    `/history?eventID=1&eventType=WorkflowExecutionStarted&referenceType=EventReference`
    (`common/nexus/nexusrpc/completion.go:137-182` and
    `common/nexus/link_converter.go:78-94,142-166,234-242,261-267 @ v1.32.0`).
17. WHILE an upgrade from 0.9.x is unfinished, THE body of a failure SHALL be readable for
    0.9.1 too. It SHALL have the form of 0.9.1 alone at `temporal://system`, and both forms
    side by side at every other address. IF that body is over 2 MiB, which 0.9.1 refuses,
    THEN THE server SHALL post the form of v1.32.0 alone. IF that is over 2 MiB too and the
    form of 0.9.1 isn't, THEN THE server SHALL post the form of 0.9.1 alone, and at
    `temporal://system` it SHALL do so after the upgrade as well. THE server SHALL read
    either form in every release.
18. IF the server can't read the times, the links, the state, the content type or the body of
    a completion that it receives, THEN it SHALL refuse the completion with HTTP 400 and the
    message of v1.32.0, so that the sender gives up. A body over 2 MiB counts as unreadable.
    For example, a failure over the limit gets `failed to read Failure from request body`
    (`common/nexus/nexusrpc/completion.go:230-303` and
    `service/frontend/nexus_completion_http_handler.go:219-224,468-472 @ v1.32.0`). WHILE the
    upgrade of a fleet from 0.9.x is unfinished, a failed or canceled completion over 2 MiB
    SHALL get HTTP 413 instead, from the moment in which a node listens, so that a sender of
    0.9.1 tries again. Its shard moves to this release, which can write the failure in fewer
    bytes.
19. WHILE an upgrade from 0.9.x is unfinished, IF a workflow's failure would go out in the form
    of v1.32.0 alone and within 2 MiB, which 0.9.1 refuses for good, and this cluster gave out
    the callback, THEN THE server SHALL hold the callback back until the upgrade is finished.
    Describing the workflow SHALL show it as blocked, and waiting SHALL NOT count as an
    attempt. For example, a failure with a message of 600 KB waits, and one with a message of
    300 KB goes at once.
20. WHEN a receiver answers a start, a cancel or a completion with a redirect, THE server
    SHALL do what Go's `http.Client` does for v1.32.0. After 301, 302 and 303 it SHALL go on
    with a GET without the body and the headers that describe it. It SHALL follow 307 and
    308 only for a cancel, which has no body, and otherwise treat them as an unexpected
    status. It SHALL NOT send a login, a cookie or a header for a proxy to a host that is
    neither the first one nor below it, and SHALL stop at the tenth redirect. For example, a
    callback answered with 307 is tried again later at its own address, and the new address
    gets nothing (`chasm/lib/callback/fx.go:38`, `chasm/lib/nexusoperation/fx.go:131`,
    `common/nexus/nexusrpc/completion.go:56-135` and
    `common/nexus/nexusrpc/handle.go:24-33 @ v1.32.0`, with
    `net/http/client.go:512-540,597-838,1005-1045` in Go 1.26.8).

### Requirement 12: Handler links and early completions

**User Story:** As a workflow author, I want a link to the execution behind a Nexus
operation so that I can find that execution even when its completion arrives first.

#### Acceptance Criteria

1. WHEN a synchronous external result includes an Activity link, THE completed event
   SHALL carry that link (`common/nexus/links.go:16-45 @ v1.32.0`).
2. WHEN a completion arrives before the start reply, THE kernel SHALL record the
   supplied links and start time on the fabricated started event in the same transition
   as the terminal event. THE completion SHALL NOT repeat the links
   (`components/nexusoperations/completion.go:138-163,211-223 @ v1.32.0`).
3. WHEN a backing workflow delivers its callback, THE link SHALL name its start event
   for an initial callback or its options update by request ID for an attached callback
   (`service/history/workflow/mutable_state_impl.go:881-912 @ v1.32.0`).
4. WHEN a standalone activity delivers its completion, THE callback SHALL supply
   the activity's namespace, activity ID and run ID as its link and its schedule
   time as the start time (`chasm/lib/activity/activity.go:532-543 @ v1.32.0`).
5. WHEN the backing namespace cannot be resolved, THE publisher SHALL send no
   link. A registration link points to the caller and cannot identify the handler.
6. WHEN either completion route receives a nonempty `Nexus-Operation-Start-Time`,
   THE route SHALL accept HTTP dates in IMF-fixdate, RFC 850 and asctime format
   and return HTTP 400 for a malformed value. Empty and absent headers supply no
   start time (`common/nexus/nexusrpc/completion.go:237-242 @ v1.32.0`).

### Requirement 13: Delivery to the target owner

**User Story:** As a workflow author, I want SWS_Operation to reach a workflow
on any node so that placement does not change the answer.

#### Acceptance Criteria

1. WHEN another node owns the target, THE source SHALL send the committed
   operation reference to that owner over authenticated internal delivery
   (`components/nexusoperations/executors.go:1119-1144` and
   `client/history/client_gen.go:1310-1327 @ v1.32.0`). For example, a caller
   on one node can start a workflow on a second node and receive its run id.
2. WHEN the receiver handles the reference, THE receiver SHALL derive the
   request and target from the pending system operation and validate both
   execution homes, the source lease and the destination acquisition.
3. WHEN the engine repeats an invocation after a failed result save, THE
   receiver SHALL apply conflict and reuse policies to the current target
   even if the attempt number is unchanged. For example, TERMINATE_EXISTING
   replaces the run the first call started and returns `started: true`.
   USE_EXISTING signals a replacement that a client started in between
   (`components/nexusoperations/executors.go:271-276,339-345,411-423`,
   `chasm/lib/nexusoperation/operation_tasks.go:190-212`,
   `service/history/api/signalwithstartworkflow/signal_with_start_workflow.go:41-75,86-96,117-145,319-339`
   and `service/history/api/workflow_id_dedup.go:48-76,98-105,123-133 @ v1.32.0`).
4. WHEN the target answers, THE source SHALL apply the local success and
   service failure rules of Requirement 5 under the original source fence.
5. IF the call still fails after any history client retry because placement changed,
   transport failed before the deadline or a peer reported a live attempt
   obsolete or refused an unknown phase, THEN THE source SHALL record an
   unavailable attempt with backoff subject to the caller's deadline.
   Without a timeout, retries continue until delivery can proceed.
6. IF the operation is no longer pending at that attempt, THEN THE engine
   SHALL discard the reference without another effect or resolution.
7. IF a receiver understands the system phase but the reference is malformed,
   THEN THE receiver SHALL return a terminal `InvalidArgument` service failure.
8. WHEN the running target already records the operation's request id as a
   signal and conflict policy is unspecified or USE_EXISTING, THE engine SHALL
   return its run id and signal link with `started: false` without sending
   another signal. This applies even when a client supplied that id
   (`service/history/api/signalwithstartworkflow/signal_with_start_workflow.go:41-66,319-339 @ v1.32.0`).
9. WHEN the caller starts a new attempt, THE engine SHALL apply conflict
   policy to the running target and reuse policy to a closed target. For
   example, after a lost reply, TERMINATE_EXISTING replaces the running
   target and REJECT_DUPLICATE refuses a closed target even with the same id
   (`service/history/api/workflow_id_dedup.go:48-76,98-105,123-133,183-190 @ v1.32.0`).
10. WHEN invoking a local or remote system operation, THE caller SHALL
    cap the ten-second request timeout by the time left on its clock for
    a positive schedule-to-start timeout, otherwise a positive schedule-to-close
    timeout. IF less than 1.5 seconds remain, THEN THE caller SHALL record
    `NexusOperationTimedOut` for that timeout type without invoking history.
    For example, one second leaves the target untouched and exactly 1.5 seconds
    permits the call (`components/nexusoperations/config.go:15-26`,
    `components/nexusoperations/executors.go:220-230,253-276,555-557`,
    `chasm/lib/nexusoperation/operation_tasks.go:115-126,147-148`,
    `chasm/lib/nexusoperation/task_handler_base.go:116-122` and
    `chasm/lib/nexusoperation/task_handler_helpers.go:283-293 @ v1.32.0`).
11. WHEN an admitted history call reaches its request deadline, THE caller
    SHALL apply the service failure rules to
    `DeadlineExceeded: context deadline exceeded`
    (`common/rpc/grpc.go:114-125`, `common/serviceerror/convert.go:56` and
    `components/nexusoperations/executors.go:535-540,1050-1061 @ v1.32.0`).
12. WHEN the transport resends the same call, THE receiver SHALL verify its
    committed start or duplicate signal on the target lane under both leases
    and the source attempt. A retry that finds its winning start returns
    the same run id and signal link with `started: false`
    (`service/history/api/signalwithstartworkflow/signal_with_start_workflow.go:290-304,319-339 @ v1.32.0`).
13. WHEN a local or remote history call encounters a transient error and
    the retry fits the original deadline, THE caller SHALL resend the same
    reference once before recording the result. For example, an Internal
    error followed by success records only completion. Two such errors
    record one failed attempt if operation backoff fits
    (`common/resource/fx.go:328-333`, `common/util.go:45-46,179-180,338-377`,
    `client/history/retryable_client_gen.go:974-986` and
    `common/backoff/retry.go:63-101 @ v1.32.0`).
14. IF the source cannot read the record to verify a successful reply,
    THEN THE operation SHALL remain pending at the same attempt. For
    example, a read timeout after a start leaves attempt zero eligible for
    another invocation with no recorded failure, just like a failed save
    (`components/nexusoperations/executors.go:339-345` and
    `chasm/lib/nexusoperation/operation_tasks.go:61-68,199-212 @ v1.32.0`).

### Requirement 14: Nexus operation timeouts and attempt failures

As a workflow author, I want the timeouts in history to govern each attempt so
that retries cannot give a handler more time than the operation has left.

#### Acceptance Criteria

1. WHEN scheduling passes endpoint, name, duration, input, header and pending-count
   checks, THE engine SHALL use a positive effective run timeout for an absent,
   zero or longer schedule-to-close. A positive execution timeout fills a missing
   or zero run timeout and caps a longer one. For example, an execution timeout
   of ten seconds alone gives an unbounded operation ten seconds. A negative
   duration or mismatched signs fail the task before this step
   (`service/history/api/create_workflow_util.go:333-338,363-374`,
   `components/nexusoperations/workflow/commands.go:53-205` and
   `common/primitives/timestamp/duration.go:67-87 @ v1.32.0`).
2. WHERE schedule-to-close is positive, THE engine SHALL cap each longer
   schedule-to-start and start-to-close at that duration. For example, a four-second
   close turns five seconds into four and leaves zero unchanged
   (`components/nexusoperations/workflow/commands.go:206-218` and
   `chasm/lib/workflow/nexus_commands.go:186-224 @ v1.32.0`).
3. WHEN scheduling, THE engine SHALL use the same three values in history, pending
   state, timers and dispatch. WHEN replaying, THE engine SHALL keep the recorded
   values even when they exceed the run timeout
   (`components/nexusoperations/statemachine.go:46-62,140-169 @ v1.32.0`).
4. WHEN starting an operation, THE caller SHALL cap ten seconds by the time
   left since scheduling under a positive schedule-to-start, otherwise a positive
   schedule-to-close. For example, three seconds spent waiting for a five-second
   start leave two seconds for the call
   (`components/nexusoperations/executors.go:220-230,382-385 @ v1.32.0`).
5. WHEN starting an HTTP or worker operation, THE caller SHALL forward the
   scheduled headers and fill a missing or empty `Operation-Timeout` with the
   smaller of positive start-to-close and remaining positive schedule-to-close
   in whole milliseconds, using the sole limit if only one applies. With
   neither limit, only a missing key is omitted and an empty value goes
   through empty. A nonempty value such as `3s` always wins
   (`components/nexusoperations/executors.go:231-259,387-393`,
   `common/nexus/nexusrpc/api.go:122-126` and `common/nexus/util.go:14-16 @ v1.32.0`).
6. WHEN canceling an HTTP or worker operation, THE caller SHALL cap ten seconds
   by both remaining start-to-close since start and remaining schedule-to-close
   since scheduling where positive limits exist. THE caller SHALL forward all
   scheduled headers without creating an operation timeout header
   (`components/nexusoperations/executors.go:715-726,773,836-851` and
   `common/nexus/nexusrpc/handle.go:30-34 @ v1.32.0`).
7. IF less than 1.5 seconds remain for a call, THEN THE caller SHALL skip
   dispatch, log at debug and record the outbound outcome `operation-timeout`.
   Exactly 1.5 seconds permits the call, including on worker and system targets
   (`components/nexusoperations/config.go:15-26`,
   `components/nexusoperations/executors.go:271-278,318-337,734-737,784-792,962-968,998-1006 @ v1.32.0`).
8. WHEN a start falls below that minimum, THE engine SHALL time out the operation
   and report the selected timeout type on the committed timeout counter
   (`components/nexusoperations/executors.go:502-510,555-557,646-669 @ v1.32.0`).
9. WHEN a cancel falls below that minimum, THE engine SHALL fail only the
   cancellation with a non-retryable `CallError`. A positive schedule-to-close
   names the timeout even when start-to-close leaves less time
   (`components/nexusoperations/executors.go:45-47,718-725,858-889,1081-1089 @ v1.32.0`).
10. WHEN scheduling an operation, THE engine SHALL record the caller's
    `nexus_header` on `NexusOperationScheduledEventAttributes` with lowercase
    keys and unchanged values. For example, `X-Tenant: Acme` becomes
    `x-tenant: Acme` (`components/nexusoperations/workflow/commands.go:162-167,231`
    and `chasm/lib/workflow/nexus_commands.go:157-162,224 @ v1.32.0`).
11. WHEN an HTTP request reaches its deadline, THE engine SHALL record
    `request-timeout` and a retryable `CallError` for that attempt. Start
    reports `request timed out`. For example, a cancel reports
    `Post "https://h/svc/op/cancel": context deadline exceeded`
    (`components/nexusoperations/executors.go:50,558-576,861-865,890-895,975-977,1007-1009,1081-1089 @ v1.32.0`
    and `net/http/client.go:622-638` and `net/url/url.go:40` in Go 1.26.8).
12. IF an admitted header is invalid for HTTP, THEN THE engine SHALL record
    a retryable request failure without sending the request or exposing the
    value. For example, a newline in `x-tenant` on cancellation produces
    `Post "https://example.org/svc/op/cancel": net/http: invalid header field value for "X-Tenant"`
    (`components/nexusoperations/workflow/commands.go:162-181`,
    `components/nexusoperations/executors.go:558-576,861-865 @ v1.32.0` and
    `net/http/transport.go:573-585,607-610`, `net/http/client.go:622-638,729-739`
    and `net/url/url.go:40` in Go 1.26.8).
13. WHEN a worker polls, THE engine SHALL return eligible caller headers,
    the remaining request timeout under both `request-timeout` and
    `Request-Timeout`, and a parseable operation timeout reduced by queue
    time in whole milliseconds. For example, half a second in matching
    turns `3s` into `2500ms`. An unparseable value passes through unchanged
    (`service/frontend/nexus_handler.go:254-265,418-429,642-658`,
    `service/matching/task_queue_partition_manager.go:1099-1113` and
    `service/matching/matching_engine.go:2781-2790 @ v1.32.0`).
14. WHEN an HTTP or worker call can start, THE caller SHALL check the budget
    again after loading the scheduled event and compute all outgoing timeouts
    from the time left. For example, a 501 ms read from a two-second budget
    leaves too little time to send the request
    (`components/nexusoperations/executors.go:220-247,382-393,715-736,844-851 @ v1.32.0`).
15. WHEN issuing a request, THE caller SHALL set `user-agent` to
    `temporalio/server`, add the request id and scheduled event link on start
    or the operation token on cancel, and apply the scheduled headers.
    Start SHALL set `temporal-nexus-failure-support` to `true` even when the
    caller supplied `false`. THE frontend SHALL remove the internal headers
    and separate content and callback headers on start
    (`common/nexus/nexusrpc/client.go:37,276-284`, `common/nexus/nexusrpc/handle.go:25-34`,
    `components/nexusoperations/executors.go:248-266,773`,
    `common/nexus/nexusrpc/server.go:206-211,247-250` and
    `common/dynamicconfig/constants.go:1061-1071 @ v1.32.0`).
16. WHEN matching expires before a worker answers a start or cancel, THE
    engine SHALL record a retryable handler failure with type `UPSTREAM_TIMEOUT`,
    message `upstream timeout` and outcome `handler-error:UPSTREAM_TIMEOUT`.
    THE engine SHALL use the buffered deadline for the failure and backoff.
    For example, a first request with a ten-second budget expires after nine
    seconds. Describe shows completion at nine seconds and the next attempt
    at or after 9.8 seconds and before ten seconds even if discovery runs late
    (`service/matching/matching_engine.go:2663-2665,2713-2717`,
    `service/frontend/nexus_handler.go:483-486,702-705`,
    `components/nexusoperations/statemachine.go:91-95,276-288,537-541,626-638` and
    `service/history/api/describeworkflow/api.go:761-764,801-804 @ v1.32.0`).
17. WHEN a handler returns a retryable error or an unexpected response, THE
    engine SHALL record the direct failure and schedule backoff on start or
    cancel even when the operation timer can fire first. For example, a 503
    backs off with `UNAVAILABLE`, and a 201 with an empty token backs off with
    `CallError`. A non-retryable handler error ends only the request it
    rejects. An oversized result or operation token fails the start
    (`common/nexus/nexusrpc/client.go:291-345,425-462` and
    `components/nexusoperations/executors.go:308-315,529-576,858-895,962-1021,1050-1089 @ v1.32.0`).
18. WHEN the operation resolves or its run closes, THE broker SHALL withdraw
    queued offers and accept a polled task's first reply before its deadline.
    This withdrawal applies to offers in the node's own broker. For example,
    when an async callback completes first, the worker's start reply succeeds
    without another transition. WHEN a reply arrives at or after expiry, THE
    broker SHALL refuse it with `Nexus task not found or already expired`.
    IF cleanup misses a route, THEN THE broker SHALL reclaim it on the first
    full scan at least one maximum request interval past expiry. A route whose
    operation still has a row stays until the failed attempt is recorded
    (`service/matching/matching_engine.go:2669-2671,2693-2718,2803-2820` and
    `tests/nexus_workflow_test.go:1457-1474 @ v1.32.0`).
19. WHEN reporting a POST send failure other than a start deadline,
    THE caller SHALL include the quoted URL and the cause with any URL
    password masked. For example, a refused request reports
    `Post "http://user:***@127.0.0.1:8181/svc/op": dial tcp 127.0.0.1:8181: connect: connection refused`
    (`components/nexusoperations/executors.go:1081-1089 @ v1.32.0` and
    `net/http/client.go:622-638,1047-1054`, `net/url/url.go:40` in Go 1.26.8).
20. WHEN a synchronous start returns a failed `nexus.OperationError`, THE
    engine SHALL record the handler message in a non-retryable application
    failure of type `OperationError`, unless the wrapper identifies its cause
    as the original failure. For example, a wrapper marked `unwrap-error: true`
    with a cause reports that cause directly inside the operation failure
    (`components/nexusoperations/completion.go:55-82` and
    `common/nexus/failure.go:192-230 @ v1.32.0`).
21. WHEN a Nexus failure identifies `temporal.api.failure.v1.Failure`, THE
    engine SHALL decode its proto JSON details and restore the message, stack
    and nested causes. For example, a handler error wrapping `MyError` retains
    that application type and its encoded attributes
    (`common/nexus/failure.go:109-183,192-207,251-259,280-287 @ v1.32.0`).
22. WHEN a start returns a synchronous cancellation, THE engine SHALL record
    the handler failure on `NexusOperationCanceled`. For example, an older
    handler's application error becomes a cancellation with the same message,
    stack and cause (`components/nexusoperations/completion.go:55-114 @ v1.32.0`).
23. WHEN a start or cancellation backs off, THE runtime SHALL choose a delay
    of at least 80 percent and less than 100 percent of the capped interval.
    WHEN the operation is pending, Describe SHALL report the last start attempt's
    stored completion time across backoff, rescheduling and async acceptance.
    WHILE the next start is in flight, Describe SHALL retain the last failure.
    For example, after a 503 the scheduled retry shows the failure and its
    completion time with no next attempt time. Async acceptance clears the
    failure and another failed attempt replaces it.
    IF the record lacks that time, THEN Describe SHALL omit the field
    (`common/backoff/retrypolicy.go:141-184`,
    `components/nexusoperations/statemachine.go:91-95,259-288,364-375,626-638` and
    `service/history/api/describeworkflow/api.go:759-765,798-805 @ v1.32.0`).
24. WHEN a Nexus failure has unrecognized metadata or only opaque details,
    THE engine SHALL return an application failure of type `NexusFailure`.
    For example, empty metadata alone gives that type without a payload.
    WHEN there is a payload, THE engine SHALL preserve the full nested cause
    in its JSON and omit the outer message and stack trace
    (`common/nexus/failure.go:198,261-316 @ v1.32.0` and
    `nexus/api.go:15-26` in Nexus SDK Go v0.6.0).
25. IF the client cannot decode a typed handler or operation error, THEN THE
    engine SHALL record a retryable `CallError` attempt, including for a worker
    reply. THE client SHALL check each occurrence of the handler fields
    `type` and `retryableOverride` and the operation error field `state` in
    document order, ignoring case, and name the first mistyped field in the
    diagnostic. For example, `{"State":"canceled"}` reports cancellation,
    `{"state":1,"state":"failed"}` reports a type error for `state`, and
    `{"type":"a","RetryableOverride":1,"type":2}` reports `retryableOverride`
    (`common/nexus/nexusrpc/failure_converter.go:27-44,134-186 @ v1.32.0`
    and `encoding/json/decode.go:248-252,666-703,737-738,767-770` in Go 1.26.8).
    IF the frontend cannot marshal a worker's nested details or receives no
    start outcome, THEN THE engine SHALL record a retryable `INTERNAL` attempt
    (`service/frontend/nexus_handler.go:488-526,560-564,812-829`,
    `common/nexus/nexusrpc/server.go:172-176`,
    `common/nexus/nexusrpc/failure_converter.go:134-186`,
    `common/nexus/nexusrpc/client.go:98-133,346-355` and
    `components/nexusoperations/executors.go:561-576,861-868,1062-1089 @ v1.32.0`).
26. WHEN a start, cancellation, callback or worker reply carries a failure,
    THE engine SHALL preserve opaque SDK details and apply the same depth and
    encoded size limits to the converted chain. A handler at the root gets
    one reserved slot. For example, a handler with 90 causes fits the depth
    limit and a handler with 91 causes exceeds it.
    IF history cannot convert a matching callback, THEN THE frontend SHALL
    return HTTP 400. IF history cannot convert an accepted worker reply,
    THEN THE frontend SHALL return success to the worker
    (`service/frontend/nexus_completion_http_handler.go:236-249,336-351`,
    `common/nexus/failure.go:338-348`,
    `common/nexus/nexusrpc/server.go:137-139` and
    `service/matching/matching_engine.go:2803-2826 @ v1.32.0`).
27. IF history conversion fails on a start or cancellation, THEN THE engine
    SHALL retry the delivery task with the same generation and leave the
    operation's attempt count, failure and retry time unchanged. For example,
    an unknown field in encoded handler attributes leaves Describe unchanged.
    After ten consecutive errors the next delivery waits for the history task
    backoff. Other deliveries SHALL NOT reset its failure count,
    cancel its delay or release a worker's reply hold. THE driver SHALL
    continue dispatching other eligible starts and cancellations. For example,
    5,000 stopped starts in one namespace leave a start in another namespace
    eligible for delivery
    (`common/nexus/failure.go:231-259`,
    `components/nexusoperations/executors.go:339-345,565-576,861-868`,
    `service/history/queues/executable.go:574-581,613-623,723-739,795-840` and
    `common/dynamicconfig/constants.go:2860-2869 @ v1.32.0`).
28. WHEN matching accepts a completed response to a cancel task, THE engine
    SHALL record a successful cancellation request regardless of the response
    variant. For example, a start response acknowledges the cancellation
    request and leaves the operation pending
    (`service/matching/matching_engine.go:2710-2717`,
    `service/frontend/nexus_handler.go:702-709` and
    `components/nexusoperations/executors.go:897-916 @ v1.32.0`).
29. WHEN an external endpoint URL has a malformed password escape, THE
    frontend SHALL refuse creation and update with `INVALID_ARGUMENT` and
    the URL parser's diagnostic. For example, `https://user:p%zz@h` gives
    `invalid target URL: parse "https://user:p%zz@h": invalid URL escape "%zz"`
    (`service/frontend/nexus_endpoint_client.go:90-92,119-121,351-373`,
    `common/rpc/request_issues.go:27-32 @ v1.32.0` and Go 1.26.8
    `net/url/url.go:40,67-71,106-123,512-545`).
30. WHEN reporting a POST failure, THE caller SHALL escape the decoded
    host. For example, `https://ex%c3%a4mple.test/x` appears as
    `https://ex%C3%A4mple.test/x` (Go 1.26.8 `net/url/url.go:636-639,831-837`
    and `net/http/client.go:622-638,1047-1054`).
31. WHEN a start, cancellation or callback reports an unexpected HTTP
    status, THE caller SHALL quote the status for that HTTP version.
    HTTP/1 keeps the reason the HTTP parser supplies. For example,
    `502 Upstream Broke` gives `unexpected response status: "502 Upstream Broke"`.
    IF the reason contains a byte above 0x7F or is empty after a trailing
    space, THEN THE caller SHALL quote only the code, as for a bare status.
    For example, `502 Gütter` and `502 ` both give
    `unexpected response status: "502"`. The parser discards the distinction
    (httparse 1.10.1 `src/lib.rs:839-883`). HTTP/2 uses the
    number, a space and Go's status text. Examples include
    `unexpected response status: "599 "` and
    `unexpected response status: "413 Request Entity Too Large"`
    (`common/nexus/nexusrpc/completion.go:81-86`,
    `common/nexus/nexusrpc/handle.go:39-46` and
    `common/nexus/nexusrpc/client.go:98-103,375-376,425-452 @ v1.32.0`,
    Go 1.26.8 `net/http/response.go:168-175`, `net/http/h2_bundle.go:9695`
    and `net/http/status.go:81-210`).
32. WHEN synchronous result metadata contains case variants of the same
    content field, THE listener SHALL send one value for that field.
    For example, `Type=b` and `type=a` give one `Content-Type` header
    (`common/nexus/nexusrpc/server.go:73-83` and
    `common/nexus/nexusrpc/api.go:65-69 @ v1.32.0`).
33. WHEN an external endpoint URL parses without a scheme, THE frontend
    SHALL refuse creation and update with `INVALID_ARGUMENT`. For example,
    `foo` and `//h/x` both give
    `invalid target URL scheme: "", expected http or https`
    (`service/frontend/nexus_endpoint_client.go:351-362 @ v1.32.0`).
34. WHEN a synchronous result or a successful callback carries
    `application/x-temporal-payload`, THE reader SHALL accept fields of
    the declared wire type and skip unknown fields and other wire types.
    For example, `10 01` and `08 01` each decode to an empty payload.
    Skipped bytes count toward the raw body limit
    (`common/nexus/payload_serializer.go:58-63 @ v1.32.0`,
    protobuf-go v1.36.11 `internal/impl/decode.go:136-230`).
35. IF a payload has a truncated field, an invalid tag, an unmatched
    end marker, excessive nesting or a metadata key outside UTF-8, THEN
    THE caller SHALL retry a synchronous result and THE callback handler
    SHALL return HTTP 400 with `invalid result content`. For example,
    `12 02 01` lacks the second data byte
    (`components/nexusoperations/executors.go:561-576,1233-1237` and
    `service/frontend/nexus_completion_http_handler.go:219-224 @ v1.32.0`,
    protobuf-go v1.36.11 `encoding/protowire/wire.go:113-158` and
    `internal/impl/codec_gen.go:5052-5064`).
36. WHEN a nonempty external URL within the length limit parses with
    scheme `http` or `https`, THE frontend SHALL accept the URL on creation
    and update. For example, `http://` and `http://h:99999` pass validation
    (`service/frontend/nexus_endpoint_client.go:351-362 @ v1.32.0`).
    WHEN a start or cancellation targets `http://`, `https://` or a port
    outside the transport's range, THE runtime SHALL record a retryable
    call error and schedule backoff without contacting any host.
    For example, Tokeira sends no request for service `billing` at `http://`.
    This deliberately keeps the workflow's service name from choosing
    the host. Temporal joins that name into the URL and posts to
    `http://billing/op` for operation `op`
    (`common/nexus/nexusrpc/client.go:258-265,286-289` and
    `common/nexus/nexusrpc/handle.go:25-26,34 @ v1.32.0`,
    Go 1.26.8 `net/url/url.go:823-842,1233-1251`).

### Requirement 15: Stop delivery when history cannot record the answer

As an operator, I want a stopped Nexus delivery to stay
stopped through ownership changes so that recovery does not call the
handler again.

#### Acceptance Criteria

1. WHEN history cannot convert the answer to the same start or cancellation
   for the 70th time, THE runtime SHALL commit a stop for that delivery under
   the original ownership and attempt fences. For example, the 70th malformed
   start answer removes the start from discovery.
2. WHILE the count is below 70, THE runtime SHALL retain it only for the
   current acquisition. For example, renewal keeps 69 failures and takeover
   starts at zero.
3. WHILE the stop is present, THE engine SHALL exclude the delivery from
   discovery and reconstruction, including after restart or takeover.
4. WHEN a delivery stops, THE engine SHALL preserve history and the public
   operation and cancellation state. For example, a first start stays
   scheduled with no completed attempts, failure or next attempt time.
5. WHILE the start is stopped, THE engine SHALL keep a cancellation request
   pending without sending it to the handler.
6. WHEN an applicable timeout fires or a valid completion arrives, THE engine
   SHALL resolve the operation and remove the stop with the pending record.
7. WHERE no stop is present, THE store SHALL preserve the encoded run and
   snapshot layouts, including the representation of attempt times.
8. WHEN ticks and wakes alternate, THE driver SHALL share an allowance of
   112 between them per tick interval. Each successful follow-on read SHALL
   cost the number of descriptors returned, with a minimum of one. For
   example, a request for seven that returns two costs two. An empty page
   costs one. A home that fills before the read spends nothing.
9. WHEN storage confirms a newly committed stop, THE runtime SHALL log one
   error with the namespace, workflow ID, run ID, operation ID, start or cancel,
   completed attempt count, conversion failure count and last conversion error
   if available. THE runtime SHALL keep and log at most 1,000 bytes of that
   error, ending a shortened value at a UTF-8 character boundary with
   `... <truncated>` inside the limit. The message SHALL explain that the
   operation stays pending until it completes, times out or is canceled,
   or the run is reset. THE runtime SHALL count one stop by namespace and
   method only. For example, if the first write fails and the retry commits,
   only the retry produces the error log and increments the counter.
   Temporal logs and counts the terminal task failure when the
   unexpected error count reaches the limit
   (`service/history/queues/executable.go:229-234,574-582,614-620` and
   `service/history/tasks/utils.go:31-39 @ v1.32.0`).
10. WHEN reset rebuilds a pending operation from history, THE runtime SHALL
    allow delivery again if the operation is eligible. For example, a reset
    after scheduling and before start makes the start eligible again when the
    reset reapplies no start or outcome for the operation.

### Requirement 16: Nexus tasks reach their workers from any node

**User Story:** As an operator of several nodes, I want a Nexus task to reach a worker
of its queue, and the worker's answer to reach the caller, on whichever nodes the
caller and the worker are, so that an operation doesn't depend on two shards being on
one node.

#### Acceptance Criteria

1. WHEN the Waiting_Node is also the Queue_Home, THE node SHALL hand the Nexus_Task to
   its workers itself, without a call to another node.
2. WHEN another node is the Queue_Home, THE Waiting_Node SHALL send it the task in a
   Dispatch_Call and keep the call open until a worker has answered or the
   Dispatch_Window ends. For example, the node that owns a caller's run sends the start
   of operation `op` to the node where the workers of queue `billing` poll. This applies
   to starts, cancels, requests over HTTP and attempts to start compute
   (`service/matching/matching_engine.go:2645-2718 @ v1.32.0`).
3. THE Queue_Home SHALL hand the task of one Dispatch_Call to at most one worker, and
   SHALL return that worker's answer in the same call.
4. THE Waiting_Node alone SHALL measure the Dispatch_Window and count the attempt, once
   for each window and when the window ends. WHEN it ends while a Dispatch_Call is open,
   THE Waiting_Node SHALL record one failed attempt with the handler error
   `UPSTREAM_TIMEOUT`, "upstream timeout", or return that error to an HTTP caller. The
   result is the same when no worker polled and when a worker took the task and stayed
   silent. IF the record of the failed attempt can't be written, THEN THE Waiting_Node
   SHALL try again after 2 to 64 seconds, however many other operations wait, and SHALL
   NOT start the attempt again in between (`service/matching/matching_engine.go:2645-2718`,
   `service/matching/pri_matcher.go:445-513` and
   `service/frontend/nexus_handler.go:483-486,702-705 @ v1.32.0`).
5. WHEN the queue gets another home before the task is handed out, THE Waiting_Node
   SHALL give the task to the new home within the same attempt and the same window. This
   also holds when the Waiting_Node itself was the old home. For example, a queue that
   moves 2 seconds into the window leaves its new home up to 7 seconds. If it moves
   because the old home stops, the new one has up to 6, since the task is sent again a
   second later (criterion 10).
6. WHEN a Dispatch_Call is refused or breaks off, or the queue has no home, THE
   Waiting_Node SHALL send the task again a second later, and go on until the window
   ends. For example, a queue whose home crashed gets its next home when the lost
   node's lease has run out, and an operation whose window is open then starts within a
   second. If the lost node doesn't answer at all, a try to connect ends after 5
   seconds, for every call that waits for it, and a call that was already open stays open
   until the window ends and counts as `UPSTREAM_TIMEOUT`. At `1.32.0` too, keepalive
   between nodes is off by default
   (`common/dynamicconfig/constants.go:316-327 @ v1.32.0`). WHEN the queue gets another
   home while a Dispatch_Call still waits for a connection, THE Waiting_Node SHALL end
   that call and send the task to the new home. For example, 20 HTTP requests wait for a
   node that doesn't answer, and all 20 are at the queue's next home within a second.
7. Criterion 8 goes first. IF the window ends without an open Dispatch_Call, THEN THE
   Waiting_Node SHALL record one failed attempt, or answer the HTTP caller, with the
   retryable handler error that the last call left: `RESOURCE_EXHAUSTED`, "resource
   exhausted", when the Queue_Home had no room; `INTERNAL`, "internal error", when the
   home answered with an error that this spec doesn't name; and `UNAVAILABLE`, "service
   unavailable", in every other case
   (`common/nexus/failure.go:348-355,366-373,398-405 @ v1.32.0`). A call that the
   Queue_Home ended because its own clock reached the window's end counts as open
   (criterion 4).
8. IF the Queue_Home runs a release without the Dispatch_Call, THEN THE Waiting_Node
   SHALL record no failed attempt for an operation, and SHALL send the task when the
   queue has another home. An HTTP caller SHALL get `UPSTREAM_TIMEOUT` at the end of its
   window. The operation's own timeouts still apply. For example, an operation scheduled
   during an upgrade starts when the queue's node has been replaced, without a backoff
   that grew in the meantime.
9. IF the Queue_Home's process ends or the connection to it breaks after it handed the
   task to a worker, THEN that worker's answer SHALL NOT count, and THE Waiting_Node SHALL
   send the task again as in criterion 6. For example, the handler of `op` runs at a
   worker, the home crashes, and the handler can run a second time at another worker. A
   handler has to expect this at `1.32.0` too (`common/util.go:49-50,188-202` and
   `client/matching/retryable_client_gen.go:239-252 @ v1.32.0`).
10. WHEN a node loses a queue but goes on running, while a worker has one of its tasks,
    THE node SHALL keep the Dispatch_Call open and accept the worker's answer until the
    window ends or the node begins to stop. WHEN a Queue_Home begins to stop, THE
    Queue_Home SHALL at once end every Dispatch_Call whose answer hasn't arrived, with
    `UNAVAILABLE`, whether a worker has the task or not, and SHALL refuse new ones. THE
    Waiting_Node SHALL then send the task again as in criterion 6. For example, a home
    stops 5 seconds into the window while a worker runs the handler of `op`. A second
    later the task goes to the queue's next home, the handler runs a second time there,
    and the first worker's answer gets `NOT_FOUND`. No attempt has failed. At `1.32.0` a
    host that stops drops such a call within 2 seconds, its queues have a new host from
    the beginning of the stop, and the handler runs a second time too
    (`service/matching/service.go:87-131`,
    `service/matching/matching_engine.go:355-372,2689-2718,2803-2827`,
    `client/matching/client_gen.go:504-541` and
    `client/matching/retryable_client_gen.go:239-252 @ v1.32.0`). An operator can set
    `matching.alignMembershipChange` there, and then the host keeps its queues until the
    next multiple of that duration. Its default is 0
    (`common/dynamicconfig/constants.go:1405-1415` and
    `common/util/util.go:32-36 @ v1.32.0`).
11. WHEN the caller's shard leaves the Waiting_Node or the HTTP caller goes away, THE
    Waiting_Node SHALL end the Dispatch_Call, and THE Queue_Home SHALL then hand out the
    task no more and accept no answer for it. The shard's new owner SHALL deliver an open
    operation again at the same attempt. WHEN the operation ends while a Dispatch_Call is
    open, THE Waiting_Node SHALL keep the call open until the worker has answered or the
    window ends, and SHALL drop the answer. The worker's first answer in time succeeds
    (Requirement 14.18). A task that no worker has yet can still reach one, as at
    `1.32.0`. For example, the callback of an asynchronous operation arrives before the
    worker's start reply, and that reply still succeeds
    (`tests/nexus_workflow_test.go:1457-1474 @ v1.32.0`).
12. WHEN `RespondNexusTaskCompleted` or `RespondNexusTaskFailed` reaches a node that
    doesn't know the task, THE node SHALL send the request on once to the Queue_Home of
    the token's queue, with the worker's own credentials, and return its answer
    unchanged. A request that was sent on SHALL NOT be sent on again.
13. THE Queue_Home SHALL authorize and check a request that was sent on as if the worker
    had called it directly. For example, a worker whose credentials allow only build
    `b1` can't answer a task that build `b2` took.
14. IF the task is unknown, expired or already answered at the Queue_Home, THEN THE
    worker SHALL get `NOT_FOUND`, "Nexus task not found or already expired"
    (`service/matching/matching_engine.go:2803-2828 @ v1.32.0`). IF the queue has no
    home or its home can't be reached, THEN THE worker SHALL get `UNAVAILABLE`, so that
    it sends the answer again.
15. THE Queue_Home SHALL choose the version for a waiting task from the deployment's
    routing and choose again when the routing changes
    (`service/matching/task_queue_partition_manager.go:1084-1165 @ v1.32.0`). A waiting
    task SHALL count once in the demand for workers of that version, on whichever nodes
    it is known.
16. WHEN a worker gets a request that came over HTTP or an attempt to start compute,
    THE Queue_Home SHALL write the remaining time of the window into `request-timeout`
    and `Request-Timeout` in the form of Go's `Duration.String`, and SHALL reduce a
    parseable `operation-timeout` by the time since the window began, in whole
    milliseconds, as it does for operations of workflows (Requirement 14.13). For
    example, 90 seconds are written as `1m30s`
    (`service/matching/matching_engine.go:2781-2790 @ v1.32.0`).
17. THE runtime SHALL keep at most 100 starts and 100 cancels for workers open at once
    for each caller namespace and endpoint on one node. An operation over the limit
    SHALL wait without a failed attempt, and its window SHALL begin when it gets a
    place. The limit applies to queues at home on the same node as well. For example, of
    1,000 operations for an endpoint without workers, 900 still wait for their first
    attempt after 5 seconds (`common/dynamicconfig/constants.go:2363-2372`,
    `service/history/outbound_queue_factory.go:75-190` and
    `service/history/queues/grouper.go:41-57 @ v1.32.0`).
18. WHILE 20,000 operations wait for one endpoint without workers, THE runtime SHALL
    hand an operation of the same shard for another endpoint to its waiting worker
    within 10 seconds of its scheduling, and other kinds of outbound work SHALL keep
    their turn. For example, the start of a child workflow doesn't wait behind them. An
    operation that the node has to find again SHALL start within one pass over the
    shard's rows after a change of owner and for a later attempt, and within two passes
    after a lost notice.
19. THE Queue_Home SHALL keep at most 4,096 Dispatch_Calls open, and at most 256 MiB of
    requests that no worker has taken yet. Beyond that it SHALL accept a call only while
    more workers wait for its queue than tasks do, up to 8,192 calls, and refuse the
    others with `RESOURCE_EXHAUSTED`. For example, HTTP callers of queues without workers
    can use up the 4,096 places, and an operation for a queue with a waiting worker still
    starts.
20. THE node that receives a Dispatch_Call SHALL refuse it without the cluster's peer
    credentials. A node's address SHALL come only from the cluster's routing, never from
    a token or a call.
21. THE runtime SHALL count Dispatch_Calls by outcome, operations that wait for a place
    under criterion 17, and windows that ended without an open call. No label SHALL name
    the queue.
22. A window that ends with `UPSTREAM_TIMEOUT` or `INTERNAL` SHALL count as a failure of
    the endpoint under `v132-lifecycle-fidelity` Requirement 30. A window that ends
    because the Queue_Home was missing, out of reach, full or of release 0.9.1 SHALL
    neither count nor clear the streak, and the operation SHALL be tried again as before.
    For example, the node of queue `billing` crashes and 50 operations end their window
    before the queue has its next home. The endpoint isn't paused, and the operations go to
    the new home as soon as their backoff is over. If the crashed node's address doesn't
    answer instead of refusing connections, a window that ends during a try to connect
    ends with `UPSTREAM_TIMEOUT` (criterion 4), so six of them in a row pause the endpoint.

### Requirement 17: Every node knows the endpoints, also after a restart

**User Story:** As an operator, I want an endpoint that I create once to exist for the
whole cluster until I delete it, so that a workflow can use it on whichever node it runs.

#### Acceptance Criteria

1. THE cluster's store SHALL keep every endpoint with its ID, name, version, description,
   target and both times. WHEN a node has answered `CreateNexusEndpoint`,
   `UpdateNexusEndpoint` or `DeleteNexusEndpoint`, THE change SHALL be stored, and
   `GetNexusEndpoint` and `ListNexusEndpoints` SHALL show it at once on every node, also
   after a restart of all nodes
   (`service/matching/nexus_endpoint_client.go:84-235` and
   `service/frontend/nexus_endpoint_client.go:165-228 @ v1.32.0`). An answer SHALL have a
   description that is present and empty if the client gave one, and none if the client gave
   none (`service/frontend/nexus_endpoint_client.go:230-240,460-470 @ v1.32.0`).
2. WHEN two nodes create an endpoint of the same name at the same time, exactly one of them
   SHALL succeed, and the other caller SHALL get `ALREADY_EXISTS`
   (`service/matching/nexus_endpoint_client.go:99-101 @ v1.32.0`). WHEN two nodes update
   one version of an endpoint at the same time, exactly one SHALL succeed, and the other
   caller SHALL get `FAILED_PRECONDITION`
   (`service/matching/nexus_endpoint_client.go:155-157 @ v1.32.0`).
3. WHEN a node looks for an endpoint that it doesn't know, THE node SHALL ask the store
   before it says that there is none, and SHALL NOT remember that there was none. So a new
   endpoint works on every node as soon as its creation has been answered. For example, a
   client creates `payments` on one node, and a workflow on another node schedules an
   operation there a millisecond later. This is a choice. At `1.32.0` a host fails that
   workflow task with `endpoint "payments" not found` until its background poll has
   brought the endpoint (`common/nexus/endpoint_registry.go:150-171,224-268 @ v1.32.0`).
4. A node SHALL use what it has read of an endpoint for at most 2 seconds, counted from the
   moment the read began. So a change or a deletion reaches every other node within 2
   seconds, and the node that made it at once. IF the store doesn't answer after these 2
   seconds, THEN THE node SHALL NOT go on with the old entry. This is a choice too. Every
   host of `1.32.0` follows the whole table with a long poll, and keeps what it last heard
   for as long as the table's owner is out of reach
   (`common/nexus/endpoint_registry.go:224-268 @ v1.32.0`). Tokeira has no such poll. A
   node reads only the endpoints that it uses, and no other node has to be there for that.
   One pass that counts the work waiting for a version's workers SHALL look once for each
   endpoint and keep the answer to its end, which can take longer. The counts are only
   advice for the number of workers.
5. WHEN several callers at one node look for the same endpoint at the same time, THE node
   SHALL read the store once for all of them. If that read finds nothing, a caller that
   came after it began SHALL wait for one more read, which the others share as well.
6. THE start of a node SHALL read no endpoint, so that it takes no longer with many of them.
7. IF the store doesn't answer, THEN nobody SHALL be told that an endpoint is missing:
   - `CreateNexusEndpoint`, `UpdateNexusEndpoint` and `DeleteNexusEndpoint` answer
     `UNAVAILABLE`. The change may still have been made
     (`common/persistence/sql/common.go:52-80 @ v1.32.0`).
   - `GetNexusEndpoint` answers `INTERNAL`, ``error looking up Nexus endpoint with ID
     `<id>` ``, and `ListNexusEndpoints` `INTERNAL`, "error listing Nexus endpoints"
     (`service/frontend/nexus_endpoint_client.go:173-178,210-213,287-290 @ v1.32.0`).
   - `RespondWorkflowTaskCompleted` with a command that names an endpoint answers
     `UNAVAILABLE`. The workflow task doesn't fail, and the worker sends its answer again
     (`components/nexusoperations/workflow/commands.go:92-106 @ v1.32.0`).
   - A start or a cancel that is due stays as it is, without a counted attempt, and is
     tried again
     (`components/nexusoperations/executors.go:183-191,703-712 @ v1.32.0`).
   - A request over HTTP that names the endpoint's ID gets `INTERNAL`, "internal error"
     (`service/frontend/nexus_operation_http_handler.go:170-193 @ v1.32.0`).
   - The check of a compute provider records no result and is made again. A client that
     asked for the check gets `UNAVAILABLE`.
   - A pass that counts the work waiting for a version's workers is given up and records
     nothing, because a part of the work would pass for all of it.
   - `DeleteNamespace` can't tell whether an endpoint targets the namespace. It changes
     nothing and answers `UNAVAILABLE`. For a fault that another try doesn't change it
     answers `INTERNAL`, "unable to list Nexus endpoints for namespace `<name>`". The log has
     the cause (`service/worker/deletenamespace/activities.go:117-121 @ v1.32.0`).

   A node that has no connection to spare answers with `RESOURCE_EXHAUSTED` instead, and one
   that stops with `UNAVAILABLE`.
8. THE number of endpoints SHALL have no limit, as at `1.32.0`, which limits only the length
   of a name, a URL and a description (`common/dynamicconfig/constants.go:615-640 @ v1.32.0`).
   An operator can raise the limit of 200 bytes for a name. IF a name has more than 987
   bytes, THEN THE DSQL store SHALL refuse it all the same, and the caller SHALL get
   `INVALID_ARGUMENT`, "endpoint name exceeds length limit of 987". The limits for a URL, a
   description and the name of a task queue can be raised to 983,040 bytes. A higher setting
   SHALL count as 983,040, and the caller SHALL get `INVALID_ARGUMENT` as with any other limit.
   This is a choice: `1.32.0` has no upper bound for these settings. DSQL takes no value over
   1 MiB, and a row can hold two of 983,040 bytes. Without the bound the caller would get the
   store's error, which asks it to try again, each time. IF a URL has a NUL
   character after its `#`, THEN the caller SHALL get `INVALID_ARGUMENT`, "TargetUrl must not
   contain the NUL character (U+0000).": `1.32.0` takes such a URL
   (`service/frontend/nexus_endpoint_client.go:357-362 @ v1.32.0`), and DSQL can't store it.
9. WHILE nodes of release 0.9.1 serve the same cluster, THE new nodes SHALL store endpoints
   as criterion 1 says. Release 0.9.1 neither reads nor writes the table. An endpoint made
   at such a node is known to it alone and is gone when it stops, as after each of its
   restarts. An operator has to make it again, through any new node. Operations that such a
   node has left behind wait for that (`online-upgrades` Requirement 23).
10. IF a stored endpoint has a target of a kind that only a later release knows, THEN THIS
    release SHALL neither use, change nor delete the endpoint. While a fleet is upgraded, both
    releases serve one store, and the caller's next try can reach a node that knows the
    target. An administration call that meets the endpoint, a listing too, and
    `DeleteNamespace` SHALL answer `UNAVAILABLE`, "stored data is not readable by this node,
    please retry". Everything else SHALL go as in criterion 7, as if the store hadn't
    answered.
11. WHEN a workflow schedules an operation, THE scheduled event SHALL have the endpoint's ID
    in `endpoint_id`. Each start and each cancel of the operation SHALL go to the endpoint with
    this ID, whatever name it has by then. IF there is none with this ID any more, THEN the
    call SHALL go to the endpoint that has the operation's name, and IF there is none either,
    THEN Requirements 6.2 and 6.3 apply (`components/nexusoperations/workflow/commands.go:107,220-236`
    and `components/nexusoperations/executors.go:183,703,933-942 @ v1.32.0`). For example, an
    operator renames `payments` to `billing` and then makes another endpoint `payments`. The
    operations that were scheduled before still go to the first one. Before a call fails for
    good because there is neither, THE node SHALL have looked for the name after it looked for
    the ID. So a change between the two lookups never hides an endpoint that was there all the
    time.
12. An event that release 0.9.1 wrote has the endpoint's name in `endpoint_id` as well. THE
    calls of its operation SHALL go by the name alone, also after a reset, which copies the
    event.
13. WHEN a worker gets the start or the cancel of a workflow's operation, THE
    `Request.endpoint` SHALL be the name that the endpoint has at the time of the call, on
    whichever node the worker polls. After a rename that isn't the name in the scheduled event
    (`service/frontend/nexus_handler.go:122-123` and
    `service/frontend/nexus_operation_http_handler.go:258 @ v1.32.0`).
