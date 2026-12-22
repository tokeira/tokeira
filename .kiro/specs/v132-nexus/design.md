# Design Document: v132 Nexus

## Overview

This spec brings Tokeira's completion callbacks and workflow-scheduled Nexus operations to the
answers Temporal server `1.32.0` gives. Most of the work is at the compatibility edge
(callback admission, command-time Nexus checks, the standalone refusals, request and operation metrics)
and in the runtime's outbound Nexus publisher (the callback URL a worker handler
receives, the reserved endpoint, the not-found failures). The kernel checks command refusals in task order and takes the start metadata for an early
completion from the completion command. A distinct event kind records an update
callback attachment and is served as a `WORKFLOW_EXECUTION_OPTIONS_UPDATED` event.
These transitions use only their inputs and run state.

## Dependencies and Non-Goals

### Owning relationships

- The umbrella spec owns the pins, the fork branch and the Ledger. This spec adds five
  Conformance_Override keys (`callback.allowedAddresses`, `callback.maxPerExecution`,
  `history.enableSignalWithStartFromWorkflow`, `component.nexusoperations.callback.endpoint.template`,
  `nexusoperation.callback.endpoint.template`) to the classification ledger and retires
  two (`component.callbacks.allowedAddresses`, `system.maxCallbacksPerWorkflow` as a
  start cap).
- `kernel-nexus-operations`, `runtime-nexus-dispatch`, `runtime-nexus-http-client`
  and `nexus-async-completion` own the operation machinery and the inbound completion
  route; this spec changes their observable edges only.
- `v132-lifecycle-fidelity` owns update admission, the `request_id` precondition, response links and signal
  request ids. This spec consumes them: SWS_Operation reuses `v132-lifecycle-fidelity`'s signal-with-start path, and
  update-callback attachment runs after `v132-lifecycle-fidelity`'s precondition.
- The external transport uses the shared payload metadata and content type mapping.

### Non-goals

- Standalone Nexus operations beyond their Stock_Rejection.
- Registering, firing or limiting update completion callbacks.
- Any change to cross-namespace command posture.
- Any change to endpoint administration (`api-conformance-nexus-admin`).

## Architecture

### Departures from `1.32.0`'s mechanism

`1.32.0` spreads this behaviour over its frontend, its history service and its CHASM
libraries. Tokeira reaches the same answers through its three planes. Each departure
below keeps the observable answer and says how.

| `1.32.0` mechanism | Tokeira mechanism | Same answer because |
|---|---|---|
| The frontend's `callback.Validator` checks callbacks before history is called (`service/frontend/workflow_handler.go:682-686 @ v1.32.0`) | `validate_completion_callbacks` in the edge's request translation (`crates/tokeira-edge/src/grpc/translate.rs:524-537`) | Both run before any transition is proposed and refuse with the same status and text |
| The history service's command handler looks up the endpoint registry while it handles `ScheduleNexusOperation` (`components/nexusoperations/workflow/commands.go:53-109 @ v1.32.0`) | The edge resolves each command's endpoint before it proposes the workflow-task completion, and replaces a refused command with the sentinel `WorkflowCommand::InvalidNexusOperation`; the kernel checks the sentinel after the task token and earlier commands | The kernel stays pure (§2), and the failure is authored atomically with the workflow-task reschedule, exactly as `InvalidSearchAttributes` and `InvalidDuration` already do (`crates/tokeira-kernel/src/command.rs:2478-2493`) |
| The system endpoint's operations run in the history service through `StartNexusOperation` (`components/nexusoperations/executors.go:1112`; `service/history/handler.go:2543 @ v1.32.0`) | The runtime's outbound Nexus publisher routes SWS_Operation to the target owner through the same signal-with-start path the edge's `SignalWithStartWorkflowExecution` uses, then resolves the caller's operation with `Command::NexusOperationResolved` | The target effect and caller resolution commit separately. A repeated invocation applies policy to the current target. A transport retry keeps the original proposal |
| A CHASM callback component chooses internal or outbound delivery by URL (`chasm/lib/callback/component.go:96-110`; `chasm/lib/callback/request.go:105-118 @ v1.32.0`) | The runtime's callback firing already resolves System_Callback_URL to the local completion listener (`crates/tokeira-runtime/src/publisher.rs:117`) | Delivery is chosen by the URL alone in both |
| Callbacks for a sent update wait in memory on the update object until acceptance (`service/history/workflow/update/update.go:411-433 @ v1.32.0`) | They wait in the run's state extension, keyed by admitted update id | Each accepting transition has the same ordered requests after a reload. The extension lets the lane commit these requests under the run's fence without depending on a process-local waiter |
| HSM and CHASM implementations behind rollout flags | One implementation | The corpus's two modes ask the same public questions; Tokeira gives one answer |

### Planes touched

```mermaid
flowchart LR
  subgraph Edge
    CB[callback admission] --> TX[workflow-task translation]
    TX -->|InvalidNexusOperation| K
    SA[standalone RPC refusals]
    M[nexus_request_errors]
  end
  subgraph Kernel
    K[workflow-task completion]
    U[update attachment events]
  end
  subgraph Runtime
    P[outbound Nexus publisher] -->|SystemEndpoint| SWS[signal-with-start on the target owner]
    P -->|worker target| URL[temporal://system callback URL]
    P -->|not registered| NF[NOT_FOUND failure]
  end
  TX --> K
  K --> P
```

### Where the design touches §2, §3 and storage

- **Kernel purity (§2).** The kernel receives the refusal, callback inputs,
  failure, observed time and selected retry time. Only the runtime draws jitter.
- **History is authority (§3).** The lane commits the workflow-task failure,
  the caller's operation events, the target's signal-with-start and each update
  callback attachment under the run fence. Attempt failures update the pending
  state under that same fence without a history event.
- **Storage.** No table, column or migration changes. The rules in
  `.kiro/specs/temporal-v1.32-compatibility/design.md` under Stored history
  across the delta specs apply. `WorkflowUpdateCallbacksAttached` has its
  own appended discriminant. The held callbacks occupy optional state
  extension section 10. The cancellation failure and start attempt time
  use the conditional formats described under Data Models.
- **Rollback.** A reader without the update callback attachment variant
  rejects that event in history or buffered state. An older writer can
  read a run with only held callbacks and drops them on rewrite.
  A node without the Nexus attempt extension refuses TKW5 state or a
  version 9 snapshot before decoding the positional data. A node without
  TKH3 cannot read a run's history once a batch holds a Nexus cancellation
  with a handler failure. It rejects the batch with `BlobFormatError`.
  A reader without the cancellation discriminant also rejects a run with
  that event still buffered in its state. The shared history rules in
  `.kiro/specs/temporal-v1.32-compatibility/design.md` also apply. For
  example, a workflow task start with a worker stamp selects TKH3 even
  if the run has no Nexus operation.

## Components and Interfaces

### Callback admission (Requirements 1, 2)

A start can carry up to 2000 callbacks. For example, a start with 2001 callbacks
fails with `INVALID_ARGUMENT` and "cannot attach more than 2000 callbacks to an
execution", even if the first URL is invalid
(`chasm/lib/callback/config.go:17-21` and `chasm/lib/callback/validator.go:42-47 @ v1.32.0`).
The edge passes this limit to the kernel as `completion_callback_limit`. When attaching
callbacks to an existing run, the kernel checks the total against the state loaded for
the transition, so concurrent attachments cannot both spend the same capacity
(`chasm/lib/workflow/workflow.go:134-143 @ v1.32.0`).

The stock address list admits exactly `temporal://system` and `temporal://internal`.
For example, `http://example.com/cb` matches no address and `temporal://system/x`
fails the scheme check. For each Nexus callback the edge checks URL length, parses
the URL, checks scheme and host, applies the first matching host and port rule, then
checks header size. The standalone activity path shares the URL and header checks
and owns its attachment cap (`chasm/lib/callback/config.go:82-149` and
`chasm/lib/callback/validator.go:49-84 @ v1.32.0`).

Conformance builds read `callback.maxPerExecution` and `callback.allowedAddresses`
through the override registry (`service/frontend/fx.go:906-912 @ v1.32.0`).
An empty pattern is ignored. An invalid list falls back to the stock empty list
(`chasm/lib/callback/config.go:152-178` and
`common/dynamicconfig/collection.go:369-375 @ v1.32.0`).

**Decision on parse errors.** The edge uses the Rust HTTP URI parser and reports
its diagnostic after `invalid callback url: `. For example, a malformed authority
in `ftp://[` produces a parse error before scheme validation. Temporal uses Go's
`net/url` diagnostic in the same position (`chasm/lib/callback/config.go:105-111 @ v1.32.0`).
Keeping the diagnostic tied to the parser that rejected the input avoids a second
parser solely to reproduce another library's error wording. The edge preserves the
distinction between a parse error and a missing host, so `https://` yields
`invalid url: missing host`.

### Callback URL for worker handlers (Requirement 3)

A worker receives `temporal://system` and the completion token in the
`Temporal-Callback-Token` callback header
(`components/nexusoperations/executors.go:124-141, 258-265 @ v1.32.0`).
For example, a handler can attach that URL and header to a workflow under the stock
address policy. When the workflow closes, the runtime resolves the URL to its local
listener, which uses the token to identify the caller's scheduled operation. A
`source` header cannot redirect delivery
(`chasm/lib/callback/config.go:41-48` and `chasm/lib/callback/request.go:116-122 @ v1.32.0`).

### External completions and handler links (Requirements 11, 12)

External starts need a callback address reachable by the handler, even for
synchronous operations. Set `policy.nexus_completion.callback_url_template` to
`https://frontend/namespaces/{{.NamespaceName}}/nexus/callback` and namespace
`demo` gets `https://frontend/namespaces/demo/nexus/callback`. The engine passes
the optional string from `NexusCompletionConfig` to `NexusCompletionRuntimeConfig`.
The local `system_callback_url` is never a default for remote handlers. Worker
and system endpoints keep their system route
(`components/nexusoperations/executors.go:124-141`,
`chasm/lib/nexusoperation/task_handler_helpers.go:326-343 @ v1.32.0`).

The publisher selects one template. A conformance build checks
`nexusoperation.callback.endpoint.template` and then
`component.nexusoperations.callback.endpoint.template` before the server setting.
Production uses the server setting alone. Omission and explicit `"unset"` mean
no address. Temporal's workflow executor checks the string `"unset"`, and its
CHASM executor uses a parsed template with a nil default and converts `"unset"`
to nil (`components/nexusoperations/config.go:114-120`,
`components/nexusoperations/executors.go:143-159`,
`chasm/lib/nexusoperation/config.go:161-178`,
`chasm/lib/nexusoperation/task_handler_base.go:89-102 @ v1.32.0`).

Tokeira accepts only `{{.NamespaceName}}` and `{{.NamespaceID}}`, allowing
whitespace around a field. These are the two inputs Temporal supplies to its
Go template. Restricting expressions keeps the publisher free of a template
interpreter and lets the server diagnose invalid configuration at startup.
For example, `{{.Cluster}}` or an unfinished `{{.NamespaceID` makes loading fail
with the field path and expression. Each substitution is literal, so a name
containing `{{.NamespaceID}}` stays intact. The request carries the URL in the
`callback` query and the token in `Nexus-Callback-Temporal-Callback-Token`
(`components/nexusoperations/executors.go:258-265`,
`common/nexus/nexusrpc/client.go:260-279 @ v1.32.0`).

Without a template, each invocation fails before the request. The publisher
warns once per attempt with the setting and the address to supply. Returning an
error to the outbound driver leaves the scheduled operation, attempt count and
failure unchanged and emits no Nexus request or latency metric. The driver
delays rediscovery for two seconds, then four, doubling up to 64 seconds.
Cancellation and timeouts still apply. This follows the internal error before
dispatch and delayed rescheduling in `components/nexusoperations/executors.go:143-146,194-197`,
`chasm/lib/nexusoperation/operation_tasks.go:105-108` and
`service/history/queues/executable.go:532-537,724-739,813-834 @ v1.32.0`.

Tokeira keeps retrying a start without a callback template through its existing delivery mechanism.
Temporal disables immediate dead-lettering of internal errors by default. Its
separate limit for unexpected errors can send a task to the dead-letter queue
after 70 failures (`common/dynamicconfig/constants.go:2860-2875`,
`service/history/queues/executable.go:574-582,613-623 @ v1.32.0`).
Tokeira reconstructs delivery from the committed operation. A queue cutoff
would either disappear on recovery or need a durable marker for a configuration
error that never reached the handler.

The frontend authorizes a completion before reading a run. For example, a POST
to `/namespaces/demo/nexus/callback` with a token for `payments` gives HTTP 400
even if `demo` does not exist. The frontend decodes the token, resolves the
namespace by ID (HTTP 404 if unknown), compares the URL name, checks authorization
and rejects operation tokens over 4096 bytes with HTTP 400. Only then does it
submit the completion (`service/frontend/nexus_completion_http_handler.go:125-212`
and `components/nexusoperations/config.go:61-66 @ v1.32.0`).

The versioned JSON token carries the caller's namespace ID and workflow ID.
Receivers that do not recognize these fields ignore them. They are optional
on decode so an outstanding callback can still complete during an upgrade.
For a token without identity the URL supplies the namespace to authorize before
any run read. Each commit attempt checks the authorized identity against the
loaded run. A closed run can redirect to the current run after reset. A deleted
original can do so only with both IDs in the token, because the run key alone
cannot identify the current workflow. The kernel checks the request and
scheduled event on the destination. A mismatch or a missing operation gives
HTTP 404 (`components/nexusoperations/completion.go:199-247 @ v1.32.0`).

Both routes accept an absent or empty start time. They parse a nonempty value
as IMF-fixdate, RFC 850 or asctime and reject a malformed date with HTTP 400
(`common/nexus/nexusrpc/completion.go:237-242 @ v1.32.0` and Go 1.26.8
`net/http/header.go:120-137`).

A failed completion preserves the handler's error. For example, an unmarked
failed `nexus.OperationError` becomes a non-retryable application failure
of type `OperationError` inside the operation failure. An operation error
with `unwrap-error: true` and a cause exposes that cause directly. Handler
errors keep the retry override and encoded attributes. Temporal failure
details restore the outer message and stack trace. The lane wraps the cause
with the accepted token, using the supplied token only if the callback wins
the start race. Empty metadata alone selects `NexusFailure` without a payload.
Explicit `"details":null` alone selects the same type and retains the null.
Nonempty unrecognized metadata and opaque details use a `json/plain` payload
(`common/nexus/nexusrpc/api.go:283-306`, `common/nexus/failure.go:192-316`,
`service/frontend/nexus_completion_http_handler.go:336-351`,
`components/nexusoperations/completion.go:55-114,199-222` and
`components/nexusoperations/executors.go:944-960 @ v1.32.0`).

The external start carries the caller's scheduled-event link. Workflow and activity
links from the reply survive transport. A backing workflow's callback links to
its start or to the request that attached the callback. If a completion arrives
first, its links and start time belong on the synthesized start event only. These
inputs travel on the completion command without changing stored layouts
(`common/nexus/links.go:16-45`, `service/history/workflow/mutable_state_impl.go:881-912`,
`components/nexusoperations/completion.go:138-163 @ v1.32.0`).

The callback list preserves attachment order. For example, if one caller starts
the workflow and another attaches a callback with request ID `r`, the first link
names event 1 and the second names the options update for `r`. The publisher uses
the positions in committed options updates, including updates flushed from a
workflow task's buffer. Identical callback URLs alone cannot distinguish the two.
The close publisher and retry scanner share a volatile index by run key and
callback position. They reconstruct it once from committed attachment counts,
including requests that attach zero or multiple callbacks. Each run has at most
one reference per registered callback. The index retains at most one lane's
configured run capacity. Eviction and restart require another reconstruction,
with no stored association. If the namespace resolver or name is absent, the
publisher sends no link because the registration links identify the caller.
An activity supplies its own link and schedule time. The HTTP start-time header
has second precision (`chasm/lib/activity/activity.go:532-543` and
`common/nexus/nexusrpc/completion.go:166-177 @ v1.32.0`).

### Command-time Nexus checks (Requirements 4, 6.1)

Only a complete workflow-task reply reaches Nexus command validation. For
`intermediate_page = true` or `page_number > 0`, the runtime checks the started
task, the restriction on forcing another task while paused and worker versioning,
in that order. It then refuses the page without changing the run. The edge skips
both endpoint lookup and validation of system operation inputs on these pages
(`service/history/api/respondworkflowtaskcompleted/api.go:202-291,833-840 @ v1.32.0`).

For example, page one in `payments` returns `FAILED_PRECONDITION` with
`workflow task completion pagination is disabled for this namespace payments`
even if the search attribute registry for a signal-with-start command is
unavailable. A stale task still returns `NOT_FOUND`. A negative page number
alone is a complete reply.

For a complete reply, the edge checks each `ScheduleNexusOperation` in command
order before handing it to the kernel:

1. Endpoint is System_Endpoint:
   - non-empty `nexus_header` → sentinel with the header message;
   - look the service and operation up in a static table holding
     `temporal.api.workflowservice.v1.WorkflowService` / `SignalWithStartWorkflowExecution`;
     a miss → sentinel `service "<s>" not found` or `operation "<o>" not found`;
   - decode the input as `SignalWithStartWorkflowExecutionRequest` with the proto-first
     converter selected by payload encoding. Binary protobuf uses the vendored
     message. `json/protobuf` accepts protobuf JSON field names and proto names.
     `json/plain` uses the Go struct tags. For example, `workflow_id` sets the ID
     in either encoding, while `workflowId` sets it only in protobuf JSON
     (`workflowservice/v1/request_response.pb.go:4276-4280` in API v1.63.5 and
     `converter/json_payload_converter.go:29-30` in SDK v1.44.0).
     A null request reaches the gate
     before the nil check (`common/sdk/converter.go:11-17`,
     `chasm/nexus_operation_processor.go:81-87`,
     `chasm/lib/workflow/nexus_service.go:79-86 @ v1.32.0`). A decode failure gives
     `failed to decode input payload: <error>`;
   - SWS_Gate off → preserve the disabled refusal at the command's position.
   - SWS_Gate on → the checks of Requirement 4.6, then the edge's existing
     signal-with-start request validation; failure → sentinel with that message.
2. Any other endpoint: look it up in the namespace's endpoint store; a miss → sentinel
   `endpoint "<name>" not found`.

`WorkflowCommand::InvalidNexusOperation` carries the kind of refusal and the
message. The kernel checks the task token and earlier commands first. A disabled
operation returns `UNIMPLEMENTED` without a commit. For ordinary endpoints
the kernel checks the measured input before applying a header refusal, so an
oversized input terminates the workflow. Other attribute errors reject the
tentative completion as for `InvalidSearchAttributes`
(`service/history/api/respondworkflowtaskcompleted/api.go:203-211,442`,
`service/history/api/respondworkflowtaskcompleted/workflow_task_completed_handler.go:173-185`
and `components/nexusoperations/workflow/commands.go:154-181 @ v1.32.0`). The runtime
commits the failure and retry under the task fence. No command from the rejected
completion takes effect. The ordinary retry can be transient, with only the failure
in history and a pending retry in state. Buffered events force a real schedule
(`service/history/workflow/workflow_task_state_machine.go:320-335 @ v1.32.0`).
The edge checks lengths, timeouts and headers after lookup. The kernel enforces
the pending operation limit against authoritative state.

### SWS_Operation execution (Requirement 5)

In `outbound/nexus.rs`, before the endpoint registry is consulted, an operation whose
endpoint is System_Endpoint uses the shared workflow service on the target owner.
The caller first checks the request timeout as described in Requirement 13.

1. Re-read SWS_Gate; off → resolve the operation failed with the refusal text.
2. Decode the scheduled input, set `namespace` to the caller's, `request_id` to the
   operation's request id and `links` to the caller's scheduled-event link.
3. Call the runtime's signal-with-start (the path behind the edge's
   `SignalWithStartWorkflowExecution`), which commits on the target run.
   Direct history execution skips frontend cron validation. A malformed schedule
   gives no start delay and a valid one gives the next scheduled time
   (`chasm/lib/workflow/nexus_service.go:39-42`, `common/util.go:576` and
   `common/backoff/cron.go:33-41,67-72 @ v1.32.0`).
4. Success → `NexusOperationResolved` with a completed resolution whose result encodes
   the `SignalWithStartWorkflowExecutionResponse` (`run_id`, `started`, `signal_link`)
   and whose handler link names the target's signal event.
5. A retryable error returned by the history client records `AttemptFailed` with the server failure,
   incremented attempt count and next time from the operation retry policy.
   Canceled, Unknown, Unavailable, DeadlineExceeded, ResourceExhausted, Aborted
   and Internal retry. A retry can fall after schedule-to-close because the
   operation timer runs independently. Other codes produce a terminal failure
   (`common/util.go:766-790`, `components/nexusoperations/executors.go:530-575,1050-1061`
   and `components/nexusoperations/statemachine.go:276-288 @ v1.32.0`).
   For example, disabling the operation after admission gives
   the non-retryable server failure `Unimplemented: SignalWithStart operation is disabled`
   (`components/nexusoperations/executors.go:1026-1028,1050-1060 @ v1.32.0`).

### Routing to the target owner (Requirement 13)

A system operation follows the workflow it names. For example, if node A
owns the caller and node B owns the target, A sends B a reference and B
returns the target run id. Only A can resolve the caller. Temporal routes
the processed input through the history client by shard
(`components/nexusoperations/executors.go:1119-1144` and
`client/history/client_gen.go:1310-1327 @ v1.32.0`). Tokeira uses the
authenticated OutboundDelivery service because the target needs the source
lease and committed operation in its transaction. The public RPC requires
client credentials and chooses a fresh run id.

| Field in `proto/tokeira/internal/runtime/v1/command.proto` | Rule and effect |
|---|---|
| `phase`, `operation` | Phase 7 accepts only NexusStart (5), the scheduled event, zero requested event and the recorded attempt. An intent or current-run condition is invalid. Phase 7 is frozen because a recognized but malformed reference fails the operation. Incompatible changes require a new phase. |
| `source_run_key`, `source_home`, `source_owner`, `source_epoch` | Reload the pending system operation. Check its home and lease in the target transaction. Lost ownership cannot authorize a write. |
| `system_call_id` | Require a nonzero UUID for a system request and reject it on other phases. The caller keeps this id only for transport retries of one call. |
| `destination_run_key`, `destination_home` | Recompute the proposed run key from namespace, workflow id, operation UUID, attempt and call UUID, and the home from namespace and workflow id. Refuse a mismatch. Only the active owner executes. |
| `outcome`, `target_run_id`, `target_transition_seq` | Applied and verified duplicate identify the effective run and the request's first committed sequence. Check both against the target request record. Applied also requires the exact outbound origin. |
| `system_failure` | A terminal or retryable service answer carries the gRPC code and typed failure text. The `system_resource_exhausted` flag is valid only for ResourceExhausted. An absent flag gives no system scope. The source applies the same client retry, backoff and deadline as for local execution. External causes and redirects are invalid. |
| Obsolete, not-owner and retryable outcomes | After any client retry, the source records an unavailable attempt with backoff if its operation and attempt are still current. A retired attempt cannot commit a resolution. |

The operation UUID is the signal request id on every attempt. The receiver
derives it and the caller link from the committed operation
(`chasm/lib/workflow/nexus_service.go:79-113 @ v1.32.0`). The target lane commits
starts, signals and replacements under both leases and the pending attempt.
The source rechecks its acquisition and the pending attempt when it commits
the resolution. The registry holds the service weakly so it cannot keep its
own runtime alive.

**Decision on the proposed run id.** Each invocation gets a fresh proposal.
Temporal generates a new run id in history when a start is needed
(`service/history/api/signalwithstartworkflow/signal_with_start_workflow.go:86-96 @ v1.32.0`).
Tokeira allocates a call UUID at the source and derives the proposed run id
from it, the operation UUID and the pending attempt. This lets the receiver
check the proposed key against committed input. All versions must derive
the same key or every delivery is refused as obsolete. A transport retry carries
the same UUID, so it cannot replace the run it just started. Only the
matching proposal and exact outbound origin prove that start. A concurrent
create that finds its winner returns the run id and signal link with
`started: false` (`service/history/api/signalwithstartworkflow/signal_with_start_workflow.go:290-304`
and `chasm/lib/workflow/nexus_service.go:47-57 @ v1.32.0`).

A failed save leaves the invocation pending. A storage error reading the
proof of a successful reply also leaves it pending. Recording an unavailable
attempt would attribute a local read error to history. Running it again calls history
again, even at the same attempt number. For example, TERMINATE_EXISTING
can replace the first call's run and USE_EXISTING can signal a new run
created by a client. Both executors return the save error to the task
processor (`components/nexusoperations/executors.go:271-276,339-345,411-423`,
`chasm/lib/nexusoperation/operation_tasks.go:190-212` and
`chasm/lib/nexusoperation/invocation.go:201-231 @ v1.32.0`).
The same policy rules apply on a new attempt after backoff.

| Target and policy | Answer |
|---|---|
| Running, unspecified or USE_EXISTING | Validate the signal. If the run already records its request id, skip the signal even if a client sent it. Return the run id and signal link with `started: false`. Otherwise signal the run and return the same fields. |
| Running, TERMINATE_EXISTING | Terminate the current run and start a fresh run with the signal. Return the new run id with `started: true`. |
| Transport retry after a lost TERMINATE_EXISTING reply | **Decision.** Tokeira reuses the call id. If the first send started a run, the resend verifies that start and returns its run id and signal link with `started: false`. Temporal history generates a fresh run id on each call. Within the minimum reuse interval, namespace-scoped ResourceExhausted (BUSY_WORKFLOW) records a failed attempt. Once the interval has elapsed, history replaces the run again (`service/history/api/signalwithstartworkflow/signal_with_start_workflow.go:87,117-139`, `service/history/api/workflow_id_dedup.go:104-105,183-204` and `components/nexusoperations/executors.go:535-540,565-576 @ v1.32.0`). Reusing the id reports the start the caller requested. A lost reply alone cannot cause a failed attempt or an extra replacement based on resend timing. |
| Running, FAIL | History returns WorkflowExecutionAlreadyStarted. The system operation validator rejects explicit FAIL before history. |
| Closed | Apply reuse policy. ALLOW_DUPLICATE starts a fresh run. ALLOW_DUPLICATE_FAILED_ONLY requires an unsuccessful close. REJECT_DUPLICATE returns WorkflowExecutionAlreadyStarted. |

Temporal records the signal id at creation and checks it on the running
signal path. Replacement and closed-run reuse have their own checks
(`service/history/api/create_workflow_util.go:76-78`,
`service/history/api/signalwithstartworkflow/signal_with_start_workflow.go:41-75,117-145,319-339`,
`service/history/api/workflow_id_dedup.go:48-76,98-105,123-133,183-190`,
`chasm/lib/workflow/nexus_service.go:113-115` and
`chasm/lib/workflow/validator.go:197-208 @ v1.32.0`).

Duplicate verification joins the target run's lane behind earlier commands.
It reads the run after dequeue and commits a no-op under both leases and
the pending attempt. An outside write or serialization conflict causes
a fresh read within the lane's retry limit. If the selected run closes
before verification, the invocation resolves policy again. Only a transport
retry that proves its own start can observe that start after close. An error
ends the current lane drain so a lost lease stops the batch.

The source sets the same deadline for local execution, peer delivery and
its own wait. Both executors start with ten seconds, subtract elapsed time
from a positive schedule-to-start timeout or otherwise a positive
schedule-to-close timeout, and take the smaller duration. Schedule-to-start
is capped by schedule-to-close. A positive run timeout supplies an absent
or zero schedule-to-close and caps a longer one. The kernel applies both
bounds when scheduling. A retry or
replay uses the durations recorded on that event
(`components/nexusoperations/workflow/commands.go:193-218` and
`chasm/lib/workflow/nexus_commands.go:186-211 @ v1.32.0`).
A budget below 1.5 seconds records
an immediate timeout of the selected type without calling history. Exactly
1.5 seconds permits the call. A fast receiver clock cannot expire the
caller's operation (`components/nexusoperations/config.go:15-26`,
`components/nexusoperations/executors.go:220-230,253-276,555-557`,
`chasm/lib/nexusoperation/config.go:68-79`,
`chasm/lib/nexusoperation/operation_tasks.go:115-126,147-148`,
`chasm/lib/nexusoperation/task_handler_base.go:116-122` and
`chasm/lib/nexusoperation/task_handler_helpers.go:283-293 @ v1.32.0`).

The authenticated peer gate allows up to five seconds for decoding and
ordinary outbound delivery. An authenticated peer can hold a slot for up
to ten seconds from admission because a decodable system reference grants
the longer gRPC timeout before semantic validation. A system call to a
hung target can hold the shared permits twice as long as an ordinary phase.
A missing or malformed timeout gives either phase five seconds.

Both executors call the retryable history client
(`components/nexusoperations/executors.go:58-78,1129-1144`,
`chasm/lib/nexusoperation/task_handler_base.go:51-65,116-122`,
`chasm/lib/nexusoperation/invocation.go:181-198,216-231`,
`common/resource/fx.go:324-333` and
`client/history/retryable_client_gen.go:974-986 @ v1.32.0`).
The client can resend once within the same deadline. A lost reply, an
unavailable owner, Internal and Unavailable use a 50 ms base delay.
Namespace handover is excluded. Only system-wide ResourceExhausted
uses the one-second throttle delay. Namespace and unscoped exhaustion
pass straight to the operation. The call UUID supplies jitter from
80% up to but excluding 100% of the base delay. If the delay does not
fit, the caller keeps the first failure. A second send gets only the
remaining time. For example, with 20 ms left an Internal error returns
immediately. With a second left, a successful resend completes the
operation without a failed attempt
(`common/util.go:45-46,130-131,179-180,192-209,338-377`,
`common/dynamicconfig/constants.go:154-156`,
`common/backoff/retry.go:15-24,63-101` and
`common/backoff/retrypolicy.go:141-145,173-184 @ v1.32.0`).

A request that expires during execution yields the history service failure
`DeadlineExceeded: context deadline exceeded`. The caller applies the same
backoff and operation deadline as for other retryable service errors
(`common/rpc/grpc.go:114-125`, `common/serviceerror/convert.go:56`,
`components/nexusoperations/executors.go:535-540,565-576,1050-1061` and
`chasm/lib/nexusoperation/task_handler_helpers.go:235-249 @ v1.32.0`).
The receiver requires the caller to have committed the end of backoff, since the
attempt number is the same before and after that transition. A peer's
obsolete answer cannot bypass backoff while the source still has work.

During a rolling upgrade, a target owner that cannot decode phase 7
returns `InvalidArgument` with exactly `malformed outbound reference`.
Only this code and text on the system phase identify that decoder.
Other transport errors except deadlines also count as unavailable
attempts. A receiver that recognizes the phase rejects invalid fields
with `InvalidArgument: invalid system Nexus delivery reference` in
`system_failure`. A service `InvalidArgument` ends the operation.
If the upgrade outlasts the timeout, the operation fails. With no
schedule-to-close or run timeout, it retries until the target's owner is
upgraded. A positive run timeout bounds schedule-to-close, and the
configured cap defaults to unlimited
(`components/nexusoperations/workflow/commands.go:193-204`,
`chasm/lib/workflow/nexus_commands.go:186-197` and
`components/nexusoperations/config.go:106-112 @ v1.32.0`).

Service failures retain their type. For example, a local internal error
records `Internal: …` and a placement failure records `Unavailable: …`.
The bounded transport diagnostic goes to the server log.

The history service limits the status message to 4,000 bytes before the
executor adds the error type (`service/history/fx.go:248-257`,
`common/dynamicconfig/constants.go:3561-3564`,
`common/rpc/interceptor/service_error_interceptor.go:54-63` and
`components/nexusoperations/executors.go:1050-1061 @ v1.32.0`). The same
UTF-8 truncation on both paths leaves room for the type and fields in the
4 KiB peer reply.

### Endpoint-not-found at execution time (Requirement 6.2, 6.3)

A missing endpoint fails the start or cancellation with a non-retryable
`NOT_FOUND` handler error and message `endpoint not registered`. The start
wraps the failure and the cancellation stores it directly
(`components/nexusoperations/executors.go:174-191,694-709,864-871 @ v1.32.0`).
Cancellation checks System_Endpoint before consulting the registry. The
registry reads the store on each lookup, so the HTTP path can find a newly
created endpoint (`crates/tokeira-runtime/src/nexus.rs:719-727,831-833`).

### Standalone refusals (Requirement 7)

The edge authorizes the caller before looking up the namespace. For example, a
denied poll returns `PERMISSION_DENIED` whether or not the namespace exists.
`refuse_standalone_nexus` uses `admit_namespace_call` to check the namespace
length, authorize the full WorkflowService method and requested namespace,
then validate the namespace (`service/frontend/fx.go:294-305`,
`common/authorization/interceptor.go:160-184` and
`common/rpc/interceptor/namespace_validator.go:111-137,202-217 @ v1.32.0`).
Describe, Poll, List and Count require read access. Start, RequestCancel,
Terminate and Delete require write access (`common/api/metadata.go:92-106 @ v1.32.0`).
Both HTTP bindings for each method use the same handler. Delete has only gRPC
(`proto/upstream/temporal/api/workflowservice/v1/service.proto:1711-1719,1745-1752,1771-1778,1791-1798,1811-1818,1846-1854,2024-2032,2041`).

An authorized caller gets `INVALID_ARGUMENT` `"Namespace is empty."`
for an empty name and `NOT_FOUND` for an unknown name. Only registered and
deprecated namespaces pass the state check
(`common/rpc/interceptor/redirection.go:259-275`, `common/rpc/interceptor/namespace.go:44-50`,
`common/namespace/nsregistry/registry.go:327-330` and
`common/rpc/interceptor/namespace_validator.go:42-55,366-385 @ v1.32.0`).
The handler then returns `UNIMPLEMENTED` `"Standalone Nexus operation is disabled"`
even for an invalid poll wait stage (`chasm/lib/nexusoperation/frontend.go:34,118-126,319-321`
and `chasm/lib/nexusoperation/config.go:32-36 @ v1.32.0`). The advertised capability
stays false. The feature matrix names this spec and the refusal.

### Metrics (Requirement 8)

The edge counts one error for each unsuccessful start or cancel after namespace
lookup. A missing namespace records only the request. Each sample carries
`namespace`, `method`, `outcome`, `nexus_endpoint` and `service_name = frontend`
(`service/frontend/nexus_handler.go:106-111,361-400,634-640` and
`temporal/fx.go:485 @ v1.32.0`).

The runtime reads the endpoint, schedule and any previous start from the
operation on each write attempt. Only the successful commit emits samples,
including when a workflow task delays the events. Every sample carries
`namespace`, `nexus_endpoint`, `workflowType` and `service_name = history`.
The timeout counter adds `timeout_type`. Both timers ending at close add
`outcome`, one of `succeeded`, `failed`, `canceled` and `timedout`.
The fork maps the four counters and three histogram counts to their Temporal
names (`components/nexusoperations/metrics.go:22-115`,
`chasm/lib/nexusoperation/metrics.go:15-47`,
`chasm/lib/nexusoperation/gen/nexusoperationpb/v1/operation.pb.go:99-106`
and `temporal/fx.go:485 @ v1.32.0`).

| Committed transition | Latencies |
|---|---|
| Async start | Schedule to start, with the four base labels alone |
| Close after start | Schedule to close and start to close |
| Synchronous close or timeout before start | Schedule to close and an equal schedule to start |
| Completion providing the missing start | All three, using the supplied start time or the transition time when absent |
| Retryable attempt failure | None |

For example, a completion without a previous start or supplied time reports
zero start to close. A callback on a started operation uses the recorded start
and emits no second schedule to start
(`components/nexusoperations/executors.go:511-521`,
`components/nexusoperations/completion.go:138-163,207-213,261-281`,
`chasm/lib/nexusoperation/operation_statemachine.go:138-140` and
`chasm/lib/nexusoperation/operation.go:664-678 @ v1.32.0`).

### Update-callback attachment (Requirement 9)

A repeat request with callbacks passes the `request_id` check before the lane
applies `AttachUpdateCallbacks`. The lane reads the worker delivery flag on each
attempt. Only accepted updates have a `PendingUpdate`, so requests awaiting
acceptance belong to the admitted id. For example, a worker can accept and
complete an update in one reply. The held requests enter history between those
two events (`service/history/workflow/update/update.go:646-657 @ v1.32.0`).

The lane marks the selected updates sent at task-start commit before processing
another command. The edge can take those payloads once. A forwarded task only
carries requests that passed envelope sizing. Inline starts follow the same rule
after resolving the previous task, with heartbeats excluding already sent updates
(`service/history/api/recordworkflowtaskstarted/api.go:55-101,452-457`,
`service/history/api/respondworkflowtaskcompleted/api.go:782-792`,
`service/history/workflow/update/registry.go:327-357` and
`service/history/workflow/update/update.go:563-591 @ v1.32.0`).

| State or transition | Attachment result |
|---|---|
| Unsent or completed | No attachment |
| Sent | Hold each distinct request id in arrival order |
| Explicit worker failure or task timeout | Keep the update sent and continue taking repeats until redelivery |
| Server rejects completion | Clear holds and answer sent waiters with `WorkflowNotReady`. A dropped transient failure also clears holds. Tokeira keeps the original durable admission available for redelivery so the same id can be retried without a second admission |
| Worker rejects update or workflow closes before acceptance | Discard holds |
| Acceptance | Claim the original request id first, then write one event per unknown held id before a response in the same completion |
| Accepted | Write one event unless the run already knows the id |

For example, a repeat between a worker failure and the retry still attaches on
acceptance. A server rejection instead aborts the sent update. The lane commits
the discarded holds before waking waiters, so redelivery cannot claim an aborted
request id (`service/history/api/respondworkflowtaskfailed/api.go:110-139`,
`service/history/timer_queue_active_task_executor.go:428-442`,
`service/history/api/respondworkflowtaskcompleted/api.go:486-515`,
`service/history/workflow/update/abort_reason.go:86-103` and
`service/history/workflow/update/update.go:258-305,384-447,725-731 @ v1.32.0`).

Writers reject holds without an admitted update and malformed requests.
Readers ignore stale update ids as for the history-admitted section and reject
malformed payloads. Frozen bytes pin the nested options, event variant 68 and
state extension section 10.

These events register no callbacks and cause no dispatch. A repeat request
on an accepted update during a started workflow task buffers the event. The
flush updates only the outer request id, so the nested id remains marked
buffered on the running execution (`service/history/historybuilder/event_store.go:97-105,297-359,441-445`
and `service/history/workflow/mutable_state_impl.go:5912-5917,8632-8635 @ v1.32.0`).

### Operation timeouts and attempt failures (Requirement 14)

The scheduled event sets all three operation deadlines. For example, a run timeout
of eight seconds and a command with no schedule-to-close and a twelve-second
schedule-to-start give both fields eight seconds. The kernel bounds the durations
once after validation and before emitting the event. It uses the smaller
positive duration present on the run, taking the sole positive value when
only one is present. For example, a stored run timeout of eight seconds
and an execution timeout of six seconds give a six-second bound regardless
of time spent in the run
(`service/history/api/create_workflow_util.go:333-338,363-374 @ v1.32.0`).
The stock
`MaxOperationScheduleToCloseTimeout` is zero, so no additional cap applies
(`components/nexusoperations/workflow/commands.go:130-234`,
`components/nexusoperations/config.go:106-112 @ v1.32.0`).

| Field | Scheduling and replay | Request use |
|---|---|---|
| Schedule-to-close | Default and cap by positive run timeout | Remaining since the scheduled event bounds the operation header and cancel, and bounds start without a positive schedule-to-start |
| Schedule-to-start | Cap by positive schedule-to-close | Remaining since the scheduled event takes precedence for start |
| Start-to-close | Cap by positive schedule-to-close | Full duration bounds the start header. Remaining since the started event bounds cancel |
| Nexus headers | Record lowercase keys and original values on the scheduled event | Forward all headers on start and cancel. Only start fills a missing or empty Operation-Timeout when a limit applies |

The pending projection, dispatch and timers use the event values. Replay copies
them verbatim. The publisher checks the budget before reading headers.
A start or cancel that passes this check reads the scheduled event once
and checks the budget again. A slow read can shorten the request and the
operation header or leave too little time for a call. Repeated discovery
while a worker request is outstanding skips the read, including when
recording its expiry. Losing the broker or failing before a request is
recorded can require a fresh read of the same event. This keeps headers
out of stored pending state and computed values out of later requests.
A read error leaves the attempt pending. With no applicable duration,
a missing key stays absent and an empty caller value stays empty.
The wire name is `operation-timeout` (`nexus/api.go:37` in Nexus SDK Go v0.6.0,
`common/nexus/nexusrpc/api.go:122-135` and
`components/nexusoperations/executors.go:231-247,382-393,836-851 @ v1.32.0`).
For example, a six-second start-to-close with four seconds left to close
sends `4000ms`, even if the request itself has only two seconds left.

HTTP, worker and system starts share the ten-second request bound and 1.5-second
minimum. On HTTP the request deadline also sets `Request-Timeout`. Below
the minimum the publisher logs at debug and records `operation-timeout` without
dispatch (`components/nexusoperations/executors.go:271-278,318-337,784-792 @ v1.32.0`).
A start resolves through the fenced timeout transition so the caller counter
uses the committed type. A cancel records `NexusOperationCancelRequestFailed`
and the operation remains eligible for completion or its own timeout. The
second cancel check sets the type to ScheduleToClose whenever that limit
is positive, independently of which check shortened the call. This follows
the stock workflow executor. The optional CHASM executor changes the type
only when the second cap shortens the call
(`components/nexusoperations/executors.go:220-230,271-276,502-510,555-557,715-737,858-889,962-968,998-1006`,
`chasm/lib/workflow/nexus_commands.go:38-45`,
`chasm/lib/nexusoperation/config.go:38-47,60-65` and
`chasm/lib/nexusoperation/cancellation_tasks.go:124-138 @ v1.32.0`).

HTTP and worker calls share the same headers. Both methods set
`user-agent: temporalio/server`. Start adds `nexus-request-id` and
`nexus-link` with the caller's scheduled event. Cancel adds
`nexus-operation-token`. Scheduled headers replace these defaults.
The executor sets `temporal-nexus-failure-support: true` on start.
For example, a caller's user agent reaches both methods but the internal
failure header never reaches a worker
(`components/nexusoperations/executors.go:248-266,394-404,773`,
`common/nexus/link_converter.go:142-163,234-241`,
`common/nexus/nexusrpc/client.go:37,276-284`,
`common/nexus/nexusrpc/handle.go:25-34` and
`chasm/lib/nexusoperation/config.go:229-233 @ v1.32.0`).

An expired HTTP request fails one attempt. Both methods record
`request-timeout` and back off with a retryable `CallError`. Start substitutes
`request timed out` and cancel keeps the transport error. The operation
timer can still win during backoff. Command validation checks disallowed
keys and header size. Invalid HTTP syntax fails the attempt at dispatch,
with the POST URL and the canonical field name, without disclosing the value.
For local worker dispatch the URL uses the configured frontend listener
and endpoint id, including the system callback on start
(`chasm/lib/nexusoperation/fx.go:155-157`, `common/nexus/routes.go:18-22`,
`components/nexusoperations/workflow/commands.go:162-181`,
`components/nexusoperations/executors.go:50,558-576,861-865,890-895,975-977,1007-1009,1081-1089`,
`components/nexusoperations/statemachine.go:276-288,626-635 @ v1.32.0` and
`net/http/transport.go:573-585,607-610`, `net/http/client.go:622-638,729-739`,
`net/textproto/reader.go:653-671` and `net/url/url.go:40` in Go 1.26.8).

A POST send error identifies the destination and cause. For example, cancellation
can report `Post "https://user:***@h/svc/op/cancel": context deadline exceeded`.
Only the URL formatter renders the destination. It masks the password
before quoting the URL and excludes the HTTP library's copy from the cause
(`net/http/client.go:622-638,1047-1054`, `net/url/url.go:40` and
`context/context.go:175` in Go 1.26.8).
Once response headers arrive, a body read failure keeps the underlying
cause without the POST prefix. For example, a cancellation can report
`unexpected EOF` (`common/nexus/nexusrpc/client.go:323-327,404-412`
and `common/nexus/nexusrpc/handle.go:34-43 @ v1.32.0`).

**Endpoint and callback URLs.** Endpoint creation and update check the URL
after its length and before its scheme. Both use the callback URL parser.
For example, a password containing `%zz` fails parsing before any request
can be sent. The admission error quotes the input as Go does. The POST
failure formatter handles valid destinations, including passwords masked
as `***`, and decodes the original host before escaping it. This keeps the
host's letter case and explicit port while printing `%c3%a4` as `%C3%A4`
(`service/frontend/nexus_endpoint_client.go:90-92,119-121,351-362`,
`chasm/lib/callback/config.go:105-111 @ v1.32.0` and Go 1.26.8
`net/url/url.go:512-545,636-639,831-837`).
A relative reference parses with an empty scheme. For example, `//h/x`
fails the scheme check before the dispatch client can request a base URL.

**Dispatch URLs.** Creation and update keep the supplied URL when it
parses with an HTTP or HTTPS scheme. For example, `http://`, `https://`
and `http://h:99999` pass validation
(`service/frontend/nexus_endpoint_client.go:351-362 @ v1.32.0`,
Go 1.26.8 `net/url/url.go:486-496,629-639,762-774`). At dispatch Tokeira
records a retryable call error for these addresses. The publisher schedules
a later attempt for that start or cancellation. Other endpoints keep
their own schedules. Temporal's retry paths for call errors are in
`components/nexusoperations/executors.go:561-576,861-895 @ v1.32.0`.

**Decision on an empty host.** Tokeira sends no start or cancellation
request for `http://` or `https://`. The client returns
`invalid nexus endpoint url: empty host` before connecting. For service
`billing` and operation `op`, Temporal joins the service and operation to
`http://` and posts to `http://billing/op`. Cancellation uses
`http://billing/op/cancel` (`common/nexus/nexusrpc/client.go:258-264,265,286`
and `common/nexus/nexusrpc/handle.go:25-26,34 @ v1.32.0`). Go joins an
empty path into a relative path, writes it directly after `//` and
parses the resulting string as a request URL (Go 1.26.8
`net/url/url.go:486-496,816-842,1228-1251` and `net/http/request.go:902-921`).
The workflow supplies the service name in its command
(`components/nexusoperations/workflow/commands.go:220-227 @ v1.32.0`).
Using it as the host would let the workflow choose which host the server
contacts, including a private address or a metadata service.

**Decision on port errors.** Tokeira reports the HTTP client's parse
error, for example `invalid nexus endpoint url: invalid port number`.
For `http://h:99999` Go builds a request for `h:99999` and a direct dial
fails the port range check (Go 1.26.8 `net/lookup.go:430-432`,
`components/nexusoperations/executors.go:1081-1087 @ v1.32.0`). Tokeira
cannot build that request. Reporting the local error avoids guessing
the transport or proxy diagnostic and echoing credentials from an
unparsed URL.

**Unexpected HTTP status.** Starts, cancellations and callbacks use one
formatter. For example, a bare HTTP/1 `599` gives `"599"`, while HTTP/2
gives `"599 "`. The engine reads Hyper's HTTP/1 reason extension before
the runtime consumes the response. An empty phrase leaves only the number.
Hyper omits the extension for a canonical HTTP/1 phrase. HTTP/2 has no
reason on the wire, so the formatter always inserts a space followed by
Go's status text, including `Request Entity Too Large` for 413. The status
code and typed failure still decide retry behavior
(`common/nexus/nexusrpc/client.go:98-134,375-376,425-452`,
`common/nexus/nexusrpc/handle.go:39-46` and
`common/nexus/nexusrpc/completion.go:81-86 @ v1.32.0`,
Go 1.26.8 `net/http/response.go:168-175`, `net/http/h2_bundle.go:9695`,
`net/http/status.go:81-210` and Hyper 1.10.1
`src/proto/h1/role.rs:1041-1050,1147-1149`).

**Decision on HTTP/1 reasons.** Tokeira quotes the bare code when the
reason contains bytes above 0x7F or a space after the code introduces
an empty reason. For example, it quotes `502 Gütter` and `502 ` as
`"502"`. Go preserves the status text, including the trailing space
(Go 1.26.8 `net/http/response.go:168-175`,
`common/nexus/nexusrpc/client.go:449-450 @ v1.32.0`). The HTTP parser
returns an empty reason in both cases (httparse 1.10.1
`src/lib.rs:839-883`). Recovering the text would require parsing the
raw status line below Hyper.

**Protobuf results.** The shared body reader skips a field whose wire
type differs from its declaration. For example, `10 01 12 01 78` yields
data `x`. Field 1 holds metadata entries, field 2 holds bytes and field 3
appends external references. The last data value or map entry for a key
wins. Map keys must be UTF-8. The reader validates unknown fields too.
An explicit stack matches each end marker to its start and allows 10,000
nested groups inside the outer unknown group. Go starts that group at
depth 10,000 and rejects a negative remaining depth. A field numbered
2^29 is invalid at the top level and in a map entry. Inside a skipped
group the reader accepts it because the tag parser allows numbers
through 2^31 − 1 (protobuf-go v1.36.11 `internal/impl/decode.go:153-159`,
`internal/impl/codec_map.go:130-137` and
`encoding/protowire/wire.go:130-149,168-177,525-531`). Malformed data ends
the attempt before a result is delivered
(`proto/upstream/temporal/api/common/v1/message.proto:33-44`,
`common/nexus/payload_serializer.go:58-63 @ v1.32.0`, protobuf-go v1.36.11
`internal/impl/decode.go:136-230`, `internal/impl/codec_map.go:115-170`,
`internal/impl/codec_gen.go:5052-5064,5410-5413` and
`encoding/protowire/wire.go:28,113-158`).

**Decision on unknown bytes.** Go retains unknown fields in the message.
Tokeira discards them after checking the raw body against the transport
limit. This keeps unknown bytes from bypassing the limit without changing
the stored payload format. For example, an unknown field alone can fill
the body even though the decoded payload has no known fields
(`components/nexusoperations/response_size_limiter.go:44-53` and
`components/nexusoperations/executors.go:308-315 @ v1.32.0`,
protobuf-go v1.36.11 `internal/impl/decode.go:216-229`).

**Decision on duplicate content fields.** Tokeira keeps the last valid
spelling in bytewise key order, so `type=a` wins over `Type=b` for every
delivery. Temporal's `Header.Set` keeps the last entry in Go map iteration
order, which may vary. The ordered metadata map makes retries reproducible
without choosing a new ordering. Body length still controls framing and
each Nexus link remains a separate field
(`common/nexus/nexusrpc/server.go:73-83` and
`common/nexus/nexusrpc/api.go:65-69 @ v1.32.0`).

**HTTPS key exchange.** Operations and completion callbacks use the
[outbound TLS policy](../dsql-connector-sqlx-09/design.md#outbound-tls).
For example, a TLS 1.3 endpoint that accepts only X25519MLKEM768 can
serve a cancellation, and a callback endpoint that accepts only X25519
can receive a completion. The Nexus client supplies its own aws-lc-rs
configuration so embedding applications need no process-wide change.
It verifies the hostname and chain against WebPKI and system roots and
offers HTTP/2 and HTTP/1.1.

**Decision on transport diagnostics.** Use Go's cause text for deadlines,
refused connections, unknown hosts, certificate trust failures, handshake
failures and resets. Use the endpoint host and port when the resolved peer
is unavailable. Omit the local address and DNS server when unavailable.
For example, a reset can read `read tcp h:443: read: connection reset by peer`.
The HTTP client does not expose all of Go's socket or resolver details.
Looking up the host again could report a different peer. Keep the underlying
diagnostic for other causes, including certificate details specific to the
TLS library, so the operator can diagnose the failure
(`net/net.go:198,501-523,649,717-727`, `net/dial.go:541,806`,
`crypto/tls/common.go:1817`, `crypto/x509/verify.go:157` in Go 1.26.8).

The failure determines whether the caller retries. For example, a 503
records the handler failure directly on the attempt. A 400 without a retry
override ends the start and wraps the cause in the operation failure.
Cancel stores the direct failure in either case.

| Answer | Outcome | Effect |
|---|---|---|
| Retryable handler error | `handler-error:<type>` | Record the handler type, message, retry override and cause, then back off |
| Non-retryable handler error | `handler-error:<type>` | Fail the operation on start or only the cancellation on cancel |
| Unexpected response, including an empty token or malformed link | `unknown-error` | Back off with a retryable `CallError` |
| Oversized response | `unknown-error` | Fail a start with a non-retryable `CallError`. Cancel backs off |
| Oversized start token | `invalid-operation-token` | Fail the operation with a non-retryable `CallError` |
| Unsuccessful operation | `operation-unsuccessful:<state>` | Resolve the operation as failed or canceled |

A typed synchronous failure preserves the handler's message, stack and
cause. An unmarked failed `nexus.OperationError` becomes a non-retryable application
failure of type `OperationError`. A marked wrapper with a cause and an older
424 response carrying only a state header both expose the underlying
failure. For example, a message-only legacy body retains just its message
(`common/nexus/nexusrpc/client.go:346-374`, `common/nexus/nexusrpc/api.go:289-296`,
`components/nexusoperations/completion.go:55-82` and
`common/nexus/failure.go:192-230,261-287 @ v1.32.0`).

A handler's explicit retry override takes precedence. Without one,
`BAD_REQUEST`, `UNAUTHENTICATED`, `UNAUTHORIZED`, `NOT_FOUND`,
`NOT_IMPLEMENTED` and `CONFLICT` are terminal. Other types are retryable.
A missing endpoint gives `NOT_FOUND` with message `endpoint not registered`,
no cause and no override (`components/nexusoperations/executors.go:178-188,698-709`,
`common/nexus/nexusrpc/failure_converter.go:67-96,202-212 @ v1.32.0` and
`nexus/errors.go:240-279` in Nexus SDK Go v0.6.0).

A Temporal handler sends `temporal.api.failure.v1.Failure` details as
proto JSON. For example, the cause of a marked wrapper can be an application
failure of type `MyError`. Decode the details, restore the message and stack
from the enclosing Nexus failure and prefer its explicit cause when present.
The proto retains its encoded attributes. A `nexus.HandlerError` instead
carries attributes as unpadded URL-safe base64 of a JSON Payload. A canceled
start or completion keeps an existing cancellation failure intact. For
other causes copy the message, stack and nested cause into a cancellation
failure. The operation wrapper carries the scheduled event and the accepted
token, if any (`service/frontend/nexus_handler.go:458-481,510-557`,
`common/nexus/failure.go:109-183,192-287` and
`components/nexusoperations/completion.go:55-114 @ v1.32.0`).

**Decision on legacy cancellations.** Tokeira uses the workflow HSM rule
for both the start reply and the callback. For example, a canceled reply
with an application failure `stop` and nested cause `reason` gives the
caller a cancellation `stop` caused by `reason`. Both paths reach the same
conversion in `components/nexusoperations/executors.go:529-542,944-960`
and `components/nexusoperations/completion.go:90-114,211-223 @ v1.32.0`.
The wrapper includes the token in both the current and deprecated fields.

CHASM passes the converted start failure through on cancellation and
classifies a callback by the converted failure type. A callback with an
application failure therefore fails the operation. Its wrapper sets only
the current token field (`service/frontend/nexus_completion_http_handler.go:377-390`,
`chasm/lib/nexusoperation/task_handler_helpers.go:272-280,312-324`,
`chasm/lib/nexusoperation/operation.go:235-240,275-283,364-365` and
`chasm/lib/workflow/nexus_methods.go:79-99,346-359 @ v1.32.0`).
Tokeira has one workflow history path. The HSM rule lets older SDKs
recognize both the cancellation and the operation token regardless of
which reply reaches history first.

An opaque failure with a payload preserves its cause twice. For example, a failure
with metadata `{"type":"other"}` and cause `{"message":"inner"}` has a
converted cause and a `json/plain` payload containing
`{"metadata":{"type":"other"},"cause":{"message":"inner"}}`. Only the outer
message and stack trace are removed. The SDK omits empty fields, sorts
metadata keys and keeps the handler's details as raw JSON. Empty metadata
alone selects `NexusFailure` without a payload. An explicit `details: null`
is raw JSON and contributes `{"details":null}`
(`common/nexus/failure.go:198,261-316 @ v1.32.0`,
`nexus/api.go:15-26` in Nexus SDK Go v0.6.0 and
`encoding/json/stream.go:264-278`, `encoding/json/indent.go:51-85`
in Go 1.26.8).

The runtime converts failures from starts, cancellations, worker replies
and callbacks the same way. For example, a worker's JSON details
`{"z":1.00, "a":"&"}` keep the key order and number spelling. The SDK
removes the space and writes the ampersand as `\u0026`
(`common/nexus/failure.go:57-68,290-309 @ v1.32.0` and
`encoding/json/indent.go:51-85` in Go 1.26.8).

A malformed typed response records a retryable `CallError` attempt. For
example, the client rejects a numeric handler type or an array of operation
error details even inside a worker's legacy cause. A handler response
prefixes the diagnostic with `failed to convert Failure to error: `.
The first mistyped handler or operation error field in document order
determines the diagnostic. For example, `{"type":"a","RetryableOverride":1,"type":2}`
names `retryableOverride`, and `{"State":1,"state":"failed"}` names `state`.
The client checks typed details throughout HTTP and worker cause chains
before history applies its depth limit. For example, a worker's handler
error with 92 causes and `{"type":1}` at the root records a retryable
`CallError`. A malformed JSON value deeper in the chain prevents the
frontend from sending that response at all. The runtime reads each
top-level member of the original details, decodes escaped names
and matches them without regard to case. A map alone would lose repeated
members. Each valid value replaces the preceding value. A JSON null clears
the optional retry override and leaves a string unchanged
(`common/nexus/nexusrpc/failure_converter.go:27-44,134-186`,
`common/nexus/nexusrpc/client.go:121-133,346-355`,
`common/nexus/nexusrpc/server.go:172-176 @ v1.32.0`,
`encoding/json/fold.go:22-49` and
`encoding/json/decode.go:248-252,666-703,737-738,767-770,897-908` in Go 1.26.8).

Invalid JSON in a worker's top-level legacy details returns `INVALID_ARGUMENT`
before matching consumes the task. Invalid nested JSON prevents the
frontend from writing the response and gives the client a retryable
`INTERNAL` failure with no message. A missing start outcome gives
`INTERNAL` with message `empty outcome`
(`service/frontend/workflow_handler.go:6420-6445,6468-6502`,
`service/frontend/nexus_handler.go:488-526,560-564,812-829`,
`common/nexus/nexusrpc/server.go:172-176`,
`common/nexus/nexusrpc/failure_converter.go:134-186`,
`common/nexus/nexusrpc/client.go:98-133,346-355` and
`components/nexusoperations/executors.go:561-576,861-868,1062-1089 @ v1.32.0`).

**Decision on JSON limits.** Tokeira keeps the JSON decoder's finite number
range and recursion limit of 128. For example, a handler detail containing
`1e400` or 129 nested arrays fails decoding. Using the same decoder for
admission and conversion prevents rounding an out-of-range number to a
different value and bounds stack use when parsing and dropping untrusted
trees. Temporal can preserve these values as raw JSON. Go checks the number
syntax and permits up to 10,000 levels of nesting. It skips unknown fields
without converting their numbers (`common/nexus/nexusrpc/client.go:89-95`,
`common/nexus/nexusrpc/failure_converter.go:134-142 @ v1.32.0` and
`encoding/json/stream.go:261-278`, `encoding/json/scanner.go:148,179-185,466-494`,
`encoding/json/decode.go:363-399` in Go 1.26.8). Tokeira treats these values
as undecodable JSON. Top-level legacy worker details fail admission, nested
worker details give `INTERNAL`, a handler response falls back to the HTTP
status and a callback receives HTTP 400.

History conversion errors leave the operation pending without recording an
attempt. For example, an unknown field in a handler's encoded payload or
its external payload details fails history conversion. A Temporal failure's
proto JSON allows unknown fields (`common/nexus/failure.go:198-207,231-259`
and `components/nexusoperations/completion.go:61-73 @ v1.32.0`).

The frontend checks the callback's SDK error before history lookup.
The lane checks the running state, operation, scheduled event and request
identity before converting the failure. For example, invalid encoded
attributes receive HTTP 404 after completion or on a closed run without
a matching reset, and HTTP 400 with `BAD_REQUEST` and message `bad request`
on a live match. A worker whose
reply matching has accepted receives success even if conversion fails
(`common/nexus/nexusrpc/completion.go:257-291`,
`service/frontend/nexus_completion_http_handler.go:236-249,336-351`,
`components/nexusoperations/completion.go:61-73,199-247`,
`service/history/hsm/tree.go:495-511`, `service/history/consts/const.go:51`,
`common/nexus/failure.go:338-348,391-398`, `common/nexus/nexusrpc/server.go:137-149`
and `service/matching/matching_engine.go:2803-2826 @ v1.32.0`).

History retries the same start or cancellation task after a conversion
error. Describe stays unchanged. Temporal starts the task counter at one
and increments it before trying immediate resubmission through attempt
ten. Tokeira makes those nine retries eligible immediately, subject to
driver capacity. After `n` consecutive failures from ten onward, the
interval is one second times `1.1^n` capped at three minutes. The delay
is 80 percent of the interval plus a uniform whole number of nanoseconds
from zero up to, but excluding, the integer part of 20 percent. For
example, the first delayed retry waits about 2.075 to 2.594 seconds
(`service/history/outbound_queue_factory.go:260-279`,
`service/history/queues/executable.go:94-98,244,574,723-739,795-840`,
`common/util.go:69-71,250-256` and `common/backoff/retrypolicy.go:153-184 @ v1.32.0`).

### Stopping a delivery when history cannot convert its answer

The 70th conversion error stops delivery across restart and takeover.
For example, after 70 malformed start answers a new owner finds the
operation pending but has no start to send. Takeover after 69 errors
gives the new owner a fresh count. Renewal keeps the same count.

**Decision on persistence.** Temporal counts unexpected errors on the
queue executable. With the default settings it marks that executable at
70 and writes the task to the cluster's dead-letter queue on the next
execution, without invoking the handler
(`service/history/queues/executable.go:142,367-384,402-421,574-581,613-623`
and `common/dynamicconfig/constants.go:2860-2869 @ v1.32.0`).
Tokeira commits the stop as soon as it counts the 70th error. Its queues
are reconstructible, so a queue entry alone would lose the stop during
recovery. The conversion count and the last error live only in memory.

**Decision on recovery and diagnostics.** A reset re-arms eligible delivery.
For example, replay through a schedule with no start rebuilds the operation
with `delivery_stopped` false because no history event records a stop.
Temporal refreshes tasks on rebuilt state
(`service/history/ndc/state_rebuilder.go:137-142 @ v1.32.0`).
Temporal logs a terminal task failure at error level with the namespace,
workflow and run IDs, unexpected error count and last error. It counts
the failure and records dead-letter writes. Operators can list and merge
those tasks
(`service/history/queues/executable.go:229-234,402-421,574-582,614-620`,
`service/history/tasks/utils.go:31-39` and
`service/frontend/admin_handler.go:1801-1817,1857-1890 @ v1.32.0`).
Tokeira derives delivery from the run and has no queue of failed tasks
to merge. The runtime logs one error when storage confirms a new stop. It names the
namespace, workflow ID, run ID, operation ID and start or cancel. It
includes both counts and the last conversion error. For example, a start
can stop after 70 conversion failures with zero completed attempts.
The message explains that the operation stays pending until it completes,
times out or is canceled, or the run is reset. The runtime increments
`tokeira_runtime_nexus_outbound_delivery_stops_total` for the namespace
and method (`StartOperation` or `CancelOperation`) only. A failed write
or rediscovery produces neither the stop log nor the count. If the write
commits but storage returns an error, a retry finds the stop already in
place. The log and counter can miss that stop.

**Decision on error text.** Temporal logs the full error
(`service/history/queues/executable.go:614-620 @ v1.32.0`). A conversion
error can repeat text supplied by the handler. To bound the memory held
across write retries and the size of the log field, Tokeira gives the error
one quarter of the 4,000-byte service error budget. For example, an error
of 1,000 bytes fits unchanged. A longer error keeps the longest UTF-8
prefix that fits with `... <truncated>` in 1,000 bytes. Worker and HTTP
replies share the formatter. The lane copies the optional diagnostic
before committing because discovery can retire the retry entry as soon
as the stop is visible. The failure count alone holds the reply and
restricts a retry to writing the stop, even if the text is unavailable.

The runtime counts HTTP and accepted worker replies on the original
acquisition. It submits `NexusDeliveryStopped` through the same fenced
lane as a retryable attempt failure. The lane checks the lease and the
source operation. The kernel checks the run, schedule, start or
cancellation phase, cancellation request and completed attempt count.
A late result cannot stop a replacement delivery. An interrupted write
leaves only the write eligible for retry on that acquisition. Once
matching accepts the reply, the worker still receives success.

The transition sets `PendingNexusOperation.delivery_stopped` without
appending history, completing an attempt or waking the workflow. Before
a start only the invocation can be delivered. After a start only the
cancellation can be delivered. One flag therefore covers both cases.
`derive_operations` omits that delivery, so the normal operation comparison
deletes its descriptor on commit. Recovery and validation of an already
read descriptor use the same derivation. Worker capacity estimates also
exclude the stopped delivery.

Describe keeps the scheduled state and the last recorded attempt,
completion time and failure. A scheduled retry has no next attempt time.
For example, a first start shows zero completed attempts in the workflow
HSM. CHASM counts the scheduled invocation as attempt one. Neither adds
the 70 conversion errors to that number
(`components/nexusoperations/statemachine.go:50-63,91-95,259-265`,
`service/history/api/describeworkflow/api.go:706-735,748-767`,
`chasm/lib/nexusoperation/operation_statemachine.go:18-27,88-99`,
`chasm/lib/nexusoperation/operation.go:529-548,687-717` and
`chasm/lib/workflow/nexus_methods.go:289-318 @ v1.32.0`).

A cancellation requested before start waits for the operation token.
A matching completion can supply the missing start and resolve the operation
in the same transition (`components/nexusoperations/statemachine.go:364-380,428-449`,
`components/nexusoperations/completion.go:199-223` and
`chasm/lib/nexusoperation/operation.go:173-203,254-285 @ v1.32.0`).
Schedule-to-close remains active. Schedule-to-start applies until start,
and start-to-close applies after start, including during a stopped
cancellation. Timeout recovery reads the pending operation independently
of delivery. A terminal outcome removes the flag with the operation
(`components/nexusoperations/tasks.go:50-63,261-276,315-325` and
`chasm/lib/nexusoperation/operation_tasks.go:308-330,349-356,390-397 @ v1.32.0`).

### Discovery on ticks and wakes

Discovery reads at most 128 descriptors per pass. It visits at most
sixteen distinct streams, even when it resumes partway through a home.
Each visit can read eight descriptors, enough to fill every delivery slot
on the shard. A publication or conversion retry can wake the driver
between ticks. Both kinds of pass advance the same rotation.

The first page asks for the free slots. If a full page leaves slots free,
a follow-on can use the balance of the eight. For example, with one slot
free, a start due tomorrow can cost one read of one descriptor and a second
read of seven. A cooldown, busy key or unaccepted intent can also leave
room. Each tick replaces the unused allowance with 112, enough for
sixteen visits with seven descriptors left each. Any pass can spend
that allowance until the next tick. A successful follow-on costs one
per descriptor returned, with a minimum of one because even an empty
page takes a storage round trip. For example, a request for seven that
returns two costs two. An empty page costs one. Failed reads and reads
skipped for a full home or lost lease cost nothing. A tick can spend
the whole allowance. No home is guaranteed a second page, and a
burst of wakes cannot replenish the allowance.

Follow-ons wait for all first pages and yield to due deadlines. If
capacity runs out, the cursor resumes immediately before the first
eligible descriptor left undelivered. The pending counter records every
read except the follow-on, including targeted and conversion reads.
Each deadline read uses one page limited to free slots.

With T ticks and W wake passes, discovery reads at most
`128 × (T + W)` descriptors. At ten ticks per second this gives
`1,280 + 128 × W`. Across those ten intervals the sum of follow-on
descriptors and successful empty follow-on reads is at most 1,120.
W counts passes after notification coalescing and has no fixed limit.
With no skips, each descriptor uses a delivery slot,
at most 32 per pass or `320 + 32 × W` at ten ticks. Deadline reads are
separate.

Stopped deliveries cost zero descriptors. With sixteen homes, eight
streams each and sixteen visits per pass, a rotation takes eight passes.
With a free slot, no other work and ten timely ticks per second, even
100,000 stopped starts leave a new start eligible on the first visit,
within 0.8 seconds. If an existing captured range must first return an
empty page, allow two visits or 1.6 seconds.

For P other skips, full eight-descriptor visits take
`ceil((P + 1) / 8)` visits from the beginning. With up to P skips per
scan, a start behind the cursor can take
`ceil(P / 8) + 1 + ceil((P + 1) / 8)` visits, including an empty read.
A wake can advance the rotation but arrive after the shared allowance
is spent. With only one slot and no follow-ons, allow P + 1 visits from
the beginning or 2P + 2 behind the cursor. For example, 100 future starts
can take 13 full visits or 101 single-descriptor visits. These figures
assume capacity on each visit and a stable range of skips. Lost capacity,
missed ticks and deadlines that preempt follow-ons can extend the wait.

A temporary lease lapse suspends dispatch. The driver drops the discovery
cursor and ordinary cooldowns for the inactive shard. Renewal of the same
acquisition preserves conversion counts, retry times and worker reply
holds. For example, if conversion of an accepted reply fails during the
lapse, the driver counts it and re-arms the timer on renewal. An expired
lease cannot authorize a delivery. Canceling the acquisition detaches the
old replies.

Each acquisition keeps one entry per observed Nexus start or cancellation,
keyed by operation, request and attempt. The deadline index has at most
one timer per entry. A stop needs no conversion timer. A worker can install a
hold after dispatch returns, so its route refers to the same entry.
Each complete scan removes entries unseen since the preceding scan ended
and clears the marks on the others. A partial scan, failed read or read
for a single deadline cannot establish absence. The bound is the number
of distinct incarnations observed since the end of the second most recent
complete scan, or since acquisition if fewer than two scans have finished.
For example, a mark from a partial scan abandoned during a lease lapse
survives the next complete scan even if the operation is absent. Another
complete scan without a sighting retires it.

The ordinary cooldown table and its eviction index each hold at most 4,096
entries across all outbound deliveries. Every completion records its delay.
When the table is full the driver evicts the settled entry with the earliest
deadline, or the earliest retry if all entries are failures. A delivery in
progress carries its failure count within the existing admission limit.
For example, a failed delivery waits two seconds even if the table is full
when it finishes. Repeated failures double the delay up to 64 seconds.
Cooldown capacity never decides whether a new operation may dispatch.

The same ordered deadlines serve eviction and wakeup. The driver indexes
the earliest pending retry per shard so a full shard costs one comparison
even if it owns thousands of timers. A consumed timer keeps its place in
eviction order. Each stream publishes its earliest available conversion
timer when it changes. Selecting the next deadline needs no Nexus lock.

**Decision on depth.** Tokeira allows 90 failures plus a root handler
so the entire workflow task can be decoded. For example, 45 Nexus failures
followed by 46 Temporal failures fail history conversion. A handler at
the root has one reserved slot regardless of origin or retry header.
An explicit Nexus cause replaces the embedded Temporal cause. The embedded
cause must parse, but only the retained cause counts. Temporal converts
causes recursively without this depth limit
(`common/nexus/nexusrpc/client.go:98-117` and
`common/nexus/failure.go:198-207,280-287 @ v1.32.0`). Prost allows 100
nested messages. Five levels reach the operation failure through the
workflow task, history, event and attributes. The handler takes one more
and the deepest application details take four. The runtime extracts raw
details in one pass. It skips extraction on an overlong HTTP chain only
when the chain contains no typed handler or operation error.

**Decision on size.** Tokeira limits the converted failure to half the history
transaction limit, 2 MiB by default. The other half accommodates the
operation wrapper, payload metadata, event envelopes, a missing start and
a scheduled workflow task. For example, a 4096-byte token occurs twice
in the wrapper and once on a fabricated start, and service and operation
names take at most 1000 bytes each. The runtime checks the encoded
protobuf size after adding each outer failure so it stops before making
more copies of an oversized suffix. Temporal serializes each opaque suffix
and checks the whole batch at persistence
(`common/nexus/failure.go:290-309`,
`common/persistence/history_manager.go:362-373`,
`common/dynamicconfig/constants.go:134-137` and
`common/primitives/constants.go:10-11 @ v1.32.0`). Tokeira reserves space
before delivery can propose a terminal write that cannot fit. Storage
still checks the complete batch.

The start and cancellation interval begins at one second and doubles up to
one hour. The runtime adds a uniform whole number of nanoseconds from zero
up to, but excluding, one fifth of this interval to four fifths of it.
It uses the stack's identity source so tests can supply exact draws.
The command carries the completion time and the retry time derived from it.
A fence check can delay submission without shortening the recorded delay.
The kernel never samples again on an ownership conflict or replay
(`common/backoff/retrypolicy.go:141-184` and
`components/nexusoperations/statemachine.go:279-286,629-635 @ v1.32.0`).
The operation timer can still resolve the pending
operation before the next attempt. A retryable cancellation failure
after schedule-to-close still enters `BACKING_OFF` if the timer has yet to
commit. It emits no cancellation failure event
(`common/nexus/nexusrpc/client.go:89-134,291-376,425-462`,
`components/nexusoperations/executors.go:308-315,529-576,858-895,962-1021,1050-1089`,
`components/nexusoperations/statemachine.go:276-288,626-638` and
`components/nexusoperations/config.go:122-132,189-196 @ v1.32.0`).

A completed worker response acknowledges a cancellation request. For example,
a start response to a cancel task completes the request once and leaves the
operation pending. Matching distinguishes the response from a failure or a
timeout. The cancel handler accepts the response without inspecting its
variant (`service/matching/matching_engine.go:2710-2717`,
`service/frontend/nexus_handler.go:702-709` and
`components/nexusoperations/executors.go:897-916 @ v1.32.0`).

Worker dispatch uses the disposable delivery deadline. Matching reserves one
second of the call budget for the reply. A ten-second call leaves at most
nine seconds for the worker. Expiry prevents handout and fences late replies.
The broker retains the deadline when it skips an expired offer and counts
one removal for an offer never dispatched. Rediscovery uses the publishing
acquisition and attempt to commit the failure. A missing route permits
redispatch and cannot establish a timeout. A start or cancellation that
expires records `upstream timeout` with handler type `UPSTREAM_TIMEOUT`,
unspecified retry override and no cause. The type makes the failure
retryable. The outcome is `handler-error:UPSTREAM_TIMEOUT`
(`service/frontend/nexus_handler.go:483-486,702-705`,
`common/nexus/nexusrpc/failure_converter.go:67-96`,
`common/nexus/failure.go:231-250`,
`components/nexusoperations/config.go:15-33`,
`service/matching/matching_engine.go:2663-2665,2713-2717,2803-2808` and
`common/contextutil/deadline.go:32-38 @ v1.32.0`).

Expiry uses the dispatch time plus the buffered interval. The monotonic
clock fences polling and replies. The dispatch wall clock gives the same
deadline for the stored failure and the retry. For example, a ten-second
request dispatched at noon expires at 12:00:09. Rediscovery at 12:00:09.750
leaves the first retry in the interval [12:00:09.800, 12:00:10).
Describe reads both stored completion times. Rescheduling keeps the last
start time. Async acceptance records a completed attempt and replaces
that time with the time of the started event
(`components/nexusoperations/statemachine.go:91-95,259-288,364-375,537-541,626-638`
and `service/history/api/describeworkflow/api.go:761-764,801-804 @ v1.32.0`).

**Decision on worker cleanup.** Matching removes its reply channel when
the call returns (`service/matching/matching_engine.go:2669-2671 @ v1.32.0`).
Tokeira releases the driver slot while the worker runs. It keeps the
expired route for up to one more maximum request interval of ten seconds
before the next full timeout scan reclaims it. This gives the driver
several one-second discovery cycles to record the failure. Losing the
route can lose at most one attempt record. The driver rediscovers and
redispatches any pending work. A failed expiry write can be retried
while the incarnation remains current and within the grace period.

A run close or resolution withdraws queued offers indexed by run and
scheduled event. A poll removes that index entry under the same mutex.
The response route stays indexed by incarnation until consumed or
retired. A worker that replies before expiry after a callback won receives
success and the caller writes nothing. Polling counts a single dispatch.
Only withdrawing a queued offer counts a removal
(`service/matching/matching_engine.go:2669-2671,2693-2718,2803-2820 @ v1.32.0`).
A driver that loaded the run before close can still publish after cleanup.
Discovery can also find the operation gone and return obsolete. Both routes
expire at the original deadline and the full scan reclaims them after
the same grace period.

**Decision on worker headers.** Temporal applies the configurable
`frontend.nexusRequestHeadersBlacklist`. Tokeira uses the default list
without a setting because it has no dynamic configuration for this filter.
It removes `accept-encoding`, `x-forwarded-for`, `xdc-redirection`,
`xdc-redirection-api` and `temporal-nexus-failure-support` on both methods.
Start also separates content and callback fields. On poll the
broker writes both spellings of the remaining request timeout and subtracts
queue time from a parseable operation timeout, preserving other values.
Matching accepts Go's `time.ParseDuration` syntax. For example, `1m2.5s`
becomes `62000ms` after half a second. A malformed value passes through
(`common/nexus/nexusrpc/server.go:206-211,247-250`,
`common/dynamicconfig/constants.go:1061-1071`,
`service/frontend/nexus_handler.go:254-265,418-429,642-658`,
`service/matching/task_queue_partition_manager.go:1099-1113` and
`service/matching/matching_engine.go:2781-2790 @ v1.32.0`).

## Data Models

| Type | Change | Wire counterpart |
|---|---|---|
| `CommandAnnotations.nexus_header` | The edge lowercases keys and the kernel moves the map into the scheduled event | `ScheduleNexusOperationCommandAttributes.nexus_header` (6) to `NexusOperationScheduledEventAttributes.nexus_header` (6) |
| `tokeira_kernel::WorkflowCommand` | `InvalidNexusOperation { refusal: NexusCommandRefusal }` | `WorkflowTaskFailedEventAttributes` with cause `BAD_SCHEDULE_NEXUS_OPERATION_ATTRIBUTES` |
| `HistoryEventKind::WorkflowUpdateCallbacksAttached` | The appended variant carries `workflow_update_options: Vec<WorkflowUpdateOptionsUpdate>` under its own discriminant. The serializer writes `WORKFLOW_EXECUTION_OPTIONS_UPDATED` with only field 8 set in the existing envelope. | `WorkflowExecutionOptionsUpdatedEventAttributes.workflow_update_options` (8) |
| `WorkflowUpdateOptionsUpdate` (kernel) | new: `update_id`, `attached_request_id`, `attached_completion_callbacks` | `WorkflowExecutionOptionsUpdatedEventAttributes.WorkflowUpdateOptionsUpdate` |
| `WorkflowState` | `held_update_callbacks: BTreeMap<String, Vec<WorkflowUpdateOptionsUpdate>>` in extension section 10 only. Each callback retains its protobuf bytes and links. | none |
| edge constants | `MAX_CALLBACKS_PER_EXECUTION = 2000`; keys renamed | `callback.maxPerExecution`, `callback.allowedAddresses` |
| edge metric | `+ tokeira_edge_nexus_request_errors_total` | `nexus_request_errors` |

`PendingNexusOperation.last_attempt_complete_time` lives outside the
positional layout. The Nexus flag in TKW5 requires section 11 with triples
of operation id, scheduled event id and completion time in operation id
order. When any delivery is stopped, a second vector follows with the stopped operation
ids and scheduled event ids in the same order. For example, a stopped
first start alone has an empty time vector and one stop. A mismatched
schedule, duplicate id, missing section or empty stop vector fails decoding.
Both stores select TKW5 for a run with a time, a stop or an inherited
build. The flag is set for a time or stop, so a run that only inherits a
build needs no section 11. Other runs use TKW4. Memory snapshots use
version 9 for an inherited build, a time or stop, a routing
revision, a TKH3 event in history or the transition audit, a buffered
activity start with a worker stamp, or a successor
recipe. Other snapshots use version 8. Version 9 requires the extension
frame even when empty, so losing the trailer cannot silently resume a
stopped delivery. The previous release cannot read a TKW5 run or a version 9
snapshot. A reader supporting only the time vector
rejects the trailing stop data. Without stops the section contains only
the time vector.
An older record without the field gives no completion
time in Describe. Jitter makes inference from the retry time unreliable.

Rescheduling clears only the next attempt time. Describe retains the
previous failure and its completion time together until the next start
completes. For example, accepting the retry asynchronously updates the
time and clears the failure (`components/nexusoperations/statemachine.go:91-95,259-288,364-368`
and `service/history/api/describeworkflow/api.go:759-765 @ v1.32.0`).
JSON includes the time and stop directly. System Nexus delivery sends a reference
and the receiver reloads the operation from the source run.

A cancellation with a handler failure selects TKH3 for its batch.
`NexusOperationCanceledWithFailure` carries the wrapped failure under an
appended discriminant, so even a buffered cancellation has an unambiguous
layout. The public event is `NexusOperationCanceled` with field 2 populated
(`proto/upstream/temporal/api/history/v1/message.proto:1144-1152`).
The caller reads the recorded wrapper even after the pending operation
is gone. A cancellation without a recorded failure retains its operation
identity so the edge can supply the generic cancellation. Caller headers already
fit TKH2. A batch without failures on cancellations, event markers, command
metadata, child overrides or routing revisions keeps TKH2 bytes and History Size.

The callback URL, token, start time and links use the transport and command types.
The existing history events carry the resulting links and event time.

## Replay signatures

Baseline: `../temporal-v1.32-compatibility/reference/outcomes-v1.32.0.json`. Causes
marked *replay* are recorded by the replay task before their fix lands.

The baseline records failures for all 69 entries in `TestNexusStandaloneTestSuite`
and all 16 in `TestNexusWorkflowUpdateTestSuite`. These totals include the
suites and parent tests. The fork's skip registry leaves
[two standalone cases and six update cases](requirements.md#cases-that-run-with-the-gates-off)
to run with the gates off. The checkpoint corpus runs confirm all eight
expected passes.

List and count check the namespace before the standalone gate
(`common/rpc/interceptor/namespace_validator.go:202-217,315-320 @ v1.32.0`).
Five update cases share a handler that checks the response link and can
return the outcome directly without a registered callback
(`tests/nexus_workflow_update_test.go:112-143` and
`service/history/api/updateworkflow/api.go:282-312 @ v1.32.0`).
When the acceptance event includes the request, it carries the caller's
request ID and callbacks
(`service/history/workflow/update/update.go:635-647` and
`service/history/historybuilder/event_factory.go:432-447 @ v1.32.0`).
The [update contract](../v132-lifecycle-fidelity/requirements.md) covers
the response link and the accepted request in Requirements 4 and 20.

| Suite / leaf | Baseline | Cause | Requirement |
|---|---|---|---|
| `TestCallbacksSuite{HSM,CHASM}/TestWorkflowCallbacks_InvalidArgument/{url_not_configured,https_required}` | fail | rules under the old key | 1.1 |
| `…/TestWorkflowCallbacks_InvalidArgument/too_many_callbacks` | fail | "workflow" text | 2.1 |
| `…/TestScheduledCallbackTokenMigration_LegacyWriteEnvelopeRead` | fail | internal token | 10.2 |
| `TestLinksTestSuite` signal-with-start leaves | fail | `nexus endpoint not found: __temporal_system` | 4, 5 |
| `TestSignalWithStartFromWorkflowTestSuite` | 1 fail, 11 unfinished | same, then the suite stops | 4, 5 |
| `TestNexusWorkflowTestSuite{HSM,CHASM}/TestNexusOperationSystemEndpoint` | fail | `TestService` fixture | 10.2 |
| `TestNexusWorkflowTestSuiteHSM` methods with `CrossTree` or `AfterFrameworkFlip` | fail / unfinished | internal tree placement or a change of framework | 10.2 |
| `TestNexusApiTestSuite*/…_Outcomes/*` error outcomes | fail | no `nexus_request_errors` | 8.1 |
| `TestNexusAPIValidationTestSuite/…_NamespaceNotFound` | fail | *replay* (exact label map) | 6.5 |
| `TestNexusWorkflowTestSuite*/TestNexusOperationCallerMetrics` | fail | no caller metrics | 8.2 |
| `…/TestNexusAsyncOperationWithMultipleCallers/*` | pass in both modes | Worker callbacks use the admitted system URL and can attach to one backing workflow | 2.3, 3.1 |
| `…/TestNexusOperationScheduleToCloseTimeout` | pass in both modes | The worker can start its backing workflow with the system callback and leave the operation pending until timeout | 3.1 |
| `…/TestNexusOperationAsyncCompletionBeforeStart` | fail in both modes | The synthesized start lacks the backing workflow's start or attachment link | 12.2, 12.3 |
| `…/TestNexusOperationStartsStandaloneActivityBidirectionalLinks` | fail in CHASM, skipped in HSM | The external response decoder discards the Activity link | 12.1 |
| `…/TestNexusOperationAsyncStandaloneActivityCompletionBeforeStart` | HSM skipped, no CHASM result in the replay | The completion path drops the activity link before synthesizing the start (`tests/nexus_workflow_test.go:824-892 @ v1.32.0`) | 12.2 |
| `…/TestNexusOperationAsyncFailure` | fail in both modes | The handler posts to an empty callback URL. An external failure also needs Nexus JSON decoding | 11.1, 11.3 |
| `…/TestNexusOperationAsyncCompletionAfterReset` | fail in both modes | The handler posts to an empty callback URL. The original token identifies the run closed by reset | 11.1, 11.3 |
| `TestNexusStandaloneTestSuite/TestListStandaloneNexusOperation/NamespaceNotFound` | fail | List returns `UNIMPLEMENTED` before looking up the namespace | 7.1, 10.2, 10.3 |
| `…/TestCountStandaloneNexusOperation/NamespaceNotFound` | fail | Count returns `UNIMPLEMENTED` before looking up the namespace | 7.1, 10.2, 10.3 |
| Other `TestNexusStandaloneTestSuite` leaves | fail | Require an operation or validation behind Standalone_Gate | 10.2 |
| `TestNexusWorkflowUpdateTestSuite/TestWorkflowUpdateAsyncNexusOperation` | fail | The update response lacks the acceptance link and the accepted request omits the callbacks | 10.2, 10.3 |
| `…/TestWorkflowUpdateCallbackAfterResetCompletedUpdate` | fail | The missing acceptance link prevents the handler from returning the completed result after reset | 10.2, 10.3 |
| `…/TestWorkflowUpdateSyncReturnForCompletedWorkflow` | fail | The missing acceptance link prevents the handler from returning the result after workflow completion | 10.2, 10.3 |
| `…/TestWorkflowUpdateCallbackOnFailedUpdate` | fail | The missing response link prevents the handler from returning the update failure | 10.2, 10.3 |
| `…/TestWorkflowUpdateCallbackOnRejectedUpdate` | fail | The response lacks the workflow link with reason `Update rejected` | 10.2, 10.3 |
| `…/TestWorkflowUpdateRequestIDInAcceptedEvent` | fail | The accepted request omits the caller's request ID | 10.2, 10.3 |
| Other nine `TestNexusWorkflowUpdateTestSuite` methods and `TestUpdateWorkflowSdkSuite/TestUpdateSameRequestIDDeduplicatesCallbacks` | fail | Require registered callbacks for delivery or describe | 10.2 |

## Correctness Properties

*A property is a characteristic that holds across all valid executions of the system —
the bridge between the specification and a machine-checkable guarantee.*

### Property 1: Address policy decision

*For any* URL string and any Address_Rules list, admission succeeds iff the URL equals
System_Callback_URL or Internal_Callback_URL, or it parses with scheme `http` or
`https`, a non-empty host, and the first rule whose pattern matches the host allows its
scheme; otherwise the refusal is the first applicable message of Requirement 1.3–1.5.
An empty list admits exactly the two reserved URLs.

**Validates: Requirements 1.2, 1.3, 1.4, 1.5, 1.6**

### Property 2: Wildcard pattern equivalence

*For any* pattern and host, the edge's matcher agrees with the regular expression
`^` + (literal pieces quoted, joined by `.*`) + `$` that `addressPatternToRegexp`
builds (`chasm/lib/callback/config.go:180-195 @ v1.32.0`).

**Validates: Requirements 1.4**

### Property 3: Callback check order

*For any* list of callbacks, the refusal (if any) is the one `Validate` reaches first:
the count, then per callback in list order URL length, address, header size.

**Validates: Requirements 1.8, 2.1**

### Property 4: Execution cap

*For any* cap `n` and start carrying `k` callbacks, the start is refused with
`"cannot attach more than n callbacks to an execution"` iff `k > n`; *for any* run
holding `m` callbacks and an attachment of `j`, the attachment is refused with the
"to a workflow (m callbacks already attached)" text iff `m + j > n`.

**Validates: Requirements 2.1, 2.3**

### Property 5: Worker handlers receive the system callback URL

*For any* operation on a worker-target endpoint, the `StartOperation` request's callback
URL is `temporal://system` and its callback header carries a token that the inbound
completion route resolves to that operation.

**Validates: Requirements 3.1, 3.5**

### Property 6: System-endpoint command refusal order

*For any* `ScheduleNexusOperation` command on System_Endpoint, the outcome is the first
of: header refusal, unknown service, unknown operation, decode failure, gate refusal
(RPC `UNIMPLEMENTED`, no history written), request-field refusal, request-validation
refusal, then the shared schedule checks; and a refusal of the first, second, third,
fourth, sixth or seventh kind fails the workflow task with
`BAD_SCHEDULE_NEXUS_OPERATION_ATTRIBUTES` and that message.

**Validates: Requirements 4.1–4.7**

### Property 7: Unregistered endpoint at command time

*For any* namespace endpoint set and command endpoint name other than System_Endpoint,
the workflow task fails with `endpoint "<name>" not found` iff the name is not in the
set. The failed completion records no command effects. The retry is pending even
when it is transient and the only new event is the workflow-task failure.

**Validates: Requirements 6.1**

### Property 8: SWS_Operation deduplicates a signal on the running target

*For any* SWS_Operation using USE_EXISTING and any number of retries on
the same running target, the target SHALL record one signal for that id.
The repeat returns the same run id and signal link with `started: false`.

**Validates: Requirements 5.2, 5.3**

### Property 9: Standalone refusal

*For any* of the eight standalone RPCs within the namespace length limit, denial
returns `PERMISSION_DENIED` without a namespace lookup. After authorization,
an empty name returns `INVALID_ARGUMENT` and an unknown name returns `NOT_FOUND`.
Every admitted request returns `UNIMPLEMENTED` `"Standalone Nexus operation is disabled"`
regardless of the operation fields. No request changes state.

**Validates: Requirements 7.1, 7.3**

### Property 10: Request errors and operation latency

*For any* sequence of Nexus HTTP starts and cancels, the `nexus_request_errors` samples
equal, label for label, the `nexus_requests` samples whose handler returned an
error. After namespace lookup succeeds this includes every start outcome other
than `sync_success` and `async_success`, and every cancel outcome other than
`success`. A namespace lookup failure records only `nexus_requests`.

*For any* operation outcome and start time, the committed samples match the
latencies table, with one outcome counter at close and one schedule to start
across the entire operation.

**Validates: Requirements 8.1, 8.2, 8.4–8.7**

### Property 11: Update-callback attachment events

*For any* interleaving of repeat requests, task starts, retries, acceptance,
response, rejection and close, the run records one options event per distinct
unknown request id held through acceptance or attached after acceptance and
before completion. No discarded hold claims its id. The live run deduplicates
buffered attachments immediately and replay recovers each id with its numbered
event. No callback is registered.

**Validates: Requirements 9.1–9.8**

### Property 12: Namespace substitution is single-pass

*For any* namespace name and ID, each occurrence of a namespace field in the
template expands once. Text inside either value stays literal.

**Validates: Requirements 11.1**

### Property 13: Only the fabricated start carries callback metadata

*For any* handler token, links and optional start time delivered before a start
reply, the start precedes the completion and carries the links and token. Its
time is the supplied time or the transition time when absent. The completion
keeps the transition time and carries no links.

**Validates: Requirements 12.2**

### Property 14: Callback templates round-trip

*For any* template composed of literal URL text and the two allowed namespace
fields, validation succeeds and a TOML round-trip preserves the exact template.

**Validates: Requirements 11.5, 11.6**

### Property 15: System delivery preserves the local answer

*For any* target state, service outcome and number of deliveries, the target
SHALL record at most one signal per request id on each run and the source SHALL record
the same result, failure or retry as local execution. A retired source
attempt SHALL leave both runs unchanged. A final peer refusal of a live
attempt SHALL result in backoff or a terminal answer. A successful resend
SHALL leave no failed attempt. A failed verification read SHALL leave the
same attempt pending.

**Validates: Requirements 13.1, 13.2, 13.3, 13.4, 13.5, 13.6, 13.7, 13.8, 13.9, 13.10, 13.11, 13.12, 13.13, 13.14**

### Property 16: Scheduled timeouts respect the run and operation

For any nonnegative run and operation timeouts, a positive run timeout bounds
schedule-to-close and a positive schedule-to-close bounds both secondary
timeouts. History, pending state and dispatch agree on all three durations.

**Validates: Requirements 14.1, 14.2, 14.3**

### Property 17: Only the matching delivery stops

For any completed attempt count on a scheduled start or cancellation,
stopping the matching delivery preserves every public pending field and
emits no history or dispatch. A different attempt or repeated stop is
rejected.

**Validates: Requirements 15.1, 15.3, 15.4**

## Error Handling

| Condition | Internal | External |
|---|---|---|
| Callback URL refused | `ProtoConversionError::InvalidArgument` | `INVALID_ARGUMENT`, Requirement 1 text |
| Start carries too many callbacks | `ProtoConversionError::InvalidArgument` | `INVALID_ARGUMENT` "…to an execution" |
| Attach exceeds the cap | `Reject::CompletionCallbackLimitExceeded` | `FAILED_PRECONDITION` "…to a workflow (m callbacks already attached)" |
| Bad command on System_Endpoint, or unregistered endpoint | `WorkflowCommand::InvalidNexusOperation` | workflow task failed, `BAD_SCHEDULE_NEXUS_OPERATION_ATTRIBUTES` |
| SWS_Gate off at command time | disabled refusal in command order | `UNIMPLEMENTED` "SignalWithStart operation is disabled" |
| Endpoint deleted before start or cancel | `NexusResolution::Failed` on start, `NexusCancellationAttemptOutcome::NonRetryableFailure` on cancel | `NOT_FOUND` handler failure "endpoint not registered", non-retryable |
| Invalid callback expression | Configuration validation error | Startup fails with the field and expression |
| External start without a template | Retryable delivery error | No request or operation transition |
| Standalone RPC denied by policy | authorization | `PERMISSION_DENIED` |
| Authorized standalone RPC with empty or unknown namespace | namespace validation | `INVALID_ARGUMENT` "Namespace is empty." or `NOT_FOUND`, respectively |
| Admitted standalone RPC | edge refusal | `UNIMPLEMENTED` "Standalone Nexus operation is disabled" |

## Remaining differences from `1.32.0`

- Callbacks held for a sent update survive a reload in Tokeira (Architecture).

## Testing Strategy

- Property tests (`proptest`) for Properties 1–4 and 6–7 in the edge, 8 and 11 against
  the kernel and runtime with the in-memory store, 9 in the edge and 10 in the edge and runtime.
- Property tests for Property 5 in the runtime and edge check the dispatched URL,
  the callback header on the wire and the operation identified by the inbound handler.
- Property 12 exercises both namespace substitutions in the publisher. Property 13
  checks event order, time and links in the kernel. Runtime and edge examples cover
  reset, attached callbacks, activity links, namespace checks and failure conversion.
- Property 14 checks the production configuration. A paused clock checks the
  spacing of warnings and the unchanged operation across outbound retries.
- Each property test carries `// Feature: v132-nexus, Property N: <title>`.
- Corpus: the checkpoint tasks name the suites that must come out clean or classified
  three times.
