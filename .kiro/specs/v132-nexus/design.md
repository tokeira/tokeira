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
- Any change to what the calls of endpoint administration accept and refuse
  (`api-conformance-nexus-admin`).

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
| The history service calls the queue's matching host and keeps that call open until the worker answers. Matching holds the task, the timer and the way back (`service/matching/matching_engine.go:2645-2718 @ v1.32.0`) | The node that owns the caller's run calls the queue's home and keeps that call open until the worker answers (Requirement 16) | One worker gets the task, the window has the same length, and its end gives the same error. A home that goes away before the hand-out costs no attempt if another one takes the queue within the window |
| One matching host owns the table of endpoints. It serialises every change under a version of the whole table, and each host keeps all endpoints in memory and follows that version with a long poll (`service/matching/nexus_endpoint_client.go:84-235`, `common/nexus/endpoint_registry.go:224-268 @ v1.32.0`) | Every node writes the table itself, and a unique constraint and each row's own version decide between two writers. A node reads an endpoint when it needs it and uses it for up to 2 seconds (Requirement 17) | The refusals are the same. A new endpoint is known earlier than at `1.32.0`, and a change after 2 seconds at the latest. No node has to be up for another one to know an endpoint |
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
  state under that same fence without a history event. The call that takes a Nexus
  task to its queue's home and the hand-out there are derived from the run. When they
  are lost, the run still asks for the delivery and it is made again.
- **Storage.** One new table holds the endpoints (Stored endpoints, below). Nothing else
  changes in the schema. The rules in
  `.kiro/specs/temporal-v1.32-compatibility/design.md` under Stored history
  across the delta specs apply. `WorkflowUpdateCallbacksAttached` has its
  own appended discriminant. The held callbacks occupy optional state
  extension section 10. The cancellation failure and start attempt time
  use the conditional formats described under Data Models.
- **Release 0.9.1.** It can read every run and every batch
  (`.kiro/specs/temporal-v1.32-compatibility/design.md`, Stored history
  across the delta specs). Where callbacks were attached to an update, it
  reads an options event that changes nothing. In place of a cancellation
  with the handler's failure it reads a failed operation with the same
  failure, because its own cancelled event has no room for one. That holds
  for history and for an event that waits in the buffer. It skips held
  callbacks and Nexus attempt data in a run's state. It never writes a run
  that this release has written, so it drops nothing. It refuses a version
  9 snapshot before it decodes the positional data.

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

Both routes accept an absent or empty start time and close time. They parse a nonempty
start time as IMF-fixdate, RFC 850 or asctime and a close time as RFC 3339, and reject
a malformed one with HTTP 400 (`common/nexus/nexusrpc/completion.go:236-250 @ v1.32.0`
and Go 1.26.8 `net/http/header.go:120-137`).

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

**What the server posts for a failed operation.** A workflow or standalone activity that
fails, times out or is cancelled or terminated posts a `nexus.Failure`, as v1.32.0 does. For
example, a terminated workflow gives
`{"message":"operation terminated","metadata":{"type":"temporal.api.failure.v1.Failure"},"details":{"terminatedFailureInfo":{}}}`,
without the reason, because the address can belong to a third party. The bytes are those of v1.32.0's own encoder: the members and fields in its order, no empty
ones, 64-bit numbers as text, binary data in base64, and `<`, `>` and `&` escaped as Go does.
A chain of causes stands in `cause`, and `details` repeats it, as there. One function writes
this form for both senders, and the details that the frontend gives an HTTP caller come from
the same code (`common/nexus/nexusrpc/completion.go:119-135`,
`common/nexus/failure.go:109-184`,
`service/history/workflow/mutable_state_impl.go:841-957` and
`chasm/lib/activity/activity.go:527-582 @ v1.32.0`).

The state tells a failure from a cancellation, and the callback's own headers go over it and
over the rest. All headers are composed in one place, for the request over HTTP and for the
hand-off to the same process, which reads them back as the listener does. Headers that
Go works out from the request itself, such as `Host` and `Content-Length`, don't go out
(`common/nexus/nexusrpc/completion.go:137-182 @ v1.32.0` and `net/http/request.go:97-103` in
Go 1.26.8).

**A failure while 0.9.1 may still serve.** A node of 0.9.1 reads a form of its own, with the
stored failure in a member `failure`. It refuses a body without this member with HTTP 400, and
then the outcome would be lost for good. It ignores other members, as v1.32.0 and the SDKs do.
Until the upgrade is finished, a failure therefore goes out so that every receiver finds the
form that it reads:

| Address | Body | Why |
|---|---|---|
| `temporal://system` | The form of 0.9.1 | Only nodes of this cluster read it, and every release reads this form |
| Any other | The members of v1.32.0, then `failure` | It can lead to a handler outside or back to this cluster |
| Any, if that body is over 2 MiB | The form of v1.32.0 | 0.9.1 refuses such a body, and the form of v1.32.0 is mostly smaller |
| Any, if that one is over 2 MiB too | The form of 0.9.1, if it fits | The form of v1.32.0 repeats a cause at each level above it. Twelve causes of 30 KB make 2.3 MB of it, and 1.4 MB of the form of 0.9.1 |

After the upgrade every body has the form of v1.32.0. The one exception is the last row, which
stays right at `temporal://system`, because every release reads both forms. Both forms aren't sent
for good, because the member takes up to four bytes for each byte of the failure. A failure of
600 KB, which v1.32.0 delivers, would then never pass the limit of 2 MiB. The address alone can't
decide either, because it doesn't name the release behind it. The server reads both forms in every
release, because the workflow behind an operation can run on another cluster, which may still have
0.9.1. Nothing about this is stored.

**A failure that 0.9.1 can't take.** A larger failure goes out in the form of v1.32.0 alone: from
about 420 KB at an address outside, where both forms together are over the limit, and from about
520 KB at `temporal://system`. A node of 0.9.1 would refuse this body for good. If this cluster gave
out the callback, it therefore waits until the upgrade is finished, in the way that a result with
binary metadata waits ([online upgrades](../online-upgrades/design.md)). Only this callback is late,
by at most the rest of the upgrade, and the operation's own timeouts go on. The callback of a
standalone activity doesn't wait, because an old node sends it too.

In the other direction, a node of 0.9.1 may send a failure whose form is over 2 MiB. It gives up
on HTTP 400 and tries again after HTTP 413. While the upgrade is unfinished, the server therefore
answers 413 to a failed or canceled completion over the limit. Once the sender's shard has moved,
a node of this release sends the failure in a form that fits, if there is one. A node in a fleet
listens for completions early in its start, and looks at the upgrade only at the end of it. So
before it listens it counts every shard as an older node's, unless the store already said that
the upgrade is finished. A node that runs alone has no older node beside it and answers 400.

**A completion that can't be read.** The server refuses it with HTTP 400 and v1.32.0's
message, on both routes and in its order: start time, close time, links, state, content type,
body. The close time has no use beyond this check. A body over 2 MiB counts as unreadable, as
in v1.32.0, whose handler reads through a limited reader. A sender gives up on 400. It would
try HTTP 413 again and again, although the same body can never pass, so the server answers 413
only for a failure or a cancellation during an upgrade, as above
(`common/nexus/nexusrpc/completion.go:230-303` and
`service/frontend/nexus_completion_http_handler.go:219-224,468-472 @ v1.32.0`).

**Redirects.** v1.32.0 sends starts, cancels and completions with Go's plain `http.Client`, and
the server follows the same rules:

| Answer | What the sender does |
|---|---|
| 301, 302, 303 | It goes on with a GET without a body. The other headers go along, the callback's own and its token too, but not those that describe the body. A 2xx to that GET counts as success |
| 307, 308 for a start or a completion | It doesn't follow. Go repeats a body only if it can read it a second time, and v1.32.0 hands it over as a stream. The answer is an unexpected status, so the sender tries the first address again later |
| 307, 308 for a cancel | It goes on with the same POST, which has no body |
| Any of these without `Location` | It is the answer |

A login, a cookie and the headers for a proxy go only to the first host and to hosts below it,
whatever the port, and once dropped they don't come back. The tenth redirect ends the attempt with
`stopped after 10 redirects`. The time limit of the request covers all of them. For example, a
callback to `https://a.example/done` that gets a 308 to `https://b.example/done` sends nothing to
`b.example` (`chasm/lib/callback/fx.go:38`, `chasm/lib/nexusoperation/fx.go:131`,
`common/nexus/nexusrpc/completion.go:56-135` and `common/nexus/nexusrpc/handle.go:24-33 @ v1.32.0`,
with `net/http/client.go:147-171,512-540,597-838,1005-1045` in Go 1.26.8).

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
registry never remembers that an endpoint is missing, so the HTTP path can
find one that was created a moment ago (Requirement 17.3). A lookup that got
no answer isn't "missing": the delivery ends with a retryable error and the
operation stays as it is (Requirement 17.7).

An operation from before the end of an upgrade from release 0.9.1 doesn't fail.
It is held back like one behind an open breaker, and Describe shows it as
blocked with the same message as its reason. `online-upgrades` owns that rule
(its Requirement 23, and "Work between shards" in its design).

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

### Nexus tasks for workers on another node (Requirement 16)

A Nexus task concerns two nodes that need not be the same. The Waiting_Node wants the
answer. The Queue_Home has the workers. For example, node A owns the run that starts
operation `op`, and the workers of queue `billing` poll at node B. A gives the task to B
in one call and keeps that call open. B hands the task to a worker, and the worker's
answer comes back as the answer to the call.

```mermaid
sequenceDiagram
  participant A as A, waits for the answer
  participant B as B, home of queue billing
  participant W as worker
  participant C as C, any node
  A->>A: start the window
  A->>B: DispatchNexusTask (queue, request, time left)
  W->>B: PollNexusTaskQueue
  B-->>W: the task and its token
  W->>C: RespondNexusTaskCompleted
  C->>B: the same request
  B-->>A: the worker's answer
  B-->>C: OK
  C-->>W: OK
  A->>A: record the answer in the run
```

If A is the home itself, the task goes into A's own broker and no other node is asked. A
single node always works this way.

Direct workflow queries share home lookup, the peer credential, connections and reply forwarding with Nexus tasks. Each method has 8,192 handler places of its own. A home can hold 4,096 queries and 4,096 waiting Nexus requests with 256 MiB of each kind at once. Even when queries fill their handlers, 4,096 Nexus handlers remain available for tasks a waiting worker takes. A query reserves space through the reply even when a worker is waiting, because it keeps its arguments for rerouting. A full query allowance leaves the Nexus allowance available. Its sticky and normal attempts each have their own home, as described in [queue home delivery](../queue-home-delivery/design.md).

**Decision on one open call.** This is Temporal's own shape. Its history host calls the
queue's matching host and keeps the call open until the worker answers
(`service/matching/matching_engine.go:2645-2718 @ v1.32.0`). Tokeira announces workflow
and activity tasks differently: it sends the home a short offer, and the home fetches the
task later. For Nexus tasks the open call is better, for three reasons:

- The home already does all of this for a request that arrives over HTTP. It publishes
  the task in its broker (`publish_http`), waits for the worker's answer, and removes the
  task when the caller goes away. The choice of the version, the rate limit, the scaling
  of pollers and the shutdown of workers need no change.
- One lock decides who gets the task, the one of the home's broker. With an offer two
  nodes would have to agree on it.
- The worker's token stays as it is, a namespace, a queue and a UUID. A token of release
  0.9.1 works unchanged.

It has a price, which the limits below keep small. Each waiting task holds a stream and a
second copy of its input. And if the home is lost while a worker is busy, the worker's
answer is lost with it, as in Temporal.

#### The Waiting_Node

One function gives a task to its queue and returns the result. The deliveries of
operations, the HTTP handler and the attempts to start compute all use it. It takes the
queue, the request and the end of the window, and looks up the queue's home in the
routing snapshot.

- **The home is this node.** The task goes into the node's own broker as before. If the
  node loses the queue before a worker has the task, the function takes the task back and
  goes on with the new home.
- **The home is another node.** The function sends the Dispatch_Call.
- **There is no home.** The function looks again a second later.

The home is this node only while it holds the bundle. If the routes name this node and it
doesn't hold the bundle, there is no home, and the function looks again a second later. The
lease goes before the routes follow, so without this rule the task would go to and fro in
the meantime.

For an operation the node keeps the record that it keeps today for a task in its own
broker, so the discovery of due operations passes over it. The call runs in a task of its
own. It never holds one of the 32 places of the outbound driver
(`crates/tokeira-runtime/src/outbound/driver.rs:39-40`), so an open call doesn't hold up
other deliveries. The record owns that task. When the record goes, the call ends: the
node has lost the caller's shard, the HTTP caller has gone away or the claim on the
compute attempt has ended. The end of the call reaches the home, which takes the task out
of its broker. A worker that already has it gets `NOT_FOUND` for its answer. The new owner
of the shard finds the operation in the run and delivers it again at the same attempt,
since no attempt was recorded.

If the operation ends while a call is open, the call stays open. For example, an
asynchronous operation's callback can arrive before the worker's start reply. That reply
still succeeds, and the node drops it because the operation is over. If no worker answers,
the record and its place go at the end of the window. A task that waits in the node's own
broker is withdrawn at once (Requirement 14.18).

The worker's answer goes through the same code as an answer at this node, from the point
where the node knows which operation it belongs to. The authority of that step is the one
that the node had when the window began.

| What ends a call | What the Waiting_Node does |
|---|---|
| The worker's answer | Applies it |
| The window's end | Records `UPSTREAM_TIMEOUT` |
| `timed_out` or `DEADLINE_EXCEEDED` | Waits for its own end and records `UPSTREAM_TIMEOUT` |
| `not_home` or `moved` | Looks up the home again and sends again at once if it is another one, but at most once between two waits of a second. Otherwise it waits a second first |
| `UNAVAILABLE`, a refused or broken connection, or a try to connect that took 5 seconds | Sends again after a second |
| The routes name another home while the call waits for a connection | Sends the task there, by the same rule as after `moved` |
| `RESOURCE_EXHAUSTED` | Sends again after a second |
| `UNIMPLEMENTED` | Sends again when the routes name another node or epoch |
| Any other status that the home sent, or an answer that can't be read | Doesn't send again. Records the retryable `INTERNAL`, "internal error", at the window's end (`common/nexus/failure.go:366-373 @ v1.32.0`) |

A broken connection is recognised by the transport error behind the status, not by its
code. Both messages may have 128 MiB, as between Temporal's nodes
(`common/rpc/grpc.go:42-43,96 @ v1.32.0`).

Between two calls the node looks at the routing snapshot once a second. A call that waits
for a connection follows the snapshot itself. Once the call has left the node, only the
home can end it early, because the Waiting_Node can't tell whether a worker has the task.

**Decision on sending again until the window ends.** Temporal sends once more after a
second and then gives up (`common/util.go:49-50,188-202` and
`client/matching/retryable_client_gen.go:239-252 @ v1.32.0`). There a lost host's queues
belong to another host as soon as the membership has noticed the loss. In Tokeira nobody
owns a queue until the lost node's lease has run out. If every attempt failed after a
second, the backoff would grow during that time, and the operation would start late even
though the queue has a home again. With a call each second, an operation whose window is
open starts within a second of the new home. The error and its text are Temporal's.

This also holds for a call that still waits for a connection. A call that was already open
when the node's address fell silent stays open until the window ends and counts as
`UPSTREAM_TIMEOUT`. At `1.32.0` too, keepalive between nodes is off by default
(`common/dynamicconfig/constants.go:316-327 @ v1.32.0`).

One effect remains: an HTTP caller without a `Request-Timeout` waits up to 60 seconds for
the error, where Temporal answers after about a second.

**Decision on an address that doesn't answer.** A try to connect ends after 5 seconds. The
calls of one node to another share a connection, and the transport tells only the first of
them that a try has failed. The next call then starts another try, so the twentieth would
wait 100 seconds. Therefore all Dispatch_Calls that wait for the connection end with the
first one. The failure also answers for calls that come up to 0.9 seconds later, but no
longer than the try itself took. Each task is sent again after a second, and that begins
the next try. The other calls between nodes keep their own tries. Some of them, such as
the start of an activity, are made only three times in quick succession, and one
remembered failure would use up all three.

#### The Dispatch_Call

| Field of `DispatchNexusTask` | Rule |
|---|---|
| `protocol_version` | 1. Other values are refused. |
| `namespace_id`, `task_queue` | The queue. The home computes its bundle again and refuses a mismatch. |
| `bundle_id`, `epoch` | The home that the sender believes in. |
| `remaining` | What is left of the window, as a duration, since clocks of nodes differ. More than zero, two minutes at most. |
| `request` | The public `temporal.api.nexus.v1.Request`, without the headers that never reach a worker. Before each call the Waiting_Node reduces a parseable `operation-timeout` by the part of the window that has passed. |
| `counted_as` | The Deployment Version under which the sender itself reports the task as demand for workers. Empty if it doesn't. See Demand below. |

| Result | Meaning |
|---|---|
| `completed` | The worker's `temporal.api.nexus.v1.Response` |
| `failed` | The worker's failure, or the handler error of an older SDK |
| `timed_out` | The home's clock reached the end of the window |
| `not_home` | The receiver doesn't own the bundle at this epoch |
| `moved` | The receiver gave the queue up before a worker had the task |

The call has peer credentials with an audience of its own. Its deadline is the end of the
window, and the home stops a second later at the latest, also when the connection hangs.
The Waiting_Node goes by its own clock. A `timed_out` that arrives early doesn't end the
window: the node waits for its own end and then records the same error.

#### The Queue_Home

The home checks the bundle and the epoch, puts the task into its broker as it does for a
request over HTTP, and waits for the first of five things: the worker's answer, the end of
the window, the end of the call from the other side, the loss of the queue, or the
beginning of the node's own stop. Whatever ends the wait also takes the task out of the
broker.

- **Version.** The home selects the current or ramping version from the routing of the
  deployment and selects again when that changes, until a worker has the task. The
  Waiting_Node doesn't choose, since only the home knows which version's workers wait.
- **Rate limit, poller scaling, workers that shut down.** They apply to these tasks as to
  the node's own.
- **Demand.** The worker compute adds up the waiting tasks that all nodes report for a
  version. The node that owns a run reports the run's waiting operations, from the pending
  operations in the run and under the version of the run
  (`crates/tokeira-runtime/src/worker_compute/sampling.rs:241-280`). The workers that a
  task waits for can have another version, and only the home chooses it. So the call names
  the version under which the sender reports the task, and the home leaves the task out of
  its own count only while the task waits for a worker of that version. For example, a run
  of `shop` with build `b1` calls an operation whose workers are `billing` with build
  `b2`. The run's node reports the operation for `shop`, and the home reports it for
  `billing`. For a run without a version, a request over HTTP or an attempt to start
  compute the sender reports nothing, so the home counts the task.
- **Headers.** The remaining timeouts are written when the worker gets the task. The
  function that does this for operations of workflows (`worker_headers` in
  `crates/tokeira-runtime/src/nexus.rs`) does it for every task. Its text for a duration
  covers minutes, because a window can last up to two of them.

**Loss of the queue.** When the node loses the bundle, or its lease on it runs out, it
ends each call whose task no worker has, with `moved`. A call whose task a worker already
has stays open until the window ends. The worker's answer counts if it reaches this node.
If it reaches another node, that one asks the new home, which doesn't know the task, and
the worker gets `NOT_FOUND`. Temporal's old and new hosts do the same.

**The home stops.** From the beginning of its stop a node takes no new call, so a busy
worker's answer can't reach it any more. A call that stayed open would only use up
the sender's window, and a window that ends with a call open counts as
`UPSTREAM_TIMEOUT`, towards the pause of the endpoint too. So the home ends all these calls
with `UNAVAILABLE` when its stop begins, before it gives up its bundles, and refuses new
ones. An answer that has taken the task by then counts, because its worker hears that it
does. The home gives it to the call before anything else, also before it deletes the record
that a scoped worker's task has in the store. It waits for no other answer: the sender
counts its second from the end of the call, so any wait would delay the next hand-out by as
much. A node that has already lost the bundle still says `not_home`, which the sender can
follow at once. The handler of a busy worker runs a second time at the new home. At
`1.32.0` a host that stops drops such a call within 2 seconds, and the worker's answer goes
to the queue's new host, which doesn't know the task
(`service/matching/service.go:87-131`,
`service/matching/matching_engine.go:2689-2718,2803-2827 @ v1.32.0`).

#### Limits

**At the Waiting_Node: 100 starts and 100 cancels** for each caller namespace and
endpoint, counted over all shards of the node. These are Temporal's numbers and its key
(`common/dynamicconfig/constants.go:2363-2372` and
`service/history/queues/grouper.go:41-57 @ v1.32.0`). The limit bounds the streams and the
copies of the input: 100 starts with 2 MiB of input are 200 MiB at each of the two nodes.
It also spares the operations behind it. Without it every operation for a queue without
workers would show a failed attempt after 9 seconds and go into a backoff that grows to an
hour. With it most of them wait for their first attempt and start soon after the first
worker comes.

The row of a due operation doesn't name its endpoint
(`crates/tokeira-storage/src/outbound.rs:73-82`). So the node learns only after it has
read the run whether the operation has a place. If not, the delivery ends without an
attempt, and the driver takes the row up again when a pass reaches it and the endpoint has
a free place. Temporal puts such a task back in the same way, for a second at first and up
to three minutes later (`common/util.go:69-71 @ v1.32.0`).

**Many operations over the limit.** The driver has 8 places for deliveries of one shard
and remembers the delay of 4,096 rows. Rows that wait for a place use neither: the driver
remembers which endpoint such a row is for, and passes over it without reading its run
while that endpoint has no place. So 20,000 waiting rows leave room for other work.

They still make a pass long. The commit that schedules an operation hands its row to the
driver, which delivers it without waiting for a pass (`v132-lifecycle-fidelity`
Requirement 30.6). New rows for a full endpoint need one look each. When such a look has
found no place, the driver takes the next new row at once, so 4,000 of them don't hold up a
new row for another endpoint. If the notice of a row is lost, a pass finds it. A pass reads
8 rows of a kind in 100 ms, so 20,000 rows take about 250 seconds with one shard. It ends
at the last row that was there when it began, so that new rows can't prolong it. A row
behind that one waits for the next pass, up to 500 seconds in all. Any backlog of that size
has this effect; the limit doesn't cause it. A later attempt, and an operation that a new
owner finds, can wait for one pass as well. Avoiding that would need the endpoint in the
row.

**At the Queue_Home: 4,096 calls and 256 MiB.** HTTP callers have no limit at their own
node, and the limit above counts for each endpoint alone, so the home needs one too.
Temporal's matching host has none. Tokeira's node also runs workflows, and a refused task
comes again each second, while a node without memory takes its shards down with it.
4,096 calls are the starts of 40 full endpoints at other nodes, or the starts and cancels
of 20. The 256 MiB count requests that no worker has taken: from then on the home keeps
only the way back. Beyond either limit the home accepts a call only while more workers wait
for its queue than tasks do. The broker compares the two under its lock when it takes the
task in, so 1,000 calls that arrive together don't all count on the same waiting worker.
8,192 calls are the end in any case. For example, 4,096 HTTP requests for queues without
workers fill the places, and an operation for `billing` still starts if a worker waits
there. If all its workers are busy, the call comes again each second.

These numbers are constants in the code. The places are the call's own, so a burst of
Nexus tasks doesn't take the places of other peer calls. A place is taken before the
request is read, and its bytes are counted once the size is known.

#### The worker's answer

A node that gets `RespondNexusTaskCompleted` or `RespondNexusTaskFailed` looks into its
own broker first. That also covers a task that it handed out before it lost the queue.

| The node | Its answer |
|---|---|
| knows the task | handles the request |
| doesn't know it and is the queue's home, or the request was sent on | `NOT_FOUND` |
| doesn't know it, and another node is the home | sends the request on once, marked as sent on, with the worker's own headers and credentials, and returns the answer unchanged |
| doesn't know it, and the queue has no home or the home can't be reached | `UNAVAILABLE` |

This is the path of the replies to workflow tasks, with a mark of its own. The home
authorizes the worker, checks the token's namespace and the response, and looks up the
origin of a scoped worker's task, which it wrote itself when it handed the task out.

The worker gets OK as soon as the home has passed its answer on, before the caller's run
has recorded it. If the call breaks between the two, the attempt is made again. Temporal
does the same. A lost OK leads to a second answer from the worker, which gets
`NOT_FOUND`, as in Temporal, where the first answer also removed the task.

**Security.** A worker chooses the queue that its token names. It can reach only that
queue's home, whose address comes from the routing, and the home checks the worker's own
credentials.

#### Who counts an attempt

Only the Waiting_Node, by its own clock, once at the end of a window. For an operation the
window is 9 seconds: the request timeout of 10 less the second that matching keeps for its
answer. A shorter schedule-to-start or schedule-to-close timeout shortens it as today. An
HTTP request keeps its 60 seconds or the caller's `Request-Timeout` less a second, and an
attempt to start compute its two minutes.

**The outbound driver alone writes the failure of an operation.** The task that holds the
call writes nothing. It keeps in the record how the window would end at this moment, and
the driver reads that when the window is over.

| At this moment | The window would end with |
|---|---|
| The node hasn't sent a call yet, or the queue has had no home since the window began | `UNAVAILABLE` |
| A call is open, also while its connection is still being made | `UPSTREAM_TIMEOUT` |
| The task waits in the node's own broker, or a worker of this node has it | `UPSTREAM_TIMEOUT` |
| Between two calls | What the last call left (Requirements 16.7 and 16.8) |
| The node was the home itself and has lost the queue | `UNAVAILABLE` |

- **Answer or failure, never both.** The broker's lock guards the record, and one clock
  decides. A worker's answer that comes before the window's end takes the record away, and
  the driver then finds nothing to write. From the end on the broker takes no answer. The
  driver gets the record together with what it says, and that doesn't change any more.
- **When the driver comes.** The delivery sets a timer for the end of its window. The
  driver then reads the row directly, as at the end of a backoff, however many other rows
  wait. If this read fails, the driver repeats it each second. If the write fails, the
  driver comes back after 2 seconds and then after twice the time, up to 64 seconds, as
  for every failed delivery. The timer is kept with what the driver remembers of the row.
  It goes only with the shard, and then the new owner sends the attempt again.
- **The record stays until its result is written.** Meanwhile nothing starts the same
  attempt again. A record goes without a result only when the node has lost the shard, or
  when the operation is over and has no row any more.
- **A home of release 0.9.1.** The driver writes nothing. It ends the record and sends the
  same attempt again at once, with a new window.

An HTTP request and an attempt to start compute have no row. Their caller waits at the
node, and its own timer takes the record away and returns the error. Here too the broker's
lock decides between the answer and the end.

| During the window | Temporal `1.32.0` | Tokeira |
|---|---|---|
| No worker polls | One attempt, `UPSTREAM_TIMEOUT` at the end | The same |
| A worker takes the task and stays silent | The same | The same |
| The home moves before the hand-out | The open call ends with INTERNAL "canceled", one attempt | The task goes to the new home within the same attempt |
| The home moves after the hand-out | The call stays open at the old host. An answer that reaches the new host gets `NOT_FOUND`, and the attempt ends with `UPSTREAM_TIMEOUT` | The same |
| The home stops in order before the hand-out | The open call ends at once with INTERNAL "canceled", one attempt | The call ends at once with `UNAVAILABLE`. The task is sent again each second within the same attempt. Without a new home in the window one attempt, `UNAVAILABLE`, at the end |
| The home stops in order after the hand-out | The open call ends within 2 seconds with `UNAVAILABLE`. The client sends the task again to the queue's new host, and the handler runs again | The same as before the hand-out, and the handler runs again |
| The home dies before the hand-out | The client sends once more after a second. Then one attempt, `UNAVAILABLE` | The task is sent again each second. A new home within the window gets it. Otherwise one attempt, `UNAVAILABLE`, at the end |
| The home dies after the hand-out | The same. The first worker's answer is lost and the handler can run again | The same as before the hand-out. The first worker's answer is lost and the handler can run again |
| The home hangs | One attempt, "request timed out", at the end of the caller's own 10 seconds | One attempt, `UPSTREAM_TIMEOUT` at the end |
| The home has no room | No such limit at the home | The task is sent again each second. Without a place in the window one attempt, `RESOURCE_EXHAUSTED`, at the end |
| The home answers with another error | One attempt, `INTERNAL`, at once | One attempt, `INTERNAL`, at the end |
| The home runs release 0.9.1 | | No attempt. The window starts again |
| The caller's shard moves | The new owner sends the same attempt again | The same |

A compute attempt has one kind of failure for all of these rows, a transport failure, and
its own retry interval.

**What pauses the endpoint.** Six failures in a row pause an endpoint for 60 seconds
(`v132-lifecycle-fidelity` Requirement 30). Tokeira chooses which windows count for that:

| The window ends because | Counts as a failure of the endpoint |
|---|---|
| no worker answered (`UPSTREAM_TIMEOUT`) | Yes |
| the home answered with an error of its own (`INTERNAL`) | Yes |
| the queue had no home, or nobody could reach it (`UNAVAILABLE`) | No |
| the home had no room (`RESOURCE_EXHAUSTED`) | No |
| the home runs release 0.9.1 | No |

In the last three cases the call gives its permit back without a result. The streak stays
as it was. If the call was the one trial after a pause, the next call is the trial. The
operation is tried again as the table above says: after its backoff, or at once for a home
of release 0.9.1.

Temporal counts a failed call to its matching service too
(`components/nexusoperations/executors.go:1023-1047 @ v1.32.0`). There the queues of a lost
host have a new host at once. In Tokeira a queue has no home until the lost node's lease
has run out, up to 30 seconds with the default lease. The cause is the way Tokeira places
its queues, and says nothing about the endpoint. If such windows counted, six operations
would pause the endpoint for a minute, and it would stay silent long after its queue has a
home again.

#### A node of release 0.9.1 during an upgrade

| Caller's node | Queue's home | What happens |
|---|---|---|
| new | new | Works |
| new | 0.9.1 | The home answers `UNIMPLEMENTED`. The operation waits without a counted attempt until the queue has another home, and goes there within a second. An HTTP caller gets `UPSTREAM_TIMEOUT` at the end of its window |
| 0.9.1 | new | As in a fleet of 0.9.1: each attempt times out and the backoff grows, up to an hour. When the caller's shard is on a new node, the next due attempt works |
| 0.9.1 | the same 0.9.1 node | Works |

`UNIMPLEMENTED` must not reach the caller's run as the handler's own answer. There it
would be the error of a handler that doesn't know the operation, which ends the operation
for good.

| Worker's answer arrives at | What happens |
|---|---|
| a 0.9.1 node that isn't the queue's home | `NOT_FOUND`. The attempt ends with its window and is repeated, so the handler can run twice |
| a new node | Goes to the queue's home, also when that is a 0.9.1 node, since the request is the public one |

A home that answered `UNIMPLEMENTED` isn't asked again for the same task until the
window ends. A waiting operation thus costs one call each 9 seconds.

#### What a user sees when a node goes away

| Node | Stops in order | Crashes |
|---|---|---|
| The queue's home | Workers' polls end empty and come back. Its open calls end at once, and their tasks go to the new home a second later, or when it has the bundle. No failed attempt if that takes less than the rest of the window. Otherwise the operation shows "service unavailable", which doesn't count towards the pause of the endpoint. The handler of a busy worker runs again at the new home, and the first worker gets `NOT_FOUND` for its answer | New operations of the queue wait until the lease has run out and another node has the bundle. The pending operation shows "service unavailable" after its first window. A busy worker's answer is lost, and the handler runs again |
| The caller's node | The new owner delivers the operation again. A worker that is already busy gets `NOT_FOUND` for its answer, and the handler runs again | The same after the lease has run out. An HTTP caller loses its connection |
| A node that passes an answer on | Finishes the call | The worker sends the answer again through another node. If the first one arrived, it gets `NOT_FOUND` |

Other queues and other operations aren't affected in any of these cases.

### Stored endpoints (Requirement 17)

**The table.** Migration V155 creates `nexus_endpoint` with one row for each endpoint: its
ID as the primary key, name, version, description, the target's columns and both times. The
columns of the other kind of target are null, so a target is readable in SQL. `UNIQUE (name)`
stands in `CREATE TABLE` itself. As an index of its own it would be built in the background,
and until it is ready two rows with one name could get in. A description is stored as an
encoded payload, and no bytes mean that there is none. An empty payload has no bytes of its
own, so it is stored as its field `data` with a length of zero, `12 00`. Any protobuf reader
takes that for an empty payload. The two bytes don't count against the limit for a description.

**The calls.** `NexusEndpointStore` in `tokeira-storage` has seven asynchronous calls: create,
get, update, delete, list, find by name, and the time since when the table holds every
endpoint, which only the rule for an upgrade needs. `DsqlNexusEndpointStore` makes one statement for
each, except that an update or a deletion that changed nothing reads the row to say why. A write
takes a connection of the class `commit` and a read one of the class `read`, as the other calls
of a client do. `InMemoryStore` keeps endpoints in memory, for a node without DSQL.

**A later release's target.** A release that brings another kind of target puts it into a column
of its own and leaves the target columns of today null. This release takes such a row for an
unknown form (`online-upgrades`, component 10). Reading it is an error, and the statements that
update and delete leave it alone. For example, an update would otherwise fill `target_url` beside
the new column, and the later release would find two targets. A row with a part of one target or
with two of them is damaged: no release writes it. Reading it is an internal error, and an
operator can put it right with an update, or delete it.

**Two writers.** When two nodes create one name at once, DSQL refuses the commit that comes
second. That node repeats its statement, meets the first row, and answers `ALREADY_EXISTS`.
Two updates of one version end the same way: the second finds another version. Changes of
different endpoints don't conflict, because there is no version of the whole table.

**What a node remembers.** `NexusEndpointRegistry` in `tokeira-runtime` is the only way to an
endpoint for the administration calls, the check of a command, the dispatch, the HTTP path,
the compute providers and the count of the work that waits for a version's workers. One node
has one registry. It keeps an entry for each name or ID that was asked for in the last 2
seconds.

- An entry is a read of the store, under way or finished. Whoever asks for the same name
  meanwhile waits for it. If the caller that runs it goes away, another one runs it.
- An entry counts from the moment its read began. After 2 seconds it is never used, also
  when the store is silent. Then nobody could say for how long a deleted endpoint would
  still be called. Those who already wait for a read take its answer, however long it takes.
- A caller accepts "there is none" only from a read that began after the caller came. So a
  client that has created an endpoint and tells another one at once is never proven wrong.
- An error answers those who wait for that read, and nobody after them.
- A change through this node drops all its entries, before the call is answered and also
  when it gets no answer. If a change that was given up lands later still, this node uses
  the old state for up to 2 seconds more, like any other node.
- One pass that counts waiting work asks once for each endpoint and keeps the answers to its
  end, which can take longer than 2 seconds. Without that, thousands of operations whose
  endpoint is missing would each read the store. If a lookup gets no answer, the pass ends
  without a count (`crates/tokeira-runtime/src/worker_compute/sampling.rs`).

**Which endpoint an operation calls.** The edge finds the ID when it checks the command, and the
kernel puts it into the scheduled event. The run's state doesn't have it. An attempt that makes
a call reads that event anyway, for the caller's headers, so nothing new is stored. The dispatch
looks the name up first. Nearly always the endpoint that has the name also has the ID, and then
that is all. Otherwise it looks for the ID, and takes what it finds.

- If nothing has the name, the attempt reads the event too, and looks for the ID if the event has
  one. Before it fails for good it looks for the name once more. Between the first two lookups the
  operation's own endpoint can be deleted while another one gets the name. v1.32.0 looks for the
  ID first and then for the name, so it finds that other one.
- An operation whose endpoint is gone while another has its name asks the store once more with
  each attempt, because "there is none" is never remembered.
- The name still decides what an operation shares with others: the pause after failures, the
  places for calls to workers, the wait after an upgrade, and whether describing the workflow
  shows it as blocked. v1.32.0 groups the calls by the name too (`components/nexusoperations/tasks.go:94-96,175-177` and
  `components/nexusoperations/statemachine.go:134,550 @ v1.32.0`). For an operation whose endpoint
  was renamed this has two effects:
  - Others can wait for the old name after an upgrade, where one of them looks each 30 seconds.
    If it is the renamed one's turn, it finds its endpoint and ends the pause. The others look
    again at once, no more of them at a time than the node makes calls, and the first one that
    finds nothing begins the pause anew.
  - If another endpoint has the old name now, and its workers have taken all their places, the
    renamed operation waits for a place there too, even if its own endpoint has a URL.
- A worker gets the endpoint's name of the time of the call in `Request.endpoint`. The dispatch
  puts it into the task, which goes to the queue's home as it is, so the worker sees the same name
  on every node.
- An operation from before the end of an upgrade doesn't wait for a missing name if its ID leads
  to an endpoint. To know that, each waiting operation's event is read once when it begins to
  wait on a node.
- The count of waiting work goes by the name, because it reads only the state. The few operations
  that were scheduled before a rename count for the endpoint that has the name now, or not at
  all. The counts are only advice for the number of workers.

**What it costs.** An endpoint in use costs each node one read each 2 seconds. For example,
three nodes that use ten endpoints all the time make 15 reads a second. The read is one entry
of the index on the name and then one row by its key, with a thousand endpoints as with one.
A workflow that names an endpoint that doesn't exist costs a read for each command.

**Availability.** A start reads no endpoint, so it takes the same time with one endpoint as
with a million. When the store is silent, calls that need an endpoint fail as Requirement 17.7
says, for as long as the store is silent. Nothing else waits for them, and no run could
commit a transition in that time anyway.

**An upgrade.** The new table is additive, so it is there before the first new node serves
(`.kiro/specs/online-upgrades/`). Release 0.9.1 neither reads nor writes it. So new nodes use
it from their start, also before the upgrade is recorded. What release 0.9.1 had only in its
memory an operator creates again, and the operations that need it wait.

## Data Models

The Dispatch_Calls and their places are kept in memory only. No stored layout changes for
Requirement 16. Requirement 17 adds the table `nexus_endpoint`, and a section of its own in a
snapshot of the in-memory store, which release 0.9.1 skips. The section begins with the version
of its layout. This release refuses a snapshot whose section has another version, because
without its endpoints the next snapshot would lose them.

| Type | Change | Wire counterpart |
|---|---|---|
| `CommandAnnotations.nexus_header` | The edge lowercases keys and the kernel moves the map into the scheduled event | `ScheduleNexusOperationCommandAttributes.nexus_header` (6) to `NexusOperationScheduledEventAttributes.nexus_header` (6) |
| `CommandAnnotations.nexus_endpoint_id` | The edge gives the ID that it has found, and the kernel moves it into the scheduled event's `endpoint_id`. An event of release 0.9.1 has the name there. That release only passes the field on to clients, so it works with an ID as well | `NexusOperationScheduledEventAttributes.endpoint_id` |
| `tokeira_kernel::WorkflowCommand` | `InvalidNexusOperation { refusal: NexusCommandRefusal }` | `WorkflowTaskFailedEventAttributes` with cause `BAD_SCHEDULE_NEXUS_OPERATION_ATTRIBUTES` |
| `HistoryEventKind::WorkflowUpdateCallbacksAttached` | The appended variant carries `workflow_update_options: Vec<WorkflowUpdateOptionsUpdate>` under its own discriminant. The serializer writes `WORKFLOW_EXECUTION_OPTIONS_UPDATED` with only field 8 set in the existing envelope. | `WorkflowExecutionOptionsUpdatedEventAttributes.workflow_update_options` (8) |
| `WorkflowUpdateOptionsUpdate` (kernel) | new: `update_id`, `attached_request_id`, `attached_completion_callbacks` | `WorkflowExecutionOptionsUpdatedEventAttributes.WorkflowUpdateOptionsUpdate` |
| `WorkflowState` | `held_update_callbacks: BTreeMap<String, Vec<WorkflowUpdateOptionsUpdate>>` in extension section 10 only. Each callback retains its protobuf bytes and links. | none |
| edge constants | `MAX_CALLBACKS_PER_EXECUTION = 2000`; keys renamed | `callback.maxPerExecution`, `callback.allowedAddresses` |
| edge metric | `+ tokeira_edge_nexus_request_errors_total` | `nexus_request_errors` |

`PendingNexusOperation.last_attempt_complete_time` lives outside the
positional layout. Section 11 holds triples
of operation id, scheduled event id and completion time in operation id
order. When any delivery is stopped, a second vector follows with the stopped operation
ids and scheduled event ids in the same order. For example, a stopped
first start alone has an empty time vector and one stop. A mismatched
schedule, duplicate id or empty stop vector fails decoding.
Every run keeps the TKW4 envelope, and one without a time or a stop has
no section 11. Memory snapshots use
version 9 for an inherited build, a time or stop, a routing
revision, an event in history or the transition audit with something
that version 8 has no place for, a buffered
activity start with a worker stamp, or a successor
recipe. Other snapshots use version 8. Version 9 requires the extension
frame even when empty, so losing the trailer cannot silently resume a
stopped delivery. Release 0.9.1 reads the run and skips section 11, but
cannot read a version 9 snapshot. A reader supporting only the time vector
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

`NexusOperationCanceledWithFailure` carries the handler's wrapped failure
under an appended discriminant. A stored batch and the buffer in a run's
state hold a failed operation with that failure in its place, and a section
says that it was cancelled. The public event is `NexusOperationCanceled` with field 2 populated
(`proto/upstream/temporal/api/history/v1/message.proto:1144-1152`).
The caller reads the recorded wrapper even after the pending operation
is gone. A cancellation without a recorded failure retains its operation
identity so the edge can supply the generic cancellation. Caller headers have a
place in the events of release 0.9.1. A batch that needs no section keeps its bytes
and History Size.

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

### Property 18: One worker gets a Nexus task

*For any* order of moves of the queue, polls and broken polls, where no Dispatch_Call
breaks, at most one poll returns a given task in one window. *For any* order that also
breaks calls, at most one poll returns the task for each call. If a worker of the chosen
version polls the home within the window, the home has room and stays until the end, no
rate limit holds the poll back and its connection doesn't break, exactly one poll does.

**Validates: Requirements 16.1, 16.2, 16.3, 16.5, 16.9, 16.11**

### Property 19: One window counts at most one attempt

*For any* sequence of homes during a window, each of them serving, without room,
unreachable, moving, failing or running release 0.9.1, the window ends with one result. An
answer that arrived in time wins. Without one the last call decides: nothing if the home
didn't know the call, `UPSTREAM_TIMEOUT` if it is still open or the home ended it because
its own clock reached the window's end, `RESOURCE_EXHAUSTED` if the home had no room,
`INTERNAL` if the home answered with another error, and `UNAVAILABLE` otherwise. The
result is the same when discovery runs at the moment the window ends, when an answer comes
at that moment, and when the read of the row or the write of the result fails at first. A
second after the window's end no Dispatch_Call of it is open, and once the result is
written neither node keeps anything of it.

**Validates: Requirements 16.4, 16.6, 16.7, 16.8**

### Property 20: An answer counts once, on whichever node it arrives

*For any* number of copies of a worker's answer sent to any nodes while the home stays,
the caller gets the first that arrives in time. Every other copy gets `NOT_FOUND`. No
request passes more than two nodes, and a worker that may not answer the task gets the
same refusal on every node.

**Validates: Requirements 16.12, 16.13, 16.14**

### Property 21: The limits hold, and a waiting worker is served beyond them

*For any* number of operations and HTTP requests, a node never has more than 100 starts
and 100 cancels open for one caller namespace and endpoint, and a home never has more than
8,192 Nexus calls. An operation over the limit shows no failed attempt. A home at 4,096 calls or
256 MiB accepts a call while more workers wait for its queue than tasks do, and refuses
every other.

**Validates: Requirements 16.17, 16.19**

### Property 22: What a node uses of an endpoint is at most two seconds old

*For any* sequence of changes made through two nodes, waits, lookups and times without an
answer from the store, the state of an endpoint that a lookup gives was stored at some
moment of the last 2 seconds, and is no older than the last change that the same node made.
"There is none" is true at the moment of the lookup. A lookup fails only while the store is
silent. How long a pass that counts waiting work keeps its answers isn't part of this.

**Validates: Requirements 17.3, 17.4, 17.7**

### Property 23: Every receiver of a failure finds the form that it reads

*For any* failure and any address, this release reads the whole failure in every body of up to
2 MiB that any release posts. While the upgrade of a fleet is unfinished, a node of 0.9.1 reads
the whole failure in what this release posts to it, if the first form for that address is within
2 MiB: the form of 0.9.1 at `temporal://system`, and both forms together at any other. A larger
failure that fits in the form of v1.32.0 would go out in a body that 0.9.1 refuses. A workflow's
callback waits instead, if this cluster gave it out. That of a standalone activity and that of
another cluster don't wait. For example, a message of 450 KB is 1.8 MB in the form of 0.9.1 and
2.25 MB in both, so at an address outside only the form of v1.32.0 is left.

What stands beside the member `failure` equals the body of v1.32.0, byte for byte, except that
an empty message is written out as `"message":""`, because 0.9.1 requires the member. After the
upgrade the body is that of v1.32.0 and nothing else, except at `temporal://system` for a
failure that fits only in the form of 0.9.1.

**Validates: Requirements 11.15, 11.17**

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
| A completion whose times, links, state, content type or body can't be read, or whose body is over 2 MiB | `CallbackResponse` 400 before any run is read | HTTP 400 `BAD_REQUEST` with v1.32.0's message. The sender gives up |
| A failed or canceled completion over 2 MiB while the upgrade of a fleet from 0.9.x is unfinished | `CallbackResponse` 413 before any run is read | HTTP 413 with the same message as plain text. The sender tries again |
| Standalone RPC denied by policy | authorization | `PERMISSION_DENIED` |
| Authorized standalone RPC with empty or unknown namespace | namespace validation | `INVALID_ARGUMENT` "Namespace is empty." or `NOT_FOUND`, respectively |
| Admitted standalone RPC | edge refusal | `UNIMPLEMENTED` "Standalone Nexus operation is disabled" |
| No worker answered a Nexus task in its window | `NexusResolution::AttemptFailed`, or the cancel's retryable failure | Pending operation shows `UPSTREAM_TIMEOUT` "upstream timeout" and the next attempt time. An HTTP caller gets the same error |
| The queue had no home that could be reached when the window ended | The same outcome with another failure | `UNAVAILABLE` "service unavailable" |
| The queue's home had no room when the window ended | The same outcome with another failure | `RESOURCE_EXHAUSTED` "resource exhausted" |
| The queue's home answered with an error that this spec doesn't name | The same outcome with another failure | `INTERNAL` "internal error" |
| The queue's home runs release 0.9.1 | The delivery ends without a command | The operation stays scheduled at the same attempt |
| 100 starts or cancels for the endpoint are open | The delivery ends with a retryable error and without a command | The operation stays scheduled at the same attempt |
| Worker's answer for a task that the queue's home doesn't know | `EdgeError::NotFound` | `NOT_FOUND` "Nexus task not found or already expired" |
| Worker's answer when the queue has no home, or its home can't be reached | transport error | `UNAVAILABLE`. The SDK sends it again |
| Dispatch_Call without peer credentials | refused before the message is read | `UNAUTHENTICATED` to the calling node |
| The store is silent at a create, update or delete of an endpoint | `NexusEndpointStoreError::Store` | `UNAVAILABLE` |
| The store is silent at a get or a list of endpoints | `NexusEndpointStoreError::Store` | `INTERNAL` "error looking up Nexus endpoint with ID …" or "error listing Nexus endpoints" |
| The store is silent when a command names an endpoint | `NexusEndpointLookupError` | `UNAVAILABLE` to the worker, whose workflow task stays open |
| The store is silent when a start or a cancel is due | The delivery ends with a retryable error and without a command | The operation stays scheduled at the same attempt |
| The store is silent when an HTTP request names an endpoint | `HandlerError` | `INTERNAL` "internal error" |
| The store is silent when a compute provider is checked | `RegistryError::StoreUnavailable` | No result is recorded. `UNAVAILABLE` to a client that asked for the check |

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
- Property 23 runs over 35 failures that v1.32.0's own sender encoded, one for each kind of
  failure and each special case of its encoder. The file is
  `crates/tokeira-runtime/tests/fixtures/nexus_completion_failures_v1_32_0.tsv`. The reader of
  0.9.1 stands in the test. Examples cover both senders before and after the end of an
  upgrade, the limit to the byte, a failure that fits in one form only, the wait of one that
  0.9.1 can't take, the headers and the refusals on both routes.
- The redirects run against servers on the loopback address, which record what arrives.
- Property 14 checks the production configuration. A paused clock checks the
  spacing of warnings and the unchanged operation across outbound retries.
- Properties 18, 19 and 21 run against the brokers of two or three nodes in one process,
  with a paused clock and a transport that the test can delay and break. Property 20 runs
  against the gRPC services of three nodes.
- One test sends a Dispatch_Call to a real server without the service and checks the
  answer that Requirement 16.8 relies on.
- Examples with two nodes cover a start, a cancel, an HTTP request and an attempt to
  start compute, each with its worker on the other node, and a scoped worker whose
  answer goes through a third node.
- More examples with two nodes:
  - A worker's answer reaches the old home after the queue has left it (Requirement 16.10).
  - The home stops while tasks wait and while workers are busy, and so does the sender. A
    test measures how long the tasks take to the next home, and that no attempt fails
    (Requirement 16.10).
  - An operation ends while a worker at the other node has its task. The worker's answer
    succeeds and changes nothing (Requirement 16.11).
  - The demand reported by both nodes counts a waiting operation once, also when the run
    and the workers have different versions (Requirement 16.15).
  - A worker sees the headers of a window longer than a minute, and the headers after the
    task was sent again (Requirement 16.16).
  - A worker sees the same request from a caller at its own node and at another one.
- While 20,000 operations of one endpoint wait on a shard, a test schedules an operation
  for another endpoint and the start of a child workflow, and measures how long both take
  (Requirement 16.18).
- Property 22 runs two registries over one store with a paused clock. Examples count the
  reads of lookups at the same time and of a busy endpoint, and cover a read whose caller
  goes away, one that hangs, and an endpoint that is made while an earlier read runs
  (Requirements 17.3 to 17.5).
- The store of the endpoints has one contract test for the store in memory and the one in
  DSQL, with creates of one name and updates of one version at the same time. The second is
  ignored by default. On a cluster it also checks that a starting node accepts the table, that
  a lookup by name reads one entry of the index and one row, and that a later release's target
  is neither used, changed nor deleted (Requirements 17.1, 17.2, 17.10).
- An endpoint is made on a node that then stops, and is read from the next one over the same
  store (Requirement 17.1). Each place of Requirement 17.7 has a test with a silent store.
- Operations are scheduled and started, then their endpoint gets another name, loses it to
  another one, or is made again. Their starts and cancels go where Requirements 17.11 and 17.12
  say, over HTTP and to workers, with events of both releases, after a reset, while others wait
  for the old name, and when the name changes hands between two lookups. Workers at the caller's
  node and at another one see the present name (Requirement 17.13).
- The contract test of the two stores also stores an endpoint with the longest description and URL
  together, reads and lists it, and gives it the longest name of a task queue in place of the URL.
  A test of the administration calls raises the limits as far as they go and checks that one more
  byte is refused (Requirement 17.8).
- Fixed bytes hold the layout of the endpoints in a snapshot of the in-memory store.
- Each property test carries `// Feature: v132-nexus, Property N: <title>`.
- Corpus: the checkpoint tasks name the suites that must come out clean or classified
  three times.
