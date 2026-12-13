# Design Document: v132 Nexus

## Overview

This spec brings Tokeira's completion callbacks and workflow-scheduled Nexus operations to the
answers Temporal server `1.32.0` gives. Most of the work is at the compatibility edge
(callback admission, command-time Nexus checks, the standalone refusals, one metric)
and in the runtime's outbound Nexus publisher (the callback URL a worker handler
receives, the reserved endpoint, the not-found failures). Two changes reach the kernel:
a command sentinel that carries an edge-side Nexus refusal into the workflow-task
failure, and a new event kind, appended last, that records an update-callback
attachment and is served as a `WORKFLOW_EXECUTION_OPTIONS_UPDATED` event. Both are pure data; neither adds I/O to the kernel.

## Dependencies and Non-Goals

### Owning relationships

- The umbrella spec owns the pins, the fork branch and the Ledger. This spec adds three
  Conformance_Override keys (`callback.allowedAddresses`, `callback.maxPerExecution`,
  `history.enableSignalWithStartFromWorkflow`) to the classification ledger and retires
  two (`component.callbacks.allowedAddresses`, `system.maxCallbacksPerWorkflow` as a
  start cap).
- `kernel-nexus-operations`, `runtime-nexus-dispatch`, `runtime-nexus-http-client`
  and `nexus-async-completion` own the operation machinery and the inbound completion
  route; this spec changes their observable edges only.
- `v132-lifecycle-fidelity` owns update admission, the `request_id` precondition, response links and signal
  request ids. This spec consumes them: SWS_Operation reuses `v132-lifecycle-fidelity`'s signal-with-start path, and
  update-callback attachment runs after `v132-lifecycle-fidelity`'s precondition.
- The concurrent payload change owns Nexus content types, payload metadata and headers.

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
| The history service's command handler looks up the endpoint registry while it handles `ScheduleNexusOperation` (`components/nexusoperations/workflow/commands.go:53-109 @ v1.32.0`) | The edge resolves each command's endpoint before it proposes the workflow-task completion, and replaces a refused command with the sentinel `WorkflowCommand::InvalidNexusOperation`; the kernel turns the sentinel into the workflow-task failure | The kernel stays pure (§2), and the failure is authored atomically with the workflow-task reschedule, exactly as `InvalidSearchAttributes` and `InvalidDuration` already do (`crates/tokeira-kernel/src/command.rs:2478-2493`) |
| The system endpoint's operations run in the history service through `StartNexusOperation` (`components/nexusoperations/executors.go:1112`; `service/history/handler.go:2543 @ v1.32.0`) | The runtime's outbound Nexus publisher runs SWS_Operation in-process through the same signal-with-start path the edge's `SignalWithStartWorkflowExecution` uses, then resolves the caller's operation with `Command::NexusOperationResolved` | History is authority (§3): the target's signal-with-start is one transition on the target run, the caller's resolution one transition on the caller run; the operation's request id makes the first idempotent, so a crash between the two retries to the same answer |
| A CHASM callback component chooses internal or outbound delivery by URL (`chasm/lib/callback/component.go:96-110`; `chasm/lib/callback/request.go:105-118 @ v1.32.0`) | The runtime's callback firing already resolves System_Callback_URL to the local completion listener (`crates/tokeira-runtime/src/publisher.rs:117`) | Delivery is chosen by the URL alone in both |
| Callbacks for a sent update wait in memory on the update object until acceptance (`service/history/workflow/update/update.go:411-433 @ v1.32.0`) | They wait in the run's durable `PendingUpdate` state | Same events in the same order; Tokeira's hold also survives a reload, which `1.32.0`'s in-memory hold does not promise. No corpus test observes the difference |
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
    P[outbound Nexus publisher] -->|SystemEndpoint| SWS[in-process signal-with-start]
    P -->|worker target| URL[temporal://system callback URL]
    P -->|not registered| NF[NOT_FOUND failure]
  end
  TX --> K
  K --> P
```

### Where the design touches §2, §3 and storage

- **Kernel purity (§2).** The kernel gains one command variant carrying a message
  string, one field on an event kind and one list on `PendingUpdate`. The
  endpoint registry and the SWS gate are read only by the edge and the runtime.
- **History is authority (§3).** Every new outcome is a kernel transition: the
  workflow-task failure, the caller's `NexusOperationCompleted` or `NexusOperationFailed`,
  the target's signal-with-start, and each update-callback attachment event. Metrics
  are derived.
- **Storage.** No table, column or migration changes, but the stored format does,
  under the umbrella's shared rule (`.kiro/specs/temporal-v1.32-compatibility/design.md`
  § Stored history across the delta specs). This spec adds an event kind, so it follows
  that rule's first point: `HistoryEventKind::WorkflowUpdateCallbacksAttached` is
  appended as the last variant. Postcard writes a variant's index
  (`crates/tokeira-storage/src/codec.rs:1-11`), so every stored batch reads unchanged
  and the history-batch envelope version does not move. The existing
  `WorkflowExecutionOptionsUpdated` variant keeps its layout. The held callbacks are
  not part of `WorkflowState`'s positional layout: they go in a new state-extension
  section (`codec.rs:13-27`), which a release that does not know the tag skips.
- **Rollback.** The previous release cannot read a run whose history holds the new
  event: it fails on that batch with a postcard decode error, loudly and without
  misreading. Only runs that attached completion callbacks to an update the run had
  accepted or sent hold it. Every other run reads as before. On such a rollback the
  previous release also drops the held-callback section when it rewrites a run, so a
  request held for a sent update is forgotten. The release note says both.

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

### Command-time Nexus checks (Requirements 4, 6.1)

In the edge's workflow-task translation, for each `ScheduleNexusOperation` command, in
order, before the command is handed to the kernel:

1. Endpoint is System_Endpoint:
   - non-empty `nexus_header` → sentinel with the header message;
   - look the service and operation up in a static table holding
     `temporal.api.workflowservice.v1.WorkflowService` / `SignalWithStartWorkflowExecution`;
     a miss → sentinel `service "<s>" not found` or `operation "<o>" not found`;
   - decode the input as `SignalWithStartWorkflowExecutionRequest` with the proto-first
     payload rule the concurrent payload change defines; failure → sentinel
     `failed to decode input payload: <error>`;
   - SWS_Gate off → return `UNIMPLEMENTED "SignalWithStart operation is disabled"`
     from the RPC; nothing is proposed;
   - SWS_Gate on → the checks of Requirement 4.6, then the edge's existing
     signal-with-start request validation; failure → sentinel with that message.
2. Any other endpoint: look it up in the namespace's endpoint store; a miss → sentinel
   `endpoint "<name>" not found`.

The sentinel is `WorkflowCommand::InvalidNexusOperation { message: String }`. The kernel
handles it like `InvalidSearchAttributes`: it fails the workflow task with cause
`BAD_SCHEDULE_NEXUS_OPERATION_ATTRIBUTES` and the message, and reschedules. Commands
after the refused one in the same completion are not applied, as with every other
invalid command. The remaining schedule checks stay in the kernel's schedule arm.

### SWS_Operation execution (Requirement 5)

In `outbound/nexus.rs`, before the endpoint registry is consulted, an operation whose
endpoint is System_Endpoint takes a new arm:

1. Re-read SWS_Gate; off → resolve the operation failed with the refusal text.
2. Decode the scheduled input, set `namespace` to the caller's, `request_id` to the
   operation's request id and `links` to the caller's scheduled-event link.
3. Call the runtime's signal-with-start (the path behind the edge's
   `SignalWithStartWorkflowExecution`), which commits on the target run.
4. Success → `NexusOperationResolved` with a completed resolution whose result encodes
   the `SignalWithStartWorkflowExecutionResponse` (`run_id`, `started`, `signal_link`)
   and whose handler link names the target's signal event.
5. A service error → `NexusOperationResolved` with the failure `startOnHistoryService`
   builds from that error; the replay task pins each text the corpus asserts.

The outbound publisher already holds an `Attempt` and an owner lease for the caller run,
so step 4 or 5 is fenced like every other resolution. If the process dies after step 3,
the retry repeats step 3 with the same request id, the target run answers from its
request-id record without a second signal, and step 4 writes the same result.

### Endpoint-not-found at execution time (Requirement 6.2, 6.3)

The two `None` arms in `outbound/nexus.rs` (`:308-321`, `:363-371`) build a
non-retryable `NOT_FOUND` handler failure `"endpoint not registered"` through the same
failure builder the HTTP client uses for a handler error, in place of the
`ApplicationFailure`. The cancel arm checks for System_Endpoint before it consults the
registry. The registry reads its store on every call
(`crates/tokeira-runtime/src/nexus.rs:632-661`), so a just-created endpoint is found
(Requirement 6.4); the edge's HTTP path resolves through the live endpoint store
(`edge-nexus-http-dispatch` Requirement 2.4), and the replay task confirms it.

### Standalone refusals (Requirement 7)

Replace the eight `deferred_unary!` handlers
(`crates/tokeira-edge/src/grpc/workflow_service.rs:4215-4262`) with handlers that run
the namespace check every `WorkflowService` call runs, then return `UNIMPLEMENTED`
`"Standalone Nexus operation is disabled"`. Update the capability field's doc
(`crates/tokeira-edge/src/translate/mod.rs:742`) to cite the gate, keep its value
`false`, and point the Feature_Matrix rows at `v132-nexus`.

### Metrics (Requirement 8)

- Add `NEXUS_REQUEST_ERRORS_TOTAL` beside `NEXUS_REQUESTS_TOTAL`
  (`crates/tokeira-edge/src/metrics.rs:59-66`), recorded where `record_nexus_request`
  is recorded with a non-success outcome, with the same labels.
- Add the four terminal counters and the schedule-to-close latency in the runtime,
  recorded after the resolving transition commits, labelled with the namespace, the
  endpoint name and the caller's workflow type.
- Map each in the fork's metrics bridge (`tests/testcore/tokeira_metrics_bridge.go` on
  Conformance_Branch).

### Update-callback attachment (Requirement 9)

In the kernel's update admission, after `v132-lifecycle-fidelity`'s `request_id` precondition:

- accepted update → append `WorkflowUpdateCallbacksAttached` with
  `workflow_update_options = [{update_id, attached_request_id, attached_completion_callbacks}]`
  unless `request_id_infos` already holds the id; record the id;
- sent, not accepted → push `{request_id, callbacks}` onto the update's
  `held_callbacks` unless an entry with that id is there;
- on acceptance → after the accepted event, one such event per held entry, skipping ids
  the run already holds, then clear the list;
- completed or earlier → nothing.

No callback is registered: nothing is added to the run's callback list, so no dispatch
op is produced.

## Data Models

| Type | Change | Wire counterpart |
|---|---|---|
| `tokeira_kernel::WorkflowCommand` | `+ InvalidNexusOperation { message: String }` | `WorkflowTaskFailedEventAttributes` with cause `BAD_SCHEDULE_NEXUS_OPERATION_ATTRIBUTES` |
| `HistoryEventKind::WorkflowUpdateCallbacksAttached` | new variant, appended last: `{ workflow_update_options: Vec<WorkflowUpdateOptionsUpdate> }`; the envelope version does not change; the serializer writes it as event type `WORKFLOW_EXECUTION_OPTIONS_UPDATED` with only field 8 set | `WorkflowExecutionOptionsUpdatedEventAttributes.workflow_update_options` (8) |
| `WorkflowUpdateOptionsUpdate` (kernel) | new: `update_id`, `attached_request_id`, `attached_completion_callbacks` | `WorkflowExecutionOptionsUpdatedEventAttributes.WorkflowUpdateOptionsUpdate` |
| `PendingUpdate` | `+ held_callbacks: Vec<(String, Vec<CompletionCallback>)>`, `#[serde(skip)]` in the positional layout and stored in a state-extension section | none |
| edge constants | `MAX_CALLBACKS_PER_EXECUTION = 2000`; keys renamed | `callback.maxPerExecution`, `callback.allowedAddresses` |
| edge metric | `+ tokeira_edge_nexus_request_errors_total` | `nexus_request_errors` |

Two new named types in total (the sentinel variant is a variant, not a type):
`WorkflowUpdateOptionsUpdate` mirrors a proto message, and the held-callback tuple
needs no name.

## Replay signatures

Baseline: `../temporal-v1.32-compatibility/reference/outcomes-v1.32.0.json`. Causes
marked *replay* are recorded by the replay task before their fix lands.

| Suite / leaf | Baseline | Cause | Requirement |
|---|---|---|---|
| `TestCallbacksSuite{HSM,CHASM}/TestWorkflowCallbacks_InvalidArgument/{url_not_configured,https_required}` | fail | rules under the old key | 1.1 |
| `…/TestWorkflowCallbacks_InvalidArgument/too_many_callbacks` | fail | "workflow" text | 2.1 |
| `…/TestScheduledCallbackTokenMigration_LegacyWriteEnvelopeRead` | fail | internal token | 10.2 |
| `TestLinksTestSuite` signal-with-start leaves | fail | `nexus endpoint not found: __temporal_system` | 4, 5 |
| `TestSignalWithStartFromWorkflowTestSuite` | 1 fail, 11 unfinished | same, then the suite stops | 4, 5 |
| `TestNexusWorkflowTestSuite{HSM,CHASM}/TestNexusOperationSystemEndpoint` | fail | `TestService` fixture | 10.2 |
| `…/*CrossTree*`, `…/*AfterFrameworkFlip*` | fail / unfinished | HSM↔CHASM moves | 10.2 |
| `TestNexusApiTestSuite*/…_Outcomes/*` error outcomes | fail | no `nexus_request_errors` | 8.1 |
| `TestNexusAPIValidationTestSuite/…_NamespaceNotFound` | fail | *replay* (exact label map) | 6.5 |
| `TestNexusWorkflowTestSuite*/TestNexusOperationCallerMetrics` | fail | no caller metrics | 8.2 |
| `…/TestNexusAsyncOperationWithMultipleCallers/*` | fail | *replay* (worker callback URL and the attach cap are candidates) | 2.3, 3.1 |
| `…/TestNexusOperationAsyncCompletionBeforeStart`, `…AsyncFailure`, `…AsyncCompletionAfterReset`, `…ScheduleToCloseTimeout`, `…StartsStandaloneActivityBidirectionalLinks`, `…AsyncStandaloneActivityCompletionBeforeStart` | fail | *replay* | 10.3 |
| `TestNexusEndpoints{Common,Matching}Suite` | fail | internal tables | 10.2 |
| `TestNexusStandaloneTestSuite` | 69 fail | gate enabled | 10.2 |
| `TestNexusWorkflowUpdateTestSuite`, `TestUpdateSameRequestIDDeduplicatesCallbacks` | fail | gate enabled | 10.2 |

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
set, and the run's history after the failure is the history before the completion plus
the workflow-task failure and reschedule.

**Validates: Requirements 6.1**

### Property 8: SWS_Operation is idempotent across retries

*For any* SWS_Operation and any crash point between the target's commit and the
caller's resolution, re-running the operation produces exactly one signal on the target
run and a caller result equal to the one an uninterrupted run produces.

**Validates: Requirements 5.2, 5.3**

### Property 9: Standalone refusal

*For any* of the eight standalone RPCs and any request on an existing namespace, the
answer is `UNIMPLEMENTED` `"Standalone Nexus operation is disabled"` and no state
changes.

**Validates: Requirements 7.1, 7.3**

### Property 10: Error counter pairs with request counter

*For any* sequence of Nexus HTTP starts and cancels, the `nexus_request_errors` samples
equal, label for label, the `nexus_requests` samples of the requests that ended with an
error: every start outcome other than `sync_success` and `async_success`, and every
cancel outcome other than `success`.

**Validates: Requirements 8.1**

### Property 11: Update-callback attachment events

*For any* interleaving of update requests carrying callbacks and request ids with the
update's send, accept and complete steps, the run writes exactly one
`WorkflowUpdateCallbacksAttached` event (served as `WORKFLOW_EXECUTION_OPTIONS_UPDATED`)
per distinct request id that arrives while the update
is sent or accepted and that the run does not already hold, each after the update's
accepted event; a request arriving before the update is sent, or after it completes,
writes nothing; and no callback is registered.

**Validates: Requirements 9.1–9.5**

## Error Handling

| Condition | Internal | External |
|---|---|---|
| Callback URL refused | `ProtoConversionError::InvalidArgument` | `INVALID_ARGUMENT`, Requirement 1 text |
| Start carries too many callbacks | `ProtoConversionError::InvalidArgument` | `INVALID_ARGUMENT` "…to an execution" |
| Attach exceeds the cap | `Reject::CompletionCallbackLimitExceeded` | `FAILED_PRECONDITION` "…to a workflow (m callbacks already attached)" |
| Bad command on System_Endpoint, or unregistered endpoint | `WorkflowCommand::InvalidNexusOperation` | workflow task failed, `BAD_SCHEDULE_NEXUS_OPERATION_ATTRIBUTES` |
| SWS_Gate off at command time | edge refusal | `UNIMPLEMENTED` "SignalWithStart operation is disabled" |
| Endpoint deleted before start or cancel | `NexusResolution::Failed` | `NOT_FOUND` handler failure "endpoint not registered", non-retryable |
| Standalone RPC | edge refusal | `UNIMPLEMENTED` "Standalone Nexus operation is disabled" |

## Remaining differences from `1.32.0`

- Callbacks held for a sent update survive a reload in Tokeira (Architecture).

## Testing Strategy

- Property tests (`proptest`) for Properties 1–4 and 6–7 in the edge, 8 and 11 against
  the kernel and runtime with the in-memory store, 9 and 10 in the edge.
- Property tests for Property 5 in the runtime and edge check the dispatched URL,
  the callback header on the wire and the operation identified by the inbound handler.
- Each property test carries `// Feature: v132-nexus, Property N: <title>`.
- Corpus: the checkpoint tasks name the suites that must come out clean or classified
  three times.
