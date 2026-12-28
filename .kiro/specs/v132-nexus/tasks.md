# Implementation Plan

Each top-level group lands as one reviewable PR, in order. Every group ends green on the
`AGENTS.md` §10.4 bar. Property tests carry
`// Feature: v132-nexus, Property N: <title>`.

- [x] 1. Callback admission and routing by URL
  - DONE. Both callback modes and migration pass the delivery checks.
  - [x] 1.1 Read the address policy under `callback.allowedAddresses`
    - Rename the key in `crates/tokeira-edge/src/grpc/translate.rs` and
      `crates/tokeira-conformance/src/lib.rs`; return the stock empty list in a
      production build; remove the no-rules accept branch; check scheme on the parsed
      URI in the order parse, scheme, host, rules.
    - DONE. The edge admits only the two reserved URLs by default. The conformance
      override supplies ordered rules and malformed lists fail closed.
    - _Requirements: 1.1, 1.2, 1.3, 1.4, 1.5, 1.6, 1.7, 1.8_
  - [x] 1.2 Cap a start's callbacks at `callback.maxPerExecution`
    - `MAX_CALLBACKS_PER_EXECUTION = 2000`, overridable in the conformance build; the
      refusal says "to an execution"; pass the same cap on as
      `completion_callback_limit`; update the tests that pin 32 and "workflow".
    - DONE. Starts and attachments share the execution limit. Tests pin the 2000
      boundary, both refusal texts and the cap passed to the run.
    - _Requirements: 2.1, 2.2, 2.3, 2.4_
  - [x] 1.3 Hand worker handlers `temporal://system`
    - Worker-target arm of `crates/tokeira-runtime/src/publisher/outbound/nexus.rs`
      sets `SYSTEM_CALLBACK_URL`; the token stays in the callback header; the external
      arm is unchanged; confirm the inbound route ignores a `source` header.
    - DONE. Worker starts carry `temporal://system` and the token. The listener
      reads the token and ignores `source`. A delivery test covers an external URL
      carrying that header.
    - _Requirements: 3.1, 3.2, 3.3, 3.4, 3.5_
  - [x] 1.4 Classification ledger
    - Add `callback.allowedAddresses` and `callback.maxPerExecution` as
      conformance-only overrides, `Wired`, `v132-nexus` owner, `v1.32.0` evidence; record
      `component.callbacks.allowedAddresses` as retired and `system.maxCallbacksPerWorkflow`
      as no longer bounding a start; `check-temporal` clean.
    - DONE. The registry and classification ledger agree on both wired keys,
      the retired address key and the separate HSM limit.
    - _Requirements: 1.7, 2.4_
  - [x] 1.5 Property tests: Property 1, Property 2, Property 3, Property 4, Property 5
    - Tags: `… Property 1: address policy decision`, `… Property 2: wildcard pattern
      equivalence`, `… Property 3: callback check order`, `… Property 4: execution
      cap`, `… Property 5: worker handlers receive the system callback URL`
    - DONE. Generated cases cover ordered address matches, wildcard equivalence,
      validation order, start and attachment limits, worker dispatch and token routing.
    - _Requirements: 1.2–1.6, 1.8, 2.1, 2.3, 3.1, 3.5_
  - [x] 1.5a Amend `nexus-async-completion` in the same PR as task 1.3
    - Rewrite `.kiro/specs/nexus-async-completion/design.md:17-27` and the record at
      `tasks.md:281-284` to state the current contract: a worker handler receives
      `temporal://system`, as `1.32.0` sends it; drop the statement that a Worker SDK
      rejects that URL. Replace the matching comment in
      `crates/tokeira-runtime/src/publisher/outbound/nexus.rs:235-249`.
    - DONE. The async completion design and worker dispatch record specify the
      system URL and resolution at delivery time.
    - _Requirements: 3.1_
  - [x] 1.6 Checkpoint — full bar and corpus `TestCallbacksSuiteHSM`,
    `TestCallbacksSuiteCHASM` (each minus the token-migration leaf) and
    `TestCallbacksMigrationSuite` clean three times with ledger entries.
    - _Requirements: 10.4_
    - DONE. The full bar passed. In each of three runs, 11 leaves passed in
      HSM, 11 in CHASM and three in migration. The fork's registry excludes
      one token-migration leaf in each mode and none in migration.

- [x] 2. The reserved endpoint and endpoint-not-found answers
  - DONE. The system endpoint passes signal-with-start and link checks.
  - [x] 2.1 Replay the `v132-nexus` leaves whose cause is not yet known
    - `TestNexusAsyncOperationWithMultipleCallers`, `…AsyncCompletionBeforeStart`,
      `…AsyncFailure`, `…AsyncCompletionAfterReset`, `…ScheduleToCloseTimeout`,
      `…StartsStandaloneActivityBidirectionalLinks`,
      `…AsyncStandaloneActivityCompletionBeforeStart` in both modes, after group 1;
      record each cause in `design.md` § Replay signatures and assign it to a
      requirement, or raise it to the integration seat.
    - _Requirements: 10.3_
    - DONE. Replay signatures cover both modes, external callbacks and early completion links (Requirements 11, 12).
  - [x] 2.2 Kernel sentinel `WorkflowCommand::InvalidNexusOperation`
    - Fails the workflow task with `BAD_SCHEDULE_NEXUS_OPERATION_ATTRIBUTES` and the
      message, and reschedules, as `InvalidSearchAttributes` does.
    - _Requirements: 4.2, 4.3, 4.6, 6.1_
    - DONE. Invalid commands reject the tentative completion through the task failure path.
  - [x] 2.3 Command-time checks in the edge
    - Skip Nexus validation for intermediate pages and positive page numbers.
      Check the started task, pause restriction and worker versioning before
      refusing the page (`service/history/api/respondworkflowtaskcompleted/api.go:202-291,833-840 @ v1.32.0`).
    - System_Endpoint: header, static service and operation table, decode, SWS_Gate
      (`UNIMPLEMENTED`, no commit), request fields, request validation. Other
      endpoints: registry lookup, `endpoint "<name>" not found`. Wire
      `history.enableSignalWithStartFromWorkflow` as a conformance-only override.
    - _Requirements: 4.1–4.8, 6.1_
    - DONE. The edge checks reserved inputs and the live registry in command order
      only for complete replies. Tests cover a missing endpoint and a search
      attribute registry timeout with the same commands on a page and a complete reply.
  - [x] 2.4 Run SWS_Operation on the target owner
    - New System_Endpoint arm in the outbound publisher: gate re-check, request
      rewrite, the runtime's signal-with-start, fenced resolution with the encoded
      response and the handler link; service errors as `startOnHistoryService` builds
      them.
    - _Requirements: 5.1–5.6_
    - DONE. The publisher uses the shared signal-with-start path and fences caller resolution.
  - [x] 2.5 `NOT_FOUND` "endpoint not registered" at execution time
    - Both `None` arms in `outbound/nexus.rs`, start and cancel; confirm a just-created
      endpoint is found by the HTTP path.
    - _Requirements: 6.2, 6.3, 6.4_
    - DONE. Start and cancel return the handler failure. HTTP admission sees a committed create.
  - [x] 2.6 Classification ledger: `history.enableSignalWithStartFromWorkflow` to a
    conformance-only override, `Wired`, `v132-nexus` owner; `check-temporal` clean.
    - _Requirements: 4.8_
    - DONE. The execution gate and both template keys are wired. The configuration page matches.
  - [x] 2.7 Property tests: Property 6, Property 7, Property 8
    - Tags: `… Property 6: system-endpoint command refusal order`, `… Property 7:
      unregistered endpoint at command time`, `… Property 8: SWS_Operation deduplicates
      a signal on the running target`
    - _Requirements: 4.1–4.7, 5.2, 5.3, 6.1_
    - DONE. Generated cases cover refusal order, endpoint membership and fenced USE_EXISTING retries that preserve the run id and link with `started: false`.
  - [x] 2.8 Deliver external operation callbacks
    - Expand both template keys, send the callback token and check the namespace.
      Retry a closed run's callback against the current run under the request and
      scheduled-event checks. Convert failed Nexus JSON completions.
    - Property 12 tests single-pass namespace substitution. Exercise reset,
      duplicate completions and the failure cause with in-memory requests.
    - _Requirements: 11.1–11.4_
    - DONE. External starts carry the configured URL and token. Tests cover the
      production default, namespace checks, reset identity and JSON failures.
  - [x] 2.9 Preserve handler links and early start times
    - Keep synchronous activity links. Supply the backing workflow's start or
      attachment reference and the activity's schedule time and link. Put the
      handler metadata on a missing start in the terminal transition.
    - Property 13 tests the order, timestamps and ownership of the links.
    - _Requirements: 12.1–12.4_
    - DONE. The publisher resolves attachments from committed history. The kernel
      records the handler token, links and time once when completion arrives first.
  - [x] 2.10 Configure external callback addresses
    - Pass `policy.nexus_completion.callback_url_template` from the server to the
      publisher. Validate expressions on load and document both Temporal keys
      against that setting. Test override precedence and TOML round-trips.
    - Property 14 checks repeated fields and literal text.
    - _Requirements: 11.1, 11.5–11.7_
    - DONE. The optional setting accepts the two namespace fields. Configuration
      errors identify the field and the expression. Both overrides take precedence.
  - [x] 2.11 Retry external starts without a callback address
    - Fail before dispatch, warn once and let the outbound driver delay retries.
      Check the request and token with a template and the worker and system routes
      without one.
    - _Requirements: 11.1, 11.2, 11.8–11.10_
    - DONE. A paused clock verifies increasing retry delays, unchanged operation
      state, no requests and no Nexus outbound metrics.
  - [x] 2.12 Preserve command order and system service failure semantics
    - _Requirements: 4.5, 4.9–4.11, 5.4, 5.7–5.8_
    - DONE. Tests cover stale tasks, earlier commands, payload limits, both JSON
      encodings, cron timing, retryable service codes and terminal failures.
  - [x] 2.13 Authorize callbacks before run access and recover attachment links
    - _Requirements: 11.3–11.4, 11.11–11.14, 12.2–12.6_
    - DONE. Tests cover tokens with and without identity, deleted
      originals, denied reads, operation-token limits, concurrent starts, HTTP
      dates, JSON field presence and retry reads for buffered attachments.
  - [x] 2.14 Checkpoint — full bar and corpus `TestSignalWithStartFromWorkflowTestSuite`,
    the signal-with-start leaves of `TestLinksTestSuite`, and
    `TestNexusWorkflowTestSuiteHSM` and `TestNexusWorkflowTestSuiteCHASM` (minus their
    Registry_Skips) clean three times with ledger entries.
    - _Requirements: 10.1, 10.4_
    - DONE. The full bar passed. Each of three runs passed 12 signal-with-start
      leaves and all 12 link leaves, including seven for signal-with-start.
      The corpus skips one SDK case. The workflow suites passed 24 leaves
      in HSM and 25 in CHASM, with two and four corpus skips respectively.
      The registry excludes 16 baseline leaves under 11 HSM names and
      eight leaves under eight CHASM names before they start.

- [x] 3. Standalone refusals, metrics and update-callback attachment
  - DONE. Both API error modes, validation and endpoint administration pass.
  - [x] 3.1 Refuse the eight standalone RPCs with the Stock_Rejection
    - Authorize each method before namespace lookup, validate the namespace,
      then return the disabled refusal (`service/frontend/fx.go:294-305`,
      `common/authorization/interceptor.go:160-184`,
      `common/api/metadata.go:92-106` and
      `common/rpc/interceptor/namespace_validator.go:202-217,315-320 @ v1.32.0`).
    - _Requirements: 7.1, 7.2, 7.3, 7.4_
    - DONE. All eight RPCs and all fourteen HTTP bindings enforce this order.
      The capability and compatibility notes describe the disabled gate.
  - [x] 3.2 `nexus_request_errors`
    - Count failures after namespace lookup and preserve the five request labels.
      Map the error counter in the fork bridge.
    - _Requirements: 6.5, 8.1, 8.3_
    - DONE. Generated call sequences check exact counter pairs and the lookup
      exception. The bridge mapping is specified for the fork.
  - [x] 3.3 Caller-side operation metrics
    - Record four terminal counters and all three timers on committed starts
      and closes. Include the timeout type on timeouts and outcome on close timers.
    - _Requirements: 8.2–8.7_
    - DONE. Generated outcomes cover every start kind, label and duration.
      Lane tests cover failed, duplicate and retried writes.
  - [x] 3.4 Record update-callback attachments
    - Kernel: `HistoryEventKind::WorkflowUpdateCallbacksAttached`, appended as the last
      variant under the umbrella's § Stored history across the delta specs (no envelope
      change), and held callbacks keyed by admitted update id. Storage: a state-extension
      section for the held callbacks; a frozen-bytes test that a batch the current
      release wrote still decodes; round-trip tests. Release note: the runs a rollback
      can no longer read (design § Where the design touches §2, §3 and storage). Attach on an
      accepted update, hold on a sent one, flush after acceptance, dedupe by request
      id; register nothing. Edge: serialize the field.
    - _Requirements: 9.1–9.8_
    - DONE. The lane selects updates at start and clears holds on server abort.
      Tests pin the event and extension bytes, writer validation, stale ids,
      redelivery, caller errors and nested wire options.
  - [x] 3.5 Preserve the handler cause on canceled Nexus completions
    - Store the converted failure with the cancellation under the shared
      rules (`.kiro/specs/temporal-v1.32-compatibility/design.md`, Stored
      history across the delta specs). Verify a nested cause and a legacy
      application failure normalized to cancellation after history reload
      (`components/nexusoperations/completion.go:89-114 @ v1.32.0`).
    - _Requirements: 11.4_
    - DONE. A caller poll matches the reloaded cancellation, including
      its details, nested cause and token. Tests cover legacy conversion,
      unchanged bytes of a batch without such a failure, and a mixed batch.
  - [x] 3.6 Property tests: Property 9, Property 10, Property 11
    - Tags: `… Property 9: standalone refusal`, `… Property 10: request errors
      and operation latency`, `… Property 11: update-callback attachment events`
    - _Requirements: 7.1, 7.3, 8.1, 8.2, 8.4–8.7, 9.1–9.8_
    - DONE. Generated requests check each RPC, request and caller metrics,
      real task starts, retries, rejection, close, buffering and replay.
  - [x] 3.7 Checkpoint — full bar and corpus `TestNexusApiTestSuiteWithLegacyErrorPaths`,
    `TestNexusApiTestSuiteWithTemporalFailures`, `TestNexusAPIValidationTestSuite` and
    `TestNexusEndpointsOperatorSuite` clean three times with ledger entries.
    - _Requirements: 10.4_
    - DONE. The full bar passed. Each of three runs passed 23 leaves in each
      API error mode, all 16 validation leaves and all 28 operator leaves.
      The registry excludes one deprecated versioning case per API mode.

- [x] 4. Registry and Ledger
  - DONE. The ledger accounts for every leaf in the three runs.
  - [x] 4.1 Classify the HSM `CrossTree` and `AfterFrameworkFlip` methods and,
    in both modes, `TestNexusOperationSystemEndpoint` and the token migration
    case. In `TestNexusStandaloneTestSuite` and `TestNexusWorkflowUpdateTestSuite`
    skip only cases requiring standalone operations, validation behind the
    gate or registered update callbacks. Skip
    `TestUpdateWorkflowSdkSuite/TestUpdateSameRequestIDDeduplicatesCallbacks`
    because it counts registered callbacks.
    - _Requirements: 10.2_
    - DONE. The 40 names in the fork's `tests/testcore/tokeira_conformance_skip.go`
      match its audit for these cases. The checkpoint corpus runs confirm
      the [eight expected passes with the gates off](requirements.md#cases-that-run-with-the-gates-off).
      The replay signatures give the cause of each baseline failure.
  - [x] 4.2 Checkpoint — full bar and corpus `TestCallbacksSuiteHSM`, `TestCallbacksSuiteCHASM`,
    `TestNexusWorkflowTestSuiteHSM`, `TestNexusWorkflowTestSuiteCHASM`,
    `TestNexusEndpointsCommonSuite`, `TestNexusEndpointsMatchingSuite`,
    `TestNexusStandaloneTestSuite`, `TestNexusWorkflowUpdateTestSuite` and
    `TestUpdateWorkflowSdkSuite` clean or classified three times with every `v132-nexus`
    ledger row updated.
    - _Requirements: 10.4_
    - DONE. The full bar passed. The [ledger](../../../docs/readiness/conformance.md#nexus-checkpoint)
      records all 19 suites. Each of three runs had 237 passes, 48 skips,
      no failures and no unfinished leaves. The common and matching endpoint
      suites passed one and 13 leaves respectively. Standalone list and
      count passed their unknown-namespace checks. The registry covers 56
      other standalone leaves, with 41 reported skips and 15 excluded before
      they start. Nexus updates passed six and the update SDK passed five.
      The registry excludes nine and one respectively for callback registration.
      Each signal variant passed 11 leaves. The unsuffixed name ran no tests.

- [x] 5. Deliver system operations to the target owner
  - DONE. The target and caller commit independently under their respective fences.
  - [x] 5.1 Extend authenticated delivery and verify both leases and the stored request.
    - _Requirements: 13.1, 13.2, 13.3, 13.12_
    - DONE. Each invocation gets a new proposal. The target lane verifies transport retries under both leases and the pending attempt behind earlier commands.
  - [x] 5.2 Resolve local and remote answers identically, including mixed versions.
    - _Requirements: 13.4, 13.5, 13.6, 13.7, 13.8, 13.9, 13.10, 13.11, 13.12, 13.13, 13.14_
    - DONE. The caller applies the request minimum and deadline on both paths and preserves typed service failures, including DeadlineExceeded. Invalid references fail at a receiver that understands the phase. A transient error can retry inside the call. A verification read error leaves the same attempt pending.
  - [x] 5.3 Check two owners, stale leases, duplicate replies and the old decoder.
    Generate outcomes and repeats for Property 15 and check for stale routing assumptions.
    - _Requirements: 13.1, 13.2, 13.3, 13.4, 13.5, 13.6, 13.7, 13.8, 13.9, 13.10, 13.11, 13.12, 13.13, 13.14_
    - DONE. Two owners exercise concurrent delivery, lease loss, a superseded attempt, clock skew, lost replies, client id reuse and mixed versions over the authenticated channel.
      Generated retries verify one signal per request id on each run.
      Local and remote tests cover failed saves, replacement, reuse, signal deduplication, the request minimum and deadline. Public resubmission leaves history unchanged. Tests cover transient failures, a failed verification read and the separate peer deadlines.

- [x] 6. Bound Nexus operations and record attempt failures
  - DONE. Scheduling sets the operation deadlines and each attempt uses the time left.
  - [x] 6.1 Apply run and operation bounds after validation. Check replay and public history.
    - _Requirements: 14.1, 14.2, 14.3, 14.10_
    - DONE. Property 16 generates all four timeouts and compares history, pending state and dispatch. Examples cover execution-only limits, zero, absence, replay and lowercase caller headers in public history.
  - [x] 6.2 Share the start deadline and enforce the HTTP start and cancel budgets.
    - _Requirements: 14.4, 14.5, 14.6, 14.7, 14.8, 14.9_
    - DONE. Tests cover elapsed time, the exact minimum, caller headers, skipped requests, cancellation failure and timeout metrics.
  - [x] 6.3 Forward caller headers and retry failed transport attempts.
    - _Requirements: 14.5, 14.6, 14.10, 14.11, 14.12_
    - DONE. Tests cover both methods, deadline outcomes and invalid HTTP values.
  - [x] 6.4 Apply the budget to worker targets and pass headers through matching.
    - _Requirements: 14.4, 14.5, 14.6, 14.7, 14.8, 14.9, 14.13_
    - DONE. Tests cover skipped dispatch, remaining time on poll and reply expiry.
  - [x] 6.5 Check timeout comments and the system delivery contract against the scheduling rules.
    - _Requirements: 13.10, 14.1, 14.3, 14.4_
    - DONE. System delivery uses recorded durations and counts calls below the minimum.
  - [x] 6.6 Record failed attempts on worker expiry and classify start and cancel responses.
    - _Requirements: 5.4, 5.7, 14.11, 14.12, 14.13, 14.14, 14.15, 14.16, 14.17_
    - DONE. Tests cover the cost of history reads, request headers, expired offers,
      failure details, retry timing across schedule-to-close and terminal responses.
  - [x] 6.7 Retire worker routes and anchor expiry to the buffered deadline.
    - _Requirements: 14.16, 14.18_
    - DONE. Tests cover queued and polled tasks, both timers, lost cleanup, competing attempts, delayed discovery and Describe.
  - [x] 6.8 Preserve POST diagnostics and synchronous failure causes.
    - _Requirements: 14.11, 14.12, 14.17, 14.19, 14.20_
    - DONE. Tests cover transport causes, masked passwords, typed failures, legacy causes, handler defaults and missing endpoints.

  - [x] 6.9 Keep polled replies answerable until their deadline.
    - _Requirements: 14.16, 14.18_
    - DONE. A callback commits before the worker reply. Tests check unchanged history, late refusal, indexed cleanup and reuse of operation ids.
  - [x] 6.10 Decode typed causes and preserve canceled start failures.
    - _Requirements: 14.20–14.22_
    - DONE. Worker and HTTP tests cover Temporal details, encoded attributes, nested causes and cancellation history.
  - [x] 6.11 Record attempt completion separately from jittered retry time.
    - _Requirements: 14.16, 14.23_
    - DONE. Tests pin jitter bounds, Describe in each pending state, frozen bytes, snapshot restore and refusal by earlier readers.
  - [x] 6.12 Keep the completed start visible during a retry and validate failure conversion.
    - _Requirements: 14.23–14.26_
    - DONE. Tests cover Describe and remote delivery during a retry, JSON and positional state, SDK bytes, callback and worker responses, malformed fields and the depth and size limits of converted failures.

  - [x] 6.13 Distinguish failed Nexus calls from history conversion errors.
    - _Requirements: 11.4, 14.24–14.27_
    - DONE. Tests cover worker errors, task retry timing, callback lookup order, one-pass details extraction, handler depth and the encoded terminal batch.

  - [x] 6.14 Preserve Nexus conversion retries and worker replies under load.
    - _Requirements: 11.4, 14.16, 14.25–14.28_
    - DONE. Tests cover dispatch across namespaces with stopped operations, backoff at capacity, ownership changes, cancel responses, unanswered workers, repeated and mixed-case handler fields and callbacks after completion or close.

  - [x] 6.15 Check typed HTTP and worker errors, bound discovery reads and preserve conversion retries through lease renewal.
    - _Requirements: 14.25–14.27_
    - DONE. Tests cover repeated operation states, deep typed errors, read limits with and without stopped starts, signal delivery and retry on another shard, replies during lease renewal and indexed deadlines at capacity.

  - [x] 6.16 Bound each discovery pass and share follow-on reads across ticks and wakes.
    - _Requirements: 14.27_
    - DONE. Paused-time tests cover wake bursts, skipped work, stopped starts, partial rotations and the 128-descriptor limit across sixteen visits.
  - [x] 6.17 Match endpoint validation, HTTP diagnostics, content fields and protobuf result decoding.
    - _Requirements: 14.19, 14.29–14.35_
    - DONE. Tests cover missing schemes, malformed escapes, escaped hosts,
      HTTP/1 and HTTP/2 statuses on all three calls and content header
      replacement. Result and callback tests cover unknown and mismatched
      fields, metadata, references, malformed wire data and both limits.
  - [x] 6.18 Check endpoint URLs at admission and dispatch, field numbers and HTTP/1 reasons.
    - _Requirements: 14.31, 14.34–14.36_
    - DONE. Tests cover URL admission and check that starts and cancellations
      back off without connecting for `http://`, `https://` and an invalid
      port. They also cover field number limits in messages, maps and
      skipped groups. The status contract accounts for discarded reason bytes.

- [x] 7. Keep a Nexus delivery stopped through recovery
  - DONE. Only the pending record carries the stop. Discovery shares its follow-on allowance between ticks and wakes.
  - [x] 7.1 Store the stop with the pending operation and omit its delivery from derived work.
    - _Requirements: 15.1, 15.3, 15.7_
    - DONE. Frozen hot-state bytes cover both envelopes. Snapshot round trips cover time alone, stop alone, both together and rejection of a mismatched version.
  - [x] 7.2 Fence the stop and generate matching, repeated and superseded outcomes for Property 17.
    - _Requirements: 15.1, 15.2, 15.3, 15.4, 15.5, 15.6, 15.9, 15.10_
    - DONE. Tests cover stop counts for both methods, takeover, renewal, timeout, cancellation after a stopped start, reset and completion callbacks.
  - [x] 7.3 Share the follow-on allowance and check discovery after recovery.
    - _Requirements: 15.3, 15.8_
    - DONE. Paused-time tests cover the balance after a home fills, short reads, coalesced wakes and a first visit behind committed stops.
  - [x] 7.4 Check the delivery and recovery paths for assumptions about stopped starts.
    - _Requirements: 15.3, 15.4, 15.6_
    - DONE. Worker capacity estimates exclude stopped deliveries. Timeout reconstruction still reads the pending record.
  - [x] 7.5 Report committed stops and bound empty follow-on reads.
    - _Requirements: 15.8, 15.9_
    - DONE. Tests check the error and counter on start and cancel, a
      failed write followed by a successful retry, the count through
      recovery and the allowance after short and empty reads. The bounded
      error keeps its text on a second formatting pass. Only overflow
      adds the truncation marker.

- [x] 8. Reach Nexus workers from any node
  - [x] 8.1 Write the failing tests with two nodes
    - One process holds two nodes with a shared store. The caller's run is on the first
      and the queue's home is the second. A start, a cancel, an HTTP request and an
      attempt to start compute each have to reach the worker, and the answer has to
      arrive. A further test sends the answer through a third node.
    - _Requirements: 16.2, 16.3, 16.12_
    - DONE. The tests hold three nodes with real runtimes, and each kind of task is
      answered at each of the three.
  - [x] 8.2 Add the internal call
    - `proto/tokeira/internal/runtime/v1/nexus_dispatch.proto` with `DispatchNexusTask`
      and an audience of its own in `crates/tokeira-auth/src/peer.rs`. The peer gate gives
      it its own places and a deadline from the window. Tests cover missing and wrong
      credentials, every malformed field, and the answer of a real server without the
      service.
    - _Requirements: 16.8, 16.20_
    - DONE. A credential for another internal call is refused too.
  - [x] 8.3 Serve the call at the home
    - Check the bundle and the epoch, put the task into the broker as for a request over
      HTTP, and end on the worker's answer, the window, the end of the call or the loss of
      the queue. The broker tells whether a worker has the task. Write the headers of
      every task at the hand-out. Leave a task out of the demand while the sender counts it
      for the same version.
    - Examples cover an answer that reaches the old home after the queue has left, the
      demand of both nodes for one operation, a window over a minute, and the same request
      from a caller at the home and at another node.
    - _Requirements: 16.3, 16.10, 16.11, 16.15, 16.16_
    - DONE. A worker whose credential names one build gets each kind of task. The record
      of its poll takes the operation's own timeout as its expiry, or the end of the window
      for an operation without one.
  - [x] 8.4 Send a task to its queue's home
    - One function for operations, HTTP requests and compute attempts, a trait in the
      runtime that the edge implements. It sends again each second or when the routes
      name another home, and ends with the record that owns it. A node that loses a queue
      takes back its own waiting tasks and sends them to the new home. The end of the
      operation leaves an open call alone.
    - Both messages may have 128 MiB. A test tells a broken connection from an error that
      the home sent, and from an answer that is too large.
    - Examples cover an operation that ends while a worker at another node has its task,
      the reduced `operation-timeout` after a resend, and routes that name a node which no
      longer holds the bundle.
    - _Requirements: 16.1, 16.2, 16.5, 16.6, 16.9, 16.11, 16.16_
    - DONE. The same task has the same content for a worker at the caller's node and at
      another one.
  - [x] 8.5 Apply the answer and end the window
    - Split the code that handles a worker's answer after the task is found, and use it
      for answers from a Dispatch_Call. The task that holds the call keeps in the record
      how the window would end. The outbound driver alone writes the failure:
      `UPSTREAM_TIMEOUT`, `UNAVAILABLE`, `RESOURCE_EXHAUSTED`, `INTERNAL`, or nothing for a
      home of release 0.9.1.
    - A timer brings the driver to the row when the window ends. The record stays until the
      result is written.
    - Tests cover discovery at the moment the window ends, an answer at that moment, a
      window that ends before the first call and between two calls, and, while 20,000 other
      rows wait, a failed read of the row and a failed write.
    - One test each for a missing home, a full home and a home of release 0.9.1: six such
      windows in a row don't pause the endpoint. Six windows without an answer do.
    - _Requirements: 14.18, 16.4, 16.7, 16.8, 16.22_
    - DONE. A failed read of the row is repeated each second. A record whose operation is
      gone leaves once the driver no longer finds the row.
  - [x] 8.6 Send a worker's answer to the queue's home
    - `RespondNexusTaskCompleted` and `RespondNexusTaskFailed` go on once, with the
      worker's credentials. Tests cover a home that can't be reached, a queue without a
      home, a second answer, a scoped worker of another build and a home of release
      0.9.1.
    - _Requirements: 16.12, 16.13, 16.14_
    - DONE. An answer that found no home can be sent again and still counts at the node
      that gave the task out.
  - [x] 8.7 Limit the open operations and the open calls
    - 100 starts and 100 cancels for each caller namespace and endpoint, checked after the
      run is loaded. The driver remembers the endpoint of a row that waits for a place.
      4,096 calls and 256 MiB at the home, 8,192 calls while more workers wait than tasks
      do.
    - The tests schedule the other operation while 20,000 rows wait, and behind 4,000 new
      rows of the full endpoint.
    - _Requirements: 16.17, 16.18, 16.19_
    - DONE. A place is free again as soon as its window ends, also while the failure still
      waits to be written. A row that waits for a place costs no read of its run and no
      delivery slot.
  - [x] 8.8 Property tests: Property 18, Property 19, Property 20, Property 21
    - _Requirements: 16.1–16.9, 16.11–16.14, 16.17, 16.19_
    - DONE.
  - [x] 8.9 Count calls, waiting operations and windows without a home
    - Add the metrics to the operator's metrics reference.
    - _Requirements: 16.21_
    - DONE. `docs/architecture/040-delivery-broker.md` lists the three metrics and their
      labels.
  - [x] 8.10 Look for assumptions that a Nexus task is local
    - Read every use of the Nexus broker, its correlation and its waiters, and list what
      still expects the task on this node. Fix it here or report it.
    - _Requirements: 16.2, 16.12_
    - DONE. The deadline in a scoped worker's record knew only operations of workflows, and
      now knows every kind of task. The pause of an endpoint is read at the run's owner,
      which also keeps it.
  - [x] 8.11 Checkpoint — full bar and corpus `TestNexusWorkflowTestSuiteHSM`,
    `TestNexusWorkflowTestSuiteCHASM`, `TestNexusApiTestSuiteWithTemporalFailures` and
    `TestNexusAPIValidationTestSuite`, as clean as before
    - The corpus runs against one node, so it shows only that the local path is unchanged.
    - _Requirements: 16.1_
    - DONE. Each suite passed three times. The corpus itself skips two tests of the HSM
      suite and four of the CHASM suite.

- [ ] 9. Keep the endpoints in the store, for every node
  - [x] 9.1 Add the table and the store's calls
    - Migration V155 with the unique constraint, the asynchronous `NexusEndpointStore` in
      `tokeira-storage`, one implementation in DSQL and one in memory with its section of
      the snapshot. One contract test runs on both.
    - _Requirements: 17.1, 17.2, 17.8_
    - DONE. The contract is in `crates/tokeira-storage/src/nexus_endpoint/tests.rs`, with
      creates of one name from several stores at the same time.
  - [x] 9.2 Look endpoints up through the node's view
    - `crates/tokeira-runtime/src/nexus/endpoints.rs`: entries of 2 seconds, one read for
      lookups at the same time, no memory of a missing endpoint or an error. Every user of
      an endpoint goes through it.
    - _Requirements: 17.3, 17.4, 17.5_
    - DONE. Tests cover a read that hangs, one that fails, one whose caller goes away, and
      reads that began before or during a change.
  - [x] 9.3 Property test: Property 22
    - _Requirements: 17.3, 17.4, 17.7_
    - DONE. It is in `crates/tokeira-runtime/src/nexus/endpoints/tests.rs`.
  - [x] 9.4 Tell a silent store from a missing endpoint
    - The administration calls, the check of a command, starts and cancels that are due, the
      HTTP path and the check of a compute provider, each with a test.
    - _Requirements: 17.7_
    - DONE. A node that is short of connections and one that closes keep their own answers,
      as with other calls.
  - [x] 9.5 Give every node the cluster's endpoints
    - The engine hands the stored endpoints to the administration calls and the runtime.
      The unused way to configure endpoints goes, with its two public types. Tests make an
      endpoint on a node, stop it, and use the endpoint on the next one.
    - _Requirements: 17.1, 17.6_
    - DONE. `crates/tokeira-engine/src/start_order_tests.rs` has the restart.
  - [x] 9.6 Say in the upgrade guide how to create the endpoints again
    - Task 5.8 of `online-upgrades` holds back the operations that need them meanwhile.
    - _Requirements: 6.2, 6.3, 17.9_
    - DONE. The guide is `docs/operations/upgrades.md`.
  - [x] 9.8 Call an operation's endpoint by its ID
    - The scheduled event has the ID. The dispatch takes the endpoint with this ID, and the one
      with the name if there is none.
    - _Requirements: 17.11, 17.12_
    - DONE. The tests are in `crates/tokeira-runtime/tests/runtime_nexus/renamed_endpoint.rs`.
  - [x] 9.9 Tell the worker the endpoint's name
    - Starts and cancels of a workflow's operation carry the present name, on every node.
    - _Requirements: 17.13_
    - DONE. `crates/tokeira-edge/src/grpc/nexus_dispatch_tests.rs` has a rename between a start
      and its cancel, with the worker at either node.
  - [x] 9.10 Keep an empty description apart from none
    - Create, update and get give back what the client gave. The table stays as it is.
    - _Requirements: 17.1_
    - DONE. The test is in `crates/tokeira-edge/src/nexus_endpoint.rs`.
  - [ ] 9.7 Checkpoint — full bar, the contract on a DSQL cluster and corpus
    `TestNexusEndpointsOperatorSuite`
    - _Requirements: 17.1, 17.2_

- [x] 10. Post a failed operation's outcome as v1.32.0 does
  - [x] 10.1 Write the failure in the form of v1.32.0
    - Both senders and the frontend's answers to HTTP callers use one encoder.
    - _Requirements: 11.15_
    - DONE. `crates/tokeira-runtime/src/nexus_http/failure_json.rs`.
  - [x] 10.2 Keep the form of 0.9.1 readable until the upgrade is finished
    - Task 5 of `online-upgrades` supplies the end of the upgrade.
    - _Requirements: 11.17_
    - DONE.
  - [x] 10.3 Send the callback's own headers and the close time
    - The hand-off to the same process reads the composed headers back.
    - _Requirements: 11.16_
    - DONE.
  - [x] 10.4 Refuse an unreadable completion in the words of v1.32.0, on both routes
    - _Requirements: 11.18_
    - DONE.
  - [x] 10.5 Property test: Property 23
    - _Requirements: 11.15, 11.17_
    - DONE. `crates/tokeira-runtime/src/nexus_http/failure_json_tests.rs`.
  - [x] 10.6 Checkpoint — full bar and corpus `TestCallbacksSuiteHSM`, `TestCallbacksSuiteCHASM`,
    `TestNexusWorkflowTestSuiteHSM`, `TestNexusWorkflowTestSuiteCHASM`
    - _Requirements: 11.15, 11.16, 11.17, 11.18_
    - DONE. `TestNexusOperationAsyncFailure` runs in both Nexus suites.
  - [x] 10.7 Deliver a failure of up to 2 MiB during and after an upgrade
    - Fall back to the form of 0.9.1 where only that one fits.
    - Hold a failure back that 0.9.1 can't take, and answer 413 to one that is too large.
    - In a fleet, count the upgrade as unfinished from before the node listens for completions
      until its first look at it, unless the store has said that it is finished.
    - _Requirements: 11.17, 11.18, 11.19_
    - DONE.
  - [x] 10.8 Follow redirects as Go's client does
    - _Requirements: 11.20_
    - DONE. `crates/tokeira-runtime/src/nexus_http/redirect.rs`.

## Task Dependency Graph

```mermaid
flowchart LR
  G1[1 callbacks] --> G2[2 reserved endpoint]
  G2 --> G3[3 refusals, metrics, update callbacks]
  G1 --> G4[4 registry]
  G2 --> G5[5 system operation delivery]
  G5 --> G6[6 operation timeouts]
  G6 --> G7[7 stored delivery stops]
  G7 --> G4
  G2 --> G4
  G3 --> G4
  G5 --> G8[8 workers on other nodes]
  G7 --> G8
  G2 --> G9[9 stored endpoints]
  G8 --> G9
  G3 --> G10[10 failures as v1.32.0 posts them]
```

Group 1 comes first because a worker handler's `temporal://system` callback must pass
the new address policy before the reserved endpoint's suites can run clean. Task 3.4
runs after `v132-lifecycle-fidelity`'s update `request_id` precondition has landed.

## Notes

- Registry_Skips may be added to the fork as soon as their group's checkpoint runs, so
  each checkpoint measures only the leaves its group owns.
- Task 2.3 decodes the System_Endpoint input with the proto-first payload rule of the
  concurrent payload change, so it lands after that change.
- The signal-with-start leaves of `TestLinksTestSuite` in checkpoint 2.14 also need
  `v132-lifecycle-fidelity`'s signal backlinks; they come out clean only after both.
- Group 8 changes `crates/tokeira-runtime/src/nexus.rs` and the outbound Nexus publisher.
  It starts after the current work on exact outbound deliveries, which changes the same
  files. Within the group, 8.2 and 8.3 come first, then 8.4 and 8.5, then 8.6 and 8.7.
- `shard-placement-membership` criteria 6.2.4 to 6.2.6 (its task 13) end the polls that
  wait at a queue's old home. Checkpoint 8.11 needs them.
- Task 9.1 adds the one table of this spec. Its migration follows those of the upgrade, V144
  to V154. No other task changes a table, a column or a migration. Task 3.4 appends an event kind,
  which leaves the history-batch envelope unchanged, and adds a state-extension section (`design.md`
  § Where the design touches §2, §3 and storage).
