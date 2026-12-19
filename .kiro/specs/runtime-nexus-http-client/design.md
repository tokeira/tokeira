# Design Document — Runtime Nexus HTTP Client

## Overview

The Nexus HTTP client sends one request per dispatch. The publisher records its outcome
through the existing fenced transition. A retryable call failure leaves the operation pending
(`components/nexusoperations/executors.go:529-576 @ v1.32.0`).

## Architecture

```
RuntimeDispatchPublisher::handle_schedule_nexus_operation
  └─ NexusHttpClient::start_operation(url, service, operation, input, timeout, callback, links, headers)
        └─ reqwest POST {url}/{service}/{operation}?callback=...   body = input payload
             ├─ 200 with valid result      -> SyncCompleted { result, links }
             ├─ 201 Created (Running,token)-> AsyncAccepted { operation_token, links }
             └─ operation-unsuccessful     -> SyncFailed { failure }
        (retryable call error)             -> Err  (publisher records AttemptFailed)

RuntimeDispatchPublisher::handle_cancel_nexus_operation
  └─ NexusHttpClient::cancel_operation(url, service, operation, token)
        └─ reqwest POST {url}/{service}/{operation}/cancel   header Nexus-Operation-Token
```

The new type is `HttpNexusClient` (reqwest-backed) in `tokeira-runtime`, implementing the existing
`NexusHttpClient` trait. The publisher's existing outcome mapping is preserved.

## Components and Interfaces

- **`tokeira-runtime::nexus`**
  - `HttpNexusClient { http: reqwest::Client }` implementing `NexusHttpClient`.
  - `NexusStartResult` gains the data the resolution needs: `AsyncAccepted { operation_token: String,
    links: Vec<NexusLink> }`, `SyncCompleted { result: Payloads, links: Vec<NexusLink> }`. (`NexusLink`
    is the existing kernel link value type, reused.)
  - Request assembly per v1.31.0: path `{base}/{percent-encoded service}/{percent-encoded operation}`,
    `?callback=` query, headers `Nexus-Request-Id`, content-type, the callback-token header, `Nexus-Link`
    (caller links), and the request/operation timeout header. Exact header constants and the
    operation-unsuccessful status code are pinned from `common/nexus/nexusrpc/client.go @ v1.31.0`
    during implementation.
  - A synchronous result requires valid links and a decodable payload. A running response
    requires a nonempty token (`common/nexus/nexusrpc/client.go:323-369` and
    `components/nexusoperations/executors.go:1220-1245 @ v1.32.0`).
- **`tokeira-runtime` dispatch** — `handle_schedule_nexus_operation` already maps the three outcomes to
  `NexusResolution`; extend `NexusResolution::{Started,Completed}` (and the kernel events) to carry
  `links` so they reach history.
- **`tokeira-kernel`** — `HistoryEventKind::NexusOperationStarted` / `NexusOperationCompleted` gain a
  `links` field (fold into the existing base events; build-phase migration rule — no ALTER).
- **`apps/tokeirad`** — construct `HttpNexusClient` and pass it where `NoopNexusHttpClient` is wired.

### Payloads and HTTP headers

The edge and the client read one bounded body and the first value of each `Content-*` field
as bytes. Only a lone content type after ignoring length and encoding can select a typed
decoder. For example, an extra `Content-Language` keeps even a malformed Temporal body as
`unknown/nexus-content` (`common/nexus/nexusrpc/api.go:53-70` and
`common/nexus/payload_serializer.go:31-97 @ v1.32.0`).

The MIME reader checks duplicate names before assembling RFC 2231 parameters. A single
extended value takes precedence over numbered parts. The first encoded part at index zero
or a single value needs a UTF-8 or US-ASCII label and a language field, which may be empty.
An invalid single value leaves the ordinary parameter intact. Consecutive parts prefer a
plain piece over an encoded one at the same index. A bad escape discards only that encoded
piece. The first missing index ends the value, so the work is bounded by the header itself.
Quoted and percent-decoded values remain bytes (`src/mime/mediatype.go:175-259,279-378`
in Go 1.26.8). For example, `message-type*=utf-8''a%FF` gives the two bytes `61 ff`.

The media type and extended charset must be ASCII after lowercasing. The only non-ASCII
characters Go maps to ASCII are `İ` and `K`. The reader maps them to `i` and `k` respectively.
For example, `applİcation/json` selects JSON. A separate combining dot remains invalid.
Parameter names pass the ASCII token check first (Go 1.26.8
`src/mime/mediatype.go:142-146,239-269,321-328`, `src/strings/strings.go:727-763`,
`src/unicode/letter.go:279-286` and `src/unicode/tables.go:8635,8870`).

A sender validates the HTTP fields before dispatch, including a local worker start and an
in-process completion. A rejected field names the POST URL with the password masked and
the field name. For example, `type` with a control byte gives
`net/http: invalid header field value for "Content-Type"` after the URL
(`common/nexus/payload_serializer.go:125-130`, `common/nexus/nexusrpc/api.go:65-70` and
`chasm/lib/nexusoperation/fx.go:155-173 @ v1.32.0`, Go 1.26.8 `src/net/http/transport.go:573-585,607-610`,
`src/net/http/client.go:622-638,730-739` and `src/net/url/url.go:40`).
Cancel has no payload (`common/nexus/nexusrpc/handle.go:26-36 @ v1.32.0`).

The client builds the diagnostic from the supplied address on failure. The HTTP library's
parsed URL loses the original host case, default port and empty path. Start and cancel
join escaped path segments. Start sets the callback query parameter when present.
For example, `https://Host:443` with service `a/b` and operation `op` gives
`https://Host:443/a%2Fb/op`. A password is replaced with `***` by HTTP's `stripPassword`
(`common/nexus/nexusrpc/client.go:258-265` and `common/nexus/nexusrpc/handle.go:25-26 @ v1.32.0`,
Go 1.26.8 `src/net/http/client.go:622-638,1047-1053` and
`src/net/url/url.go:816-863,995-1019,1233-1251`).

The embedded client uses its private address only to select in-process dispatch. Errors
name the configured local frontend and `/nexus/callback`, just as a system callback
names the frontend selected for delivery (`components/callbacks/request.go:79-86,100-102`,
`common/nexus/routes.go:35` and `common/rpc/rpc.go:398-423,441-451 @ v1.32.0`).

## Data Models

- `NexusStartResult` (runtime): variants gain `operation_token` (async) and `links` (sync + async). No
  persisted form.
- Kernel `NexusOperationStarted` / `NexusOperationCompleted` events gain `links: Vec<Link>` (the
  existing kernel `Link` type, already used by completion callbacks and the timed-out failure). This is
  the only durable shape change; it round-trips through the edge history serializer (which already
  emits `links` on other events).
- No `tokeira-storage` schema change beyond the embedded-event shape.

## Correctness Properties

### Property 1: Sync completion produces a completed event

A 200 response with a valid result and links yields `NexusResolution::Completed` and a `NexusOperationCompleted` history event
carrying the handler's response links.

**Validates: Requirements 1.2, 3.1, 3.2**

### Property 2: Async start produces a started event with a token

A 201 `OperationStateRunning` response yields `NexusResolution::Started`, a `NexusOperationStarted`
event (with links), and the operation remains pending under its token.

**Validates: Requirements 1.3, 3.1, 3.2**

### Property 3: Terminal failure and retryable attempts

A terminal operation failure leaves the pending set. A rejected HTTP field or a malformed
synchronous payload leaves the operation pending and records a retryable attempt.

**Validates: Requirements 1.4, 3.1, 6.1, 6.2**

### Property 4: Request shape matches v1.31.0

StartOperation targets `{url}/{service}/{operation}` and CancelOperation targets `.../cancel` with the
operation-token header.

**Validates: Requirements 1.1, 1.5, 2.1**

## Error Handling

- Start and cancel record retryable transport failures directly as `CallError`, without a
  terminal history event. The operation or cancellation in Describe carries the last failure
  and next attempt time (`components/nexusoperations/executors.go:561-576,861-895,1081-1089` and
  `service/history/api/describeworkflow/api.go:763,803 @ v1.32.0`).
- A malformed synchronous Temporal payload follows the same retry path. Its message starts with
  `error deserializing using Proto3 encoding: ` and carries the protobuf error. A bad metadata key
  gives `string field contains invalid UTF-8`. Broken wire data gives
  `proto: cannot parse invalid wire-format data` using the ordinary space accepted by the Go
  implementation, which selects an ordinary or non-breaking space per binary
  (`common/persistence/serialization/serializer.go:362-364` and
  `components/nexusoperations/executors.go:1233-1237 @ v1.32.0`, protobuf-go v1.36.11
  `internal/impl/codec_field.go:19`, `internal/impl/decode.go:19`, `internal/errors/errors.go:26-38`).
- A callback rejected before sending backs off with an untyped retryable application failure
  on the sender. A receiver unable to decode a succeeded result returns HTTP 400 with
  `invalid result content`. That bad request is terminal for delivery. Neither failure
  resolves the caller's operation (`components/callbacks/nexus_invocation.go:71-86,105-111`,
  `components/callbacks/statemachine.go:216-234` and
  `service/frontend/nexus_completion_http_handler.go:219-224 @ v1.32.0`).
- **Decision on callback error bodies.** Tokeira limits a callback error body to the same
  2 MiB as an operation response. Buffering arbitrary peer input to decode a failure could
  exhaust memory. Temporal reads the full body (`components/callbacks/request.go:100-106`,
  `common/nexus/nexusrpc/completion.go:81-86` and `common/nexus/nexusrpc/client.go:404-411 @ v1.32.0`).
  The bound comes from `components/nexusoperations/response_size_limiter.go:44-53` and
  `common/rpc/grpc.go:37 @ v1.32.0`.
  At the limit a complete typed handler error supplies its message and retry behavior.
  Above the limit the reader discards the entire body, even a prefix that looks complete.
  The ordinary missing-body rules apply. A mapped status gives `handler error (<TYPE>)`
  without a body message. HTTP 400 gives `handler error (BAD_REQUEST)` and ends delivery
  unless `Nexus-Request-Retryable` is true. An unmapped status gives the unexpected status
  alone, for example `unexpected response status: "502 Bad Gateway"`, and retries regardless
  of the header. A read error still retries (`common/nexus/nexusrpc/client.go:58-74,98-134,425-462`,
  `common/nexus/nexusrpc/failure_converter.go:134-156` and
  `components/callbacks/nexus_invocation.go:105-111 @ v1.32.0`, Nexus SDK Go v0.6.0
  `nexus/errors.go:255-291`).
- The HTTP request honours the dispatch timeout (operation/schedule timeout) so a hung handler does not
  hold the dispatch task.
- A single start attempt per dispatch; retry/backoff is out of scope (Req 5.3).

## Testing Strategy

- Unit tests with a stub HTTP server (or the existing `MockNexusClient` for the mapping layer) covering
  sync-200, async-201, and unsuccessful responses, plus link parsing.
- A runtime integration test (in-process HTTP listener) asserting an External StartOperation 200 yields
  a `NexusOperationCompleted` event with the handler link, and a 201 yields a `NexusOperationStarted`
  event and a pending operation — no live external endpoint in the default suite.
- Verification gate on touched crates: `cargo +nightly fmt`, `cargo lint`, `cargo test`,
  `cargo doc -D warnings`.
- Operator: re-run `^TestNexusWorkflowTestSuite`; expect `SyncCompletion`, `SyncCompletion_LargePayload`,
  `Cancelation`, `CancelBeforeStarted`, and `StartToCloseTimeout`'s pending-op assertion to clear
  (`SystemEndpoint` remains, being internal).

## Out of Scope

- `__temporal_system` internal endpoint (`startOnHistoryService` @ v1.31.0) — separate surface.
- Inbound completion-callback HTTP endpoint (receiving the handler's async callback) — deferred; the
  client still sends the callback URL/token for wire-faithfulness.
- Start-attempt retry/backoff — `nexus-retry-policy`.

## Change Classification

**Standard-to-Architectural**: a new outbound HTTP surface in `tokeira-runtime` and a kernel event
field addition (build-phase, folded into base events). Carries this design note; no new third-party
dependency (reqwest already vendored).
