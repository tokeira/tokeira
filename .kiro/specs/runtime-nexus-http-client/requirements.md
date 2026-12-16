# Requirements Document

## Introduction

The runtime sends external Nexus operations to their HTTP endpoints. The client makes one
attempt and passes the result to the publisher. For example, an HTTP 200 with a valid payload
completes the operation. A response that cannot be decoded can leave it pending for retry
(`components/nexusoperations/executors.go:529-576,1220-1245 @ v1.32.0`).

## Glossary

- **External endpoint** — a Nexus endpoint whose target is an HTTP URL (`EndpointTarget.External`).
- **Operation token** — handler-issued identifier for an async (running) operation.
- **Sync completion** — handler returns the result inline (HTTP 200).
- **Async start** — handler accepts and will complete later (HTTP 201, `OperationStateRunning`).
- **Links** — `Nexus-Link` header entries the handler returns, recorded on the operation's history
  events.
- **System endpoint** — the internal `__temporal_system` endpoint; handled in-process, not over HTTP.

## Requirements

### Requirement 1: Outbound StartOperation over HTTP

**User Story:** As a workflow scheduling a Nexus operation on an External endpoint, I want the server to
actually call the handler so the operation can start or complete.

#### Acceptance Criteria

1. WHEN an External Nexus operation is dispatched THEN the client SHALL `POST` to
   `{endpoint_url}/{service}/{operation}` with the input payload as the body.
2. WHEN the handler responds 200 with a valid result and links THEN the client SHALL return a sync-completed result carrying the
   response body and any response links.
3. WHEN the handler responds 201 with `OperationStateRunning` and an operation token THEN the client
   SHALL return async-accepted carrying the operation token and any response links.
4. WHEN the handler responds with an operation-unsuccessful status THEN the client SHALL return a
   sync-failure carrying the failure.
5. WHEN the request carries a request id, operation-timeout, caller links, and a callback URL + token
   THEN the client SHALL send them as the corresponding Nexus headers/query, per the v1.31.0 wire
   format.

### Requirement 2: Outbound CancelOperation over HTTP

**User Story:** As a workflow cancelling a started Nexus operation, I want the server to call the
handler's cancel endpoint.

#### Acceptance Criteria

1. WHEN a started External Nexus operation is cancelled THEN the client SHALL `POST` to
   `{endpoint_url}/{service}/{operation}/cancel` with the operation token header.
2. WHEN the cancel responds success THEN the client SHALL report success; WHEN it responds failure THEN
   the client SHALL report failure (mapping unchanged from the current trait contract).

### Requirement 3: Outcomes flow through the existing resolution path

**User Story:** As the runtime, I want HTTP outcomes mapped onto the existing `NexusResolution` so the
kernel records the right events.

#### Acceptance Criteria

1. THE SYSTEM SHALL map sync-completed → `NexusResolution::Completed`, async-accepted →
   `NexusResolution::Started` and a terminal operation failure → `NexusResolution::Failed`.
   A retryable transport or deserialization error SHALL record `NexusResolution::AttemptFailed`
   (`components/nexusoperations/executors.go:529-576 @ v1.32.0`).
2. THE SYSTEM SHALL carry handler-returned links onto the `NexusOperationStarted` and
   `NexusOperationCompleted` history events.

### Requirement 4: Wire the real client into tokeirad

**User Story:** As an operator, I want the live server to use the real client.

#### Acceptance Criteria

1. THE SYSTEM SHALL replace `NoopNexusHttpClient` in tokeirad with the real client.
2. THE default unit/integration test suite SHALL NOT require a live external HTTP endpoint.

### Requirement 5: Scoped boundaries

**User Story:** As a maintainer, I want this feature bounded so deferred surfaces are explicit.

#### Acceptance Criteria

1. THE SYSTEM SHALL NOT route the `__temporal_system` endpoint through the HTTP client (it is internal,
   handled separately and tracked elsewhere).
2. THE SYSTEM SHALL send a callback URL + token on StartOperation for wire-faithfulness, but hosting the
   inbound completion-callback endpoint remains out of scope (tracked as the deferred Nexus
   completion-callback surface).
3. THE SYSTEM SHALL perform a single start attempt per dispatch; retry/backoff of failed attempts is
   tracked separately (`nexus-retry-policy`).

### Requirement 6: Payloads as Nexus content

**User Story:** As a workflow calling a Nexus handler, I want every payload I send and every result
I receive to cross HTTP as Temporal v1.32.0 carries it, so that a handler or a caller of either
server reads the same payload.

#### Acceptance Criteria

1. WHEN the client sends an operation's input or a completion's result, THE SYSTEM SHALL write the
   payload as v1.32.0's `payloadSerializer.Serialize` does (`common/nexus/payload_serializer.go:99-172
   @ v1.32.0`). A payload whose encoding is `unknown/nexus-content` SHALL be sent with its data as
   the body and each other metadata value, its bytes as they are, as the `Content-*` header named
   by its key (`:125-130`; `addContentHeaderToHTTPHeader`, `common/nexus/nexusrpc/api.go:65-70
   @ v1.32.0`). For example, the metadata `type` = `text/plain; charset=utf-8` and `language` =
   `fr` is sent as `Content-Type: text/plain; charset=utf-8` and `Content-Language: fr`.
   - IF a header name or value is invalid, THEN the transport SHALL fail the attempt before
     sending the request. It SHALL validate `Content-Length` too, then omit the supplied length
     (`src/net/http/transport.go:573-585,607-610` and `src/net/http/request.go:99-105` in Go 1.26.8).
     For example, a line feed in `language` gives
     `Post "https://example.org/svc/op": net/http: invalid header field value for "Content-Language"`.
     An invalid name such as `bad name` gives `net/http: invalid header field name "Content-bad name"`
     after the same POST prefix. The value stays private.
   - WHEN validation fails, THE SYSTEM SHALL back off without a terminal history event.
     Describe SHALL show a retryable application failure named `CallError` on the pending start
     or cancellation. Cancel carries headers and no input payload. A completion delivery failure
     SHALL appear on the sending workflow's callback with an empty application type. The caller's
     pending operation receives no completion (`components/nexusoperations/executors.go:561-576,773,861-895,1081-1089`,
     `components/callbacks/statemachine.go:216-234` and
     `service/history/api/describeworkflow/api.go:648,763,803 @ v1.32.0`).
2. WHEN the client reads a synchronous result or a succeeded completion's result, THE SYSTEM SHALL
   read the payload from the body and every `Content-*` header as v1.32.0's
   `payloadSerializer.Deserialize` does (`common/nexus/payload_serializer.go:19-97 @ v1.32.0`;
   `prefixStrippedHTTPHeaderToNexusHeader`, `common/nexus/nexusrpc/api.go:53-63 @ v1.32.0`).
   `Content-Encoding` and `Content-Length` are ignored. Each header value SHALL keep its bytes,
   whether or not it is UTF-8.
   - Any header besides the content type, a content type `mime.ParseMediaType` can't read, a known
     media type with parameters it doesn't take, or an unknown media type SHALL hold the body as
     `unknown/nexus-content`, with every remaining header in its metadata under its name without
     the `Content-` prefix. For example, `Content-Type: application/json; charset=utf-8` is read as
     `unknown/nexus-content` with `type` = `application/json; charset=utf-8`, and
     `Content-Type: application/json` with `Content-Language: fr` as `unknown/nexus-content` with
     `type` and `language`.
   - No content type SHALL read an empty body with no other header as `binary/null`, and any other
     body as `unknown/nexus-content`.
   - A succeeded completion Tokeira hands to its own callback handler in process SHALL be read as
     one that crossed HTTP, as every completion does in v1.32.0: each header name lower-cased and
     the spaces and tabs around each value removed, as Go's header writer and reader do
     (`src/net/http/header.go:207` and `src/net/textproto/reader.go:162, 574` in Go 1.26.8). For
     example, the metadata `Topic` = ` news ` of an `unknown/nexus-content` result is read back
     as `topic` = `news`.
   - WHEN the media type is `application/x-temporal-payload`, THE SYSTEM SHALL decode the
     whole protobuf payload. IF decoding fails, THEN a synchronous start SHALL back off with a
     retryable `CallError`. For example, a single byte `ff` gives
     `error deserializing using Proto3 encoding: proto: cannot parse invalid wire-format data`.
     A succeeded callback with the same body SHALL return HTTP `400`, `BAD_REQUEST`,
     `invalid result content` without resolving the operation
     (`common/nexus/payload_serializer.go:59-62`, `common/persistence/serialization/serializer.go:362-364`,
     `components/nexusoperations/executors.go:561-576,1233-1237` and
     `service/frontend/nexus_completion_http_handler.go:219-224 @ v1.32.0`).
3. WHEN reading a content type, THE SYSTEM SHALL use the same MIME rules for incoming requests,
   synchronous results and completions (`src/mime/mediatype.go:98-378` in Go 1.26.8).
   A quoted value SHALL keep all its bytes, including semicolons and bytes outside UTF-8.
   An unclosed quote, missing value, extra text or conflicting duplicate SHALL make the field
   unreadable. THE SYSTEM SHALL decode RFC 2231 parameters and join consecutive parts starting
   at zero. For example, `application/x-protobuf; message-type*0*=utf-8'en'pkg%2E; message-type*1=Msg`
   and `application/x-protobuf; message-type*=us-ascii''pkg.Msg` both identify `pkg.Msg`.
   - WHEN comparing the media type and a quoted extended parameter's charset, THE SYSTEM SHALL
     apply Go's single-character lowercase mapping. For example, `applİcation/json` selects
     `json/plain` and `message-type*="us-ascİİ''pkg.Msg"` identifies `pkg.Msg`. Parameter
     names and unquoted values SHALL pass the ASCII token check before any case conversion
     (Go 1.26.8 `src/mime/mediatype.go:142-146,239-269,279-285,321-328`,
     `src/strings/strings.go:727-763` and `src/unicode/tables.go:8635,8870`).
4. WHEN recording a POST error, THE SYSTEM SHALL preserve the target host's spelling, explicit
   port and empty path and replace the password with `***`. For example, a callback to
   `https://user:pass@Host:443` gives the prefix `Post "https://user:***@Host:443": `.
   Start and cancel SHALL include the joined service and operation path and any query
   (`common/nexus/nexusrpc/client.go:258-265`, `common/nexus/nexusrpc/handle.go:25-26` and
   `common/nexus/nexusrpc/completion.go:56-66 @ v1.32.0`, Go 1.26.8
   `src/net/http/client.go:622-638,1047-1053` and `src/net/url/url.go:40,816-863`).
   - WHEN the callback is local, THE SYSTEM SHALL name the local frontend's callback URL,
     including for in-process delivery. For example, the default embedded address gives
     `http://127.0.0.1:7253/nexus/callback` (`components/callbacks/request.go:79-86,100-102`,
     `common/rpc/rpc.go:398-423,441-451` and `common/nexus/routes.go:35 @ v1.32.0`).
5. WHEN a callback error body exceeds 2 MiB, THE SYSTEM SHALL discard the body and classify
   delivery from the HTTP status. For a mapped status, `Nexus-Request-Retryable` set to
   `true` or `false` SHALL override the default regardless of case. An unmapped status SHALL
   always retry. For example, HTTP 400 with a 3 MiB body ends delivery with
   `handler error (BAD_REQUEST)` unless the header requests a retry
   (`common/nexus/nexusrpc/completion.go:81-86`, `common/nexus/nexusrpc/client.go:98-134,425-462`
   and `components/callbacks/nexus_invocation.go:105-111 @ v1.32.0`, Nexus SDK Go v0.6.0
   `nexus/errors.go:255-291`).
   - WHEN the body fits and contains a typed handler error, THE SYSTEM SHALL use its type,
     message and retry behavior. For example, an `INTERNAL` error with HTTP 400 retries
     by default even if the header says `false` (`common/nexus/nexusrpc/client.go:121-133`
     and `common/nexus/nexusrpc/failure_converter.go:27-40,134-156 @ v1.32.0`).
