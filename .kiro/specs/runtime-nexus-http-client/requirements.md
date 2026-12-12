# Requirements Document

## Introduction

tokeirad wires `NoopNexusHttpClient`, whose `start_operation` always errors, so every
External-target Nexus operation fails immediately in the live server — no operation ever starts or
completes over HTTP. This feature provides a real outbound Nexus HTTP client (the `NexusHttpClient`
trait has only a `Noop` and a test `Mock` implementation today) so External Nexus operations dispatch
to their endpoint URL and their sync/async/failure outcomes flow back through the existing
`NexusResolution` path. Ground-truthed to the Nexus HTTP wire format used by Temporal v1.31.0
(`common/nexus/nexusrpc/client.go` and `handle.go` @ v1.31.0). No Rust Nexus-protocol crate exists;
the workspace already depends on `reqwest`.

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
2. WHEN the handler responds 200 THEN the client SHALL return a sync-completed result carrying the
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
   `NexusResolution::Started`, sync-failure and transport/parse error → `NexusResolution::Failed`,
   preserving the current mapping.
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
   - A `length` key SHALL be left out, as Go's request writer leaves a caller's `Content-Length`
     header out of the request (`reqWriteExcludeHeader`, `src/net/http/request.go:99-105` in Go 1.26.8,
     the toolchain v1.32.0 builds with).
   - A key or value a header can't hold, such as a value with a line feed, SHALL send the payload as
     `application/x-temporal-payload`, which keeps it whole. This is a deliberate difference:
     v1.32.0's transport refuses such a header and the request fails (`roundTrip`,
     `src/net/http/transport.go:579` in Go 1.26.8). Go and Tokeira's HTTP library refuse the same bytes in
     a header value: delete, and every control byte but tab.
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
   - `application/x-temporal-payload` SHALL be decoded as the payload it marshals. A body that
     doesn't decode is held as `unknown/nexus-content`, where v1.32.0 fails the call with a
     deserialization error (`:59-62`).
3. THE SYSTEM SHALL read a content type as Go's `mime.ParseMediaType` reads it (`src/mime/mediatype.go:98-343`
   in Go 1.26.8): a quoted value whole, `;` inside it included, so `message-type="a;b"` is `a;b`;
   and an unclosed quote, a missing value, text after the media type or the same parameter twice
   with different values as unreadable. The edge's reader for the requests it receives SHALL use
   the same reader. Two inputs read differently, as recorded differences: a parameter in RFC 2231's
   extended form, whose name holds `*`, is left out where Go decodes it, though the same such name
   twice with different values is unreadable, as in Go; and a content type that
   isn't UTF-8 is unreadable where Go reads bytes inside a quoted value as they are.
