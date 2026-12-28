# Design Document: Legacy Visibility API Conformance

## Overview

The modern list/count visibility APIs exist, while legacy visibility RPCs are stubbed. This design adapts legacy filters, scan, and search attribute catalog reads onto the existing visibility query surface. The archived listing is refused.

## Dependencies and Non-Goals

- Depends on the existing visibility projection and search attribute catalog.
- Does not add an archive store. The archived listing therefore answers as Temporal v1.32.0 does on a cluster without visibility archival: after authorization and the namespace check, it refuses a page size over 10,000, and then every request (`service/frontend/fx.go:285-305`, `service/frontend/workflow_handler.go:2768-2784 @ v1.32.0`). An answer from the visibility store would show live records as archived ones.
- Names the cluster in that refusal, by choice. A server that is started without a configuration file runs on Temporal's built-in configuration, which has archival on for the cluster and off in every new namespace. It answers "Namespace is not configured for visibility archival." instead (`common/config/config_template_embedded.yaml:358-381`, `service/frontend/workflow_handler.go:2795-2797 @ v1.32.0`). Tokeira names the cluster, because no namespace setting could turn archival on here.
- Visibility is projection-backed and may lag history; response consistency must document the same lag semantics as modern visibility APIs.

## Page Token Policy

Legacy visibility page tokens must encode request shape, offset/cursor, and a
version. A token presented with different namespace/filter/page-size inputs is
invalid and returns `INVALID_ARGUMENT`.

## Architecture

```mermaid
flowchart LR
    Client --> Grpc["legacy visibility RPC"]
    Grpc --> Translate["legacy filter translation"]
    Translate --> Visibility["VisibilityApi"]
    Visibility --> Response["WorkflowExecutionInfo list"]
```

## Components and Interfaces

- `crates/tokeira-edge/src/grpc/workflow_service.rs`: replace stubs with handlers.
- `crates/tokeira-edge/src/grpc/translate.rs`: add free translation functions for legacy list/scan requests.
- `crates/tokeira-projection`: expose required filters through the existing visibility API or add typed legacy filter methods.
- `crates/tokeira-edge/src/operator_service.rs` or visibility metadata module: expose search attribute catalog.

## Correctness Properties

### Property 1: Status Partition

Open list never returns closed executions; closed list never returns open executions.

**Validates:** Requirements 1.1, 1.2.

### Property 2: Filter Equivalence

Supported legacy filters produce the same result set as equivalent modern visibility queries.

**Validates:** Requirements 1.3, 2.3.

### Property 3: Archived Listing Refusal

For every query, page token and page size, the archived listing returns `INVALID_ARGUMENT` and never reads the visibility store. Only the page size decides which of the two messages it returns.

**Validates:** Requirement 2.1.

## Error Handling

| Condition | Error | gRPC status |
|---|---|---|
| Invalid filter | `BadRequest` | `INVALID_ARGUMENT` |
| Invalid page token | `BadRequest` | `INVALID_ARGUMENT` |
| Missing namespace | `NamespaceNotFound` | `NOT_FOUND` |
| Archived listing | Refused in the handler | `INVALID_ARGUMENT` |

## Testing Strategy

- Translator tests for each legacy filter oneof.
- Property tests comparing legacy filters to modern query results.
- Refusal test of the archived listing over a store that fails every read.
- Pagination token round-trip tests.
- Catalog tests for search attributes.
