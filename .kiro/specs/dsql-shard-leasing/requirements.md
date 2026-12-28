# Requirements Document: DSQL Shard Lease Management

## Introduction

This document captures the requirements for implementing the `LeaseRepository` trait methods (`try_acquire_bundle`, `renew_bundle`) against the DSQL `shard_lease` table. This is Feature 4 from the umbrella `dsql-storage-implementation` spec.

Shard leasing is the mechanism by which Tokeira nodes claim exclusive ownership of shard bundles. Each shard has exactly one owner at any given epoch. The lease is epoch-fenced: every successful acquisition increments the epoch, and every `commit_transition` validates the caller's epoch against the durable value. This prevents stale owners from writing after failover.

The `LeaseRepository` trait is defined in `tokeira-storage/src/api.rs`. The in-memory implementation in `memory.rs` is the behavioral reference for basic semantics, but the DSQL implementation adds expiry-based takeover — a capability the in-memory store omits because it has no concept of wall-clock lease expiry.

The `shard_lease` table was created by Feature 1 (`dsql-schema-connection`). The epoch fence read inside `commit_transition` was implemented by Feature 2 (`dsql-core-persistence`). This spec provides the write path that maintains the epoch and expiry values those features depend on.

### Scope

- Implement `LeaseRepository` for `DsqlRunRepository` (or a dedicated `DsqlLeaseRepository`)
- `try_acquire_bundle`: insert new lease or takeover expired lease, reject active lease held by another owner
- `renew_bundle`: extend expiry for current owner at matching epoch, reject stale callers
- OCC conflicts: a take is repeated a few times, and a renewal surfaces the conflict without a repeat
- `tracing::instrument` on all methods
- `DbClass::Control` for all lease operations

### Out of Scope

- Core persistence methods (Feature 2)
- Side-table queries (Feature 3)
- Dispatch backlog (Feature 5)
- Projection persistence (Feature 6)
- Placement controller logic (runtime concern)
- Lease relinquish, bulk observation, generation-aware placement (future TODO in trait)

## Glossary

- **LeaseRepository**: The storage trait in `tokeira-storage/src/api.rs` defining `try_acquire_bundle` and `renew_bundle` for shard lease management with epoch-fenced acquire and renew operations.
- **LeaseOutcome**: Enum returned by lease operations — `Acquired { epoch }`, `Renewed { epoch }`, or `Rejected { current_owner, current_epoch }`.
- **ShardId**: A `u32` identifying a shard bundle. Stored as UUID in DSQL via `shard_id_to_uuid` (BLAKE3-based spread UUID).
- **ShardEpoch**: A `u64` monotonically increasing epoch number for shard ownership fencing. `ShardEpoch::ZERO` (0) represents the state before any lease has been acquired.
- **shard_lease**: DSQL table with columns `shard_id UUID PK`, `owner TEXT`, `epoch BIGINT`, `lease_expiry TIMESTAMPTZ` and `node_endpoint TEXT`, created by Feature 1. Later migrations add `held_until TIMESTAMPTZ` and `data_version INTEGER`.
- **Marked lease**: A lease that a node of 1.32 or later has taken or released. Its row has a `held_until` and a `data_version`, and its `lease_expiry` is always 1 January 2200, so that a 0.9.x node, which reads only that column, never sees it end. A lease without a `held_until` is unmarked: a 0.9.x node wrote it last ([online-upgrades](../online-upgrades/requirements.md) Requirement 2). The autoscaler's leader lease, which has a row of its own in this table, is never marked.
- **Real expiry**: When a lease ends: `held_until` of a marked lease, and `lease_expiry` of an unmarked one. In SQL it is `COALESCE(held_until, lease_expiry)`.
- **Claim that holds back a takeover**: One of the store's two ownership claims, `tokeirad-owner` and `embedded-owner`, while another process holds it, and for 5 minutes after it has expired without a release ([online-upgrades](../online-upgrades/requirements.md) Requirement 2.11). A process that runs alone takes shards under a claim of its own, so no claim holds it back. For example, a node of a fleet takes no shard from a lone `tokeirad` that still has the store, although the leases of its shards look expired.
- **DsqlRunRepository**: The production DSQL storage backend in `tokeira-storage/src/dsql/run_repository.rs` that implements `RunRepository` and will also implement `LeaseRepository`.
- **DbClass::Control**: The connection class of shard lease and cluster-control operations. While every connection is in use, it takes the first turn of each round ([dsql-healthy-connections](../dsql-healthy-connections/requirements.md) Requirement 12).
- **OCC**: Optimistic Concurrency Control — DSQL's conflict detection model where transactions proceed optimistically and conflicts are detected at commit time (SQLSTATE 40001).
- **Lease_Duration**: A configurable duration added to the current time to compute the real expiry when acquiring or renewing a lease. Not part of the trait signature — computed internally by the implementation.
- **Epoch_Fence**: The mechanism by which `commit_transition` (Feature 2) reads `shard_lease.epoch` within the commit transaction to prevent stale owners from writing.
- **shard_id_to_uuid**: A method on `DsqlRunRepository` that deterministically converts `ShardId(u32)` to a UUID using `dsql_spread_uuid` for SQL binding.

## Requirements

---

### Requirement 1: Lease Acquisition — No Existing Lease

**User Story:** As a Tokeira runtime node, I want to acquire ownership of an unleased shard, so that I can begin processing workflow transitions for that shard.

#### Acceptance Criteria

1. WHEN `try_acquire_bundle` is called and no `shard_lease` row exists for the given shard, THE DsqlLeaseRepository SHALL insert a new row with epoch 1, the caller's owner identity, and the mark: a computed `held_until`, the release's data version, and the far `lease_expiry`. It SHALL return `LeaseOutcome::Acquired { epoch: ShardEpoch(1) }`.
2. THE DsqlLeaseRepository SHALL use `DbClass::Control` when acquiring a connection for the lease operation.
3. THE DsqlLeaseRepository SHALL bind the shard_id as UUID via `shard_id_to_uuid`.

### Requirement 2: Lease Acquisition — Expired Lease Takeover

**User Story:** As a Tokeira runtime node, I want to take over a shard whose lease has expired, so that the system recovers from node failures without manual intervention.

#### Acceptance Criteria

1. WHEN `try_acquire_bundle` is called and a `shard_lease` row exists that has no owner or whose real expiry has passed, THE DsqlLeaseRepository SHALL update the row with the new owner, epoch incremented by 1, and the mark with a new `held_until`, and return `LeaseOutcome::Acquired` with the new epoch. IF the row's data version is above the caller's, or a claim holds back the takeover, THEN it SHALL change nothing and return `LeaseOutcome::Rejected` with the row's owner and epoch. Neither condition applies to the autoscaler's leader lease.
2. WHEN `try_acquire_bundle` is called by the same owner that already holds the lease and the lease has expired, THE DsqlLeaseRepository SHALL treat this as a takeover, under the conditions of criterion 1 — incrementing the epoch and updating the expiry — and return `LeaseOutcome::Acquired` with the new epoch. This differs from active same-owner re-acquire (Requirement 3.2) because the expired epoch may have been used by another node during the expiry window.

### Requirement 3: Lease Acquisition — Active Lease Rejection

**User Story:** As a Tokeira runtime node, I want lease acquisition to be rejected when another node holds an active lease, so that single-writer guarantees are maintained.

#### Acceptance Criteria

1. WHEN `try_acquire_bundle` is called and a `shard_lease` row exists whose real expiry hasn't passed and whose owner differs from the caller, THE DsqlLeaseRepository SHALL return `LeaseOutcome::Rejected` with the current owner and current epoch.
2. WHEN `try_acquire_bundle` is called by the same owner that already holds an active (non-expired) lease, THE DsqlLeaseRepository SHALL refresh the real expiry, mark the lease if it isn't marked, leave the epoch as it is, and return `LeaseOutcome::Acquired` with the existing epoch. This makes same-owner re-acquire idempotent — the runtime's existing renewer continues working with the same epoch, avoiding the stale-renewer self-fencing problem.

### Requirement 4: Lease Acquisition — OCC Conflict Handling

**User Story:** As a Tokeira developer, I want concurrent lease acquisition attempts to be naturally serialized by DSQL's OCC, so that exactly one node succeeds per epoch transition.

#### Acceptance Criteria

1. WHEN two nodes attempt `try_acquire_bundle` for the same shard concurrently, THE DsqlLeaseRepository SHALL rely on DSQL's OCC to ensure only one transaction commits successfully.
2. WHEN a DSQL OCC conflict is detected (SQLSTATE 40001) during `try_acquire_bundle`, THE DsqlLeaseRepository SHALL repeat the whole transaction up to three times, each time with a new snapshot and a new current time, so that the caller that lost learns who holds the lease. IF the last attempt conflicts too, THEN it SHALL surface the error to the caller.

### Requirement 5: Lease Renewal — Matching Owner and Epoch

**User Story:** As a Tokeira runtime node, I want to renew my shard lease by extending its expiry, so that I maintain ownership without re-acquisition while actively processing the shard.

#### Acceptance Criteria

1. WHEN `renew_bundle` is called with an owner and epoch that match the durable `shard_lease` row, THE DsqlLeaseRepository SHALL set `held_until` to a new computed value, write the node's address again, and return `LeaseOutcome::Renewed { epoch }`. It SHALL leave `lease_expiry`, which stays far, and the other columns as they are.
2. THE DsqlLeaseRepository SHALL use `DbClass::Control` when acquiring a connection for the renewal operation.
3. THE DsqlLeaseRepository SHALL bind the shard_id as UUID via `shard_id_to_uuid`.

### Requirement 6: Lease Renewal — Stale Epoch Rejection

**User Story:** As a Tokeira developer, I want lease renewal to be rejected when the caller's epoch is stale, so that a node that lost ownership cannot silently extend a lease it no longer holds.

#### Acceptance Criteria

1. WHEN `renew_bundle` is called with an epoch that does not match the durable epoch in `shard_lease`, THE DsqlLeaseRepository SHALL return `LeaseOutcome::Rejected` with the current owner and current epoch.
2. WHEN `renew_bundle` is called with an owner that does not match the durable owner in `shard_lease`, THE DsqlLeaseRepository SHALL return `LeaseOutcome::Rejected` with the current owner and current epoch.

### Requirement 7: Lease Renewal — No Existing Lease

**User Story:** As a Tokeira developer, I want lease renewal to be rejected when no lease exists, so that the runtime detects the anomalous state and can re-acquire.

#### Acceptance Criteria

1. WHEN `renew_bundle` is called and no `shard_lease` row exists for the given shard, THE DsqlLeaseRepository SHALL return `LeaseOutcome::Rejected` with an empty owner string and `ShardEpoch::ZERO`.

### Requirement 8: Lease Renewal — OCC Conflict Handling

**User Story:** As a Tokeira developer, I want concurrent renewal attempts to be naturally serialized by DSQL's OCC, so that conflicting renewals are detected at commit time.

#### Acceptance Criteria

1. WHEN a DSQL OCC conflict is detected (SQLSTATE 40001) during `renew_bundle`, THE DsqlLeaseRepository SHALL surface the error to the caller without silent retry.

### Requirement 9: Lease Expiry Computation

**User Story:** As a Tokeira operator, I want lease expiry to be computed from a configurable duration, so that I can tune the lease lifetime to match my deployment's failure detection characteristics.

#### Acceptance Criteria

1. THE DsqlLeaseRepository SHALL compute the real expiry as the node's current time plus `lease_duration` when acquiring or renewing a lease, and SHALL store it in `held_until`. EVERY comparison SHALL go by the real expiry: `held_until` of a marked lease, and `lease_expiry` of an unmarked one. For the autoscaler's leader lease, both SHALL go by `lease_expiry`.
2. THE DsqlLeaseRepository SHALL accept a configurable lease duration at construction time.
3. THE lease duration SHALL have a sensible default (e.g., 30 seconds) suitable for production deployments where the renewal interval is shorter than the lease duration.

### Requirement 10: Epoch Storage and Type Mapping

**User Story:** As a Tokeira developer, I want the epoch stored as BIGINT to faithfully represent the `ShardEpoch(u64)` domain type, so that epoch fencing is correct across the Rust/SQL boundary.

#### Acceptance Criteria

1. THE DsqlLeaseRepository SHALL store `ShardEpoch` as BIGINT (i64) in the `shard_lease.epoch` column.
2. THE DsqlLeaseRepository SHALL convert between `ShardEpoch(u64)` and SQL BIGINT (i64) using a consistent, lossless mapping for all epoch values that occur in practice (epochs start at 1 and increment by 1, so overflow is not a practical concern).

### Requirement 11: Observability

**User Story:** As a Tokeira operator, I want lease operations to be instrumented with tracing spans, so that I can diagnose lease acquisition failures and renewal latency in production.

#### Acceptance Criteria

1. THE DsqlLeaseRepository SHALL annotate `try_acquire_bundle` with `tracing::instrument`, including the shard_id and owner in the span fields.
2. THE DsqlLeaseRepository SHALL annotate `renew_bundle` with `tracing::instrument`, including the shard_id, owner, and epoch in the span fields.

### Requirement 12: Feature Gating

**User Story:** As a Tokeira developer, I want all DSQL lease code gated behind the `dsql` feature flag, so that builds without DSQL support are not affected.

#### Acceptance Criteria

1. THE DsqlLeaseRepository implementation SHALL be gated behind `#[cfg(feature = "dsql")]`.
2. THE DsqlLeaseRepository SHALL compile and pass clippy when the `dsql` feature is enabled.

### Requirement 13: Transaction Isolation for Lease Operations

**User Story:** As a Tokeira developer, I want each lease operation to be one transaction of conditional writes on the shard_lease primary key, so that DSQL's OCC provides correct serialization of concurrent lease mutations and a renewal aborts none of the owner's own writes.

#### Acceptance Criteria

1. WHEN `try_acquire_bundle` acquires a lease, THE DsqlLeaseRepository SHALL try up to three conditional writes in one transaction, and stop at the first that writes a row: `INSERT ... ON CONFLICT (shard_id) DO NOTHING` for a new lease; an `UPDATE` that refreshes the caller's own lease while its real expiry hasn't passed, and doesn't write the epoch; and an `UPDATE` that takes over a lease without an owner or past its real expiry, and increments the epoch. Both updates SHALL require a data version at or below the caller's. Trying the insert first eliminates the race of two callers that both find no row. A refresh writes no key column, so it aborts none of the owner's fenced writes ([bundle-lease-fence](../bundle-lease-fence/bugfix.md)). Before the third write, a process without an ownership claim of its own SHALL read both claims in one statement and without a lock, and SHALL leave that write out if a claim holds back the takeover. So a take has up to four statements. Two other reads come on top: the store's schema version at the beginning, until the process has seen this release's migrations recorded, and the row itself at the end of a refused take, to report its holder.
2. WHEN `renew_bundle` renews a lease, THE DsqlLeaseRepository SHALL use one conditional `UPDATE` with equality predicates on the `shard_id` primary key, the owner and the epoch. It SHALL read the row only if that update changes nothing, to report the current holder. No lease statement SHALL read the row `FOR UPDATE`, because DSQL would treat that as a write of its key columns.
3. THE condition that each write sets on the lease's row SHALL be part of the statement that writes, so that no other transaction can come between the check and the write. The claims are read in the same transaction, but without a lock, so a claim that changes meanwhile doesn't make the take fail. Two takes of one shard still meet at its row, and only one of them commits.
