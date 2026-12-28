# Design Document: Shard Placement and Membership

## Overview

This design implements the shard placement and membership system for multi-node Tokeira deployments. The system introduces active-active placement controllers that observe DSQL lease state, compute desired placement, and distribute routing snapshots to edges and runtimes. The design preserves the core invariant that DSQL lease fencing is the only authoritative ownership mechanism — the controller is advisory, not authoritative.

The critical correctness distinction is between **execution-home** and **queue-home**:

- **Execution-home** is the correctness boundary. Start, Signal, Query, Update, Cancel all route by execution-home derived from the canonical execution key `hash(namespace_id, workflow_id) -> bundle_id`. This ensures all operations on the same workflow identity reach the same bundle owner.
- **Queue-home** is an optimisation for poll/task locality. Queue partition placement is used only for dispatching workflow tasks and activities after the execution exists. For this spec (MVP), queue-home always coincides with bundle ownership — `partition → bundle_for_partition → bundle owner`. Independent queue-partition placement (finer-grained than bundles) is deferred to 037-dynamic-placement.

The implementation is organized into 5 phases:

1. **Phase 1:** Placement types, deterministic mapping functions, and RoutingSnapshot (`tokeira-types`)
2. **Phase 2:** LeaseRepository extensions and bundle-to-partition mapping (`tokeira-storage`)
3. **Phase 3:** Controller gRPC service, active-active coordination, membership tracking, routing snapshot computation (`tokeira-controller`)
4. **Phase 4:** Runtime membership stream client, placement directive handling, and two-phase drain protocol (`tokeira-runtime`)
5. **Phase 5:** Edge routing cache with ArcSwap, NotShardOwner recovery with redirect hints, execution-home/queue-home resolution (`tokeira-edge`)

## Architecture

```
┌─────────────┐     SubscribeRouting      ┌──────────────────┐     RuntimeMembership     ┌──────────────┐
│  Edge Node   │◄────(server-stream)──────│    Placement      │◄────(bidi-stream)────────│ Runtime Node  │
│              │                           │    Controller     │                           │              │
│ ArcSwap<     │                           │  (active-active)  │                           │ ShardOwner   │
│  RoutingSnap>│                           │                   │                           │ BundleLeases │
│ ExecHome     │     RefreshBundle         │ LiveMembership    │  DesiredPlacement         │ DrainState   │
│ QueueHome    │────(unary)───────────────▶│ RoutingSnapshot   │──Directive───────────────▶│ Heartbeat    │
│ NotShardOwner│                           │ DesiredPlacement  │                           │              │
│   recovery   │                           │ CAS generation    │                           │              │
└──────┬───────┘                           └────────┬─────────┘                           └──────┬───────┘
       │                                            │                                            │
       │         request (bundle owner + epoch)     │        lease acquire/renew/relinquish       │
       └────────────────────────────────────────────┼────────────────────────────────────────────┘
                                                    │
                                              ┌─────┴─────┐
                                              │   DSQL     │
                                              │            │
                                              │ bundle_lease│
                                              │ routing_gen │
                                              │ workflow_hot│
                                              └────────────┘
```

### Safe Convergence Loop

```
desired placement ──directive──▶ runtime
runtime ──CAS/lease──▶ DSQL
controller ──list leases──▶ actual ownership
controller ──snapshot──▶ edge
edge ──route──▶ actual owner
```

Between a release and the next take a bundle has no owner. For that time the snapshot names the node that is to own the bundle next, because without a route an edge of this release answers UNAVAILABLE, and one of 0.9.x treats the bundle's runs as its own. Such a route confers nothing: the named node refuses the calls until its lease is committed, and the snapshot after that names it as the owner.

### Crate Dependency Graph

| Crate | New Dependencies | Role |
|---|---|---|
| `tokeira-types` | `blake3` | `IncarnationId`, `BundleId`, `QueuePartition`, `QueuePartitionKey`, `GenerationCounter`, `NodeReachability`, `PlacementConfig`, `BundleOwner`, `RoutingSnapshot`, mapping functions |
| `tokeira-storage` | *(none)* | `LeaseRepository` extensions: `list_bundle_leases`, `relinquish_bundle` |
| `tokeira-controller` | `tonic`, `tokio`, `tracing`, `tokeira-types`, `tokeira-storage`, `tokeira-proto` | New crate: active-active controller service, membership, routing, desired placement |
| `tokeira-runtime` | `tokeira-proto` (for controller client) | Membership stream client with registration, placement directive handling, two-phase drain protocol |
| `tokeira-edge` | `tokeira-types` (for `RoutingSnapshot`), `arc-swap` | Routing cache with `ArcSwap`, NotShardOwner recovery with redirect hints, execution-home resolution for all operations |
| `tokeira-proto` | *(none)* | New proto definitions for controller service with `oneof` message types |


### Request Flow: Start Workflow (Execution-Home Routing)

```
1. Edge receives StartWorkflowExecution with (namespace_id, workflow_id)
2. Edge derives execution_key = hash(namespace_id, workflow_id)
3. Edge computes bundle_id from execution_key (execution-home)
4. Edge looks up bundle_id → BundleOwner { node_id, epoch } in RoutingSnapshot.execution_bundle_owners
5. Edge looks up node_id → endpoint in RoutingSnapshot.node_endpoints
6. Edge forwards request to runtime node with observed_bundle_epoch
7. Runtime validates bundle ownership (epoch check — fast-fail if mismatch before DSQL transaction)
8. Runtime atomically creates current_execution, workflow_hot, history_batch, request_dedupe
9. Queue partition is used ONLY for dispatching workflow tasks/activities AFTER the execution exists
```

### Request Flow: Signal Workflow (Execution-Home Routing)

```
1. Edge receives SignalWorkflowExecution with (namespace_id, workflow_id)
2. Edge derives execution_key = hash(namespace_id, workflow_id) — SAME key as Start
3. Edge computes bundle_id from execution_key (execution-home)
4. Edge looks up bundle_id → BundleOwner { node_id, epoch } in RoutingSnapshot.execution_bundle_owners
5. Edge looks up node_id → endpoint in RoutingSnapshot.node_endpoints
6. Edge forwards request to runtime node with observed_bundle_epoch
7. If runtime returns NotShardOwner { current_owner_node_id, current_epoch }:
   a. Try hint: route to current_owner_node_id if present
   b. Try controller: RefreshBundle(bundle_id) unary call
   c. Fallback: DSQL lease lookup
   d. Retry (up to 3 times)
```

Note: Start and Signal for the same `(namespace_id, workflow_id)` resolve to the SAME execution-home bundle. This is a correctness requirement.

## Components and Interfaces

### 1. Placement Types (`tokeira-types`)

New types added to `tokeira-types/src/ids.rs`:

```rust
/// Unique identifier for a runtime node incarnation.
/// Assigned at startup, stable only for the process lifetime.
/// This is NOT a durable node identity — it changes on restart.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct IncarnationId(pub Uuid);

impl IncarnationId {
    pub fn new() -> Self {
        Self(Uuid::new_v4())
    }
}

/// Identifies a queue partition — the main unit of dynamic placement.
/// Finer-grained than bundles. Always scoped to a queue family via QueuePartitionKey.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct QueuePartition(pub u32);

/// Full key for a queue partition, scoping it to a queue family.
/// Different queue families can hash to the same partition number,
/// so the bare QueuePartition(u32) is not a unique map key.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct QueuePartitionKey {
    pub namespace_id: NamespaceId,
    pub task_queue: TaskQueueName,
    pub task_kind: TaskKind,
    pub partition: QueuePartition,
}

/// Counts the updates of one routing subscription: the snapshot is 1, and
/// each delta adds one. The row that the controllers advance in DSQL for
/// controllers of 0.9.x has the same type.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct GenerationCounter(pub u64);

impl GenerationCounter {
    pub const ZERO: Self = Self(0);

    pub fn next(self) -> Self {
        Self(self.0 + 1)
    }
}

/// Health assessment of a node, separate from ownership state.
/// Routing continues while a node is Suspect.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum NodeReachability {
    Healthy,
    Suspect,
    Unavailable,
}
```

`BundleId` is an alias for the existing `ShardId`:

```rust
/// A lease bundle — the authoritative ownership unit.
/// Alias for ShardId since bundles and shards are the same concept.
pub type BundleId = ShardId;
```

### 2. Deterministic Mapping Functions (`tokeira-types`)

```rust
/// Derive a queue partition from a placement key.
///
/// The placement key is hashed to produce a uniform distribution
/// across the partition space. Uses blake3 (new dependency for tokeira-types).
pub fn queue_partition_for(placement_key: &[u8], partition_count: u32) -> QueuePartition {
    assert!(partition_count > 0, "partition_count must be > 0");
    let hash = blake3::hash(placement_key);
    let value = u32::from_le_bytes(hash.as_bytes()[..4].try_into().unwrap());
    QueuePartition(value % partition_count)
}

/// Map a queue partition to the bundle that owns it.
///
/// This is a simple modular mapping. With 1024 partitions and 64 bundles,
/// each bundle owns ~16 partitions.
pub fn bundle_for_partition(partition: QueuePartition, bundle_count: u32) -> BundleId {
    assert!(bundle_count > 0, "bundle_count must be > 0");
    ShardId(partition.0 % bundle_count)
}

/// Derive the execution-home bundle from the canonical execution key.
///
/// This is the ONLY correct way to route Start, Signal, Query, Update, Cancel.
/// The execution key is (namespace_id, workflow_id).
pub fn execution_home_bundle(namespace_id: &[u8], workflow_id: &[u8], bundle_count: u32) -> BundleId {
    assert!(bundle_count > 0, "bundle_count must be > 0");
    let mut hasher = blake3::Hasher::new();
    hasher.update(namespace_id);
    hasher.update(workflow_id);
    let hash = hasher.finalize();
    let value = u32::from_le_bytes(hash.as_bytes()[..4].try_into().unwrap());
    ShardId(value % bundle_count)
}
```

The existing `shard_for(run_key, shard_count)` function maps run keys to shards/bundles. For execution-home resolution, the edge uses `execution_home_bundle` which hashes the canonical `(namespace_id, workflow_id)` pair.

### 3. Routing Snapshot (`tokeira-types`)

```rust
/// Network endpoint for a runtime node.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct NodeEndpoint {
    pub host: String,
    pub port: u16,
}

/// Owner of a bundle with epoch for fencing.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct BundleOwner {
    pub node_id: IncarnationId,
    pub epoch: ShardEpoch,
}

/// Home assignment for a queue partition — no longer stored in the snapshot.
/// Queue-home is derived on demand: partition → bundle_for_partition → bundle owner.
/// Retained as a convenience type for callers that need both node_id and bundle_id.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct QueuePartitionHome {
    pub node_id: IncarnationId,
    pub bundle_id: BundleId,
}

/// Hash and mapping version configuration embedded in snapshots.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct PlacementConfig {
    pub shard_count: u32,
    pub bundle_count: u32,
    pub partition_count: u32,
    pub hash_version: u32,
}

/// Compact routing state distributed by the controller.
///
/// Edges cache this via ArcSwap for lock-free reads.
/// Names the actual (DSQL-confirmed) owner of every bundle that has one, and
/// the next owner of a bundle between owners. A route never confers ownership.
///
/// Queue-home is NOT a pre-materialized map because queue families are unbounded.
/// Instead, `resolve_queue_home` derives the bundle on demand from the partition.
#[derive(Clone, Debug)]
pub struct RoutingSnapshot {
    /// Execution bundle routes: bundle_id → owner or next owner, with epoch.
    execution_bundle_owners: HashMap<BundleId, BundleOwner>,
    /// Node endpoints: node_id → network address.
    /// An owner's comes from shard_lease.node_endpoint in DSQL, a next owner's
    /// from its node_sighting row, or from its registration before that row.
    node_endpoints: HashMap<IncarnationId, NodeEndpoint>,
    /// Hash and mapping configuration.
    placement_config: PlacementConfig,
    /// The number of this subscription's last update.
    generation: GenerationCounter,
}

impl RoutingSnapshot {
    pub fn new(placement_config: PlacementConfig) -> Self {
        Self {
            execution_bundle_owners: HashMap::new(),
            node_endpoints: HashMap::new(),
            placement_config,
            generation: GenerationCounter::ZERO,
        }
    }

    pub fn generation(&self) -> GenerationCounter {
        self.generation
    }

    pub fn placement_config(&self) -> &PlacementConfig {
        &self.placement_config
    }

    pub fn lookup_bundle_owner(&self, bundle_id: BundleId) -> Option<&BundleOwner> {
        self.execution_bundle_owners.get(&bundle_id)
    }

    pub fn lookup_node_endpoint(&self, node_id: IncarnationId) -> Option<&NodeEndpoint> {
        self.node_endpoints.get(&node_id)
    }

    pub fn resolve_queue_home(&self, key: &QueuePartitionKey) -> Option<&BundleOwner> {
        let bundle_id = bundle_for_partition(key.partition, self.placement_config.bundle_count);
        self.execution_bundle_owners.get(&bundle_id)
    }

    /// Apply an incremental delta to update the snapshot.
    /// Returns Err if base_generation does not match current generation.
    pub fn apply_delta(&mut self, delta: RoutingDelta) -> Result<(), RoutingDeltaError> {
        if delta.base_generation != self.generation {
            return Err(RoutingDeltaError::GenerationMismatch {
                expected: delta.base_generation,
                actual: self.generation,
            });
        }
        for (bundle_id, owner) in delta.bundle_updates {
            match owner {
                Some(bo) => { self.execution_bundle_owners.insert(bundle_id, bo); }
                None => { self.execution_bundle_owners.remove(&bundle_id); }
            }
        }
        for (node_id, endpoint) in delta.node_updates {
            match endpoint {
                Some(ep) => { self.node_endpoints.insert(node_id, ep); }
                None => { self.node_endpoints.remove(&node_id); }
            }
        }
        self.generation = delta.generation;
        Ok(())
    }
}

/// Incremental update to a routing snapshot.
#[derive(Clone, Debug)]
pub struct RoutingDelta {
    /// Generation this delta is based on. Must match the snapshot's current generation.
    pub base_generation: GenerationCounter,
    /// Changed bundle routes. None removes a route.
    pub bundle_updates: Vec<(BundleId, Option<BundleOwner>)>,
    /// Changed node endpoints. None value means node removed.
    pub node_updates: Vec<(IncarnationId, Option<NodeEndpoint>)>,
    /// New generation after applying this delta.
    pub generation: GenerationCounter,
}

#[derive(Clone, Debug, thiserror::Error)]
pub enum RoutingDeltaError {
    #[error("generation mismatch: delta base {expected:?} != snapshot {actual:?}")]
    GenerationMismatch {
        expected: GenerationCounter,
        actual: GenerationCounter,
    },
}
```


### 4. LeaseRepository Extensions (`tokeira-storage`)

```rust
// Updated signatures on the existing LeaseRepository trait in api.rs:

/// Attempt to acquire ownership of `bundle`.
/// The `node_endpoint` is written to the lease row so controllers
/// can source endpoints from DSQL for active-active snapshot computation.
/// Treats a released lease as immediately acquirable, whether this release or
/// 0.9.x (`owner IS NULL`) released it.
async fn try_acquire_bundle(
    &self,
    bundle: ShardId,
    owner: String,
    node_endpoint: String,
) -> Result<LeaseOutcome>;

/// Renew an existing lease for `bundle` at the given `epoch`.
/// Updates `node_endpoint` on each renewal so endpoint changes propagate.
async fn renew_bundle(
    &self,
    bundle: ShardId,
    owner: String,
    epoch: ShardEpoch,
    node_endpoint: String,
) -> Result<LeaseOutcome>;

// New methods added to the LeaseRepository trait:

/// List all current bundle leases.
///
/// Used by the controller to build the initial routing snapshot
/// and to reconcile membership with lease state.
async fn list_bundle_leases(&self) -> Result<Vec<BundleLease>>;

/// Explicitly relinquish ownership of a bundle using epoch-checked CAS.
///
/// Advances the epoch and writes a release: the all-zero UUID as the
/// owner, no address, and a fixed past date as the real expiry, so
/// another node can acquire the bundle immediately without waiting
/// for lease expiry. A 0.9.x node would take a lease without an owner,
/// so the owner isn't NULL. Only the autoscaler's leader lease is
/// released with a NULL owner.
async fn relinquish_bundle(
    &self,
    bundle: ShardId,
    owner: String,
    epoch: ShardEpoch,
) -> Result<LeaseOutcome>;

// New return type:
#[derive(Clone, Debug, PartialEq)]
pub struct BundleLease {
    pub bundle_id: ShardId,
    /// None after a 0.9.x node's release, the all-zero UUID after this one's.
    pub owner_node_id: Option<String>,
    pub epoch: ShardEpoch,
    /// The real expiry: `held_until` where the row has one, else `lease_expiry`.
    pub lease_until: OffsetDateTime,
    /// Zero for a lease that a 0.9.x node wrote.
    pub data_version: DataVersion,
    /// Network endpoint written by the runtime when acquiring the lease.
    /// Sourced from shard_lease.node_endpoint in DSQL.
    pub node_endpoint: Option<String>,
}
```

`BundleLease::is_free` is true for a lease without an owner and for one whose `lease_until` is the fixed past date of a release. A lapsed lease is not free by it, because its holder can still renew it until another node's take changes the epoch.

### 5. Controller gRPC Service (`tokeira-proto`)

Proto definitions in `proto/tokeira/internal/controller/v1/controller.proto` (the vendored file is the contract; the sketch below matches it and keeps the rationale comments):

```protobuf
syntax = "proto3";
package tokeira.internal.controller.v1;

import "google/protobuf/timestamp.proto";

service PlacementController {
    // Bidirectional stream for runtime membership.
    // Runtime sends registration + heartbeats; controller sends directives.
    rpc RuntimeMembership(stream RuntimeMembershipRequest) returns (stream ControllerDirective);

    // Server-streaming subscription for routing snapshot updates.
    rpc SubscribeRouting(SubscribeRoutingRequest) returns (stream RoutingUpdate);

    // Unary RPC for edge to refresh a specific bundle's routing.
    rpc RefreshBundle(RefreshBundleRequest) returns (RefreshBundleResponse);

    // Nominate nodes suitable for scale-in retirement.
    rpc NominateScaleInCandidates(NominateRequest) returns (NominateResponse);

    // Mark a node as draining for scale-in; the controller sends the DrainDirective.
    rpc MarkNodeDraining(MarkDrainingRequest) returns (MarkDrainingResponse);

    // Read-only drain progress for one node, as last reported by its heartbeat.
    // Separate from MarkNodeDraining so a poll loop never re-marks a node and
    // overwrites a SAFE_TO_TERMINATE verdict with DRAINING.
    rpc DescribeNodeDrain(DescribeNodeDrainRequest) returns (DescribeNodeDrainResponse);
}

// Split registration + heartbeat using oneof (not empty-string sentinels)
message RuntimeMembershipRequest {
    oneof request {
        RuntimeRegistration registration = 1;
        RuntimeHeartbeat heartbeat = 2;
    }
}

message RuntimeRegistration {
    string node_id = 1;       // IncarnationId as UUID string
    string host = 2;
    uint32 port = 3;
    string zone = 4;
    string version = 5;
    string build_id = 6;
}

// The node is identified by its stream (the registration frame); heartbeats
// carry load and drain state only.
message RuntimeHeartbeat {
    uint32 owned_bundle_count = 1;
    repeated uint32 owned_bundles = 2;
    uint64 runnable_transitions = 3;
    uint64 active_actor_count = 4;
    uint64 backlog_depth = 5;
    uint32 available_connections = 6;      // reservoir warm ready count
    float connection_rate_headroom = 7;    // zero on the distributed path (Req 2.2.4)
    NodeDrainState drain_state = 8;
    repeated LanePressure lane_pressures = 9;
}

message LanePressure {
    uint32 lane_id = 1;
    uint64 runnable_depth = 2;
    uint64 active_actors = 3;
    float utilization = 4;
}

enum NodeDrainState {
    NODE_DRAIN_STATE_UNSPECIFIED = 0;
    NODE_DRAIN_STATE_ACTIVE = 1;
    NODE_DRAIN_STATE_DRAINING = 2;
    NODE_DRAIN_STATE_SAFE_TO_TERMINATE = 3;
}

message ControllerDirective {
    oneof directive {
        DrainDirective drain = 1;
        RoutingUpdate routing_update = 2;
        // No longer sent (Req 9.1.1); kept so mixed versions decode each other.
        ConnectionBudgetDirective connection_budget = 3;
        DesiredPlacementDirective desired_placement = 4;
    }
}

message DrainDirective {
    // Instructs the runtime to begin two-phase drain.
}

message DesiredPlacementDirective {
    // Bundles the controller wants this runtime to acquire.
    repeated uint32 acquire_bundles = 1;
    // Bundles the controller wants this runtime to relinquish.
    repeated uint32 relinquish_bundles = 2;
}

message ConnectionBudgetDirective {
    // No longer sent. A node that receives one logs it at debug level and
    // changes nothing (Req 9.2); its fields are never reused.
    double rate_per_second = 1;
    uint64 capacity = 2;
    uint32 max_reservoir_size = 3;
    google.protobuf.Timestamp valid_until = 4;
}

message SubscribeRoutingRequest {
    // Optional: last known generation for delta-only updates.
    uint64 last_known_generation = 1;
}

message RoutingUpdate {
    oneof update {
        FullRoutingSnapshot full_snapshot = 1;
        RoutingDeltaMessage delta = 2;
    }
}

message FullRoutingSnapshot {
    repeated BundleOwnershipEntry bundles = 1;
    // Queue-home is derived on demand from partition → bundle mapping.
    // No QueuePartitionHomeEntry needed — queue families are unbounded.
    repeated NodeEndpointEntry nodes = 2;
    PlacementConfigMessage placement_config = 3;
    uint64 generation = 4;
}

message RoutingDeltaMessage {
    uint64 base_generation = 1;
    repeated BundleOwnershipEntry bundle_updates = 2;
    repeated NodeEndpointEntry node_updates = 3;
    uint64 generation = 4;
}

// Uses oneof for ownership state instead of empty-string sentinels
message BundleOwnershipEntry {
    uint32 bundle_id = 1;
    oneof state {
        BundleOwnerMessage owned = 2;
        bool unowned = 3;  // true means explicitly unowned
    }
}

message BundleOwnerMessage {
    string owner_node_id = 1;  // IncarnationId UUID text
    uint64 epoch = 2;
}

// QueuePartitionHomeEntry removed — queue-home is derived on demand
// from partition → bundle_for_partition → bundle owner lookup.
// Queue families are unbounded so cannot be pre-materialized.

message NodeEndpointEntry {
    string node_id = 1;
    oneof state {
        NodeEndpointMessage endpoint = 2;
        bool removed = 3;
    }
}

message NodeEndpointMessage {
    string host = 1;
    uint32 port = 2;
}

message PlacementConfigMessage {
    uint32 shard_count = 1;
    uint32 bundle_count = 2;
    uint32 partition_count = 3;
    uint32 hash_version = 4;
}

message RefreshBundleRequest {
    uint32 bundle_id = 1;
}

message RefreshBundleResponse {
    BundleOwnershipEntry bundle = 1;
    NodeEndpointEntry node = 2;
}

message NominateRequest {
    uint32 limit = 1;
}

message NominateResponse {
    repeated ScaleInCandidate candidates = 1;
    // Aggregate headroom across active nodes (Req 9.4.2).
    uint32 aggregate_available_connections = 2;
    float aggregate_connection_rate_headroom = 3;
}

message ScaleInCandidate {
    string node_id = 1;
    uint32 owned_bundle_count = 2;
    uint64 runnable_transitions = 3;
    uint64 active_actor_count = 4;
    uint64 backlog_depth = 5;
}

message MarkDrainingRequest {
    string node_id = 1;
}

message MarkDrainingResponse {
    // False only when the controller has no membership record of the node.
    bool accepted = 1;
}

message DescribeNodeDrainRequest {
    string node_id = 1;
}

message DescribeNodeDrainResponse {
    // False when this controller has no record of the node: it never registered
    // here and was never marked draining. `state` is UNSPECIFIED in that case;
    // a registered node that is not draining reports ACTIVE.
    bool known = 1;
    NodeDrainState state = 2;
}
```


### 6. Placement Controller (`tokeira-controller`)

The controller is a new crate with the following internal structure:

```
tokeira-controller/
├── src/
│   ├── lib.rs              — crate root, re-exports
│   ├── membership.rs       — live node membership tracking
│   ├── placement.rs        — routing snapshot computation, desired placement
│   ├── service.rs          — gRPC service implementation
│   ├── drain.rs            — two-phase drain coordination
│   ├── generation.rs       — CAS-based generation counter
│   └── config.rs           — controller configuration
```

#### Active-Active Coordination (`generation.rs`)

No leader election. All controllers read DSQL lease rows independently. They go on advancing the persisted generation, protected by CAS, because controllers of 0.9.x number their snapshots by it:

```rust
pub struct GenerationManager {
    control_repo: Arc<dyn ControlRepository>,
}

impl GenerationManager {
    /// Advance the generation counter using CAS.
    /// Returns the new generation on success, or the current generation on CAS failure.
    pub async fn advance_generation(&self, expected: GenerationCounter) -> Result<GenerationAdvanceResult> {
        self.control_repo.advance_generation(expected).await
    }

    /// Read the current generation from DSQL.
    pub async fn current_generation(&self) -> Result<GenerationCounter> {
        self.control_repo.current_generation().await
    }
}

pub enum GenerationAdvanceResult {
    Advanced(GenerationCounter),
    Conflict(GenerationCounter), // another controller advanced first
}
```

#### Control Repository (`tokeira-storage`)

The `ControlRepository` trait provides the storage surface for the CAS-protected generation row, and for the rows about nodes, failed takes and the upgrade that [online-upgrades](../online-upgrades/design.md) adds. It exposes no connection budget allocation (Req 4.3a.4):

```rust
/// Repository for controller coordination state: the generation counter.
///
/// Separate from LeaseRepository because these operations are controller-only,
/// not runtime-only. Both traits may be implemented by the same backing store.
#[async_trait]
pub trait ControlRepository: Send + Sync {
    /// Advance the generation counter using CAS.
    /// UPDATE routing_generation SET generation = generation + 1
    /// WHERE id = 1 AND generation = $expected RETURNING generation
    async fn advance_generation(&self, expected: GenerationCounter) -> Result<GenerationAdvanceResult>;

    /// Read the current generation.
    async fn current_generation(&self) -> Result<GenerationCounter>;
}
```

#### Live Membership (`membership.rs`)

Tracks connected runtime nodes and their last heartbeat state:

```rust
pub struct LiveMembership {
    nodes: HashMap<IncarnationId, LiveNode>,
    grace_interval: Duration,
}

pub struct LiveNode {
    pub node_id: IncarnationId,
    pub registration: RuntimeRegistration,
    pub last_heartbeat: Instant,
    pub heartbeat: RuntimeHeartbeat,
    pub state: NodeMembershipState,
    pub reachability: NodeReachability,
    /// Handle to the stream for sending directives.
    pub directive_tx: mpsc::Sender<ControllerDirective>,
    // Note: an owner's endpoint is sourced from shard_lease.node_endpoint in
    // DSQL. The registration's host and port serve only for a next owner that
    // has no node_sighting row yet.
}

pub enum NodeMembershipState {
    Active,
    GracePeriod { deadline: Instant },
    Unavailable,
    Draining,
}
```

#### Routing Snapshot Computation (`service/routes.rs`)

Each placement pass reads the lease rows and the rows about the nodes, computes desired placement, sends the directives, and then publishes one table of routes for all subscribers:

```rust
fn publish_routes(memory, rows: &UpgradeRows, membership: &LiveMembership, directives: &Directives) {
    // 1. A bundle with an owner: the route comes from its DSQL lease row alone
    //    (owner, epoch, node_endpoint), whatever membership says. A row with a
    //    malformed owner or endpoint is skipped with a warning.
    // 2. A free or lapsed bundle: name its next owner, with the epoch of its
    //    row. In order: the node that a recorded offer, the last plan, an open
    //    take or a directive of this pass names; the node named before, while
    //    it is live; the live node of the current release with the fewest
    //    bundles.
    // 3. Nobody to name: the whole last entry stays.
    // 4. Queue-home is derived on demand — no pre-materialized map needed.
}
```

Each subscription computes its own deltas from the table it sent last, and sets `base_generation` and `generation` from its own count. When two controllers name different next owners for a moment, the node that takes the lease decides.

```rust
pub fn compute_desired_placement(
    membership: &LiveMembership,
    leases: &[BundleLease],
    bundle_count: u32,
) -> Vec<DesiredPlacementDirective> {
    // Compute which bundles each runtime should acquire or relinquish
    // based on load balancing, zone awareness, etc.
}
```

#### DSQL Connections

The controller sends no `ConnectionBudgetDirective` and keeps no connection budget (Req 9.1). Each node's DSQL connections come from the fleet's connection ledger and the node's process limits, which [dsql-healthy-connections](../dsql-healthy-connections/design.md) owns.

### 7. Runtime Membership Client (`tokeira-runtime`)

The runtime opens a membership stream to the controller at startup, sending registration first. The client drives the runtime through two boundaries so that membership never reaches into lease, recovery, or connection internals:

```rust
/// Runtime boundary the client drives placement and heartbeats through.
/// Production supplies the `TokeiraRuntime`, whose acquisition unit takes the
/// lease, starts renewal, sweeps durable history, and only then marks the
/// shard Active.
#[async_trait]
pub trait MembershipShardLifecycle {
    async fn acquire_shard(&self, shard_id: ShardId) -> Result<ShardEpoch>;
    async fn relinquish_shard(&self, shard_id: ShardId) -> Result<()>;
    /// Live load for one heartbeat: owned bundles, per-lane queue pressure,
    /// started workflow tasks awaiting a reply, plus the caller-supplied
    /// connection headroom.
    fn heartbeat_inputs(&self, available_connections: u32, connection_rate_headroom: f32) -> HeartbeatInputs;
}

/// The node's spare DSQL connections, as the heartbeat reports them. The
/// engine's DSQL stack implements it over the reservoir every repository
/// shares; the in-memory stack reports zero.
pub trait ConnectionHeadroom {
    /// Warm connections available right now, reported as heartbeat headroom.
    fn available_connections(&self) -> u32;
}

pub struct MembershipClient {
    config: MembershipConfig,   // controller endpoint, heartbeat interval, backoff, node identity and endpoint
    shard_lifecycle: Arc<dyn MembershipShardLifecycle>,
    shard_owner: Arc<RwLock<ShardOwner>>,
    drain: Arc<RuntimeDrain>,
    headroom: Arc<dyn ConnectionHeadroom>,
}

impl MembershipClient {
    /// Run the membership stream loop until shutdown, reconnecting with
    /// exponential backoff on stream drop.
    pub async fn run(self, shutdown: CancellationToken) -> Result<()> {
        // 1. Connect to the controller; send RuntimeRegistration as the first message
        // 2. Loop: on each heartbeat tick send heartbeat_message(); apply each directive
        // 3. DesiredPlacementDirective: shard_lifecycle.acquire_shard / relinquish_shard per bundle
        // 4. ConnectionBudgetDirective: log it at debug level and change
        //    nothing (Req 9.2)
        // 5. DrainDirective: drain.begin(); relinquish every owned bundle through
        //    shard_lifecycle in sorted order; record drain progress from a fresh
        //    load snapshot (Req 8.2)
        // 6. On stream drop: back off; reconnect
    }

    /// One heartbeat: a live load snapshot plus drain re-evaluation (Req 8.2.10).
    pub fn heartbeat_message(&self) -> RuntimeHeartbeat {
        // inputs = shard_lifecycle.heartbeat_inputs(headroom.available_connections(), 0.0)
        //   (rate headroom is zero by design on the distributed path, Req 2.2.4)
        // drain.record_progress(owned, inputs.runnable_transitions, inputs.pending_wft_replies)
        // inputs.drain_state = drain.state(); encode
    }
}
```

### 8. Edge Routing Cache (`tokeira-edge`)

```rust
use arc_swap::ArcSwap;

pub struct RoutingCache {
    snapshot: ArcSwap<RoutingSnapshot>,
    controller_endpoint: String,
    cancel: CancellationToken,
}

impl RoutingCache {
    /// Resolve the runtime endpoint for an execution-home operation.
    /// Used for Start, Signal, Update, Query, Cancel.
    pub fn resolve_execution_home(
        &self,
        namespace_id: &[u8],
        workflow_id: &[u8],
    ) -> Option<(IncarnationId, NodeEndpoint, ShardEpoch)> {
        let snap = self.snapshot.load();
        let bundle_id = execution_home_bundle(
            namespace_id,
            workflow_id,
            snap.placement_config().bundle_count,
        );
        let owner = snap.lookup_bundle_owner(bundle_id)?;
        let endpoint = snap.lookup_node_endpoint(owner.node_id)?;
        Some((owner.node_id, endpoint.clone(), owner.epoch))
    }

    /// Resolve the runtime endpoint for a queue-home operation.
    /// Used for poll routing and task dispatch.
    /// Derives the bundle on demand from the partition — no pre-materialized map.
    pub fn resolve_queue_home(
        &self,
        key: &QueuePartitionKey,
    ) -> Option<(IncarnationId, NodeEndpoint, ShardEpoch)> {
        let snap = self.snapshot.load();
        let owner = snap.resolve_queue_home(key)?;
        let endpoint = snap.lookup_node_endpoint(owner.node_id)?;
        Some((owner.node_id, endpoint.clone(), owner.epoch))
    }

    /// Run the background subscription loop.
    pub async fn run_subscription(&self) -> Result<()> { ... }
}
```

#### Polls of a queue that has moved

A new poll at the wrong node is refused by its route. A poll that already waits there
would stay for the rest of its minute, although the node gets no more tasks for the
queue. So the node ends it.

The signal comes from the routes and not from the lost lease. The lease goes first, and
until the routes follow, the worker's next poll would come straight back to the node
that has just lost the queue. v1.32.0 waits half a second for the same reason and then
looks at the membership once more.

The routing cache tells its watchers of each change. The router offers a poll one future,
`task_queue_moved`, which ends once another node has taken the poll's queue over. It looks
at the queue's owner when the poll begins to wait and after each change. So it also sees a
change that came just after the poll had passed its route check. When another node is the
owner, it looks again half a second later and ends if that is still so. A bundle without an
owner, or with one whose address is unknown, changes nothing.

Each poll waits for this future beside its queue's wake. That covers all kinds of queues,
since each finds its bundle by its own name. The poll ends as it does at the end of its
minute, but does not count as a poll that found no work. A poll that begins to wait after
the queue has moved ends within half a second as well. This happens when its worker version
takes long to register.

A worker's own rate limit can hold an activity poll back before it reaches the broker, and
such a poll ends in the same way. A workflow poll that a start has reserved waits for that
start's task first.

A standalone node or an embedded engine has no routes, so its polls are never ended in this
way.

### 9. NotShardOwner Recovery Flow with Redirect Hints

When the edge receives a `NotShardOwner` error:

```rust
pub async fn route_with_retry<F, R>(
    cache: &RoutingCache,
    namespace_id: &[u8],
    workflow_id: &[u8],
    controller_client: &ControllerClient,
    lease_repo: &dyn LeaseRepository,
    max_retries: u32,
    make_request: F,
) -> Result<R>
where
    F: Fn(&NodeEndpoint, ShardEpoch) -> Pin<Box<dyn Future<Output = Result<R>>>>,
{
    let mut retries = 0;
    loop {
        let (node_id, endpoint, epoch) = cache.resolve_execution_home(namespace_id, workflow_id)
            .ok_or_else(|| anyhow!("no owner for execution home"))?;

        match make_request(&endpoint, epoch).await {
            Ok(result) => return Ok(result),
            Err(e) if let Some(nso) = extract_not_shard_owner(&e) => {
                retries += 1;
                if retries > max_retries {
                    return Err(anyhow!("routing failed after {} retries", max_retries));
                }
                // Recovery option 1: use hint — route directly to hinted owner,
                // bypassing the stale cache entry
                if let Some(hint_node_id) = nso.current_owner_node_id {
                    if let Some(hinted_endpoint) = cache.lookup_node_endpoint(hint_node_id) {
                        match make_request(&hinted_endpoint, nso.current_epoch).await {
                            Ok(result) => return Ok(result),
                            Err(_) => {
                                // Hint failed, fall through to controller refresh
                            }
                        }
                    }
                }
                // Recovery option 2: RefreshBundle from controller
                if let Ok(refresh) = controller_client.refresh_bundle(nso.bundle_id).await {
                    cache.apply_refresh(refresh);
                    continue;
                }
                // Recovery option 3: DSQL lease lookup fallback
                if let Ok(lease) = lease_repo.list_bundle_leases().await {
                    if let Some(bl) = lease.iter().find(|l| l.bundle_id == nso.bundle_id) {
                        if let (Some(owner_str), Some(ep_str)) = (&bl.owner_node_id, &bl.node_endpoint) {
                            // Parse owner as IncarnationId UUID — skip if malformed
                            if let (Ok(node_id), Ok(endpoint)) = (
                                owner_str.parse::<Uuid>().map(IncarnationId),
                                NodeEndpoint::parse(ep_str),
                            ) {
                                let owner = BundleOwner { node_id, epoch: bl.epoch };
                                cache.apply_dsql_fallback(nso.bundle_id, owner, &endpoint);
                                continue;
                            }
                        }
                    }
                }
            }
            Err(e) => return Err(e),
        }
    }
}
```

Edge retry is safe only because `request_dedupe` is persisted atomically with workflow state mutation.

## Data Models

### Controller Configuration

| Field | Type | Default | Description |
|---|---|---|---|
| `controller_addr` | `SocketAddr` | `0.0.0.0:9091` | gRPC listen address |
| `heartbeat_interval` | `Duration` | `5s` | Expected heartbeat interval from runtimes |
| `grace_interval` | `Duration` | `30s` | Time before marking a disconnected node unavailable |
| `snapshot_publish_interval` | `Duration` | `5s` | Minimum interval between snapshot publications |
| `bundle_count` | `u32` | `64` | Total number of lease bundles |
| `partition_count` | `u32` | `1024` | Total number of queue partitions |
| `shard_count` | `u32` | `64` | Total number of shards (== bundle_count for MVP) |
| `hash_version` | `u32` | `1` | Hash algorithm version for placement config |

The controller's `dsql_connection_rate_budget`, `dsql_connection_capacity_budget`, `budget_interval_secs` and `membership.budget_directive_validity_secs` are accepted and ignored, with one warning each (Req 9.3).

### Edge Routing Configuration

| Field | Type | Default | Description |
|---|---|---|---|
| `controller_endpoint` | `String` | `controller:9091` | Controller gRPC endpoint |
| `max_not_shard_owner_retries` | `u32` | `3` | Max retries on NotShardOwner |
| `staleness_warning_threshold` | `Duration` | `60s` | Log warning when cache is this old |

### Runtime Membership Configuration

| Field | Type | Default | Description |
|---|---|---|---|
| `controller_endpoint` | `String` | `controller:9091` | Controller gRPC endpoint |
| `heartbeat_interval` | `Duration` | `5s` | Heartbeat send interval |
| `reconnect_backoff_base` | `Duration` | `1s` | Base backoff for reconnection |
| `reconnect_backoff_max` | `Duration` | `30s` | Max backoff for reconnection |

### DSQL Tables

#### Shard Lease (updated in-place in V002)

The `shard_lease` table is updated in-place (schema version 1 convention) to make `owner` nullable and add `node_endpoint`. The two columns of the mark, `held_until` and `data_version`, came later, each with a migration of its own ([online-upgrades](../online-upgrades/design.md)):

```sql
CREATE TABLE IF NOT EXISTS shard_lease (
    shard_id        UUID        NOT NULL,
    owner           TEXT,
    epoch           BIGINT      NOT NULL,
    lease_expiry    TIMESTAMPTZ NOT NULL,
    node_endpoint   TEXT,
    PRIMARY KEY (shard_id)
);
```

`owner` is nullable because a 0.9.x node, and the autoscaler with its leader lease, releases by setting it to `NULL`. Any other release writes the all-zero UUID, which a 0.9.x node doesn't take for a free lease. `node_endpoint` stores the runtime's `host:port` so controllers can source endpoints from DSQL lease rows rather than membership streams.

#### Generation Counter

```sql
-- V043: CREATE TABLE
CREATE TABLE IF NOT EXISTS routing_generation (
    id          integer PRIMARY KEY,
    generation  bigint NOT NULL DEFAULT 0,
    updated_at  timestamptz NOT NULL DEFAULT now()
);

-- V044: Seed singleton row
INSERT INTO routing_generation (id, generation, updated_at)
VALUES (1, 0, now())
ON CONFLICT (id) DO NOTHING;
```

The singleton row with `id = 1` must exist for `SELECT ... WHERE id = 1` and CAS updates to work. The seed migration ensures this on a fresh schema.

#### Connection Budget Allocation

```sql
-- V045: CREATE TABLE
CREATE TABLE IF NOT EXISTS budget_allocation (
    id              integer PRIMARY KEY,
    version         bigint NOT NULL DEFAULT 0,
    allocator_id    uuid,
    allocated_at    timestamptz,
    rate_budget     double precision NOT NULL DEFAULT 100.0,
    capacity_budget bigint NOT NULL DEFAULT 10000
);

-- V046: Seed singleton row
INSERT INTO budget_allocation (id, version, rate_budget, capacity_budget)
VALUES (1, 0, 100.0, 10000)
ON CONFLICT (id) DO NOTHING;
```

The table stays in the forward-only schema, and nothing reads or writes it (Req 4.3a.2).

Each table is created by a dedicated migration file, with a separate seed file (one SQL statement per file per DSQL convention — 4 files total).


## Safety Analysis and Known Limitations

This section documents the safety properties the design relies on, the failure modes it tolerates, and the gaps that remain. This analysis is intended to inform a future TLA+ model.

### Why active-active controllers are safe

All controllers read the same DSQL lease rows and compute the routes to owned bundles deterministically from that state. An owner's endpoint is sourced from the `node_endpoint` column on its `shard_lease` row, so any controller reading the same lease rows produces the same owners with the same endpoints. Only for a bundle between owners can two controllers differ, because each may have sent its own offer:

- **No split-brain risk from dual computation:** A route confers nothing. If two controllers name different nodes, or read at slightly different times, a call that reaches the wrong node is refused there and follows the hint or a refresh.
- **Subscriptions count for themselves:** Each controller numbers the updates of each subscription from its snapshot on, so no controller waits for another one before it publishes. A controller whose reads of the store fail ends its subscriptions, and the subscribers connect to another controller or keep their last routes.
- **CAS failure is benign:** A controller that loses the CAS race on the persisted generation goes on from the one that won. Only controllers of 0.9.x number their snapshots by it.
- **No connection allocation:** Controllers allocate no DSQL connections. Nodes share the cluster's connections through the fleet's connection ledger, whose conditional writes keep the fleet within the cluster's limit.

**Compared to leader election:** The previous design used a DSQL time-based lease for leader election, which had a stale-leader window where two controllers could both believe they were leader. Active-active eliminates this failure mode entirely — there is no leader, so there is no stale leader.

### Bundle lease fencing — the real correctness boundary

Bundle leases in DSQL are the authoritative fence for workflow commits. The safety argument:

1. Owner acquires bundle lease with epoch N.
2. Owner commits transitions checking `epoch == N` in the same DSQL transaction.
3. If the lease expires and another node acquires with epoch N+1, the old owner's commits fail because `epoch != N+1`.

**This works if and only if** the old owner's in-flight transaction completes (commit or abort) before the new owner's first commit succeeds. DSQL's OCC with Repeatable Read should guarantee this — a transaction that read epoch N will conflict with a concurrent write that changed epoch to N+1. The `SELECT epoch ... FOR UPDATE` in `commit_transition` should ensure this.

**Execution-home bundle in commit fencing:** The edge routes by `execution_home_bundle(namespace_id, workflow_id)` which hashes the canonical execution key. The runtime's `commit_transition` must accept the execution-home `BundleId` from the edge request and fence against that bundle's epoch — not derive the bundle from `run_key` (which includes `run_id` and produces a different hash via `shard_for`). This ensures the commit fence matches the routing path.

**Internal commits (non-edge-routed):** Workflow task completions, activity completions, timer firings, scanner-driven transitions, and recovery replays are not directly edge-routed. For these, the runtime derives the execution-home `BundleId` from the loaded run's `(namespace_id, workflow_id)` using `execution_home_bundle`. The `ShardOwner` validates the derived bundle matches a locally-owned bundle before committing. This is safe because the runtime only processes runs for bundles it owns.

**Epoch in routing entries provides fast-fail:** The edge includes `observed_bundle_epoch` in requests. The runtime checks this against its local epoch before attempting a DSQL transaction. This avoids wasting a DSQL round-trip on requests that are already known to be stale.

**Gap for TLA+ verification:** What happens if the old owner's transaction started before the epoch change but attempts to commit after? DSQL's OCC should reject it (SQLSTATE 40001 serialization conflict), but this depends on DSQL treating the epoch read as part of the transaction's read set. The `SELECT epoch ... FOR UPDATE` in `commit_transition` should ensure this, but it has not been formally verified.

**Recommended TLA+ model scope:** Model the epoch-fenced commit protocol with two concurrent owners, one stale. Verify that no two successful commits for the same bundle can occur at different epochs without a serialization conflict between them.

### Desired vs actual placement safety

The desired-vs-actual split ensures that nothing a controller computes makes a node the owner of a bundle:

1. Controller computes desired placement and sends directives to runtimes.
2. Runtimes attempt to acquire leases in DSQL (may fail due to CAS conflict).
3. Controller reads actual lease state from DSQL.
4. Controller publishes a snapshot with the actual owner of each owned bundle, and the next owner of each bundle between owners.

**Key invariant:** Only a committed lease row makes a node an owner. For an owned bundle, the RoutingSnapshot is a lagging view of DSQL truth. For a bundle between owners, it is a hint that can run ahead of the take, and the named node refuses calls until its lease is committed. Both kinds of wrong route are repaired by NotShardOwner.

### DSQL connections during controller coordination

The controller takes no part in DSQL connections, so a controller outage, or controllers racing, changes no node's connections. Each node holds its fair share of the cluster's connections through the fleet's connection ledger, and demand moves spare connections to the nodes that need them ([dsql-healthy-connections](../dsql-healthy-connections/design.md)).

### Two-phase drain safety

The two-phase drain protocol moves bundles away from the node without its work being lost:

1. Node marked DRAINING → the controller sends the `DrainDirective`, stops placing bundles on the node, and routing stops sending it new work.
2. Runtime relinquishes bundles with epoch-checked CAS, without waiting for in-flight work: a transition still in flight for a relinquished bundle is rejected at commit by the epoch fence, and the successor's recovery sweep rebuilds anything not committed.
3. New owner acquires bundle in DSQL with new epoch.
4. Controller observes new ownership in DSQL → publishes updated snapshot.
5. The runtime re-evaluates `SAFE_TO_TERMINATE` on every heartbeat from live counters; the autoscaler reads that verdict through `DescribeNodeDrain` and clears scale-in protection only on it.

**Key invariant:** A new owner that a route names before its lease is committed serves nothing for the bundle. It refuses the call, and the caller's edge tries again within the call's own time.

### Execution-home correctness

The previous design had a correctness bug: Start routed by queue partition (producing one bundle) while Signal routed by run_key (producing a different bundle). This meant Start and Signal for the same workflow identity could route to different runtime nodes.

**Fix:** All operations (Start, Signal, Query, Update, Cancel) now route by execution-home derived from `hash(namespace_id, workflow_id) -> bundle_id`. Queue partition is used only for task dispatch after the execution exists.

### Summary of safety properties

| Property | Mechanism | Confidence | Notes |
|---|---|---|---|
| No leader election needed | Active-active with CAS generation | High | Eliminates stale-leader window entirely |
| At most one bundle owner can commit | DSQL epoch fence in same transaction | High | Depends on DSQL OCC detecting epoch read conflicts |
| A subscriber applies updates in order | Each subscription numbers its own updates from its snapshot on | High | A gap makes the subscriber ask for a new snapshot |
| An owned bundle is routed to its actual owner | Controller reads DSQL leases, not desired state | High | Only a bundle between owners is routed to its next owner, which refuses calls until it holds the lease |
| Stale routing is recoverable | NotShardOwner + hint + controller refresh + DSQL fallback | High | Multiple recovery paths; request_dedupe ensures retry safety |
| Controller unavailability does not affect correctness | DSQL leases + cached routing | High | Only rebalance pauses; no node's DSQL connections change |
| Start and Signal route to same execution-home | Both use hash(namespace_id, workflow_id) | High | Correctness fix from previous design |
| Commit fencing matches routing path | commit_transition accepts execution-home BundleId from edge | High | Prevents mismatch between routing hash and fencing hash |
| Owners' endpoints are deterministic across controllers | Sourced from shard_lease.node_endpoint in DSQL | High | All controllers reading same lease rows produce the same owners and endpoints |
| Drain does not lose in-flight work | Epoch fence rejects commits for relinquished bundles; successor sweep rebuilds; termination gated on the node's own SAFE_TO_TERMINATE via DescribeNodeDrain | High | A successor that is named early refuses calls until DSQL confirms its lease |

### Candidates for TLA+ verification

1. **Epoch-fenced commit protocol** — two concurrent owners, one stale, verify no dual-commit.
2. **Bundle lease acquire/renew/expire lifecycle** — verify epoch monotonicity and single-owner invariant.
3. **Persisted generation with CAS** — verify no regression across multiple active controllers.
4. **Two-phase drain** — verify that a node named before its take never serves the bundle.

---

## Controller Binary Entry Point (`apps/tokeira-controller/`)

### Purpose

The controller binary is a thin process wrapper around the `crates/tokeira-controller/` library. It owns process lifecycle (config loading, signal handling, metrics endpoint) but delegates all placement logic to the library crate. The binary is the deployable unit — the library crate is the testable unit.

### Startup Sequence

```text
1. Parse CLI args (--config path, defaults to controller.toml)
2. Load ControllerConfig from TOML file
3. Install tracing (structured logging, RUST_LOG env filter)
4. Validate config (dsql_endpoint must be non-empty — fail fast with clear error)
5. Construct DSQL connection:
   a. Build DsqlAuthConfig from dsql_endpoint + dsql_region
   b. Create SQLx pool with IAM token refresh
   c. Wrap as DsqlStore implementing LeaseRepository + ControlRepository
6. Start Prometheus metrics endpoint (metrics_addr, default 0.0.0.0:9090)
7. Construct library components:
   a. GenerationManager(Arc<dyn ControlRepository>)
   b. LiveMembership(grace_interval from config)
   c. PlacementEngine(placement_config from config)
8. Start gRPC server (grpc_listen_addr, default 0.0.0.0:7240):
   a. PlacementController service (RuntimeMembership, SubscribeRouting, RefreshBundle, NominateScaleInCandidates, MarkNodeDraining, DescribeNodeDrain)
   b. gRPC health service for ECS health checks
9. Spawn placement loop (tokio::spawn):
   a. Every placement_interval_secs, and sooner when a place becomes free: read lease rows → compute desired placement → send directives → publish routes to subscribers
   b. Beside it, at most every 5 s: advance the persisted generation (CAS)
10. Await shutdown signal (SIGTERM / ctrl-c via tokio::signal)
11. Graceful drain:
    a. Cancel the placement loop
    b. Stop accepting new gRPC connections
    c. Allow in-flight RPCs to complete (with timeout)
    d. Close all membership streams
    e. Exit
```

### Configuration Model

```rust
/// Controller process configuration.
/// Lives in apps/tokeira-controller/ (not in the library crate).
/// The library crate's ControllerConfig covers placement parameters;
/// this struct adds process-level concerns (DSQL connection, listen addresses).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ControllerProcessConfig {
    /// DSQL cluster endpoint for lease and control table access.
    /// Required — controller cannot operate without DSQL.
    pub dsql_endpoint: String,
    /// AWS region for DSQL IAM auth.
    #[serde(default = "default_region")]
    pub dsql_region: String,  // "us-east-1"
    /// gRPC listen address for the PlacementController service.
    #[serde(default = "default_grpc_addr")]
    pub grpc_listen_addr: String,  // "0.0.0.0:7240"
    /// Prometheus metrics listen address.
    #[serde(default = "default_metrics_addr")]
    pub metrics_addr: String,  // "0.0.0.0:9090"
    /// How often the placement loop scans lease state and publishes snapshots.
    #[serde(default = "default_placement_interval")]
    pub placement_interval_secs: u64,  // 5
    /// Retired: accepted and ignored with a warning (Req 9.3).
    #[serde(default)]
    pub budget_interval_secs: Option<u64>,
    /// Cluster name for metrics labels.
    pub cluster_name: String,
    /// Retired: accepted and ignored with a warning (Req 9.3).
    #[serde(default)]
    pub dsql_connection_rate_budget: Option<f64>,
    /// Retired: accepted and ignored with a warning (Req 9.3).
    #[serde(default)]
    pub dsql_connection_capacity_budget: Option<u64>,
    /// Placement parameters (bundle_count, partition_count, shard_count, hash_version).
    /// Embedded from the library crate's PlacementConfig.
    #[serde(default)]
    pub placement: PlacementConfigToml,
    /// Membership parameters (heartbeat_interval, grace_interval).
    #[serde(default)]
    pub membership: MembershipConfigToml,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PlacementConfigToml {
    #[serde(default = "default_bundle_count")]
    pub bundle_count: u32,  // 64
    #[serde(default = "default_partition_count")]
    pub partition_count: u32,  // 1024
    #[serde(default = "default_shard_count")]
    pub shard_count: u32,  // 64
    #[serde(default = "default_hash_version")]
    pub hash_version: u32,  // 1
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MembershipConfigToml {
    /// Expected heartbeat interval from runtimes (seconds).
    #[serde(default = "default_heartbeat_interval")]
    pub heartbeat_interval_secs: u64,  // 5
    /// Grace period before marking a disconnected node unavailable (seconds).
    #[serde(default = "default_grace_interval")]
    pub grace_interval_secs: u64,  // 30
    /// Minimum interval between snapshot publications (seconds).
    #[serde(default = "default_snapshot_publish_interval")]
    pub snapshot_publish_interval_secs: u64,  // 5
    /// Retired: accepted and ignored with a warning (Req 9.3).
    #[serde(default)]
    pub budget_directive_validity_secs: Option<u64>,
}
```

### Example `controller.toml`

```toml
dsql_endpoint = "your-cluster.dsql.us-east-1.on.aws"
dsql_region = "us-east-1"
cluster_name = "tokeira-prod"

# Optional overrides (all have sensible defaults)
# grpc_listen_addr = "0.0.0.0:7240"
# metrics_addr = "0.0.0.0:9090"
# placement_interval_secs = 5

# [placement]
# bundle_count = 64
# partition_count = 1024
# shard_count = 64
# hash_version = 1

# [membership]
# heartbeat_interval_secs = 5
# grace_interval_secs = 30
# snapshot_publish_interval_secs = 5
```

### Relationship to Library Crate

The binary imports from `tokeira-controller`:
- `PlacementControllerService` — the tonic gRPC service implementation
- `LiveMembership` — tracks connected runtime nodes
- `PlacementControllerState` — reads the store, computes desired placement and publishes the routes
- `GenerationManager` — the CAS-based generation that controllers of 0.9.x number their snapshots by
- `DrainCoordinator` — two-phase drain coordination
- `ControllerConfig` — library-level configuration (placement parameters, intervals)

The binary does NOT contain placement logic — it only:
1. Parses CLI args and loads TOML config
2. Constructs the DSQL connection (process-level concern)
3. Wires library components together
4. Owns the tokio runtime and signal handling
5. Exposes the metrics endpoint

### Placement Loop Detail

```rust
async fn run_placement_loop(
    state: PlacementControllerState,
    interval: Duration,
    cancel: CancellationToken,
) {
    loop {
        // Wait for the next tick, or for a place that a finished recovery freed.
        let tick = tokio::select! {
            _ = cancel.cancelled() => break,
            _ = sleep_until(next) => true,
            _ = state.place_returned() => false,
        };

        // One pass: read the lease rows and the rows about the nodes, compute
        // desired placement, send the directives, publish the routes. A failed
        // read is logged, and subscribers keep the last routes.
        let result = publish_pass(tick, /* … */).await;

        // The persisted generation is advanced beside the loop, at most every
        // 5 seconds. No route waits for it, and a failure is only logged.
        if tick && result.is_ok() && no_update_under_way {
            spawn(state.update_generation(next));
        }
    }
}
```

### Deployment

- Runs as an ECS REPLICA service (1-3 instances, `cp-control` capacity provider)
- Active-active: all instances run independently, and each numbers the updates of its own subscriptions
- No leader election needed (unlike the autoscaler which uses a shard lease)
- Health check: gRPC health service (`grpc.health.v1.Health`) for ECS health monitoring
- Resource requirements: minimal (no workflow execution, no history storage) — 0.5 vCPU, 1 GiB RAM per instance
- The controller's own DSQL connection pool is small (5-10 connections) since it only reads lease rows, keeps one small row for each node, and performs CAS updates on singleton rows

### Metrics Exposed

The controller binary exposes the following Prometheus metrics on the metrics endpoint:

| Metric | Type | Labels | Description |
|--------|------|--------|-------------|
| `tokeira_controller_placement_loop_duration_seconds` | Histogram | — | Time of one placement pass |
| `tokeira_controller_generation_cas_total` | Counter | `outcome={success,conflict,error}` | Attempts to advance the persisted generation |
| `tokeira_controller_routing_snapshot_size` | Gauge | — | Bundles in the published routing table |
| `tokeira_controller_bundle_ownership_churn_total` | Counter | — | Bundles whose route was new or different in a published table |
| `tokeira_controller_drain_active_nodes` | Gauge | — | Nodes that are draining now, without those that have gone silent |
| `tokeira_controller_membership_nodes_total` | Gauge | — | Nodes in the controller's membership |
| `tokeira_store_upgrade_shard_count` | Gauge | — | Shards of the store |
| `tokeira_store_upgrade_moved_shard_count` | Gauge | — | Shards that the current release has taken over |
| `tokeira_store_upgrade_is_finished` | Gauge | — | 1 once the store's upgrade has ended, otherwise 0 |

Each controller reports the same totals of the store in the last three. They must not be added up across controllers.

---

## Correctness Properties

### Property 1: Deterministic queue partition mapping

*For any* placement key and partition count > 0, `queue_partition_for(key, count)` SHALL always produce the same `QueuePartition`, and the result SHALL be in the range `[0, count)`.

**Validates: Requirements 6.1.1, 6.1.3, 6.1.4**

### Property 2: Deterministic bundle-for-partition mapping

*For any* `QueuePartition` and bundle count > 0, `bundle_for_partition(partition, count)` SHALL always produce the same `BundleId`, and the result SHALL be in the range `[0, count)`.

**Validates: Requirements 3.3.1, 3.3.2, 3.3.4**

### Property 3: Routing snapshot delta round-trip with base_generation validation

*For any* `RoutingSnapshot` S and `RoutingDelta` D where `D.base_generation == S.generation`, applying D to S SHALL succeed and produce a snapshot with `generation == D.generation`. If `D.base_generation != S.generation`, `apply_delta` SHALL return `Err`.

**Validates: Requirements 4.2.4, 7.2.7**

### Property 4: Routing snapshot generation monotonicity

*For any* sequence of successfully applied `RoutingDelta` applications, the `GenerationCounter` of the resulting snapshot SHALL be strictly greater than the generation of the previous snapshot.

**Validates: Requirements 4.1.3, 4.3.1**

### Property 5: Bundle ownership consistency

*For any* set of `BundleLease` rows where each bundle has at most one owner, the published `RoutingSnapshot` SHALL map each bundle to at most one `BundleOwner`. For a held lease, that owner's `node_id` and `epoch` match the lease row. For a free or lapsed one, the epoch matches the row and the node is the next owner.

**Validates: Requirements 4.1.1, 4.1.7**

### Property 6: Queue partition uniform distribution

*For any* set of N random placement keys and partition count P, the distribution of `queue_partition_for` results across partitions SHALL have a chi-squared statistic below the critical value for uniform distribution at the 99% confidence level (for sufficiently large N). The chi-squared test SHALL be deterministically seeded.

**Validates: Requirements 6.1.4**

### Property 7: Execution-home consistency for Start and Signal

*For any* `(namespace_id, workflow_id)` pair and bundle count, `execution_home_bundle(namespace_id, workflow_id, bundle_count)` SHALL produce the same `BundleId` regardless of which operation (Start, Signal, Query, Update, Cancel) is being routed. This validates that the Start flow and Signal flow resolve to the same execution-home.

**Validates: Requirements 5.1.3, 5.1.4, 6.3.1, 6.3.2**

### Property 8: A connection budget directive changes nothing

*For any* sequence of `ConnectionBudgetDirective`s, whether decoded as owned messages or as views, the runtime's heartbeat, drain state, owned shards and held leases SHALL be what they would be without them. This is Property 2 of [dsql-healthy-connections](../dsql-healthy-connections/design.md), whose test covers it.

**Validates: Requirements 9.2.1**

### Property 9: Polls end when their queue has moved, and only then

*For any* sequence of routes, a poll without a task SHALL end empty because of them only if they name another node as its queue's home and also did so half a second earlier. It SHALL have ended when they have named another node for half a second without a break.

**Validates: Requirements 6.2.4, 6.2.5**

## Error Handling

### Active-Active Controller Coordination Failures

- If DSQL is unreachable, the controller tries again at its next pass. It publishes no routes from a failed read, and it ends its routing subscriptions once its last good read is several intervals old, so that a subscriber can try another controller. The subscriber keeps its last routes meanwhile.
- If the CAS generation advance fails (another controller advanced first), the controller goes on from the generation that won.
- Multiple controllers racing to advance the generation is safe — CAS ensures exactly one succeeds per increment, and no snapshot waits for it.

### Membership Stream Failures

- Runtime sends `RuntimeRegistration` as the first message on reconnect.
- Runtime reconnects with exponential backoff (1s base, 30s max).
- Controller uses grace interval before marking node unavailable.
- Stream drops do NOT revoke bundle ownership — only DSQL lease expiry does that.

### Routing Cache Failures

- If the controller subscription drops, the edge continues with its last-known snapshot via `ArcSwap`.
- NotShardOwner errors trigger multi-path recovery: hint routing, controller refresh, DSQL fallback.
- After max retries, the edge returns a transient error to the caller.

### Bundle Relinquish Failures

- If relinquish fails due to epoch mismatch, the bundle was already transferred — the runtime treats this as success.
- If relinquish fails due to DSQL unavailability, the runtime retries. The bundle will eventually expire if the runtime crashes.
- Relinquish uses epoch-checked CAS to prevent race conditions during drain.

## Testing Strategy

### Property-Based Tests

| Property | Test Location | Generator Strategy |
|---|---|---|
| Property 1: Queue partition determinism | `tokeira-types/src/routing.rs` | Generate random byte slices and partition counts 1..4096. Assert same input -> same output, result in range. |
| Property 2: Bundle-for-partition determinism | `tokeira-types/src/routing.rs` | Generate random QueuePartition values and bundle counts 1..256. Assert same input -> same output, result in range. |
| Property 3: Routing snapshot delta round-trip | `tokeira-types/src/routing.rs` | Generate random snapshots and deltas with matching base_generation. Apply delta, verify entries match. Generate mismatched base_generation, verify Err. |
| Property 4: Generation monotonicity | `tokeira-types/src/routing.rs` | Generate sequences of deltas with increasing generations and correct base_generation chaining. Apply in order, verify generation always increases. |
| Property 5: Bundle ownership consistency | `tokeira-controller/src/connect_service/tests/upgrades/` | Run controllers against stores with held, released and lapsed leases. Verify that each bundle has one route, with the owner and epoch of a held lease's row, and the next owner of a bundle between owners. |
| Property 6: Queue partition distribution | `tokeira-types/src/routing.rs` | Generate 10,000 random keys with deterministic seed, compute partitions, chi-squared test for uniformity. |
| Property 7: Execution-home consistency | `tokeira-types/src/routing.rs` | Generate random (namespace_id, workflow_id) pairs, verify execution_home_bundle produces same result for same input. |
| Property 8: A budget directive changes nothing | `tokeira-runtime/src/membership.rs` | Generate sequences of owned and view-decoded directives; verify the heartbeat, drain state, owned shards and leases are unchanged. |
| Property 9: Polls end when their queue has moved | `tokeira-edge/src/routing.rs` | Generate owners (this node, another, none) and the times between them on a paused clock. Check who owned the queue when the router's future ended and half a second before, and that it never outlasts half a second of another owner. |

### Unit Tests

- **Active-active coordination:** Verify CAS generation advance succeeds for one controller, fails for concurrent. Verify re-read and retry.
- **Membership tracking:** Verify node registration, heartbeat update, grace-period transitions, drain state. Verify NodeReachability transitions.
- **Routing snapshot:** Verify full snapshot construction from leases with epoch. Verify delta application with base_generation validation. Verify generation advancement. Verify on-demand queue-home derivation via `resolve_queue_home`.
- **Routing cache:** Verify ArcSwap-based lookup returns correct endpoint with epoch. Verify execution-home resolution for Start and Signal produces same result. Verify stale cache still serves.
- **NotShardOwner retry:** Verify hint-based routing. Verify controller refresh fallback. Verify DSQL fallback. Verify max retries.
- **Two-phase drain:** Verify the served `MarkNodeDraining` delivers the `DrainDirective` and `DescribeNodeDrain` follows the heartbeat. Verify a reopened stream of a draining node receives the drain again. Verify SAFE_TO_TERMINATE is held until the in-flight counters clear. Verify epoch-checked CAS relinquish and that work routed after relinquish is refused.
- **Bundle relinquish:** Verify epoch validation. Verify epoch advancement on success.
- **Retired budget settings:** Verify each of the four retired controller keys loads, changes nothing, and logs one warning.

### Integration Tests

- **End-to-end routing:** Start controller + 2 runtimes + 1 edge. Verify edge routes Start and Signal for same workflow_id to same runtime. Kill one runtime, verify edge recovers via NotShardOwner with hints.
- **Active-active controllers:** Start 2 controllers. Verify both can serve routing snapshots, and that each subscription's updates are numbered from its own snapshot on.
- **Two-phase drain:** Mark a runtime as draining. Verify routing moves first, then ownership relinquished, then SAFE_TO_TERMINATE reported.
