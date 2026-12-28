//! The routing client of Tokeira 0.9.1, copied so that a test can run it against
//! this release's placement controller.
//!
//! The original is `crates/tokeira-edge/src/routing_cache.rs` at the tag
//! `v0.9.1`, without its tests:
//!
//! ```text
//! git show v0.9.1:crates/tokeira-edge/src/routing_cache.rs
//! ```
//!
//! It is a copy, not a model, because what counts is what those nodes do and not
//! what they were meant to do. Don't improve it. Changed are only these places:
//!
//! - `ArcSwap` is a small stand-in at the end of this file, a lock around an
//!   `Arc`, because this crate doesn't depend on `arc-swap`. The clients never
//!   write from two tasks at once, so the lock changes nothing for them.
//! - `RoutingError` and `PlacementConfigurationMismatch` have their `Display`,
//!   `Error` and `From` written out, because this crate doesn't depend on
//!   `thiserror`. The texts are the same.
//! - `apply_refresh_response` is public. 0.9.1 can only dial for a refresh, so a
//!   test without sockets makes the call itself and hands over the answer.
//!
//! The messages are this release's. It only added fields to them.

// Copied whole, so parts of it have no caller here, and what was public in its
// crate still says so. Clippy takes a public function's count of arguments for
// settled, but judges a copy that nothing outside this test can reach.
#![allow(dead_code, unreachable_pub, clippy::too_many_arguments)]

use std::{
    future::Future,
    sync::{Arc, RwLock},
};

use anyhow::{Result, anyhow};
use connectrpc::client::ClientTransport;
use tokeira_proto::connect::tokeira::internal::controller::v1::{
    self as pb, PlacementControllerClient, RefreshBundleRequest, RoutingUpdateView,
    SubscribeRoutingRequest, bundle_ownership_entry, node_endpoint_entry,
};
use tokeira_runtime::ControllerConnection;
use tokeira_storage::LeaseRepository;
use tokeira_types::{
    BundleId, BundleOwner, GenerationCounter, IncarnationId, NamespaceId, NodeEndpoint,
    PlacementConfig, QueuePartitionKey, RoutingDelta, RoutingSnapshot, ShardEpoch, ShardId,
    WorkflowId, execution_home_bundle,
};

/// Runtime ownership redirect returned by stale-route handling.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct NotShardOwner {
    pub bundle_id: BundleId,
    pub current_epoch: ShardEpoch,
    pub current_owner_node_id: Option<IncarnationId>,
}

#[derive(Debug)]
pub enum RoutingError {
    NotShardOwner(NotShardOwner),
    Other(anyhow::Error),
}

impl std::fmt::Display for RoutingError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::NotShardOwner(_) => f.write_str("not shard owner"),
            Self::Other(error) => error.fmt(f),
        }
    }
}

impl std::error::Error for RoutingError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::NotShardOwner(_) => None,
            Self::Other(error) => error.source(),
        }
    }
}

impl From<anyhow::Error> for RoutingError {
    fn from(error: anyhow::Error) -> Self {
        Self::Other(error)
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct EdgeRoutingConfig {
    pub controller_endpoint: String,
    pub max_retries: usize,
}

/// Controller placement cannot change a running node's durable hash geometry.
#[derive(Debug)]
pub struct PlacementConfigurationMismatch {
    /// Placement used by the node's runtime and durable state.
    pub node: PlacementConfig,
    /// Placement published by the controller.
    pub controller: PlacementConfig,
}

impl std::fmt::Display for PlacementConfigurationMismatch {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let Self { node, controller } = self;
        write!(
            f,
            "controller placement {controller:?} disagrees with node placement {node:?}; configure identical counts and hash version before starting; automatic repartitioning is not supported"
        )
    }
}

impl std::error::Error for PlacementConfigurationMismatch {}

/// Edge-local cache of controller-published routing state.
#[derive(Debug)]
pub struct RoutingCache {
    snapshot: ArcSwap<RoutingSnapshot>,
    expected_placement: PlacementConfig,
}

impl RoutingCache {
    /// Build a cache with an empty snapshot for the supplied placement config.
    pub fn new(placement_config: PlacementConfig) -> Self {
        Self {
            expected_placement: placement_config,
            snapshot: ArcSwap::from_pointee(RoutingSnapshot::new(placement_config)),
        }
    }

    fn validate_placement(&self, controller: PlacementConfig) -> Result<()> {
        if controller != self.expected_placement {
            return Err(PlacementConfigurationMismatch {
                node: self.expected_placement,
                controller,
            }
            .into());
        }
        Ok(())
    }

    /// Replace the full routing snapshot atomically.
    pub fn replace_snapshot(&self, snapshot: RoutingSnapshot) {
        self.snapshot.store(Arc::new(snapshot));
    }

    /// Return a clone of the current snapshot handle.
    pub fn snapshot(&self) -> Arc<RoutingSnapshot> {
        self.snapshot.load_full()
    }

    /// Resolve the execution-home endpoint and epoch for a workflow identity.
    pub fn resolve_execution_home(
        &self,
        namespace_id: NamespaceId,
        workflow_id: &WorkflowId,
    ) -> Option<(IncarnationId, NodeEndpoint, ShardEpoch)> {
        let snapshot = self.snapshot.load();
        let bundle_id = execution_home_bundle(
            namespace_id.0.as_bytes(),
            workflow_id.0.as_bytes(),
            snapshot.placement_config.bundle_count,
        );
        let owner = snapshot.lookup_bundle_owner(bundle_id)?;
        let endpoint = snapshot.lookup_node_endpoint(owner.node_id)?;
        Some((owner.node_id, endpoint.clone(), owner.epoch))
    }

    pub fn resolve_execution_route(
        &self,
        namespace_id: NamespaceId,
        workflow_id: &WorkflowId,
    ) -> Option<RoutedBundle> {
        let snapshot = self.snapshot.load();
        let bundle_id = execution_home_bundle(
            namespace_id.0.as_bytes(),
            workflow_id.0.as_bytes(),
            snapshot.placement_config.bundle_count,
        );
        let owner = snapshot.lookup_bundle_owner(bundle_id)?;
        let endpoint = snapshot.lookup_node_endpoint(owner.node_id)?;
        Some(RoutedBundle {
            bundle_id,
            node_id: owner.node_id,
            endpoint: endpoint.clone(),
            epoch: owner.epoch,
        })
    }

    /// Resolve queue-home endpoint and epoch from a queue partition key.
    pub fn resolve_queue_home(
        &self,
        key: &QueuePartitionKey,
    ) -> Option<(IncarnationId, NodeEndpoint, ShardEpoch)> {
        let snapshot = self.snapshot.load();
        let owner = snapshot.resolve_queue_home(key)?;
        let endpoint = snapshot.lookup_node_endpoint(owner.node_id)?;
        Some((owner.node_id, endpoint.clone(), owner.epoch))
    }

    pub fn resolve_queue_route(&self, key: &QueuePartitionKey) -> Option<RoutedBundle> {
        let snapshot = self.snapshot.load();
        let bundle_id = tokeira_types::bundle_for_partition(
            key.partition,
            snapshot.placement_config.bundle_count,
        );
        let owner = snapshot.lookup_bundle_owner(bundle_id)?;
        let endpoint = snapshot.lookup_node_endpoint(owner.node_id)?;
        Some(RoutedBundle {
            bundle_id,
            node_id: owner.node_id,
            endpoint: endpoint.clone(),
            epoch: owner.epoch,
        })
    }

    /// Remove one bundle owner from the cached snapshot.
    pub fn invalidate_bundle(&self, bundle_id: BundleId) {
        let mut snapshot = (*self.snapshot.load_full()).clone();
        snapshot.execution_bundle_owners.remove(&bundle_id);
        self.snapshot.store(Arc::new(snapshot));
    }

    /// Apply an owner/endpoint pair learned from DSQL fallback.
    pub fn apply_dsql_fallback(
        &self,
        bundle_id: BundleId,
        owner: BundleOwner,
        endpoint: NodeEndpoint,
    ) {
        let mut snapshot = (*self.snapshot.load_full()).clone();
        snapshot.execution_bundle_owners.insert(bundle_id, owner);
        snapshot.node_endpoints.insert(owner.node_id, endpoint);
        self.snapshot.store(Arc::new(snapshot));
    }

    /// Look up an endpoint by incarnation id.
    pub fn lookup_node_endpoint(&self, node_id: IncarnationId) -> Option<NodeEndpoint> {
        self.snapshot.load().lookup_node_endpoint(node_id).cloned()
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RoutedBundle {
    pub bundle_id: BundleId,
    pub node_id: IncarnationId,
    pub endpoint: NodeEndpoint,
    pub epoch: ShardEpoch,
}

// ── Subscription ────────────────────────────────────────────────────────────

/// Connect to the controller and apply the first routing snapshot.
///
/// `connection` is `None` in production, which dials `controller_endpoint`
/// over TCP; see [`ControllerConnection`].
pub async fn subscribe_routing_once(
    cache: Arc<RoutingCache>,
    controller_endpoint: String,
    connection: Option<ControllerConnection>,
) -> Result<()> {
    let config = client_config(&controller_endpoint);
    match connection {
        None => first_routing_snapshot(cache, plaintext_client(config)).await,
        Some(connection) => {
            first_routing_snapshot(cache, PlacementControllerClient::new(connection, config)).await
        }
    }
}

async fn first_routing_snapshot<T>(
    cache: Arc<RoutingCache>,
    client: PlacementControllerClient<T>,
) -> Result<()>
where
    T: ClientTransport,
    T::ResponseBody: Unpin,
    <T::ResponseBody as connectrpc::http_body::Body>::Error: std::fmt::Display,
{
    let mut stream = client
        .subscribe_routing(SubscribeRoutingRequest::default())
        .await
        .map_err(|e| anyhow!("subscribe_routing failed: {e}"))?;
    let update = stream
        .message()
        .await
        .map_err(|e| anyhow!("{e}"))?
        .ok_or_else(|| anyhow!("controller ended routing subscription before initial snapshot"))?;
    anyhow::ensure!(matches!(&update.view().update,
        Some(tokeira_proto::connect::tokeira::internal::controller::v1::__buffa::view::oneof::routing_update::Update::Full(_))),
        "controller must send a full initial routing snapshot");
    apply_routing_update_view(&cache, update.view())
}

/// Long-running subscription loop with reconnect backoff.
///
/// `connection` is `None` in production, which dials the configured endpoint
/// over TCP on every reconnect; see [`ControllerConnection`].
pub async fn run_routing_subscription(
    cache: Arc<RoutingCache>,
    config: EdgeRoutingConfig,
    connection: Option<ControllerConnection>,
    shutdown: tokio_util::sync::CancellationToken,
) -> Result<()> {
    let mut backoff = std::time::Duration::from_secs(1);
    loop {
        if shutdown.is_cancelled() {
            return Ok(());
        }
        let client_config = client_config(&config.controller_endpoint);
        let subscribed = match &connection {
            None => {
                subscribe_until_disconnect(
                    Arc::clone(&cache),
                    plaintext_client(client_config),
                    shutdown.clone(),
                )
                .await
            }
            Some(connection) => {
                subscribe_until_disconnect(
                    Arc::clone(&cache),
                    PlacementControllerClient::new(connection.clone(), client_config),
                    shutdown.clone(),
                )
                .await
            }
        };
        match subscribed {
            Ok(()) => return Ok(()),
            Err(error) if error.is::<PlacementConfigurationMismatch>() => return Err(error),
            Err(error) => {
                tracing::warn!(%error, "routing subscription disconnected; serving stale cache");
            }
        }
        tokio::select! {
            _ = shutdown.cancelled() => return Ok(()),
            _ = tokio::time::sleep(backoff) => {}
        }
        backoff = (backoff * 2).min(std::time::Duration::from_secs(30));
    }
}

async fn subscribe_until_disconnect<T>(
    cache: Arc<RoutingCache>,
    client: PlacementControllerClient<T>,
    shutdown: tokio_util::sync::CancellationToken,
) -> Result<()>
where
    T: ClientTransport,
    T::ResponseBody: Unpin,
    <T::ResponseBody as connectrpc::http_body::Body>::Error: std::fmt::Display,
{
    let mut stream = client
        .subscribe_routing(SubscribeRoutingRequest::default())
        .await
        .map_err(|e| anyhow!("subscribe_routing failed: {e}"))?;
    loop {
        tokio::select! {
            _ = shutdown.cancelled() => return Ok(()),
            msg = stream.message() => {
                let Some(update) = msg.map_err(|e| anyhow!("{e}"))? else {
                    return Err(anyhow!("routing subscription ended"));
                };
                // Zero-copy: read fields directly from the view without allocating.
                apply_routing_update_view(&cache, update.view())?;
            }
        }
    }
}

// ── Refresh ─────────────────────────────────────────────────────────────────

/// Ask the controller for the current owner of a specific bundle.
pub async fn refresh_bundle_from_controller(
    cache: &RoutingCache,
    controller_endpoint: String,
    bundle_id: BundleId,
) -> Result<Option<(NodeEndpoint, ShardEpoch)>, RoutingError> {
    let client = plaintext_client(client_config(&controller_endpoint));
    let response = client
        .refresh_bundle(RefreshBundleRequest {
            bundle_id: bundle_id.0,
            ..Default::default()
        })
        .await
        .map_err(|e| RoutingError::Other(anyhow!("{e}")))?;
    let owned = response.into_owned();
    apply_refresh_response(cache, bundle_id, owned)
}

// ── Retry logic ─────────────────────────────────────────────────────────────

pub async fn route_with_retry<T, F, Fut, R>(
    cache: &RoutingCache,
    leases: &R,
    bundle_id: BundleId,
    initial_endpoint: NodeEndpoint,
    initial_epoch: ShardEpoch,
    max_retries: usize,
    make_request: F,
) -> Result<T, RoutingError>
where
    F: FnMut(NodeEndpoint, ShardEpoch) -> Fut,
    Fut: Future<Output = Result<T, RoutingError>>,
    R: LeaseRepository + ?Sized,
{
    route_with_retry_with_refresh(
        cache,
        leases,
        bundle_id,
        initial_endpoint,
        initial_epoch,
        max_retries,
        make_request,
        |_bundle_id| std::future::ready(Ok(None)),
    )
    .await
}

pub async fn route_with_retry_with_refresh<T, F, Fut, R, C, CFut>(
    cache: &RoutingCache,
    leases: &R,
    bundle_id: BundleId,
    initial_endpoint: NodeEndpoint,
    initial_epoch: ShardEpoch,
    max_retries: usize,
    mut make_request: F,
    mut refresh_bundle: C,
) -> Result<T, RoutingError>
where
    F: FnMut(NodeEndpoint, ShardEpoch) -> Fut,
    Fut: Future<Output = Result<T, RoutingError>>,
    R: LeaseRepository + ?Sized,
    C: FnMut(BundleId) -> CFut,
    CFut: Future<Output = Result<Option<(NodeEndpoint, ShardEpoch)>, RoutingError>>,
{
    let mut endpoint = initial_endpoint;
    let mut epoch = initial_epoch;
    for _attempt in 0..=max_retries {
        match make_request(endpoint.clone(), epoch).await {
            Ok(value) => return Ok(value),
            Err(RoutingError::NotShardOwner(not_owner)) => {
                cache.invalidate_bundle(not_owner.bundle_id);
                let mut latest_not_owner = not_owner;
                if let Some(node_id) = latest_not_owner.current_owner_node_id
                    && let Some(hinted_endpoint) = cache.lookup_node_endpoint(node_id)
                {
                    match make_request(hinted_endpoint, latest_not_owner.current_epoch).await {
                        Ok(value) => return Ok(value),
                        Err(RoutingError::NotShardOwner(next_not_owner)) => {
                            latest_not_owner = next_not_owner;
                            cache.invalidate_bundle(latest_not_owner.bundle_id);
                        }
                        Err(err) => return Err(err),
                    }
                }
                if let Some((refreshed_endpoint, refreshed_epoch)) =
                    refresh_bundle(bundle_id).await?
                {
                    endpoint = refreshed_endpoint;
                    epoch = refreshed_epoch;
                    continue;
                }
                if let Some((fallback_endpoint, fallback_epoch)) =
                    apply_dsql_fallback(cache, leases, bundle_id).await?
                {
                    endpoint = fallback_endpoint;
                    epoch = fallback_epoch;
                    continue;
                }
                return Err(RoutingError::NotShardOwner(latest_not_owner));
            }
            Err(err) => return Err(err),
        }
    }
    Err(RoutingError::Other(anyhow!(
        "routing retry budget exhausted"
    )))
}

// ── Internal helpers ────────────────────────────────────────────────────────

fn client_config(endpoint: &str) -> connectrpc::client::ClientConfig {
    connectrpc::client::ClientConfig::new(
        endpoint.parse().expect("invalid controller endpoint URI"),
    )
}

/// The production controller client. HttpClient handles connection pooling
/// internally.
fn plaintext_client(
    config: connectrpc::client::ClientConfig,
) -> PlacementControllerClient<connectrpc::client::HttpClient> {
    PlacementControllerClient::new(connectrpc::client::HttpClient::plaintext(), config)
}

/// Apply a routing update working directly from the zero-copy view.
/// String fields are borrowed &str from the wire buffer — no allocation.
fn apply_routing_update_view(cache: &RoutingCache, update: &RoutingUpdateView<'_>) -> Result<()> {
    use tokeira_proto::connect::tokeira::internal::controller::v1::__buffa::view::oneof::{
        bundle_ownership_entry::State as BundleState, node_endpoint_entry::State as NodeState,
        routing_update::Update,
    };

    match &update.update {
        Some(Update::Full(full)) => {
            let pc = &full.placement_config;
            let mut snapshot = RoutingSnapshot {
                execution_bundle_owners: Default::default(),
                node_endpoints: Default::default(),
                placement_config: PlacementConfig {
                    shard_count: pc.shard_count,
                    bundle_count: pc.bundle_count,
                    partition_count: pc.partition_count,
                    hash_version: pc.hash_version,
                },
                generation: GenerationCounter(full.generation),
            };
            cache.validate_placement(snapshot.placement_config)?;
            for entry in full.bundles.iter() {
                if let Some(BundleState::Owner(owner)) = &entry.state {
                    snapshot.execution_bundle_owners.insert(
                        ShardId(entry.bundle_id),
                        BundleOwner {
                            node_id: owner.owner_node_id.parse()?,
                            epoch: ShardEpoch(owner.epoch),
                        },
                    );
                }
            }
            for entry in full.nodes.iter() {
                if let Some(NodeState::Endpoint(ep)) = &entry.state {
                    snapshot.node_endpoints.insert(
                        entry.node_id.parse()?,
                        NodeEndpoint {
                            host: ep.host.to_owned(),
                            port: u16::try_from(ep.port)?,
                        },
                    );
                }
            }
            cache.replace_snapshot(snapshot);
            Ok(())
        }
        Some(Update::Delta(delta)) => {
            let mut snapshot = (*cache.snapshot()).clone();
            let mut bundle_updates = Vec::new();
            for entry in delta.bundle_updates.iter() {
                let update = match &entry.state {
                    Some(BundleState::Owner(owner)) => Some(BundleOwner {
                        node_id: owner.owner_node_id.parse()?,
                        epoch: ShardEpoch(owner.epoch),
                    }),
                    _ => None,
                };
                bundle_updates.push((ShardId(entry.bundle_id), update));
            }
            let mut node_updates = Vec::new();
            for entry in delta.node_updates.iter() {
                let update = match &entry.state {
                    Some(NodeState::Endpoint(ep)) => Some(NodeEndpoint {
                        host: ep.host.to_owned(),
                        port: u16::try_from(ep.port)?,
                    }),
                    _ => None,
                };
                node_updates.push((entry.node_id.parse()?, update));
            }
            snapshot.apply_delta(RoutingDelta {
                base_generation: GenerationCounter(delta.base_generation),
                bundle_updates,
                node_updates,
                generation: GenerationCounter(delta.generation),
            })?;
            cache.replace_snapshot(snapshot);
            Ok(())
        }
        None => Ok(()),
    }
}

pub fn apply_refresh_response(
    cache: &RoutingCache,
    bundle_id: BundleId,
    response: pb::RefreshBundleResponse,
) -> Result<Option<(NodeEndpoint, ShardEpoch)>, RoutingError> {
    let bundle = match response.bundle.into_option() {
        Some(b) => b,
        None => return Ok(None),
    };
    if ShardId(bundle.bundle_id) != bundle_id {
        return Err(RoutingError::Other(anyhow!(
            "controller refresh returned bundle {} for requested bundle {}",
            bundle.bundle_id,
            bundle_id.0
        )));
    }
    let Some(bundle_ownership_entry::State::Owner(owner)) = bundle.state else {
        return Ok(None);
    };
    let node_id = owner
        .owner_node_id
        .parse::<IncarnationId>()
        .map_err(|err| RoutingError::Other(anyhow!(err)))?;
    let node = match response.node.into_option() {
        Some(n) => n,
        None => return Ok(None),
    };
    if node.node_id.parse::<IncarnationId>().ok() != Some(node_id) {
        return Err(RoutingError::Other(anyhow!(
            "controller refresh node entry does not match bundle owner"
        )));
    }
    let Some(node_endpoint_entry::State::Endpoint(ep)) = node.state else {
        return Ok(None);
    };
    let endpoint = NodeEndpoint {
        host: ep.host,
        port: u16::try_from(ep.port).map_err(|err| RoutingError::Other(anyhow!(err)))?,
    };
    let epoch = ShardEpoch(owner.epoch);
    cache.apply_dsql_fallback(bundle_id, BundleOwner { node_id, epoch }, endpoint.clone());
    Ok(Some((endpoint, epoch)))
}

async fn apply_dsql_fallback<R>(
    cache: &RoutingCache,
    leases: &R,
    bundle_id: BundleId,
) -> Result<Option<(NodeEndpoint, ShardEpoch)>, RoutingError>
where
    R: LeaseRepository + ?Sized,
{
    let leases = leases
        .list_bundle_leases()
        .await
        .map_err(|err| RoutingError::Other(anyhow!(err)))?;
    let Some(lease) = leases
        .into_iter()
        .find(|lease| lease.bundle_id == bundle_id)
    else {
        return Ok(None);
    };
    let Some(owner) = lease.owner_node_id.as_deref() else {
        return Ok(None);
    };
    let Some(endpoint) = lease.node_endpoint.as_deref() else {
        return Ok(None);
    };
    let node_id = owner
        .parse::<IncarnationId>()
        .map_err(|err| RoutingError::Other(anyhow!(err)))?;
    let endpoint = endpoint
        .parse::<NodeEndpoint>()
        .map_err(|err| RoutingError::Other(anyhow!(err)))?;
    cache.apply_dsql_fallback(
        bundle_id,
        BundleOwner {
            node_id,
            epoch: lease.epoch,
        },
        endpoint.clone(),
    );
    Ok(Some((endpoint, lease.epoch)))
}

/// Not of 0.9.1: what this file uses of the `arc-swap` crate.
#[derive(Debug)]
struct ArcSwap<T>(RwLock<Arc<T>>);

impl<T> ArcSwap<T> {
    fn from_pointee(value: T) -> Self {
        Self(RwLock::new(Arc::new(value)))
    }

    fn store(&self, value: Arc<T>) {
        *self.0.write().expect("routes lock poisoned") = value;
    }

    fn load(&self) -> Arc<T> {
        Arc::clone(&self.0.read().expect("routes lock poisoned"))
    }

    fn load_full(&self) -> Arc<T> {
        self.load()
    }
}
