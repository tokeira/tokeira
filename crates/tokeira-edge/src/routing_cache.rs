//! Lock-free routing snapshot cache used by edge request dispatch.
//!
//! Uses connect-rust client for controller communication (SubscribeRouting,
//! RefreshBundle). Zero-copy views on the response path avoid allocation
//! for routing snapshot decode.

use std::{future::Future, sync::Arc, time::Duration};

use anyhow::{Result, anyhow};
use arc_swap::ArcSwap;
use connectrpc::client::ClientTransport;
use thiserror::Error;
use tokeira_proto::connect::tokeira::internal::controller::v1::{
    self as pb,
    __buffa::view::oneof::{
        bundle_ownership_entry::State as BundleState, node_endpoint_entry::State as NodeState,
        routing_update::Update,
    },
    PlacementControllerClient, RefreshBundleRequest, RoutingUpdateView, SubscribeRoutingRequest,
    bundle_ownership_entry, node_endpoint_entry,
};
use tokeira_runtime::{ControllerConnection, controller_connection_builder};
use tokeira_storage::LeaseRepository;
use tokeira_types::{
    BundleId, BundleOwner, GenerationCounter, IncarnationId, NamespaceId, NodeEndpoint,
    PlacementConfig, QueuePartitionKey, RoutingDelta, RoutingSnapshot, ShardEpoch, ShardId,
    WorkflowId, execution_home_bundle,
};
use tokio::time::Instant;

/// Runtime ownership redirect returned by stale-route handling.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct NotShardOwner {
    pub bundle_id: BundleId,
    pub current_epoch: ShardEpoch,
    pub current_owner_node_id: Option<IncarnationId>,
}

#[derive(Debug, Error)]
pub enum RoutingError {
    #[error("not shard owner")]
    NotShardOwner(NotShardOwner),
    #[error(transparent)]
    Other(#[from] anyhow::Error),
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct EdgeRoutingConfig {
    pub controller_endpoint: String,
    pub max_retries: usize,
}

/// Controller placement cannot change a running node's durable hash geometry.
#[derive(Debug, thiserror::Error)]
#[error(
    "controller placement {controller:?} disagrees with node placement {node:?}; configure identical counts and hash version before starting; automatic repartitioning is not supported"
)]
pub struct PlacementConfigurationMismatch {
    /// Placement used by the node's runtime and durable state.
    pub node: PlacementConfig,
    /// Placement published by the controller.
    pub controller: PlacementConfig,
}

/// Edge-local cache of controller-published routing state.
#[derive(Debug)]
pub struct RoutingCache {
    snapshot: ArcSwap<RoutingSnapshot>,
    expected_placement: PlacementConfig,
    // Says only that the snapshot is another one. Whoever wakes reads the newest
    // snapshot, so several changes at once need no more than one look.
    changes: tokio::sync::watch::Sender<()>,
}

impl RoutingCache {
    /// Build a cache with an empty snapshot for the supplied placement config.
    pub fn new(placement_config: PlacementConfig) -> Self {
        Self {
            expected_placement: placement_config,
            snapshot: ArcSwap::from_pointee(RoutingSnapshot::new(placement_config)),
            changes: tokio::sync::watch::channel(()).0,
        }
    }

    // Every change of the snapshot goes through here or through `publish_over`, so that
    // none escapes a watcher.
    fn publish(&self, snapshot: RoutingSnapshot) {
        self.snapshot.store(Arc::new(snapshot));
        self.changes.send_replace(());
    }

    // Put `snapshot` in the place of `current`. If another change came first, this one
    // isn't made, and the error is the snapshot that is there now.
    fn publish_over(
        &self,
        current: &Arc<RoutingSnapshot>,
        snapshot: RoutingSnapshot,
    ) -> Result<(), Arc<RoutingSnapshot>> {
        let prior = self.snapshot.compare_and_swap(current, Arc::new(snapshot));
        if !Arc::ptr_eq(current, &prior) {
            return Err(Arc::clone(&prior));
        }
        self.changes.send_replace(());
        Ok(())
    }

    /// Wait for changes of the snapshot from now on.
    pub(crate) fn changes(&self) -> tokio::sync::watch::Receiver<()> {
        self.changes.subscribe()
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
        self.publish(snapshot);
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
        self.publish(snapshot);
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
        self.publish(snapshot);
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

/// The longest that [`run_routing_subscription`] waits before it asks a
/// controller for the routes again.
///
/// An edge refuses a call for a shard that its routes place on another node,
/// also when its own node has taken that shard since. So a shard whose owner
/// changes can stay silent this much longer than it had no owner.
pub const LONGEST_ROUTING_WAIT: Duration = Duration::from_secs(30);

/// Connect to the controller and apply the first routing snapshot.
///
/// `connection` is `None` in production, which dials `controller_endpoint`
/// over TCP; see [`ControllerConnection`].
pub async fn subscribe_routing_once(
    cache: Arc<RoutingCache>,
    controller_endpoint: String,
    connection: Option<ControllerConnection>,
) -> Result<()> {
    let client = subscription_client(&controller_endpoint, connection);
    first_routing_snapshot(cache, client).await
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
    drop(stream);
    anyhow::ensure!(
        matches!(&update.view().update, Some(Update::Full(_))),
        "controller must send a full initial routing snapshot"
    );
    apply_routing_update_view(&cache, update.view())
}

#[derive(Default)]
struct Subscription {
    first_snapshot: Option<Instant>,
    changed: bool,
}

impl Subscription {
    fn reconnect_after(&self, previous: Duration) -> Duration {
        // Retain the one-second retry for a working stream. A controller
        // from 0.9.1 closes after each snapshot, so a snapshot alone must
        // not reset the wait and cause a lease scan every second.
        const FIRST: Duration = Duration::from_secs(1);
        // One maximum retry interval without a disconnect also proves
        // that a quiet controller is keeping the subscription open.
        // Without a snapshot the cached owners may all have changed
        // during the outage. Retry within one normal placement interval.
        const REFUSED: Duration = Duration::from_secs(5);
        if self.first_snapshot.is_none() {
            (previous * 2).clamp(FIRST, REFUSED)
        } else if self.changed
            || self
                .first_snapshot
                .is_some_and(|start| start.elapsed() >= LONGEST_ROUTING_WAIT)
        {
            FIRST
        } else {
            (previous * 2).clamp(FIRST, LONGEST_ROUTING_WAIT)
        }
    }
}

fn subscription_client(
    endpoint: &str,
    connection: Option<ControllerConnection>,
) -> PlacementControllerClient<ControllerConnection> {
    let connection = connection.unwrap_or_else(|| {
        // This connection carries one subscription. Keep the membership
        // ping deadlines even when placement is quiet for hours.
        const REQUESTS_QUEUED: usize = 1;
        controller_connection_builder()
            .lazy_plaintext(endpoint.parse().expect("invalid controller endpoint URI"))
            .shared(REQUESTS_QUEUED)
    });
    PlacementControllerClient::new(connection, client_config(endpoint))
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
    let mut backoff = Duration::ZERO;
    loop {
        if shutdown.is_cancelled() {
            return Ok(());
        }
        let client = subscription_client(&config.controller_endpoint, connection.clone());
        let mut subscription = Subscription::default();
        let subscribed = tokio::select! {
            _ = shutdown.cancelled() => return Ok(()),
            result = subscribe_until_disconnect(&cache,client,&mut subscription) => result,
        };
        match subscribed {
            Ok(()) => return Ok(()),
            Err(error) if error.is::<PlacementConfigurationMismatch>() => return Err(error),
            Err(error) => {
                tracing::warn!(%error, "routing subscription disconnected; serving stale cache");
            }
        }
        backoff = subscription.reconnect_after(backoff);
        tokio::select! {
            _ = shutdown.cancelled() => return Ok(()),
            _ = tokio::time::sleep(backoff) => {}
        }
    }
}

async fn subscribe_until_disconnect<T>(
    cache: &RoutingCache,
    client: PlacementControllerClient<T>,
    subscription: &mut Subscription,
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
    while let Some(update) = stream.message().await.map_err(|e| anyhow!("{e}"))? {
        apply_routing_update_view(cache, update.view())?;
        // Headers may be followed by an error instead of a table.
        // Only an applied snapshot warrants the longer legacy backoff.
        if matches!(&update.view().update, Some(Update::Full(_))) {
            subscription.first_snapshot.get_or_insert_with(Instant::now);
        }
        subscription.changed |= matches!(&update.view().update, Some(Update::Delta(_)));
    }
    Err(anyhow!("routing subscription ended"))
}

// ── Refresh ─────────────────────────────────────────────────────────────────

/// The controller that a node asks for a bundle's owner.
pub(crate) struct RefreshSource {
    endpoint: String,
    /// `None` in production, which dials `endpoint` over TCP for every
    /// question; see [`ControllerConnection`].
    connection: Option<ControllerConnection>,
}

impl std::fmt::Debug for RefreshSource {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RefreshSource")
            .field("endpoint", &self.endpoint)
            .field("has_connection", &self.connection.is_some())
            .finish()
    }
}

impl RefreshSource {
    pub(crate) fn new(endpoint: String) -> Self {
        Self {
            endpoint,
            connection: None,
        }
    }

    pub(crate) fn with_connection(mut self, connection: ControllerConnection) -> Self {
        self.connection = Some(connection);
        self
    }

    /// Ask for the current owner of `bundle_id`, and put it in `cache`.
    pub(crate) async fn refresh(
        &self,
        cache: &RoutingCache,
        bundle_id: BundleId,
    ) -> Result<Option<(NodeEndpoint, ShardEpoch)>, RoutingError> {
        let config = client_config(&self.endpoint);
        match &self.connection {
            Some(connection) => {
                let client = PlacementControllerClient::new(connection.clone(), config);
                refresh_bundle_with(cache, client, bundle_id).await
            }
            None => refresh_bundle_with(cache, plaintext_client(config), bundle_id).await,
        }
    }
}

/// Ask the controller for the current owner of a specific bundle.
pub async fn refresh_bundle_from_controller(
    cache: &RoutingCache,
    controller_endpoint: String,
    bundle_id: BundleId,
) -> Result<Option<(NodeEndpoint, ShardEpoch)>, RoutingError> {
    RefreshSource::new(controller_endpoint)
        .refresh(cache, bundle_id)
        .await
}

async fn refresh_bundle_with<T>(
    cache: &RoutingCache,
    client: PlacementControllerClient<T>,
    bundle_id: BundleId,
) -> Result<Option<(NodeEndpoint, ShardEpoch)>, RoutingError>
where
    T: ClientTransport,
    <T::ResponseBody as connectrpc::http_body::Body>::Error: std::fmt::Display,
{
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
        Some(Update::Delta(delta)) => apply_delta(cache, cache.snapshot(), delta),
        None => Ok(()),
    }
}

fn apply_delta(
    cache: &RoutingCache,
    mut current: Arc<RoutingSnapshot>,
    delta: &pb::RoutingDeltaMessageView<'_>,
) -> Result<()> {
    // A concurrent single-bundle refresh leaves the generation unchanged.
    // Reapply the delta to the winning snapshot so unrelated refreshed
    // routes survive, checking the generation on every attempt.
    loop {
        let mut snapshot = (*current).clone();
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
        match cache.publish_over(&current, snapshot) {
            Ok(()) => return Ok(()),
            Err(newer) => current = newer,
        }
    }
}

fn apply_refresh_response(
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
    // Check and publish against the same snapshot. A delta can land
    // while the refresh is in flight or between the check and the swap.
    loop {
        let current = cache.snapshot();
        if let Some(owner) = current.lookup_bundle_owner(bundle_id)
            && owner.epoch.0 > epoch.0
        {
            return Ok(current
                .lookup_node_endpoint(owner.node_id)
                .cloned()
                .map(|ep| (ep, owner.epoch)));
        }
        let mut updated = (*current).clone();
        updated
            .execution_bundle_owners
            .insert(bundle_id, BundleOwner { node_id, epoch });
        updated.node_endpoints.insert(node_id, endpoint.clone());
        if cache.publish_over(&current, updated).is_ok() {
            return Ok(Some((endpoint, epoch)));
        }
    }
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
        .find(|lease| lease.bundle_id == bundle_id && !lease.is_free())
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

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use buffa::view::OwnedView;
    use connectrpc::client::{Http2Connection, ServiceTransport};
    use tokio::{
        io::AsyncReadExt,
        time::{advance, timeout},
    };

    use tokeira_storage::{InMemoryStore, LeaseRepository};
    use tokeira_types::{
        QueuePartition, QueuePartitionKey, ShardId, TaskKind, TaskQueueName, bundle_for_partition,
        queue_partition_for,
    };

    use super::*;
    use crate::grpc::peer_transport::test_io::ClientIo;

    fn placement_config() -> PlacementConfig {
        PlacementConfig {
            shard_count: 4,
            bundle_count: 4,
            partition_count: 16,
            hash_version: 1,
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_working_stream_resets_the_wait() {
        let mut stream = Subscription {
            first_snapshot: Some(Instant::now()),
            changed: true,
        };
        let longest = Duration::from_secs(30);
        assert_eq!(stream.reconnect_after(longest), Duration::from_secs(1));
        stream.changed = false;
        advance(Duration::from_secs(29)).await;
        assert_eq!(stream.reconnect_after(longest), longest);
        advance(Duration::from_secs(1)).await;
        assert_eq!(stream.reconnect_after(longest), Duration::from_secs(1));
    }

    // A question that dialled for itself would leave a network that the node's
    // caller supplies.
    #[tokio::test]
    async fn a_refresh_goes_over_the_supplied_connection() {
        let (dialled, mut dials) = tokio::sync::mpsc::unbounded_channel();
        let connector = tower::service_fn(move |uri: http::Uri| {
            dialled.send(uri).unwrap();
            async { Err::<ClientIo, _>(std::io::Error::other("nobody answers")) }
        });
        let endpoint = "http://controller:7240";
        let connection =
            Http2Connection::lazy_with_connector(connector, endpoint.parse().unwrap()).shared(1);
        let refreshed = RefreshSource::new(endpoint.to_owned())
            .with_connection(connection)
            .refresh(&RoutingCache::new(placement_config()), ShardId(0))
            .await;
        assert!(refreshed.is_err());
        let dialled = dials
            .try_recv()
            .expect("the refresh dialled the controller for itself");
        assert_eq!(dialled.host(), Some("controller"));
    }

    #[tokio::test(start_paused = true)]
    async fn a_controller_refusing_for_two_minutes_is_retried_within_five_seconds() {
        let start = Instant::now();
        let mut backoff = Duration::ZERO;
        let cache = RoutingCache::new(placement_config());
        while start.elapsed() < Duration::from_secs(120) {
            let refusing = tower::service_fn(|_| async {
                Ok::<_, std::convert::Infallible>(
                    http::Response::builder()
                        .status(http::StatusCode::SERVICE_UNAVAILABLE)
                        .body(http_body_util::Full::new(bytes::Bytes::new()))
                        .unwrap(),
                )
            });
            let client = PlacementControllerClient::new(
                ServiceTransport::new(refusing),
                client_config("http://controller"),
            );
            let mut attempt = Subscription::default();
            assert!(
                subscribe_until_disconnect(&cache, client, &mut attempt)
                    .await
                    .is_err()
            );
            backoff = attempt.reconnect_after(backoff);
            assert!(backoff <= Duration::from_secs(5));
            advance(backoff).await;
        }
        assert!(start.elapsed() < Duration::from_secs(125));
    }

    #[tokio::test(start_paused = true)]
    async fn a_controller_that_ends_each_stream_is_asked_less_and_less_often() {
        let mut previous = Duration::ZERO;
        for expected in [1, 2, 4, 8, 16, 30, 30] {
            let snapshot = Subscription {
                first_snapshot: Some(Instant::now()),
                changed: false,
            };
            previous = snapshot.reconnect_after(previous);
            assert_eq!(previous, Duration::from_secs(expected));
            advance(previous).await;
        }
        let working = Subscription {
            first_snapshot: Some(Instant::now()),
            changed: true,
        };
        previous = working.reconnect_after(previous);
        assert_eq!(
            Subscription::default().reconnect_after(previous),
            Duration::from_secs(2)
        );
    }

    fn refresh_answer(shard: ShardId, old: String) -> pb::RefreshBundleResponse {
        pb::RefreshBundleResponse {
            bundle: pb::BundleOwnershipEntry {
                bundle_id: shard.0,
                state: Some(bundle_ownership_entry::State::Owner(
                    pb::BundleOwnerMessage {
                        owner_node_id: old.clone(),
                        epoch: 8,
                        ..Default::default()
                    }
                    .into(),
                )),
                ..Default::default()
            }
            .into(),
            node: pb::NodeEndpointEntry {
                node_id: old,
                state: Some(node_endpoint_entry::State::Endpoint(
                    pb::NodeEndpointMessage {
                        host: "old".into(),
                        port: 7233,
                        ..Default::default()
                    }
                    .into(),
                )),
                ..Default::default()
            }
            .into(),
            ..Default::default()
        }
    }

    #[test]
    fn a_refresh_between_reading_and_publishing_a_delta_survives() {
        let cache = RoutingCache::new(placement_config());
        let refreshed = ShardId(1);
        let node = IncarnationId::new();
        let changed = ShardId(2);
        let owner = IncarnationId::new();
        let delta = OwnedView::<pb::RoutingDeltaMessageView<'static>>::from_owned(
            &pb::RoutingDeltaMessage {
                generation: 1,
                bundle_updates: vec![pb::BundleOwnershipEntry {
                    bundle_id: changed.0,
                    state: Some(bundle_ownership_entry::State::Owner(
                        pb::BundleOwnerMessage {
                            owner_node_id: owner.to_string(),
                            epoch: 5,
                            ..Default::default()
                        }
                        .into(),
                    )),
                    ..Default::default()
                }],
                ..Default::default()
            },
        )
        .unwrap();
        let base = cache.snapshot();
        let (endpoint, epoch) = apply_refresh_response(
            &cache,
            refreshed,
            refresh_answer(refreshed, node.to_string()),
        )
        .unwrap()
        .unwrap();
        apply_delta(&cache, base, delta.reborrow()).unwrap();
        let after = cache.snapshot();
        assert_eq!(after.generation, GenerationCounter(1));
        assert_eq!(after.lookup_bundle_owner(changed).unwrap().node_id, owner);
        assert_eq!(
            after.lookup_bundle_owner(refreshed),
            Some(&BundleOwner {
                node_id: node,
                epoch
            })
        );
        assert_eq!(after.lookup_node_endpoint(node), Some(&endpoint));
    }

    #[test]
    fn an_older_refresh_answer_changes_nothing() {
        let cache = RoutingCache::new(placement_config());
        let shard = ShardId(1);
        let newer = IncarnationId::new();
        let old = IncarnationId::new().to_string();
        let endpoint = NodeEndpoint {
            host: "new".into(),
            port: 7233,
        };
        cache.apply_dsql_fallback(
            shard,
            BundleOwner {
                node_id: newer,
                epoch: ShardEpoch(9),
            },
            endpoint.clone(),
        );
        let before = cache.snapshot();
        let response = refresh_answer(shard, old);
        assert_eq!(
            apply_refresh_response(&cache, shard, response).unwrap(),
            Some((endpoint, ShardEpoch(9)))
        );
        assert_eq!(cache.snapshot(), before);
    }

    #[tokio::test(start_paused = true)]
    async fn a_silent_controller_is_left_within_fifteen_seconds() {
        let endpoint = "http://controller:7240";
        let (sent, mut accepted) = tokio::sync::mpsc::unbounded_channel();
        let connector = tower::service_fn(move |_: http::Uri| {
            let (client, peer) = tokio::io::duplex(8192);
            sent.send(peer).unwrap();
            std::future::ready(Ok::<_, std::io::Error>(ClientIo(client)))
        });
        let connection = controller_connection_builder()
            .lazy_with_connector(connector, endpoint.parse().unwrap())
            .shared(1);
        let client = subscription_client(endpoint, Some(connection));
        let mut subscription = Subscription::default();
        let cache = RoutingCache::new(placement_config());
        let attempt = subscribe_until_disconnect(&cache, client, &mut subscription);
        let start = Instant::now();
        let silent = async {
            let mut peer = accepted.recv().await.unwrap();
            // Read the HTTP/2 preface and frames without acknowledging a
            // PING. Observing the frame distinguishes swapped timeouts.
            let mut preface = [0; 24];
            peer.read_exact(&mut preface).await.unwrap();
            loop {
                let mut header = [0; 9];
                peer.read_exact(&mut header).await.unwrap();
                let len = u32::from_be_bytes([0, header[0], header[1], header[2]]);
                peer.read_exact(&mut vec![0; len as usize]).await.unwrap();
                if header[3] == 6 {
                    assert_eq!(start.elapsed().as_secs(), 5);
                    return peer;
                }
            }
        };
        timeout(Duration::from_secs(16), async {
            tokio::pin!(attempt);
            let _peer = tokio::select! {
                result = &mut attempt => panic!("subscription ended before ping: {result:?}"),
                peer = silent => peer,
            };
            assert!(attempt.await.is_err());
            assert_eq!(start.elapsed().as_secs(), 15);
        })
        .await
        .expect("membership and routing must not wait for TCP retries");
    }

    #[test]
    fn controller_placement_mismatch_leaves_the_routing_snapshot_unchanged() {
        let expected = placement_config();
        let cache = RoutingCache::new(expected);
        cache.validate_placement(expected).unwrap();
        for field in 0..4 {
            let mut changed = expected;
            match field {
                0 => changed.shard_count += 1,
                1 => changed.bundle_count += 1,
                2 => changed.partition_count += 1,
                _ => changed.hash_version += 1,
            }
            let error = cache.validate_placement(changed).unwrap_err();
            assert!(error.is::<PlacementConfigurationMismatch>());
            assert!(
                error
                    .to_string()
                    .contains("automatic repartitioning is not supported")
            );
            assert_eq!(cache.snapshot().placement_config, expected);
        }
    }

    #[test]
    fn resolves_execution_home_from_snapshot() {
        let namespace_id = NamespaceId(uuid::Uuid::from_u128(7));
        let workflow_id = WorkflowId("workflow".to_owned());
        let bundle_id =
            execution_home_bundle(namespace_id.0.as_bytes(), workflow_id.0.as_bytes(), 4);
        let node_id = IncarnationId::new();
        let endpoint = NodeEndpoint {
            host: "127.0.0.1".to_owned(),
            port: 7233,
        };
        let cache = RoutingCache::new(placement_config());
        cache.replace_snapshot(RoutingSnapshot {
            execution_bundle_owners: HashMap::from([(
                bundle_id,
                BundleOwner {
                    node_id,
                    epoch: ShardEpoch(9),
                },
            )]),
            node_endpoints: HashMap::from([(node_id, endpoint.clone())]),
            placement_config: placement_config(),
            generation: Default::default(),
        });

        assert_eq!(
            cache.resolve_execution_home(namespace_id, &workflow_id),
            Some((node_id, endpoint, ShardEpoch(9)))
        );
    }

    #[test]
    fn resolves_queue_home_by_derived_bundle() {
        let namespace_id = NamespaceId(uuid::Uuid::from_u128(11));
        let partition = queue_partition_for(b"queue", 16);
        let bundle_id = bundle_for_partition(partition, 4);
        let node_id = IncarnationId::new();
        let endpoint = NodeEndpoint {
            host: "127.0.0.1".to_owned(),
            port: 7234,
        };
        let cache = RoutingCache::new(placement_config());
        cache.replace_snapshot(RoutingSnapshot {
            execution_bundle_owners: HashMap::from([(
                bundle_id,
                BundleOwner {
                    node_id,
                    epoch: ShardEpoch(5),
                },
            )]),
            node_endpoints: HashMap::from([(node_id, endpoint.clone())]),
            placement_config: placement_config(),
            generation: Default::default(),
        });
        let key = QueuePartitionKey {
            namespace_id,
            task_queue: TaskQueueName("queue".to_owned()),
            task_kind: TaskKind::Workflow,
            partition,
        };

        assert_eq!(
            cache.resolve_queue_home(&key),
            Some((node_id, endpoint, ShardEpoch(5)))
        );
    }

    #[test]
    fn invalidates_bundle_owner() {
        let cache = RoutingCache::new(placement_config());
        let node_id = IncarnationId::new();
        cache.apply_dsql_fallback(
            ShardId(1),
            BundleOwner {
                node_id,
                epoch: ShardEpoch(1),
            },
            NodeEndpoint {
                host: "127.0.0.1".to_owned(),
                port: 7233,
            },
        );
        cache.invalidate_bundle(ShardId(1));
        assert!(cache.snapshot().lookup_bundle_owner(ShardId(1)).is_none());
    }

    #[test]
    fn queue_partition_newtype_import_is_used() {
        assert_eq!(QueuePartition(1), QueuePartition(1));
    }

    #[tokio::test]
    async fn retry_uses_hint_endpoint_before_dsql_fallback() {
        let cache = RoutingCache::new(placement_config());
        let hinted = IncarnationId::new();
        let hinted_endpoint = NodeEndpoint {
            host: "hint".to_owned(),
            port: 1,
        };
        cache.replace_snapshot(RoutingSnapshot {
            execution_bundle_owners: HashMap::new(),
            node_endpoints: HashMap::from([(hinted, hinted_endpoint.clone())]),
            placement_config: placement_config(),
            generation: Default::default(),
        });
        let store = InMemoryStore::default();
        let mut calls = Vec::new();
        let result = route_with_retry(
            &cache,
            &store,
            ShardId(1),
            NodeEndpoint {
                host: "stale".to_owned(),
                port: 1,
            },
            ShardEpoch(1),
            2,
            |endpoint, epoch| {
                calls.push((endpoint.clone(), epoch));
                async move {
                    if endpoint.host == "stale" {
                        Err(RoutingError::NotShardOwner(NotShardOwner {
                            bundle_id: ShardId(1),
                            current_epoch: ShardEpoch(2),
                            current_owner_node_id: Some(hinted),
                        }))
                    } else {
                        Ok(endpoint.host)
                    }
                }
            },
        )
        .await
        .unwrap();

        assert_eq!(result, "hint");
        assert_eq!(calls[1], (hinted_endpoint, ShardEpoch(2)));
    }

    #[tokio::test]
    async fn released_lease_supplies_no_fallback_route() {
        let cache = RoutingCache::new(placement_config());
        let store = InMemoryStore::default();
        let owner = IncarnationId::new().to_string();
        let home = ShardId(1);
        let tokeira_storage::LeaseOutcome::Acquired { epoch } = store
            .try_acquire_bundle(home, owner.clone(), "127.0.0.1:9000".into())
            .await
            .unwrap()
        else {
            panic!("expected a lease")
        };
        store.relinquish_bundle(home, owner, epoch).await.unwrap();
        assert!(store.list_bundle_leases().await.unwrap()[0].is_marked());
        assert!(
            apply_dsql_fallback(&cache, &store, home)
                .await
                .unwrap()
                .is_none()
        );
    }

    #[tokio::test]
    async fn retry_updates_cache_from_dsql_fallback() {
        let cache = RoutingCache::new(placement_config());
        let store = InMemoryStore::default();
        let node_id = IncarnationId::new();
        let acquired = store
            .try_acquire_bundle(ShardId(1), node_id.to_string(), "127.0.0.1:9000".to_owned())
            .await
            .unwrap();
        let tokeira_storage::LeaseOutcome::Acquired { epoch: _ } = acquired else {
            panic!("expected acquire");
        };
        let mut attempts = 0usize;
        let result = route_with_retry(
            &cache,
            &store,
            ShardId(1),
            NodeEndpoint {
                host: "stale".to_owned(),
                port: 1,
            },
            ShardEpoch(0),
            3,
            |endpoint, ep| {
                attempts += 1;
                async move {
                    if endpoint.host == "stale" {
                        Err(RoutingError::NotShardOwner(NotShardOwner {
                            bundle_id: ShardId(1),
                            current_epoch: ep,
                            current_owner_node_id: None,
                        }))
                    } else {
                        Ok(format!("{}:{}", endpoint.host, endpoint.port))
                    }
                }
            },
        )
        .await
        .unwrap();

        assert_eq!(result, "127.0.0.1:9000");
        assert!(attempts >= 2);
        // Cache should now have the DSQL-learned owner.
        assert!(cache.snapshot().lookup_bundle_owner(ShardId(1)).is_some());
    }

    // Polls and calls to other nodes wait for a change, and would sleep through one that
    // nobody tells them of.
    #[test]
    fn every_change_of_the_routes_wakes_who_waits_for_it() {
        let cache = RoutingCache::new(placement_config());
        let shard = ShardId(1);
        let owner = BundleOwner {
            node_id: IncarnationId::new(),
            epoch: ShardEpoch(1),
        };
        let endpoint = NodeEndpoint {
            host: "127.0.0.1".to_owned(),
            port: 7233,
        };
        let delta = OwnedView::<pb::RoutingDeltaMessageView<'static>>::from_owned(
            &pb::RoutingDeltaMessage {
                generation: 1,
                ..Default::default()
            },
        )
        .unwrap();
        let refreshed = refresh_answer(shard, IncarnationId::new().to_string());

        let mut changes = cache.changes();
        let mut woken = |by: &str| {
            assert!(changes.has_changed().unwrap(), "{by}");
            changes.mark_unchanged();
        };
        cache.replace_snapshot(RoutingSnapshot::new(placement_config()));
        woken("all routes from the controller");
        apply_delta(&cache, cache.snapshot(), delta.reborrow()).unwrap();
        woken("a change from the controller");
        cache.apply_dsql_fallback(shard, owner, endpoint);
        woken("a look into the store");
        apply_refresh_response(&cache, shard, refreshed).unwrap();
        woken("the controller's answer about one shard");
        cache.invalidate_bundle(shard);
        woken("a node that isn't the owner");
    }
}
